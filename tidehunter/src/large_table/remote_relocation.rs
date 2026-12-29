use super::*;

impl<P: IndexPosition> LargeTable<P> {
    /// Like `lock_cell_waiting_for_flush`, but returns the recorded background
    /// error when a distributed index save failed. Native callers keep the
    /// upstream wait unchanged.
    #[cfg(feature = "experimental-distributed")]
    pub(super) fn lock_cell_waiting_for_flush_checked(
        &self,
        context: &KsContext,
        cell: &CellId,
    ) -> DbResult<RowGuard<'_, P>> {
        self.lock_cell_waiting_for_flush_checked_with(context, cell, || ())
            .map(|((), row)| row)
    }

    /// [`Self::lock_cell_waiting_for_flush_with`] that returns the recorded
    /// background error instead of waiting for a flush that cannot complete.
    #[cfg(feature = "experimental-distributed")]
    pub(super) fn lock_cell_waiting_for_flush_checked_with<G>(
        &self,
        context: &KsContext,
        cell: &CellId,
        before_lock: impl Fn() -> G,
    ) -> DbResult<(G, RowGuard<'_, P>)> {
        let mutex = context.ks_config.mutex_for_cell(cell);
        let ks_table = self.ks_rows(&context.ks_config);

        loop {
            self.check_background_health()?;
            let guard = before_lock();
            let mut row = ks_table.lock(mutex, &context.large_table_contention);

            if let Some(entry) = row.try_entry_mut(cell)
                && entry.pending_last_processed.is_some()
            {
                drop(row);
                drop(guard);
                self.fp.fp_waiting_for_flush();
                thread::sleep(Duration::from_millis(50));
                continue;
            }

            return Ok((guard, row));
        }
    }

    /// Writes the re-points of one cell that no blob holds, on the calling
    /// thread, as native relocation writes them during its copy
    /// ([`Self::sync_flush_for_relocation`]). The re-points are already in
    /// the cell's table, so this is an ordinary flush, with the byte stamp a
    /// distributed flush commits. A cell without an unwritten re-point is left
    /// alone. A checkpoint latch at or below a re-point keeps it in memory;
    /// the store that covers the stripe then finds it. Returns the blob
    /// positions the flush removed.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn flush_repointed_cell<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        cell_id: &CellId,
        loader: &L,
    ) -> Result<LevelPositions, CellUpdateError<L::Error>> {
        // Only the calling relocation thread marks a re-point, so an unmarked
        // cell stays so: no wait for it, and not the flush gate.
        let unmarked = self
            .ks_rows(&context.ks_config)
            .lock(
                context.ks_config.mutex_for_cell(cell_id),
                &context.large_table_contention,
            )
            .try_entry_mut(cell_id)
            .is_none_or(|entry| entry.extra.unflushed_repoint() == P::Cut::NONE);
        if unmarked {
            return Ok(LevelPositions::new());
        }
        // `in_flight` as in `sync_flush_for_relocation`: the sparse index GC of
        // a concurrent store waits for this flush, whose blob the cell does
        // not name yet.
        let (in_flight, mut row) = self
            .lock_cell_waiting_for_flush_checked_with(context, cell_id, || {
                self.relocation_flushes.read()
            })
            .map_err(CellUpdateError::Background)?;
        let Some(entry) = row.try_entry_mut(cell_id) else {
            return Ok(LevelPositions::new());
        };
        // Read before `promote_pending`, as a flush does.
        let (last_processed, flushed_at) = loader.last_processed_with_bytes();
        entry.promote_pending(loader);
        if entry.extra.unflushed_repoint() == P::Cut::NONE {
            return Ok(LevelPositions::new());
        }
        if context.ks_config.unloading_disabled() {
            let before = entry.level_positions();
            entry
                .sync_flush(loader, RelocationFlush::None)
                .map_err(CellUpdateError::Loader)?;
            return Ok(entry.dropped_positions(before));
        }
        // A marked cell is dirty: a flush that leaves it clean clears the mark.
        let Some(flush_kind) = entry.flush_kind(HashSet::new(), last_processed) else {
            return Ok(LevelPositions::new());
        };
        entry.pending_last_processed = Some(last_processed);
        entry.set_pending_flushed_at(flushed_at);
        drop(row);

        let pending = PendingRelocationFlush {
            table: self,
            context,
            cell_id,
            marker_taken: false,
            _in_flight: Some(in_flight),
        };
        let flushed = handle_command(
            loader,
            &IndexFlushCommand::new(context.id(), cell_id.clone(), flush_kind),
            context,
            RelocationFlush::None,
        );
        let Some((original_index, new_levels)) = flushed else {
            return Ok(LevelPositions::new());
        };
        self.fp.fp_relocation_flush_before_completion();
        Ok(pending.complete_with_loader(loader, original_index, new_levels))
    }

    /// [`Self::update_relocated_index`] for a loader whose cut needs its byte
    /// cadence and anchor bound supplied by the loader (the hybrid).
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn update_relocated_index_with_loader<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        self.with_promoted_entry_with_loader(context, cell, loader, |entry| {
            let before = entry.level_positions();
            entry.update_relocated_position(new_levels);
            entry.dropped_positions(before)
        })
    }

    /// [`Self::flush_and_accumulate`] for the store that covers a relocation
    /// stripe, native's `rebuild_control_region_from(stripe_end.max(..))`: a
    /// cell behind `scan_cut` or holding a re-point no blob holds is flushed
    /// whatever its byte age, so that the stored cut can cover the scan.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn flush_and_accumulate_for_relocation<L: Loader<Position = P>>(
        &self,
        loader: &L,
        layout: &WalLayout,
        threshold_position: u64,
        scan_cut: P::Cut,
    ) -> HashMap<WalFileId, u64> {
        self.flush_and_accumulate_by(loader, layout, |entry| {
            if entry.last_processed < scan_cut || entry.extra.unflushed_repoint() != P::Cut::NONE {
                u64::MAX
            } else {
                threshold_position
            }
        })
    }

    /// Whether any cell holds a relocation re-point or drop that no blob holds.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn has_unflushed_repoint(&self) -> bool {
        self.table.iter().any(|ks_table| {
            ks_table.rows.mutexes().iter().any(|mutex| {
                mutex
                    .lock()
                    .entries
                    .iter()
                    .any(|entry| entry.extra.unflushed_repoint() != P::Cut::NONE)
            })
        })
    }
}

impl<P: IndexPosition> PendingRelocationFlush<'_, P> {
    /// [`Self::complete`] for a loader whose cut needs the loader's anchor
    /// bound to promote pending writes (the hybrid).
    #[cfg(feature = "experimental-distributed")]
    pub(super) fn complete_with_loader<L: Loader<Position = P>>(
        mut self,
        loader: &L,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        let marker_taken = &mut self.marker_taken;
        self.table
            .with_promoted_entry_with_loader(self.context, self.cell_id, loader, |entry| {
                let before = entry.level_positions();
                entry.complete_relocation_flush(original_index, new_levels, marker_taken);
                entry.dropped_positions(before)
            })
    }
}

impl<P: IndexPosition> LargeTableEntry<P> {
    /// Records that relocation re-pointed or dropped entries of this cell up to
    /// `version`, not yet in a blob. A re-point is in no WAL, so a store that
    /// relocation retires files on must find none; only a flush whose own cut
    /// admits it clears it, since a flush below it keeps the entry in memory
    /// only.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn note_repoint(&mut self, version: P::Cut) {
        let through = self.extra.unflushed_repoint().max(version);
        self.extra.set_unflushed_repoint(through);
    }

    /// A completed flush that leaves the cell clean wrote all of it, also a
    /// re-point at or above its cut: flat entries are written whatever the cut.
    #[cfg(feature = "experimental-distributed")]
    pub(super) fn clear_repoint_mark_if_clean(&mut self) {
        if !self.state.is_dirty() {
            self.extra.set_unflushed_repoint(P::Cut::NONE);
        }
    }
}
