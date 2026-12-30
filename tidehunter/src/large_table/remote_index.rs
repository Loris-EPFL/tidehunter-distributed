use super::*;
use crate::db::{DbError, DbResult};
use std::cell::OnceCell;

/// The index positions of the on-disk level blobs that hold a key. A flush
/// writes its blobs at new positions, so equal stamps mean that no flush
/// changed the key's disk entry between the two.
pub(crate) type LevelStamp = SmallVec<[WalPosition; INLINE_LEVELS]>;

/// Why [`LargeTable::update_cell_index`] could not run its update.
#[derive(Debug)]
pub(crate) enum CellUpdateError<E> {
    /// A background worker failed, so the cell cannot be waited on.
    Background(DbError),
    /// The loader could not read the cell's on-disk index.
    Loader(E),
}

impl<P: IndexPosition> LargeTable<P> {
    /// Attaches the distributed coordinator's background-worker latch so its
    /// intermittent waits end with the recorded failure instead of waiting
    /// forever for a flush that can never complete.
    pub(crate) fn attach_background_health(&mut self, health: Arc<BackgroundHealth>) {
        self.background_health = Some(health);
    }

    pub(super) fn check_background_health(&self) -> DbResult<()> {
        match &self.background_health {
            Some(health) => health.check(),
            None => Ok(()),
        }
    }

    /// Install a value the read path fetched from its owner, but only while
    /// `position` is still the key's latest index position. `resolved` is that
    /// position and what [`Self::get_stamped`] put into its stamp when it
    /// answered it, or an empty stamp.
    ///
    /// [`Self::update_lru`] installs unconditionally, which the native
    /// in-process read path gets away with: its resolve and its fill are two
    /// steps of one call, so a stale fill is normally overwritten by the newer
    /// write's own publication fill. A remote read resolves a position at a cut,
    /// fetches the member over the network and only then fills, so a newer
    /// publication can land in between. Installing the older value would leave
    /// the LRU serving it to every read whose cut covers the newer write,
    /// because [`Self::get_checkpoint`] trusts that a resident entry holds the
    /// key's latest value. This keeps that invariant: a superseded position
    /// fills nothing.
    ///
    /// The position is still the latest when memory holds the key at it, or
    /// when memory holds nothing for the key and its level blobs are the ones
    /// the resolve saw: a write applied after the resolve stays in memory until
    /// a flush, and a flush writes new blobs at new index positions. So the
    /// order resolve, newer write, flush, unload, refill changes the stamp and
    /// fills nothing; without the flush, memory still holds the newer write or
    /// its tombstone.
    pub(crate) fn refill_lru<L: Loader<P>>(
        &self,
        context: &KsContext,
        reduced_key: Bytes,
        resolved: (P, &LevelStamp),
        full_key: Bytes,
        value: Bytes,
        loader: &L,
    ) {
        if context.ks_config.value_cache_size().is_none() {
            return;
        }
        let (mut row, cell) = self.row(context, &reduced_key);
        let entry = self.entry_mut(&mut row, &cell);
        if entry.value_lru.is_none() {
            return;
        }
        // Apply a committed batch that is still pending, exactly as the lookup
        // that produced `position` does (see `get_checkpoint`).
        entry.promote_pending(loader);
        let (position, stamp) = resolved;
        let in_memory = match entry.state {
            // Unloaded holds no data, and `get` refuses it.
            LargeTableEntryState::Unloaded => None,
            _ => entry.get(reduced_key.as_ref()),
        };
        let latest = match in_memory {
            // A tombstone reads as an invalid position.
            Some(found) => found == position,
            None => !stamp.is_empty() && *stamp == entry.level_stamp(reduced_key.as_ref()),
        };
        if !latest {
            return;
        }
        let reduced_key = reduced_key.into_owned();
        let full_key = full_key.into_owned();
        let value = value.into_owned();
        let delta: i64 = (reduced_key.len() + full_key.len() + value.len()) as i64;
        let previous = {
            let Some(value_lru) = &mut entry.value_lru else {
                return;
            };
            value_lru.push(reduced_key, (full_key, value))
        };
        LargeTableEntry::<P>::update_lru_metric(&entry.context, previous, delta);
    }

    /// [`Self::get`] that, when it walks the on-disk levels, puts the stamp of
    /// those levels into `stamp`, taken under the same row lock hold as the
    /// walk's level list. A refill of a key that memory does not hold needs it.
    pub(crate) fn get_stamped<L: Loader<P>>(
        &self,
        context: &KsContext,
        k: &[u8],
        loader: &L,
        stamp: Option<&mut LevelStamp>,
    ) -> Result<GetResult<P>, L::Error> {
        self.get_with(context, k, loader, |entry| {
            if let Some(stamp) = stamp {
                *stamp = entry.level_stamp(k);
            }
        })
    }

    /// Cut-checked lookup that also serves the native per-cell value LRU for a
    /// clean `Unloaded` cell when the requested cut covers the cell's whole
    /// flushed prefix (`cut >= entry.last_processed`). Native `Db::get` checks
    /// the LRU before the index state, so an unloaded cell's live read is
    /// answered without an owner round trip; a checkpoint below the flush
    /// frontier still resolves the index position so the per-key as-of rule is
    /// unchanged. Only the hybrid coordinator calls this.
    pub(crate) fn get_checkpoint_cached<L: Loader<P>>(
        &self,
        context: &KsContext,
        k: &[u8],
        last_processed: P::Cut,
        loader: &L,
    ) -> Result<GetResult<P>, L::Error> {
        self.get_checkpoint_with(context, k, last_processed, loader, |entry| {
            let clean = match entry.state {
                LargeTableEntryState::Unloaded => true,
                LargeTableEntryState::DirtyUnloaded => entry.data.get(k).is_none(),
                _ => false,
            };
            if last_processed < entry.last_processed || !clean {
                return None;
            }
            let (full_key, value) = entry.value_lru.as_mut()?.get(k)?;
            context.inc_lookup_result(LookupResult::Found, LookupSource::Lru);
            Some(GetResult::Value(full_key.clone(), value.clone()))
        })
    }

    /// Promotes one `(keyspace, mutex)` shard for the hybrid's dirty queue.
    /// The hybrid owns the queue and its wakeups; native promotion continues
    /// to use [`Self::promote_dirty_pending`] unchanged.
    pub(crate) fn promote_pending_shard<L: Loader<P>>(
        &self,
        loader: &L,
        ks_idx: usize,
        mutex_idx: usize,
    ) -> Result<(), L::Error> {
        let Some(ks_table) = self.table.get(ks_idx) else {
            return Ok(());
        };
        let mut row = ks_table
            .rows
            .lock(mutex_idx, &ks_table.context.large_table_contention);
        for entry in row.entries.iter_mut() {
            entry.promote_pending_and_check_flush(loader, &self.flusher)?;
        }
        Ok(())
    }

    /// Runs `f` on a cell's merged index table and, when `f` reports a change,
    /// marks the cell dirty so the flusher persists it.
    ///
    /// For updates that rewrite positions of keys the cell already holds
    /// (a relocation or compaction pass of a versioned engine); not for new
    /// writes, which must go through [`Self::insert`] / [`Self::remove`] so the
    /// cell's frontier is anchored. The cell is locked waiting out any async
    /// flush, its pending table is promoted, and the L0 blob of an unloaded
    /// cell is merged first, so `f` sees the full current index of the cell. An
    /// unchanged unloaded cell stays unloaded.
    ///
    /// The wait for an in-flight flush is load-bearing, not a convenience:
    /// [`IndexTable::unmerge_flushed`] matches flushed entries to live ones by
    /// logical identity, so a re-point (same identity, new address) applied
    /// between a flush snapshot and its completion would be unmerged away as
    /// "already flushed" and lost. [`LargeTableEntry::update_index`] asserts
    /// that no flush is pending when the mutation applies.
    ///
    /// `last_processed` and `flushed_at` are left alone: the update changes no
    /// write order, so the cell's durable frontier and byte cadence stay valid.
    ///
    /// `f` returns `(result, changed)`. `Ok(None)` means there is nothing to
    /// update and `f` did not run: the cell does not exist, or it has never held
    /// an entry (an empty cell). The cell is never created.
    ///
    /// `f` also receives the entry's current [`IndexLevels`], read under the
    /// same cell lock. Index blobs are read without the row lock, as a native
    /// relocation flush reads them (see [`Self::sync_flush_for_relocation`]):
    /// the cell is marked with a pending flush meanwhile, so its levels do not
    /// change, a drop of the cell waits, and writes stay in the overlay.
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "test-facing wrapper; production uses the cleanup variant"
        )
    )]
    pub(crate) fn update_cell_index<L: Loader<P>, R>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        f: impl FnOnce(&mut IndexTable<P>, &IndexLevels) -> Result<(R, bool), L::Error>,
    ) -> Result<Option<R>, CellUpdateError<L::Error>> {
        type NoRead<P, E> = fn(Option<&IndexTable<P>>, &IndexLevels) -> Result<(), E>;
        self.update_cell_index_with_cleanup(
            context,
            cell,
            loader,
            |_, _| None::<NoRead<P, L::Error>>,
            |index, levels, _| f(index, levels),
            |_, _| {},
        )
    }

    /// [`Self::update_cell_index`] with reads of the levels below L0 and a
    /// cleanup step.
    ///
    /// `below` sees the in-memory table under the row lock and returns the read
    /// that `f` needs, if any. That read runs without the row lock and gets the
    /// L0 blob of an unloaded cell; `f` gets its result. `cleanup` runs under
    /// the same row lock as `f`, so a derived cache (the value LRU) is
    /// invalidated without releasing and reacquiring the row.
    pub(crate) fn update_cell_index_with_cleanup<L, B, D, R>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        below: impl FnOnce(&IndexTable<P>, &IndexLevels) -> Option<B>,
        f: impl FnOnce(&mut IndexTable<P>, &IndexLevels, Option<D>) -> Result<(R, bool), L::Error>,
        cleanup: impl FnOnce(&mut LargeTableEntry<P>, &R),
    ) -> Result<Option<R>, CellUpdateError<L::Error>>
    where
        L: Loader<P>,
        B: FnOnce(Option<&IndexTable<P>>, &IndexLevels) -> Result<D, L::Error>,
    {
        let mut row = self
            .lock_cell_waiting_for_flush_checked(context, cell)
            .map_err(CellUpdateError::Background)?;
        let Some(entry) = row.try_entry_mut(cell) else {
            return Ok(None);
        };
        // Read before `promote_pending`, as a flush does (see
        // `unload_if_ks_enabled`).
        let last_processed = loader.last_processed_wal_position();
        entry.promote_pending(loader);
        if entry.state.is_empty() {
            return Ok(None);
        }
        let below = below(&entry.data, &entry.levels);
        let l0 = entry.as_unloaded_state().and_then(|_| entry.levels.l0());
        let (mut row, l0, read) = if below.is_none() && l0.is_none() {
            (row, None, None)
        } else {
            entry.pending_last_processed = Some(last_processed);
            let levels = entry.levels.clone();
            drop(row);
            let mark = CellReadMark {
                table: self,
                context,
                cell_id: cell,
                taken: false,
            };
            let l0 = l0
                .map(|position| loader.load(&context.ks_config, position))
                .transpose()
                .map_err(CellUpdateError::Loader)?;
            let read = below
                .map(|read| read(l0.as_ref(), &levels))
                .transpose()
                .map_err(CellUpdateError::Loader)?;
            (mark.unmark(), l0, read)
        };
        let Some(entry) = row.try_entry_mut(cell) else {
            return Ok(None);
        };
        entry.promote_pending(loader);
        let result = entry
            .update_index(l0, |index, levels| f(index, levels, read))
            .map_err(CellUpdateError::Loader)?;
        cleanup(entry, &result);
        Ok(Some(result))
    }

    /// Drops cells in the range for the hybrid. The publisher's DropCells
    /// barrier admits no uncommitted batch with a row in these cells during a
    /// drop: every lower sequence is already Published and every higher batch
    /// with a row in these cells is deferred, so pending updates in them are
    /// COMMITTED or REVERTED. Discard them under the row lock before
    /// `row.remove_entry(cell)`. For a tree cell `remove_entry` removes the
    /// entry and drops any PENDING updates still in it, which the barrier makes
    /// unreachable; for an array cell it clears the entry. Native
    /// `drop_cells_in_range` is unchanged.
    pub(crate) fn drop_cells_in_range_hybrid(
        &self,
        context: &KsContext,
        from_cell: &CellId,
        to_cell: &CellId,
    ) -> DbResult<()> {
        self.fp.fp_drop_cells_before_lock();
        let mut current_cell = Some(from_cell.clone());

        while let Some(cell) = current_cell.as_ref() {
            let mut row = self.lock_cell_waiting_for_flush_checked(context, cell)?;
            if let Some(entry) = row.try_entry_mut(cell) {
                let discarded = entry.pending_data.discard_finished();
                if discarded > 0 {
                    entry.context.pending_table_len.add(-(discarded as i64));
                }
            }
            row.remove_entry(cell);

            if cell == to_cell {
                break;
            }

            current_cell = self.next_cell(context, cell, false);

            if let Some(ref next) = current_cell
                && next > to_cell
            {
                break;
            }
        }
        Ok(())
    }

    /// [`Self::update_flushed_index`] for a loader whose cut needs its byte
    /// cadence and anchor bound supplied by the loader (the hybrid).
    pub(crate) fn update_flushed_index_with_loader<L: Loader<P>>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        self.with_promoted_entry_with_loader(context, cell, loader, |entry| {
            let before = entry.level_positions();
            entry.update_flushed_index(original_index, new_levels);
            entry.dropped_positions(before)
        })
    }

    /// Restores a cell's byte cadence (`flushed_at`). A versioned instantiation
    /// calls this at open for every persisted cell, after construction, because
    /// its per-cell value-byte counter lives in its own control-region side
    /// data rather than in the frontier. One row lock; a cell that no longer
    /// exists is a no-op (it was dropped concurrently).
    pub(crate) fn set_flushed_at(&self, context: &KsContext, cell: &CellId, bytes: u64) {
        let row = context.ks_config.mutex_for_cell(cell);
        let ks_table = self.ks_rows(&context.ks_config);
        let mut row = ks_table.lock(row, &context.large_table_contention);
        if let Some(entry) = row.try_entry_mut(cell) {
            entry.set_flushed_at(bytes);
        }
    }

    pub(super) fn with_promoted_entry_with_loader<L: Loader<P>, R>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        f: impl FnOnce(&mut LargeTableEntry<P>) -> R,
    ) -> R {
        let row = context.ks_config.mutex_for_cell(cell);
        let ks_table = self.ks_rows(&context.ks_config);
        let mut row = ks_table.lock(row, &context.large_table_contention);
        let entry = self.entry_mut(&mut row, cell);
        entry.promote_pending(loader);
        f(entry)
    }
}

impl<P: IndexPosition> LargeTableEntry<P> {
    /// Sets the byte cadence for this cell.
    pub(crate) fn set_flushed_at(&mut self, bytes: u64) {
        if P::SEPARATE_CADENCE {
            self.extra.set_flushed_at(bytes);
        }
    }

    /// Removes one key from the value LRU and updates the memory gauge.
    pub(crate) fn drop_cached_value(&mut self, key: &Bytes) {
        let previous = self.value_lru.as_mut().and_then(|value_lru| {
            value_lru
                .pop(key)
                .map(|(full_key, value)| (key.clone(), (full_key, value)))
        });
        Self::update_lru_metric(&self.context, previous, 0);
    }

    /// The stamp of the blobs that hold `key`'s entry on disk, whatever the
    /// state of the cell: every level, or L0 and the shard of `key`.
    pub(super) fn level_stamp(&self, key: &[u8]) -> LevelStamp {
        if !self.levels.is_sharded() {
            return self.levels.iter().collect();
        }
        self.levels
            .l0()
            .into_iter()
            .chain(self.levels.shard_for(key).map(|shard| shard.position))
            .collect()
    }

    /// [`Self::promote_pending`] and `promote_pending_for` (with `key`) for a
    /// cut without byte meaning.
    pub(super) fn promote_pending_versioned<F: WriteFrontiers<P> + Copy>(
        &mut self,
        key: Option<&Bytes>,
        frontiers: F,
    ) {
        if self.pending_data.len() == 0 {
            return;
        }
        // Read before the committed writes are taken: a lower batch that is
        // still pending can commit while the row lock is held, and the cell's
        // anchor must not cover it.
        let anchor_bound = frontiers.anchor_bound();
        // Without pre-sizing, so that a reader of a cell with a large
        // uncommitted batch allocates nothing.
        let (committed, removed) = match key {
            None => self.pending_data.take_committed_lazy(),
            Some(key) => self.pending_data.take_committed_for_lazy(key),
        };
        if removed > 0 {
            self.context.pending_table_len.add(-(removed as i64));
        }
        let settled = OnceCell::new();
        let frontiers = Captured {
            frontiers,
            anchor_bound,
            settled: &settled,
        };
        self.apply_committed_changes(committed, frontiers);
    }

    /// The locked half of [`LargeTable::update_cell_index`]: runs `f` on the
    /// merged table of the cell and marks the entry dirty when `f` changed it.
    /// An unloaded cell merges `l0`, its L0 blob, with the overlay, and keeps
    /// the result only if it changed or its key space never unloads. The entry
    /// is not `Empty` (the caller treats that as absent), so the edge to
    /// `DirtyLoaded` here never needs a frontier anchor.
    pub(super) fn update_index<R, E>(
        &mut self,
        l0: Option<IndexTable<P>>,
        f: impl FnOnce(&mut IndexTable<P>, &IndexLevels) -> Result<(R, bool), E>,
    ) -> Result<R, E> {
        debug_assert!(!self.state.is_empty(), "update_index on an empty entry");
        // `unmerge_flushed` identifies flushed entries logically, so a mutation
        // while a flush is in flight could be unmerged away at its completion.
        debug_assert!(
            self.pending_last_processed.is_none(),
            "update_index while an async flush is in flight"
        );
        let Some(unloaded) = self.as_unloaded_state() else {
            // Disjoint fields: `data` is the table `f` mutates, `levels` is the
            // read-only description of the blobs below it.
            let (result, changed) = f(self.data.make_mut(), &self.levels)?;
            if changed {
                self.state.mark_dirty();
            }
            self.report_loaded_keys_count();
            return Ok(result);
        };
        debug_assert_eq!(
            l0.is_some(),
            self.levels.l0().is_some(),
            "an unloaded cell is updated with its L0 blob"
        );
        let mut merged = l0.unwrap_or_default();
        merged.merge_dirty_no_clean(&self.data);
        let (result, changed) = f(&mut merged, &self.levels)?;
        if changed || self.context.ks_config.unloading_disabled() {
            self.data = ArcCow::new_owned(merged);
            self.state = if changed || matches!(unloaded, UnloadedState::Dirty) {
                LargeTableEntryState::DirtyLoaded
            } else {
                LargeTableEntryState::Loaded
            };
            self.report_loaded_keys_count();
        }
        Ok(result)
    }
}

/// The frontiers of one promotion: the anchor bound read before it, and the
/// settled frontier read at most once.
#[derive(Clone, Copy)]
struct Captured<'a, P: IndexPosition, F> {
    frontiers: F,
    anchor_bound: P::Cut,
    settled: &'a OnceCell<P::Cut>,
}

impl<P: IndexPosition, F: WriteFrontiers<P>> WriteFrontiers<P> for Captured<'_, P, F> {
    fn anchor_bound(&self) -> P::Cut {
        self.anchor_bound
    }

    fn flushed_at(&self, cut: P::Cut) -> u64 {
        self.frontiers.flushed_at(cut)
    }

    fn settled(&self) -> P::Cut {
        *self.settled.get_or_init(|| self.frontiers.settled())
    }
}

/// Marks a cell with a pending flush while its index blobs are read without
/// the row lock. Dropping it without [`Self::unmark`] clears the mark.
struct CellReadMark<'a, P: IndexPosition> {
    table: &'a LargeTable<P>,
    context: &'a KsContext,
    cell_id: &'a CellId,
    taken: bool,
}

impl<'a, P: IndexPosition> CellReadMark<'a, P> {
    /// Locks the cell's row and clears the mark.
    fn unmark(mut self) -> MutexGuard<'a, Row<P>> {
        let row = self.clear();
        self.taken = true;
        row
    }

    fn clear(&self) -> MutexGuard<'a, Row<P>> {
        let table: &'a LargeTable<P> = self.table;
        let mutex = self.context.ks_config.mutex_for_cell(self.cell_id);
        let mut row = table
            .ks_rows(&self.context.ks_config)
            .lock(mutex, &self.context.large_table_contention);
        if let Some(entry) = row.try_entry_mut(self.cell_id) {
            entry.abort_relocation_flush();
        }
        row
    }
}

impl<P: IndexPosition> Drop for CellReadMark<'_, P> {
    fn drop(&mut self) {
        if !self.taken {
            drop(self.clear());
        }
    }
}

impl<P: IndexPosition> CellAsOfView<P> {
    /// The whole view as one table: every level below L0 decoded and merged
    /// under `top`, positions and tombstones preserved.
    pub(crate) fn into_table(mut self, context: &KsContext) -> IndexTable<P> {
        let mut merged = IndexTable::<P>::default();
        for reader in self.below_l0.drain(..) {
            let ks = &context.ks_config;
            let bytes = reader.read(0..reader.len());
            let read_type = reader.read_type();
            context.inc_read(WalEntryKind::Index, read_type);
            context.inc_read_bytes(WalEntryKind::Index, read_type, bytes.len() as u64);
            let table = ks.index_format().deserialize_index_for::<P>(ks, bytes);
            merged.merge_dirty_and_clean(&table);
        }
        merged.merge_dirty_and_clean(&self.top);
        merged
    }
}
