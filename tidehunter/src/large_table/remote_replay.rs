//! WAL replay of the distributed store: batch versions instead of WAL offsets,
//! and a buffer that is spilled into the cells when the WAL is larger than the
//! memory the live write path allows itself.

use super::*;

impl<P: IndexPosition> LargeTable<P> {
    /// [`Self::apply_replay_buffer`] for the distributed store: `cutoff`
    /// drops the members of an incomplete batch, and a cell that an earlier
    /// spill filled is merged into.
    pub(crate) fn apply_replay_buffer_hybrid<L: Loader<P> + Sync>(
        &self,
        mut buffer: ReplayBuffer<P>,
        cutoff: Option<P>,
        loader: &L,
    ) {
        for ks_idx in 0..buffer.num_keyspaces() {
            let by_cell = buffer.take_ks(ks_idx);
            if by_cell.is_empty() {
                continue;
            }
            let ks_table = &self.table[ks_idx];
            // Group cells by mutex shard so we take each row lock exactly once.
            let mut by_shard: HashMap<usize, Vec<(CellId, CellReplayBuffer<P>)>> = HashMap::new();
            for (cell, buf) in by_cell {
                let mutex_idx = ks_table.context.ks_config.mutex_for_cell(&cell);
                by_shard.entry(mutex_idx).or_default().push((cell, buf));
            }
            let by_shard: Vec<_> = by_shard.into_iter().collect();
            by_shard.into_par_iter().for_each(|(mutex_idx, cells)| {
                let mut row = ks_table
                    .rows
                    .lock(mutex_idx, &ks_table.context.large_table_contention);
                for (cell, buf) in cells {
                    let entry = self.entry_mut(&mut row, &cell);
                    entry.apply_replay_buffer_hybrid(buf, cutoff, loader);
                }
            });
        }
    }

    /// The number of entries WAL replay may hold before it spills them into
    /// the cells: the dirty bound the live write path already allows itself,
    /// one `max_dirty_keys` per cell. A prefix-addressed keyspace has a
    /// data-dependent cell set, so it contributes the cells it holds (at
    /// least one) and grows with the cells replay creates.
    ///
    /// Read at every spill point, not stored: the cell count of a
    /// prefix-addressed keyspace changes as replay creates cells.
    pub(crate) fn replay_buffer_budget(&self) -> usize {
        self.table.iter().fold(0usize, |total, ks_table| {
            let context = &ks_table.context;
            let cells = match context.ks_config.key_type() {
                KeyType::Uniform(config) => config.num_cells(&context.ks_config),
                KeyType::PrefixedUniform(_) => ks_table.cell_index.read().len(),
            };
            total.saturating_add(cells.max(1).saturating_mul(context.max_dirty_keys()))
        })
    }

    /// Applies the entries replay buffered so far and flushes every cell that
    /// crossed its dirty bound, so the next records start from an empty
    /// buffer.
    ///
    /// Runs on the replay thread: replay has no readers and no flusher threads
    /// yet, so each cell's merge and its flush happen under that cell's row
    /// lock, one cell at a time. Cells below their bound keep their entries in
    /// memory, exactly as they would on the live path.
    pub(crate) fn spill_replay_buffer<L: Loader<P>>(
        &self,
        mut buffer: ReplayBuffer<P>,
        loader: &L,
    ) -> Result<(), L::Error> {
        for ks_idx in 0..buffer.num_keyspaces() {
            let by_cell = buffer.take_ks(ks_idx);
            if by_cell.is_empty() {
                continue;
            }
            let ks_table = &self.table[ks_idx];
            for (cell, entries) in by_cell {
                let mutex_idx = ks_table.context.ks_config.mutex_for_cell(&cell);
                let mut row = self.row_by_mutex(&ks_table.context, mutex_idx);
                let entry = self.entry_mut(&mut row, &cell);
                entry.merge_replay_buffer(entries, loader);
                if self.too_many_dirty(entry) {
                    entry.sync_flush(loader, RelocationFlush::None)?;
                }
            }
        }
        Ok(())
    }
}

impl<P: IndexPosition> LargeTableEntry<P> {
    /// A cell with no in-memory index is `Empty` or holds only its blob
    /// (`Unloaded`), so its entries replace the default table wholesale as one
    /// flat buffer. A cell an earlier spill left an overlay in keeps it: the
    /// entries are merged into it (`retain_unprocessed` clears `flat`, so a
    /// spilled cell's unprocessed entries must live in `data`).
    fn apply_replay_buffer_hybrid<L: Loader<P>>(
        &mut self,
        mut entries: CellReplayBuffer<P>,
        cutoff: Option<P>,
        loader: &L,
    ) {
        // Entries were pushed in write order, so one partition point finds the
        // members of an incomplete batch.
        if let Some(cutoff) = cutoff {
            let cut =
                entries.partition_point(|(_, iwp)| iwp.into_update_position().precedes(cutoff));
            entries.truncate(cut);
        }
        self.drop_covered_replay_entries(&mut entries);
        if entries.is_empty() {
            return;
        }
        if !self.data.is_empty() {
            self.merge_replay_buffer(entries, loader);
            return;
        }
        self.mark_replayed(entries[0].1.into_update_position(), loader);
        Self::sort_and_dedup_replay_entries(&mut entries);
        self.record_replay_entries_in_bloom(&entries);
        self.data = ArcCow::new_owned(IndexTable::from_sorted_entries(entries));
        self.report_loaded_keys_count();
    }

    /// Merges replayed entries into a cell that already holds replayed data:
    /// an earlier spill applied entries to it, and a flush may have written
    /// some of them to a blob and retained the rest in `data`. A replacement
    /// would drop those retained entries and the cell's levels.
    ///
    /// The later write of a key wins and a tombstone stays a tombstone.
    fn merge_replay_buffer<L: Loader<P>>(&mut self, mut entries: CellReplayBuffer<P>, loader: &L) {
        self.drop_covered_replay_entries(&mut entries);
        if entries.is_empty() {
            return;
        }
        self.mark_replayed(entries[0].1.into_update_position(), loader);
        Self::sort_and_dedup_replay_entries(&mut entries);
        self.record_replay_entries_in_bloom(&entries);
        // One entry per key survives the dedup, so this table never holds two
        // positions of a key and the ordering assertions of `insert` hold.
        let mut incoming = IndexTable::<P>::default();
        for (key, iwp) in entries {
            if iwp.is_removed() {
                incoming.remove(key, iwp.into_update_position());
            } else {
                incoming.insert(key, iwp.into_update_position());
            }
        }
        self.data.make_mut().merge_dirty_no_clean(&incoming);
        self.report_loaded_keys_count();
    }

    /// Marks the cell dirty for replayed writes, `first` being the earliest.
    /// An `Empty` cell anchors its frontier on it: replay has no write in
    /// flight, so no frontier bounds the anchor. Another cell keeps the
    /// frontier its control region recorded.
    fn mark_replayed<L: Loader<P>>(&mut self, first: P, loader: &L) {
        if self.state.is_empty() {
            self.last_processed = first.frontier();
            let flushed_at = loader.flushed_at_bytes(self.last_processed);
            self.extra.set_flushed_at(flushed_at);
        }
        self.state.mark_dirty();
    }

    /// Drops the replayed entries the cell's own blobs already cover: every
    /// position below the frontier of a non-empty cell.
    fn drop_covered_replay_entries(&self, entries: &mut CellReplayBuffer<P>) {
        if self.state.is_empty() {
            return;
        }
        let frontier = self.last_processed;
        let covered = entries.partition_point(|(_, iwp)| iwp.below(frontier));
        entries.drain(..covered);
    }

    /// Sorting by key with the newest position first lets `dedup_by` keep
    /// exactly the latest write of each key.
    fn sort_and_dedup_replay_entries(entries: &mut CellReplayBuffer<P>) {
        entries.sort_unstable_by(|a, b| {
            a.0.as_ref()
                .cmp(b.0.as_ref())
                .then_with(|| b.1.into_update_position().cmp(&a.1.into_update_position()))
        });
        entries.dedup_by(|a, b| a.0.as_ref() == b.0.as_ref());
    }

    /// Only inserts populate the bloom filter, as on the live path.
    fn record_replay_entries_in_bloom(&mut self, entries: &[(Bytes, P::Tagged)]) {
        for (key, iwp) in entries {
            if !iwp.is_removed() {
                self.insert_bloom_filter(key);
            }
        }
    }
}
