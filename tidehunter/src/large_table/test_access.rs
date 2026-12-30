use super::*;

#[cfg(feature = "experimental-distributed")]
#[path = "cadence_tests.rs"]
mod cadence_tests;
#[cfg(feature = "experimental-distributed")]
#[path = "cell_update_tests.rs"]
mod cell_update_tests;
#[cfg(feature = "experimental-distributed")]
#[path = "entry_extra_tests.rs"]
mod entry_extra_tests;
#[cfg(feature = "experimental-distributed")]
#[path = "flush_cut_tests.rs"]
mod flush_cut_tests;
#[cfg(feature = "experimental-distributed")]
#[path = "flush_stamp_tests.rs"]
mod flush_stamp_tests;

impl<P: IndexPosition> LargeTable<P> {
    /// Test-only: positions held in the in-memory overlays of all cells.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn data_position_count_for_test(&self) -> usize {
        let mut count = 0;
        for ks_table in &self.table {
            for mutex in ks_table.rows.mutexes() {
                for entry in mutex.lock().entries.iter() {
                    count += entry.data.data_position_count();
                }
            }
        }
        count
    }

    /// Test-only view of a cell's byte cadence (`flushed_at`); `None` when the
    /// cell has no entry.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn flushed_at_for_test(&self, context: &KsContext, cell: &CellId) -> Option<u64> {
        let row = context.ks_config.mutex_for_cell(cell);
        let mut row = self
            .ks_rows(&context.ks_config)
            .lock(row, &context.large_table_contention);
        row.try_entry_mut(cell).map(|entry| entry.flushed_at())
    }

    /// Test-only view of a cell's durable frontier (`last_processed`); `None`
    /// when the cell has no entry.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn last_processed_for_test(
        &self,
        context: &KsContext,
        cell: &CellId,
    ) -> Option<P::Cut> {
        let row = context.ks_config.mutex_for_cell(cell);
        let mut row = self
            .ks_rows(&context.ks_config)
            .lock(row, &context.large_table_contention);
        row.try_entry_mut(cell).map(|entry| entry.last_processed)
    }

    /// Test-only view of a cell's pending async flush cut and its byte stamp;
    /// `None` when no flush is pending.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn pending_flush_for_test(
        &self,
        context: &KsContext,
        cell: &CellId,
    ) -> Option<(P::Cut, u64)> {
        self.with_entry_for_test(context, cell, |entry| {
            Some((entry.pending_last_processed?, entry.pending_flushed_at()?))
        })
    }

    /// Cells with writes no blob holds.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn dirty_cells_for_test(&self) -> usize {
        self.table
            .iter()
            .flat_map(|ks_table| ks_table.rows.mutexes())
            .map(|mutex| {
                mutex
                    .lock()
                    .entries
                    .iter_mut()
                    .filter(|entry| entry.state.is_dirty())
                    .count()
            })
            .sum()
    }
}

impl<P: IndexPosition> LargeTableEntry<P> {
    #[cfg(all(test, feature = "experimental-distributed"))]
    #[inline]
    pub(super) fn pending_flushed_at(&self) -> Option<u64> {
        if P::SEPARATE_CADENCE {
            self.extra.pending_flushed_at()
        } else {
            self.pending_last_processed
                .map(<P::Cut as IndexCut>::byte_position)
        }
    }

    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn state_is_empty_for_test(&self) -> bool {
        self.state.is_empty()
    }

    /// Test hook: overrides the cell's frontier, e.g. to model a control
    /// region stored with a frontier above a write its levels do not hold.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn set_levels_for_test(&mut self, levels: IndexLevels) {
        assert!(!levels.is_empty(), "test helper needs a non-empty blob");
        self.levels = levels;
        self.state = LargeTableEntryState::Unloaded;
    }
}
