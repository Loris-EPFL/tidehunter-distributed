//! The [`PendingTable`] operations that only the distributed engine uses.

use super::*;

#[cfg(test)]
mod tests;

impl<V: Copy> PendingTable<V> {
    /// [`Self::take_committed_for`] that does not pre-size its result, so a
    /// reader meeting a large uncommitted batch allocates nothing.
    pub(crate) fn take_committed_for_lazy(
        &mut self,
        key: &Bytes,
    ) -> (Vec<CommittedChange<V>>, usize) {
        let Some(updates) = self.data.get_mut(key) else {
            return (vec![], 0);
        };
        let mut committed = Vec::new();
        let removed = Self::do_take_committed(key, updates, &mut committed);
        self.len = self.len.checked_sub(removed).expect("len overflow");
        if updates.is_empty() {
            self.data.remove(key);
            self.shrink_if_sparse();
        }
        (committed, removed)
    }

    /// [`Self::take_committed`] that does not pre-size its result, see
    /// [`Self::take_committed_for_lazy`].
    pub(crate) fn take_committed_lazy(&mut self) -> (Vec<CommittedChange<V>>, usize) {
        let mut committed = Vec::new();
        let mut total_removed = 0;
        self.data.retain(|key, updates| {
            let removed = Self::do_take_committed(key, updates, &mut committed);
            self.len = self.len.checked_sub(removed).expect("len overflow");
            total_removed += removed;
            !updates.is_empty()
        });
        self.shrink_if_sparse();
        (committed, total_removed)
    }

    /// Discards every committed and reverted update and keeps the pending ones.
    ///
    /// A dropped cell must forget batches that would otherwise resurrect when a
    /// later promotion applied them, but a batch that is still pending must
    /// survive: `drop_cells_in_range` can run between another batch's
    /// `apply_pending_batch` and its `Transaction::commit`, and dropping that
    /// batch's staged rows would let the commit succeed with its rows gone.
    pub(crate) fn discard_finished(&mut self) -> usize {
        let mut removed = 0;
        self.data.retain(|_, updates| {
            updates.retain(|update| {
                if update.transaction_status.status.load(Ordering::SeqCst)
                    == TRANSACTION_STATUS_PENDING
                {
                    return true;
                }
                removed += 1;
                false
            });
            !updates.is_empty()
        });
        self.len = self.len.checked_sub(removed).expect("len overflow");
        self.shrink_if_sparse();
        removed
    }
}
