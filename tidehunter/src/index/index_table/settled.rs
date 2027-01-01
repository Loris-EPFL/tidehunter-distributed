//! Writes that also drop the versions of their key that no read can reach.

use super::*;

impl<P: IndexPosition> IndexTable<P> {
    /// [`Self::insert`] that also drops the key's superseded versions, for a
    /// position type with [`IndexPosition::DROP_SUPERSEDED`]. `settled` is the
    /// loader's `last_processed`, now or earlier; it is read only when the key
    /// already has a version here.
    pub(crate) fn insert_settled(
        &mut self,
        k: Bytes,
        v: P,
        settled: impl FnOnce() -> P::Cut,
    ) -> WriteOrder {
        self.checked_insert(k, v.tag(IndexEntryKind::Modified), settled)
    }

    /// [`Self::remove`] that also drops superseded versions.
    pub(crate) fn remove_settled(
        &mut self,
        k: Bytes,
        v: P,
        settled: impl FnOnce() -> P::Cut,
    ) -> WriteOrder {
        self.checked_insert(k, v.tag(IndexEntryKind::Removed), settled)
    }

    /// Drops the versions of one key no read can reach any more: those with a
    /// newer version below `settled`. A cut at or above `settled` resolves that
    /// newer one or a later one.
    pub(super) fn drop_superseded(positions: &mut DataPositions<P::Tagged>, settled: P::Cut) {
        let below = positions.partition_point(|p| p.below(settled));
        if below > 1 {
            positions.drain(..below - 1);
            // Give back the memory of a list that grew under a held cut. A
            // list of up to four slots is kept, so a hot key does not
            // reallocate.
            if positions.capacity() > 4 && positions.len() <= 2 {
                positions.shrink_to_fit();
            }
        }
    }
}
