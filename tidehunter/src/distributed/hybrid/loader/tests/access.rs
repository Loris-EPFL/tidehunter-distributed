//! Test access to the cut cell and the allocation view.

use super::super::AllocationView;
use super::super::cut::CutCell;
use crate::distributed::types::BatchVersion;
use std::sync::atomic::Ordering;

impl CutCell {
    /// A store that pauses between the odd marker and the fields.
    pub(super) fn store_with_pause(&self, cut: BatchVersion, pause: impl FnOnce()) {
        let _guard = self.lock_writer();
        self.write_with_marker(cut, pause);
    }

    /// The marker value, to prove a skipped advance publishes nothing.
    pub(super) fn marker(&self) -> u64 {
        self.sequence_marker.load(Ordering::Acquire)
    }
}

impl AllocationView {
    /// Raw `(tail, front, outstanding)`, to model a reader's interleaving.
    pub(crate) fn raw(&self, stream: u32) -> (u64, u64, u32) {
        let state = self.state(stream);
        (
            state.tail.load(Ordering::Acquire),
            state.front.load(Ordering::Acquire),
            state.outstanding.load(Ordering::Acquire),
        )
    }
}
