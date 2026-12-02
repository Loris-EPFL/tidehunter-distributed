//! Test-only hooks shared by the live read lane tests.
//!
//! Production code carries only a `#[cfg(test)]` call into this module.

use std::sync::atomic::{AtomicU64, Ordering};

/// Per-lane count of entries into the idle lane wait.
///
/// `live_lane::run` calls [`Self::enter`] immediately after its authority-state
/// check and immediately before `inbox.wait_one(IDLE_GRANT_RELEASE)`. A test
/// that waits for a lane's count to advance therefore knows the worker has
/// passed that check and is about to wait, which is the only moment at which a
/// stop can show that the wake, and not the first loop check, ended the wait.
pub(super) struct IdleWaitEnters {
    lanes: Box<[AtomicU64]>,
}
impl IdleWaitEnters {
    pub(super) fn new(lanes: usize) -> Self {
        Self {
            lanes: (0..lanes.max(1)).map(|_| AtomicU64::new(0)).collect(),
        }
    }
    /// Record one entry into the idle wait of `lane`. Release: publishes the
    /// state check this entry follows. The array is sized to the lane count at
    /// construction, so `lane.index` is always inside it.
    pub(super) fn enter(&self, lane: usize) {
        self.lanes[lane].fetch_add(1, Ordering::Release);
    }
    /// Entries into the idle wait of `lane` so far. Acquire: pairs with
    /// [`Self::enter`].
    pub(super) fn entered(&self, lane: usize) -> u64 {
        self.lanes[lane].load(Ordering::Acquire)
    }
}
