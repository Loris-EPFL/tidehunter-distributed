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
    /// Lanes currently parked inside the idle wait.
    parked: Box<[AtomicU64]>,
    /// Stop wakes accepted into each lane's inbox.
    stop_wakes: Box<[AtomicU64]>,
}
#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl IdleWaitEnters {
    pub(super) fn new(lanes: usize) -> Self {
        let lanes = lanes.max(1);
        Self {
            lanes: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
            parked: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
            stop_wakes: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
        }
    }
    /// Record that `lane` is about to enter the blocking part of its idle
    /// wait. A test that observes one parked wait knows the worker is inside
    /// the wait, so what ends it (a wake or the timeout) is its own event.
    pub(super) fn park(&self, lane: usize) {
        self.parked[lane].fetch_add(1, Ordering::Release);
    }
    /// Record the end of the idle wait `park` announced.
    pub(super) fn unpark(&self, lane: usize) {
        self.parked[lane].fetch_sub(1, Ordering::Release);
    }
    /// Record a stop wake the lane's inbox accepted. A stop that skips a lane
    /// leaves its parked worker in the grant-release wait, so this is the
    /// event that replaces a wall-clock bound on `stop()`.
    pub(super) fn stop_wake(&self, lane: usize) {
        self.stop_wakes[lane].fetch_add(1, Ordering::Release);
    }
    /// Stop wakes accepted into `lane`'s inbox so far.
    pub(super) fn stop_wake_sent(&self, lane: usize) -> u64 {
        self.stop_wakes[lane].load(Ordering::Acquire)
    }
    /// Lanes parked in the idle wait of `lane` now.
    pub(super) fn parked(&self, lane: usize) -> u64 {
        self.parked[lane].load(Ordering::Acquire)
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
