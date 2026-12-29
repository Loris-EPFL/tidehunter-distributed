//! The test version of the controller pool's hooks.
// Clippy does not see that a module chosen by `cfg_attr` is test code.
#![allow(clippy::expect_used)]
use super::{LiveControllerLease, LiveControllerPool};
use std::io;
use std::sync::Condvar;
use std::sync::atomic::{AtomicU8, AtomicU32, Ordering};
use std::time::Instant;

#[derive(Default)]
pub(super) struct PoolHooks {
    /// The next connects report a controller the kernel stopped, exactly as a
    /// first-connect verify does. A count keeps a retry budget observable: the
    /// pool consumes exactly one per lost connect.
    lost: AtomicU32,
    /// Every connect attempt, lost or not.
    attempts: AtomicU32,
    /// The next connects return a definitive target rejection before any
    /// fixture or kernel connect runs.
    rejected: AtomicU32,
}

impl PoolHooks {
    pub(super) fn before_connect(&self) -> Option<io::Error> {
        // Relaxed: test counters that publish no other data.
        self.attempts.fetch_add(1, Ordering::Relaxed);
        let take = |armed: &AtomicU32| {
            armed
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |armed| {
                    armed.checked_sub(1)
                })
                .is_ok()
        };
        if take(&self.rejected) {
            return Some(super::super::live_connect::definitive_rejection_for_test());
        }
        // Exactly one armed loss per connect: a retry budget must be able to
        // spend several without swallowing the rest.
        take(&self.lost).then(super::super::live_namespace::controller_lost_error)
    }
}

#[derive(Default)]
pub(super) struct StateHooks {
    /// Park events on a `Pending` or `Closing` entry (a re-park counts again).
    parked_waiters: u64,
}

impl StateHooks {
    pub(super) fn parked(&mut self, changed: &Condvar) {
        self.parked_waiters += 1;
        changed.notify_all();
    }
}

/// 0 uses the real probe, 1 reports lost, 2 reports live. A local-file fixture
/// has no kernel controller.
#[derive(Default)]
pub(super) struct LeaseHooks {
    lost: AtomicU8,
}

impl LeaseHooks {
    pub(super) fn lost_override(&self) -> Option<bool> {
        // Relaxed: the test sets it before the threads that read it act.
        match self.lost.load(Ordering::Relaxed) {
            1 => Some(true),
            2 => Some(false),
            _ => None,
        }
    }
}

impl LiveControllerLease {
    /// Drive the liveness probe without a kernel controller.
    pub(crate) fn force_controller_lost(&self, lost: bool) {
        self.hooks
            .lost
            .store(if lost { 1 } else { 2 }, Ordering::Relaxed);
    }
}

impl LiveControllerPool {
    /// The next connect fails with the typed lost-controller error.
    pub(crate) fn fail_next_connect_lost(&self) {
        self.hooks.lost.fetch_add(1, Ordering::Relaxed);
    }

    /// How many connects this pool attempted.
    pub(crate) fn connect_attempts(&self) -> u32 {
        self.hooks.attempts.load(Ordering::Relaxed)
    }

    /// Arm one definitive target rejection on the next connect.
    pub(crate) fn fail_next_connect_rejected_for_test(&self) {
        self.fail_connects_rejected_for_test(1);
    }

    /// Arm a definitive target rejection on each of the next `count` connects;
    /// replaces what is still armed.
    pub(crate) fn fail_connects_rejected_for_test(&self, count: u32) {
        self.hooks.rejected.store(count, Ordering::Relaxed);
    }

    /// Block until `count` park events happened on a `Pending` or `Closing`
    /// entry. The count rises under the pool lock right before a caller parks,
    /// so a test that sees it knows a caller is parked. A caller that wakes and
    /// parks again counts again, so a test with more than one waiter must not
    /// read the count as a number of distinct callers. Panics if `deadline` (a
    /// hang guard, never a premise) passes first.
    pub(super) fn wait_parked_waiters(&self, count: u64, deadline: Instant) {
        let mut state = self.state.lock().expect("pool lock");
        while state.hooks.parked_waiters < count {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_default();
            assert!(
                !remaining.is_zero(),
                "parked waiters stayed below {count} (now {}) before the hang-guard deadline",
                state.hooks.parked_waiters
            );
            state = self
                .changed
                .wait_timeout(state, remaining)
                .expect("pool lock")
                .0;
        }
    }
}
