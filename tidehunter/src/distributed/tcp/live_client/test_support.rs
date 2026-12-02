//! Test-only helpers of the leased write client: the wait hooks the wait
//! tests drive. Production code never calls them; this module is compiled only
//! under `cfg(test)`.

use super::super::Client;

impl Client {
    /// Signal this client's registered wake after `polls` timed-out slices.
    ///
    /// A deterministic test seam for "the wake arrives while the wait polls":
    /// the fixture queue answers in microseconds, so no real completion signal
    /// arrives inside a slice. Production code never calls this.
    pub(super) fn signal_wake_after_polls(&mut self, polls: u64) {
        if self.live_leased.signal_wake_after_polls != Some(polls) {
            return;
        }
        self.live_leased.signal_wake_after_polls = None;
        let Some(fd) = self.live_leased.worker_wake else {
            return;
        };
        let value = 1u64;
        // SAFETY: the registered wake descriptor belongs to this client and
        // stays open for its lifetime.
        unsafe { libc::write(fd, (&value as *const u64).cast(), 8) };
    }

    /// Parks the registered wake ended with `POLLIN`.
    pub(crate) fn leased_test_wake_pollins(&self) -> u32 {
        self.live_leased.wake_pollins
    }
    /// Skip the pre-park spin, so the wait reaches its poll loop with a
    /// completion already posted in the ring.
    pub(crate) fn leased_test_skip_wait_spin(&mut self, skip: bool) {
        self.live_leased.skip_wait_spin = skip;
    }
    /// Signal the registered wake after `polls` timed-out poll slices.
    pub(crate) fn leased_test_signal_wake_after_polls(&mut self, polls: u64) {
        self.live_leased.signal_wake_after_polls = Some(polls);
    }
}
