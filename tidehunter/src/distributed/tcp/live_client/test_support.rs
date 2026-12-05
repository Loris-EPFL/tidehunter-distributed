//! Test-only helpers of the leased write client: the wait hooks the wait
//! tests drive. Production code never calls them; this module is compiled only
//! under `cfg(test)`.

use super::super::Client;

impl Client {
    /// Parks where the registered wake reported `POLLIN`.
    pub(crate) fn leased_test_wake_pollins(&self) -> u32 {
        self.live_leased.wake_pollins
    }
    /// Skip the pre-park spin, so the wait reaches the ring enter with a
    /// completion already posted.
    pub(crate) fn leased_test_skip_wait_spin(&mut self, skip: bool) {
        self.live_leased.skip_wait_spin = skip;
    }
}
