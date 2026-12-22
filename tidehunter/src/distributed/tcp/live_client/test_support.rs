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
    /// Seed the leased write span estimate. `None` restores the no-history
    /// state, where the expected-completion gate never spins.
    pub(crate) fn leased_test_seed_write_span(&mut self, nanos: Option<u64>) {
        self.live_leased.leased_write_span_ewma_ns = nanos;
    }
}
