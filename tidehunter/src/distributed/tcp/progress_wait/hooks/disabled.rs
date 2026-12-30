use super::super::Woke;
use std::io;

/// Observer of one side's waits.
#[derive(Clone, Default)]
pub(in crate::distributed::tcp) struct Probe {}

/// Observer of one wait.
#[derive(Default)]
pub(in crate::distributed::tcp) struct WaitProbe {}

impl Probe {
    pub(in crate::distributed::tcp) fn sweep(&self, _progressed: bool) {}

    pub(in crate::distributed::tcp) fn readiness_enabled(&self) -> bool {
        true
    }

    pub(in crate::distributed::tcp) fn parked(&self, _id: u64) {}
}

impl WaitProbe {
    pub(in crate::distributed::tcp) fn arm(&mut self, _probe: &Probe, _id: u64) {}

    /// The result of the wait, if it is not to poll.
    pub(in crate::distributed::tcp) fn enter(&mut self) -> Option<io::Result<Woke>> {
        None
    }

    pub(in crate::distributed::tcp) fn woke(self, _woke: Woke) {}
}
