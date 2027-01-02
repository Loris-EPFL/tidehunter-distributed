use super::super::super::progress_wait::{Probe, WaitSet};
use super::super::*;

/// The durable-progress poll of an owner session that tests follow.
#[derive(Default)]
pub(in crate::distributed::tcp) struct LongPoll {}

impl LongPoll {
    pub(in crate::distributed::tcp) fn follows(_request: &Request) -> bool {
        false
    }

    pub(in crate::distributed::tcp) fn submitted(&mut self, _id: u64) {}

    pub(in crate::distributed::tcp) fn completed(&mut self, _id: u64, _probe: &Probe) {}

    /// Whether the sweep must stay on the active path.
    pub(in crate::distributed::tcp) fn stays_active(
        &self,
        _probe: &Probe,
        _progressed: bool,
    ) -> bool {
        false
    }

    pub(in crate::distributed::tcp) fn instrument(&self, _set: &mut WaitSet, _probe: &Probe) {}
}

impl StorageNode {
    pub(in crate::distributed::tcp) fn progress_probe(&self) -> Probe {
        Probe::default()
    }

    pub(in crate::distributed::tcp) fn note_peer_revalidation(&self) {}

    pub(in crate::distributed::tcp) fn note_paused_sweep(&self) {}

    /// Note of the owner's own queue for a session error; empty outside tests.
    pub(in crate::distributed::tcp) fn owner_queue_note(&self) -> String {
        String::new()
    }
}

impl Client {
    pub(in crate::distributed::tcp) fn injected_fault(
        &mut self,
        _request: &Request,
    ) -> Result<(), TcpError> {
        Ok(())
    }
}
