//! Test control and observation of the reactor's sessions and client.

use super::super::super::progress_wait::{Probe, WaitHook};
use super::super::session::Output;
use super::super::*;

impl Output {
    pub(super) fn flatten(&self) -> Vec<u8> {
        self.bytes.clone()
    }
}

impl Client {
    pub(crate) fn checkpoint_control_pending(&self) -> bool {
        self.reactor.control.is_some()
    }

    /// Instrument this client's progress-lane waits.
    pub(in crate::distributed::tcp) fn instrument_progress_wait(&mut self, hook: Arc<WaitHook>) {
        if let Some(wait) = self.progress_wait.as_mut() {
            wait.probe = Probe(Some(hook));
        }
    }
}
