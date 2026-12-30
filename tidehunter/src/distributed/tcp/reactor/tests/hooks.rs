//! Test form of the reactor's hooks.

use super::super::super::progress_wait::{Probe, WaitSet};
use super::super::*;

/// The outstanding durable-progress poll of this session, which the test
/// instrumentation follows.
#[derive(Default)]
pub(in crate::distributed::tcp) struct LongPoll(Option<u64>);

impl LongPoll {
    pub(in crate::distributed::tcp) fn follows(request: &Request) -> bool {
        matches!(request, Request::DurableProgress { .. })
    }

    /// The control owner admitted durable-progress request `id`.
    pub(in crate::distributed::tcp) fn submitted(&mut self, id: u64) {
        self.0 = Some(id);
    }

    /// The session harvested the completion of request `id`.
    pub(in crate::distributed::tcp) fn completed(&mut self, id: u64, probe: &Probe) {
        if self.0 == Some(id) {
            self.0 = None;
            probe.completed(id);
        }
    }

    /// Whether the sweep must stay on the active path.
    pub(in crate::distributed::tcp) fn stays_active(
        &self,
        probe: &Probe,
        progressed: bool,
    ) -> bool {
        if self.0.is_none() {
            return false;
        }
        probe.sweep(progressed);
        !probe.readiness_enabled()
    }

    pub(in crate::distributed::tcp) fn instrument(&self, set: &mut WaitSet, probe: &Probe) {
        if let Some(id) = self.0 {
            set.instrument(probe, id);
        }
    }
}

impl StorageNode {
    pub(in crate::distributed::tcp) fn progress_probe(&self) -> Probe {
        Probe(self.progress_wait_hook.lock().clone())
    }

    /// Count a later `Status` request that revalidated the TLS peer.
    pub(in crate::distributed::tcp) fn note_peer_revalidation(&self) {
        self.revalidation_checks.fetch_add(1, Ordering::Relaxed);
    }

    /// Count an owner sweep that paused instead of waiting on readiness.
    pub(in crate::distributed::tcp) fn note_paused_sweep(&self) {
        // Relaxed: a count of sweeps without a wait.
        self.paused_sweeps.fetch_add(1, Ordering::Relaxed);
    }

    /// Note of the owner's own queue: more than one accepted control means the
    /// page waits behind another control, one means the control owner already
    /// owns it (flush barrier or handler).
    pub(in crate::distributed::tcp) fn owner_queue_note(&self) -> String {
        format!(
            "; test owner queue: {} accepted, stream work ahead of the front control: {}",
            self.control.pending_requests_for_test(),
            self.control.exclusive_waits_for_stream()
        )
    }
}

impl Client {
    pub(in crate::distributed::tcp) fn injected_fault(
        &mut self,
        request: &Request,
    ) -> Result<(), TcpError> {
        if let Some(fault) = self.fault.clone()
            && fault.exchange == request_kind_name(request)
        {
            if fault.breaks {
                self.fail_connection();
            }
            return Err(fault.fire());
        }
        Ok(())
    }
}
