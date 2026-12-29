use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::super::{LeasedWriter, PendingTarget, test_holds::TestHolds};
use crate::distributed::nvmeof::live_io::LiveIo;
use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
use crate::distributed::tcp::{
    AdoptProfile, Client, LiveClientConfig, LiveLeased, TcpError, namespace_open_error,
};

/// The resume announces a step, then waits for the test.
pub(in super::super) type Gate = (SyncSender<()>, Receiver<()>);

fn pass(gate: Option<Gate>) {
    if let Some((entered, release)) = gate {
        let _ = entered.send(());
        let _ = release.recv();
    }
}

#[derive(Default)]
pub(in super::super) struct QueueHooks {
    /// Override of the controller-lost probe: a local-file fixture has no
    /// kernel controller to inspect.
    pub(in super::super) controller_lost: Option<bool>,
    pub(in super::super) drain_pause: Option<Gate>,
}

impl QueueHooks {
    pub(in super::super) fn pause_drain(&mut self) -> Result<(), TcpError> {
        if let Some((entered, release)) = self.drain_pause.take() {
            entered.try_send(()).map_err(TcpError::component)?;
            release
                .recv_timeout(Duration::from_secs(10))
                .map_err(TcpError::component)?;
        }
        Ok(())
    }

    pub(in super::super) fn controller_lost(&self) -> Option<bool> {
        self.controller_lost
    }
}

#[derive(Default)]
pub(in super::super) struct WriterHooks {
    /// The coordinator crashed, so its fail-stop writes nothing.
    pub(in super::super) crashed: bool,
    /// The next extent lease fails before it is requested.
    pub(in super::super) fail_next_lease: bool,
    /// Packed frames the seal gate withheld.
    pub(in super::super) packed_seal_withhelds: u64,
    /// The window a session resume grants outstanding work instead of one I/O
    /// deadline.
    pub(in super::super) retime_window: Option<Duration>,
    /// Resume steps completed by the attempt now running.
    pub(in super::super) resume_steps: u32,
    /// The lease stamp to lapse once `resume_steps` reaches the given count.
    pub(in super::super) lapse_lease_after: Option<(u32, Arc<LeaseValidity>)>,
    /// The resume attempt now running, counted from zero per resume.
    pub(in super::super) resume_attempt: u32,
    /// Steps each finished attempt completed, in attempt order.
    pub(in super::super) attempt_steps: Vec<u32>,
    /// Rounds a resume re-probed a close the owner was still executing.
    pub(in super::super) close_reprobes: u32,
    /// Notified once per declaration close the owner reported as in progress.
    pub(in super::super) close_in_progress: Option<SyncSender<()>>,
    pub(in super::super) fail_declare_once: bool,
    /// Rendezvous before the declaration step.
    pub(in super::super) declaration_gate: Option<Gate>,
    /// Rendezvous at the start of a resume probe, after the session was
    /// rebuilt. A mutex lets the read-only probe path take it.
    pub(in super::super) probe_gate: Mutex<Option<Gate>>,
    /// Rendezvous after the probe's entry lease check and before its request
    /// budget is chosen.
    pub(in super::super) probe_entry_gate: Mutex<Option<Gate>>,
    /// Extents a resume probed, in probe order.
    pub(in super::super) resume_targets: Vec<PendingTarget>,
    /// Every completion id a write command used, in submission order.
    pub(in super::super) submitted_ids: Vec<u64>,
    /// Completion holds a test armed.
    pub(in super::super) holds: TestHolds,
    pub(in super::super) next_write_result: Option<i32>,
    /// Reported on the next frame write's first CQE only, even when negative,
    /// so that its rewrite runs.
    pub(in super::super) next_write_result_once: Option<i32>,
    /// The next queue open fails with the lost-controller error, which a verify
    /// of a deleting controller returns before any `EIO` exists.
    pub(in super::super) fail_next_queue_open: bool,
    pub(in super::super) next_submit_result: Option<i32>,
    pub(in super::super) delay_write: bool,
    pub(in super::super) corrupt_next_digest: bool,
    pub(in super::super) invalidate_adoption_token: bool,
    /// Pins the periodic coalescing trigger.
    pub(in super::super) adoption_coalesce_frames: Option<usize>,
    pub(in super::super) drain_pause: Option<Gate>,
    pub(in super::super) flight_adoption_waits: u64,
    /// Skip the pre-park spin, so a test reaches the ring enter with a
    /// completion already posted.
    pub(in super::super) skip_wait_spin: bool,
    /// Whether the ring watches the worker wake.
    pub(in super::super) worker_wake_registered: bool,
    pub(in super::super) largest_close_profile: AdoptProfile,
    /// Discard the next prelease reply, as a session break loses it.
    pub(in super::super) drop_prelease_reply: bool,
    pub(in super::super) lost_prelease: Option<LiveLeased>,
    /// Discard the next plain lease reply.
    pub(in super::super) drop_lease_reply: bool,
    pub(in super::super) lost_lease: Option<LiveLeased>,
}

impl WriterHooks {
    pub(in super::super) fn boundary(name: &'static str) {
        crate::failpoints::write_model::boundary(name);
    }

    pub(in super::super) fn adoption(is_adoption: bool, submitted: bool) {
        crate::failpoints::write_model::adoption(is_adoption, submitted);
    }

    pub(in super::super) fn crashed(&self) -> bool {
        self.crashed
    }

    pub(in super::super) fn fail_lease(&mut self) -> Result<(), TcpError> {
        if std::mem::take(&mut self.fail_next_lease) {
            return Err(TcpError::with_kind(
                std::io::ErrorKind::ConnectionAborted,
                "injected lease failure",
            ));
        }
        Ok(())
    }

    pub(in super::super) fn lose_lease_reply(
        &mut self,
        leased: LiveLeased,
    ) -> Result<LiveLeased, TcpError> {
        if std::mem::take(&mut self.drop_lease_reply) {
            self.lost_lease = Some(leased);
            return Err(TcpError::with_kind(
                std::io::ErrorKind::ConnectionAborted,
                "injected lost lease reply",
            ));
        }
        Ok(leased)
    }

    /// `None`: the owner reserved the extent; this session never learns it, as
    /// a break before the reply does.
    pub(in super::super) fn keep_prelease(&mut self, leased: LiveLeased) -> Option<LiveLeased> {
        if std::mem::take(&mut self.drop_prelease_reply) {
            self.lost_prelease = Some(leased);
            return None;
        }
        Some(leased)
    }

    pub(in super::super) fn close_profile(&mut self, close: bool, profile: AdoptProfile) {
        let largest = &self.largest_close_profile;
        if close && (profile.frames, profile.adopt_ns) > (largest.frames, largest.adopt_ns) {
            self.largest_close_profile = profile;
        }
    }

    pub(in super::super) fn coalesce_frames(&self) -> Option<usize> {
        self.adoption_coalesce_frames
    }

    pub(in super::super) fn fail_queue_open(&mut self) -> Result<(), TcpError> {
        if std::mem::take(&mut self.fail_next_queue_open) {
            return Err(namespace_open_error(
                crate::distributed::nvmeof::live_namespace::controller_lost_error(),
            ));
        }
        Ok(())
    }

    pub(in super::super) fn before_write(&mut self, io: &mut LiveIo) {
        if let Some(errno) = self.next_submit_result.take() {
            io.override_submit_result(errno);
        }
    }

    pub(in super::super) fn override_completion(&mut self, io: &mut LiveIo, id: u64) {
        if let Some(result) = self.next_write_result.take() {
            if result < 0 {
                // A negative errno is the device's verdict on this request, so
                // it keeps failing the page commands of its rewrite too.
                io.fail_write_completions_forever(id, result);
            } else {
                io.override_completion_result(id, result);
            }
        }
        if let Some(result) = self.next_write_result_once.take() {
            // One CQE only: the device reports this once and the rewrite runs.
            io.override_completion_result(id, result);
        }
    }

    pub(in super::super) fn write_submitted(
        &mut self,
        io: &mut LiveIo,
        id: u64,
        offset: u64,
        len: usize,
        skip: bool,
    ) {
        self.holds.write_submitted(io, id, offset, len, skip);
        self.submitted_ids.push(id);
    }

    pub(in super::super) fn delay_write(&mut self, config: Option<&LiveClientConfig>) {
        if std::mem::take(&mut self.delay_write) {
            let timeout_ms = config.map_or(0, |config| config.io_timeout_ms);
            std::thread::sleep(Duration::from_millis(timeout_ms + 1));
        }
    }

    pub(in super::super) fn seal_withheld(&mut self, withheld: bool) {
        if withheld {
            self.packed_seal_withhelds = self.packed_seal_withhelds.saturating_add(1);
        }
    }

    pub(in super::super) fn frame_sealed(&mut self, cursor: u64, segment_bytes: u64, len: usize) {
        self.holds.frame_sealed(cursor % segment_bytes, len);
    }

    pub(in super::super) fn corrupt_digest(&mut self, digest: &mut u32) {
        if std::mem::take(&mut self.corrupt_next_digest) {
            *digest ^= 1;
        }
    }

    pub(in super::super) fn skip_wait_spin(&self) -> bool {
        self.skip_wait_spin
    }

    pub(in super::super) fn move_drain_pause(&mut self, queue: &mut QueueHooks) {
        queue.drain_pause = self.drain_pause.take();
    }

    pub(in super::super) fn wake_registered(&mut self, registered: bool) {
        self.worker_wake_registered = registered;
    }

    pub(in super::super) fn resume_started(&mut self) {
        self.resume_steps = 0;
        self.resume_attempt = 0;
        self.attempt_steps.clear();
        self.close_reprobes = 0;
    }

    /// Each attempt is measured on its own, so the episode's retry never
    /// advances the step count a test asserts on.
    pub(in super::super) fn attempt_started(&mut self, attempt: u32) {
        self.resume_attempt = attempt - 1;
        self.resume_steps = 0;
    }

    pub(in super::super) fn attempt_finished(&mut self) {
        self.attempt_steps.push(self.resume_steps);
    }

    /// Lapse the coordinator lease at a chosen step boundary. The step that
    /// runs next is the one that must observe it.
    pub(in super::super) fn resume_step_done(&mut self) {
        self.resume_steps += 1;
        if let Some((after, validity)) = &self.lapse_lease_after
            && *after == self.resume_steps
        {
            validity.lapse_for_test();
        }
    }

    pub(in super::super) fn before_declaration(&mut self) {
        pass(self.declaration_gate.take());
    }

    pub(in super::super) fn fail_declaration(&mut self) -> Result<(), TcpError> {
        if std::mem::take(&mut self.fail_declare_once) {
            return Err(TcpError::with_kind(
                std::io::ErrorKind::ConnectionAborted,
                "injected declaration break",
            ));
        }
        Ok(())
    }

    pub(in super::super) fn probe_entered(&self) {
        pass(
            self.probe_entry_gate
                .lock()
                .ok()
                .and_then(|mut gate| gate.take()),
        );
    }

    pub(in super::super) fn before_probe(&self) {
        pass(self.probe_gate.lock().ok().and_then(|mut gate| gate.take()));
    }

    pub(in super::super) fn resume_target(&mut self, target: PendingTarget) {
        self.resume_targets.push(target);
    }

    pub(in super::super) fn close_in_progress(&self) {
        if let Some(notify) = &self.close_in_progress {
            let _ = notify.try_send(());
        }
    }

    pub(in super::super) fn close_reprobed(&mut self) {
        self.close_reprobes += 1;
        self.close_in_progress();
    }

    pub(in super::super) fn retime_window(&self, timeout_ms: u64) -> Duration {
        self.retime_window
            .unwrap_or(Duration::from_millis(timeout_ms))
    }
}

impl LeasedWriter {
    /// Flips the current grant's token after a frame was recorded on it.
    pub(in super::super) fn corrupt_adoption_token(&mut self) {
        if std::mem::take(&mut self.hooks.invalidate_adoption_token)
            && let Some(current) = &mut self.current
        {
            current.lease.extent.token[0] ^= 1;
            // The frame really was written to this grant, so its slot keeps
            // naming it: the adoption request must be the exchange that
            // disagrees with the owner, not the local release walk.
            if let Some(slot) = self.slots.back_mut() {
                slot.token = current.lease.extent.token;
            }
        }
    }
}

impl Client {
    /// A model-check child writes local files.
    pub(in super::super) fn select_model_fixture(&mut self) {
        self.live_write_local_fixture |= std::env::var_os("TH_MODEL_CHILD_ROOT").is_some();
    }
}
