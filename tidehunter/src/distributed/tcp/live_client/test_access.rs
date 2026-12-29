//! Observers and arming calls of the write client's tests.

use std::time::Instant;

use super::{
    BreakKind, Extent, LeasedSubmit, LeasedWriter, PendingClose, PendingTarget, Receipts, Slot,
    SlotRing, record_write_timing,
};
use crate::distributed::tcp::{AdoptProfile, Client, DurableBatch, LiveLeased, TcpError};

/// Publishes the counts and timings of the writes between two statistics
/// snapshots of one queue.
pub(super) fn record_write_io(
    counters: &crate::distributed::nvmeof::live_metrics::LiveNvmeCounters,
    before: &crate::distributed::nvmeof::live_io::LiveIoStats,
    after: &crate::distributed::nvmeof::live_io::LiveIoStats,
) {
    use crate::distributed::nvmeof::live_io::WriteStats;
    let (before, after) = (WriteStats::from(before), WriteStats::from(after));
    counters.record_write(
        after
            .completed_write_ops
            .saturating_sub(before.completed_write_ops),
        after
            .completed_write_bytes
            .saturating_sub(before.completed_write_bytes),
    );
    record_write_timing(counters, &before, &after);
}

impl SlotRing {
    /// The frame `offset` places behind the release front.
    pub(super) fn at(&self, offset: usize) -> Option<&Slot> {
        let seq = self.release_seq.checked_add(offset as u64)?;
        if seq >= self.next_seq {
            return None;
        }
        let index = usize::try_from(seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_ref()
    }

    /// Mutable form of [`SlotRing::at`].
    pub(super) fn at_mut(&mut self, offset: usize) -> Option<&mut Slot> {
        let seq = self.release_seq.checked_add(offset as u64)?;
        if seq >= self.next_seq {
            return None;
        }
        let index = usize::try_from(seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_mut()
    }

    pub(super) fn front_mut(&mut self) -> Option<&mut Slot> {
        if self.is_empty() {
            return None;
        }
        let index = usize::try_from(self.release_seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_mut()
    }

    pub(super) fn back_mut(&mut self) -> Option<&mut Slot> {
        let index = self
            .next_seq
            .checked_sub(1)
            .filter(|seq| *seq >= self.release_seq)?;
        self.slots
            .get_mut(usize::try_from(index % self.slots.len() as u64).ok()?)
            .and_then(Option::as_mut)
    }
}

impl LeasedWriter {
    /// The open grant `token` names, if it is still installed.
    fn extent(&self, token: [u8; 16]) -> Option<&Extent> {
        [self.current.as_ref(), self.closing.as_ref()]
            .into_iter()
            .flatten()
            .find(|extent| extent.lease.extent.token == token)
    }
}

impl Client {
    /// Stops admission and drains, within the client's request timeout.
    pub(crate) fn close_live_writer(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), TcpError> {
        let deadline = Instant::now() + self.timeout;
        self.close_live_writer_until(released, deadline)
    }

    pub(crate) fn wait_leased_control(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), TcpError> {
        let result = self.leased_step(BreakKind::Session, "wait_control", |client| {
            client
                .drain_leased_flights(released)
                .and_then(|()| client.wait_leased_adoption())
        });
        if result.is_err() {
            self.live_write_failed = true;
        }
        result
    }

    pub(crate) fn submit_and_drain_leased_group(
        &mut self,
        epoch: u64,
        batches: impl crate::distributed::group::IntoFrameBatches,
    ) -> Result<Vec<DurableBatch>, TcpError> {
        let LeasedSubmit::Submitted(id) = self.submit_leased_group(epoch, batches, true)? else {
            return Err(TcpError::new("test group unexpectedly deferred"));
        };
        let mut released = Vec::new();
        self.drain_leased_flights(&mut released)?;
        if released.len() != 1 || released[0].0 != id {
            return Err(TcpError::new("test group release differs"));
        }
        Ok(released.remove(0).1.into_vec())
    }

    /// Whether the completion queue holds an entry to harvest. One acquire load
    /// of the ring tail; the poll loop's ground truth between two slices.
    pub(super) fn leased_completion_ready(&mut self) -> bool {
        self.live_writer
            .as_mut()
            .is_some_and(|writer| writer.io.completion_ready())
    }

    /// A fail-stop from now on stands for a crash of the coordinator.
    pub(crate) fn leased_test_crash(&mut self) {
        self.live_leased.hooks.crashed = true;
    }

    pub(crate) fn leased_test_fail_next_lease(&mut self) {
        self.live_leased.hooks.fail_next_lease = true;
    }

    pub(crate) fn leased_test_lapse_lease(&self) {
        if let Some(validity) = &self.lease_validity {
            validity.lapse_for_test();
        }
    }

    pub(crate) fn leased_test_skip_wait_spin(&mut self, skip: bool) {
        self.live_leased.hooks.skip_wait_spin = skip;
    }
    /// Seed the leased write span estimate. `None` restores the no-history
    /// state, where the expected-completion gate never spins.
    pub(crate) fn leased_test_seed_write_span(&mut self, nanos: Option<u64>) {
        self.live_leased.leased_write_span_ewma_ns = nanos;
    }
    pub(crate) fn leased_test_frontier(&self) -> (u64, bool, bool) {
        (
            self.live_leased
                .current
                .as_ref()
                .map_or(0, |current| current.written_end),
            self.live_leased.current.is_some(),
            self.live_leased.pending.is_some(),
        )
    }
    /// Passive byte frontiers: CQ-complete and released.
    pub(crate) fn leased_test_completion_prefixes(&self) -> (u64, u64) {
        // Base the walk on the grant that owns the release front: while a
        // rollover's closing slots are still owed, the successor's
        // `written_end` is already at its start and not comparable with them.
        let released = match self.live_leased.slots.front() {
            Some(slot) => self
                .live_leased
                .extent(slot.token)
                .map_or(0, |extent| extent.written_end),
            None => self
                .live_leased
                .current
                .as_ref()
                .or(self.live_leased.closing.as_ref())
                .map_or(0, |extent| extent.written_end),
        };
        let mut completed = released;
        for slot in self
            .live_leased
            .slots
            .iter()
            .take_while(|slot| slot.completed)
        {
            completed = slot.end;
        }
        (completed, released)
    }
    pub(crate) fn leased_test_ahead_state(&self) -> (bool, bool) {
        (
            self.live_leased.closing.is_some(),
            self.live_leased.next.is_some(),
        )
    }
    /// Lose the next prelease reply: the owner keeps the reservation and this
    /// client never records it, as a session break before the reply does.
    pub(crate) fn leased_test_drop_next_prelease_reply(&mut self) {
        self.live_leased.hooks.drop_prelease_reply = true;
    }
    pub(crate) fn leased_test_drop_next_lease_reply(&mut self) {
        self.live_leased.hooks.drop_lease_reply = true;
    }
    pub(crate) fn leased_test_lost_lease(&mut self) -> Option<LiveLeased> {
        self.live_leased.hooks.lost_lease.take()
    }
    /// The prelease reply a test lost, if one was lost.
    pub(crate) fn leased_test_lost_prelease(&self) -> Option<LiveLeased> {
        self.live_leased.hooks.lost_prelease.clone()
    }
    pub(crate) fn leased_test_largest_close_profile(&self) -> AdoptProfile {
        self.live_leased.hooks.largest_close_profile
    }
    pub(crate) fn leased_test_packed_seal_withhelds(&self) -> u64 {
        self.live_leased.hooks.packed_seal_withhelds
    }
    pub(crate) fn leased_test_slots_len(&self) -> usize {
        self.live_leased.slots.len()
    }
    pub(crate) fn leased_test_packed_inflight_len(&self) -> usize {
        self.live_leased.packed.inflight.len()
    }
    pub(crate) fn leased_test_packed_waits_len(&self) -> usize {
        self.live_leased.packed_waits.len()
    }
    pub(crate) fn leased_test_set_window(&mut self, window: usize) {
        self.live_config.as_mut().unwrap().leased_write_window = Some(window);
        self.live_leased.completions.reserve(window);
    }
    /// Pin the periodic adoption trigger to one frame. Tests of the worker's
    /// harvest, failure and close machinery then see one request per frame, as
    /// before coalescing; the policy itself has its own test.
    pub(crate) fn leased_test_coalesce_every_frame(&mut self) {
        self.live_leased.hooks.adoption_coalesce_frames = Some(1);
    }
    pub(crate) fn leased_test_no_window(&mut self, max_inflight_requests: usize) {
        let mut config = self.live_config.clone().unwrap();
        config.leased_write_window = None;
        config.max_inflight_requests = max_inflight_requests;
        self.configure_live_nvme(
            &config,
            crate::distributed::remote_db::RemoteDatabaseConfig::MAX_OWNER_APPEND_OCCUPANCY,
        )
        .unwrap();
    }
    pub(crate) fn leased_test_single_batch_groups(&mut self) {
        self.expected.group_limits.max_batches = 1;
    }
    /// Write CQEs the queue has reaped, held ones included. Published
    /// counters advance only when a completion is delivered.
    pub(crate) fn leased_test_reaped_writes(&self) -> u64 {
        self.live_writer
            .as_ref()
            .map_or(0, |writer| writer.io.stats().completed_write_ops)
    }
    /// A negative result is the device's verdict on flight `id`, so it keeps
    /// failing the page commands of its `EIO` rewrite too; a short positive
    /// result is reported once.
    pub(crate) fn leased_test_fail_flight(&mut self, id: u64, result: i32) {
        let io = &mut self.live_writer.as_mut().unwrap().io;
        if result < 0 {
            io.fail_write_completions_forever(id, result);
        } else {
            io.override_completion_result(id, result);
        }
    }
    /// Report `result` on the next frame write's CQE. A negative result is the
    /// device's verdict, so the frame's `EIO` rewrite fails too; a short
    /// positive result is reported once.
    pub(crate) fn leased_test_fail_write(&mut self, result: i32) {
        self.live_leased.hooks.next_write_result = Some(result);
    }
    /// Report `result` on the next frame write's first CQE only, as a
    /// transient device answer: a negative result starts the rewrite.
    pub(crate) fn leased_test_fail_write_once(&mut self, result: i32) {
        self.live_leased.hooks.next_write_result_once = Some(result);
    }
    /// Make the next queue open report a controller the kernel stopped, as the
    /// namespace verify does when it reads a `deleting` state.
    pub(crate) fn leased_test_fail_next_queue_open(&mut self) {
        self.live_leased.hooks.fail_next_queue_open = true;
    }
    /// Test only: run `wait` at the write queue's namespace-open point before
    /// opening the fixture namespace.
    pub(crate) fn leased_test_late_namespace_wait(
        &mut self,
        wait: std::sync::Arc<dyn Fn(Instant) -> std::io::Result<()> + Send + Sync>,
    ) {
        self.late_namespace_wait = Some(wait);
    }
    /// Fail the next submission before any SQE, as a lost controller does.
    pub(crate) fn leased_test_fail_submit(&mut self, errno: i32) {
        self.live_leased.hooks.next_submit_result = Some(errno);
    }
    /// Override the controller-lost probe on the bound queue, so a local-file
    /// fixture drives the `EIO` classes without a kernel target.
    pub(crate) fn leased_test_controller_lost(&mut self, lost: bool) {
        self.live_writer.as_mut().unwrap().hooks.controller_lost = Some(lost);
    }
    /// Enable the write resume with no reaper: a local-file queue owns no
    /// kernel controller, so the fixture path drains it inline.
    pub(crate) fn leased_test_resume(&mut self, enabled: bool) {
        self.set_resume_writes(enabled, None);
    }
    /// Replace the window a session resume grants the outstanding work, so a
    /// test reaches the next expiry without waiting on it. `None` keeps
    /// `io_timeout_ms`.
    pub(crate) fn leased_test_set_retime_window(&mut self, window: std::time::Duration) {
        self.live_leased.hooks.retime_window = Some(window);
    }
    /// Extents the last resumes probed, in probe order, as `"closing"` or
    /// `"current"`.
    pub(crate) fn leased_test_resume_targets(&self) -> Vec<&'static str> {
        self.live_leased
            .hooks
            .resume_targets
            .iter()
            .map(|target| match target {
                PendingTarget::Closing => "closing",
                PendingTarget::Current | PendingTarget::Prelease => "current",
            })
            .collect()
    }
    /// Every completion id a write command used, in submission order.
    pub(crate) fn leased_test_submitted_ids(&self) -> &[u64] {
        &self.live_leased.hooks.submitted_ids
    }
    /// Steps each attempt of the last resume completed, in attempt order.
    pub(crate) fn leased_test_attempt_steps(&self) -> &[u32] {
        &self.live_leased.hooks.attempt_steps
    }
    /// Rounds a resume re-probed a close the owner was still executing.
    pub(crate) fn leased_test_close_reprobes(&self) -> u32 {
        self.live_leased.hooks.close_reprobes
    }
    /// Notify this channel once per declaration close the owner reports as in
    /// progress, so a test can release a paused owner close at that moment.
    pub(crate) fn leased_test_notify_close_in_progress(
        &mut self,
        notify: std::sync::mpsc::SyncSender<()>,
    ) {
        self.live_leased.hooks.close_in_progress = Some(notify);
    }
    /// Fail the next declaration step with a transient break, so a test can see
    /// the episode's retry heal it.
    pub(crate) fn leased_test_fail_declare_once(&mut self) {
        self.live_leased.hooks.fail_declare_once = true;
    }
    /// Announce the declaration step on `entered`, then wait on `release`
    /// before it runs, so a test can place the owner in a state that is
    /// otherwise a race to enter.
    pub(crate) fn leased_test_pause_before_declaration(
        &mut self,
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        self.live_leased.hooks.declaration_gate = Some((entered, release));
    }
    /// Announce the first resume probe on `entered`, then wait on `release`
    /// before it runs. The session is already rebuilt, so a test can start an
    /// owner close that is still executing when the resume re-issues it.
    pub(crate) fn leased_test_pause_before_resume_probe(
        &mut self,
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        if let Ok(mut gate) = self.live_leased.hooks.probe_gate.lock() {
            *gate = Some((entered, release));
        }
    }
    /// Announce the first resume probe after its entry lease check, then wait
    /// on `release` before the probe budget is chosen. A test sets the lease
    /// window here without racing the setup.
    pub(crate) fn leased_test_pause_after_probe_entry(
        &mut self,
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        if let Ok(mut gate) = self.live_leased.hooks.probe_entry_gate.lock() {
            *gate = Some((entered, release));
        }
    }
    /// Lapse `validity` once `steps` resume steps of one resume have completed,
    /// so the test decides the step that must observe the lapse.
    pub(crate) fn leased_test_lapse_lease_after_step(
        &mut self,
        steps: u32,
        validity: std::sync::Arc<crate::distributed::remote_db::coordinator_lease::LeaseValidity>,
    ) {
        self.live_leased.hooks.lapse_lease_after = Some((steps, validity));
    }
    /// `(offset, len)` of every write this queue accepted, in order.
    pub(crate) fn leased_test_write_submissions(&self) -> Vec<(u64, usize)> {
        self.live_writer
            .as_ref()
            .map(|writer| writer.io.submitted_writes().to_vec())
            .unwrap_or_default()
    }
    /// Number of recorded frame prefixes on the current extent.
    pub(crate) fn leased_test_prefix_count(&self) -> usize {
        self.live_leased
            .current
            .as_ref()
            .map_or(0, |extent| extent.prefixes.len())
    }
    /// `(extent start, cursor, written end, adopted end)` of the current extent.
    pub(crate) fn leased_test_extent_ends(&self) -> Option<(u64, u64, u64, u64)> {
        self.live_leased.current.as_ref().map(|extent| {
            (
                extent.lease.extent.start,
                extent.cursor(),
                extent.written_end,
                extent.adopted.end,
            )
        })
    }
    /// Record a final close whose reply this client never validated, as a lost
    /// reply or a transient failure leaves it.
    pub(crate) fn leased_test_mark_close_in_flight(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
    ) {
        self.live_leased.pending_close = Some(PendingClose {
            target: PendingTarget::Current,
            epoch,
            token,
            through,
        });
    }
    pub(crate) fn leased_test_mark_closing_close_in_flight(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
    ) {
        self.live_leased.pending_close = Some(PendingClose {
            target: PendingTarget::Closing,
            epoch,
            token,
            through,
        });
    }
    pub(crate) fn leased_test_timeout_write(&mut self) {
        if let Some(config) = &mut self.live_config {
            // Not 1 ms: the deadline must still admit the submission when a
            // parallel debug test competes for the CPU. The delayed write then
            // expires it after the SQE is in the ring, which is the premise.
            config.io_timeout_ms = 50;
        }
        self.live_leased.hooks.delay_write = true;
    }
    pub(crate) fn leased_test_pause_drain(
        &mut self,
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        self.live_leased.hooks.drain_pause = Some((entered, release));
    }
    pub(crate) fn leased_test_note_flight_adoption_wait(&mut self) {
        self.live_leased.hooks.flight_adoption_waits += 1;
    }
    pub(crate) fn leased_test_flight_adoption_waits(&self) -> u64 {
        self.live_leased.hooks.flight_adoption_waits
    }
    pub(crate) fn leased_test_forget_extent_for_drain(&mut self) {
        self.live_leased.current = None;
        self.live_leased.closing = None;
        self.live_leased.next = None;
        self.live_leased.pending = None;
    }
    pub(crate) fn leased_test_corrupt_adoption(&mut self, bad_token: bool) {
        if bad_token {
            self.live_leased.hooks.invalidate_adoption_token = true;
        } else {
            self.live_leased.hooks.corrupt_next_digest = true;
        }
    }
}
