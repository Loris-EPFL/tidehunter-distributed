//! Caller-run sealer turns: the run-to-completion leased write path.
//!
//! Design: `checkpoint-work/handoff-2026-11-17/local-reports/InlineSubmit-design.md`
//! (branch `wave3/76-inline-submit`). Sealing is a token, not a thread: the
//! owner worker holds the token across its turns and releases it only at the
//! idle-park point; a caller that pushed READY takes the token with `try_lock`
//! and runs the same turn body inline while the worker is idle. Exactly one
//! sealer exists at any time. The lease-cursor CAS, the CQE-as-durability
//! proof and the publication order are unchanged in both modes.
//!
//! Lock order: sealer token, then the owner `Client` mutex, then the
//! publication lock inside `try_inline`. The worker takes them in this order;
//! no holder of a later lock takes an earlier one.

use super::super::{
    DurableBatch, FirstFailure, LeasedMembers, LeasedPermits, LocalDbError, WorkerItem,
    first_unresolved_leased, record_first_failure, release_leased_replies, trace_worker_dequeue,
};
use super::completion::{AppendCompletion, WorkerAccounting};
use super::owner_queue::OwnerQueue;
use super::worker::leased_failure_stage;
use super::worker_group::{GroupDrain, WorkerPolicy, ready_left, take_ready_group};
use crate::distributed::codec::CompleteBatch;
use crate::distributed::tcp::{Client, LeasedSubmit, LiveGroupBudget, TcpError};
use crate::distributed::write_timeline::WriteTimeline;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(test)]
use std::sync::mpsc;

/// The sealer token and the shared state of caller-run turns. One thread
/// holds the token at a time: the owner worker across its turns (released
/// only at the idle park), or one caller for one inline turn.
pub(in crate::distributed::remote_db) struct InlineSubmitState {
    /// The sealer token. Held for the whole of a sealer turn; a caller takes
    /// it with `try_lock` after pushing READY.
    token: parking_lot::Mutex<()>,
    /// True while the worker is parked at (or heading to) its idle park: set
    /// before the worker releases the token there, cleared after it
    /// re-acquires. A push site that finds the token busy wakes the worker
    /// only when this is set: unset with a busy token means the worker itself
    /// holds it and rechecks the queue before its next park. SeqCst pairs
    /// with the push site's token observation (design §3).
    worker_parked: AtomicBool,
    /// True while a write-profile capture is armed: profile bookkeeping is
    /// worker-only, so inline turns stand down. Relaxed: a stale read only
    /// routes one turn to the worker, which is always correct.
    profile_active: AtomicBool,
    /// Caller-run handoff to the worker: groups the inline frame could not
    /// carry, and a sealed frame `submit_leased_group` deferred. The worker
    /// takes both at the top of its next turn (design §2).
    handoff: parking_lot::Mutex<InlineHandoff>,
    /// The worker's drain bound, identical to its turn bound.
    queue_capacity: usize,
    policy: Arc<WorkerPolicy>,
    completion: Arc<dyn AppendCompletion>,
    accounting: Arc<WorkerAccounting>,
    failure: Arc<AtomicBool>,
    first_failure: Arc<OnceLock<FirstFailure>>,
    /// Diagnostics: caller-run turns executed, frames they submitted, and
    /// attempts that stood down. Relaxed: nothing is ordered against them.
    inline_turns: AtomicU64,
    inline_submitted: AtomicU64,
    inline_fallbacks: AtomicU64,
    /// Test-only one-shot gate inside the inline drain loop: the turn signals
    /// `entered` before its next `take_ready_group` and waits for `resume`.
    /// A test uses it to make the drain see groups other callers pushed while
    /// the turn was paused. Mirrors the worker's `before_submit` seam.
    #[cfg(test)]
    drain_gate: parking_lot::Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
}

/// What a caller-run turn leaves for the worker. Both parts are taken at the
/// top of the worker's next turn, under the token.
pub(super) struct InlineHandoff {
    /// Groups the inline frame could not carry (budget or inbox-room cap).
    /// They are older than any entry the ring still holds, so the worker puts
    /// them at the front of its queued stream.
    pub(super) groups: Vec<WorkerItem>,
    /// A sealed frame the submit deferred. The worker retries it as its own
    /// `deferred` frame; the inline caller has no deferred state.
    pub(super) deferred: Option<(u64, Vec<CompleteBatch>, LeasedMembers)>,
}

impl InlineSubmitState {
    pub(in crate::distributed::remote_db) fn new(
        queue_capacity: usize,
        policy: Arc<WorkerPolicy>,
        completion: Arc<dyn AppendCompletion>,
        accounting: Arc<WorkerAccounting>,
        failure: Arc<AtomicBool>,
        first_failure: Arc<OnceLock<FirstFailure>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            token: parking_lot::Mutex::new(()),
            worker_parked: AtomicBool::new(false),
            profile_active: AtomicBool::new(false),
            handoff: parking_lot::Mutex::new(InlineHandoff {
                groups: Vec::new(),
                deferred: None,
            }),
            queue_capacity,
            policy,
            completion,
            accounting,
            failure,
            first_failure,
            inline_turns: AtomicU64::new(0),
            inline_submitted: AtomicU64::new(0),
            inline_fallbacks: AtomicU64::new(0),
            #[cfg(test)]
            drain_gate: parking_lot::Mutex::new(None),
        })
    }

    /// Try to become the sealer for one inline turn. `None` means the token
    /// is held: the worker is mid-turn (`worker_parked` clear) or another
    /// caller is inline (set).
    pub(super) fn try_seal(&self) -> Option<parking_lot::MutexGuard<'_, ()>> {
        self.token.try_lock()
    }

    /// The worker's blocking lock, taken once at thread start and held
    /// across turns.
    pub(super) fn lock_sealer(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.token.lock()
    }

    /// Records the worker's idle-park state around the token release.
    pub(super) fn note_worker_parked(&self, parked: bool) {
        self.worker_parked.store(parked, Ordering::SeqCst);
    }

    pub(super) fn worker_parked(&self) -> bool {
        self.worker_parked.load(Ordering::SeqCst)
    }

    /// Inline turns stand down while a profile capture is armed.
    pub(super) fn set_profile_active(&self, active: bool) {
        self.profile_active.store(active, Ordering::Relaxed);
    }

    pub(super) fn profile_active(&self) -> bool {
        self.profile_active.load(Ordering::Relaxed)
    }

    /// Diagnostics counters: (turns executed, frames submitted, attempts
    /// that stood down). Test-only: production keeps no reader.
    #[cfg(test)]
    pub(super) fn inline_counters(&self) -> (u64, u64, u64) {
        (
            self.inline_turns.load(Ordering::Relaxed),
            self.inline_submitted.load(Ordering::Relaxed),
            self.inline_fallbacks.load(Ordering::Relaxed),
        )
    }

    /// Test-only: poisons the shared stream-failure flag so the next write
    /// is refused before the push site admits it (TST-3 seam).
    #[cfg(test)]
    pub(super) fn poison_stream_for_test(&self) {
        self.failure.store(true, Ordering::Release);
    }

    /// Arms the one-shot drain gate (test only).
    #[cfg(test)]
    pub(super) fn arm_drain_gate(&self, gate: (mpsc::SyncSender<()>, mpsc::Receiver<()>)) {
        *self.drain_gate.lock() = Some(gate);
    }

    /// Takes the armed drain gate, if any (test only).
    #[cfg(test)]
    fn take_drain_gate(&self) -> Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)> {
        self.drain_gate.lock().take()
    }

    /// True while the worker owes a caller-run handoff: an inline turn stands
    /// down so the worker takes the handoff first.
    pub(super) fn handoff_pending(&self) -> bool {
        let handoff = self.handoff.lock();
        !handoff.groups.is_empty() || handoff.deferred.is_some()
    }

    /// The worker takes the caller-run handoff at the top of its turn.
    pub(super) fn take_handoff(&self) -> InlineHandoff {
        let mut handoff = self.handoff.lock();
        InlineHandoff {
            groups: std::mem::take(&mut handoff.groups),
            deferred: handoff.deferred.take(),
        }
    }

    fn handoff_groups(&self, groups: VecDeque<WorkerItem>) {
        let mut handoff = self.handoff.lock();
        handoff.groups.extend(groups);
    }

    fn handoff_deferred(&self, deferred: (u64, Vec<CompleteBatch>, LeasedMembers)) {
        let mut handoff = self.handoff.lock();
        handoff.deferred = Some(deferred);
    }

    /// Fail-stop mirror of the worker's leased-error paths: poison the
    /// writer, record the first failure with the oldest unresolved frame and
    /// release the failure to the authority.
    fn fail_stop(&self, client: &mut Client, error: &TcpError) {
        client.record_live_write_error();
        let stage = leased_failure_stage(client, "live_group");
        record_first_failure(
            &self.first_failure,
            Some(self.policy.storage.partition),
            first_unresolved_leased(client, None),
            stage,
            error,
        );
        self.failure.store(true, Ordering::Release);
    }
}

/// The budget and seal decision of one sealer turn, shared by the worker
/// turn and a caller-run inline turn so both make identical decisions
/// (design §9). `waited_us` is the adaptive-seal wait clock: the worker
/// passes its `seal_wait_since` elapsed time (zero when `max_wait_us == 0`);
/// an inline turn passes zero because it never paces.
pub(super) struct SealerDecision {
    pub(super) take: usize,
    pub(super) frame_full: bool,
    pub(super) seal_now: bool,
}

pub(super) fn seal_decision(
    client: &Client,
    policy: &WorkerPolicy,
    queued: &VecDeque<WorkerItem>,
    epoch: u64,
    waited_us: u64,
) -> SealerDecision {
    let budget = client.live_group_budget();
    let mut take = 0usize;
    let mut count = 0usize;
    let mut frame_full = false;
    let mut payload = LiveGroupBudget::EMPTY_PAYLOAD;
    for command in queued {
        let WorkerItem::Append(batches, _) = command else {
            break;
        };
        if batches[0].version().epoch != epoch {
            break;
        }
        match budget.extend(count, payload, batches) {
            Some((next_count, next_payload)) => {
                count = next_count;
                payload = next_payload;
                take += 1;
            }
            // The first group is sent alone even if it exceeds the budget,
            // so the owner reports the real limit error.
            None if take == 0 => {
                take = 1;
                break;
            }
            None => {
                frame_full = true;
                break;
            }
        }
    }
    // A frame at its member cap cannot grow even when no further group is
    // queued to prove it.
    frame_full |= count >= budget.max_batches();
    // S6 adaptive seal (design note §5.5-§5.6). `unresolved` counts this
    // owner's READY groups plus the members of every frame still in flight:
    // the caller occupancy the coalescing bound divides by `p_min`. The
    // bound is structural, not a timer.
    let unresolved = queued
        .iter()
        .map(|item| match item {
            WorkerItem::Append(batches, _) => batches.len(),
            WorkerItem::Control(_) => 0,
        })
        .sum::<usize>()
        .saturating_add(client.leased_members_in_flight());
    let k_target = policy.seal.k_target(unresolved, client.leased_seal_limit());
    let seal_now = take != 0
        && client.leased_seal_now(k_target, policy.seal.max_wait_us, frame_full, waited_us);
    SealerDecision {
        take,
        frame_full,
        seal_now,
    }
}

/// What one caller-run sealer turn left for the push site.
pub(super) struct InlineTurnOutcome {
    /// True when the worker must take over: a frame was submitted, ring
    /// work, handoff or credit remains, or a precondition failed and the
    /// worker must run the turn.
    pub wake: bool,
}

/// Runs one caller-run sealer turn. The caller holds the sealer token and
/// the owner `Client` mutex. Mirrors the worker's leased section: drain,
/// the shared budget/seal decision, permit, submit, the own-CQE wait,
/// harvest and inline publication. Every drained group ends in the frame,
/// in the handoff slot or in an unknown reply; no `GroupCompletion` is
/// dropped silently and no ring entry is stranded (design §2).
///
/// # Errors
///
/// Never returns `Err`: a transport or queue failure fail-stops the stream
/// exactly like the worker's paths and reports through `InlineTurnOutcome`.
pub(super) fn run_inline_turn(
    state: &InlineSubmitState,
    client: &mut Client,
    queue: &OwnerQueue,
    write_timeline: &WriteTimeline,
) -> InlineTurnOutcome {
    let partition = state.policy.storage.partition;
    // Precondition stand-downs (design §2). The worker's idle gate already
    // implies most of these; they are re-checked because the token can be
    // taken a moment after the park decision, and a handoff waits for the
    // worker to take it.
    if state.failure.load(Ordering::Acquire)
        || state.profile_active()
        || state.handoff_pending()
        || queue.controls_pending()
        || client.leased_flights_in_flight() != 0
        || client.has_pending_io()
        || client.leased_adoption_pending()
        || !client.live_nvme_configured()
    {
        state.inline_fallbacks.fetch_add(1, Ordering::Relaxed);
        return InlineTurnOutcome { wake: true };
    }
    // Drain. The caller cannot poll the control channel, so the bound is the
    // allocation snapshot. The counter check runs inside the same owner.order
    // section as the capture: a control sent before the capture is counted
    // (the send increments under owner.order), and a control sent after it
    // has a fence at or above the captured bound, which the drain can never
    // cross. The early check above is a cheap pre-filter, not the fence.
    let (snapshot, controls_pending) = queue.capture_order(|next| (next, queue.controls_pending()));
    if controls_pending {
        state.inline_fallbacks.fetch_add(1, Ordering::Relaxed);
        return InlineTurnOutcome { wake: true };
    }
    state.inline_turns.fetch_add(1, Ordering::Relaxed);
    let mut queued: VecDeque<WorkerItem> = VecDeque::new();
    let mut credit_blocked = false;
    for _ in 0..state.queue_capacity + state.policy.append_occupancy {
        #[cfg(test)]
        if let Some((entered, resume)) = state.take_drain_gate() {
            let _ = entered.send(());
            let _ = resume.recv();
        }
        match take_ready_group(
            client,
            queue,
            snapshot,
            false,
            &state.policy,
            &state.accounting,
            &state.completion,
        ) {
            Ok(GroupDrain::Ready(group)) => {
                trace_worker_dequeue(write_timeline, partition, &group);
                queued.push_back(group);
            }
            Ok(GroupDrain::Empty) => break,
            Ok(GroupDrain::CreditBlocked) => {
                credit_blocked = true;
                break;
            }
            Err(error) => {
                record_first_failure(
                    &state.first_failure,
                    Some(partition),
                    None,
                    "owner_queue",
                    &error,
                );
                state.failure.store(true, Ordering::Release);
                // Groups drained before the failure never reached a slot:
                // answer them, or their callers hang. This runs before
                // `completion.failed`, which takes ownership of the error.
                answer_queued_unknown(queued, &error.to_string());
                state.completion.failed(partition, &[], error);
                return InlineTurnOutcome { wake: true };
            }
        }
    }
    if queued.is_empty() {
        return InlineTurnOutcome {
            wake: credit_blocked,
        };
    }
    // The drain only takes appends: controls arrive on the worker's channel,
    // which a caller never polls.
    let epoch = match queued.front() {
        Some(WorkerItem::Append(batches, _)) => batches[0].version().epoch,
        Some(WorkerItem::Control(_)) | None => {
            unreachable!("the inline drain yields append groups only")
        }
    };
    // The shared seal decision: identical inputs and identical outcome as
    // the worker's turn. With zero flights the predicate seals at the
    // latency floor, so the hold branch is unreachable and no pacing state
    // is needed.
    let decision = seal_decision(client, &state.policy, &queued, epoch, 0);
    if !decision.seal_now {
        // Unreachable with zero flights; a future policy that paces here
        // hands the groups to the worker instead of stranding them.
        state.handoff_groups(queued);
        return InlineTurnOutcome { wake: true };
    }
    // Publication admission, as the worker's: room first, then the permit.
    // The worker's publish-first retry path owns room==0; the inline caller
    // hands the groups to the worker instead of parking.
    let owner = state.policy.storage.partition;
    let room = state.completion.publication_room(owner);
    if room == 0 {
        state.handoff_groups(queued);
        return InlineTurnOutcome { wake: true };
    }
    let take = decision.take.min(room);
    let Some(permit) = state.completion.reserve(owner, take) else {
        state.handoff_groups(queued);
        return InlineTurnOutcome { wake: true };
    };
    let mut members: LeasedMembers = Vec::with_capacity(take);
    let mut merged = Vec::new();
    for _ in 0..take {
        let Some(WorkerItem::Append(batches, reply)) = queued.pop_front() else {
            unreachable!("append queue front changed");
        };
        members.push((batches[0].version(), batches.len(), reply));
        if merged.is_empty() {
            // Transfer the first command's allocation with its batches.
            merged = batches;
        } else {
            merged.extend(batches);
        }
    }
    // The cohort token of every put in this frame rides its group completion,
    // so a merge cannot lose it.
    let sampled = members
        .iter()
        .any(|(_, _, completion)| completion.sampled());
    // READY entries before the first ordered control: no control fence
    // exists for a caller-run turn (the precondition refused pending
    // controls), so the bound is unbounded.
    let left = ready_left(queue, u64::MAX, &state.policy, &queued);
    match client.submit_leased_group(
        epoch,
        merged,
        write_timeline,
        partition,
        queued.is_empty(),
        sampled,
    ) {
        Ok(LeasedSubmit::Submitted(id)) => {
            state.inline_submitted.fetch_add(1, Ordering::Relaxed);
            // The frame's reservations stay in the client queue; the worker
            // drains them at the top of its next turn (design §1).
            if let Some(counters) = client.live_counters() {
                counters.record_submit_ready_left(left, decision.frame_full);
                counters.record_leased_frame_shape(
                    members.len() as u64,
                    client.leased_flights_in_flight() as u64,
                );
            }
            // The frame's caller handles live in its slot from here until
            // the release walk exports them with its receipts.
            if let Err((members, error)) = client.attach_leased_members(id, members) {
                // Mirror the worker's slot-attachment failure: every caller
                // is answered unknown and the stream fail-stops.
                let message = error.to_string();
                for (version, _, reply) in members {
                    let _ = reply.send(Err(LocalDbError::unknown(version, &message)));
                }
                // The groups the frame could not carry never reached a
                // slot: answer them too, or their callers hang.
                answer_queued_unknown(queued, &message);
                state.fail_stop(client, &error);
                return InlineTurnOutcome { wake: true };
            }
            // Run to completion: wait for this frame's completion, harvest
            // it and publish inline on the caller's thread. The frame is
            // the only flight (the precondition held zero flights and one
            // frame went out), so a non-empty release walk is this frame's.
            // The loop is bounded by the slot deadline checked inside
            // `progress_leased_flights` (ITR-9: the deadline terminates it).
            let mut released: Vec<(u64, Vec<DurableBatch>)> = Vec::new();
            loop {
                if let Err(error) =
                    client.progress_leased_flights(&mut released, Some(write_timeline))
                {
                    // The frame's members live in its slot and the teardown
                    // walk resolves them; the uncarried groups never did,
                    // so answer them before fail-stopping.
                    answer_queued_unknown(queued, &error.to_string());
                    state.fail_stop(client, &error);
                    return InlineTurnOutcome { wake: true };
                }
                if !released.is_empty() {
                    break;
                }
                if let Err(error) = client.wait_leased_flights(false) {
                    answer_queued_unknown(queued, &error.to_string());
                    state.fail_stop(client, &error);
                    return InlineTurnOutcome { wake: true };
                }
            }
            let mut permits: LeasedPermits = VecDeque::new();
            permits.push_back((id, permit));
            if let Err(error) = release_leased_replies(
                &mut released,
                client.take_released_members(),
                &mut permits,
                write_timeline,
            ) {
                answer_queued_unknown(queued, &error.to_string());
                state.fail_stop(client, &error);
                return InlineTurnOutcome { wake: true };
            }
            // Groups the frame could not carry go to the worker at the front
            // of its stream: they are older than any entry the ring holds.
            if !queued.is_empty() {
                state.handoff_groups(queued);
            }
            InlineTurnOutcome { wake: true }
        }
        Ok(LeasedSubmit::Deferred(batches)) => {
            // The submit deferred the frame (retention, extent switch or a
            // slot limit): hand it to the worker's deferred retry, and the
            // uncarried groups with it. The deferred frame is older, and
            // the worker submits new groups only while its `deferred` is
            // `None`, so the retry order stays correct. The inline caller
            // has no deferred state, and nothing may be dropped silently.
            state.handoff_deferred((epoch, batches, members));
            state.handoff_groups(queued);
            InlineTurnOutcome { wake: true }
        }
        Err(error) => {
            // Mirror the worker's submit-error path: answer every member
            // unknown, then fail-stop. The worker parks these members in its
            // `deferred` for the teardown walk; the inline caller answers
            // them here because no teardown walk will see them. The
            // uncarried groups are answered too.
            let message = error.to_string();
            for (version, _, reply) in members {
                let _ = reply.send(Err(LocalDbError::unknown(version, &message)));
            }
            answer_queued_unknown(queued, &message);
            state.fail_stop(client, &error);
            InlineTurnOutcome { wake: true }
        }
    }
}

/// Answers every group a fail-stopping inline turn could not carry as
/// unknown. The stream is poisoned and no teardown walk will see groups
/// that never reached a slot, so dropping them silently would hang their
/// callers.
pub(super) fn answer_queued_unknown(queued: VecDeque<WorkerItem>, message: &str) {
    for item in queued {
        // The inline drain yields append groups only; a control here would
        // be a caller bug with no sender to answer.
        let WorkerItem::Append(batches, reply) = item else {
            continue;
        };
        let _ = reply.send(Err(LocalDbError::unknown(batches[0].version(), message)));
    }
}
