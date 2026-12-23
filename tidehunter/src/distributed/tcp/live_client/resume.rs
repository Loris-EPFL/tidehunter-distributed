//! W1: resume a leased write after a transient transport break.
//!
//! A break of the coordinator's connection to one owner WAL, while that owner
//! process keeps running and its coordinator lease stays valid, reconnects the
//! control session, asks the owner how far each open extent is adopted, and
//! rewrites only the frames the owner did not adopt as identical bytes at
//! identical offsets. Every other failure still fail-stops.
//!
//! The rewrite is safe because this coordinator is the only writer of the
//! extent's byte range: the payload is a fixed-offset overwrite of whole
//! aligned blocks, and the owner's adoption frontier is prefix-monotone, so a
//! repeat below it is a no-op and a repeat above it is the first execution.
//! The receipt digest the owner recomputes during adoption then proves that the
//! rewritten bytes were identical (design W1, sections 4 and 5).
//!
//! Bounds: one reconnect after the first break (`MAX_RESUME_ATTEMPTS`), at most
//! three resumes without an adopted frame between them
//! (`MAX_CONSECUTIVE_RESUMES`), and one absolute ceiling of `2 x io_timeout_ms`
//! (D-W1-5). The ceiling is the caller's promised bound, not a copy of the
//! lease: every state-changing step computes
//! `min(ceiling, lease.admitted_until()) - now` from the live lease stamp, so a
//! renewal during the episode extends the window up to the ceiling while a real
//! lapse still refuses the next step. The read-only frontier probe is the one
//! exception: it is capped by the ceiling alone, so a slow but alive owner is
//! waited out instead of failing the resume at the lease's remaining window.
//! The probe changes no owner state, so it may outlive a lease that lapses
//! while it waits; every later state-changing step rechecks the lease before it
//! writes, so no write lands after a lapse. Each control exchange is
//! capped by the budget that remains, each queue open derives its controller
//! and namespace deadlines from it, and the lease and the bound are rechecked
//! before the resume reports success. The episode retries once after a
//! transient failure unless the live bound is already spent, which is the one
//! doomed retry the connect pre-check would refuse before any I/O; the first
//! attempt's error stays in the record, alone or joined to the retry's error.
//! A failed step is named in that record with the budget and the live lease
//! remaining. Nothing here creates a session or a thread: the reconnect reuses
//! the authenticated route a read lane already rebuilds from, and a detached
//! data queue goes to the database's one DMA reaper.
//!
//! The session rebuild uses `SessionProbe`, which the reactor answers inline:
//! the handshake reads no log and takes no owner-wide flush barrier, so a
//! stalled owner storage path cannot fail the resume at its first step.

use std::io;
use std::time::{Duration, Instant};

use super::super::LiveLeased;
use super::{
    LiveWriteQueue, PendingAdoption, PendingClose, PendingTarget, RetainedBytes, RetainedFrame,
};
use crate::distributed::nvmeof::live_io::{LiveIoError, LiveIoResult};

use super::super::{
    Client, TcpError, is_lost_io_errno, is_transient_break, is_transient_errno, wall_clock_ms,
};

/// One reconnect after the first break. A link that flaps twice inside one
/// write is not transient, so its second break fail-stops.
pub(super) const MAX_RESUME_ATTEMPTS: u32 = 2;
/// Resumes without a frame submitted *and* adopted between them. Without this
/// bound a link that flaps without carrying a frame could live forever.
pub(super) const MAX_CONSECUTIVE_RESUMES: u32 = 3;
/// A resume never runs longer than this many of the write path's own I/O
/// deadlines, and never past the coordinator lease's deadline.
const RESUME_IO_TIMEOUTS: u32 = 2;
/// The owner never notifies a coordinator that a close it is executing has
/// finished, so the resume re-probes the extent's frontier and backs off. Each
/// wait is short and the episode budget is the only retry bound.
const CLOSE_REPROBE_FIRST: Duration = Duration::from_micros(200);
const CLOSE_REPROBE_MAX: Duration = Duration::from_millis(10);

/// One replay write. A packed page may contribute several disjoint slices;
/// `whole` names a frame or marker written from its retained payload.
struct ReplayTask {
    frame: usize,
    start: u64,
    offset: usize,
    len: usize,
    whole: bool,
}

impl ReplayTask {
    const fn whole(frame: usize, start: u64) -> Self {
        Self {
            frame,
            start,
            offset: 0,
            len: 0,
            whole: true,
        }
    }

    const fn packed(frame: usize, start: u64, offset: usize, len: usize) -> Self {
        Self {
            frame,
            start,
            offset,
            len,
            whole: false,
        }
    }

    const fn position(&self) -> u64 {
        self.start
    }
}

/// The parts of `[start, end)` not covered by `covered`, which is sorted and
/// merged. Packed page snapshots are page aligned, so every part is a whole
/// page range.
fn uncovered(start: u64, end: u64, covered: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut pieces = vec![(start, end)];
    for &(covered_start, covered_end) in covered {
        let mut next = Vec::new();
        for (piece_start, piece_end) in pieces {
            if covered_end <= piece_start || covered_start >= piece_end {
                next.push((piece_start, piece_end));
            } else {
                if piece_start < covered_start {
                    next.push((piece_start, covered_start));
                }
                if covered_end < piece_end {
                    next.push((covered_end, piece_end));
                }
            }
        }
        pieces = next;
        if pieces.is_empty() {
            break;
        }
    }
    pieces
}

/// Add one interval to a sorted, merged coverage list.
fn cover(covered: &mut Vec<(u64, u64)>, start: u64, end: u64) {
    covered.push((start, end));
    covered.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(covered.len());
    for (start, end) in covered.drain(..) {
        if let Some(last) = merged.last_mut()
            && start <= last.1
        {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }
    *covered = merged;
}

/// The resume steps a failed attempt can name. The numbers match the order in
/// [`Client::resume_once`] and the step counts the tests observe.
#[derive(Clone, Copy)]
enum ResumeStep {
    Session = 1,
    Probe = 3,
    Data = 4,
    Declare = 5,
    Reopen = 6,
    Bound = 7,
}

impl ResumeStep {
    fn name(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Probe => "probe",
            Self::Data => "data",
            Self::Declare => "declare",
            Self::Reopen => "reopen",
            Self::Bound => "bound",
        }
    }

    fn index(self) -> u8 {
        self as u8
    }
}

/// Bounded milliseconds of a duration for a diagnostic record.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Which side of the write path lost its transport. It decides one thing: a
/// data-queue break detaches the queue and rewrites the retained suffix, while
/// a session break keeps the live queue and only reconnects the control session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BreakKind {
    /// The control session is unusable; the NVMe-oF queue may still progress.
    Session,
    /// The NVMe-oF queue lost its controller, so no CQE of a submitted frame
    /// can be trusted and the unadopted suffix must be rewritten.
    Data,
}

impl BreakKind {
    /// A timeout is a probe, not a verdict: the owner may be overloaded and the
    /// queue may still progress, so it keeps the queue first.
    fn of(error: &TcpError) -> Self {
        if error.kind() == io::ErrorKind::TimedOut {
            Self::Session
        } else {
            Self::Data
        }
    }
}

/// The transient break that triggered a resume, recorded before the resume
/// runs. A resume failure names this record, so the first causal failure
/// keeps the break's class, request kind, owner, error text and timestamp
/// instead of only the resume's own error. Diagnostic only: the record
/// changes no decision, deadline or lease check.
#[derive(Clone, Debug)]
pub(crate) struct OriginalBreak {
    kind: BreakKind,
    request: &'static str,
    partition: u32,
    error: String,
    wall_ms: u64,
    at: Instant,
}

impl OriginalBreak {
    fn new(
        kind: BreakKind,
        request: &'static str,
        partition: u32,
        error: String,
        wall_ms: u64,
        at: Instant,
    ) -> Self {
        Self {
            kind,
            request,
            partition,
            error,
            wall_ms,
            at,
        }
    }
}

/// The break error's text, capped so one record stays bounded: the first
/// failure record caps its own message, and this text is its input.
const BREAK_TEXT_MAX: usize = 256;

fn capped_break_text(error: &TcpError) -> String {
    let text = error.to_string();
    if text.len() <= BREAK_TEXT_MAX {
        return text;
    }
    let mut end = BREAK_TEXT_MAX;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{} [truncated]", &text[..end])
}

impl Client {
    /// Install the database's write-resume decision. Only a write worker's
    /// client enables it; every other client keeps the fail-stop behaviour.
    pub(crate) fn set_resume_writes(
        &mut self,
        enabled: bool,
        reaper: Option<std::sync::mpsc::SyncSender<Option<LiveWriteQueue>>>,
    ) {
        self.resume_writes = enabled;
        self.resume_reaper = reaper;
    }

    /// The break class of `error`, or `None` when the error must fail-stop.
    pub(crate) fn break_kind(&self, error: &TcpError) -> Option<BreakKind> {
        if !self.resume_writes || !is_transient_break(error) {
            return None;
        }
        Some(BreakKind::of(error))
    }

    /// Run one leased operation, and if it fails with a transient transport
    /// break, resume the write path once and run the operation again. A
    /// resumed operation returns its own `Ok`, so the caller's wrapper never
    /// sees the error and never poisons the writer. `request` names the
    /// interrupted operation in the break record a failed resume reports.
    pub(crate) fn leased_step<T>(
        &mut self,
        kind: BreakKind,
        request: &'static str,
        mut step: impl FnMut(&mut Self) -> Result<T, TcpError>,
    ) -> Result<T, TcpError> {
        match step(self) {
            Ok(value) => Ok(value),
            Err(error) => {
                // A failed resume already ran its bounded retry and named the
                // cause. Feeding that error into another resume would count one
                // refused episode twice and retry a lease or identity verdict
                // that cannot change.
                if self.live_leased.resume_failed || self.break_kind(&error).is_none() {
                    return Err(error);
                }
                // Keep the break that triggered the resume: a failed resume
                // names it, so the first causal failure is not only the
                // resume's own error.
                self.record_original_break(kind, request, &error);
                self.resume_after_break(kind)?;
                step(self)
            }
        }
    }

    /// Classify a queue error at the boundary, before its kind is lost: a lost
    /// controller is a transient break, a rejected or unknown write is not.
    pub(crate) fn io_error(&self, error: LiveIoError) -> TcpError {
        let lost = self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.pinned_controller_lost(&error));
        classify_io_error(error, self.latest_write_errno(), lost)
    }

    /// Errno of the latest completed namespace write, if that write failed.
    pub(crate) fn latest_write_errno(&self) -> Option<i32> {
        self.live_writer
            .as_ref()
            .and_then(|writer| writer.io.last_write_errno())
    }

    /// Resume the leased write path after a transient break (W1).
    ///
    /// Decision rule (D25): the same owner incarnation, a valid unexpired
    /// coordinator lease, and a healthy recovery-clean owner. A new
    /// incarnation, a lapsed lease or a dirty owner fails the database, and the
    /// application reopens it. A shutdown close resumes while it still holds the
    /// writer; only after the drain took the writer is there nothing to resume.
    ///
    /// A data break of the packed layout is not resumed. Writes the lost queue
    /// admitted may still land, and nothing drains them: a page image among them
    /// is older than the rewritten page and would erase a confirmed frame
    /// appended to it. The block layout writes each frame once, so its rewrite
    /// is identical. [`Self::resume_after_open_break`] is the one exception.
    ///
    /// The fail-stop needs no drain. A page has one image in flight and its
    /// buffer only appends, so a late image is the newest one and holds every
    /// confirmed byte of its page; the reopen replays what it finds. It also
    /// stops the database when an owner stall lets two deadline windows pass
    /// without a completion, although the lease usually stops it first.
    pub(crate) fn resume_after_break(&mut self, kind: BreakKind) -> Result<(), TcpError> {
        self.resume_unless_unsettled(kind, false)
    }

    /// Resume after a queue that could not be opened, which carried no write.
    /// With no detached queue and no frame or page write outstanding, every
    /// write of the file has its completion, so no older page image exists in
    /// any layout.
    pub(crate) fn resume_after_open_break(&mut self) -> Result<(), TcpError> {
        let settled = !self.live_leased.queue_detached
            && self.live_leased.slots.is_empty()
            && self.live_leased.packed.inflight.is_empty();
        self.resume_unless_unsettled(BreakKind::Data, settled)
    }

    fn resume_unless_unsettled(&mut self, kind: BreakKind, settled: bool) -> Result<(), TcpError> {
        // A new attempt owns the failure flag: a refusal below or an episode
        // error sets it again, and a success leaves it clear, so a stale flag
        // can never suppress a later legitimate resume.
        self.live_leased.resume_failed = false;
        if kind == BreakKind::Data && self.frame_packing.is_pack() && !settled {
            self.live_leased.resume_failed = true;
            self.record_resume_refused();
            return Err(self.join_original_break(TcpError::with_kind(
                io::ErrorKind::PermissionDenied,
                format!(
                    "owner {}: the write queue broke with writes that may still land, \
                     which the packed layout cannot rewrite; reopen required",
                    self.expected.partition
                ),
            )));
        }
        let now = Instant::now();
        let ceiling = match self.resume_budget(now) {
            Ok(ceiling) => ceiling,
            Err(error) => {
                self.live_leased.resume_failed = true;
                self.record_resume_refused();
                return Err(self.join_original_break(error));
            }
        };
        // A close that still holds the writer is resumable: admission is
        // already closed (`submit_leased_group`), so the only work left is the
        // close itself. Once `drain_live_queue` took the writer there is no
        // queue or extent left to resume.
        let closing_without_writer = self.live_writer_closing && self.live_writer.is_none();
        if self.live_leased.resuming
            || closing_without_writer
            || self.live_leased.resume_consecutive >= MAX_CONSECUTIVE_RESUMES
        {
            self.live_leased.resume_failed = true;
            self.record_resume_refused();
            return Err(self.join_original_break(TcpError::with_kind(
                io::ErrorKind::ConnectionAborted,
                format!(
                    "live write resume is not available: resuming {}, closing {}, writer {}, {} consecutive resumes, break {:?}",
                    self.live_leased.resuming,
                    self.live_writer_closing,
                    self.live_writer.is_some(),
                    self.live_leased.resume_consecutive,
                    kind
                ),
            )));
        }
        self.live_leased.resuming = true;
        #[cfg(test)]
        {
            self.live_leased.resume_steps = 0;
            self.live_leased.resume_attempt = 0;
            self.live_leased.attempt_steps.clear();
            self.live_leased.lapse_at = None;
            self.live_leased.close_reprobes = 0;
        }
        let result = self.resume_episode(kind, ceiling);
        self.live_leased.resuming = false;
        match result {
            Ok(()) => {
                self.live_leased.resume_consecutive += 1;
                // A nested refused call inside a healed episode must not
                // attribute a later failure to this resume.
                self.live_leased.resume_failed = false;
                // A healed episode leaves no break for a later failure to
                // name: the next break records its own.
                self.live_leased.original_break = None;
                Ok(())
            }
            Err(error) => {
                self.live_leased.resume_failed = true;
                self.record_resume_refused();
                Err(self.join_original_break(error))
            }
        }
    }

    /// Whether the failure being reported came from a resume, and clear it. The
    /// worker calls this once per failure record, on the same thread that ran
    /// the resume.
    pub(crate) fn take_resume_failure(&mut self) -> bool {
        std::mem::take(&mut self.live_leased.resume_failed)
    }

    fn record_resume_refused(&self) {
        if let Some(counters) = &self.live_counters {
            counters.record_resume_refused();
        }
    }

    /// Record the transient break that is about to trigger a resume, before
    /// the resume runs, so a resume failure can name the break it was
    /// healing. `request` names the interrupted operation. The next break
    /// overwrites the record and a successful resume clears it.
    pub(crate) fn record_original_break(
        &mut self,
        kind: BreakKind,
        request: &'static str,
        error: &TcpError,
    ) {
        self.live_leased.original_break = Some(OriginalBreak::new(
            kind,
            request,
            self.expected.partition,
            capped_break_text(error),
            wall_clock_ms(),
            Instant::now(),
        ));
    }

    /// Join the recorded original break into a resume failure: the first
    /// causal failure then names the break's class, request kind, owner,
    /// capped error text and wall clock, followed by the resume's own error.
    /// A failure without a record passes through unchanged.
    fn join_original_break(&self, error: TcpError) -> TcpError {
        let Some(record) = &self.live_leased.original_break else {
            return error;
        };
        TcpError::with_kind(
            error.kind(),
            format!(
                "original break: owner={} kind={:?} request={} error={:?} at={} epoch-ms age_ms={}; resume: {error}",
                record.partition,
                record.kind,
                record.request,
                record.error,
                record.wall_ms,
                millis(record.at.elapsed()),
            ),
        )
    }

    /// The episode's absolute ceiling: `now + 2 x io_timeout_ms`. The
    /// coordinator lease is not copied here: it is re-read by
    /// [`Self::remaining_resume`] at every step, so a renewal during the
    /// episode extends the window up to this ceiling and a real lapse still
    /// refuses the next step.
    fn resume_budget(&self, now: Instant) -> Result<Instant, TcpError> {
        let config = self
            .live_config
            .as_ref()
            .ok_or_else(|| TcpError::new("live configuration missing"))?;
        if let Some(validity) = &self.lease_validity {
            validity.ensure_writable(self.expected.partition)?;
        }
        let window = Duration::from_millis(
            config
                .io_timeout_ms
                .saturating_mul(u64::from(RESUME_IO_TIMEOUTS)),
        );
        let ceiling = now
            .checked_add(window)
            .ok_or_else(|| TcpError::new("live resume budget overflow"))?;
        if ceiling <= now {
            return Err(TcpError::with_kind(
                io::ErrorKind::TimedOut,
                "live write resume budget expired",
            ));
        }
        Ok(ceiling)
    }

    /// The earlier of the episode's ceiling and the coordinator lease's live
    /// deadline. The lease load is the authority on the right to write; the
    /// ceiling is the bound the caller was promised.
    fn resume_bound(&self, ceiling: Instant) -> Instant {
        self.lease_validity
            .as_ref()
            .map_or(ceiling, |validity| ceiling.min(validity.admitted_until()))
    }

    /// The remaining bound without rechecking the lease, for reporting and for
    /// the one retry-skip decision that must not replace the first cause.
    fn resume_remaining_budget(&self, ceiling: Instant) -> Duration {
        self.resume_bound(ceiling)
            .saturating_duration_since(Instant::now())
    }

    /// One resume, retried once when its own reconnect or rewrite fails
    /// transiently and the episode deadline has not passed.
    ///
    /// The first attempt's error is never dropped. When the retry ran, the
    /// episode reports both when they differ; when both attempts met the same
    /// message, one copy already names both. When the live budget is already
    /// spent, the retry is skipped: it could only be refused by the connect
    /// pre-check before any I/O, and that refusal would hide the first cause.
    /// `ceiling` is the absolute episode bound; each step re-reads the lease.
    pub(super) fn resume_episode(
        &mut self,
        kind: BreakKind,
        ceiling: Instant,
    ) -> Result<(), TcpError> {
        let mut attempt = 1;
        let mut first_error: Option<TcpError> = None;
        loop {
            if let Some(counters) = &self.live_counters {
                counters.record_resume_attempt();
            }
            #[cfg(test)]
            {
                // Each attempt is measured on its own, so the episode's retry
                // never advances the step count a test asserts on.
                self.live_leased.resume_attempt = attempt - 1;
                self.live_leased.resume_steps = 0;
            }
            let result = self.resume_once(kind, ceiling);
            #[cfg(test)]
            self.live_leased
                .attempt_steps
                .push(self.live_leased.resume_steps);
            match result {
                Ok(()) => return Ok(()),
                Err(error) => match first_error.take() {
                    Some(first) => {
                        // The second attempt's failure must not hide the first.
                        if first.to_string() == error.to_string() {
                            return Err(self.episode_error(error, ceiling));
                        }
                        // A terminal verdict from the retry must not be labelled
                        // with the retryable class of the first attempt.
                        let kind = if is_transient_break(&error) {
                            first.kind()
                        } else {
                            error.kind()
                        };
                        return Err(self.episode_error(
                            TcpError::with_kind(
                                kind,
                                format!("attempt 1: {first}; attempt 2: {error}"),
                            ),
                            ceiling,
                        ));
                    }
                    None if attempt < MAX_RESUME_ATTEMPTS && is_transient_break(&error) => {
                        // A retry with no budget left is the one doomed case:
                        // the session setup pre-check refuses it before any
                        // I/O and replaces this cause with that refusal. The
                        // live lease and the ceiling stay the authority; this
                        // check never extends either.
                        if self.resume_remaining_budget(ceiling).is_zero() {
                            return Err(self.episode_error(
                                TcpError::with_kind(
                                    error.kind(),
                                    format!("attempt 1: {error}; attempt 2 skipped: budget spent"),
                                ),
                                ceiling,
                            ));
                        }
                        attempt += 1;
                        first_error = Some(error);
                    }
                    None => return Err(self.episode_error(error, ceiling)),
                },
            }
        }
    }

    fn resume_once(&mut self, kind: BreakKind, ceiling: Instant) -> Result<(), TcpError> {
        // Step 1: a fresh control session on the same authenticated route.
        let started = Instant::now();
        let rebuilt = self.rebuild_session(ceiling);
        self.resume_step(ResumeStep::Session, ceiling, started, rebuilt)?;
        #[cfg(test)]
        self.after_resume_step();
        // Step 2: only the state the old session owned is reset. The flight
        // deque, the receipts and the leased replies belong to the worker.
        // Remember a dropped prelease before clearing it: a close needs the
        // successor grant the owner may already have reserved.
        let dropped_prelease = self
            .live_leased
            .pending
            .is_some_and(|pending| pending.target == PendingTarget::Prelease);
        self.live_leased.pending = None;
        self.live_leased.pending_started = None;
        // The break is not adoption queue time: a request armed before it
        // submits after the resume without charging the resume to its wait.
        self.live_leased.pending_intent = None;
        #[cfg(test)]
        self.after_resume_step();
        // Step 3: the owner is the oracle for each extent's real frontier. The
        // probe declares `through = adopted.end`, which is always at or below
        // the owner's frontier, so the owner answers from memory without a scan.
        // Both probe sub-steps below log the probe bound; start from a clean
        // flag so the reharvest never reads a previous attempt's refusal.
        self.live_leased.probe_bound_lease = false;
        if dropped_prelease {
            let started = Instant::now();
            let reharvest = self.reharvest_dropped_prelease(ceiling);
            self.resume_step(ResumeStep::Probe, ceiling, started, reharvest)?;
        }
        let started = Instant::now();
        let probe = self.probe_leased_extents(ceiling);
        self.resume_step(ResumeStep::Probe, ceiling, started, probe)?;
        #[cfg(test)]
        self.after_resume_step();
        // Step 4: rebuild the data path, or keep a live queue as it is.
        let started = Instant::now();
        let data = self.resume_data_step(kind, ceiling);
        self.resume_step(ResumeStep::Data, ceiling, started, data)?;
        #[cfg(test)]
        self.after_resume_step();
        // Step 5: declare what the owner can now prove, and settle the flights
        // it covers. Nothing is popped and nothing is reordered.
        #[cfg(test)]
        if let Some((entered, release)) = self.live_leased.declaration_gate.take() {
            let _ = entered.send(());
            let _ = release.recv();
        }
        let started = Instant::now();
        let declaration = self.declare_resumed_adoption(kind == BreakKind::Data, ceiling);
        self.resume_step(ResumeStep::Declare, ceiling, started, declaration)?;
        #[cfg(test)]
        self.after_resume_step();
        // Step 6: a detached queue left the settled flights without a device to
        // report on. Reopen one so their release, and the covering flush the
        // synchronous tier needs, run on a live namespace.
        if kind == BreakKind::Data {
            let started = Instant::now();
            let reopened = self.reopen_detached_queue(ceiling);
            self.resume_step(ResumeStep::Reopen, ceiling, started, reopened)?;
        }
        #[cfg(test)]
        self.after_resume_step();
        // Step 7: the lease is the authority on the right to write, and the
        // budget is the bound the caller was promised: neither may have lapsed
        // while the last exchange ran.
        let started = Instant::now();
        let bounded = self.remaining_resume(ceiling).map(|_| ());
        self.resume_step(ResumeStep::Bound, ceiling, started, bounded)?;
        #[cfg(test)]
        self.after_resume_step();
        Ok(())
    }

    /// Name the step a failed attempt was in and count it by step. The suffix
    /// is stable, so two attempts that fail in the same step with the same
    /// cause still dedup into one message.
    ///
    /// Also logs one line per step: the step name, the request deadline the
    /// step ran under, the live lease remaining, the outcome and the elapsed
    /// time, so a stalled step is visible before any failure is recorded.
    fn resume_step<T>(
        &self,
        step: ResumeStep,
        ceiling: Instant,
        started: Instant,
        result: Result<T, TcpError>,
    ) -> Result<T, TcpError> {
        let now = Instant::now();
        let outcome = match &result {
            Ok(_) => "ok",
            Err(_) => "error",
        };
        // The read-only probe runs under the episode ceiling; every other step
        // is capped by the earlier of the ceiling and the live lease. A probe
        // whose entry lease check refused is bounded by the lease.
        let (bound, deadline) =
            if matches!(step, ResumeStep::Probe) && !self.live_leased.probe_bound_lease {
                ("probe_ceiling", ceiling)
            } else {
                ("lease", self.resume_bound(ceiling))
            };
        eprintln!(
            "resume step={} partition={} t={} bound={} deadline_ms={} lease_remaining_ms={} elapsed_ms={} outcome={}",
            step.name(),
            self.expected.partition,
            wall_clock_ms(),
            bound,
            millis(deadline.saturating_duration_since(now)),
            self.lease_validity.as_ref().map_or(0, |validity| {
                millis(validity.admitted_until().saturating_duration_since(now))
            }),
            millis(started.elapsed()),
            outcome,
        );
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                if let Some(counters) = &self.live_counters {
                    counters.record_resume_failed_step(step.index());
                }
                Err(TcpError::with_kind(
                    error.kind(),
                    format!("{error}; resume step {}", step.name()),
                ))
            }
        }
    }

    /// The episode numbers a resume failure reports once, on the error that
    /// leaves [`Self::resume_episode`]: the budget and the live lease remaining
    /// at that moment. They are not part of a per-step message, so the same
    /// failure in two attempts still has one stable text.
    fn episode_error(&self, error: TcpError, ceiling: Instant) -> TcpError {
        let now = Instant::now();
        let budget_ms = millis(ceiling.saturating_duration_since(now));
        let lease_remaining_ms = self.lease_validity.as_ref().map_or(0, |validity| {
            millis(validity.admitted_until().saturating_duration_since(now))
        });
        TcpError::with_kind(
            error.kind(),
            format!("{error}; budget_ms {budget_ms} lease_remaining_ms {lease_remaining_ms}"),
        )
    }

    /// The data step: rebuild the dead queue and rewrite the retained suffix,
    /// or keep a live queue and give its outstanding work one more window.
    fn resume_data_step(&mut self, kind: BreakKind, ceiling: Instant) -> Result<(), TcpError> {
        match kind {
            BreakKind::Data => {
                self.detach_live_queue()?;
                // The dead queue owns every page-write CQE; the retained bytes
                // are rewritten below, so no in-flight record survives.
                self.live_leased.packed.abandon_inflight();
                // A cached lease and its namespace are the ones that just
                // failed. Evict them before any open, so the rewrite reconnects
                // through the registry instead of reusing the dead controller.
                self.evict_lost_controllers(ceiling)?;
                // The packed layout comes here only with every write completed:
                // nothing is missing on the target, and a rewrite that is lost
                // in turn could land over a later frame of its page.
                if self.frame_packing.is_pack() {
                    return Ok(());
                }
                let frames = self.rewrite_retained(ceiling)?;
                // Packed frames appended after the last flush have no retained
                // entry yet; the open page buffer is their only copy.
                self.rewrite_unflushed_packed(ceiling)?;
                if let Some(counters) = &self.live_counters
                    && frames != 0
                {
                    counters.record_resume_rewrite(frames);
                }
                Ok(())
            }
            BreakKind::Session => {
                self.retime_leased_work();
                Ok(())
            }
        }
    }

    /// Count one completed resume step and let a test lapse the coordinator
    /// lease at a chosen boundary. The lapse lands between two steps, so the
    /// step that runs next is the one that must observe it.
    #[cfg(test)]
    fn after_resume_step(&mut self) {
        self.live_leased.resume_steps += 1;
        let Some((after, validity)) = self.live_leased.lapse_lease_after.as_ref() else {
            return;
        };
        if *after == self.live_leased.resume_steps {
            validity.lapse_for_test();
            self.live_leased.lapse_at = Some((
                self.live_leased.resume_attempt,
                self.live_leased.resume_steps,
            ));
        }
    }

    /// The budget left for the next resume step, after rechecking the right to
    /// write. A lapsed lease and a spent budget both refuse the step, so no
    /// exchange, queue open or rewrite starts past the episode's bound.
    ///
    /// `ceiling` is the episode's absolute bound. The lease stamp is read here,
    /// at the step that spends it, not copied when the episode began: a renewal
    /// during the episode extends the window up to `ceiling`, while a real
    /// lapse still refuses the step.
    pub(super) fn remaining_resume(&self, ceiling: Instant) -> Result<Duration, TcpError> {
        if let Some(validity) = &self.lease_validity {
            validity.ensure_writable(self.expected.partition)?;
        }
        let remaining = self.resume_remaining_budget(ceiling);
        if remaining.is_zero() {
            return Err(TcpError::with_kind(
                io::ErrorKind::TimedOut,
                "live write resume budget expired",
            ));
        }
        Ok(remaining)
    }

    /// Run one control exchange inside the episode budget. The client's request
    /// timeouts do not know that budget, so the session timeout is capped for
    /// the call and restored afterwards; a spent budget never reaches the wire.
    pub(super) fn within_resume_budget<T>(
        &mut self,
        deadline: Instant,
        step: impl FnOnce(&mut Self) -> Result<T, TcpError>,
    ) -> Result<T, TcpError> {
        let remaining = self.remaining_resume(deadline)?;
        let previous = self.timeout;
        self.timeout = previous.min(remaining);
        let result = step(self);
        self.timeout = previous;
        result
    }

    /// Run one read-only probe exchange inside the episode ceiling.
    ///
    /// The probe (`AdoptLiveExtent{close:false}`) reads the owner's adoption
    /// frontier and changes no owner state, so its bound is the episode ceiling
    /// alone, not the earlier of the ceiling and the lease deadline. A slow but
    /// alive owner may therefore answer past the lease's remaining window, up
    /// to the ceiling, instead of failing the resume at the lease deadline.
    ///
    /// The lease is still checked once, at entry: a lease that has already
    /// lapsed refuses the probe, so a lapsed lease fails the resume at the
    /// probe exactly as before. The probe does not re-check the lease after the
    /// reply, so it may outlive a lease that lapses while it waits. That is
    /// safe because the probe is read-only and every later state-changing step
    /// rechecks the lease before it writes, so no write lands after a lapse.
    ///
    /// Like [`Self::within_resume_budget`], the session timeout is capped for
    /// the call and restored afterwards; a spent ceiling never reaches the
    /// wire. The `probe_bound_lease` flag records whether the entry lease check
    /// refused, so the step log can name the bound that applied.
    pub(super) fn within_probe_budget<T>(
        &mut self,
        ceiling: Instant,
        step: impl FnOnce(&mut Self) -> Result<T, TcpError>,
    ) -> Result<T, TcpError> {
        if let Some(validity) = &self.lease_validity
            && let Err(error) = validity.ensure_writable(self.expected.partition)
        {
            self.live_leased.probe_bound_lease = true;
            return Err(error);
        }
        self.live_leased.probe_bound_lease = false;
        #[cfg(test)]
        if let Some((entered, release)) = self
            .live_leased
            .probe_entry_gate
            .lock()
            .ok()
            .and_then(|mut gate| gate.take())
        {
            let _ = entered.send(());
            let _ = release.recv();
        }
        let remaining = ceiling.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(TcpError::with_kind(
                io::ErrorKind::TimedOut,
                "live write resume budget expired",
            ));
        }
        let previous = self.timeout;
        self.timeout = previous.min(remaining);
        let result = step(self);
        self.timeout = previous;
        result
    }

    /// Open a queue on `leased`, with the controller and namespace deadlines
    /// derived from the episode budget. The shared open derives both from
    /// `connect_timeout_ms`, so that value is capped for the call.
    pub(super) fn open_queue_within(
        &mut self,
        leased: &LiveLeased,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let remaining = self.remaining_resume(deadline)?;
        let capped_ms = u64::try_from(remaining.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        let previous = self
            .live_config
            .as_ref()
            .map(|config| config.connect_timeout_ms);
        if let Some(config) = self.live_config.as_mut() {
            config.connect_timeout_ms = config.connect_timeout_ms.min(capped_ms);
        }
        let result = self.open_leased_queue_with(leased, None);
        if let (Some(config), Some(previous)) = (self.live_config.as_mut(), previous) {
            config.connect_timeout_ms = previous;
        }
        result
    }

    /// Replace only the transport session, so every live field of this client
    /// (the writer state, the flights, the pools and the counters) survives.
    ///
    /// The handshake is a `SessionProbe`, answered inline by the reactor: a
    /// stalled owner storage path cannot delay it through the control queue or
    /// the owner-wide flush barrier. The connect is capped by the earlier of
    /// `ceiling` and the live lease deadline; the lease's `ensure_writable`
    /// checks stay at the steps that owned them, so a lapse is still reported
    /// at the same step as before this change.
    fn rebuild_session(&mut self, ceiling: Instant) -> Result<(), TcpError> {
        let deadline = self.resume_bound(ceiling);
        let route = self.route.clone();
        let mut fresh = super::super::connect_shared::connect_probe(
            &route.endpoint,
            &route.tls,
            route.config.clone(),
            route.expected.clone(),
            &route.shape,
            super::super::connect_shared::SessionSetup {
                deadline,
                timeout: route.timeout,
                progress: None,
            },
        )?;
        fresh.route = route;
        let status = fresh.connected_status().clone();
        let partition = self.expected.partition;
        let expected_incarnation = self.connected_status.as_ref().map(|old| old.incarnation);
        if let Some(incarnation) = expected_incarnation
            && status.incarnation != incarnation
        {
            return Err(TcpError::with_kind(
                io::ErrorKind::PermissionDenied,
                format!("owner {partition} restarted; reopen required"),
            ));
        }
        if let Some(epoch) = self.leased_epoch()
            && status.active_epoch != Some(epoch)
        {
            return Err(TcpError::with_kind(
                io::ErrorKind::PermissionDenied,
                format!("owner {partition} is fenced at another authority epoch; reopen required"),
            ));
        }
        // A dirty or unhealthy incarnation may have lost frames, so its
        // adopted prefix proves nothing about the bytes this coordinator holds.
        if !status.healthy || !status.recovery_clean {
            return Err(TcpError::with_kind(
                io::ErrorKind::PermissionDenied,
                format!("owner {partition} is not recovery-clean; reopen required"),
            ));
        }
        // Swap, not assign: the old session must be dropped, not leaked, and
        // only the transport fields move.
        std::mem::swap(&mut self.stream, &mut fresh.stream);
        std::mem::swap(&mut self.reactor, &mut fresh.reactor);
        self.broken = false;
        self.connected_status = Some(status);
        self.connect_profile = fresh.connect_profile;
        drop(fresh);
        Ok(())
    }

    fn leased_epoch(&self) -> Option<u64> {
        self.live_leased
            .current
            .as_ref()
            .or(self.live_leased.closing.as_ref())
            .map(|extent| extent.lease.extent.segment.epoch)
    }

    /// Recover the successor of a prelease the break dropped, before a close
    /// retires the extent the owner preleased from.
    ///
    /// The owner answers a repeated prelease from the reservation it already
    /// made (`PartitionLog::repeated_prelease`), so re-issuing the same
    /// `after` request returns the same grant; if the first request never
    /// reached it, the same request creates the successor. Both outcomes are
    /// the one the original request would have produced. A closing resume must
    /// own that grant before it declares the close, because the owner promotes
    /// the successor to its open extent when it applies the close.
    fn reharvest_dropped_prelease(&mut self, deadline: Instant) -> Result<(), TcpError> {
        if !self.live_writer_closing || self.live_leased.next.is_some() {
            return Ok(());
        }
        let remaining = self.remaining_resume(deadline)?;
        let bound = Instant::now() + remaining;
        let previous = self.timeout;
        self.timeout = previous.min(remaining);
        let result = self.submit_leased_adoption(true).and_then(|()| {
            // A prelease takes a lifecycle budget whatever the session
            // timeout is; the resume's bound still ends the wait.
            self.bound_control_reply(bound);
            self.wait_leased_adoption()
        });
        self.timeout = previous;
        result?;
        self.remaining_resume(deadline)?;
        if self.live_leased.next.is_none() {
            return Err(TcpError::new(
                "live write resume cannot close: the preleased successor was not recovered",
            ));
        }
        Ok(())
    }

    /// Probe the closing extent first, then the current one: a rollover closes
    /// before the new extent is written. Each probe is one bounded exchange,
    /// except a close this coordinator already sent and never validated: that
    /// declaration is re-issued, because the owner answers a closed extent
    /// only with its stored summary.
    fn probe_leased_extents(&mut self, deadline: Instant) -> Result<(), TcpError> {
        for target in [PendingTarget::Closing, PendingTarget::Current] {
            let Some((epoch, token, through)) = self.extent_adoption(target) else {
                continue;
            };
            #[cfg(test)]
            self.live_leased.resume_targets.push(target);
            if self
                .live_leased
                .pending_close
                .as_ref()
                .is_some_and(|pending| {
                    pending.target == target && pending.token == token && !pending.lease_next
                })
            {
                self.await_owner_close(target, epoch, token, deadline)?;
                continue;
            }
            let pending = PendingAdoption {
                through,
                close: false,
                lease_next: false,
                target,
            };
            // The read-only probe is capped by the episode ceiling, not the
            // lease deadline, so a slow but alive owner is waited out.
            let reply = self.within_probe_budget(deadline, |client| {
                client.probe_live_extent(epoch, token, through)
            })?;
            self.check_leased_adoption(pending, &reply)?;
            if reply.adoption.closed {
                // The owner applied the close whose reply died with the old
                // session: the extent is complete, so retire it with the
                // harvest path's own bookkeeping.
                self.retire_closed(target)?;
            }
            if let Some(extent) = self.extent_mut(target) {
                // The owner's frontier is the only truth: a declaration whose
                // reply died with the old session must not be claimed done.
                extent.declared_through = extent.adopted.end;
            }
        }
        Ok(())
    }

    fn extent_mut(&mut self, target: PendingTarget) -> Option<&mut super::Extent> {
        match target {
            PendingTarget::Closing => self.live_leased.closing.as_mut(),
            PendingTarget::Current | PendingTarget::Prelease => self.live_leased.current.as_mut(),
        }
    }

    /// `(epoch, token, adopted end)` of the extent a probe names, or `None`
    /// when that extent is not open.
    fn extent_adoption(&self, target: PendingTarget) -> Option<(u64, [u8; 16], u64)> {
        #[cfg(test)]
        if let Some((entered, release)) = self
            .live_leased
            .probe_gate
            .lock()
            .ok()
            .and_then(|mut gate| gate.take())
        {
            let _ = entered.send(());
            let _ = release.recv();
        }
        let extent = match target {
            PendingTarget::Closing => self.live_leased.closing.as_ref(),
            PendingTarget::Current | PendingTarget::Prelease => self.live_leased.current.as_ref(),
        }?;
        Some((
            extent.lease.extent.segment.epoch,
            extent.lease.extent.token,
            extent.adopted.end,
        ))
    }

    /// Hand a dead queue to the database's reaper. `LiveIo::shutdown` is
    /// unbounded and a lost command can stay outstanding until the kernel
    /// keep-alive fires, so the worker thread never drains it.
    fn detach_live_queue(&mut self) -> Result<(), TcpError> {
        // At most one queue per client waits for the shutdown drain. Parking a
        // second would overwrite the first, and the overwritten queue's `Drop`
        // calls the unbounded `LiveIo::shutdown` on this thread, which aborts
        // when the drain times out. A parked queue is already a fail-stop, so
        // refuse before anything is taken.
        if self.live_leased.undrained.is_some() {
            return Err(TcpError::new(
                "live write queue is already parked for the shutdown drain",
            ));
        }
        let Some(mut queue) = self.live_writer.take() else {
            self.live_leased.detached_nqn = None;
            return Ok(());
        };
        // The resume evicts only this queue's controller: a rollover can put
        // `closing` in another subsystem, whose controller stays healthy.
        self.live_leased.detached_nqn = Some(queue.target.nqn.clone());
        self.live_leased.worker_wake_registered = false;
        // No flight in the deque is owed a CQE by any queue any more.
        self.live_leased.queue_detached = true;
        match self.resume_reaper.as_ref() {
            // A full or stopped reaper must not make the worker wait for DMA, so
            // the queue is parked for the shutdown drain instead of dropped.
            Some(reaper) => {
                let parked = match reaper.try_send(Some(queue)) {
                    Ok(()) => None,
                    Err(std::sync::mpsc::TrySendError::Full(queue)) => queue,
                    Err(std::sync::mpsc::TrySendError::Disconnected(queue)) => queue,
                };
                match parked {
                    Some(queue) => {
                        // A full or stopped reaper is a capacity condition, not
                        // a break: a transient class would let the episode
                        // reconnect and report success with this queue still
                        // parked, so the worker must fail-stop here. The parked
                        // queue goes to the shutdown drain off this thread and
                        // is never replaced.
                        debug_assert!(self.live_leased.undrained.is_none());
                        self.live_leased.undrained = Some(queue);
                        Err(TcpError::new(
                            "live resume reaper cannot retire the detached queue",
                        ))
                    }
                    None => Ok(()),
                }
            }
            // Fixture path: a local-file queue owns no kernel controller, so its
            // drain completes without waiting.
            None => queue.drain_failed().map_err(|error| {
                TcpError::with_kind(
                    io::ErrorKind::ConnectionAborted,
                    format!("detached live queue drain failed: {error}"),
                )
            }),
        }
    }

    /// Evict the pool entry of every subsystem an open extent writes, so the
    /// resume opens a fresh controller instead of the cached lease and
    /// namespace of the one that just failed.
    ///
    /// Runs once per data break, after the dead queue was detached and before
    /// any open, under the worker's own client borrow. The pool takes its
    /// existing state lock; this adds no lock and touches no per-frame path. A
    /// failed teardown fails the resume, and the writer fail-stops.
    fn evict_lost_controllers(&mut self, ceiling: Instant) -> Result<(), TcpError> {
        let Some(pool) = self.live_pool.clone() else {
            return Ok(());
        };
        // The teardown gets its own connect window, capped by the live bound so
        // it never outlives the budget the resume promised.
        let deadline = self.resume_bound(ceiling);
        let teardown = super::super::controller_teardown_deadline(
            self.live_config
                .as_ref()
                .map_or(0, |config| config.connect_timeout_ms),
        )
        .min(deadline);
        let nqns: Vec<String> = match self.live_leased.detached_nqn.take() {
            // Exactly the subsystem whose queue broke. A rollover can put
            // `closing` in another subsystem, and its controller is healthy.
            Some(nqn) => vec![nqn],
            // No queue was detached (the break was an open failure): the
            // extents name the subsystems being bound.
            None => {
                let mut nqns = Vec::new();
                for extent in [
                    self.live_leased.current.as_ref(),
                    self.live_leased.closing.as_ref(),
                ]
                .into_iter()
                .flatten()
                {
                    let nqn = &extent.lease.binding.nqn;
                    if !nqns.contains(nqn) {
                        nqns.push(nqn.clone());
                    }
                }
                nqns
            }
        };
        for nqn in nqns {
            pool.evict_lost(&nqn, teardown).map_err(|error| {
                TcpError::with_kind(
                    io::ErrorKind::Other,
                    format!("live write resume cannot evict the lost controller: {error}"),
                )
            })?;
        }
        Ok(())
    }

    /// Rewrite every retained frame one command at a time, ascending by page
    /// within each extent. A packed page appears in several retained snapshots
    /// as it grows; only its newest snapshot is written, so an older image can
    /// never overwrite a newer acknowledged byte. The open packed buffer is
    /// the newest image for its pages and is written once after the retained
    /// pages it supersedes. Sequential order keeps a torn frame at the tail: a
    /// first failure below a valid second frame leaves a hole recovery stops at.
    fn rewrite_retained(&mut self, deadline: Instant) -> Result<u64, TcpError> {
        // The bytes of each retained page write, rebuilt from its frames
        // before the retained set moves out; empty for other writes.
        let mut scratch = Vec::new();
        let images = self
            .live_leased
            .retained
            .iter()
            .map(|frame| match &frame.payload {
                RetainedBytes::Packed {
                    start,
                    len,
                    prefix,
                    frames,
                } => {
                    let mut page = vec![0; *len];
                    super::fill_page(*start, prefix, frames, &mut page, &mut scratch)?;
                    Ok(page)
                }
                _ => Ok(Vec::new()),
            })
            .collect::<Result<Vec<_>, TcpError>>()?;
        let retained: Vec<RetainedFrame> = std::mem::take(&mut self.live_leased.retained).into();
        let open = {
            let packed = &self.live_leased.packed;
            (packed.appended_end() > packed.written_end).then(|| {
                (
                    packed.token,
                    packed.start,
                    crate::distributed::group::packed::page_ceil(packed.appended_end()),
                )
            })
        };
        let mut tokens: Vec<[u8; 16]> = Vec::new();
        for frame in &retained {
            if !tokens.contains(&frame.token) {
                tokens.push(frame.token);
            }
        }
        if let Some((token, _, _)) = open
            && !tokens.contains(&token)
        {
            tokens.push(token);
        }
        let mut plan: Vec<ReplayTask> = Vec::new();
        for token in &tokens {
            let mut tasks = Vec::new();
            for (index, frame) in retained.iter().enumerate() {
                if frame.token == *token && !matches!(frame.payload, RetainedBytes::Packed { .. }) {
                    tasks.push(ReplayTask::whole(index, frame.start));
                }
            }
            let mut sources: Vec<(Option<usize>, u64, u64)> = Vec::new();
            for (index, frame) in retained.iter().enumerate() {
                if frame.token != *token {
                    continue;
                }
                match &frame.payload {
                    RetainedBytes::Packed { start, len, .. } => {
                        sources.push((Some(index), *start, start.saturating_add(*len as u64)));
                    }
                    // The marker block supersedes older snapshots of its page;
                    // it is written whole above.
                    RetainedBytes::Skip { .. } => sources.push((None, frame.start, frame.end)),
                    RetainedBytes::Frame(_) => {}
                }
            }
            if let Some((open_token, start, end)) = open
                && open_token == *token
            {
                sources.push((None, start, end));
            }
            let mut covered = Vec::new();
            for (source, start, end) in sources.into_iter().rev() {
                if let Some(index) = source {
                    for (piece_start, piece_end) in uncovered(start, end, &covered) {
                        tasks.push(ReplayTask::packed(
                            index,
                            piece_start,
                            usize::try_from(piece_start - start).unwrap_or(usize::MAX),
                            usize::try_from(piece_end - piece_start).unwrap_or(usize::MAX),
                        ));
                    }
                }
                cover(&mut covered, start, end);
            }
            tasks.sort_by_key(ReplayTask::position);
            plan.extend(tasks);
        }
        let mut rewritten = 0u64;
        let mut result = Ok(());
        let mut drop_marker = vec![false; retained.len()];
        for task in plan {
            let replay = if task.whole {
                self.rewrite_frame(&retained[task.frame], deadline)
            } else {
                let end = task.offset.saturating_add(task.len);
                let Some(slice) = images[task.frame].get(task.offset..end) else {
                    result = Err(TcpError::new(
                        "packed replay slice outside the retained page",
                    ));
                    break;
                };
                self.rewrite_packed_slice(retained[task.frame].token, task.start, slice, deadline)
            };
            if let Err(error) = replay {
                result = Err(error);
                break;
            }
            if task.whole
                && matches!(&retained[task.frame].payload, RetainedBytes::Skip { lead } if lead.is_empty())
            {
                drop_marker[task.frame] = true;
            }
            rewritten += 1;
        }
        // A marker block of its own needs no second resend once its rewrite is
        // on disk; the owner validates it at close. Keep every other frame for
        // the next resume or adoption prune, including frames after a failed
        // task.
        let mut dropped = 0usize;
        let kept: Vec<RetainedFrame> = retained
            .into_iter()
            .enumerate()
            .filter_map(|(index, frame)| {
                if drop_marker.get(index).copied().unwrap_or(false) {
                    dropped += frame.payload.byte_len();
                    None
                } else {
                    Some(frame)
                }
            })
            .collect();
        self.live_leased.retained_bytes = self.live_leased.retained_bytes.saturating_sub(dropped);
        self.live_leased.retained = kept.into();
        result.map(|()| rewritten)
    }

    /// Replay one page-aligned slice of a retained packed snapshot. The bytes
    /// stay in the snapshot; only the write offset and length change.
    fn rewrite_packed_slice(
        &mut self,
        token: [u8; 16],
        start: u64,
        bytes: &[u8],
        ceiling: Instant,
    ) -> Result<(), TcpError> {
        self.remaining_resume(ceiling)?;
        let deadline = self.resume_bound(ceiling);
        let Some(extent) = self.retained_extent(token) else {
            return Err(TcpError::new(
                "live resume retained a packed page of an extent that is no longer open",
            ));
        };
        if self.token_closed_at_owner(token) {
            return Err(TcpError::new(
                "live resume cannot rewrite a packed page of a closed extent",
            ));
        }
        if !self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.matches(&extent.binding))
        {
            if self.live_writer.is_some() {
                self.detach_live_queue()?;
            }
            self.open_queue_within(&extent, deadline)?;
        }
        let config = self
            .live_config
            .as_ref()
            .ok_or_else(|| TcpError::new("live configuration missing"))?;
        let frame_deadline = deadline.min(
            Instant::now()
                .checked_add(Duration::from_millis(config.io_timeout_ms))
                .unwrap_or(deadline),
        );
        let id = self.next_live_io_id()?;
        let offset = start % extent.extent.segment.bytes;
        self.write_frame(
            super::FrameWrite {
                id,
                offset,
                len: bytes.len(),
                deadline: frame_deadline,
            },
            &mut super::FrameSeal::Packed(bytes),
            false,
            None,
        )?;
        #[cfg(test)]
        self.live_leased.rewrites.push(super::ResumeRewrite {
            token,
            start,
            len: bytes.len(),
            id,
        });
        #[cfg(test)]
        if let Some((after, validity)) = self.live_leased.lapse_lease_after_rewrite.as_ref()
            && self.live_leased.rewrites.len() == usize::try_from(*after).unwrap_or(usize::MAX)
        {
            validity.lapse_for_test();
        }
        self.harvest_rewrite(id, frame_deadline)
    }

    fn rewrite_frame(&mut self, frame: &RetainedFrame, ceiling: Instant) -> Result<(), TcpError> {
        // One frame is one round trip: the live bound bounds the sequence, so a
        // long rewrite never outlives the lease it started under.
        self.remaining_resume(ceiling)?;
        let deadline = self.resume_bound(ceiling);
        let Some(extent) = self.retained_extent(frame.token) else {
            return Err(TcpError::new(
                "live resume retained a frame of an extent that is no longer open",
            ));
        };
        if self.token_closed_at_owner(frame.token) {
            return Err(TcpError::new(
                "live resume cannot rewrite a frame of a closed extent",
            ));
        }
        if !self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.matches(&extent.binding))
        {
            if self.live_writer.is_some() {
                self.detach_live_queue()?;
            }
            self.open_queue_within(&extent, deadline)?;
        }
        let config = self
            .live_config
            .as_ref()
            .ok_or_else(|| TcpError::new("live configuration missing"))?;
        let frame_deadline = deadline.min(
            Instant::now()
                .checked_add(Duration::from_millis(config.io_timeout_ms))
                .unwrap_or(deadline),
        );
        let (id, rewrite_len) = match &frame.payload {
            RetainedBytes::Frame(group) => {
                let id = self.next_live_io_id()?;
                let offset = frame.start % extent.extent.segment.bytes;
                self.write_frame(
                    super::FrameWrite {
                        id,
                        offset,
                        len: group.len(),
                        deadline: frame_deadline,
                    },
                    &mut super::FrameSeal::Retained(group),
                    false,
                    None,
                )?;
                (id, group.len())
            }
            RetainedBytes::Packed {
                start,
                len,
                prefix,
                frames,
            } => {
                let id = self.next_live_io_id()?;
                let offset = start % extent.extent.segment.bytes;
                self.write_frame(
                    super::FrameWrite {
                        id,
                        offset,
                        len: *len,
                        deadline: frame_deadline,
                    },
                    // The whole page range, including the already-written
                    // prefix of its first page: a rewrite is byte-identical.
                    &mut super::FrameSeal::Page {
                        base: *start,
                        prefix,
                        frames,
                    },
                    false,
                    None,
                )?;
                (id, *len)
            }
            RetainedBytes::Skip { lead } => {
                #[cfg(test)]
                if std::mem::take(&mut self.live_leased.fail_marker_rewrite_once) {
                    return Err(TcpError::with_kind(
                        io::ErrorKind::ConnectionAborted,
                        "injected marker rewrite break",
                    ));
                }
                let id = self.next_live_io_id()?;
                let offset = frame.start % extent.extent.segment.bytes;
                self.write_frame(
                    super::FrameWrite {
                        id,
                        offset,
                        len: crate::distributed::group::LIVE_BLOCK_SIZE,
                        deadline: frame_deadline,
                    },
                    &mut super::FrameSeal::Skip { lead },
                    false,
                    None,
                )?;
                (id, crate::distributed::group::LIVE_BLOCK_SIZE)
            }
        };
        #[cfg(not(test))]
        let _ = rewrite_len;
        #[cfg(test)]
        self.live_leased.rewrites.push(super::ResumeRewrite {
            token: frame.token,
            start: frame.start,
            len: rewrite_len,
            id,
        });
        // A test can lapse the lease between two frames of one rewrite, which is
        // the only boundary where the per-frame check is the next guard.
        #[cfg(test)]
        if let Some((after, validity)) = self.live_leased.lapse_lease_after_rewrite.as_ref()
            && self.live_leased.rewrites.len() == usize::try_from(*after).unwrap_or(usize::MAX)
        {
            validity.lapse_for_test();
        }
        self.harvest_rewrite(id, frame_deadline)?;
        if matches!(frame.payload, RetainedBytes::Skip { .. }) {
            for slot in self.live_leased.slots.iter_mut() {
                if slot.token == frame.token && slot.frame_len == 0 {
                    slot.completed = true;
                }
            }
        }
        Ok(())
    }

    /// Rewrite the packed page bytes appended after the last flush. They have
    /// no retained entry yet, and a data break lost the queue that would have
    /// carried them; the open page's frames are their only copy.
    fn rewrite_unflushed_packed(&mut self, deadline: Instant) -> Result<(), TcpError> {
        let packed = &self.live_leased.packed;
        if packed.appended_end() <= packed.written_end {
            return Ok(());
        }
        let start = packed.start;
        let appended = packed.appended_end();
        let write_end = crate::distributed::group::packed::page_ceil(appended);
        let write_len = usize::try_from(write_end - start)
            .map_err(|_| TcpError::new("packed resume page length overflow"))?;
        let (prefix, frames) = packed.retained(start, appended);
        let frame = RetainedFrame {
            token: packed.token,
            start,
            end: appended,
            payload: RetainedBytes::Packed {
                start,
                len: write_len,
                prefix,
                frames,
            },
        };
        self.rewrite_frame(&frame, deadline)?;
        // Keep the rewritten open page as the newest retained snapshot. A
        // later attempt then replays this image, not an older retained page.
        if self.resume_writes {
            let retained_len = frame.payload.byte_len();
            self.live_leased.retained_bytes =
                self.live_leased.retained_bytes.saturating_add(retained_len);
            self.live_leased.retained.push_back(frame);
        }
        // Every byte up to the reservation front is on disk again, so the
        // contiguous frontier is that front and no interval waits above it.
        self.live_leased.packed.written_end = appended;
        self.live_leased.packed.done.clear();
        self.live_leased.packed.trim_to(appended);
        Ok(())
    }

    /// The grant that still owns `token`. Cloned so the client stays mutable
    /// while the queue is rebound; an extent open is a cold path.
    fn retained_extent(&self, token: [u8; 16]) -> Option<LiveLeased> {
        [
            self.live_leased.current.as_ref(),
            self.live_leased.closing.as_ref(),
        ]
        .into_iter()
        .flatten()
        .find(|extent| extent.lease.extent.token == token)
        .map(|extent| extent.lease.clone())
    }

    fn token_closed_at_owner(&self, token: [u8; 16]) -> bool {
        [
            self.live_leased.current.as_ref(),
            self.live_leased.closing.as_ref(),
        ]
        .into_iter()
        .flatten()
        .any(|extent| extent.lease.extent.token == token && extent.closed_at_owner)
    }

    /// Harvest the CQE of one rewritten frame before the next is submitted.
    fn harvest_rewrite(&mut self, id: u64, deadline: Instant) -> Result<(), TcpError> {
        loop {
            let Some(writer) = self.live_writer.as_mut() else {
                return Err(TcpError::new("live queue missing after a rewrite"));
            };
            // A local sink: the client's completion vector belongs to the
            // flight progress path, and a rewrite must not disturb it.
            let mut completions = Vec::new();
            if let Err(error) = writer.io.progress_into(&mut completions) {
                return Err(self.io_error(error));
            }
            if let Some(completion) = completions.into_iter().find(|entry| entry.id == id) {
                return match completion.result {
                    Ok(LiveIoResult::Written) => Ok(()),
                    Ok(_) => Err(TcpError::new(
                        "live write resume rewrite completed without a write",
                    )),
                    Err(error) => Err(self.io_error(error)),
                };
            }
            if Instant::now() >= deadline {
                return Err(TcpError::with_kind(
                    io::ErrorKind::TimedOut,
                    "live write resume rewrite deadline expired",
                ));
            }
            let Some(writer) = self.live_writer.as_mut() else {
                return Err(TcpError::new("live queue missing after a rewrite"));
            };
            let wait = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(1));
            writer.io.wait(wait).map_err(|error| self.io_error(error))?;
        }
    }

    fn next_live_io_id(&mut self) -> Result<u64, TcpError> {
        let id = self
            .live_leased
            .next_flight_id
            .checked_add(1)
            .ok_or_else(|| TcpError::new("leased flight ID exhausted"))?;
        self.live_leased.next_flight_id = id;
        Ok(id)
    }

    /// A kept queue keeps its deadlines: the break consumed the budget the
    /// frame was granted, so the outstanding work gets one more window. This is
    /// the caller-visible cost of a resume (at most `2 x io_timeout_ms`).
    fn retime_leased_work(&mut self) {
        let Some(timeout_ms) = self.live_config.as_ref().map(|config| config.io_timeout_ms) else {
            return;
        };
        // A test grants the probe an exhausted window so it observes the
        // escalation on its next pass instead of waiting it out on the clock.
        #[cfg(test)]
        let window = self
            .live_leased
            .retime_window
            .unwrap_or(Duration::from_millis(timeout_ms));
        #[cfg(not(test))]
        let window = Duration::from_millis(timeout_ms);
        let now = Instant::now();
        if let Some(deadline) = now.checked_add(window) {
            for slot in self.live_leased.slots.iter_mut() {
                if !slot.completed {
                    slot.deadline = deadline;
                }
            }
            for write in &mut self.live_leased.packed.inflight {
                write.deadline = deadline;
            }
        }
    }

    /// Declare the recovered frontier and settle the flights it proves written.
    ///
    /// `complete` is true only when every submitted frame is complete on the
    /// target: either this resume rewrote and harvested it, or the owner had
    /// already adopted it. The frontier is then `cursor`; a kept queue proves
    /// only what it already released, so it uses `written_end`.
    ///
    /// The settlement is independent of the declaration exchange: a probe
    /// resets `declared_through` to the owner's frontier, so when the frontier
    /// already covers this prefix no request is sent, and those flights must
    /// still be marked. Their CQEs died with the detached queue, so no later
    /// progress pass can ever complete them.
    fn declare_resumed_adoption(
        &mut self,
        complete: bool,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        #[cfg(test)]
        if std::mem::take(&mut self.live_leased.fail_declare_once) {
            return Err(TcpError::with_kind(
                io::ErrorKind::ConnectionAborted,
                "injected post-data resume failure",
            ));
        }
        for target in [PendingTarget::Closing, PendingTarget::Current] {
            // A skip still needs the budget: the settlement below runs on the
            // proof this step would have refreshed.
            self.remaining_resume(deadline)?;
            let Some((_, token, _)) = self.extent_adoption(target) else {
                continue;
            };
            // A closing extent is closed at its whole written prefix: the close
            // is what moves the owner's open extent to the current one, so the
            // current extent's own declaration is accepted. It is idempotent:
            // when the owner already applied the close, the reply is the closed
            // summary and the extent is retired here. A close states the whole
            // written prefix, so a slot still in flight (submitted above
            // `written_end`) keeps the grant open; the worker closes it once
            // its last slot is released.
            // With `complete`, resume proved every slot's bytes on the target,
            // so the close may retire the grant while those rewritten slots
            // wait in the release deque; the extent stays until they release.
            let close = target == PendingTarget::Closing
                && (complete || !self.live_leased.slots.has_token(token));
            let already_closed = target == PendingTarget::Closing
                && self
                    .live_leased
                    .closing
                    .as_ref()
                    .is_some_and(|closing| closing.closed_at_owner);
            let Some(extent) = self.extent_mut(target) else {
                continue;
            };
            let through = if complete {
                extent.cursor()
            } else {
                extent.written_end
            };
            let (epoch, token, start, declared) = (
                extent.lease.extent.segment.epoch,
                extent.lease.extent.token,
                extent.lease.extent.start,
                extent.declared_through,
            );
            let declare = if close { extent.cursor() } else { through };
            // `declared_through` is the owner's validated frontier (the probe
            // set it), so a skip below it proves the same prefix the request
            // would have. A close never skips: nothing else retires the extent.
            if !already_closed && (declare > declared || close) {
                let pending = PendingAdoption {
                    through: declare,
                    close,
                    lease_next: false,
                    target,
                };
                // A close owes an answer the resume may have to recover: the
                // owner may have applied it before the reply was lost, and it
                // then answers only from its stored adoption. Record the exact
                // declaration so the next probe can re-issue it.
                if close {
                    self.live_leased.pending_close = Some(PendingClose {
                        target,
                        epoch,
                        token,
                        through: declare,
                        lease_next: false,
                    });
                }
                let exchange = self.within_resume_budget(deadline, |client| {
                    client.adopt_live_extent(epoch, token, declare, close, false)
                });
                match exchange {
                    Ok(reply) => {
                        self.check_leased_adoption(pending, &reply)?;
                        if close {
                            if self.live_leased.slots.has_token(token) {
                                self.mark_closing_closed_at_owner(token);
                            } else {
                                self.recycle_closing()?;
                            }
                        } else {
                            let Some(extent) = self.extent_mut(target) else {
                                continue;
                            };
                            extent.declared_through = extent.declared_through.max(declare);
                        }
                    }
                    // The owner is still finishing a close this coordinator
                    // started before the break. It is not refused, it is in
                    // flight: re-probe until the closed summary arrives, and
                    // fail when the episode budget is spent.
                    Err(error) if close && error.kind() == io::ErrorKind::WouldBlock => {
                        #[cfg(test)]
                        if let Some(notify) = &self.live_leased.close_in_progress {
                            let _ = notify.try_send(());
                        }
                        self.await_owner_close(target, epoch, token, deadline)?;
                    }
                    Err(error) => return Err(error),
                }
            }
            // Adoption reads the file on the owner, independently of this
            // coordinator's CQEs. Marking is not release: the deque still
            // waits for its own barrier or a covering flush.
            //
            // Only a rewritten path may settle past `written_end`: a kept queue
            // still owns the CQE of every uncompleted flight, and marking one
            // would make its own completion an unknown id.
            let frontier = if complete {
                through.max(declared)
            } else {
                through
            };
            for slot in self.live_leased.slots.iter_mut() {
                // A skip marker carries no frame bytes and sits exactly at
                // `written_end`, so the range test matches it at equality. Its
                // slot is settled only by its original CQE or by the marker's
                // completed rewrite; adoption alone never proves the marker
                // write landed.
                if slot.start >= start && slot.end <= frontier && slot.frame_len != 0 {
                    slot.completed = true;
                }
            }
        }
        Ok(())
    }

    /// Wait for a close the owner is still executing, by re-issuing the same
    /// declaration. The owner answers a repeated close from its stored
    /// adoption once the close finished, and the typed retry-later refusal
    /// while it runs.
    ///
    /// The owner never notifies the coordinator when the close finishes. Each
    /// round is one bounded exchange and a short backed-off wait;
    /// `remaining_resume` bounds the whole wait with the episode budget and
    /// rechecks the lease before every round, so a lapse or a spent budget
    /// still fails the resume. The closed summary is read with the same rule
    /// as any other: its frontier must equal this coordinator's whole written
    /// prefix.
    fn await_owner_close(
        &mut self,
        target: PendingTarget,
        epoch: u64,
        token: [u8; 16],
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let mut wait = CLOSE_REPROBE_FIRST;
        loop {
            self.remaining_resume(deadline)?;
            let recorded = self
                .live_leased
                .pending_close
                .as_ref()
                .is_some_and(|pending| {
                    pending.target == target && pending.token == token && !pending.lease_next
                });
            if recorded {
                if self.reissue_pending_close_once(target, deadline)? {
                    return Ok(());
                }
                #[cfg(test)]
                {
                    self.live_leased.close_reprobes += 1;
                    if let Some(notify) = &self.live_leased.close_in_progress {
                        let _ = notify.try_send(());
                    }
                }
            } else {
                // No declaration to replay: probe the frontier as the earlier
                // resume did. A closed reply for an extent this coordinator
                // did not close stays a mismatch below.
                let through = match target {
                    PendingTarget::Closing => self.live_leased.closing.as_ref(),
                    PendingTarget::Current | PendingTarget::Prelease => {
                        self.live_leased.current.as_ref()
                    }
                }
                .ok_or_else(|| TcpError::new("extent being closed is missing"))?
                .adopted
                .end;
                let reply = self.within_resume_budget(deadline, |client| {
                    client.probe_live_extent(epoch, token, through)
                })?;
                self.check_leased_adoption(
                    PendingAdoption {
                        through,
                        close: false,
                        lease_next: false,
                        target,
                    },
                    &reply,
                )?;
                if reply.adoption.closed {
                    // The closed-reply rule has already compared its frontier
                    // with the written prefix.
                    self.retire_closed(target)?;
                    return Ok(());
                }
                #[cfg(test)]
                {
                    self.live_leased.close_reprobes += 1;
                    if let Some(notify) = &self.live_leased.close_in_progress {
                        let _ = notify.try_send(());
                    }
                }
            }
            // Nothing carries a completion: the coordinator waits for the
            // owner's progress for one short slice, then tries again. The
            // exchange consumed part of the budget, so the sleep is bounded by
            // what is left after it and never passes the episode deadline;
            // that check also re-reads the lease after the exchange.
            let remaining = self.remaining_resume(deadline)?;
            std::thread::sleep(wait.min(remaining));
            wait = wait.saturating_mul(2).min(CLOSE_REPROBE_MAX);
        }
    }

    /// Re-issue the recorded close once. `Ok(true)` when the owner answered
    /// the closed summary and the extent is retired; `Ok(false)` when the
    /// owner is still executing that close and answered the typed
    /// retry-later refusal.
    ///
    /// The declaration is replayed exactly as sent: same frontier and no
    /// successor lease. The owner deduplicates it against the close it already
    /// applied and changes nothing on disk.
    fn reissue_pending_close_once(
        &mut self,
        target: PendingTarget,
        deadline: Instant,
    ) -> Result<bool, TcpError> {
        let Some(close) = self
            .live_leased
            .pending_close
            .as_ref()
            .filter(|pending| pending.target == target && !pending.lease_next)
            .cloned()
        else {
            return Err(TcpError::new("no close is pending for the extent"));
        };
        // The server leases the successor after the adopt returns
        // (`control.rs` `handle_live_extent`), so a replay of a close that
        // granted one would allocate a second grant. Only a final close is
        // replayed.
        debug_assert!(
            !close.lease_next,
            "a close that granted a successor must not be replayed"
        );
        let PendingClose {
            epoch,
            token,
            through,
            ..
        } = close;
        let pending = PendingAdoption {
            through,
            close: true,
            lease_next: false,
            target,
        };
        let exchange = self.within_resume_budget(deadline, |client| {
            client.adopt_live_extent(epoch, token, through, true, false)
        });
        match exchange {
            Ok(reply) => {
                self.check_leased_adoption(pending, &reply)?;
                self.retire_closed(target)?;
                Ok(true)
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Retire the extent a closed reply names. The close adopted its whole
    /// written prefix, so the same bookkeeping runs for either target.
    fn retire_closed(&mut self, target: PendingTarget) -> Result<(), TcpError> {
        match target {
            PendingTarget::Closing => {
                let owed = self.live_leased.closing.as_ref().map(|closing| {
                    (
                        closing.lease.extent.token,
                        self.live_leased.slots.has_token(closing.lease.extent.token),
                    )
                });
                if let Some((token, true)) = owed {
                    self.mark_closing_closed_at_owner(token);
                    Ok(())
                } else {
                    self.recycle_closing()
                }
            }
            PendingTarget::Current => self.recycle_current(),
            PendingTarget::Prelease => Err(TcpError::new(
                "a preleased extent cannot be closed by this resume",
            )),
        }
    }

    /// Bind a live queue when a detached one left flights behind. The release
    /// path and the covering flush of the synchronous tier both need a live
    /// namespace; the next submission's `ensure_leased_queue` would open the
    /// same queue one turn later, but the release must not wait for it.
    ///
    /// A rewrite opens the queue of the extent it last wrote, which is the
    /// closing extent when the current one had no retained frame. The queue
    /// then owns no DMA, so it is drained and rebound rather than detached.
    fn reopen_detached_queue(&mut self, deadline: Instant) -> Result<(), TcpError> {
        if self.live_leased.slots.is_empty() {
            return Ok(());
        }
        let Some(leased) = self
            .live_leased
            .current
            .as_ref()
            .or(self.live_leased.closing.as_ref())
            .map(|extent| extent.lease.clone())
        else {
            return Ok(());
        };
        if self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.matches(&leased.binding))
        {
            return Ok(());
        }
        if self.live_writer.is_some() {
            self.drain_live_queue()?;
        }
        self.open_queue_within(&leased, deadline)
    }
}

/// Classify a queue error without borrowing the client, so it can run while the
/// write queue is mutably borrowed. `errno` is the latest completed write's
/// errno, read by the caller under that borrow. `controller_lost` says the
/// caller verified that the pinned controller is not live, which decides the
/// ambiguous `EIO`/`EBADF`/`ENOSPC` class only.
pub(super) fn classify_io_error(
    error: LiveIoError,
    errno: Option<i32>,
    controller_lost: bool,
) -> TcpError {
    match error {
        // Classify here, before `io::ErrorKind` folds the errno into
        // `Uncategorized`: a lost device is a resumable break, a rejected
        // command is not. `EIO`, `EBADF` and `ENOSPC` are a break only when the
        // caller proved the controller is gone; otherwise they keep the device
        // verdict.
        LiveIoError::Io(error)
            if error.raw_os_error().is_some_and(|errno| {
                is_transient_errno(errno) || (controller_lost && is_lost_io_errno(errno))
            }) =>
        {
            TcpError::with_kind(
                io::ErrorKind::ConnectionAborted,
                format!("live NVMe operation lost its controller: {error}"),
            )
        }
        LiveIoError::Io(error) => TcpError::from(error),
        LiveIoError::Timeout => TcpError::with_kind(
            io::ErrorKind::TimedOut,
            "live NVMe operation deadline expired at submission",
        ),
        LiveIoError::UnknownWrite => match errno {
            Some(errno)
                if is_transient_errno(errno) || (controller_lost && is_lost_io_errno(errno)) =>
            {
                TcpError::with_kind(
                    io::ErrorKind::ConnectionAborted,
                    format!("leased write failed: the controller is gone, errno {errno}"),
                )
            }
            Some(errno) => TcpError::with_kind(
                io::ErrorKind::Other,
                format!("leased write failed, errno {errno}"),
            ),
            None => TcpError::new("leased write failed: the outcome is unknown"),
        },
        LiveIoError::Full => TcpError::new("live NVMe write admission full"),
        LiveIoError::Invalid(message) => TcpError::new(message),
        LiveIoError::Cancelled => {
            TcpError::with_kind(io::ErrorKind::Interrupted, "live NVMe operation cancelled")
        }
    }
}
