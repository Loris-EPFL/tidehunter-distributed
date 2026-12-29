//! W1: resume a leased write after a transient transport break.
//!
//! A break of the coordinator's connection to one owner WAL, while that owner
//! process keeps running and its coordinator lease stays valid, reconnects the
//! control session and asks the owner how far each open extent is adopted. A
//! data-queue break resumes only when every page write completed, so nothing is
//! rewritten: a rewrite that is lost in turn could land over a later frame of
//! its page. Every other failure still fail-stops.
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

mod episode;
mod reconcile;

use super::{Extent, LiveWriteQueue, PendingAdoption, PendingClose, PendingTarget};
use crate::distributed::nvmeof::live_io::LiveIoError;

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

/// The resume steps a failed attempt can name. The numbers match the order in
/// [`Client::resume_once`] and the step counts the tests observe.
#[derive(Clone, Copy)]
enum ResumeStep {
    Session = 1,
    Probe = 3,
    Data = 4,
    Declare = 5,
    Bound = 7,
}

impl ResumeStep {
    fn name(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Probe => "probe",
            Self::Data => "data",
            Self::Declare => "declare",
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
/// data-queue break detaches the queue and resumes only when every write
/// completed, while a session break keeps the live queue and only reconnects
/// the control session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BreakKind {
    /// The control session is unusable; the NVMe-oF queue may still progress.
    Session,
    /// The NVMe-oF queue lost its controller, so no CQE of a submitted frame
    /// can be trusted.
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

    /// Resume the leased write path after a transient break (W1).
    ///
    /// Decision rule (D25): the same owner incarnation, a valid unexpired
    /// coordinator lease, and a healthy recovery-clean owner. A new
    /// incarnation, a lapsed lease or a dirty owner fails the database, and the
    /// application reopens it. A shutdown close resumes while it still holds the
    /// writer; only after the drain took the writer is there nothing to resume.
    ///
    /// A data break with writes outstanding is not resumed. Writes the lost
    /// queue admitted may still land, and nothing drains them: a page image
    /// among them is older than a rewrite of its page and would erase a
    /// confirmed frame appended to it. [`Self::resume_after_open_break`] is the
    /// one exception.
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
        if kind == BreakKind::Data && !settled {
            self.live_leased.resume_failed = true;
            self.record_resume_refused();
            return Err(self.join_original_break(TcpError::with_kind(
                io::ErrorKind::PermissionDenied,
                format!(
                    "owner {}: the write queue broke with writes that may still land, \
                     which cannot be rewritten; reopen required",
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
        self.live_leased.hooks.resume_started();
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

    /// The budget left for the next resume step, after rechecking the right to
    /// write. A lapsed lease and a spent budget both refuse the step, so no
    /// exchange or queue open starts past the episode's bound.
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
        self.live_leased.hooks.probe_entered();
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
