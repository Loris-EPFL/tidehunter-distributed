//! Bounded live namespace data plane. A write CQE does not prove persistence:
//! the storage owner syncs the backing files. Receipts and publication belong to
//! the caller. Cancellation and deadlines report only after all operations
//! retire.
use super::live_namespace::{LiveNamespace, LiveNamespaceAccess};
use crate::distributed::STOOD_STILL;
use crate::distributed::remote_db::pending_read::PositionHashBuilder;
use crate::distributed::sys::{self, Ring, Sqe};
use minibytes::Bytes;
use smallvec::SmallVec;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

#[cfg(test)]
#[path = "live_io/tests/access.rs"]
mod access;
mod buffers;
mod complete;
mod enter;
#[cfg_attr(test, path = "live_io/tests/hooks.rs")]
mod hooks;
mod plan;
mod reap;
mod setup;
mod stats;
mod submit;
#[cfg(test)]
mod tests;
mod wake;

pub use buffers::LiveWriteBuffer;

use buffers::*;
use hooks::Hooks;
pub use stats::LiveIoStats;
pub(crate) use stats::{ReadIoDelta, WriteStats};

const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const MAX_MERGE_MEMBERS: usize = 32;
/// Idle buffer bytes one private read ring may retain. Active calls are
/// bounded by the global pending-read byte credit; this bounds only the
/// blocks left in a ring between calls.
pub(crate) const READ_RING_RETAIN_BYTES: usize = 64 * 1024;
/// Reserved user data of the worker-wake poll request. Request tokens start at
/// one and are bounded by the queue's slot count, so these values never name a
/// frame.
const WAKE_USER_DATA: u64 = u64::MAX;
/// Reserved user data of the poll-remove request issued when the wake is
/// released or the queue shuts down.
const WAKE_CANCEL_USER_DATA: u64 = u64::MAX - 1;
#[derive(Debug)]
pub enum LiveIoError {
    Invalid(&'static str),
    Io(io::Error),
    Timeout,
    Cancelled,
    UnknownWrite,
    Full,
}
impl std::fmt::Display for LiveIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for LiveIoError {}
impl From<io::Error> for LiveIoError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveSubmitOutcome {
    Submitted,
    Full,
}

#[derive(Debug)]
pub enum LiveIoResult {
    Written,
    /// Member slices of aligned I/O blocks, in request order. A block returns to
    /// the queue's pool only after every slice and clone of it dropped; long-term
    /// retention of a slice keeps its whole block (at least one device block)
    /// alive, so copy before retaining.
    Reads(Vec<Bytes>),
}
pub struct LiveCompletion {
    pub id: u64,
    /// Observation time of the request's last terminal CQE.
    pub completed_at: Instant,
    pub result: Result<LiveIoResult, LiveIoError>,
    /// The write's errno, captured where its CQE was parsed. A pass can reap
    /// several write CQEs, and the queue-level `last_write_errno` then names
    /// only the last one; this field keeps each completion's own verdict so a
    /// failure behind a later success is not misread as an unknown outcome.
    pub errno: Option<i32>,
    /// Descriptor of the operation that produced the request's first error.
    /// A direct multi-owner page names every descriptor in one ring request;
    /// the failure retires only the controller whose file failed.
    pub failed_fd: Option<RawFd>,
}

struct PlannedRead {
    /// The namespace descriptor of a read ring's read, so that one plan may read
    /// several namespaces. `None` is the queue's own namespace.
    direct_fd: Option<RawFd>,
    offset: u64,
    len: usize,
    members: SmallVec<[MemberSlice; 1]>,
}

/// One validated range before sorted merge: its target namespace and the
/// original range index that names its record slot on completion.
struct AlignedRange {
    direct_fd: Option<RawFd>,
    offset: u64,
    len: usize,
    member: usize,
    member_len: usize,
    index: usize,
}

/// One namespace's submission target: its descriptor, or its index in the
/// ring's registered file table.
#[derive(Clone, Copy)]
struct FileTarget {
    /// The descriptor, or the registered index when `fixed_file` holds.
    file: RawFd,
    /// `IOSQE_FIXED_FILE`: `file` indexes the ring's registered file table.
    fixed_file: bool,
}

/// One validated read request: the aligned blocks to submit and their charge.
///
/// Planning validates every range, sorts and merges members, and sums the
/// charge. A caller that plans before it checks ring credit passes the same
/// plan to submission, so those ranges are planned once per request instead of
/// twice.
pub(crate) struct ReadPlan {
    reads: SmallVec<[PlannedRead; 1]>,
}

struct Operation {
    request: u64,
    members: SmallVec<[MemberSlice; 1]>,
    buffer: Buffer,
    write: bool,
    /// The buffer was an owned DMA write loan, so it returns to the write pool
    /// and not to the queue's block pool.
    owned: bool,
    submitted: Option<Instant>,
    /// What a resubmission after `EIO` needs.
    retry: Retry,
}

/// Page size of a retry after an `EIO`: a write is rewritten page by page, and a
/// read is split no further than this.
///
/// Linux nvmet file namespaces with `buffered_io` first try the command with
/// `IOCB_NOWAIT` (`nvmet_file_execute_rw` in
/// `drivers/nvme/target/io-cmd-file.c`). When the leading pages of the range
/// are cached or dirtyable and a later page is not, the buffered call returns a
/// short positive count instead of `-EAGAIN`; nvmet passes that count to
/// `errno_to_nvme_status`, which falls through to Internal Error and DNR, so
/// the host does not retry and the CQE carries `EIO`. Resubmitting the same
/// range fails the same way while the range stays partly ready (observed on
/// reads: five failures over 50 ms). A one-page command cannot be partial: its
/// page is ready (the copy succeeds) or not (`-EAGAIN` before the copy, and
/// nvmet completes it on its blocking workqueue). So after an `EIO` the
/// operation repeats its range in smaller commands, in order, at the same file
/// offsets from the same buffer: a write one page per command, a read in pieces
/// of [`RETRY_PIECE`], where a piece that fails is halved, down to one page.
/// A read changes no state, so repeating it is always safe; a write repeats
/// bytes that the first command wrote identically or did not write at all. An
/// `EIO` on a one-page command, any other error, a cancel or the deadline ends
/// the retry and is terminal.
///
/// A rewrite duplicates no write. No new frame, offset or buffer is allocated:
/// the command reuses its own. The original command's CQE has arrived before
/// the next one is submitted, so at most one command of the range is
/// outstanding. The frame's leased range has no other writer: block frames are
/// reserved contiguously and disjoint, and a packed layout allows one page
/// write in flight, whose next flush waits for this operation's terminal
/// completion. The operation completes once, after its last page, and only then
/// is its frame published. A crash mid-rewrite leaves the frame unacknowledged;
/// replay stops at the torn tail, exactly as for any other unacknowledged frame.
///
/// An abandoned queue never starts a write command: after `begin_shutdown`,
/// the reaper drains the detached queue while a new queue may write the same
/// page with more frames, so a late page write could drop them. A write CQE
/// observed after shutdown is therefore terminal and reports the existing
/// unknown-write verdict.
const RETRY_PAGE: usize = 4096;

/// Largest piece of a read's retry: one NVMe command on the fabrics used.
const RETRY_PIECE: u32 = 1 << 20;

/// The piece a read's retry tries at file offset `at`: the largest block that
/// `at` is aligned to, up to [`RETRY_PIECE`]. The rest of a halved piece is
/// then read in blocks of its own alignment, and no list of halves is kept.
fn piece_at(at: u64) -> u32 {
    match at & at.wrapping_neg() {
        0 => RETRY_PIECE,
        aligned => aligned.min(u64::from(RETRY_PIECE)) as u32,
    }
}

#[derive(Clone, Copy)]
struct Retry {
    target: FileTarget,
    offset: u64,
    len: u32,
    /// Bytes of the range already retried; `None` until the first `EIO`.
    paged: Option<u32>,
    /// Length a read's retry tries next.
    piece: u32,
}

impl Retry {
    /// The next one-page command of the retry: buffer offset and length.
    /// A page boundary of the file ends each command, so a command never
    /// spans two pages.
    fn next_page(&self, done: u32) -> (usize, u32) {
        let at = self.offset + u64::from(done);
        let to_boundary = RETRY_PAGE - (at % RETRY_PAGE as u64) as usize;
        let left = (self.len - done) as usize;
        (done as usize, to_boundary.min(left) as u32)
    }

    /// The next command of a retry that has `done` bytes: buffer offset and
    /// length.
    fn next_command(&self, write: bool, done: u32) -> (usize, u32) {
        if write {
            self.next_page(done)
        } else {
            (done as usize, self.piece.min(self.len - done))
        }
    }

    /// File offset and length of the command in flight.
    fn current(&self, write: bool) -> (u64, u32) {
        match self.paged {
            None => (self.offset, self.len),
            Some(done) => {
                let (at, len) = self.next_command(write, done);
                (self.offset + at as u64, len)
            }
        }
    }
}

struct Request {
    remaining: usize,
    records: Vec<Option<Bytes>>,
    write: bool,
    deadline: Instant,
    cancelled_at: Option<Instant>,
    error: Option<LiveIoError>,
    failed_fd: Option<RawFd>,
    charge: usize,
}

pub struct LiveIo {
    ring: Ring,
    /// Own namespace of a single-namespace queue (write queues and test
    /// fixtures). A read ring has none: every read names its descriptor.
    namespace: Option<Arc<LiveNamespace>>,
    block_size: u32,
    /// The own namespace is slot 0 of the ring's registered file table, so
    /// that its submissions skip the kernel's per-operation `fget`/`fput`.
    own_registered: bool,
    slots: usize,
    max_bytes: usize,
    allocated_bytes: usize,
    /// Bytes of free blocks kept in `pool`. Bounded by `max_retain_bytes`.
    retained_bytes: usize,
    /// Idle blocks above this many bytes are dropped instead of pooled.
    max_retain_bytes: usize,
    /// Free blocks. These are deliberately not registered with the ring
    /// (`IORING_REGISTER_BUFFERS`): a read block is lent to the caller's
    /// retained slices and returns from whichever thread drops the last one,
    /// while a registered region must be fixed at creation and must outlive
    /// every reference into it, including past a ring that is being torn down.
    pool: Vec<Buffer>,
    /// Owned DMA write buffers. Empty until configured; then one buffer per
    /// slot of the leased write window, each one maximum frame long. A buffer
    /// can return from any thread, so the pool is shared with its loans.
    write_pool: Arc<WritePool>,
    /// Blocks returned by dropped member slices; drained only by this queue.
    returns: mpsc::Receiver<Buffer>,
    lane: Arc<ReturnLane>,
    /// Both maps are keyed by numbers this process assigns, so they use the
    /// cheap position hasher.
    operations: HashMap<u64, Operation, PositionHashBuilder>,
    requests: HashMap<u64, Request, PositionHashBuilder>,
    queued: VecDeque<u64>,
    next_token: u64,
    closed: bool,
    /// Set by [`Self::abandon_unsubmitted`]: the submission queue still holds
    /// entries whose buffers are freed, so this queue never enters the kernel
    /// again. Dropping the ring discards them.
    abandoned: bool,
    shutdown_at: Option<Instant>,
    fatal_at: Option<Instant>,
    /// The last time the limits of this queue were looked at, and how long
    /// looks found the process standing still, in total.
    looked: Option<Instant>,
    stalled: Duration,
    /// Kind and text of the first failed enter.
    submit_failure: Option<(io::ErrorKind, String)>,
    stats: LiveIoStats,
    used_bytes: usize,
    /// When the latest [`Self::submit_and_wait_reads`] enter returned, until
    /// [`Self::progress_after_enter`] takes it.
    enter_returned: Option<Instant>,
    /// Worker wake eventfd that producers write.
    wake_fd: Option<RawFd>,
    /// The ring watches `wake_fd` with a poll request, so a write posts a CQE
    /// and ends a blocked enter. False after a refusal or at teardown.
    wake_poll_enabled: bool,
    /// One poll request is queued or in the kernel for `wake_fd`.
    wake_poll_armed: bool,
    /// Errno of the latest completed namespace write when that write failed.
    /// A resume classifies a break from it.
    last_write_errno: Option<i32>,
    hooks: Hooks,
}
impl LiveIo {
    /// Errno of the last completed namespace write, when it failed. Read by the
    /// write resume to decide whether a lost write is a transport break.
    pub(crate) fn last_write_errno(&self) -> Option<i32> {
        self.last_write_errno
    }

    pub(crate) fn write_stats(&self) -> WriteStats {
        WriteStats::from(&self.stats)
    }

    /// Fold the read counters since `recorded` into `recorded` and return the
    /// delta. One copy of the block, not a clone plus a copy.
    pub(crate) fn fold_read_stats(&self, recorded: &mut LiveIoStats) -> ReadIoDelta {
        let delta = self.stats.read_delta(recorded);
        *recorded = self.stats;
        delta
    }

    /// Descriptor that polls readable while the completion queue holds an entry.
    pub(crate) fn ring_fd(&self) -> RawFd {
        self.ring.as_raw_fd()
    }
    /// Descriptor and submission time of each operation the kernel holds.
    pub(crate) fn pending_fds(&self) -> impl Iterator<Item = (RawFd, Instant)> + '_ {
        self.operations
            .values()
            .filter_map(|operation| Some((operation.retry.target.file, operation.submitted?)))
    }

    /// Accepted SQE operations without a terminal CQE.
    pub(crate) fn outstanding(&self) -> usize {
        self.operations.len()
    }

    /// Whether this queue is closed or has recorded a submission failure.
    pub(crate) fn fatal(&self) -> bool {
        self.closed || self.fatal_at.is_some()
    }

    /// The error of the enter that closed this queue, if one did.
    pub(crate) fn submit_failure(&self) -> Option<io::Error> {
        self.submit_failure
            .as_ref()
            .map(|(kind, message)| io::Error::new(*kind, message.clone()))
    }

    /// Forget the operations whose entries the kernel never took, so that the
    /// queue can be dropped without waiting for them. Returns false, and keeps
    /// every operation, when one of them is in flight: its buffer stays until
    /// its completion. The queue has no SQPOLL thread, so the kernel reads
    /// entries only in an enter of the owning thread, and an abandoned queue
    /// makes none.
    pub(crate) fn abandon_unsubmitted(&mut self) -> bool {
        if self
            .operations
            .values()
            .any(|operation| operation.submitted.is_some())
        {
            return false;
        }
        self.operations.clear();
        self.requests.clear();
        self.closed = true;
        self.abandoned = true;
        true
    }

    /// Whether any CQE awaits harvest. A progress call is then non-blocking work.
    pub(crate) fn completion_ready(&mut self) -> bool {
        self.ring.completion_ready()
    }
}
impl Drop for LiveIo {
    fn drop(&mut self) {
        if !self.operations.is_empty() {
            eprintln!(
                "live io: dropped with {} operations outstanding",
                self.operations.len()
            );
            std::process::abort();
        }
    }
}
