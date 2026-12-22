//! Bounded live namespace data plane. Data-sync writes request RWF_DSYNC; plain
//! write CQEs do not prove persistence. Receipts and publication belong to the
//! caller. Cancellation and deadlines report only after all operations retire.
use super::live_namespace::{LiveNamespace, LiveNamespaceAccess};
use crate::distributed::sys::{Ring, Sqe};
use minibytes::Bytes;
use smallvec::SmallVec;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

mod buffers;

#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

pub use buffers::LiveWriteBuffer;

use buffers::*;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_MERGE_MEMBERS: usize = 32;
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
// Assigned lazily only to queues carrying a sampled read.
static NEXT_TRACE_QUEUE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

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

/// Persistence requested on the write itself, not a separate queue barrier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveWriteSync {
    None,
    Data,
}
#[derive(Debug)]
pub enum LiveIoResult {
    Written,
    Flushed,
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

/// Times are cumulative nanoseconds. Namespace flushes use barrier counters.
///
/// `Copy` because a read folds the whole block into its lane totals at every
/// progress call; a copy is one `memcpy` and needs no clone path.
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct LiveIoStats {
    pub read_requests: u64,
    pub write_requests: u64,
    pub read_operations: u64,
    pub write_operations: u64,
    pub requested_read_bytes: u64,
    pub requested_write_bytes: u64,
    pub completed_read_bytes: u64,
    pub completed_write_bytes: u64,
    pub completed_read_ops: u64,
    pub completed_write_ops: u64,
    pub submissions: u64,
    pub completions: u64,
    pub errors: u64,
    pub timeouts: u64,
    pub cancellations: u64,
    pub queue_ns: u128,
    pub submit_ns: u128,
    pub submit_to_cq_ns: u128,
    pub barrier_count: u64,
    pub barrier_ns: u128,
    /// Member bytes delivered as slices of the I/O block instead of a copy.
    #[serde(default)]
    pub copy_bytes_avoided: u64,
    /// Writes submitted with RWF_DSYNC (FUA on a block namespace).
    #[serde(default)]
    pub data_sync_writes: u64,
    /// Read members served in addition to the first member of each SQE.
    #[serde(default)]
    pub merged_members: u64,
    #[serde(default)]
    pub read_sqes_saved: u64,
    /// Terminal negative write CQEs, independent of acknowledgement eligibility.
    #[serde(default)]
    pub failed_write_ops: u64,
    /// Terminal nonnegative write CQEs shorter than the submitted buffer.
    #[serde(default)]
    pub short_write_ops: u64,
    /// Bytes reported by short write CQEs; acknowledgement is still unknown.
    #[serde(default)]
    pub short_write_bytes: u64,
    /// io_uring enter calls that consumed at least one SQE.
    #[serde(default)]
    pub submit_calls: u64,
    /// Every io_uring enter this queue issued: a submit, a wait, or a polled
    /// reap with nothing queued. The inline read path merges its submit and its
    /// wait into one enter, so this counter is where that saving is visible.
    #[serde(default)]
    pub enters: u64,
    /// The queue's ring was created with `IORING_SETUP_IOPOLL` in effect.
    /// Filled once at creation from the ring itself: a feature probe, not an
    /// error.
    #[serde(default)]
    pub ring_iopoll: bool,
    /// The queue's ring reports `IORING_FEAT_EXT_ARG`, so a timed enter can
    /// wait. Filled once at creation from the ring itself.
    #[serde(default)]
    pub ring_ext_arg: bool,
    /// The queue's namespace descriptors are in the ring's registered file
    /// table, so submissions name an index and skip the kernel's per-operation
    /// `fget`/`fput`. False when registration was refused; the queue then
    /// submits plain descriptors.
    #[serde(default)]
    pub file_ring_registered: bool,
    /// Read CQEs that returned `EIO` and were resubmitted (see
    /// [`READ_EIO_RETRIES`]).
    #[serde(default)]
    pub read_eio_retries: u64,
    /// Read operations that still returned `EIO` after every retry.
    #[serde(default)]
    pub read_eio_exhausted: u64,
    /// Write CQEs that returned `EIO` and were resubmitted (see
    /// `RETRY_PAGE`).
    #[serde(default)]
    pub write_eio_retries: u64,
    /// Write operations that still returned `EIO`, or failed a page rewrite,
    /// after every retry.
    #[serde(default)]
    pub write_eio_exhausted: u64,
}

/// Read-path counters since a recorded baseline.
///
/// The lane keeps one baseline per ring and folds the delta into its totals at
/// every progress call. The delta is a few words, so the fold does not clone
/// the whole statistics block. It carries every field the lane read path
/// publishes: the completed read totals, the lent-byte total, and the three
/// stage timings the lane records from these counters.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ReadIoDelta {
    /// Any submission, completion or lent-byte change since the baseline.
    pub(crate) active: bool,
    pub(crate) operations: u64,
    pub(crate) bytes: u64,
    pub(crate) copy_bytes_avoided: u64,
    pub(crate) submissions: u64,
    pub(crate) completions: u64,
    pub(crate) enters: u64,
    /// Nanoseconds, clamped to `u64` as the counter records them.
    pub(crate) queue_ns: u64,
    pub(crate) submit_ns: u64,
    pub(crate) submit_to_cq_ns: u64,
    pub(crate) read_eio_retries: u64,
    pub(crate) read_eio_exhausted: u64,
}

impl LiveIoStats {
    /// Read-path counters since `before`.
    pub(crate) fn read_delta(&self, before: &Self) -> ReadIoDelta {
        let ns = |value: u128| value.min(u64::MAX as u128) as u64;
        ReadIoDelta {
            active: self.submissions != before.submissions
                || self.completions != before.completions
                || self.enters != before.enters
                || self.copy_bytes_avoided != before.copy_bytes_avoided
                || self.read_eio_retries != before.read_eio_retries
                || self.read_eio_exhausted != before.read_eio_exhausted,
            operations: self
                .completed_read_ops
                .saturating_sub(before.completed_read_ops),
            bytes: self
                .completed_read_bytes
                .saturating_sub(before.completed_read_bytes),
            copy_bytes_avoided: self
                .copy_bytes_avoided
                .saturating_sub(before.copy_bytes_avoided),
            submissions: self.submissions.saturating_sub(before.submissions),
            completions: self.completions.saturating_sub(before.completions),
            enters: self.enters.saturating_sub(before.enters),
            queue_ns: ns(self.queue_ns.saturating_sub(before.queue_ns)),
            submit_ns: ns(self.submit_ns.saturating_sub(before.submit_ns)),
            submit_to_cq_ns: ns(self.submit_to_cq_ns.saturating_sub(before.submit_to_cq_ns)),
            read_eio_retries: self
                .read_eio_retries
                .saturating_sub(before.read_eio_retries),
            read_eio_exhausted: self
                .read_eio_exhausted
                .saturating_sub(before.read_eio_exhausted),
        }
    }
}

struct PlannedRead {
    /// Target namespace: `0` is this queue's own namespace, `i + 1` is
    /// `attached[i]`. One plan may read several WAL namespaces of a subsystem
    /// in one submission, so every read carries its own target.
    file_index: usize,
    /// A private read ring names the namespace descriptor directly. Direct
    /// reads never attach a namespace to a ring fixed-file table.
    direct_fd: Option<RawFd>,
    offset: u64,
    len: usize,
    members: SmallVec<[MemberSlice; 1]>,
}

/// One validated range before sorted merge: its target namespace and the
/// original range index that names its record slot on completion.
struct AlignedRange {
    file_index: usize,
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
    charge: usize,
}

impl ReadPlan {
    /// SQE slots this plan takes.
    pub(crate) fn slots(&self) -> usize {
        self.reads.len()
    }

    /// Bytes this plan charges.
    pub(crate) fn bytes(&self) -> usize {
        self.charge
    }
}
struct Operation {
    request: u64,
    members: SmallVec<[MemberSlice; 1]>,
    buffer: Buffer,
    write: bool,
    /// The buffer was an owned DMA write loan, so it returns to the write pool
    /// and not to the queue's block pool.
    owned: bool,
    queued: Instant,
    submitted: Option<Instant>,
    /// Present for a read or a data write: what a resubmission after `EIO`
    /// needs. A flush has no retry.
    retry: Option<Retry>,
    /// Test only: the target namespace's unique id, so a test can fail reads
    /// of one dead controller without keying on the flight id.
    #[cfg(test)]
    namespace_test_id: u64,
}

/// Page size of a page-by-page retry after an `EIO`, for a read or a write.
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
/// operation repeats its range one page per command, in order, at the same file
/// offsets from the same buffer. A read changes no state, so repeating it is
/// always safe; a write repeats bytes that the first command wrote identically
/// or did not write at all. An `EIO` on a one-page command, any other error, a
/// cancel or the deadline ends the retry and is terminal.
///
/// A rewrite duplicates no write. No new frame, offset or buffer is allocated:
/// the command reuses its own. The original command's CQE has arrived before
/// the next page command is submitted, so at most one command of the range is
/// outstanding. The frame's leased range has no other writer: block frames are
/// reserved contiguously and disjoint, and a packed layout allows one page
/// write in flight, whose next flush waits for this operation's terminal
/// completion. The operation completes once, after its last page, and only then
/// is its frame published. A crash mid-rewrite leaves the frame unacknowledged;
/// replay stops at the torn tail, exactly as for any other unacknowledged frame.
///
/// An abandoned queue never starts a write command: after `begin_shutdown`,
/// the reaper drains the detached queue while a resume rewrites the retained
/// bytes on a new queue, so a late write page could overwrite bytes the new
/// queue already wrote. A write CQE observed after shutdown is therefore
/// terminal and reports the existing unknown-write verdict.
const RETRY_PAGE: usize = 4096;

#[derive(Clone, Copy)]
struct Retry {
    target: FileTarget,
    offset: u64,
    len: u32,
    /// The original write's `RWF_DSYNC`: a rewrite must keep the tier. A read
    /// never uses it.
    data_sync: bool,
    /// Bytes of the range already retried; `None` until the first `EIO`.
    paged: Option<u32>,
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
}
struct Request {
    remaining: usize,
    records: Vec<Option<Bytes>>,
    write: bool,
    flush: bool,
    deadline: Instant,
    cancelled_at: Option<Instant>,
    error: Option<LiveIoError>,
    failed_fd: Option<RawFd>,
    charge: usize,
    trace: Option<crate::distributed::remote_db::ReadTraceChild>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct NamespaceSlot(pub(crate) u32);

/// Fixed-file slots registered once per ring: slot 0 is a queue's own
/// namespace, slots `1..=1024` are attached namespaces. The sparse table is
/// filled and cleared slot by slot with `IORING_REGISTER_FILES_UPDATE`, so no
/// namespace attach or detach waits for the ring to become idle.
const FIXED_FILE_TABLE: u32 = 1025;
const MAX_ATTACHED_NAMESPACES: usize = 1024;

pub struct LiveIo {
    ring: Ring,
    /// Own namespace of a single-namespace queue (write queues and test
    /// fixtures). A read lane's shared ring has none: every read names an
    /// attached namespace slot.
    namespace: Option<Arc<LiveNamespace>>,
    block_size: u32,
    /// Stable namespace slots. A shared read-lane ring attaches namespaces of
    /// several subsystem grants here; a detached slot is reused by a later
    /// attach, while the kernel keeps the old file until its in-flight
    /// requests complete.
    attached: Vec<Option<Arc<LiveNamespace>>>,
    /// Whether `attached[i]` currently fills fixed-file slot `i + 1`.
    slot_registered: Vec<bool>,
    own_registered: bool,
    fixed_table: bool,
    polled: bool,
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
    /// File descriptors are registered in the ring's fixed-file table instead.
    pool: Vec<Buffer>,
    /// Owned DMA write buffers. Empty until configured; then one buffer per
    /// slot of the leased write window, each one maximum frame long. A buffer
    /// can return from any thread, so the pool is shared with its loans.
    write_pool: Arc<WritePool>,
    /// Blocks returned by dropped member slices; drained only by this queue.
    returns: mpsc::Receiver<Buffer>,
    lane: Arc<ReturnLane>,
    operations: HashMap<u64, Operation>,
    requests: HashMap<u64, Request>,
    queued: VecDeque<u64>,
    next_token: u64,
    trace_queue: Option<u64>,
    closed: bool,
    shutdown_at: Option<Instant>,
    fatal_at: Option<Instant>,
    stats: LiveIoStats,
    used_bytes: usize,
    /// Instant at which the latest enter that consumed at least one SQE
    /// started. The inline read leader takes it to stamp the flights that
    /// enter posted, so their I/O stage starts at the submit syscall even when
    /// the submission was merged into the leader's waiting enter.
    last_submit_at: Option<Instant>,
    /// Worker wake eventfd that producers and the committer write.
    wake_fd: Option<RawFd>,
    /// The ring watches `wake_fd` with a poll request, so a write posts a CQE
    /// and ends a blocked enter. False after a refusal or at teardown.
    wake_poll_enabled: bool,
    /// One poll request is queued or in the kernel for `wake_fd`.
    wake_poll_armed: bool,
    #[cfg(test)]
    wake_poll_completions: u64,
    #[cfg(test)]
    fail_buffer_after: Option<usize>,
    #[cfg(test)]
    next_completion_result: Option<i32>,
    #[cfg(test)]
    next_submit_result: Option<i32>,
    /// Fails the next `submit_pending_write` like the kernel submit syscall.
    #[cfg(test)]
    next_pending_submit_result: Option<i32>,
    /// Fails the next waiting enter like a submit the kernel refuses; the
    /// queued SQEs stay queued so a later progress call can submit them.
    #[cfg(test)]
    next_enter_result: Option<i32>,
    /// `(offset, len)` of every accepted write, in submission order. Test only:
    /// a resume test proves where a rewrite landed.
    #[cfg(test)]
    submitted_writes: Vec<(u64, usize)>,
    /// `(offset, bytes)` of every page command a write retry submitted, in
    /// order. Test only: an `EIO` retry proves it rewrote the requested bytes
    /// at the requested offsets.
    #[cfg(test)]
    retried_writes: Vec<(u64, Vec<u8>)>,
    /// `(request, errno)` pairs whose every write CQE reports `errno`. Test
    /// only: a request the device keeps failing fails its page rewrites too.
    #[cfg(test)]
    failed_write_requests: Vec<(u64, i32)>,
    /// Per submitted write, whether it carried FUA. Test only: the resume must
    /// resend a frame with the sync mode its original submission recorded.
    #[cfg(test)]
    submitted_data_sync: Vec<bool>,
    /// Errno of the latest completed namespace write when that write failed.
    /// A resume classifies a break from it, so it is recorded in production.
    last_write_errno: Option<i32>,
    #[cfg(test)]
    held_ids: Vec<u64>,
    #[cfg(test)]
    completion_results: Vec<(u64, i32)>,
    /// Namespace test ids whose reads fail every completion with EIO.
    /// Test only: a controller loss is keyed to the dead namespace, not to a
    /// flight id, so a retry on a fresh controller is not affected.
    #[cfg(test)]
    failed_read_namespaces: Vec<u64>,
    #[cfg(test)]
    held_completions: Vec<LiveCompletion>,
    /// Expire the next accepted request at submission time, after its SQEs are
    /// queued, so its CQE is observed past the deadline.
    #[cfg(test)]
    expire_after_submit: bool,
}
impl LiveIo {
    /// Polled queues require kernel and device IOPOLL support. A setup or I/O
    /// error is returned; the queue never switches to interrupt mode.
    pub fn new(
        namespace: impl Into<Arc<LiveNamespace>>,
        max_inflight_slots: usize,
        max_inflight_bytes: usize,
        polled: bool,
    ) -> Result<Self, LiveIoError> {
        let namespace = namespace.into();
        let block_size = namespace.block_size;
        Self::create(
            Some(namespace),
            block_size,
            max_inflight_slots,
            max_inflight_bytes,
            polled,
            true,
        )
    }

    /// A single-namespace recovery read queue that never attaches another
    /// namespace. It registers only its dense
    /// one-slot file table, avoiding the sparse 1025-slot table allocated by
    /// the attach-capable shared ring for every short-lived recovery queue.
    pub(crate) fn new_exclusive(
        namespace: impl Into<Arc<LiveNamespace>>,
        max_inflight_slots: usize,
        max_inflight_bytes: usize,
        polled: bool,
    ) -> Result<Self, LiveIoError> {
        let namespace = namespace.into();
        let block_size = namespace.block_size;
        Self::create(
            Some(namespace),
            block_size,
            max_inflight_slots,
            max_inflight_bytes,
            polled,
            false,
        )
    }

    /// A private read ring with no own namespace and no fixed-file table.
    /// Every read names its namespace descriptor in the SQE. The ring keeps a
    /// small idle block cache so one reading thread does not allocate on every
    /// call; active calls are charged to the global pending-read byte credit.
    pub(crate) fn new_read_ring(
        block_size: u32,
        entries: usize,
        max_bytes: usize,
        polled: bool,
    ) -> Result<Self, LiveIoError> {
        let mut io = Self::create(None, block_size, entries, max_bytes, polled, false)?;
        io.max_retain_bytes = READ_RING_RETAIN_BYTES;
        // Returned blocks wait in this channel while the ring sits idle in the
        // pool. Bound that idle memory by the same retain cap as the block
        // cache; blocks above it are freed by their last dropper.
        let (sender, returns) = mpsc::sync_channel(entries.max(1));
        io.returns = returns;
        io.lane = Arc::new(ReturnLane {
            sender,
            queued_bytes: std::sync::atomic::AtomicUsize::new(0),
            max_bytes: READ_RING_RETAIN_BYTES,
        });
        Ok(io)
    }

    /// A shared read-lane ring with no own namespace. One poll group per lane
    /// drives every subsystem grant's namespaces through this ring and its one
    /// in-flight buffer budget, following SPDK's `spdk_nvme_poll_group`
    /// pattern: one polling thread owns all controllers of its poll group.
    pub(crate) fn new_shared(
        block_size: u32,
        max_inflight_slots: usize,
        max_inflight_bytes: usize,
        polled: bool,
    ) -> Result<Self, LiveIoError> {
        if !(512..=4096).contains(&block_size) || !block_size.is_power_of_two() {
            return Err(LiveIoError::Invalid("invalid block size"));
        }
        Self::create(
            None,
            block_size,
            max_inflight_slots,
            max_inflight_bytes,
            polled,
            true,
        )
    }

    fn create(
        namespace: Option<Arc<LiveNamespace>>,
        block_size: u32,
        max_inflight_slots: usize,
        max_inflight_bytes: usize,
        polled: bool,
        sparse_table: bool,
    ) -> Result<Self, LiveIoError> {
        if max_inflight_slots == 0 || max_inflight_slots > 32768 || max_inflight_bytes == 0 {
            return Err(LiveIoError::Invalid("invalid queue limits"));
        }
        let ring = Ring::new(max_inflight_slots.next_power_of_two() as u32, polled)?;
        // Record what the ring actually negotiated, so a diagnostic export can
        // tell a polled queue from an interrupt one.
        let features = ring.features();
        // At most one returned block per slot is queued, and no more than
        // `max_inflight_bytes` of them (see `ReturnLane`).
        let (sender, returns) = mpsc::sync_channel(max_inflight_slots);
        let lane = Arc::new(ReturnLane {
            sender,
            queued_bytes: AtomicUsize::new(0),
            max_bytes: max_inflight_bytes,
        });
        let alignment = (block_size as usize).max(4096);
        let write_pool = Arc::new(WritePool::new(
            max_inflight_slots,
            alignment,
            max_inflight_bytes,
        ));
        let mut io = Self {
            ring,
            namespace,
            block_size,
            attached: Vec::new(),
            slot_registered: Vec::new(),
            own_registered: false,
            fixed_table: false,
            polled,
            slots: max_inflight_slots,
            max_bytes: max_inflight_bytes,
            allocated_bytes: 0,
            retained_bytes: 0,
            max_retain_bytes: max_inflight_bytes,
            pool: Vec::new(),
            write_pool,
            returns,
            lane,
            operations: HashMap::with_capacity(max_inflight_slots),
            requests: HashMap::with_capacity(max_inflight_slots),
            queued: VecDeque::with_capacity(max_inflight_slots),
            next_token: 1,
            trace_queue: None,
            closed: false,
            shutdown_at: None,
            fatal_at: None,
            stats: LiveIoStats {
                ring_iopoll: features.iopoll,
                ring_ext_arg: features.ext_arg,
                ..LiveIoStats::default()
            },
            used_bytes: 0,
            last_submit_at: None,
            wake_fd: None,
            wake_poll_enabled: false,
            wake_poll_armed: false,
            #[cfg(test)]
            wake_poll_completions: 0,
            #[cfg(test)]
            fail_buffer_after: None,
            #[cfg(test)]
            next_completion_result: None,
            #[cfg(test)]
            next_submit_result: None,
            #[cfg(test)]
            next_pending_submit_result: None,
            #[cfg(test)]
            next_enter_result: None,
            #[cfg(test)]
            submitted_writes: Vec::new(),
            #[cfg(test)]
            submitted_data_sync: Vec::new(),
            #[cfg(test)]
            retried_writes: Vec::new(),
            #[cfg(test)]
            failed_write_requests: Vec::new(),
            last_write_errno: None,
            #[cfg(test)]
            held_ids: Vec::new(),
            #[cfg(test)]
            completion_results: Vec::new(),
            #[cfg(test)]
            failed_read_namespaces: Vec::new(),
            #[cfg(test)]
            held_completions: Vec::new(),
            #[cfg(test)]
            expire_after_submit: false,
        };
        io.init_fixed_files(sparse_table);
        Ok(io)
    }

    /// Register the fixed-file table once and fill the own-namespace slot if
    /// this queue has one. Attach-capable rings use the sparse table while a
    /// single-namespace production ring registers only its own dense slot.
    ///
    /// `io_uring_register_files_sparse` (`IORING_REGISTER_FILES2` with
    /// `IORING_RSRC_REGISTER_SPARSE`) is available since Linux 5.19. A kernel
    /// without it still accepts `IORING_REGISTER_FILES` with `-1` entries,
    /// which produces the same empty table and the same slot updates; that
    /// fallback keeps an older backport kernel (RHEL 9's 5.14) working
    /// without ever re-registering the whole table.
    fn init_fixed_files(&mut self, sparse_table: bool) {
        if sparse_table {
            if self.ring.register_files_sparse(FIXED_FILE_TABLE).is_err() {
                let empty = vec![-1 as RawFd; FIXED_FILE_TABLE as usize];
                if self.ring.register_files(&empty).is_err() {
                    // Plain descriptor submits remain valid, just without the
                    // per-I/O fixed-file saving.
                    return;
                }
            }
            self.fixed_table = true;
            if let Some(namespace) = &self.namespace {
                let fd = namespace.file.as_raw_fd();
                if self
                    .ring
                    .register_files_update(0, &[fd])
                    .is_ok_and(|updated| updated == 1)
                {
                    self.own_registered = true;
                }
            }
            self.stats.file_ring_registered = true;
            return;
        }
        let Some(namespace) = &self.namespace else {
            return;
        };
        let fd = namespace.file.as_raw_fd();
        if self.ring.register_files(&[fd]).is_ok() {
            self.fixed_table = true;
            self.own_registered = true;
            self.stats.file_ring_registered = true;
        }
    }

    /// Submission target of the namespace at `index`: `0` is this queue's own
    /// namespace, `i + 1` is `attached[i]`.
    fn target_for(&self, index: usize) -> Result<FileTarget, LiveIoError> {
        if index == 0 {
            let namespace = self
                .namespace
                .as_ref()
                .ok_or(LiveIoError::Invalid("queue has no own namespace"))?;
            return Ok(self.target(self.own_registered.then_some(0usize), &namespace.file));
        }
        let slot = index - 1;
        let namespace = self
            .attached
            .get(slot)
            .and_then(Option::as_ref)
            .ok_or(LiveIoError::Invalid("invalid namespace slot"))?;
        let fixed = self
            .slot_registered
            .get(slot)
            .copied()
            .unwrap_or(false)
            .then_some(index);
        Ok(self.target(fixed, &namespace.file))
    }

    fn target(&self, fixed: Option<usize>, file: &std::fs::File) -> FileTarget {
        if let Some(index) = fixed {
            FileTarget {
                file: index as RawFd,
                fixed_file: true,
            }
        } else {
            FileTarget {
                file: file.as_raw_fd(),
                fixed_file: false,
            }
        }
    }

    /// Watch the worker wake eventfd with a ring poll request.
    ///
    /// A producer or the committer writes this descriptor, so its poll CQE
    /// ends a blocked `io_uring_enter(GETEVENTS)` exactly as a frame CQE does.
    /// The descriptor is deliberately *not* registered as the ring completion
    /// eventfd in this mode: that signal would make the poll fire on its own
    /// CQEs. One-shot poll, re-armed after every completion; the eventfd is
    /// level-triggered, so a write that races the re-arm still fires.
    ///
    /// A refused descriptor falls back to registering the completion eventfd,
    /// which the caller's wake-poll path uses instead.
    pub(crate) fn register_worker_wake(&mut self, fd: RawFd) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: fcntl F_GETFD reads descriptor flags and touches no memory.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            if flags < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        self.wake_fd = Some(fd);
        self.wake_poll_enabled = true;
        self.wake_poll_armed = false;
        if self.push_wake_poll() {
            return Ok(());
        }
        self.wake_poll_enabled = false;
        self.ring.register_eventfd(fd)
    }

    /// Whether a ring poll watches the worker wake. The caller keeps the ring
    /// wait for a wait with no completion when this is true; otherwise it
    /// polls the descriptor itself.
    pub(crate) fn wake_poll_active(&self) -> bool {
        self.wake_poll_enabled
    }

    /// Stop watching the worker wake; the caller releases the descriptor. The
    /// poll removal is queued so teardown does not leave the request armed.
    pub(crate) fn clear_worker_wake(&mut self) {
        self.cancel_wake_poll();
        self.wake_fd = None;
    }

    /// Queue one one-shot poll on the worker wake. False leaves the SQ as it
    /// was (full), and the next progress pass retries.
    fn push_wake_poll(&mut self) -> bool {
        let Some(fd) = self.wake_fd else {
            return false;
        };
        // SAFETY: the eventfd stays open for as long as this queue owns the
        // wake, and the poll entry names no buffer. The kernel holds its own
        // file reference for the request.
        let pushed = unsafe { self.ring.push(&[(Sqe::PollAdd { fd }, WAKE_USER_DATA)]) };
        if pushed {
            self.queued.push_back(WAKE_USER_DATA);
            self.wake_poll_armed = true;
        }
        pushed
    }

    /// Put the one-shot poll back after its CQE. Called at the end of every
    /// progress pass, so a consumed wake is re-armed before the next wait and
    /// the next enter submits it with its other SQEs.
    fn ensure_wake_poll(&mut self) {
        if self.wake_poll_enabled && !self.wake_poll_armed && !self.closed {
            let _ = self.push_wake_poll();
        }
    }

    /// Remove the wake poll at teardown, or when the caller takes the
    /// descriptor back. A full SQ drops the removal; dropping the ring cancels
    /// the request.
    fn cancel_wake_poll(&mut self) {
        if self.wake_poll_enabled && self.wake_poll_armed {
            // SAFETY: the remove entry names the poll request's user data and
            // no buffer.
            let pushed = unsafe {
                self.ring.push(&[(
                    Sqe::PollRemove {
                        target: WAKE_USER_DATA,
                    },
                    WAKE_CANCEL_USER_DATA,
                )])
            };
            if pushed {
                self.queued.push_back(WAKE_CANCEL_USER_DATA);
            }
        }
        self.wake_poll_enabled = false;
        self.wake_poll_armed = false;
    }

    /// Consume the wake poll's CQE. It is not a frame completion: drain the
    /// eventfd once and let the next progress pass re-arm the poll.
    fn handle_wake_completion(&mut self, result: i32) {
        self.wake_poll_armed = false;
        #[cfg(test)]
        {
            self.wake_poll_completions += 1;
        }
        if !self.wake_poll_enabled {
            return;
        }
        if result < 0 {
            // A kernel without poll support, or a canceled request, must not
            // spin. Fall back to the completion eventfd and the caller's poll;
            // the clamp still bounds a silent ring.
            self.wake_poll_enabled = false;
            if !self.closed
                && -result != libc::ECANCELED
                && let Some(fd) = self.wake_fd
            {
                let _ = self.ring.register_eventfd(fd);
            }
            return;
        }
        if let Some(fd) = self.wake_fd {
            let mut value = 0u64;
            // SAFETY: value is writable for eight bytes and fd is the worker's
            // open eventfd.
            let read = unsafe { libc::read(fd, (&mut value as *mut u64).cast(), 8) };
            if read < 0 {
                let error = io::Error::last_os_error();
                if !matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) {
                    // A descriptor that cannot be drained would make the
                    // level-triggered poll fire forever; stop watching it and
                    // leave the clamp (and the completion-eventfd poll) as the
                    // bounds.
                    self.wake_poll_enabled = false;
                    if !self.closed {
                        let _ = self.ring.register_eventfd(fd);
                    }
                }
            }
        }
    }

    pub(crate) fn attach(
        &mut self,
        namespace: Arc<LiveNamespace>,
    ) -> Result<NamespaceSlot, LiveIoError> {
        if self.closed {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        if namespace.block_size != self.block_size {
            return Err(LiveIoError::Invalid(
                "attached namespace block size differs",
            ));
        }
        let (slot, reused) = match self.attached.iter().position(Option::is_none) {
            Some(index) => (index, true),
            None => {
                if self.attached.len() >= MAX_ATTACHED_NAMESPACES {
                    return Err(LiveIoError::Invalid("too many attached namespaces"));
                }
                (self.attached.len(), false)
            }
        };
        let fd = namespace.file.as_raw_fd();
        if !reused {
            self.attached.push(Some(namespace));
            self.slot_registered.push(false);
        } else {
            self.attached[slot] = Some(namespace);
        }
        if self.fixed_table
            && self
                .ring
                .register_files_update(slot as u32 + 1, &[fd])
                .is_ok_and(|updated| updated == 1)
        {
            self.slot_registered[slot] = true;
        }
        Ok(NamespaceSlot(slot as u32))
    }

    /// Clear one fixed-file slot and drop its namespace. Safe while other
    /// slots have I/O in flight: the kernel retains an old file reference
    /// until the requests already using it complete.
    pub(crate) fn detach(&mut self, slot: NamespaceSlot) -> bool {
        let index = slot.0 as usize;
        let Some(entry) = self.attached.get_mut(index) else {
            return false;
        };
        if entry.take().is_none() {
            return false;
        }
        if self.fixed_table && self.slot_registered.get(index).copied().unwrap_or(false) {
            let _ = self
                .ring
                .register_files_update(index as u32 + 1, &[-1 as RawFd]);
            self.slot_registered[index] = false;
        }
        true
    }

    /// Plan one read against an attached namespace.
    pub(crate) fn plan_read_request_at(
        &self,
        slot: NamespaceSlot,
        ranges: &[(u64, usize)],
    ) -> Result<ReadPlan, LiveIoError> {
        let namespace = self
            .attached
            .get(slot.0 as usize)
            .and_then(Option::as_ref)
            .ok_or(LiveIoError::Invalid("invalid namespace slot"))?;
        let reads = self.plan_reads_single(slot.0 as usize + 1, namespace.bytes, ranges)?;
        let charge = self.plan_charge(&reads)?;
        Ok(ReadPlan { reads, charge })
    }

    /// Plan one read against this queue's own namespace.
    pub(crate) fn plan_read_request(
        &self,
        ranges: &[(u64, usize)],
    ) -> Result<ReadPlan, LiveIoError> {
        let namespace = self
            .namespace
            .as_ref()
            .ok_or(LiveIoError::Invalid("queue has no own namespace"))?;
        let reads = self.plan_reads_single(0, namespace.bytes, ranges)?;
        let charge = self.plan_charge(&reads)?;
        Ok(ReadPlan { reads, charge })
    }

    /// Plan one read whose ranges may lie in different attached namespaces,
    /// each as `(file_index, offset, len)` where `file_index` is `0` for this
    /// queue's own namespace and `i + 1` for `attached[i]`. Ranges in different
    /// namespaces never merge; one plan and one submission cover them all.
    pub(crate) fn plan_read_request_files(
        &self,
        ranges: &[(usize, u64, usize)],
    ) -> Result<ReadPlan, LiveIoError> {
        let reads = self.plan_reads_files(ranges)?;
        let charge = self.plan_charge(&reads)?;
        Ok(ReadPlan { reads, charge })
    }

    /// Plan one read whose ranges name namespaces by plain descriptor.
    pub(crate) fn plan_read_request_direct(
        &self,
        ranges: &[(RawFd, u64, u64, usize)],
    ) -> Result<ReadPlan, LiveIoError> {
        let reads = self.plan_reads_direct(ranges)?;
        let charge = self.plan_charge(&reads)?;
        Ok(ReadPlan { reads, charge })
    }

    /// Queue one planned direct read without entering the kernel. The caller
    /// submits and waits with [`Self::submit_and_wait_reads`].
    pub(crate) fn submit_planned_direct(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_planned(id, plan, deadline, trace, false)
    }

    /// Submit every queued SQE and wait up to `timeout` for `wait_nr`
    /// completions. Interrupt rings use one timed enter; IOPOLL rings make one
    /// non-blocking polled enter and return whether a completion is ready.
    pub(crate) fn submit_and_wait_reads(
        &mut self,
        wait_nr: usize,
        timeout: Duration,
    ) -> Result<bool, LiveIoError> {
        if self.closed || self.fatal_at.is_some() {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        let pending = self.ring.queued();
        let started = Instant::now();
        #[cfg(test)]
        if let Some(errno) = self.next_enter_result.take() {
            self.account_submissions(pending, started);
            if matches!(
                errno,
                libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN | libc::EWOULDBLOCK
            ) {
                return Ok(false);
            }
            let error = io::Error::from_raw_os_error(errno);
            self.mark_submission_error(&error);
            return Err(LiveIoError::Io(error));
        }
        let result = if self.polled {
            self.ring.submit(true)
        } else {
            let wait_nr =
                u32::try_from(wait_nr).map_err(|_| LiveIoError::Invalid("wait count overflow"))?;
            self.ring.submit_and_wait_n_timeout(wait_nr, timeout)
        };
        self.account_submissions(pending, started);
        match result {
            Ok(_) => Ok(self.completion_ready()),
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(
                        libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN | libc::EWOULDBLOCK
                    )
                ) =>
            {
                Ok(false)
            }
            Err(error) => {
                self.mark_submission_error(&error);
                Err(LiveIoError::Io(error))
            }
        }
    }

    /// Submit a read planned against an attached namespace.
    #[cfg(test)]
    pub(crate) fn submit_planned_reads_at(
        &mut self,
        id: u64,
        slot: NamespaceSlot,
        plan: ReadPlan,
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        if !self
            .attached
            .get(slot.0 as usize)
            .is_some_and(Option::is_some)
        {
            return Err(LiveIoError::Invalid("invalid namespace slot"));
        }
        self.submit_planned(id, plan, deadline, trace, true)
    }

    /// Submit one inline read. A polled ring leaves the SQE queued so the
    /// leader's next non-blocking enter posts it and reaps in one
    /// `io_uring_enter`; its spin loop reaches that enter within microseconds.
    /// An interrupt ring posts the SQE now: its loser waits on the ring
    /// descriptor, which only a posted SQE can wake.
    pub(crate) fn submit_planned_reads_inline(
        &mut self,
        id: u64,
        slot: Option<NamespaceSlot>,
        plan: ReadPlan,
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let submit_now = !self.polled;
        if let Some(slot) = slot
            && !self
                .attached
                .get(slot.0 as usize)
                .is_some_and(Option::is_some)
        {
            return Err(LiveIoError::Invalid("invalid namespace slot"));
        }
        self.submit_planned(id, plan, deadline, trace, submit_now)
    }

    /// Submit a read planned against this queue's own namespace.
    pub(crate) fn submit_planned_reads_traced(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_planned(id, plan, deadline, trace, true)
    }

    /// Submit now for an ordinary lane, or enqueue the SQEs for a deferred
    /// lane-worker batch without entering the kernel.
    pub(crate) fn submit_planned_reads_traced_or_deferred(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
        defer: bool,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_planned(id, plan, deadline, trace, !defer)
    }

    fn submit_planned(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
        submit_now: bool,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let outcome = self.submit(id, plan.reads, None, deadline, trace)?;
        if submit_now && outcome == LiveSubmitOutcome::Submitted {
            // Start the I/O now: a lane keeps several requests in flight and
            // must not wait for its next progress call to submit. A deferred
            // caller leaves the SQE for its waiting enter instead.
            let _ = self.flush_submissions();
        }
        Ok(outcome)
    }

    /// Errno of the last completed namespace write, when it failed. Read by the
    /// write resume to decide whether a lost write is a transport break.
    pub(crate) fn last_write_errno(&self) -> Option<i32> {
        self.last_write_errno
    }

    pub fn stats(&self) -> LiveIoStats {
        self.stats
    }

    /// Fold the read counters since `recorded` into `recorded` and return the
    /// delta. One copy of the block, not a clone plus a copy.
    pub(crate) fn fold_read_stats(&self, recorded: &mut LiveIoStats) -> ReadIoDelta {
        let delta = self.stats.read_delta(recorded);
        *recorded = self.stats;
        delta
    }
    pub fn namespace(&self) -> Option<&Arc<LiveNamespace>> {
        self.namespace.as_ref()
    }

    /// Any live namespace of this ring, preferring the own namespace. Used to
    /// place a read lane on the device of its first attached namespace.
    #[cfg(test)]
    pub(crate) fn first_namespace(&self) -> Option<&Arc<LiveNamespace>> {
        self.namespace
            .as_ref()
            .or_else(|| self.attached.iter().find_map(Option::as_ref))
    }
    /// Descriptor that polls readable while the completion queue holds an entry.
    pub(crate) fn ring_fd(&self) -> RawFd {
        self.ring.as_raw_fd()
    }
    /// Bytes currently held by idle blocks in this ring's cache.
    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
    /// Bytes returned by dropped slices and still queued for this ring.
    #[cfg(test)]
    pub(crate) fn pending_return_bytes(&self) -> usize {
        self.lane.queued_bytes.load(Ordering::Relaxed)
    }
    /// Accepted SQE operations without a terminal CQE.
    pub(crate) fn outstanding(&self) -> usize {
        self.operations.len()
    }
    /// The instant at which the latest enter that consumed at least one SQE
    /// started, taken once. The inline read leader stamps the flights that
    /// enter posted with it, so their I/O stage starts at the submit syscall,
    /// not at the earlier queuing of the SQE.
    pub(crate) fn take_submission_instant(&mut self) -> Option<Instant> {
        self.last_submit_at.take()
    }
    /// Whether this queue polls completions instead of sleeping on its ring.
    pub(crate) fn polled(&self) -> bool {
        self.polled
    }

    /// Whether this queue is closed or has recorded a submission failure.
    pub(crate) fn fatal(&self) -> bool {
        self.closed || self.fatal_at.is_some()
    }

    /// Whether any CQE awaits harvest. A progress call is then non-blocking work.
    pub(crate) fn completion_ready(&mut self) -> bool {
        self.ring.completion_ready()
    }
    /// Free request credit: `(SQE slots, bytes)` another read may take now.
    pub(crate) fn credit(&self) -> (usize, usize) {
        (
            self.slots.saturating_sub(self.operations.len()),
            self.max_bytes.saturating_sub(self.used_bytes),
        )
    }
    /// Total request credit, for the check that a read fits an idle queue.
    pub(crate) fn capacity(&self) -> (usize, usize) {
        (self.slots, self.max_bytes)
    }
    fn plan_charge(&self, reads: &[PlannedRead]) -> Result<usize, LiveIoError> {
        let slack = (self.block_size as usize).max(4096) - 1;
        reads
            .iter()
            .try_fold(0usize, |total, read| {
                total.checked_add(if read.len == 0 {
                    0
                } else {
                    read.len.checked_add(slack)?
                })
            })
            .ok_or(LiveIoError::Invalid("request charge overflow"))
    }
    #[cfg(test)]
    fn plan_reads(
        &self,
        bytes: u64,
        ranges: &[(u64, usize)],
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        self.plan_reads_single(0, bytes, ranges)
    }

    fn plan_reads_single(
        &self,
        file_index: usize,
        bytes: u64,
        ranges: &[(u64, usize)],
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        if ranges.is_empty() || ranges.len() > self.slots * MAX_MERGE_MEMBERS {
            return Err(LiveIoError::Invalid("request exceeds member limit"));
        }
        let mut aligned = SmallVec::<[AlignedRange; 32]>::with_capacity(ranges.len());
        for (index, &(offset, len)) in ranges.iter().enumerate() {
            let (start, size, member) = self.range(bytes, offset, len)?;
            aligned.push(AlignedRange {
                file_index,
                direct_fd: None,
                offset: start,
                len: size,
                member,
                member_len: len,
                index,
            });
        }
        self.plan_aligned(aligned, ranges.len())
    }

    fn plan_reads_files(
        &self,
        ranges: &[(usize, u64, usize)],
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        if ranges.is_empty() || ranges.len() > self.slots * MAX_MERGE_MEMBERS {
            return Err(LiveIoError::Invalid("request exceeds member limit"));
        }
        let mut aligned = SmallVec::<[AlignedRange; 32]>::with_capacity(ranges.len());
        for (index, &(file_index, offset, len)) in ranges.iter().enumerate() {
            let bytes = self.namespace_bytes(file_index)?;
            let (start, size, member) = self.range(bytes, offset, len)?;
            aligned.push(AlignedRange {
                file_index,
                direct_fd: None,
                offset: start,
                len: size,
                member,
                member_len: len,
                index,
            });
        }
        self.plan_aligned(aligned, ranges.len())
    }

    /// Plan one read across namespaces named by plain descriptors. Each range
    /// is `(fd, namespace_bytes, offset, len)`. Ranges on the same descriptor
    /// may merge; different descriptors never merge.
    fn plan_reads_direct(
        &self,
        ranges: &[(RawFd, u64, u64, usize)],
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        if ranges.is_empty() || ranges.len() > self.slots * MAX_MERGE_MEMBERS {
            return Err(LiveIoError::Invalid("request exceeds member limit"));
        }
        let mut aligned = SmallVec::<[AlignedRange; 32]>::with_capacity(ranges.len());
        for (index, &(fd, bytes, offset, len)) in ranges.iter().enumerate() {
            if fd < 0 {
                return Err(LiveIoError::Invalid("invalid descriptor"));
            }
            let (start, size, member) = self.range(bytes, offset, len)?;
            aligned.push(AlignedRange {
                file_index: fd as usize,
                direct_fd: Some(fd),
                offset: start,
                len: size,
                member,
                member_len: len,
                index,
            });
        }
        self.plan_aligned(aligned, ranges.len())
    }

    /// Byte length of the namespace at `file_index` (`0` own, `i + 1` attached).
    fn namespace_bytes(&self, file_index: usize) -> Result<u64, LiveIoError> {
        if file_index == 0 {
            return self
                .namespace
                .as_ref()
                .map(|namespace| namespace.bytes)
                .ok_or(LiveIoError::Invalid("queue has no own namespace"));
        }
        self.attached
            .get(file_index - 1)
            .and_then(Option::as_ref)
            .map(|namespace| namespace.bytes)
            .ok_or(LiveIoError::Invalid("invalid namespace slot"))
    }

    fn plan_aligned(
        &self,
        mut aligned: SmallVec<[AlignedRange; 32]>,
        range_count: usize,
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        aligned.sort_unstable_by_key(|range| {
            (range.direct_fd, range.file_index, range.offset, range.index)
        });
        let slack = (self.block_size as usize).max(4096) - 1;
        let max_read = self.max_bytes.saturating_sub(slack).min(u32::MAX as usize);
        let mut reads = SmallVec::<[PlannedRead; 1]>::with_capacity(range_count);
        for AlignedRange {
            file_index,
            direct_fd,
            offset,
            len,
            member,
            member_len,
            index,
        } in aligned
        {
            let end = offset + len as u64; // range() checked namespace bounds.
            if let Some(read) = reads.last_mut() {
                let read_end = read.offset + read.len as u64;
                let merged_len = end.max(read_end) - read.offset;
                if read.file_index == file_index
                    && read.direct_fd == direct_fd
                    && offset <= read_end
                    && read.members.len() < MAX_MERGE_MEMBERS
                    && merged_len <= max_read as u64
                {
                    read.len = merged_len as usize;
                    read.members.push(MemberSlice {
                        index,
                        start: (offset - read.offset) as usize + member,
                        len: member_len,
                    });
                    continue;
                }
            }
            reads.push(PlannedRead {
                file_index,
                direct_fd,
                offset,
                len,
                members: smallvec::smallvec![MemberSlice {
                    index,
                    start: member,
                    len: member_len
                }],
            });
        }
        Ok(reads)
    }
    fn range(
        &self,
        bytes: u64,
        offset: u64,
        len: usize,
    ) -> Result<(u64, usize, usize), LiveIoError> {
        if len == 0 {
            return Err(LiveIoError::Invalid("empty range"));
        }
        let block = u64::from(self.block_size);
        let end = offset
            .checked_add(u64::try_from(len).map_err(|_| LiveIoError::Invalid("range overflow"))?)
            .ok_or(LiveIoError::Invalid("range overflow"))?;
        if end > bytes {
            return Err(LiveIoError::Invalid("range exceeds namespace"));
        }
        let start = offset / block * block;
        let aligned_end = end
            .checked_add(block - 1)
            .ok_or(LiveIoError::Invalid("range overflow"))?
            / block
            * block;
        let size = usize::try_from(aligned_end - start)
            .map_err(|_| LiveIoError::Invalid("range overflow"))?;
        if size > u32::MAX as usize {
            return Err(LiveIoError::Invalid("range too large"));
        }
        Ok((start, size, (offset - start) as usize))
    }
    /// Re-admits blocks that dropped member slices returned. Lent blocks left
    /// the byte budget, so a block re-enters only while the budget has room;
    /// retained slices therefore cannot starve this queue. Bounded by `slots`.
    fn reclaim(&mut self) {
        for _ in 0..self.slots {
            let Ok(buffer) = self.returns.try_recv() else {
                return;
            };
            let len = buffer.data.len();
            self.lane.queued_bytes.fetch_sub(len, Ordering::Relaxed);
            if self
                .allocated_bytes
                .checked_add(len)
                .is_some_and(|n| n <= self.max_bytes)
                && self.retained_bytes.saturating_add(len) <= self.max_retain_bytes
            {
                self.allocated_bytes += len;
                self.retained_bytes += len;
                self.pool.push(buffer);
            }
        }
    }
    fn own_namespace(&self) -> Result<&Arc<LiveNamespace>, LiveIoError> {
        self.namespace
            .as_ref()
            .ok_or(LiveIoError::Invalid("queue has no own namespace"))
    }

    fn buffer(&mut self, len: usize) -> Result<Buffer, LiveIoError> {
        #[cfg(test)]
        if let Some(left) = self.fail_buffer_after.as_mut() {
            if *left == 0 {
                self.fail_buffer_after = None;
                return Err(LiveIoError::Invalid("injected buffer failure"));
            }
            *left -= 1;
        }
        self.reclaim();
        if let Some(index) = self.pool.iter().position(|b| b.len == len) {
            let buffer = self.pool.swap_remove(index);
            self.retained_bytes -= buffer.data.len();
            return Ok(buffer);
        }
        let align = (self.block_size as usize).max(4096);
        let charge = len
            .checked_add(align - 1)
            .ok_or(LiveIoError::Invalid("buffer overflow"))?;
        while self
            .allocated_bytes
            .checked_add(charge)
            .is_none_or(|n| n > self.max_bytes)
        {
            let Some(buffer) = self.pool.pop() else {
                return Err(LiveIoError::Invalid("buffer capacity exhausted"));
            };
            self.retained_bytes -= buffer.data.len();
            self.allocated_bytes -= buffer.data.len();
        }
        let b = Buffer::new(len, align);
        self.allocated_bytes += b.data.len();
        Ok(b)
    }
    /// Returns a prepared operation's DMA buffer to the pool that owns it. Only
    /// called before an SQE names it, so no device reference exists.
    fn release_prepared(&mut self, op: Operation) {
        if op.owned {
            self.write_pool.release(op.buffer);
        } else {
            Self::return_buffer(
                &mut self.pool,
                &mut self.retained_bytes,
                &mut self.allocated_bytes,
                self.max_retain_bytes,
                op.buffer,
            );
        }
    }

    /// Return a block to this ring's idle cache, or drop it when the retained
    /// byte cap is reached. `allocated_bytes` already counts the block.
    fn return_buffer(
        pool: &mut Vec<Buffer>,
        retained_bytes: &mut usize,
        allocated_bytes: &mut usize,
        max_retain_bytes: usize,
        buffer: Buffer,
    ) {
        let len = buffer.data.len();
        if retained_bytes.saturating_add(len) <= max_retain_bytes {
            *retained_bytes += len;
            pool.push(buffer);
        } else {
            *allocated_bytes -= len;
        }
    }
    /// Tests slot and byte credit without borrowing a buffer.
    pub(crate) fn has_credit(&self, len: usize) -> bool {
        self.operations.len() < self.slots
            && len
                .checked_add((self.block_size as usize).max(4096) - 1)
                .and_then(|charge| self.used_bytes.checked_add(charge))
                .is_some_and(|bytes| bytes <= self.max_bytes)
    }

    /// Sizes the owned DMA write pool at open: `slots` buffers of `frame_bytes`
    /// usable bytes, which is one buffer per slot of the leased write window.
    ///
    /// The capacity is fixed here and never grows. A buffer is allocated on
    /// first use up to that capacity, so the pool holds at most
    /// `slots * (frame_bytes + alignment - 1)` bytes and the steady-state frame
    /// path allocates nothing. Call this once, while the queue is idle and
    /// before the first write buffer exists. A queue that never configures one
    /// keeps the dynamic exact-length write budget of `max_inflight_bytes`.
    pub fn configure_write_pool(
        &mut self,
        slots: usize,
        frame_bytes: usize,
    ) -> Result<(), LiveIoError> {
        if self.closed || self.fatal_at.is_some() {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        if slots == 0 || slots > self.slots {
            return Err(LiveIoError::Invalid(
                "write pool exceeds the queue slot count",
            ));
        }
        let pool = Arc::get_mut(&mut self.write_pool)
            .ok_or(LiveIoError::Invalid("write pool already in use"))?;
        pool.configure(slots, frame_bytes)
    }

    /// Takes one owned aligned write buffer of at least `len` bytes, or returns
    /// Full without waiting. On a queue with a configured pool the buffer holds
    /// one maximum frame; otherwise it holds exactly `len` bytes under the
    /// queue's byte budget. Bytes are initialized but may hold a prior write.
    /// Callers must fill the whole frame, including padding, before submitting.
    ///
    /// The value owns its allocation and does not borrow this queue, so a filler
    /// thread can hold it and the queue's owner can submit it afterwards. It
    /// returns to the pool only when its CQE is harvested, when submission is
    /// refused, or when it is dropped before submission.
    pub fn write_buffer(&mut self, len: usize) -> Result<LiveWriteBuffer, LiveIoError> {
        if self.closed || self.fatal_at.is_some() {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        #[cfg(test)]
        if let Some(errno) = self.next_submit_result.take() {
            self.stats.errors += 1;
            return Err(LiveIoError::Io(io::Error::from_raw_os_error(errno)));
        }
        let namespace = self.own_namespace()?;
        if namespace.access != LiveNamespaceAccess::ReadWrite {
            return Err(LiveIoError::Invalid("namespace is read only"));
        }
        let (_, size, member) = self.range(namespace.bytes, 0, len)?;
        if member != 0 || size != len {
            return Err(LiveIoError::Invalid("write must cover aligned whole frame"));
        }
        let charge = len
            .checked_add((self.block_size as usize).max(4096) - 1)
            .ok_or(LiveIoError::Invalid("buffer overflow"))?;
        if self.operations.len() == self.slots
            || self
                .used_bytes
                .checked_add(charge)
                .is_none_or(|n| n > self.max_bytes)
        {
            return Err(LiveIoError::Full);
        }
        let buffer = self.write_pool.acquire(len)?;
        Ok(LiveWriteBuffer {
            buffer: Some(buffer),
            pool: Arc::clone(&self.write_pool),
        })
    }

    pub fn submit_write(
        &mut self,
        id: u64,
        offset: u64,
        data: &[u8],
        sync: LiveWriteSync,
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let namespace = self.own_namespace()?;
        if namespace.access != LiveNamespaceAccess::ReadWrite {
            return Err(LiveIoError::Invalid("namespace is read only"));
        }
        let (start, size, member) = self.range(namespace.bytes, offset, data.len())?;
        if member != 0 || size != data.len() {
            return Err(LiveIoError::Invalid("write must cover aligned whole frame"));
        }
        self.submit(
            id,
            smallvec::smallvec![PlannedRead {
                file_index: 0,
                direct_fd: None,
                offset: start,
                len: size,
                members: smallvec::smallvec![MemberSlice {
                    index: 0,
                    start: 0,
                    len: size,
                }],
            }],
            Some((WriteData::Borrowed(data), sync)),
            deadline,
            None,
        )
    }

    /// Submits a buffer taken by [`Self::write_buffer`]. Called through
    /// [`LiveWriteBuffer::submit_write_buffer`], which owns the buffer. Every
    /// error path returns the buffer to its pool before this function returns:
    /// no SQE names it then, so the device cannot read it.
    fn submit_write_buffer(
        &mut self,
        buffer: Buffer,
        id: u64,
        offset: u64,
        sync: LiveWriteSync,
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let len = buffer.len;
        let mut owned = Some(buffer);
        let result = self.submit_owned_write(id, offset, len, sync, deadline, &mut owned);
        if let Some(buffer) = owned.take() {
            self.write_pool.release(buffer);
        }
        result
    }

    fn submit_owned_write(
        &mut self,
        id: u64,
        offset: u64,
        len: usize,
        sync: LiveWriteSync,
        deadline: Instant,
        buffer: &mut Option<Buffer>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let namespace = self.own_namespace()?;
        if namespace.access != LiveNamespaceAccess::ReadWrite {
            return Err(LiveIoError::Invalid("namespace is read only"));
        }
        let (start, size, member) = self.range(namespace.bytes, offset, len)?;
        if member != 0 || size != len {
            return Err(LiveIoError::Invalid("write must cover aligned whole frame"));
        }
        self.submit(
            id,
            smallvec::smallvec![PlannedRead {
                file_index: 0,
                direct_fd: None,
                offset: start,
                len: size,
                members: smallvec::smallvec![MemberSlice {
                    index: 0,
                    start: 0,
                    len: size,
                }],
            }],
            Some((WriteData::Owned(buffer), sync)),
            deadline,
            None,
        )
    }
    /// Flush all writes completed before admission on this namespace. A flush
    /// owns one slot and no DMA buffer until its terminal CQE; an uncertain
    /// completion has the same unknown-outcome class as a data-sync write.
    pub(crate) fn submit_flush(&mut self, id: u64, deadline: Instant) -> Result<u64, LiveIoError> {
        if self.own_namespace()?.access != LiveNamespaceAccess::ReadWrite {
            return Err(LiveIoError::Invalid("namespace is read only"));
        }
        // Only flush admission passes a zero-length operation to `submit`.
        match self.submit(
            id,
            smallvec::smallvec![PlannedRead {
                file_index: 0,
                direct_fd: None,
                offset: 0,
                len: 0,
                members: SmallVec::new(),
            }],
            Some((WriteData::Borrowed(&[]), LiveWriteSync::None)),
            deadline,
            None,
        )? {
            LiveSubmitOutcome::Submitted => {
                // Submit before the worker waits on its CQE eventfd.
                let _ = self.flush_submissions();
                Ok(id)
            }
            LiveSubmitOutcome::Full => Err(LiveIoError::Full),
        }
    }
    pub fn submit_reads(
        &mut self,
        id: u64,
        ranges: &[(u64, usize)],
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_reads_traced(id, ranges, deadline, None)
    }
    /// Plan and submit one read against this queue's own namespace.
    pub(crate) fn submit_reads_traced(
        &mut self,
        id: u64,
        ranges: &[(u64, usize)],
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let plan = self.plan_read_request(ranges)?;
        self.submit_planned_reads_traced(id, plan, deadline, trace)
    }
    fn submit(
        &mut self,
        id: u64,
        ranges: SmallVec<[PlannedRead; 1]>,
        mut data: Option<(WriteData<'_>, LiveWriteSync)>,
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        if self.closed || self.fatal_at.is_some() {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        if ranges.is_empty() || self.requests.contains_key(&id) {
            return Err(LiveIoError::Invalid("empty or duplicate request"));
        }
        if Instant::now() >= deadline {
            // Nothing was submitted and no buffer left the pool: the caller
            // may retry this read. A reused buffer could still receive DMA, so
            // only a request that never reached the ring is retry-safe.
            self.stats.timeouts += 1;
            return Err(LiveIoError::Timeout);
        }
        let charge = self.plan_charge(&ranges)?;
        if ranges.len() > self.slots || charge > self.max_bytes {
            return if data.is_some() {
                Err(LiveIoError::Invalid("request exceeds queue limit"))
            } else {
                Ok(LiveSubmitOutcome::Full)
            };
        }
        if self.operations.len() + ranges.len() > self.slots
            || self
                .used_bytes
                .checked_add(charge)
                .is_none_or(|n| n > self.max_bytes)
        {
            return Ok(LiveSubmitOutcome::Full);
        }
        let end = self
            .next_token
            .checked_add(ranges.len() as u64)
            .ok_or(LiveIoError::Invalid("token exhausted"))?;
        let members: usize = ranges.iter().map(|read| read.members.len()).sum();
        let read_bytes: u64 = ranges.iter().map(|read| read.len as u64).sum();
        let operations = ranges.len();
        let flush = data.is_some() && read_bytes == 0;
        let owned = matches!(data, Some((WriteData::Owned(_), _)));
        // Scalar reads and writes keep all transient SQE metadata inline.
        let mut entries = SmallVec::<[(Sqe, u64); 1]>::with_capacity(ranges.len());
        let mut prepared = SmallVec::<[(u64, Operation); 1]>::with_capacity(ranges.len());
        for (index, read) in ranges.into_iter().enumerate() {
            let PlannedRead {
                file_index,
                direct_fd,
                offset,
                len,
                members,
            } = read;
            let target = match direct_fd {
                Some(fd) => FileTarget {
                    file: fd,
                    fixed_file: false,
                },
                None => match self.target_for(file_index) {
                    Ok(target) => target,
                    Err(error) => {
                        for (_, op) in prepared {
                            self.release_prepared(op);
                        }
                        return Err(error);
                    }
                },
            };
            #[cfg(test)]
            let namespace_test_id = (if direct_fd.is_some() {
                Some(0)
            } else if file_index == 0 {
                self.namespace.as_ref().map(|ns| ns.test_id)
            } else {
                self.attached
                    .get(file_index - 1)
                    .and_then(Option::as_ref)
                    .map(|ns| ns.test_id)
            })
            .unwrap_or(0);
            let buffer = if flush {
                Ok(Buffer {
                    data: Vec::new(),
                    start: 0,
                    len: 0,
                })
            } else {
                match data.as_mut() {
                    Some((WriteData::Owned(buffer), _)) => buffer
                        .take()
                        .ok_or(LiveIoError::Invalid("write buffer missing")),
                    _ => self.buffer(len),
                }
            };
            let mut buffer = match buffer {
                Ok(buffer) => buffer,
                Err(error) => {
                    for (_, op) in prepared {
                        self.release_prepared(op);
                    }
                    return Err(error);
                }
            };
            if let Some((WriteData::Borrowed(data), _)) = &data {
                buffer.slice_mut().copy_from_slice(data);
            }
            let token = self.next_token + index as u64;
            let entry = if flush {
                Sqe::DataSync {
                    fd: target.file,
                    fixed_file: target.fixed_file,
                }
            } else if data.is_some() {
                Sqe::Write {
                    fd: target.file,
                    buf: buffer.ptr(),
                    len: len as u32,
                    offset,
                    data_sync: matches!(data, Some((_, LiveWriteSync::Data))),
                    fixed_file: target.fixed_file,
                }
            } else {
                Sqe::Read {
                    fd: target.file,
                    buf: buffer.ptr(),
                    len: len as u32,
                    offset,
                    fixed_file: target.fixed_file,
                }
            };
            entries.push((entry, token));
            #[cfg(test)]
            if data.is_some() && !flush {
                self.submitted_writes.push((offset, len));
                self.submitted_data_sync
                    .push(matches!(data, Some((_, LiveWriteSync::Data))));
            }
            prepared.push((
                token,
                Operation {
                    request: id,
                    members,
                    buffer,
                    write: data.is_some(),
                    owned,
                    queued: Instant::now(),
                    submitted: None,
                    retry: (!flush).then_some(Retry {
                        target,
                        offset,
                        len: len as u32,
                        data_sync: matches!(data, Some((_, LiveWriteSync::Data))),
                        paged: None,
                    }),
                    #[cfg(test)]
                    namespace_test_id,
                },
            ));
        }
        // SAFETY: SQEs reference buffers moved into `operations` below and those
        // allocations remain alive until every terminal CQE. A fixed-file SQE
        // names a slot whose kernel file reference is held for this request's
        // lifetime: a fixed-file update replaces the slot under the ring lock and
        // defers release of the old file until in-flight requests release the old
        // resource node (both register_files_sparse and the pre-5.19 dense
        // register_files fallback use that same fixed-file update path; verified
        // in Linux v5.14 fs/io_uring.c __io_sqe_files_update/io_rsrc_node_switch).
        // A direct-fd SQE names an open descriptor whose lifetime is held
        // outside this ring: the lane path keeps its namespace Arc in
        // `attached` and detaches only after `grant_idle`, while the direct
        // path keeps the FileSlot active reference (and its LiveNamespace)
        // in ActiveCall or QuarantineJob until the terminal CQE. Neither path
        // may drop or retire the slot while this operation is outstanding.
        if !unsafe { self.ring.push(&entries) } {
            for (_, op) in prepared {
                self.release_prepared(op);
            }
            return Ok(LiveSubmitOutcome::Full);
        }
        for (token, op) in prepared {
            self.operations.insert(token, op);
        }
        if let Some(trace) = trace
            && self.trace_queue.is_none()
        {
            self.trace_queue = NEXT_TRACE_QUEUE
                .fetch_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |value| value.checked_add(1),
                )
                .ok();
            if self.trace_queue.is_none() {
                trace.event("live_io_queue_id_exhausted");
            }
        }
        // Test-only: an accepted request can be made already overdue at
        // insertion, so its CQE is observed past the deadline, with no sleep.
        #[cfg(test)]
        let deadline = if std::mem::take(&mut self.expire_after_submit) {
            Instant::now()
        } else {
            deadline
        };
        self.requests.insert(
            id,
            Request {
                remaining: operations,
                records: if data.is_some() {
                    Vec::new()
                } else {
                    (0..members).map(|_| None).collect()
                },
                write: data.is_some(),
                flush,
                deadline,
                cancelled_at: None,
                error: None,
                failed_fd: None,
                charge,
                trace: trace.cloned(),
            },
        );
        self.used_bytes += charge;
        self.queued.extend(self.next_token..end);
        self.next_token = end;
        if flush {
            self.stats.barrier_count += 1;
        } else if data.is_some() {
            self.stats.write_requests += 1;
            self.stats.write_operations += operations as u64;
            self.stats.requested_write_bytes += read_bytes;
            if matches!(data, Some((_, LiveWriteSync::Data))) {
                self.stats.data_sync_writes += operations as u64;
            }
        } else {
            self.stats.read_requests += 1;
            self.stats.read_operations += operations as u64;
            self.stats.requested_read_bytes += read_bytes;
            self.stats.merged_members += (members - operations) as u64;
            self.stats.read_sqes_saved += (members - operations) as u64;
        }
        Ok(LiveSubmitOutcome::Submitted)
    }
    /// Cancellation does not release ownership or imply that a write had no effect.
    pub fn cancel(&mut self, id: u64) {
        if let Some(r) = self.requests.get_mut(&id) {
            r.cancelled_at.get_or_insert_with(Instant::now);
        }
    }
    pub fn begin_shutdown(&mut self) {
        self.closed = true;
        self.shutdown_at.get_or_insert_with(Instant::now);
        // Remove the wake poll so teardown does not leave it armed. The
        // cancellation CQE is drained by `progress` and is not a request.
        self.cancel_wake_poll();
        // Submit the removal (and any queued request) now; with no request
        // left to drain, `shutdown` would otherwise only drop the ring.
        let _ = self.flush_submissions();
    }
    /// Submit queued SQEs and wait for a CQE until the timeout. Polled queues
    /// spin with non-blocking kernel enters; interrupt queues sleep.
    /// Does not harvest completions; `progress` retains that responsibility.
    pub fn wait(&mut self, timeout: Duration) -> Result<bool, LiveIoError> {
        if self.polled {
            let deadline = Instant::now()
                .checked_add(timeout)
                .ok_or(LiveIoError::Invalid("wait deadline overflow"))?;
            while !self.completion_ready() {
                if Instant::now() >= deadline {
                    return Ok(false);
                }
                self.flush_submissions()?;
                std::hint::spin_loop();
            }
            return Ok(true);
        }
        let pending = self.ring.queued();
        let started = Instant::now();
        #[cfg(test)]
        if let Some(errno) = self.next_enter_result.take() {
            // The kernel refused this submit-and-wait enter. The SQEs stay
            // queued, exactly as after a failed submit, so this is a
            // submission error and not a wait timeout. The enter itself is
            // still a syscall, so it is accounted like one.
            let error = io::Error::from_raw_os_error(errno);
            self.account_submissions(pending, started);
            self.mark_submission_error(&error);
            return Err(LiveIoError::Io(error));
        }
        let result = self.ring.submit_and_wait_timeout(timeout);
        self.account_submissions(pending, started);
        match result {
            Ok(_) => Ok(self.completion_ready()),
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(
                        libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN | libc::EWOULDBLOCK
                    )
                ) =>
            {
                Ok(false)
            }
            Err(error) => {
                self.mark_submission_error(&error);
                Err(LiveIoError::Io(error))
            }
        }
    }
    /// Flush a leased writer's SQE without waiting for its CQE. False means a
    /// transient submit left work queued; the caller retains ownership and retries.
    pub(crate) fn submit_pending_write(&mut self) -> Result<bool, LiveIoError> {
        #[cfg(test)]
        if let Some(errno) = self.next_pending_submit_result.take() {
            self.stats.errors += 1;
            return Err(LiveIoError::Io(io::Error::from_raw_os_error(errno)));
        }
        self.flush_submissions()?;
        Ok(self.ring.queued() == 0)
    }
    /// Hands queued SQEs to the kernel. A transient EBUSY/EINTR leaves any
    /// unconsumed SQEs queued for the next call.
    fn flush_submissions(&mut self) -> Result<(), LiveIoError> {
        let pending = self.ring.queued();
        if pending == 0 && !self.polled {
            return Ok(());
        }
        let started = Instant::now();
        let result = self.ring.submit(self.polled);
        self.account_submissions(pending, started);
        if let Err(error) = result {
            if matches!(
                error.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            ) || error.raw_os_error() == Some(libc::EBUSY)
            {
                return Ok(());
            }
            self.mark_submission_error(&error);
            return Err(LiveIoError::Io(error));
        }
        Ok(())
    }
    fn account_submissions(&mut self, pending: usize, started: Instant) {
        // One enter per call: both callers issue exactly one ring enter.
        self.stats.enters += 1;
        // Even ETIME/EINTR may follow consumed SQEs. With no SQPOLL and one
        // queue owner, the SQ head gives the exact number consumed by this enter.
        let submitted = pending - self.ring.queued();
        // Stop the submission clock before the per-token bookkeeping: this
        // interval is the enter syscall, not the work done after it.
        let elapsed = started.elapsed();
        let mut requests = 0usize;
        for _ in 0..submitted {
            let Some(token) = self.queued.pop_front() else {
                eprintln!("live io: submitted SQE has no queued token");
                std::process::abort()
            };
            if token == WAKE_USER_DATA {
                // Armed at push time; the CQE handler clears it.
                continue;
            }
            if token == WAKE_CANCEL_USER_DATA {
                continue;
            }
            requests += 1;
            let Some(op) = self.operations.get_mut(&token) else {
                eprintln!("live io: queued token {token} has no operation");
                std::process::abort()
            };
            self.stats.queue_ns += started.duration_since(op.queued).as_nanos();
            op.submitted = Some(started);
            #[cfg(test)]
            crate::failpoints::write_model::submitted(
                op.write,
                self.requests
                    .get(&op.request)
                    .is_some_and(|request| request.flush),
            );
            if let (Some(trace), Some(queue)) = (
                self.requests
                    .get(&op.request)
                    .and_then(|r| r.trace.as_ref()),
                self.trace_queue,
            ) {
                trace.event_io("live_io_sqe_submitted", queue, token);
            }
        }
        // A polled enter with no queued SQE only reaps completions: it is not
        // submission time. The interrupt ring keeps its accounting unchanged.
        if pending > 0 || !self.polled {
            self.stats.submit_ns += elapsed.as_nanos();
            if requests != 0 {
                // An inline flight's I/O stage starts when the enter that posts
                // it starts, so a merged submit-and-wait enter stays inside the
                // stage exactly as the separate wait enter did before.
                self.last_submit_at = Some(started);
            }
        }
        // Wake-poll entries are not data submissions: keep the per-frame
        // submission counters on the request SQEs only.
        self.stats.submissions += requests as u64;
        self.stats.submit_calls += u64::from(requests != 0);
    }
    fn mark_submission_error(&mut self, error: &io::Error) {
        self.stats.errors += 1;
        self.fatal_at.get_or_insert_with(Instant::now);
        for request in self.requests.values_mut() {
            if request.error.is_none() {
                request.error = Some(if request.write {
                    LiveIoError::UnknownWrite
                } else {
                    LiveIoError::Io(io::Error::new(error.kind(), error.to_string()))
                });
            }
        }
    }
    pub fn progress(&mut self) -> Result<Vec<LiveCompletion>, LiveIoError> {
        let mut out = Vec::new();
        self.progress_with(|completion| out.push(completion))?;
        Ok(out)
    }

    /// Appends completions to the caller's reusable buffer.
    pub(crate) fn progress_into(
        &mut self,
        out: &mut Vec<LiveCompletion>,
    ) -> Result<usize, LiveIoError> {
        let before = out.len();
        self.progress_with(|completion| out.push(completion))?;
        Ok(out.len() - before)
    }

    fn progress_with(
        &mut self,
        mut on_completion: impl FnMut(LiveCompletion),
    ) -> Result<(), LiveIoError> {
        #[cfg(test)]
        {
            let mut index = 0;
            while index < self.held_completions.len() {
                if self.held_ids.contains(&self.held_completions[index].id) {
                    index += 1;
                } else {
                    on_completion(self.held_completions.remove(index));
                }
            }
        }
        self.ensure_wake_poll();
        let _ = self.flush_submissions();
        // Frame CQEs, one wake-poll CQE and one poll-remove CQE can be present
        // in one pass. The wake entries are handled here and are not requests.
        let limit = self.operations.len() + 2;
        let mut resubmitted = false;
        for _ in 0..limit {
            let Some((user_data, result)) = self.ring.next_completion() else {
                break;
            };
            if user_data == WAKE_USER_DATA {
                self.handle_wake_completion(result);
                continue;
            }
            if user_data == WAKE_CANCEL_USER_DATA {
                continue;
            }
            let Some(op) = self.operations.remove(&user_data) else {
                eprintln!("live io: CQE {user_data} has no operation");
                std::process::abort()
            };
            let Operation {
                request,
                members,
                mut buffer,
                write,
                owned,
                queued: _,
                submitted,
                retry,
                #[cfg(test)]
                namespace_test_id,
            } = op;
            let Some(req) = self.requests.get_mut(&request) else {
                eprintln!("live io: operation names missing request {request}");
                std::process::abort()
            };
            if let (Some(trace), Some(queue)) = (&req.trace, self.trace_queue) {
                trace.event_io("live_io_cqe_observed", queue, user_data);
            }
            #[cfg(test)]
            let result = if !write && self.failed_read_namespaces.contains(&namespace_test_id) {
                -libc::EIO
            } else if let Some((_, failed)) = self
                .failed_write_requests
                .iter()
                .find(|entry| entry.0 == request)
            {
                // The test models a verdict that does not clear, so its page
                // rewrites fail the same way the original command did.
                *failed
            } else if let Some(index) = self
                .completion_results
                .iter()
                .position(|entry| entry.0 == request)
            {
                self.completion_results.swap_remove(index).1
            } else {
                self.next_completion_result.take().unwrap_or(result)
            };
            let errno = if write {
                // A successful write clears the record, so the value always
                // names the latest write's outcome and never an older failure.
                // Read after the test override, which stands in for the device's
                // verdict; without it the production order is unchanged.
                let errno = (result < 0).then_some(-result);
                self.last_write_errno = errno;
                errno
            } else {
                None
            };
            self.stats.completions += 1;
            if let Some(started) = submitted {
                self.stats.submit_to_cq_ns += started.elapsed().as_nanos();
                if req.flush {
                    self.stats.barrier_ns += started.elapsed().as_nanos();
                }
            }
            let mut result = result;
            // A retry never outlives the request: past its deadline or after a
            // cancel the existing error path decides. A flush has no retry. An
            // abandoned write queue issues no new command: the reaper drains it
            // while a resume may already rewrite the same bytes on a new queue.
            let may_retry = req.cancelled_at.is_none()
                && Instant::now() < req.deadline
                && !(write && self.closed);
            // Only the operation's own kind counts the retry, so a write's
            // pages never move the read counters and the reverse.
            let failed_fd = retry.as_ref().map(|retry| retry.target.file);
            let (retries, exhausted) = if write {
                (
                    &mut self.stats.write_eio_retries,
                    &mut self.stats.write_eio_exhausted,
                )
            } else {
                (
                    &mut self.stats.read_eio_retries,
                    &mut self.stats.read_eio_exhausted,
                )
            };
            let next = match retry {
                Some(retry) => match retry.paged {
                    None if result == -libc::EIO && may_retry => {
                        *retries += 1;
                        Some(Retry {
                            paged: Some(0),
                            ..retry
                        })
                    }
                    Some(done) => {
                        let (_, page) = retry.next_page(done);
                        if result == page as i32 {
                            let done = done + page;
                            if done == retry.len {
                                // Every page arrived: the operation is complete.
                                result = retry.len as i32;
                                None
                            } else if may_retry {
                                Some(Retry {
                                    paged: Some(done),
                                    ..retry
                                })
                            } else {
                                result = -libc::EIO;
                                None
                            }
                        } else {
                            *exhausted += 1;
                            None
                        }
                    }
                    None => None,
                },
                None => None,
            };
            if let Some(retry) = next {
                let (at, page) = retry.next_page(retry.paged.unwrap_or(0));
                let offset = retry.offset + at as u64;
                let entry = if write {
                    Sqe::Write {
                        fd: retry.target.file,
                        buf: buffer.slice()[at..].as_ptr(),
                        len: page,
                        offset,
                        data_sync: retry.data_sync,
                        fixed_file: retry.target.fixed_file,
                    }
                } else {
                    Sqe::Read {
                        fd: retry.target.file,
                        buf: buffer.slice_mut()[at..].as_mut_ptr(),
                        len: page,
                        offset,
                        fixed_file: retry.target.fixed_file,
                    }
                };
                // SAFETY: the SQE names one page of `buffer`, which moves back
                // into `operations` below and stays there until this token's
                // next terminal CQE; a read page is the kernel's to fill and a
                // write page holds the same bytes the first command sent, which
                // only the kernel reads. The file target is the one the first
                // submission used; detach runs only after the grant is idle, and
                // even a concurrent fixed-file update leaves this request holding
                // its file through the kernel's old resource-node reference until
                // this terminal CQE (same path for sparse and dense fallback).
                // This token's previous SQE has completed, so the submission
                // queue has a free entry.
                if unsafe { self.ring.push(&[(entry, user_data)]) } {
                    resubmitted = true;
                    #[cfg(test)]
                    if write {
                        self.retried_writes
                            .push((offset, buffer.slice()[at..at + page as usize].to_vec()));
                    }
                    // The next enter consumes this SQE; its token must be
                    // queued so submission accounting finds the operation.
                    self.queued.push_back(user_data);
                    self.operations.insert(
                        user_data,
                        Operation {
                            request,
                            members,
                            buffer,
                            write,
                            owned,
                            queued: Instant::now(),
                            submitted: None,
                            retry: Some(retry),
                            #[cfg(test)]
                            namespace_test_id,
                        },
                    );
                    continue;
                }
                if write {
                    self.stats.write_eio_exhausted += 1;
                } else {
                    self.stats.read_eio_exhausted += 1;
                }
                result = -libc::EIO;
            }
            let complete = usize::try_from(result).is_ok_and(|n| n == buffer.len);
            if !complete {
                self.stats.errors += 1;
                if write && !req.flush {
                    if result < 0 {
                        eprintln!(
                            "live namespace write CQE failed: errno={}, error={}",
                            -result,
                            io::Error::from_raw_os_error(-result)
                        );
                        self.stats.failed_write_ops += 1;
                    } else if usize::try_from(result).is_ok_and(|n| n < buffer.len) {
                        self.stats.short_write_ops += 1;
                        self.stats.short_write_bytes += result as u64;
                    }
                }
                if req.error.is_none() {
                    req.failed_fd = failed_fd;
                    req.error = Some(if write {
                        LiveIoError::UnknownWrite
                    } else if result < 0 {
                        LiveIoError::Io(io::Error::from_raw_os_error(-result))
                    } else {
                        LiveIoError::Io(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "short namespace read",
                        ))
                    });
                }
            } else if req.flush {
                // Fsync returns zero and transfers no bytes.
            } else if write {
                self.stats.completed_write_bytes += buffer.len as u64;
                self.stats.completed_write_ops += 1;
            } else {
                self.stats.completed_read_bytes += buffer.len as u64;
                self.stats.completed_read_ops += 1;
            }
            // A terminal success is data in hand. The deadline bounds how long
            // the caller waits for an outstanding I/O; it does not discard a
            // CQE that arrived. Lending here releases the block only when every
            // slice of it drops, so a late observer never sees it refilled.
            if complete && !write && req.cancelled_at.is_none() {
                // Lend the block: it leaves the byte budget until it returns.
                self.allocated_bytes -= buffer.data.len();
                let whole = Bytes::from_owner(MemberBuffer {
                    buffer: Some(buffer),
                    lane: self.lane.clone(), // Shared return lane outlives retained slices.
                });
                for member in members {
                    self.stats.copy_bytes_avoided += member.len as u64;
                    req.records[member.index] =
                        Some(whole.slice(member.start..member.start + member.len));
                }
            } else if owned {
                // The CQE retired the device reference: only now may the
                // allocation serve another frame.
                self.write_pool.release(buffer);
            } else if !req.flush {
                Self::return_buffer(
                    &mut self.pool,
                    &mut self.retained_bytes,
                    &mut self.allocated_bytes,
                    self.max_retain_bytes,
                    buffer,
                );
            }
            req.remaining -= 1;
            if req.remaining == 0 {
                let Some(mut req) = self.requests.remove(&request) else {
                    eprintln!("live io: request {request} retired twice");
                    std::process::abort()
                };
                #[cfg(test)]
                self.failed_write_requests
                    .retain(|(failed, _)| *failed != request);
                self.used_bytes -= req.charge;
                // A read whose every CQE reports success is a success even when
                // the queue observes it after the deadline: the deadline bounds
                // the wait, not the data. Writes and flushes keep the late rule
                // because an acknowledgement time is part of their contract.
                let read_complete =
                    !req.write && !req.flush && req.error.is_none() && req.cancelled_at.is_none();
                let timed_out = Instant::now() >= req.deadline && !read_complete;
                if timed_out {
                    self.stats.timeouts += 1;
                }
                if req.cancelled_at.is_some() {
                    self.stats.cancellations += 1;
                }
                let failed_fd = req.failed_fd;
                let result = if let Some(e) = req.error.take() {
                    Err(e)
                } else if req.write && (timed_out || req.cancelled_at.is_some()) {
                    Err(LiveIoError::UnknownWrite)
                } else if req.cancelled_at.is_some() {
                    Err(LiveIoError::Cancelled)
                } else if timed_out {
                    Err(LiveIoError::Timeout)
                } else if req.flush {
                    Ok(LiveIoResult::Flushed)
                } else if req.write {
                    Ok(LiveIoResult::Written)
                } else {
                    match req.records.into_iter().collect::<Option<Vec<_>>>() {
                        Some(records) => Ok(LiveIoResult::Reads(records)),
                        None => Err(LiveIoError::Invalid("missing read result")),
                    }
                };
                let completion = LiveCompletion {
                    id: request,
                    completed_at: Instant::now(),
                    result,
                    errno,
                    failed_fd,
                };
                #[cfg(test)]
                if self.held_ids.contains(&request) {
                    self.held_completions.push(completion);
                    continue;
                }
                on_completion(completion);
            }
        }
        // A consumed wake leaves the one-shot poll unarmed. Queue it now, while
        // this pass still owns the ring: the next wait's enter submits it in
        // the same syscall, and the level-triggered eventfd closes the gap.
        self.ensure_wake_poll();
        if resubmitted {
            // Hand the resubmitted reads to the kernel now; a waiter that
            // only reaps would otherwise never see them complete.
            let _ = self.flush_submissions();
        }
        let now = Instant::now();
        let expired = |at: Instant| {
            now.checked_duration_since(at)
                .is_some_and(|d| d >= DRAIN_TIMEOUT)
        };
        if !self.operations.is_empty()
            && (self.fatal_at.is_some_and(expired)
                || self.shutdown_at.is_some_and(expired)
                || self
                    .requests
                    .values()
                    .any(|r| expired(r.deadline) || r.cancelled_at.is_some_and(expired)))
        {
            eprintln!(
                "live io: {} operations did not retire within the drain bound",
                self.operations.len()
            );
            std::process::abort();
        }
        Ok(())
    }
    /// Drains accepted operations and returns their completions; caller must
    /// retain them rather than interpreting a drained write as durable.
    pub fn shutdown(&mut self) -> Result<Vec<LiveCompletion>, LiveIoError> {
        self.begin_shutdown();
        let mut completed = Vec::new();
        while !self.operations.is_empty() {
            completed.extend(self.progress()?);
            if !self.operations.is_empty() {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
        Ok(completed)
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
