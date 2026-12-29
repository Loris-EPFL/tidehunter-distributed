//! Write path of one storage owner: leased extents of its WAL, written over
//! NVMe-oF by the owner's worker thread. This module holds the state; the
//! children hold the steps.

mod adoption;
mod attach;
mod client;
mod close;
mod config;
mod extent;
#[cfg(any(test, feature = "test-utils"))]
mod fixture;
mod flush;
mod hooks;
mod open;
mod packed;
mod progress;
mod queue;
mod resume;
mod resume_reaper;
mod slots;
mod submit;
mod wait;
mod window;
mod write;
pub use config::{
    DEFAULT_ARCHIVE_QUEUE_SIZE, LiveClientConfig, LiveInitiatorIdentity, MAX_ARCHIVE_QUEUE_SIZE,
};
#[cfg(test)]
mod test_access;
#[cfg(test)]
mod test_holds;
mod write_accounting;
pub(crate) use resume::BreakKind;
pub(crate) use resume_reaper::ResumeReaper;
#[cfg(test)]
use test_access::record_write_io;
#[cfg(test)]
pub(crate) use test_holds::{CompletionHold, HeldWrite};
pub(crate) use write_accounting::LiveGroupBudget;
use write_accounting::record_write_timing;

use super::{
    CONTROLLER_LOSS_REPROBE, Client, LiveAdopted, LiveLeased, PartitionConfig, Receipt, TcpError,
    elapsed_ns, is_lost_io_errno, namespace_open_error,
};
use crate::distributed::nvmeof::live_metrics::LiveTimingStage;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use extent::extent_mut;
#[cfg(any(test, feature = "test-utils"))]
use fixture::bench_open_local_file;
use hooks::{QueueHooks, WriterHooks};
use packed::{packed_write_deadline, slot_has_flight};
use queue::{connect_target, lost_controller};
use smallvec::SmallVec;
use std::sync::Arc;
use std::time::Instant;

pub(crate) struct LiveWriteQueue {
    target: crate::distributed::nvmeof::live_connect::LiveConnectTarget,
    io: crate::distributed::nvmeof::live_io::LiveIo,
    /// The controller lease this queue's namespace was opened through. Read on
    /// an error path to tell a media verdict from a controller the kernel has
    /// already stopped.
    lease: Option<std::sync::Arc<crate::distributed::nvmeof::live_pool::LiveControllerLease>>,
    // Only a failed, admitted leased write owns this snapshot. Detachment moves
    // it with the DMA queue; terminal counts are published once, without timing.
    failed_accounting: Option<FailedWriteAccounting>,
    /// Write-EIO counters of `io` already published to `live_counters`. A page
    /// rewrite spans harvest passes and may end in a drained queue, so the
    /// baseline outlives one pass and every increment is published once.
    write_eio_published: (u64, u64),
    hooks: QueueHooks,
}

struct FailedWriteAccounting {
    before: crate::distributed::nvmeof::live_io::WriteStats,
    counters: std::sync::Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>,
}

#[derive(Clone, Copy, Debug)]
struct LeasedPrefix {
    end: u64,
    count: u64,
    digest: u32,
}

#[derive(Clone, Copy)]
struct PendingAdoption {
    through: u64,
    close: bool,
    target: PendingTarget,
}

/// A close declaration this coordinator sent whose outcome it has not
/// validated. A lost or transiently failed reply leaves the owner possibly
/// closed, so a resume re-issues exactly this declaration. The owner answers a
/// repeated close from its stored adoption, so the retry scans and writes
/// nothing.
#[derive(Clone, Debug)]
struct PendingClose {
    target: PendingTarget,
    epoch: u64,
    token: [u8; 16],
    through: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PendingTarget {
    Current,
    Closing,
    Prelease,
}

/// One caller group of a sealed frame: the version its receipts start at, how
/// many receipts it covers, and the handle its callers park on.
///
/// It rides the frame's [`Slot`] from seal to release, so the worker keeps no
/// parallel submission-order deque of its own.
pub(crate) type LeasedMembers = SmallVec<
    [(
        crate::distributed::codec::BatchVersion,
        usize,
        crate::distributed::remote_db::write_core::completion::GroupCompletion,
    ); 1],
>;

/// One frame's receipts, inline for a lone put.
pub(crate) type Receipts = SmallVec<[super::DurableBatch; 1]>;

/// One reserved frame, from seal until its receipts are released.
///
/// A slot names the extent grant that owns its bytes, so a rollover never moves
/// a frame's bookkeeping to an extent the frame was not written to.
struct Slot {
    /// The completion-queue identity the submission returns.
    id: u64,
    token: [u8; 16],
    start: u64,
    end: u64,
    prefix: LeasedPrefix,
    receipts: Receipts,
    members: LeasedMembers,
    deadline: Instant,
    submitted_at: Instant,
    completed: bool,
    /// Receipts and caller handles were released on this slot's completion.
    /// The ring keeps the slot until the contiguous front passes it.
    released: bool,
    frame_len: usize,
    /// Exact encoded length before block rounding, for the padding evidence of
    /// this frame's release. Zero on a skip slot.
    encoded_len: usize,
    /// User key and value bytes the frame's members carry.
    payload_bytes: u64,
    /// Mutations the frame carries.
    frame_members: u64,
}

/// The frames in reservation order, bounded by the number of slots.
///
/// `next_seq - release_seq` is the in-flight count. The assembler is the only
/// writer: reservation appends at `next_seq` and release pops at `release_seq`,
/// so the physical order of the ring is the owner's sequence order (I1).
struct SlotRing {
    slots: Box<[Option<Slot>]>,
    next_seq: u64,
    release_seq: u64,
}

/// Maximum live slots. Every owner append window is bounded by
/// `APPEND_COMMAND_WINDOW`, so a larger window only makes the ring full sooner
/// and defers submission; it never grows the ring.
const LEASED_SLOT_COUNT: usize = crate::distributed::tcp::APPEND_COMMAND_WINDOW;

struct Extent {
    lease: super::LiveLeased,
    /// Whether a write queue was ever opened for this extent. A never-bound
    /// extent has no written bytes and closes by control adoption without
    /// opening a fabrics connection.
    queue_bound: bool,
    /// Reservation front: the next byte no frame has claimed. One CAS per
    /// sealed frame (design §5.4); the assembler is the only writer today, and
    /// the atomic keeps a second sealer legal without a redesign.
    wal_cursor: std::sync::atomic::AtomicU64,
    written_end: u64,
    acknowledged: LeasedPrefix,
    reserved: LeasedPrefix,
    adopted: LeasedPrefix,
    declared_through: u64,
    /// A packed rollover was decided for this grant: no frame may be appended
    /// to it again, not even one that still fits. The switch then flushes what
    /// is appended and waits for the page writes in flight, so its settle
    /// predicate converges under continuous load instead of racing new bytes.
    rollover: bool,
    /// At most 1024 boundaries; full current history settles before submission.
    prefixes: std::collections::VecDeque<LeasedPrefix>,
}

pub(crate) enum LeasedSubmit {
    Submitted(u64),
    Deferred(crate::distributed::group::FrameBatches),
}

/// One write of one encoded frame: the identity its CQE returns, where it lands,
/// how much it covers, and the barrier and deadline it is submitted with.
#[derive(Clone, Copy)]
struct FrameWrite {
    id: u64,
    offset: u64,
    len: usize,
    deadline: Instant,
}

/// What a submission copies into its DMA buffer before the write.
enum FrameSeal<'a> {
    /// A packed page write from the open page buffer and the held frames,
    /// starting at `base`.
    Page { base: u64 },
    /// The fixed 4 KiB extent tail marker: the skip header after `lead`, the
    /// frame bytes of its block, and zeros. It has no member copies, so it is
    /// written directly on the ordering thread.
    Skip { lead: &'a [u8] },
}

/// One packed page write in flight, design §17.2. Its page range is disjoint
/// from every other in-flight write's range, and a page is never written twice
/// at the same time. One writer (the assembler) owns the list.
struct PackedPendingWrite {
    /// Completion-queue identity of the page write.
    id: u64,
    /// Page-aligned absolute start of the write.
    start: u64,
    /// Page-aligned absolute end of the write, exclusive.
    end: u64,
    /// Absolute end of the frame bytes the write covers. Bytes of its last
    /// page at or above it are the zero padding of the page write.
    through: u64,
    /// The submission's I/O deadline and instant: a page write owes one CQE
    /// exactly like a frame, so a wait parks on it and an expiry takes the
    /// same failure path.
    deadline: Instant,
    submitted_at: Instant,
}

/// Packed frame assembly and page rewrite state of one extent grant.
///
/// `buffer` starts at the page boundary `start` and holds every byte from
/// there to `appended_end()`. A flush writes whole pages; bytes below the
/// locally appended frontier are reproduced identically, so a later rewrite of
/// the same page cannot change an earlier frame (design §16.1). Once a write
/// completes, the buffer keeps only the page that holds the contiguous written
/// frontier, which is the only part a later write must reproduce.
///
/// Writes of distinct pages overlap (design §17.2): `inflight` holds up to the
/// configured bound, their page ranges are disjoint, and a new write starts at
/// the first page above every in-flight write. A completion can arrive out of
/// order, so `done` keeps the completed byte intervals and `written_end` is the
/// contiguous frontier that completed writes cover.
#[derive(Default)]
struct PackedPages {
    token: [u8; 16],
    /// Page-aligned absolute start of `buffer`.
    start: u64,
    /// `buffer[..filled]` holds the page bytes. The rest is initialized memory
    /// of earlier frames, kept so that an append writes it once, and is never
    /// read.
    buffer: Vec<u8>,
    filled: usize,
    /// Large frames a page write may still need, in offset order. `buffer`
    /// skips their bytes: each write encodes the part it covers straight into
    /// the queue's buffer, so the page buffer never holds or copies a large
    /// value, and a frame larger than one write spans several.
    held: Vec<HeldFrame>,
    /// Absolute end of the frame bytes appended so far.
    appended_end: u64,
    /// Absolute end of the contiguous frame-byte prefix that completed page
    /// writes cover. It never regresses, and no frame above it is released.
    written_end: u64,
    /// Page writes the device has not completed yet, in issue order.
    inflight: Vec<PackedPendingWrite>,
    /// Highest appended byte included in a submitted page write with no
    /// unsubmitted hole below it. Used only to attribute a deferred frame's
    /// wait when a page write finally submits its bytes.
    flushed_through: u64,
    /// Completed byte intervals above `written_end`, union-merged and sorted.
    /// Each one waits for an in-flight write below it, so the vector is bounded
    /// by the in-flight bound: at most one interval per unmerged hole.
    done: Vec<(u64, u64)>,
}

/// A large frame whose bytes exist only in the batches it names.
struct HeldFrame {
    /// Absolute start of the frame.
    at: u64,
    len: u64,
    frame: crate::distributed::group::LiveFrame,
    /// The frame CRC at `at`.
    crc: u32,
}

/// Why a packed frame's page write was not issued at its submission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PackedWaitKind {
    /// W2: the flush policy deferred the frame because the owner queue was
    /// non-empty and fewer than one page of bytes was unwritten.
    Accumulation,
    /// W3: a flush was due, but an in-flight page write of the extent blocked
    /// it (page overlap or the in-flight page-write bound).
    Overlap,
}

/// One packed frame waiting for the page write that submits its last byte.
struct PackedWait {
    /// Absolute end of the frame; the wait ends once a submitted page write
    /// advances the content frontier to this byte.
    end: u64,
    started: Instant,
    kind: PackedWaitKind,
}

/// The helper that opens the next WAL file's namespace ahead of the switch. At
/// most one runs; dropping joins it, which its connect deadline bounds.
#[derive(Default)]
struct Attacher {
    helper: Option<std::thread::JoinHandle<()>>,
    /// Namespace UUID of the last file a helper was started for.
    file: Option<[u8; 16]>,
}

/// The existing per-owner worker owns this state, with no additional lock.
#[derive(Default)]
pub(super) struct LeasedWriter {
    current: Option<Extent>,
    /// Epoch and sequence of the last batch this writer framed. Frames of a log
    /// carry increasing sequences, and each epoch has its own log.
    framed: Option<(u64, u64)>,
    closing: Option<Extent>,
    next: Option<super::LiveLeased>,
    attacher: Attacher,
    receipt_config: Option<super::PartitionConfig>,
    pending: Option<PendingAdoption>,
    pending_started: Option<Instant>,
    /// The close whose reply this client has not validated. A resume re-issues
    /// it instead of probing, because the owner answers a closed extent only
    /// with the stored summary.
    pending_close: Option<PendingClose>,
    /// First asynchronous adoption submission that found the control slot
    /// busy. Cleared by the successful submit that records the wait, and by a
    /// synchronous settle that closes the extent itself.
    pending_intent: Option<Instant>,
    /// Deadline of the close currently running. A close that must rebind a
    /// released queue retries connect rejection up to this deadline.
    close_deadline: Option<Instant>,
    /// Two deques, allocated at configuration and recycled after validated close.
    prefix_buffers: [std::collections::VecDeque<LeasedPrefix>; 2],
    /// Frames sealed and not yet released, in reservation order. A slot owns
    /// its extent token, its receipt prefix and its caller handles.
    slots: SlotRing,
    /// Caller handles exported by one release walk, keyed by the frame they
    /// belong to. Only frames that carried caller groups appear: a direct
    /// client's own submissions have none. The worker takes them once per turn.
    released_members: Vec<(u64, LeasedMembers)>,
    completions: Vec<crate::distributed::nvmeof::live_io::LiveCompletion>,
    flight_bound: usize,
    next_flight_id: u64,
    /// EWMA of one leased write span (submission return to CQE harvest),
    /// integer nanoseconds with alpha 1/8. The pre-park spin reads it to decide
    /// whether the completion it would wait for falls inside its budget.
    ///
    /// c1 spends 23.9-25.9 us per frame against a 4 us budget, so a spin there
    /// can only see a completion that is already overdue: it hit 0.04% of
    /// 1.264 M waits and cost 0.64-0.83 us of SQE dwell per frame. c16 spends
    /// 41.6-42.1 us and hit 12% of 1.03 M waits, so the gate keeps the spin
    /// there (NativeResidual report, sections 2, 3 (C10) and 5 (F2)). `None`
    /// until the first frame completes: with no history the gate never spins.
    leased_write_span_ewma_ns: Option<u64>,
    worker_wake: Option<std::os::fd::RawFd>,
    worker_wake_registered: bool,
    /// Highest exclusive end of an extent granted to this writer, for the
    /// coordinator's stream room.
    granted_end: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Packed frame assembly.
    packed: PackedPages,
    /// Packed frames whose covering page write has not been submitted yet,
    /// with the gate that deferred them (W2/W3 evidence). Bounded by the
    /// leased flight window; cleared when an extent is installed.
    packed_waits: Vec<PackedWait>,
    /// A detached queue the reaper could not take. It is never dropped on the
    /// worker thread: `take_failed_writer` hands it to the shutdown drain.
    undrained: Option<LiveWriteQueue>,
    /// A resume detached the queue that owned the flights still in the deque,
    /// so no live DMA belongs to any flight. Cleared when a new frame is
    /// submitted, because that frame's CQE the new queue owes.
    queue_detached: bool,
    /// The NQN of the queue a data break detached, so the resume evicts only
    /// that subsystem's controller.
    detached_nqn: Option<String>,
    /// A resume is not re-entrant: it runs on the worker thread, inside the one
    /// client guard of the operation that broke.
    resuming: bool,
    /// Resumes without a frame submitted and adopted between them.
    resume_consecutive: u32,
    /// A probe resume kept the surviving queue and granted the outstanding
    /// work one more window, and no CQE has arrived since. A deadline that
    /// expires while it is set proves the queue does not progress: a data
    /// break, which stops the database (design 7.3).
    probe_unhealed: bool,
    /// The last failure of this client came from a resume that refused or
    /// failed, so the worker names that stage instead of the operation's own.
    resume_failed: bool,
    /// A data-path operation of this writer failed, or it refused one of its
    /// own frames. A write of an older page image may still be outstanding,
    /// so a fail-stop writes nothing more through this writer.
    data_failed: bool,
    /// The group a control step refused to frame, kept for the fail-stop's
    /// last writes.
    refused: Option<crate::distributed::group::FrameBatches>,
    /// Set for a fail-stop's last writes: no control reply is waited for past
    /// it.
    stop_by: Option<Instant>,
    /// Set by the read-only resume probe when its entry lease check refused, so
    /// the step log can name the bound that applied. Cleared at the start of
    /// every probe step. Read by the step log; it changes no decision.
    probe_bound_lease: bool,
    /// The transient break that triggered the resume now running or last
    /// failed, recorded before the resume runs so a resume failure can name
    /// the break it was healing. The worker's one thread owns this record; a
    /// successful resume clears it and the next break overwrites it.
    original_break: Option<resume::OriginalBreak>,
    hooks: WriterHooks,
    /// Value-WAL allocations of submitted batches, oldest first, when the hybrid
    /// index writer has enabled recording.
    ///
    /// One entry per batch of a submitted group: its logical version and the
    /// batch-frame address that is the input to
    /// [`crate::distributed::hybrid::position::VersionPosition::member`] (the
    /// offset includes the batch's own native CRC header).
    ///
    /// `None` (the default) records nothing, so no other route and no test that
    /// never drains can grow it. The hybrid coordinator enables it with
    /// [`super::Client::enable_lease_reservations`] and drains it with
    /// [`super::Client::take_lease_reservations`] after every successful
    /// submission, so at most one group (`group_limits.max_batches`) is
    /// outstanding: the drain is the bound. Entries are pushed only after the
    /// frame is accepted, so a failed submission leaves none behind.
    reservations: Option<std::collections::VecDeque<(BatchVersion, PhysicalValueAddress)>>,
}

#[cfg(test)]
mod packed_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod close_shutdown_tests;
#[cfg(test)]
pub(crate) mod leased_tests;
#[cfg(test)]
mod namespace_late_tests;
#[cfg(test)]
mod resume_tests;
#[cfg(test)]
mod seal_policy_tests;
#[cfg(test)]
mod write_marker_tests;

#[cfg(test)]
mod leased_rollover_tests;
#[cfg(test)]
mod leased_wait_bench_tests;
#[cfg(test)]
mod leased_wait_tests;
