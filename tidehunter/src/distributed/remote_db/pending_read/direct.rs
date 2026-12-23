//! Direct per-thread ring reads.
//!
//! One calling thread owns a private `io_uring` ring for one read call. It
//! submits every SQE of the call in one enter, waits with the call's deadline
//! and reaps its own completion. No other caller reaps for it.
//!
//! Shared state on the read path is limited to:
//! - the per-owner immutable grant snapshot (`ArcSwap`, read only);
//! - one active-reference count per distinct file slot of the call;
//! - the ring slot, claimed once per call;
//! - for a call with many block bytes, the byte gate (`super::admission`).
//!
//! The call borrows its file slots from the grant snapshot it holds. Its
//! counters are per thread or per ring slot and summed when read.
//!
//! Cold work (opening a grant, pinning an archive file, retiring a victim,
//! evicting a lost controller) runs on one owner control actor. A caller that
//! times out hands its ring, file-slot references and gate bytes to one bounded
//! reaper until the terminal CQE retires them.

use super::admission::{GateHold, byte_limits};
use super::{
    Frames, PositionHashBuilder, ReadTraceChild, SPLIT, State, check_frame_bound, deadline_error,
    transport_error,
};
use crate::distributed::nvmeof::live_io::{
    LiveIo, LiveIoError, LiveIoResult, LiveIoStats, LiveSubmitOutcome, MAX_MERGE_MEMBERS,
};
use crate::distributed::nvmeof::live_metrics::{LiveNvmeCounters, LiveNvmeMetrics};
use crate::distributed::nvmeof::live_namespace::retryable_lost_read;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::live_read::{
    FileSlot, LiveReadCache, OwnerPins, WalFileOffsets, record_read_io_delta,
};
use crate::distributed::tcp::{Client, TcpError};
use crate::distributed::types::PhysicalValueAddress;
use crate::lock_metrics::{SHARDS, shard};
use arc_swap::{ArcSwap, Guard};
use parking_lot::{Condvar, Mutex};
use smallvec::SmallVec;
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::panic::AssertUnwindSafe;
#[cfg(test)]
use std::sync::atomic::AtomicI32;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};
use tidehunter_sync_core::CacheLine;
use tidehunter_sync_core::admission::{Claim, OwnerBytes, RingPools};
use tidehunter_sync_core::read::ActiveCalls;

/// One page is at most 256 members and merges only shrink it.
const READ_RING_ENTRIES: usize = 256;
/// Block bytes of the largest member: its frame plus alignment padding.
const MAX_MEMBER_BLOCK_BYTES: usize = crate::distributed::MAX_FRAME_BYTES + 3 * 4096;
const LIVE_BLOCK_SIZE: u32 = 4096;

/// Block bytes the call holds per owner, as the ring plans them: members of
/// one file whose blocks touch share one buffer, up to `MAX_MERGE_MEMBERS`
/// of them and `max_read` bytes, and each buffer has the plan slack.
fn held_bytes(
    unique: &[(usize, PhysicalValueAddress)],
    wal_file_bytes: u64,
    max_read: u64,
) -> Result<SmallVec<[OwnerBytes; 2]>, LocalDbError> {
    let block = u64::from(LIVE_BLOCK_SIZE);
    // `(owner, generation, partition, file, start, end)` of each member.
    let mut spans = SmallVec::<[(usize, u64, u32, u64, u64, u64); 1]>::with_capacity(unique.len());
    for &(node, position) in unique {
        check_frame_bound(&position)?;
        let offset = position.offset % wal_file_bytes;
        let end = (offset + u64::from(position.len)).next_multiple_of(block);
        let file = position.offset / wal_file_bytes;
        let start = offset - offset % block;
        spans.push((
            node,
            position.segment_generation,
            position.partition,
            file,
            start,
            end,
        ));
    }
    spans.sort_unstable();
    let mut held = SmallVec::<[OwnerBytes; 2]>::new();
    let mut spans = spans.into_iter().peekable();
    while let Some((node, generation, partition, file, start, mut end)) = spans.next() {
        let mut members = 1;
        while let Some(&(.., next_end)) = spans.peek().filter(|next| {
            (next.0, next.1, next.2, next.3) == (node, generation, partition, file)
                && next.4 <= end
                && members < MAX_MERGE_MEMBERS
                && next.5.max(end) - start <= max_read
        }) {
            end = end.max(next_end);
            members += 1;
            spans.next();
        }
        let bytes = usize::try_from(end - start)
            .unwrap_or(usize::MAX)
            .saturating_add(LIVE_BLOCK_SIZE as usize - 1);
        match held.iter_mut().find(|(owner, _)| *owner == node) {
            Some((_, total)) => *total = total.saturating_add(bytes),
            None => held.push((node, bytes)),
        }
    }
    Ok(held)
}
/// The existing fail-stop bound from `live_io.rs`; the reaper never frees a
/// buffer before its terminal CQE.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);
/// Consecutive polled completion checks before one short sleep.
const POLLED_SPINS: u32 = 64;
/// On a missed eventfd wake, a waiter rechecks the snapshot/control state
/// after this slice instead of sleeping until its deadline.
const OWNER_WAKE_SLICE: Duration = Duration::from_millis(5);
/// Retry an idempotent read once after a verifiably lost controller.
const MAX_CONTROLLER_LOSSES: u8 = 1;
/// Submission-time retries when the ring reports no free credit.
const MAX_START_RETRIES: u8 = 2;
/// Bounded re-resolve attempts when a retiring file slot wins the race.
const MAX_RETIRE_RACES: u32 = 64;
/// Bounded control-actor resolve rounds for one cold command.
const MAX_RESOLVE_ROUNDS: u32 = 16;
/// Resolves a control actor handles before it publishes the snapshot again,
/// while more are queued.
const RESOLVE_PUBLISH_BATCH: u32 = 64;
/// Control mailbox slots beyond the admitted read bound for quiesce/evict
/// commands. The mailbox total is `max_pending_reads + CONTROL_SLACK`.
const CONTROL_SLACK: usize = 16;
const REQUEST_ID: u64 = 1;
#[cfg(test)]
const NO_TEST_OVERRIDE: i32 = i32::MIN;

/// Dense lookup key of one file slot: `(generation, partition, file)`.
type FileKey = (u64, u32, u64);

thread_local! {
    /// Per-thread ring slot hint. A TLS read/write only, never a shared line.
    static RING_HINT: Cell<usize> = const { Cell::new(0) };
}

/// Startup inputs for one owner control actor.
pub(super) struct OwnerStartup {
    pub(super) client: Arc<Mutex<Client>>,
    pub(super) owner_pins: Arc<OwnerPins>,
}

/// Immutable grant snapshot published by one owner control actor.
#[derive(Default)]
struct GrantSnapshot {
    authority: u64,
    session: u64,
    /// `OwnerPins::lost_sessions` at publication: after a newer loss the
    /// slots have no owner pin.
    lost_pins: u64,
    map: HashMap<FileKey, Arc<FileSlot>, PositionHashBuilder>,
}

impl GrantSnapshot {
    fn lookup(
        &self,
        wal_file_bytes: u64,
        position: &PhysicalValueAddress,
    ) -> Option<&Arc<FileSlot>> {
        if wal_file_bytes == 0 {
            return None;
        }
        let file = position.offset / wal_file_bytes;
        let slot = self
            .map
            .get(&(position.segment_generation, position.partition, file))?;
        (!slot.is_retiring() && !slot.controller_lost()).then_some(slot)
    }
}

/// The grant snapshots one call holds, one per owner it touches.
type Snapshots = SmallVec<[(usize, Guard<Arc<GrantSnapshot>>); 2]>;

/// A file slot one call reads: borrowed from a snapshot the call holds, or
/// owned when a control actor answered the resolve.
enum SlotRef<'s> {
    Snapshot(&'s Arc<FileSlot>),
    Resolved(Arc<FileSlot>),
}

impl std::ops::Deref for SlotRef<'_> {
    type Target = Arc<FileSlot>;

    fn deref(&self) -> &Arc<FileSlot> {
        match self {
            Self::Snapshot(slot) => slot,
            Self::Resolved(slot) => slot,
        }
    }
}

/// What a resolve found.
enum Resolved {
    Slot(Arc<FileSlot>),
    /// The pins or the pool are full. `seen`: the owner's wake generation when
    /// the actor answered; a later one means progress since.
    Full {
        seen: u64,
    },
}
type ResolveReply = Result<Resolved, TcpError>;
type EvictReply = Result<bool, TcpError>;
type FailureReply = Result<(), TcpError>;
type QuiesceReply = Result<(), TcpError>;
type ShutdownReply = ();

/// An owner asked for the slot of a file.
enum Asked {
    Attached(Arc<FileSlot>),
    Reply(mpsc::Receiver<ResolveReply>),
    /// The owner's mailbox was full: ask again, waiting for room.
    Full,
}

enum ControlCommand {
    Resolve {
        position: PhysicalValueAddress,
        deadline: Instant,
        reply: mpsc::SyncSender<ResolveReply>,
    },
    EvictRetirement {
        generation: u64,
        files: WalFileOffsets,
        reply: mpsc::SyncSender<EvictReply>,
    },
    RetireFailed {
        files: Vec<Arc<FileSlot>>,
        lost: bool,
        reply: mpsc::SyncSender<FailureReply>,
    },
    Quiesce {
        reply: mpsc::SyncSender<QuiesceReply>,
    },
    Shutdown {
        reply: mpsc::SyncSender<ShutdownReply>,
    },
    #[cfg(test)]
    ForceControllerLost { reply: mpsc::SyncSender<()> },
    #[cfg(test)]
    FailNextResolve { kind: io::ErrorKind },
    /// Takes the client lock and does nothing.
    #[cfg(test)]
    Noop,
}

struct MailboxState {
    queue: VecDeque<ControlCommand>,
    actor: Option<Thread>,
    closed: bool,
}

/// Bounded command mailbox for one owner control actor. Senders never
/// allocate queue nodes; a full mailbox waits on its deadline and retries.
/// Lock order: the actor peeks `state` while it holds its client lock; no
/// path takes a client lock while it holds `state`.
struct Mailbox {
    state: Mutex<MailboxState>,
    capacity: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ControlSendError {
    Closed,
    TimedOut,
}

impl Mailbox {
    fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(MailboxState {
                queue: VecDeque::with_capacity(capacity.min(64)),
                actor: None,
                closed: false,
            }),
            capacity,
        }
    }

    /// Whether the actor's next command is a resolve.
    fn next_is_resolve(&self) -> bool {
        matches!(
            self.state.lock().queue.front(),
            Some(ControlCommand::Resolve { .. })
        )
    }

    fn send(&self, command: ControlCommand, deadline: Instant) -> Result<(), ControlSendError> {
        loop {
            let mut state = self.state.lock();
            if state.closed {
                return Err(ControlSendError::Closed);
            }
            if state.queue.len() < self.capacity {
                state.queue.push_back(command);
                if let Some(actor) = &state.actor {
                    actor.unpark();
                }
                return Ok(());
            }
            drop(state);
            if Instant::now() >= deadline {
                return Err(ControlSendError::TimedOut);
            }
            // Cold path: the mailbox holds more than `max_pending_reads`
            // control commands. Sleep briefly so the actor drains one first.
            thread::sleep(Duration::from_micros(50));
        }
    }

    fn unpark(&self) {
        let state = self.state.lock();
        if let Some(actor) = &state.actor {
            actor.unpark();
        }
    }

    fn register_actor(&self) {
        self.state.lock().actor = Some(thread::current());
    }

    fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        state.queue.clear();
        if let Some(actor) = &state.actor {
            actor.unpark();
        }
    }
}

/// A condition-variable notification of control progress on one owner.
/// Waiters never share a drainable eventfd, so one waiter cannot consume the
/// wake of another.
struct WaitNotify {
    generation: Mutex<u64>,
    changed: Condvar,
}

impl WaitNotify {
    fn new() -> Self {
        Self {
            generation: Mutex::new(0),
            changed: Condvar::new(),
        }
    }

    fn generation(&self) -> u64 {
        *self.generation.lock()
    }

    fn notify_all(&self) {
        let mut generation = self.generation.lock();
        *generation = generation.wrapping_add(1);
        drop(generation);
        self.changed.notify_all();
    }

    /// Waits until the generation leaves `observed`; `true` when `deadline`
    /// passed first.
    fn wait_changed(&self, observed: u64, deadline: Instant) -> bool {
        let mut generation = self.generation.lock();
        *generation == observed
            && self
                .changed
                .wait_until(&mut generation, deadline)
                .timed_out()
    }
}

/// One owner's published grant table, control mailbox and wait state.
struct OwnerControl {
    mailbox: Arc<Mailbox>,
    snapshot: Arc<ArcSwap<GrantSnapshot>>,
    session: Arc<AtomicU64>,
    pins: Arc<OwnerPins>,
    wait: Arc<WaitNotify>,
    retire_pending: Arc<AtomicBool>,
}

impl OwnerControl {
    /// Publish a deferred-retirement notice. The sticky `unpark` token cannot
    /// be lost between the actor's check and its park; the flag is the source
    /// of truth and the actor clears it with `swap(false, SeqCst)`.
    fn mark_retire_pending(&self) {
        // SeqCst: the actor clears and checks this flag in the same total
        // order as the file slot's retirement handshake.
        self.retire_pending.store(true, Ordering::SeqCst);
        self.mailbox.unpark();
    }

    fn send(&self, command: ControlCommand, deadline: Instant) -> Result<(), ControlSendError> {
        self.mailbox.send(command, deadline)
    }
}

/// One pooled read ring and the counters already folded from it. It is boxed,
/// so a hand-over between the slab, a call and the reaper moves one pointer and
/// not the ring state.
struct ReadRing {
    io: LiveIo,
    recorded: LiveIoStats,
}

impl ReadRing {
    fn record_stats(&mut self, counters: Option<&Arc<LiveNvmeCounters>>) {
        if let Some(counters) = counters {
            let delta = self.io.fold_read_stats(&mut self.recorded);
            record_read_io_delta(counters, delta, false);
        }
    }
}

/// One slot's idle ring.
type RingSlot = CacheLine<Mutex<Option<Box<ReadRing>>>>;

#[cfg(test)]
type RingHook = Box<dyn FnOnce(&mut LiveIo) + Send>;

struct RingSlab {
    slots: Box<[RingSlot]>,
    /// One metrics producer per slot, registered with its first ring, so that
    /// calls on different rings write different counters. A scrape sums them.
    producers: Box<[OnceLock<Arc<LiveNvmeCounters>>]>,
    metrics: Option<Arc<LiveNvmeMetrics>>,
    /// The producer for a slot the registry could not serve.
    shared_counters: Option<Arc<LiveNvmeCounters>>,
    pool: Arc<RingPools>,
    max_bytes: usize,
    polled: bool,
    #[cfg(test)]
    created: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    next_completion: AtomicI32,
    #[cfg(test)]
    next_enter: AtomicI32,
    #[cfg(test)]
    next_eio_exhausted: AtomicBool,
    /// Runs on the ring of the next read before it submits.
    #[cfg(test)]
    next_ring: Mutex<Option<RingHook>>,
    #[cfg(test)]
    next_resolve_cold: AtomicBool,
    /// Resolve questions sent to the control actors.
    #[cfg(test)]
    resolves_sent: std::sync::atomic::AtomicUsize,
    /// Wake the owner's waiters between the next blocked answer and its wait.
    #[cfg(test)]
    wake_before_blocked_wait: AtomicBool,
    /// Blocked waits that no wake ended before their slice.
    #[cfg(test)]
    slept_blocked_waits: std::sync::atomic::AtomicUsize,
    /// One-shot pause of a read after its submission.
    #[cfg(test)]
    submitted_pause: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<bool>)>>,
}

impl RingSlab {
    fn new(
        max_rings: usize,
        owners: usize,
        max_bytes: usize,
        polled: bool,
        metrics: Option<Arc<LiveNvmeMetrics>>,
        shared_counters: Option<Arc<LiveNvmeCounters>>,
    ) -> Self {
        let pool = Arc::new(RingPools::new(max_rings, owners));
        let count = pool.slots();
        Self {
            slots: (0..count).map(|_| CacheLine(Mutex::new(None))).collect(),
            producers: (0..count).map(|_| OnceLock::new()).collect(),
            metrics,
            shared_counters,
            pool,
            max_bytes,
            polled,
            #[cfg(test)]
            created: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            next_completion: AtomicI32::new(NO_TEST_OVERRIDE),
            #[cfg(test)]
            next_enter: AtomicI32::new(NO_TEST_OVERRIDE),
            #[cfg(test)]
            next_eio_exhausted: AtomicBool::new(false),
            #[cfg(test)]
            submitted_pause: Mutex::new(None),
            #[cfg(test)]
            next_ring: Mutex::new(None),
            #[cfg(test)]
            next_resolve_cold: AtomicBool::new(false),
            #[cfg(test)]
            resolves_sent: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            wake_before_blocked_wait: AtomicBool::new(false),
            #[cfg(test)]
            slept_blocked_waits: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    #[cfg(test)]
    fn arm_completion(&self, result: i32) {
        self.next_completion.store(result, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn take_completion(&self) -> Option<i32> {
        let result = self
            .next_completion
            .swap(NO_TEST_OVERRIDE, Ordering::SeqCst);
        (result != NO_TEST_OVERRIDE).then_some(result)
    }

    #[cfg(test)]
    fn arm_enter(&self, errno: i32) {
        self.next_enter.store(errno, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn take_enter(&self) -> Option<i32> {
        let errno = self.next_enter.swap(NO_TEST_OVERRIDE, Ordering::SeqCst);
        (errno != NO_TEST_OVERRIDE).then_some(errno)
    }

    /// The counters the ring of `slot` records into.
    fn counters(&self, slot: usize) -> Option<&Arc<LiveNvmeCounters>> {
        self.producers
            .get(slot)
            .and_then(OnceLock::get)
            .or(self.shared_counters.as_ref())
    }

    /// Take the ring of one checked-out slot, creating it lazily on first use.
    fn take_ring(&self, slot: usize) -> Result<Box<ReadRing>, LocalDbError> {
        let mut guard = self.slots[slot].lock();
        if let Some(ring) = guard.take() {
            return Ok(ring);
        }
        // The ring must hold one largest member even when the budget is
        // smaller: admission lets such a member run alone.
        let ring = LiveIo::new_read_ring(
            LIVE_BLOCK_SIZE,
            READ_RING_ENTRIES,
            self.max_bytes.max(MAX_MEMBER_BLOCK_BYTES),
            self.polled,
        )
        .map_err(|error| LocalDbError::new(format!("create read ring: {error}")))?;
        if let Some(metrics) = &self.metrics
            && self.producers[slot].get().is_none()
            && let Ok(counters) = metrics.register()
        {
            // The slot has one owner, so nothing else sets this cell.
            let _ = self.producers[slot].set(counters);
        }
        #[cfg(test)]
        self.created.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(ReadRing {
            io: ring,
            recorded: LiveIoStats::default(),
        }))
    }

    /// Return an idle ring to its slot and wake one waiting caller.
    fn put(&self, slot: usize, ring: Box<ReadRing>) {
        *self.slots[slot].lock() = Some(ring);
        self.pool.release(slot);
    }

    /// Drop a ring that can no longer serve reads (a recorded ring failure
    /// with no outstanding operations) and make the slot available for a fresh
    /// lazy ring.
    fn discard(&self, slot: usize, ring: Box<ReadRing>) {
        drop(ring);
        self.pool.release(slot);
    }
}

struct QuarantineJob {
    slot: usize,
    ring: Box<ReadRing>,
    files: SmallVec<[(Arc<FileSlot>, usize); 4]>,
    bytes: Option<GateHold>,
    drain_deadline: Instant,
}

struct ReaperShared {
    queue: Mutex<VecDeque<QuarantineJob>>,
    wake: OwnedFd,
    stop: AtomicBool,
    slab: Arc<RingSlab>,
    state: Arc<State>,
    owners: Arc<Box<[OwnerControl]>>,
    #[cfg(test)]
    held: AtomicBool,
}

impl ReaperShared {
    fn push(&self, job: QuarantineJob) {
        self.queue.lock().push_back(job);
        let _ = crate::distributed::sys::signal_eventfd(self.wake.as_raw_fd());
    }
}

/// One in-flight read call: its private ring, distinct file-slot references
/// and the gate bytes. `Drop` returns them or hands the ring to the
/// reaper if an operation is still outstanding, covering a panic or a thread
/// exit with leaked I/O.
struct ActiveCall<'a, 'f> {
    direct: &'a DirectReads,
    slot: usize,
    ring: Option<Box<ReadRing>>,
    files: SmallVec<[(&'f Arc<FileSlot>, usize); 4]>,
    /// The call's gate bytes: kept across its retries, moved to the reaper
    /// with a ring that still writes its blocks.
    bytes: &'f mut Option<GateHold>,
    #[cfg(test)]
    blocks: usize,
}

impl<'a, 'f> ActiveCall<'a, 'f> {
    fn new(
        direct: &'a DirectReads,
        slot: usize,
        ring: Box<ReadRing>,
        bytes: &'f mut Option<GateHold>,
    ) -> Self {
        Self {
            direct,
            slot,
            ring: Some(ring),
            files: SmallVec::new(),
            bytes,
            #[cfg(test)]
            blocks: 0,
        }
    }

    fn record_stats(&mut self) {
        if let Some(ring) = self.ring.as_mut() {
            ring.record_stats(self.direct.slab.counters(self.slot));
        }
    }

    #[allow(
        clippy::expect_used,
        reason = "the ring stays Some from ActiveCall::new until finish or quarantine"
    )]
    fn ring(&self) -> &LiveIo {
        &self.ring.as_ref().expect("active call ring").io
    }

    #[allow(
        clippy::expect_used,
        reason = "the ring stays Some from ActiveCall::new until finish or quarantine"
    )]
    fn ring_mut(&mut self) -> &mut LiveIo {
        &mut self.ring.as_mut().expect("active call ring").io
    }

    /// Stop counting the block bytes this call held.
    fn uncount_blocks(&mut self) {
        // Relaxed: a count; the test reads it after joining the readers.
        #[cfg(test)]
        {
            self.direct
                .held_blocks
                .fetch_sub(std::mem::take(&mut self.blocks), Ordering::Relaxed);
        }
    }

    /// Count the block bytes this admitted call holds.
    #[cfg(test)]
    fn count_blocks(&mut self, bytes: usize) {
        self.blocks = bytes;
        // Relaxed: the RMW itself keeps the count exact; no data hangs on it.
        let held = self.direct.held_blocks.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.direct.peak_blocks.fetch_max(held, Ordering::Relaxed);
    }

    /// Acquire one active reference per distinct file slot after admission.
    /// Returns `false` when a slot won retirement; every acquired reference
    /// is released with the same SeqCst notification rule before returning.
    fn acquire_files(
        &mut self,
        distinct: &[(&'f Arc<FileSlot>, usize)],
    ) -> Result<bool, LocalDbError> {
        for &(slot, node) in distinct {
            match slot.try_acquire() {
                Ok(()) => self.files.push((slot, node)),
                Err(notify) => {
                    if notify && let Some(owner) = self.direct.owners.get(node) {
                        owner.mark_retire_pending();
                    }
                    self.release_files()?;
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Release every active file-slot reference. A `true` notification means
    /// this was the last reader of a deferred retirement; its owner control
    /// actor is unparked to finish the pin release.
    fn release_files(&mut self) -> Result<(), LocalDbError> {
        let mut failure = None;
        while let Some((slot, node)) = self.files.pop() {
            match slot.release() {
                Ok(true) => {
                    if let Some(owner) = self.direct.owners.get(node) {
                        owner.mark_retire_pending();
                    }
                }
                Ok(false) => {}
                Err(()) => {
                    let message = "file slot active reference underflow";
                    super::super::record_first_failure(
                        &self.direct.state.first_failure,
                        None,
                        None,
                        "read_credit",
                        &message,
                    );
                    self.direct.state.poison();
                    if failure.is_none() {
                        failure = Some(LocalDbError::new(message));
                    }
                }
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Return the ring and release every reference after a terminal CQE.
    ///
    /// A ring with an outstanding operation moves to the reaper with its
    /// file-slot references and admission charge intact: the kernel may still
    /// write those buffers and name those descriptors until the terminal CQE.
    fn finish(mut self) -> Result<(), LocalDbError> {
        if let Some(ring) = self.ring.as_ref()
            && ring.io.outstanding() != 0
        {
            if let Some(ring) = self.ring.take() {
                self.quarantine_ring(ring);
            }
            return Ok(());
        }
        let release = self.release_files();
        self.uncount_blocks();
        self.record_stats();
        if let Some(ring) = self.ring.take() {
            if ring.io.fatal() {
                self.direct.slab.discard(self.slot, ring);
            } else {
                debug_assert_eq!(ring.io.outstanding(), 0);
                self.direct.slab.put(self.slot, ring);
            }
        }
        release
    }

    /// End a call whose enter failed. With nothing in flight the ring is
    /// dropped here; otherwise the reaper takes it, submits what is still
    /// queued and waits for the completions. The failure belongs to this read.
    fn fail_after_enter(mut self, error: &io::Error) -> LocalDbError {
        self.direct
            .state
            .note_read_error(self.files.first().map_or(0, |(_, node)| *node));
        let kind = error.kind();
        let message = format!("live read ring enter: {error}");
        if self.ring_mut().abandon_unsubmitted() {
            let _ = self.finish();
        } else {
            self.quarantine();
        }
        LocalDbError::with_kind(kind, message)
    }

    /// Move the ring, file-slot references and gate bytes to the
    /// reaper. The terminal CQE releases them later.
    fn quarantine(&mut self) {
        let Some(ring) = self.ring.take() else {
            return;
        };
        self.quarantine_ring(ring);
    }

    fn quarantine_ring(&mut self, mut ring: Box<ReadRing>) {
        ring.record_stats(self.direct.slab.counters(self.slot));
        // The reaper outlives the call, so it takes its own references.
        let job = QuarantineJob {
            slot: self.slot,
            ring,
            files: self
                .files
                .drain(..)
                .map(|(slot, node)| (Arc::clone(slot), node))
                .collect(),
            bytes: self.bytes.take(),
            drain_deadline: Instant::now() + DRAIN_TIMEOUT,
        };
        self.direct.reaper.push(job);
    }
}

impl Drop for ActiveCall<'_, '_> {
    fn drop(&mut self) {
        self.record_stats();
        if let Some(ring) = self.ring.take() {
            if ring.io.outstanding() > 0 {
                self.quarantine_ring(ring);
            } else {
                let _ = self.release_files();
                self.uncount_blocks();
                if ring.io.fatal() {
                    self.direct.slab.discard(self.slot, ring);
                } else {
                    self.direct.slab.put(self.slot, ring);
                }
            }
        } else {
            let _ = self.release_files();
            self.uncount_blocks();
        }
    }
}

/// Bounded per-thread read engine of one read service.
pub(super) struct DirectReads {
    state: Arc<State>,
    owners: Arc<Box<[OwnerControl]>>,
    /// Each owner's control client, shared with its control thread.
    #[cfg(test)]
    clients: Box<[Arc<Mutex<Client>>]>,
    io_timeouts: Box<[Option<Duration>]>,
    slab: Arc<RingSlab>,
    reaper: Arc<ReaperShared>,
    reaper_thread: Mutex<Option<JoinHandle<()>>>,
    control_threads: Mutex<Vec<JoinHandle<()>>>,
    wal_file_bytes: u64,
    timeout: Duration,
    epoch: u64,
    /// Calls in progress, one shard per thread. `stop` waits for all of them,
    /// also for a call that holds no ring.
    active_reads: ActiveCalls,
    #[cfg(test)]
    stop_polls: std::sync::atomic::AtomicUsize,
    /// Block bytes of the admitted calls, and their peak.
    #[cfg(test)]
    held_blocks: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    peak_blocks: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    entry_pause: Mutex<Option<EntryPause>>,
    stop_done: AtomicBool,
    stop_failed: AtomicBool,
}

/// One-shot test pause: the read reports that it arrived, then waits.
#[cfg(test)]
type EntryPause = (mpsc::SyncSender<()>, mpsc::Receiver<()>);

impl DirectReads {
    #[allow(
        clippy::too_many_arguments,
        reason = "the service construction takes the read geometry and owner startup once"
    )]
    pub(super) fn new(
        state: Arc<State>,
        epoch: u64,
        wal_file_bytes: u64,
        max_requests: usize,
        max_bytes: usize,
        polled: bool,
        grant_capacity: usize,
        timeout: Duration,
        startup: Vec<OwnerStartup>,
    ) -> Result<Self, LocalDbError> {
        let (metrics, shared_counters) = startup.first().map_or((None, None), |owner| {
            let (counters, _, _, _, metrics) = owner.client.lock().read_context();
            (metrics, counters)
        });
        let slab = Arc::new(RingSlab::new(
            max_requests,
            startup.len(),
            max_bytes,
            polled,
            metrics,
            shared_counters,
        ));
        // Poison and stop close the pool so every parked checkout returns
        // without waiting for a slot that a dead authority will never return.
        *state.direct_pool.lock() = Some(Arc::clone(&slab.pool));
        let owners_count = startup.len();
        let mailbox_capacity = max_requests.saturating_add(CONTROL_SLACK).max(1);
        let mut owners = Vec::with_capacity(owners_count);
        let mut actors = StartingActors::default();
        let mut io_timeouts = Vec::with_capacity(owners_count);
        #[cfg(test)]
        let mut test_clients = Vec::with_capacity(owners_count);
        let mut prepared: Vec<_> = startup
            .into_iter()
            .map(|OwnerStartup { client, owner_pins }| {
                let mut cache = LiveReadCache::for_control();
                let (counters, io_timeout, connect_timeout_ms) = {
                    let client_guard = client.lock();
                    let (counters, io_timeout, _pool, connect_timeout_ms, _metrics) =
                        client_guard.read_context();
                    (counters, io_timeout, connect_timeout_ms)
                };
                cache.set_read_context(counters, connect_timeout_ms);
                cache.set_wal_file_bytes(wal_file_bytes);
                cache.set_grant_capacity(grant_capacity);
                cache.set_owner_pins(Arc::clone(&owner_pins));
                cache.set_authority_handle(Arc::clone(&state.serving_generation));
                (client, owner_pins, cache, io_timeout, connect_timeout_ms)
            })
            .collect();
        // Owners connect in parallel: the open waits for the slowest one, not
        // for their sum.
        thread::scope(|scope| {
            let state = &*state;
            let mut handles = Vec::with_capacity(owners_count);
            for (client, _, cache, ..) in &mut prepared {
                let handle = thread::Builder::new()
                    .name("wal-read-prefetch".into())
                    .spawn_scoped(scope, move || prefetch_owner(state, epoch, client, cache))
                    .map_err(LocalDbError::component)?;
                handles.push(handle);
            }
            handles.into_iter().try_for_each(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
        })?;
        for (node, (client, owner_pins, cache, io_timeout, connect_timeout_ms)) in
            prepared.into_iter().enumerate()
        {
            let snapshot = Arc::new(ArcSwap::from_pointee(GrantSnapshot::default()));
            let session = Arc::new(AtomicU64::new(0));
            let retire_pending = Arc::new(AtomicBool::new(false));
            let wait = Arc::new(WaitNotify::new());
            let mailbox = Arc::new(Mailbox::new(mailbox_capacity));
            let owner_control = OwnerControl {
                mailbox: Arc::clone(&mailbox),
                snapshot: Arc::clone(&snapshot),
                session: Arc::clone(&session),
                pins: Arc::clone(&owner_pins),
                wait: Arc::clone(&wait),
                retire_pending: Arc::clone(&retire_pending),
            };
            #[cfg(test)]
            let started = Arc::clone(&client);
            actors.mailboxes.push(Arc::clone(&mailbox));
            owners.push(owner_control);
            io_timeouts.push(io_timeout);
            #[cfg(test)]
            test_clients.push(Arc::clone(&client));
            let authority = Arc::clone(&state.serving_generation);
            let mailbox_for_thread = Arc::clone(&mailbox);
            let wait_for_thread = Arc::clone(&wait);
            let session_for_thread = Arc::clone(&session);
            let state_for_thread = Arc::clone(&state);
            let handle = thread::Builder::new()
                .name(format!("wal-read-control-{node}"))
                .spawn(move || {
                    mailbox_for_thread.register_actor();
                    let panic_state = Arc::clone(&state_for_thread);
                    let panic_mailbox = Arc::clone(&mailbox_for_thread);
                    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                        run_owner_control(
                            cache,
                            client,
                            epoch,
                            authority,
                            snapshot,
                            session_for_thread,
                            retire_pending,
                            mailbox_for_thread,
                            wait_for_thread,
                            connect_timeout_ms,
                            &state_for_thread,
                        );
                    }));
                    if result.is_err() {
                        panic_state.poison();
                        panic_mailbox.close();
                    }
                })
                .map_err(LocalDbError::component)?;
            actors.threads.push(handle);
            #[cfg(test)]
            fail_start::check(node, &started)?;
        }
        let owners = Arc::new(owners.into_boxed_slice());
        let wake_fd = crate::distributed::sys::eventfd().map_err(LocalDbError::component)?;
        let reaper = Arc::new(ReaperShared {
            queue: Mutex::new(VecDeque::with_capacity(slab.pool.slots().min(64))),
            wake: wake_fd,
            stop: AtomicBool::new(false),
            slab: Arc::clone(&slab),
            state: Arc::clone(&state),
            owners: Arc::clone(&owners),
            #[cfg(test)]
            held: AtomicBool::new(false),
        });
        let reaper_for_thread = Arc::clone(&reaper);
        let reaper_thread = thread::Builder::new()
            .name("wal-read-reaper".into())
            .spawn(move || run_reaper(&reaper_for_thread))
            .map_err(LocalDbError::component)?;
        Ok(Self {
            state,
            owners,
            #[cfg(test)]
            clients: test_clients.into_boxed_slice(),
            io_timeouts: io_timeouts.into_boxed_slice(),
            slab,
            reaper,
            reaper_thread: Mutex::new(Some(reaper_thread)),
            control_threads: Mutex::new(std::mem::take(&mut actors.threads)),
            wal_file_bytes,
            timeout,
            epoch,
            active_reads: ActiveCalls::new(SHARDS),
            #[cfg(test)]
            stop_polls: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            held_blocks: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            peak_blocks: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            entry_pause: Mutex::new(None),
            stop_done: AtomicBool::new(false),
            stop_failed: AtomicBool::new(false),
        })
    }

    /// The grant snapshots that hold the slot of every member, so that the call
    /// borrows the slots instead of counting a reference on each. `None` sends
    /// the call to the resolve path, which holds no snapshot while it waits for
    /// a control actor.
    fn warm_snapshots(&self, members: &[(usize, PhysicalValueAddress)]) -> Option<Snapshots> {
        if self.state.serving_generation.load(Ordering::Acquire) != self.epoch {
            return None;
        }
        // The test hook of `ask`, which takes it, also covers this path.
        #[cfg(test)]
        if self.slab.next_resolve_cold.load(Ordering::SeqCst) {
            return None;
        }
        let mut snapshots = Snapshots::new();
        for (node, position) in members {
            let index = match snapshots.iter().position(|(known, _)| known == node) {
                Some(index) => index,
                None => {
                    // The snapshot checks of a resolve, once per owner.
                    let owner = self.owners.get(*node)?;
                    let snapshot = owner.snapshot.load();
                    if snapshot.authority != self.epoch
                        || snapshot.session != owner.session.load(Ordering::Acquire)
                        || snapshot.lost_pins != owner.pins.lost_sessions()
                    {
                        return None;
                    }
                    snapshots.push((*node, snapshot));
                    snapshots.len() - 1
                }
            };
            snapshots[index].1.lookup(self.wal_file_bytes, position)?;
        }
        Some(snapshots)
    }

    /// The attached file slot of a position from the owner's snapshot, or the
    /// question to its control actor. Does not wait for the answer. With
    /// `wait`, a full mailbox is waited on until `deadline`.
    fn ask(
        &self,
        node: usize,
        position: PhysicalValueAddress,
        deadline: Instant,
        wait: bool,
    ) -> Result<Asked, LocalDbError> {
        let owner = self
            .owners
            .get(node)
            .ok_or_else(|| LocalDbError::new("read owner index out of range"))?;
        if Instant::now() >= deadline {
            return Err(deadline_error("remote read deadline expired"));
        }
        if self.state.failed.load(Ordering::Acquire) || self.state.stopped.load(Ordering::SeqCst) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        if self.state.serving_generation.load(Ordering::Acquire) != self.epoch {
            return Err(LocalDbError::new("read authority changed"));
        }
        #[cfg(test)]
        let cold = self.slab.next_resolve_cold.swap(false, Ordering::SeqCst);
        #[cfg(not(test))]
        let cold = false;
        if !cold {
            let snapshot = owner.snapshot.load();
            if snapshot.authority == self.epoch
                && snapshot.session == owner.session.load(Ordering::Acquire)
                && snapshot.lost_pins == owner.pins.lost_sessions()
                && let Some(slot) = snapshot.lookup(self.wal_file_bytes, &position)
            {
                return Ok(Asked::Attached(Arc::clone(slot)));
            }
        }
        let (reply, responses) = mpsc::sync_channel(1);
        let command = ControlCommand::Resolve {
            position,
            deadline,
            reply,
        };
        let send_by = if wait { deadline } else { Instant::now() };
        match owner.send(command, send_by) {
            Ok(()) => {
                // Relaxed: a count tests read after the call returned.
                #[cfg(test)]
                self.slab.resolves_sent.fetch_add(1, Ordering::Relaxed);
                Ok(Asked::Reply(responses))
            }
            Err(ControlSendError::TimedOut) if !wait => Ok(Asked::Full),
            Err(ControlSendError::TimedOut) => Err(deadline_error("remote read deadline expired")),
            Err(ControlSendError::Closed) => Err(LocalDbError::new("read control actor stopped")),
        }
    }

    /// Wait for the slot that `asked` leads to, asking again while the slot
    /// retires, a pin waits or a lost connection is replaced. A temporary pin
    /// or capacity wait returns after one owner wake slice and retries within
    /// the deadline.
    fn answer(
        &self,
        node: usize,
        position: PhysicalValueAddress,
        deadline: Instant,
        mut asked: Asked,
    ) -> Result<Arc<FileSlot>, LocalDbError> {
        // A read that began before a pin session loss may finish: retirement
        // revokes the namespace (enable=0 drains target I/O and leaves a
        // durable tombstone) before the root commit and unlink, and the read
        // uses the descriptor its FileSlot opened. Each namespace gets a
        // distinct UUID, so a reused ID is a new device and the old
        // descriptor stays dead.
        let mut reconnect_retries = 0u8;
        loop {
            let responses = match asked {
                Asked::Attached(slot) => return Ok(slot),
                Asked::Reply(responses) => responses,
                Asked::Full => {
                    asked = self.ask(node, position, deadline, true)?;
                    continue;
                }
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(deadline_error("remote read deadline expired"));
            }
            match responses.recv_timeout(remaining) {
                Ok(Ok(Resolved::Slot(slot))) => {
                    if !slot.is_retiring() && !slot.controller_lost() {
                        return Ok(slot);
                    }
                }
                Ok(Ok(Resolved::Full { seen })) => {
                    // `ask` checked the index.
                    #[cfg(test)]
                    if self
                        .slab
                        .wake_before_blocked_wait
                        .swap(false, Ordering::SeqCst)
                    {
                        self.owners[node].wait.notify_all();
                    }
                    self.wait_owner_wake(&self.owners[node], seen, deadline)?;
                }
                Ok(Err(error)) => {
                    if !(error.kind() == io::ErrorKind::ConnectionAborted
                        && reconnect_retries < MAX_CONTROLLER_LOSSES
                        && Instant::now() < deadline)
                    {
                        let local = transport_error(error);
                        self.state.note_read_error(node);
                        // The owner, the controller pool or the session
                        // refused: only this read fails, and the next one asks
                        // again. A superseded epoch is not a read error: another
                        // coordinator fenced this one, which must stop serving,
                        // caches included.
                        if local.message() == crate::distributed::tcp::STALE_AUTHORITY {
                            super::super::record_first_failure(
                                &self.state.first_failure,
                                None,
                                None,
                                "read_control",
                                &local,
                            );
                            self.state.poison();
                        }
                        return Err(local);
                    }
                    reconnect_retries += 1;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(deadline_error("remote read deadline expired"));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(LocalDbError::new("read control actor stopped"));
                }
            }
            asked = self.ask(node, position, deadline, true)?;
        }
    }

    /// The file slot of every one of `members`. Members of one file share one
    /// question. Every owner is asked before any answer is waited for, so that
    /// the call takes as long as its slowest owner. A deadline names every
    /// owner that had time and did not answer.
    fn resolve_all(
        &self,
        members: &[(usize, PhysicalValueAddress)],
        deadline: Instant,
    ) -> Result<SmallVec<[Arc<FileSlot>; 1]>, LocalDbError> {
        let file = |&(node, position): &(usize, PhysicalValueAddress)| {
            (
                node,
                position.segment_generation,
                position.partition,
                position.offset / self.wal_file_bytes,
            )
        };
        let mut files = SmallVec::<[(usize, PhysicalValueAddress); 1]>::new();
        let of_member: SmallVec<[usize; 1]> = members
            .iter()
            .map(|member| {
                files
                    .iter()
                    .position(|known| file(known) == file(member))
                    .unwrap_or_else(|| {
                        files.push(*member);
                        files.len() - 1
                    })
            })
            .collect();
        let sent = Instant::now();
        let mut asked = SmallVec::<[Asked; 1]>::with_capacity(files.len());
        for (node, position) in &files {
            // A full mailbox must not hold back the other owners.
            asked.push(self.ask(*node, *position, deadline, false)?);
        }
        let mut slots = SmallVec::<[Arc<FileSlot>; 1]>::with_capacity(files.len());
        let mut asked = asked.into_iter();
        for (node, position) in &files {
            let Some(question) = asked.next() else { break };
            match self.answer(*node, *position, deadline, question) {
                Ok(slot) => slots.push(slot),
                Err(error)
                    if error.kind() == io::ErrorKind::TimedOut
                        && had_time(sent, deadline, self.timeout) =>
                {
                    let mut late = SmallVec::<[usize; 4]>::new();
                    late.push(*node);
                    for ((other, _), question) in files[slots.len() + 1..].iter().zip(asked) {
                        if let Asked::Reply(responses) = question
                            && matches!(responses.try_recv(), Err(mpsc::TryRecvError::Empty))
                            && !late.contains(other)
                        {
                            late.push(*other);
                        }
                    }
                    return Err(error.with_late_owners(late));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(of_member.iter().map(|&at| Arc::clone(&slots[at])).collect())
    }

    /// Wait for owner control progress, a pin release or a cold snapshot
    /// publication, bounded by the call deadline and one recheck slice for
    /// the pin-full path where a reader's plain release does not notify the
    /// control actor.
    fn wait_owner_wake(
        &self,
        owner: &OwnerControl,
        seen: u64,
        deadline: Instant,
    ) -> Result<(), LocalDbError> {
        let now = Instant::now();
        if now >= deadline {
            return Err(deadline_error("remote read deadline expired"));
        }
        let until = deadline.min(now + OWNER_WAKE_SLICE);
        let slept = owner.wait.wait_changed(seen, until);
        #[cfg(test)]
        if slept {
            self.slab
                .slept_blocked_waits
                .fetch_add(1, Ordering::Relaxed);
        }
        #[cfg(not(test))]
        let _ = slept;
        Ok(())
    }

    /// Tell every owner of the files of a failed read to retire them; with
    /// `lost`, only the files on a lost controller. The actor processes owner
    /// state under its own client lock.
    fn retire_files(
        &self,
        resolved: &[(Arc<FileSlot>, usize)],
        lost: bool,
        deadline: Instant,
    ) -> Result<(), LocalDbError> {
        if resolved.is_empty() {
            return Ok(());
        }
        let mut owners_done: SmallVec<[usize; 2]> = SmallVec::new();
        for (slot, node) in resolved {
            if lost && !slot.lease().is_some_and(|lease| lease.controller_lost()) {
                continue;
            }
            if owners_done.contains(node) {
                continue;
            }
            owners_done.push(*node);
            let files: Vec<Arc<FileSlot>> = resolved
                .iter()
                .filter(|(other, other_node)| {
                    *other_node == *node
                        && (!lost || other.lease().is_some_and(|lease| lease.controller_lost()))
                })
                .map(|(other, _)| Arc::clone(other))
                .collect();
            let Some(owner) = self.owners.get(*node) else {
                continue;
            };
            let (reply, responses) = mpsc::sync_channel(1);
            let command = ControlCommand::RetireFailed { files, lost, reply };
            match owner.send(command, deadline) {
                Ok(()) => {}
                Err(ControlSendError::TimedOut) => {
                    return Err(deadline_error("remote read deadline expired"));
                }
                Err(_) => {
                    return Err(LocalDbError::new("read control actor stopped"));
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(deadline_error("remote read deadline expired"));
            }
            match responses.recv_timeout(remaining) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(transport_error(error)),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(deadline_error("remote read deadline expired"));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(LocalDbError::new("read control actor stopped"));
                }
            }
        }
        Ok(())
    }

    fn protocol_error(&self, message: &'static str) -> LocalDbError {
        super::super::record_first_failure(
            &self.state.first_failure,
            None,
            None,
            "live_read_protocol",
            &message,
        );
        self.state.poison();
        LocalDbError::new(message)
    }

    fn ring_error(&self, error: &LiveIoError, node: usize) -> LocalDbError {
        self.state.note_read_error(node);
        // A syscall/transport error fails only this read; only a ring,
        // protocol or accounting defect stops the authority.
        if let LiveIoError::Io(io_error) = error {
            return LocalDbError::with_kind(
                io_error.kind(),
                format!("live read ring I/O: {io_error}"),
            );
        }
        super::super::record_first_failure(
            &self.state.first_failure,
            None,
            None,
            "live_read_ring",
            error,
        );
        self.state.poison();
        LocalDbError::new(format!("live read ring failed: {error}"))
    }

    /// The time `node` has to answer a read: its I/O timeout within the read
    /// timeout.
    fn owner_bound(&self, node: usize) -> Duration {
        self.io_timeouts
            .get(node)
            .copied()
            .flatten()
            .map_or(self.timeout, |timeout| timeout.min(self.timeout))
    }

    /// The owners of the reads still in flight on `ring`.
    fn late_owners(
        &self,
        ring: &LiveIo,
        files: &[(&Arc<FileSlot>, usize)],
        until: Instant,
    ) -> SmallVec<[usize; 2]> {
        ring.pending_fds()
            .filter_map(|(fd, sent)| {
                let (_, node) = files.iter().find(|(slot, _)| slot.fd() == fd)?;
                had_time(sent, until, self.owner_bound(*node)).then_some(*node)
            })
            .collect()
    }

    /// Check whether a failed direct read lost its controller, with the same
    /// bounded short-read probe as the old lane path did.
    fn lost_verdict(
        resolved: &[(Arc<FileSlot>, usize)],
        error: &io::Error,
        deadline: Instant,
    ) -> bool {
        let probe = || {
            resolved
                .iter()
                .any(|(slot, _)| slot.lease().is_some_and(|lease| lease.controller_lost()))
        };
        if retryable_lost_read(error, probe()) {
            return true;
        }
        if error.kind() != io::ErrorKind::UnexpectedEof {
            return false;
        }
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        thread::sleep(crate::distributed::tcp::CONTROLLER_LOSS_REPROBE.min(deadline - now));
        retryable_lost_read(error, probe())
    }

    /// One read call: resolve all distinct positions, submit every SQE in one
    /// private ring and return the member frames in input order.
    pub(super) fn read_members(
        &self,
        members: &[(usize, PhysicalValueAddress)],
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
        budget: usize,
    ) -> Result<Frames, LocalDbError> {
        if members.is_empty() {
            return Ok(Frames::new());
        }
        if members.len() > READ_RING_ENTRIES {
            return Err(LocalDbError::new("read request exceeds page bound"));
        }
        let _active = self.active_reads.enter(shard());
        #[cfg(test)]
        {
            // Taken before the wait: a parked read holds no lock.
            let pause = self.entry_pause.lock().take();
            if let Some((entered, resume)) = pause {
                let _ = entered.send(());
                let _ = resume.recv();
            }
        }
        // Duplicate positions inside one call read once and expand in input
        // order. Cross-caller coalescing is deliberately absent.
        // Inline for one member: a get allocates no list of its own.
        let mut unique =
            SmallVec::<[(usize, PhysicalValueAddress); 1]>::with_capacity(members.len());
        let mut slots_for_member = SmallVec::<[usize; 1]>::with_capacity(members.len());
        if members.len() <= 32 {
            for &(node, position) in members {
                let index = unique
                    .iter()
                    .position(|(known_node, known)| *known_node == node && *known == position)
                    .unwrap_or_else(|| {
                        unique.push((node, position));
                        unique.len() - 1
                    });
                slots_for_member.push(index);
            }
        } else {
            let mut index: HashMap<(usize, PhysicalValueAddress), usize, PositionHashBuilder> =
                HashMap::with_capacity_and_hasher(members.len(), PositionHashBuilder);
            for &(node, position) in members {
                let index = *index.entry((node, position)).or_insert_with(|| {
                    unique.push((node, position));
                    unique.len() - 1
                });
                slots_for_member.push(index);
            }
        }
        if self.wal_file_bytes == 0 {
            return Err(LocalDbError::new("live WAL file size is not set"));
        }
        let max_read = self.slab.max_bytes.max(MAX_MEMBER_BLOCK_BYTES) - LIVE_BLOCK_SIZE as usize;
        let mut held = held_bytes(&unique, self.wal_file_bytes, max_read as u64)?;
        let total = held
            .iter()
            .fold(0usize, |total, &(_, bytes)| total.saturating_add(bytes));
        let owners_touched = held.len();
        let one_owner = (owners_touched == 1).then(|| held[0].0);
        let (free, limit) = byte_limits(budget, self.slab.pool.slots());
        // The ring of the call holds its share; only the rest comes from the
        // gate. A page above the gate splits; one member above it runs there
        // alone, as native reads a value of any size.
        let mut share = free;
        for (_, bytes) in &mut held {
            let own = share.min(*bytes);
            *bytes -= own;
            share -= own;
        }
        held.retain(|&mut (_, bytes)| bytes > 0);
        if total.saturating_sub(free) > limit && unique.len() > 1 {
            return Err(LocalDbError::new(SPLIT));
        }
        // Taken before any ring, and kept across retries.
        let mut hold = if held.is_empty() {
            None
        } else {
            Some(self.state.hold_bytes(held, limit, deadline)?)
        };

        let mut controller_losses = 0u8;
        let mut start_retries = 0u8;
        let mut retire_races = 0u32;
        loop {
            if self.state.failed.load(Ordering::Acquire)
                || self.state.stopped.load(Ordering::SeqCst)
            {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            let warm = self.warm_snapshots(&unique);
            // A warm resolve cannot wait; the deadline of this attempt is
            // checked below, after the ring checkout.
            if warm.is_none() && Instant::now() >= deadline {
                return Err(deadline_error("remote read deadline expired"));
            }
            let mut resolved = SmallVec::<[(SlotRef<'_>, usize); 1]>::with_capacity(unique.len());
            match &warm {
                Some(snapshots) => {
                    for (node, position) in &unique {
                        let held = snapshots.iter().find(|(known, _)| known == node).and_then(
                            |(_, snapshot)| snapshot.lookup(self.wal_file_bytes, position),
                        );
                        // A slot started to retire since the check above.
                        let Some(slot) = held else { break };
                        resolved.push((SlotRef::Snapshot(slot), *node));
                    }
                }
                None => resolved.extend(
                    self.resolve_all(&unique, deadline)?
                        .into_iter()
                        .zip(&unique)
                        .map(|(slot, (node, _))| (SlotRef::Resolved(slot), *node)),
                ),
            }
            if resolved.len() != unique.len() {
                continue;
            }
            // One active reference per distinct file slot, not per member.
            let mut distinct: SmallVec<[(&Arc<FileSlot>, usize); 4]> = SmallVec::new();
            for (slot, node) in &resolved {
                if !distinct.iter().any(|(known, _)| Arc::ptr_eq(known, slot)) {
                    distinct.push((slot, *node));
                }
            }

            let hint = RING_HINT.with(Cell::get);
            let ring_slot = match self.slab.pool.checkout(hint, one_owner, deadline, || {
                self.state.failed.load(Ordering::Acquire)
                    || self.state.stopped.load(Ordering::SeqCst)
            }) {
                Claim::Ring(slot) => slot,
                // No shared ring: each owner's part may use its reserve.
                Claim::Split => return Err(LocalDbError::new(SPLIT)),
                Claim::Stopped => {
                    return Err(LocalDbError::new("read authority is poisoned or closed"));
                }
                Claim::TimedOut => {
                    return Err(deadline_error("remote read deadline expired"));
                }
            };
            RING_HINT.with(|cell| {
                cell.set(ring_slot);
            });
            let ring = match self.slab.take_ring(ring_slot) {
                Ok(taken) => taken,
                Err(error) => {
                    self.slab.pool.release(ring_slot);
                    return Err(error);
                }
            };
            let mut io_timeout: Option<Duration> = None;
            for (_, node) in &distinct {
                if let Some(timeout) = self.io_timeouts.get(*node).copied().flatten() {
                    io_timeout = Some(io_timeout.map_or(timeout, |current| current.min(timeout)));
                }
            }
            // The one clock of this attempt until its first completion.
            let mut now = Instant::now();
            let io_deadline = match io_timeout {
                Some(timeout) => deadline.min(now + timeout),
                None => deadline,
            };
            let mut call = ActiveCall::new(self, ring_slot, ring, &mut hold);
            // An expired call is no owner's lateness: nothing was asked.
            if now >= deadline {
                return Err(deadline_error("remote read deadline expired"));
            }
            #[cfg(test)]
            if let Some(result) = self.slab.take_completion() {
                call.ring_mut()
                    .override_completion_result(REQUEST_ID, result);
            }
            #[cfg(test)]
            if let Some(errno) = self.slab.take_enter() {
                call.ring_mut().override_enter_result(errno);
            }
            #[cfg(test)]
            if let Some(hook) = self.slab.next_ring.lock().take() {
                hook(call.ring_mut());
            }
            #[cfg(test)]
            if self.slab.next_eio_exhausted.swap(false, Ordering::SeqCst) {
                call.ring_mut().override_read_eio_exhausted(REQUEST_ID);
            }

            let mut ranges = SmallVec::<[(RawFd, u64, u64, usize); 8]>::new();
            for (index, (_, position)) in unique.iter().enumerate() {
                let slot = &resolved[index].0;
                let offset = position.offset % self.wal_file_bytes;
                let end = offset.checked_add(u64::from(position.len)).ok_or_else(|| {
                    LocalDbError::with_kind(io::ErrorKind::InvalidData, "member range overflow")
                })?;
                if end > slot.bytes() {
                    return Err(LocalDbError::with_kind(
                        io::ErrorKind::InvalidData,
                        "member range exceeds live namespace",
                    ));
                }
                let len = usize::try_from(position.len).map_err(|_| {
                    LocalDbError::with_kind(io::ErrorKind::InvalidData, "member length overflow")
                })?;
                ranges.push((slot.fd(), slot.bytes(), offset, len));
            }
            let plan = match call.ring().plan_read_request_direct(&ranges) {
                Ok(plan) => plan,
                Err(LiveIoError::Invalid(message)) => {
                    return Err(LocalDbError::with_kind(
                        io::ErrorKind::InvalidData,
                        format!("live read plan: {message}"),
                    ));
                }
                Err(other) => {
                    return Err(LocalDbError::new(format!("live read plan: {other}")));
                }
            };
            #[cfg(test)]
            call.count_blocks(plan.bytes());
            match call.acquire_files(&distinct) {
                Ok(true) => {}
                Ok(false) => {
                    retire_races += 1;
                    if retire_races > MAX_RETIRE_RACES {
                        return Err(LocalDbError::new("live read retirement did not settle"));
                    }
                    // Return the ring before re-resolving.
                    drop(call);
                    continue;
                }
                Err(error) => return Err(error),
            }

            if self.state.failed.load(Ordering::Acquire)
                || self.state.stopped.load(Ordering::SeqCst)
            {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            match call
                .ring_mut()
                .submit_planned_direct(REQUEST_ID, plan, io_deadline, now, trace)
            {
                Ok(LiveSubmitOutcome::Submitted) => {
                    self.state
                        .live_read_submissions
                        .fetch_add(owners_touched as u64, Ordering::Relaxed);
                }
                Ok(LiveSubmitOutcome::Full) | Err(LiveIoError::Full) => {
                    drop(call);
                    start_retries += 1;
                    if start_retries > MAX_START_RETRIES {
                        return Err(LocalDbError::new("live read ring has no free credit"));
                    }
                    continue;
                }
                Err(LiveIoError::Timeout) => {
                    drop(call);
                    self.state
                        .note_read_timeout(resolved.first().map_or(0, |(_, node)| *node));
                    return Err(deadline_error("remote read deadline expired"));
                }
                Err(other) => {
                    let outstanding = call.ring().outstanding();
                    let error =
                        self.ring_error(&other, resolved.first().map_or(0, |(_, node)| *node));
                    if outstanding > 0 {
                        call.quarantine();
                    } else {
                        let _ = call.finish();
                    }
                    return Err(error);
                }
            }

            #[cfg(test)]
            {
                let pause = self.slab.submitted_pause.lock().take();
                if let Some((entered, resume)) = pause {
                    let _ = entered.send(());
                    let expire = resume.recv().unwrap_or(false);
                    // The test may have held the read past its deadline.
                    now = Instant::now();
                    if expire {
                        // As at an I/O deadline that expires before the
                        // completion is harvested.
                        let _ = call.ring_mut().submit_and_wait_reads(0, Duration::ZERO);
                        call.quarantine();
                        return Err(deadline_error("remote read I/O deadline expired"));
                    }
                }
            }

            let mut completion = None;
            let mut progress_error = None;
            let mut polled_spins = 0u32;
            loop {
                let node = resolved.first().map_or(0, |(_, node)| *node);
                if now >= io_deadline {
                    if let Err(error) = call
                        .ring_mut()
                        .progress_with(|done| completion = Some(done))
                    {
                        progress_error = Some(error);
                        break;
                    }
                    if completion.is_some() {
                        break;
                    }
                    // A failed enter is this ring's failure, not a late owner.
                    if let Some(error) = call.ring().submit_failure() {
                        return Err(call.fail_after_enter(&error));
                    }
                    // Entries the kernel never took asked nothing of an owner.
                    // With none in flight the ring drops here: no blame, and
                    // the reaper has nothing to wait for.
                    if call.ring_mut().abandon_unsubmitted() {
                        self.state.note_read_error(node);
                        let _ = call.finish();
                        return Err(deadline_error("remote read I/O deadline expired"));
                    }
                    self.state.note_read_timeout(node);
                    let late = self.late_owners(call.ring(), &distinct, io_deadline);
                    call.quarantine();
                    return Err(
                        deadline_error("remote read I/O deadline expired").with_late_owners(late)
                    );
                }
                // `progress` flushes queued entries and keeps a failure of
                // that enter on the ring.
                if let Some(error) = call.ring().submit_failure() {
                    return Err(call.fail_after_enter(&error));
                }
                let pending = call.ring().outstanding();
                if pending == 0 {
                    if let Err(error) = call
                        .ring_mut()
                        .progress_with(|done| completion = Some(done))
                    {
                        progress_error = Some(error);
                        break;
                    }
                    if completion.is_some() {
                        break;
                    }
                    let error = self.protocol_error("live read completed without a result");
                    let _ = call.finish();
                    return Err(error);
                }
                if call.ring().polled() {
                    if let Err(error) = call
                        .ring_mut()
                        .progress_with(|done| completion = Some(done))
                    {
                        progress_error = Some(error);
                        break;
                    }
                    if completion.is_some() {
                        break;
                    }
                    std::hint::spin_loop();
                    polled_spins = polled_spins.saturating_add(1);
                    if polled_spins >= POLLED_SPINS {
                        polled_spins = 0;
                        thread::sleep(Duration::from_micros(50));
                    } else {
                        thread::yield_now();
                    }
                    now = Instant::now();
                    continue;
                }
                let remaining = io_deadline.saturating_duration_since(now);
                let waited = call.ring_mut().submit_and_wait_reads(pending, remaining);
                if let Err(other) = waited {
                    if let Some(error) = call.ring().submit_failure() {
                        return Err(call.fail_after_enter(&error));
                    }
                    let outstanding = call.ring().outstanding();
                    let local = self.ring_error(&other, node);
                    if outstanding > 0 {
                        call.quarantine();
                    } else {
                        let _ = call.finish();
                    }
                    return Err(local);
                }
                if let Err(error) = call
                    .ring_mut()
                    .progress_after_enter(|done| completion = Some(done))
                {
                    progress_error = Some(error);
                    break;
                }
                if completion.is_some() {
                    break;
                }
                now = Instant::now();
            }
            if let Some(error) = progress_error {
                if let Some(failure) = call.ring().submit_failure() {
                    return Err(call.fail_after_enter(&failure));
                }
                let outstanding = call.ring().outstanding();
                let local = self.ring_error(&error, resolved.first().map_or(0, |(_, node)| *node));
                if outstanding > 0 {
                    call.quarantine();
                } else {
                    let _ = call.finish();
                }
                return Err(local);
            }
            let Some(completion) = completion else {
                let error = self.protocol_error("live read produced no completion");
                let _ = call.finish();
                return Err(error);
            };
            if completion.id != REQUEST_ID {
                let error = self.protocol_error("unexpected live read completion id");
                let _ = call.finish();
                return Err(error);
            }
            let node = resolved.first().map_or(0, |(_, node)| *node);
            let failed_fd = completion.failed_fd;
            match completion.result {
                Ok(LiveIoResult::Reads(records)) => {
                    if records.len() != unique.len() {
                        let error = self.protocol_error("live read count mismatch");
                        let _ = call.finish();
                        return Err(error);
                    }
                    let mut output = Frames::with_capacity(members.len());
                    for &index in &slots_for_member {
                        output.push(records[index].clone());
                    }
                    let release = call.finish();
                    // Poison or fence wins the handoff race: withhold the
                    // result even though the I/O completed.
                    if self.state.failed.load(Ordering::Acquire)
                        || self.state.stopped.load(Ordering::SeqCst)
                    {
                        return Err(LocalDbError::new("read authority is poisoned or closed"));
                    }
                    release?;
                    return Ok(output);
                }
                Ok(LiveIoResult::Written | LiveIoResult::Flushed) => {
                    let error = self.protocol_error("unexpected live write completion");
                    let _ = call.finish();
                    return Err(error);
                }
                Err(LiveIoError::Timeout) => {
                    let release = call.finish();
                    self.state.note_read_timeout(node);
                    release?;
                    return Err(deadline_error("remote read I/O deadline expired"));
                }
                Err(LiveIoError::Io(error)) => {
                    let mut affected: SmallVec<[(Arc<FileSlot>, usize); 1]> = match failed_fd {
                        Some(fd) => distinct
                            .iter()
                            .filter(|(slot, _)| slot.fd() == fd)
                            .map(|&(slot, node)| (Arc::clone(slot), node))
                            .collect(),
                        None => SmallVec::new(),
                    };
                    if affected.is_empty() {
                        affected.extend(
                            distinct
                                .iter()
                                .map(|&(slot, node)| (Arc::clone(slot), node)),
                        );
                    }
                    let lost = Self::lost_verdict(&affected, &error, io_deadline);
                    let release = call.finish();
                    // The retirement below waits for a control actor.
                    drop(distinct);
                    drop(resolved);
                    drop(warm);
                    release?;
                    if lost {
                        if controller_losses >= MAX_CONTROLLER_LOSSES {
                            return Err(LocalDbError::with_kind(
                                io::ErrorKind::ConnectionAborted,
                                "live read lost its controller again within one request",
                            ));
                        }
                        self.retire_files(&affected, true, deadline)?;
                        controller_losses += 1;
                        continue;
                    }
                    // As in single-node, a device error or short read on a
                    // live controller fails only this read. The failed file is
                    // retired so that the next read opens it again; a failed
                    // retirement does not replace the device error.
                    self.state
                        .note_read_error(affected.first().map_or(0, |(_, node)| *node));
                    let _ = self.retire_files(&affected, false, deadline);
                    return Err(LocalDbError::with_kind(error.kind(), error.to_string()));
                }
                Err(other) => {
                    let error = self.ring_error(&other, node);
                    let _ = call.finish();
                    return Err(error);
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn live_archive_for_test(
        &self,
        epoch: u64,
    ) -> Option<crate::distributed::tcp::ClientLiveArchive> {
        let client = self.clients.first()?.lock();
        client.live_archive(epoch).cloned()
    }

    /// Make the next resolve skip the snapshot and get `kind` from the owner
    /// control actor.
    #[cfg(test)]
    pub(super) fn arm_resolve_error_for_test(&self, node: usize, kind: io::ErrorKind) {
        self.owners[node]
            .send(
                ControlCommand::FailNextResolve { kind },
                Instant::now() + Duration::from_secs(10),
            )
            .expect("read control actor takes the test command");
        self.slab.next_resolve_cold.store(true, Ordering::SeqCst);
    }

    /// Fill the mailbox of `node`'s stalled control actor: it holds one command
    /// waiting for the client lock and takes no more.
    #[cfg(test)]
    pub(super) fn fill_mailbox_for_test(&self, node: usize) {
        let owner = &self.owners[node];
        let far = Instant::now() + Duration::from_secs(10);
        owner
            .send(ControlCommand::Noop, far)
            .expect("read control actor takes the test command");
        while !owner.mailbox.state.lock().queue.is_empty() {
            assert!(Instant::now() < far, "the actor takes the command");
            thread::yield_now();
        }
        while owner.send(ControlCommand::Noop, Instant::now()).is_ok() {}
    }

    /// Make the next blocked answer of an owner meet a wake before it waits.
    #[cfg(test)]
    pub(super) fn wake_before_next_blocked_wait_for_test(&self) {
        self.slab
            .wake_before_blocked_wait
            .store(true, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(super) fn slept_blocked_waits_for_test(&self) -> usize {
        self.slab.slept_blocked_waits.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn wake_generation_for_test(&self, node: usize) -> u64 {
        self.owners[node].wait.generation()
    }

    #[cfg(test)]
    pub(super) fn resolves_sent_for_test(&self) -> usize {
        self.slab.resolves_sent.load(Ordering::Relaxed)
    }

    /// Stall `node`'s control actor while the guard lives.
    #[cfg(test)]
    pub(super) fn stall_control_for_test(
        &self,
        node: usize,
    ) -> parking_lot::MutexGuard<'_, Client> {
        self.clients[node].lock()
    }

    #[cfg(test)]
    pub(super) fn break_control_session_for_test(&self, node: usize) {
        self.clients[node].lock().break_session_for_test();
        self.slab.next_resolve_cold.store(true, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(super) fn control_session_broken_for_test(&self, node: usize) -> bool {
        self.clients[node].lock().is_broken()
    }

    /// Run `hook` on the ring of the next read before it submits.
    #[cfg(test)]
    pub(super) fn arm_next_ring_for_test(&self, hook: impl FnOnce(&mut LiveIo) + Send + 'static) {
        *self.slab.next_ring.lock() = Some(Box::new(hook));
    }

    /// Keep the reaper from progressing the rings it holds while `held`.
    #[cfg(test)]
    pub(super) fn hold_reaper_for_test(&self, held: bool) {
        self.reaper.held.store(held, Ordering::SeqCst);
        let _ = crate::distributed::sys::signal_eventfd(self.reaper.wake.as_raw_fd());
    }

    #[cfg(test)]
    pub(super) fn arm_next_read_eio_exhausted_for_test(&self) {
        self.slab.next_eio_exhausted.store(true, Ordering::SeqCst);
    }

    /// Pause the next submitted read. It reports on the receiver and resumes on
    /// the sender: `true` abandons it to the reaper as timed out.
    #[cfg(test)]
    pub(super) fn pause_next_submitted_read_for_test(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<bool>) {
        let (entered, paused) = mpsc::sync_channel(1);
        let (resume, resumed) = mpsc::sync_channel(1);
        *self.slab.submitted_pause.lock() = Some((entered, resumed));
        (paused, resume)
    }

    /// Most block bytes admitted calls held at once.
    #[cfg(test)]
    pub(super) fn peak_blocks_for_test(&self) -> usize {
        self.peak_blocks.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn stop_polls_for_test(&self) -> usize {
        self.stop_polls.load(Ordering::Acquire)
    }

    /// Parks the next read once it is counted and before it takes a ring.
    #[cfg(test)]
    pub(super) fn pause_next_read_entry(&self) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, parked) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.entry_pause.lock() = Some((entered, released));
        (parked, resume)
    }

    #[cfg(test)]
    pub(super) fn checked_out_rings_for_test(&self) -> usize {
        let slots = self.slab.pool.slots();
        let mut free = Vec::with_capacity(slots);
        while let Some(slot) = self.slab.pool.try_checkout() {
            free.push(slot);
        }
        let held = slots - free.len();
        for slot in free {
            self.slab.pool.release(slot);
        }
        held
    }

    /// Rings of the pools.
    #[cfg(test)]
    pub(super) fn rings_for_test(&self) -> usize {
        self.slab.pool.slots()
    }

    /// Take every ring a read of `owner` may claim, as reads that do not end
    /// would, until the returned guard drops.
    #[cfg(test)]
    pub(super) fn hold_rings_for_test(&self, owner: Option<usize>) -> impl Drop + '_ {
        struct Held<'a>(&'a RingPools, Vec<usize>);
        impl Drop for Held<'_> {
            fn drop(&mut self) {
                for &slot in &self.1 {
                    self.0.release(slot);
                }
            }
        }
        let mut held = Held(&self.slab.pool, Vec::new());
        while let Claim::Ring(slot) = self.slab.pool.checkout(0, owner, Instant::now(), || false) {
            held.1.push(slot);
        }
        held
    }

    /// Whether no read call is in progress.
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    pub(super) fn idle(&self) -> bool {
        self.active_reads.idle()
    }

    #[cfg(test)]
    pub(super) fn rings_created_for_test(&self) -> usize {
        self.slab.created.load(Ordering::Relaxed)
    }

    /// Arm one completion result override on the ring of the next read.
    #[cfg(test)]
    pub(super) fn arm_next_completion_result_for_test(&self, result: i32) {
        self.slab.arm_completion(result);
    }

    /// Arm one `io_uring_enter` errno on the ring of the next read.
    #[cfg(test)]
    pub(super) fn arm_next_enter_result_for_test(&self, errno: i32) {
        self.slab.arm_enter(errno);
    }

    /// Break the pin session, as a timed-out pin request does, and resolve
    /// the next read through the control actor.
    #[cfg(test)]
    pub(super) fn break_pin_session_for_test(&self, node: usize) {
        if let Some(owner) = self.owners.get(node) {
            owner.pins.break_session_for_test();
        }
        self.slab.next_resolve_cold.store(true, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(super) fn lost_pin_sessions_for_test(&self, node: usize) -> u64 {
        self.owners
            .get(node)
            .map_or(0, |owner| owner.pins.lost_sessions())
    }

    /// Make the next read fail as a lost controller on every owner and fail
    /// its ring completion with exhausted EIO, so the direct path must evict
    /// the dead leases, reopen fresh grants and resume the same read.
    #[cfg(test)]
    pub(super) fn force_next_controller_loss_for_test(&self) -> Result<(), LocalDbError> {
        for owner in self.owners.iter() {
            let (reply, responses) = mpsc::sync_channel(1);
            owner
                .send(
                    ControlCommand::ForceControllerLost { reply },
                    Instant::now() + Duration::from_secs(10),
                )
                .map_err(|_| LocalDbError::new("read control actor stopped"))?;
            if responses.recv_timeout(Duration::from_secs(10)).is_err() {
                return Err(LocalDbError::new("read control actor did not answer"));
            }
        }
        self.slab.arm_completion(-libc::EBADF);
        Ok(())
    }

    /// Retire the victim file slots of one archive generation. Waits on the
    /// owner pin retirement wake and retries while a deferred slot drains.
    pub(super) fn evict_retirement_grants(
        &self,
        node: usize,
        generation: u64,
        files: &WalFileOffsets,
    ) -> bool {
        let Some(owner) = self.owners.get(node) else {
            return false;
        };
        let deadline = Instant::now() + self.timeout;
        loop {
            if Instant::now() >= deadline {
                return false;
            }
            let (reply, responses) = mpsc::sync_channel(1);
            let command = ControlCommand::EvictRetirement {
                generation,
                files: files.clone(),
                reply,
            };
            match owner.send(command, deadline) {
                Ok(()) => {}
                Err(_) => return false,
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            match responses.recv_timeout(remaining) {
                Ok(Ok(true)) => return true,
                Ok(Ok(false)) | Ok(Err(_)) => {}
                Err(mpsc::RecvTimeoutError::Timeout)
                | Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return false;
                }
            }
            if Instant::now() >= deadline {
                return false;
            }
            let now = Instant::now();
            let until = deadline.min(now + OWNER_WAKE_SLICE);
            let observed = owner.wait.generation();
            owner.wait.wait_changed(observed, until);
        }
    }

    /// Close every owner control cache and release its idle pins.
    pub(super) fn quiesce(&self) -> Result<(), LocalDbError> {
        let deadline = Instant::now() + self.timeout;
        for owner in self.owners.iter() {
            let (reply, responses) = mpsc::sync_channel(1);
            match owner.send(ControlCommand::Quiesce { reply }, deadline) {
                Ok(()) => {}
                Err(ControlSendError::Closed) => {
                    return Err(LocalDbError::new("read control actor stopped"));
                }
                Err(ControlSendError::TimedOut) => {
                    return Err(LocalDbError::new(
                        "live read grant drain is busy; retry retirement",
                    ));
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(LocalDbError::new(
                    "live read grant drain timed out; retry retirement",
                ));
            }
            match responses.recv_timeout(remaining) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(LocalDbError::new(error.to_string())),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(LocalDbError::new(
                        "live read grant drain timed out; retry retirement",
                    ));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(LocalDbError::new(
                        "live read grant drain lost a control actor",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Stop the pool, wait for active calls, quiesce every owner, then join
    /// the control actors and reaper. Never queue a ring or a command to an
    /// actor that has already exited.
    pub(super) fn stop(&self) -> Result<(), LocalDbError> {
        if self.stop_done.swap(true, Ordering::AcqRel) {
            return if self.stop_failed.load(Ordering::Acquire) {
                Err(LocalDbError::new("live read stop previously failed"))
            } else {
                Ok(())
            };
        }
        self.state.stopped.store(true, Ordering::SeqCst);
        self.slab.pool.close();
        self.state.gate.close();
        let deadline = Instant::now() + self.timeout;
        while !self.active_reads.idle() && Instant::now() < deadline {
            #[cfg(test)]
            self.stop_polls.fetch_add(1, Ordering::Release);
            thread::sleep(Duration::from_micros(100));
        }
        if !self.active_reads.idle() {
            let message = "live read stop timed out with active callers";
            super::super::record_first_failure(
                &self.state.first_failure,
                None,
                None,
                "live_read_stop",
                &message,
            );
            self.stop_failed.store(true, Ordering::Release);
            self.state.poison();
            return Err(LocalDbError::new(message));
        }
        // Drain quarantined rings while the owner actors can still process
        // their deferred retirements.
        self.reaper.stop.store(true, Ordering::SeqCst);
        let _ = crate::distributed::sys::signal_eventfd(self.reaper.wake.as_raw_fd());
        if let Some(handle) = self.reaper_thread.lock().take() {
            let _ = handle.join();
        }
        // One quiesce pass, after the reaper released every file slot. An
        // error is reported after the actors are shut down; it is never
        // retried into a hang.
        let quiesce_error = match self.quiesce() {
            Ok(()) => None,
            Err(error) => {
                if !error.message().contains("control actor stopped") {
                    self.state.poison();
                }
                Some(error)
            }
        };
        let shutdown_deadline = Instant::now() + self.timeout;
        for owner in self.owners.iter() {
            let (reply, responses) = mpsc::sync_channel(1);
            let sent = owner
                .send(ControlCommand::Shutdown { reply }, shutdown_deadline)
                .is_ok();
            if sent {
                let remaining = shutdown_deadline.saturating_duration_since(Instant::now());
                if responses.recv_timeout(remaining).is_err() {
                    owner.mailbox.close();
                }
            } else {
                owner.mailbox.close();
            }
        }
        let mut threads = self.control_threads.lock();
        let mut join_failed = false;
        for handle in threads.drain(..) {
            if handle.join().is_err() {
                join_failed = true;
            }
        }
        drop(threads);
        if join_failed {
            self.stop_failed.store(true, Ordering::Release);
            return Err(LocalDbError::new(
                "live read control actor panicked on stop",
            ));
        }
        if let Some(error) = quiesce_error {
            self.stop_failed.store(true, Ordering::Release);
            return Err(error);
        }
        Ok(())
    }
}

/// Whether an owner asked at `asked` with a deadline of `until` had at least
/// half of `bound` to answer.
fn had_time(asked: Instant, until: Instant, bound: Duration) -> bool {
    until.saturating_duration_since(asked) >= bound / 2
}

/// Control actors of a construction in progress. A failed construction drops
/// this, which stops and joins them.
#[derive(Default)]
struct StartingActors {
    mailboxes: Vec<Arc<Mailbox>>,
    threads: Vec<JoinHandle<()>>,
}

impl Drop for StartingActors {
    fn drop(&mut self) {
        if self.threads.is_empty() {
            return;
        }
        for mailbox in &self.mailboxes {
            mailbox.close();
        }
        for handle in self.threads.drain(..) {
            // A panic of the actor already poisoned the state.
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
pub(super) mod fail_start;

/// Grant and retirement service of one owner control actor.
#[allow(
    clippy::too_many_arguments,
    reason = "the actor owns one owner's cache, client, snapshot and wake handles"
)]
fn run_owner_control(
    mut cache: LiveReadCache,
    client: Arc<Mutex<Client>>,
    epoch: u64,
    authority: Arc<AtomicU64>,
    snapshot: Arc<ArcSwap<GrantSnapshot>>,
    session: Arc<AtomicU64>,
    retire_pending: Arc<AtomicBool>,
    mailbox: Arc<Mailbox>,
    wait: Arc<WaitNotify>,
    connect_timeout_ms: u64,
    state: &State,
) {
    // Resolves handled since the snapshot was last published.
    let mut unpublished = 0;
    loop {
        service_retire(
            &mut cache,
            &client,
            &snapshot,
            &session,
            &retire_pending,
            authority.load(Ordering::Acquire),
            &wait,
        );
        let command = {
            let mut mailbox_state = mailbox.state.lock();
            if let Some(command) = mailbox_state.queue.pop_front() {
                Some(command)
            } else {
                if !mailbox_state.closed && !retire_pending.load(Ordering::SeqCst) {
                    drop(mailbox_state);
                    thread::park();
                }
                None
            }
        };
        let Some(command) = command else {
            if mailbox.state.lock().closed && !retire_pending.load(Ordering::SeqCst) {
                break;
            }
            continue;
        };
        match command {
            ControlCommand::Resolve {
                position,
                deadline,
                reply,
            } => {
                if state.failed.load(Ordering::Acquire) || state.stopped.load(Ordering::Acquire) {
                    let _ = reply.try_send(Err(TcpError::with_kind(
                        io::ErrorKind::Other,
                        "read authority is poisoned or closed",
                    )));
                    continue;
                }
                let mut client_guard = client.lock();
                let mut response = Ok(None);
                // Whether this command freed pins or slots for other readers.
                let mut freed = false;
                for round in 0..MAX_RESOLVE_ROUNDS {
                    let result = cache.resolve_direct(
                        &mut client_guard,
                        epoch,
                        position,
                        deadline,
                        Duration::from_millis(connect_timeout_ms.max(1)),
                    );
                    match result {
                        Ok(Some(slot)) => {
                            response = Ok(Some(slot));
                            break;
                        }
                        Ok(None) => {
                            let mut progressed = cache.finish_pending_retire();
                            if progressed {
                                let _ = cache.release_pins(&mut client_guard);
                            }
                            if cache.release_one_idle_slot(None) {
                                let _ = cache.release_pins(&mut client_guard);
                                progressed = true;
                            }
                            freed |= progressed;
                            if !progressed || round + 1 == MAX_RESOLVE_ROUNDS {
                                response = Ok(None);
                                break;
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            freed |= cache.finish_pending_retire();
                            response = Ok(None);
                            break;
                        }
                        Err(error) => {
                            response = Err(error);
                            break;
                        }
                    }
                }
                // A publication copies every attached file, so a run of queued
                // resolves shares one. The caller takes its slot from the reply.
                unpublished += 1;
                if unpublished >= RESOLVE_PUBLISH_BATCH
                    || client_guard.read_session() != session.load(Ordering::Acquire)
                    || !mailbox.next_is_resolve()
                {
                    publish_snapshot(
                        &cache,
                        &client_guard,
                        authority.load(Ordering::Acquire),
                        &snapshot,
                        &session,
                    );
                    unpublished = 0;
                }
                // A "full" answer that freed nothing wakes nobody: blocked
                // readers would otherwise wake each other and ask without pause.
                if freed || !matches!(response, Ok(None)) {
                    wait.notify_all();
                }
                // Only this thread notifies, so this generation covers all
                // progress up to the answer and none after it.
                let seen = wait.generation();
                drop(client_guard);
                let _ = reply.try_send(response.map(|slot| match slot {
                    Some(slot) => Resolved::Slot(slot),
                    None => Resolved::Full { seen },
                }));
            }
            ControlCommand::EvictRetirement {
                generation,
                files,
                reply,
            } => {
                let mut client_guard = client.lock();
                let result = cache.evict_direct_retirement(&mut client_guard, generation, &files);
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(result);
            }
            ControlCommand::RetireFailed { files, lost, reply } => {
                let mut client_guard = client.lock();
                let result = cache.retire_failed_files(&mut client_guard, &files, lost);
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(result);
            }
            ControlCommand::Quiesce { reply } => {
                let mut client_guard = client.lock();
                let result = cache.shutdown_control(&mut client_guard);
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(result);
            }
            ControlCommand::Shutdown { reply } => {
                let mut client_guard = client.lock();
                let _ = cache.shutdown_control(&mut client_guard);
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(());
                mailbox.close();
                break;
            }
            #[cfg(test)]
            ControlCommand::FailNextResolve { kind } => cache.fail_next_resolve_for_test(kind),
            #[cfg(test)]
            ControlCommand::Noop => drop(client.lock()),
            #[cfg(test)]
            ControlCommand::ForceControllerLost { reply } => {
                let client_guard = client.lock();
                cache.force_controller_lost_for_test();
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(());
            }
        }
    }
}

fn service_retire(
    cache: &mut LiveReadCache,
    client: &Arc<Mutex<Client>>,
    snapshot: &ArcSwap<GrantSnapshot>,
    session: &AtomicU64,
    retire_pending: &AtomicBool,
    authority: u64,
    wait: &WaitNotify,
) {
    if !retire_pending.swap(false, Ordering::SeqCst) {
        return;
    }
    if cache.has_pending_retire() && cache.finish_pending_retire() {
        let mut client_guard = client.lock();
        let _ = cache.release_pins(&mut client_guard);
        publish_snapshot(cache, &client_guard, authority, snapshot, session);
        wait.notify_all();
    }
}

/// Opens the exports and connects the controllers and namespaces that one
/// owner has at open, so that no read pays for them.
fn prefetch_owner(
    state: &State,
    epoch: u64,
    client: &Mutex<Client>,
    cache: &mut LiveReadCache,
) -> Result<(), LocalDbError> {
    let mut client_guard = client.lock();
    if !client_guard.live_nvme_configured() {
        return Ok(());
    }
    let exports = client_guard.open_live_exports(epoch);
    if exports.is_err() {
        state
            .diagnostics
            .live_exports_prefetch_failures
            .fetch_add(1, Ordering::Relaxed);
    }
    // The open shares the map its write session paged; only a lane without it
    // asks the owner.
    if client_guard.has_archive_plan() && client_guard.live_archive(epoch).is_none() {
        client_guard
            .open_live_archive(epoch)
            .map_err(transport_error)?;
    }
    let connect_timeout = Duration::from_millis(cache.connect_timeout_ms());
    if exports.is_ok() {
        cache.prefetch_current_grants(&mut client_guard, epoch, connect_timeout);
    }
    if client_guard.has_archive_plan() {
        cache
            .prefetch_archive_grants(&mut client_guard, epoch, connect_timeout)
            .map_err(transport_error)?;
    }
    if exports.is_ok() {
        state
            .diagnostics
            .live_exports_prefetched
            .fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

fn publish_snapshot(
    cache: &LiveReadCache,
    client: &Client,
    authority: u64,
    snapshot: &ArcSwap<GrantSnapshot>,
    session: &AtomicU64,
) {
    let session_value = client.read_session();
    session.store(session_value, Ordering::Release);
    let entries = cache.direct_snapshot(authority, session_value);
    let mut map = HashMap::with_capacity_and_hasher(entries.len(), PositionHashBuilder);
    for (key, slot) in entries {
        map.insert(key, slot);
    }
    snapshot.store(Arc::new(GrantSnapshot {
        authority,
        session: session_value,
        lost_pins: cache.lost_pins(),
        map,
    }));
}

fn run_reaper(shared: &ReaperShared) {
    let mut jobs: Vec<QuarantineJob> = Vec::new();
    loop {
        {
            let mut queue = shared.queue.lock();
            jobs.extend(queue.drain(..));
        }
        if jobs.is_empty() && shared.stop.load(Ordering::SeqCst) {
            break;
        }
        #[cfg(test)]
        if !jobs.is_empty()
            && shared.held.load(Ordering::SeqCst)
            && !shared.stop.load(Ordering::SeqCst)
        {
            thread::sleep(Duration::from_millis(1));
            continue;
        }
        if jobs.is_empty() {
            let mut pollfd = libc::pollfd {
                fd: shared.wake.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: one initialized pollfd names the reaper's own eventfd;
            // poll retains no pointer after it returns.
            let result = unsafe { libc::poll(&mut pollfd, 1, -1) };
            if result < 0 {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    abort_reaper(shared, &format!("reaper wake poll failed: {error}"));
                }
            }
            if pollfd.revents != 0 {
                let _ = crate::distributed::sys::consume_eventfd(pollfd.fd);
            }
            continue;
        }
        let now = Instant::now();
        let mut timeout_ms = i32::MAX;
        let mut polled = false;
        for job in &jobs {
            if job.ring.io.polled() {
                polled = true;
            }
            let remaining = job.drain_deadline.saturating_duration_since(now);
            if remaining.is_zero() && job.ring.io.outstanding() > 0 {
                abort_reaper(
                    shared,
                    "quarantined read ring did not retire within the drain bound",
                );
            }
            let millis = i32::try_from(remaining.as_millis()).unwrap_or(i32::MAX);
            timeout_ms = timeout_ms.min(millis.max(0));
        }
        if polled {
            timeout_ms = timeout_ms.min(1);
        }
        let mut fds = Vec::with_capacity(jobs.len() + 1);
        fds.push(libc::pollfd {
            fd: shared.wake.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        for job in &jobs {
            if !job.ring.io.polled() {
                fds.push(libc::pollfd {
                    fd: job.ring.io.ring_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                });
            }
        }
        // SAFETY: every pollfd names a live descriptor held by the reaper's
        // eventfd or a job ring owned by this thread; poll retains no pointer.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                abort_reaper(shared, &format!("reaper poll failed: {error}"));
            }
        }
        if fds.first().is_some_and(|entry| entry.revents != 0) {
            let _ = crate::distributed::sys::consume_eventfd(fds[0].fd);
        }
        let mut keep = Vec::with_capacity(jobs.len());
        for mut job in jobs.drain(..) {
            let progress = job.ring.io.progress();
            match progress {
                Ok(_) => {
                    if job.ring.io.outstanding() == 0 {
                        finish_job(shared, job);
                        continue;
                    }
                }
                Err(error) if job.ring.io.outstanding() == 0 => {
                    super::super::record_first_failure(
                        &shared.state.first_failure,
                        None,
                        None,
                        "live_read_reaper",
                        &error,
                    );
                    finish_job(shared, job);
                    continue;
                }
                Err(_) => {}
            }
            // With only entries the kernel never took left, no completion can
            // arrive: drop them now instead of keeping them to the drain bound.
            if job.ring.io.abandon_unsubmitted() {
                finish_job(shared, job);
                continue;
            }
            if Instant::now() >= job.drain_deadline && job.ring.io.outstanding() > 0 {
                abort_reaper(
                    shared,
                    "quarantined read ring did not retire within the drain bound",
                );
            }
            keep.push(job);
        }
        jobs = keep;
    }
}

fn finish_job(shared: &ReaperShared, mut job: QuarantineJob) {
    if job.ring.io.outstanding() != 0 {
        abort_reaper(shared, "reaper released a ring with outstanding operations");
    }
    while let Some((slot, node)) = job.files.pop() {
        match slot.release() {
            Ok(true) => {
                if let Some(owner) = shared.owners.get(node) {
                    owner.mark_retire_pending();
                }
            }
            Ok(false) => {}
            Err(()) => {
                let message = "file slot active reference underflow";
                super::super::record_first_failure(
                    &shared.state.first_failure,
                    None,
                    None,
                    "read_credit",
                    &message,
                );
                shared.state.poison();
            }
        }
    }
    drop(job.bytes);
    job.ring.record_stats(shared.slab.counters(job.slot));
    if job.ring.io.fatal() {
        shared.slab.discard(job.slot, job.ring);
    } else {
        shared.slab.put(job.slot, job.ring);
    }
}

#[cfg(test)]
mod tests;

fn abort_reaper(shared: &ReaperShared, message: &str) {
    super::super::record_first_failure(
        &shared.state.first_failure,
        None,
        None,
        "live_read_reaper",
        &message,
    );
    eprintln!("live read reaper: {message}");
    std::process::abort();
}
