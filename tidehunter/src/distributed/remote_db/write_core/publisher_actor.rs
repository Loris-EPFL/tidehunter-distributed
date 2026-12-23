//! Publication: harvesters publish their own frames and one off-path tracker
//! thread advances the global state.
//!
//! A harvested frame validates its receipts, checks the range barrier, claims
//! each sequence (`Durable -> Inserting`), inserts its index rows and releases
//! the slot (`Inserting -> Published`) with the caller outcome. Writes of one
//! key may apply in any order: the index keeps the greatest version live. The tracker scans the resolved prefix
//! and advances the contiguous prefix, floor, durable cut and checkpoint state;
//! callers observe the result through [`PublishedFloor`](super::floor::PublishedFloor),
//! and cold paths (checkpoint capture, relocation freeze, trim, callback
//! starts, the published frontier, metadata bytes, failure and stop) send a
//! control request to the tracker.
//!
//! Channels (owner: this module):
//!
//! | channel | producer → consumer | capacity | full policy |
//! |---|---|---|---|
//! | `control` | cold callers and harvester wakes → tracker | `CONTROL_CAPACITY` | the caller waits with its deadline (`send_control`); `Wake` is coalescing |
//!
//! Waiting: the tracker parks on `control`: first for the linger window, then
//! indefinitely (`wait_control`). No caller waits on the tracker for its own
//! write, so it does not spin.
//!
//! Shutdown: `ControlMsg::Stop` waits a bounded time for in-flight harvesters,
//! crosses the resolved prefix once, fails the floor so a leftover waiter
//! cannot hang, replies and exits; the owner joins the thread.
//!
//! Failure: `WriteCore::fail` publishes the fail-stop state with
//! `begin_failure` (atomic only, on the calling thread) and then asks this
//! thread to run `finish_failure`, the only other writer of slot outcomes. Any
//! thread that fails a publication runs the same sequence itself after
//! releasing its slot guard, so no two threads ever install outcomes for the
//! same slot.
//!
//! Crash consistency: publication writes no disk bytes. The state this thread
//! owns is rebuilt by WAL replay after a crash, and the ordered on-disk events
//! of a batch (the owner frame, then the coordinator checkpoint) are unchanged.
//! Because the watermark store follows `advance_applied`, a caller cannot
//! observe a covering watermark before the index cut that covers it, so a stored
//! region can never cover a batch whose index row was not installed.

use super::super::stream_positions;
use super::super::{
    AuthorityManifest, CompleteBatch, DurableBatch, LocalDbError, Mutation, MutationVersion,
    RemoteDatabaseConfig, StreamPosition, WriteTimelineStage,
};
use super::completion::Harvested;
use super::core::{PendingExtent, PublisherState, WriteCore};
use super::floor::PublishedFloor;
use super::range::{Deferred, RangeGate, overflow_error};
use super::sequencer::{Resolution, SlotData, SlotPublication};
use crate::distributed::native_publication;
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounters;
use crate::distributed::remote_db::concurrent::WriteGrant;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use crate::lock_metrics::ShardedCounter;
use arc_swap::ArcSwap;
use smallvec::SmallVec;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tidehunter_sync_core::CacheLine;

/// Control requests the actor keeps queued. A full inbox means the actor is
/// behind a burst; the producer waits with its own deadline instead of growing
/// this queue.
const CONTROL_CAPACITY: usize = 64;
/// The tracker's park state, published in an atomic so a harvester can wake a
/// tracker that is parked indefinitely exactly once. `LINGERING`: the tracker
/// is running or in a timed linger park, where a publish is caught by the
/// linger timeout or the backlog/cold wakes. `PARKED_INDEFINITELY`: the tracker
/// blocked on `recv()` after a linger window with no new publication.
const PARK_STATE_LINGERING: usize = 0;
const PARK_STATE_INDEFINITELY: usize = 1;

/// `(partition, fencing generation) → adopted callback start`.
type CallbackStartSet = BTreeMap<(u32, u64), u64>;

/// The merge step's answer: `None` when the proposal changes nothing.
type PreparedStarts = Result<Option<(AuthorityManifest, CallbackStartSet)>, LocalDbError>;

/// A cold fencing snapshot the tracker stores for harvester admission under
/// parallel publication. Harvesters load it lock-free (ArcSwap) and run the
/// same [`stream_positions::admit_stream`] check the publication pass runs;
/// the tracker swaps it on fence/trim changes. It is stale only between those
/// cold changes (design §7), so the stream bound is approximate while the
/// retained-generation fencing check is exact.
pub(in crate::distributed::remote_db) struct FencingSnapshot {
    pub retained_epochs: Vec<Vec<u64>>,
    pub positions: BTreeMap<(u32, u64), StreamPosition>,
}

/// One harvested frame handed to [`PublisherHandle::publish_one`] on the
/// harvesting thread under parallel publication. The receipts move: the
/// harvester owns the frame until publication consumes it.
pub(in crate::distributed::remote_db) struct HarvestContext {
    /// The owner that harvested the frame.
    pub owner: u32,
    /// The frame's receipts, `(sequence, receipt)`, in allocation order.
    pub receipts: Harvested,
}

/// What [`PublisherHandle::publish_one`] did with one frame. The caller's
/// acknowledgement is the sequencer slot outcome, which `publish_one`
/// installs; this is a success signal for the harvester's own bookkeeping,
/// never a second reply.
pub(crate) enum PublishOutcome {
    /// Every receipt published or held for its range or caller; the
    /// acknowledgements settle as each sequence publishes.
    Published,
    /// The authority failed or the publisher is gone; every unresolved outcome
    /// is already installed unknown by the failure path.
    Discarded,
}

/// One consistent view of the checkpoint-visible state (cold paths only).
pub(in crate::distributed::remote_db) struct CaptureView {
    pub(in crate::distributed::remote_db) positions: BTreeMap<(u32, u64), StreamPosition>,
    pub(in crate::distributed::remote_db) callback_starts: BTreeMap<(u32, u64), u64>,
    pub(in crate::distributed::remote_db) manifest: AuthorityManifest,
    pub(in crate::distributed::remote_db) retained_epochs: Vec<Vec<u64>>,
    /// The published prefix the view names: every batch below it is published,
    /// and every position in the view covers it.
    pub(in crate::distributed::remote_db) published_next: u64,
}

pub(in crate::distributed::remote_db) enum ControlMsg {
    /// Coalescing wake: a producer enqueued something. The actor drains every
    /// inbox after it receives one, so a coalesced token loses no work.
    Wake,
    Capture {
        reply: mpsc::SyncSender<CaptureView>,
    },
    Frontier {
        reply: mpsc::SyncSender<Option<MutationVersion>>,
    },
    /// The exclusive published prefix, for a test that compares it with the
    /// floor (a scalar, so it does not clone the capture view).
    #[cfg(test)]
    PublishedNext { reply: mpsc::SyncSender<u64> },
    /// The manifest alone, for the offline trim maintenance at open.
    Manifest {
        reply: mpsc::SyncSender<AuthorityManifest>,
    },
    /// Step one of the three-step callback-start adoption: merge and hand the
    /// manifest back for the caller to persist. No state changes.
    PrepareCallbackStarts {
        proposed: CallbackStartSet,
        reply: mpsc::SyncSender<PreparedStarts>,
    },
    /// Step three: install a merged set whose manifest is already durable.
    InstallCallbackStarts {
        merged: CallbackStartSet,
        /// Boxed: the manifest is the largest payload this inbox carries, and
        /// the control message is also an error type (`send_control`).
        manifest: Box<AuthorityManifest>,
        reply: mpsc::SyncSender<Result<(), LocalDbError>>,
    },
    /// Offline trim commit: exclude the generation, name it in `trim_pending`
    /// and return the manifest to persist.
    TrimCommit {
        generation: u64,
        reply: mpsc::SyncSender<Result<AuthorityManifest, LocalDbError>>,
    },
    /// Clear a persisted trim intent and return the manifest to persist.
    ClearTrimIntent {
        generation: u64,
        reply: mpsc::SyncSender<Result<AuthorityManifest, LocalDbError>>,
    },
    /// Run `finish_failure` here, so one thread installs slot outcomes.
    Fail { reply: mpsc::SyncSender<()> },
    /// Drain, publish the residue, fail the floor, reply, exit.
    Stop { reply: mpsc::SyncSender<()> },
    /// Test-only observation or state edit, serialised like any other request.
    #[cfg(test)]
    Inspect {
        apply: Box<dyn FnOnce(&mut PublisherState) + Send>,
        reply: mpsc::SyncSender<()>,
    },
}

/// What one publication returned to the owner worker.
pub(crate) enum Offered {
    /// Every receipt published or held for its range or caller; the
    /// acknowledgements settle as each sequence publishes.
    Accepted,
    /// The authority failed or the publisher is gone: every unresolved outcome
    /// is already installed unknown by the failure path.
    Discarded,
}

/// Shared between the owner (`WriteCore`), the owner workers and the tracker
/// thread.
///
/// Lock order at the types: a harvester takes only leaf locks (the sequencer
/// slot guard and the row shards). The publication state belongs to the tracker
/// thread alone, so it has no lock. The tracker takes no `Client` mutex and no
/// owner-queue or flight lock; it wakes a worker through a channel `try_send`
/// plus `unpark`, never through the worker's `Client`.
pub(in crate::distributed::remote_db) struct PublisherShared {
    pub(super) floor: Arc<PublishedFloor>,
    pub(super) range: Arc<RangeGate>,
    /// The cold fencing snapshot harvesters admit against. The tracker swaps
    /// it on fence/trim changes; harvesters load it lock-free.
    epochs: ArcSwap<FencingSnapshot>,
    counters: Option<Arc<LiveNvmeCounters>>,
    /// Set by the owner before it sends `Stop`: the actor exits at its next
    /// loop turn even if the stop message is lost to a full inbox, so the join
    /// in `stop_and_join` always terminates.
    shut: AtomicBool,
    /// A failure that still needs `finish_failure` on the actor. Sticky until
    /// serviced, so a caller whose `Fail` request could not be enqueued loses
    /// nothing: the actor checks it between passes and installs the outcomes
    /// itself. Never serviced by any other thread.
    fail_requested: AtomicBool,
    /// Set on every way out of the actor's `run`, including a panic. A caller
    /// may install outcomes locally only after observing this: a request
    /// timeout is not evidence that the publisher is gone.
    exited: AtomicBool,
    /// Harvesters currently inside [`PublisherHandle::publish_one`],
    /// RAII-counted (inc before any claim, dec on every exit path, errors
    /// included). `drain_and_stop`'s bounded quiescence wait observes zero
    /// before it fails the floor. Each harvester writes its own thread's
    /// shard only, so a zero sum means every shard was read as zero.
    harvesters_in_flight: ShardedCounter,
    /// Handoffs from the grant until the owning caller installed its batch's
    /// outcome (or gave the handoff up). `drain_and_stop` waits for this and
    /// `harvesters_in_flight`, so a caller inside its insert is never missed.
    handoff_in_flight: CacheLine<AtomicUsize>,
    /// Published generations the tracker's cursor has crossed, written by
    /// `advance_cursor` only. The backlog is `published_seq` minus this. The
    /// coalescing wake fires only when the backlog reaches `cursor_wake_k`,
    /// so a single harvester at low concurrency does not pay a tracker pass
    /// per frame. Advisory only — liveness comes from the write path's
    /// ring-occupancy pre-wake, the cold-consumer wakes (control messages)
    /// and the drain/Stop crossings.
    crossed: CacheLine<AtomicU64>,
    /// The backlog that wakes the tracker: capacity/4, at least 1.
    cursor_wake_k: usize,
    /// Parallel publication only: the tracker's park state
    /// (`PARK_STATE_LINGERING` / `PARK_STATE_INDEFINITELY`). A harvester CAS-es
    /// it from INDEFINITELY to LINGERING to wake a parked tracker once. SeqCst:
    /// the tracker stores PARKED_INDEFINITELY before its final published_seq
    /// load and the harvester increments published_seq before its CAS load, so a publish
    /// landing after the tracker decided to park always observes
    /// PARKED_INDEFINITELY (Dekker store-then-load under one total order;
    /// Rustonomicon, happens-before).
    park_state: CacheLine<AtomicUsize>,
    /// Parallel publication only: the linger window. After a pass that left the
    /// backlog empty the tracker parks with this timeout before committing to
    /// an indefinite park, bounding floor/cut/checkpoint staleness on an idle
    /// database. Zero parks immediately (the pre-linger behaviour).
    linger: Duration,
    /// Parallel publication only: a monotonically increasing count of the
    /// batches the harvesters have published. Each harvester bumps it with
    /// SeqCst after its `Published` transition, so it never decreases when a
    /// pass crosses the batches.
    published_seq: CacheLine<AtomicU64>,
    /// Parallel publication only: the `published_seq` value the tracker read
    /// just before its last pass started. The linger park wakes only while
    /// `published_seq` differs from this. A monotonic counter cannot absorb a
    /// publish that lands mid-pass the way a backlog snapshot can, and a hole
    /// no pass can cross stops the spinning once a pass re-baselines this to
    /// the current value. Written by the tracker thread before each pass;
    /// SeqCst pairs with the harvesters' increments (Rustonomicon,
    /// happens-before).
    seq_at_pass_start: CacheLine<AtomicU64>,
    /// Parallel publication only: the number of cold consumers currently
    /// waiting on publication state (published floor, settled charges,
    /// durable cut, checkpoint capture, shutdown drain). A harvester that
    /// publishes while this is nonzero wakes the tracker immediately instead
    /// of waiting for the backlog threshold. [`ColdWaiterGuard`] increments
    /// it SeqCst before the consumer's first check and decrements it on
    /// exit; the SeqCst increment pairs with the harvester's Acquire load so
    /// a publish that completes after the increment always observes the
    /// waiter (Rustonomicon, happens-before), and the guard's entry wake
    /// covers the mirror-image ordering.
    cold_waiters: AtomicUsize,
    /// Clone of the handle's control sender, so consumers outside
    /// `PublisherHandle` (durable-cut waits) can wake the tracker. The wake
    /// is coalescing: `Full` means a request is already pending.
    control_wake: mpsc::SyncSender<ControlMsg>,
}

/// RAII registration of a cold waiter of publication state. The consumer
/// creates the guard before its first check: the increment makes every
/// harvester that publishes afterwards wake the tracker immediately, and the
/// entry wake covers consumers whose target published before they registered.
/// Dropping the guard deregisters. Waiting consumers that park in slices should
/// also re-wake the tracker on each slice timeout: a coalescing wake can be
/// dropped (the control channel is already full) and its pass can run before
/// the consumer's own frame reaches `Published`.
pub(in crate::distributed::remote_db) struct ColdWaiterGuard<'a> {
    shared: Option<&'a PublisherShared>,
}

impl<'a> ColdWaiterGuard<'a> {
    pub(in crate::distributed::remote_db) fn new(shared: &'a PublisherShared) -> Self {
        // SeqCst pairs with the harvester's Acquire load of `cold_waiters`: a
        // publish that completes after this increment always observes the
        // waiter (Rustonomicon, happens-before).
        shared.cold_waiters.fetch_add(1, Ordering::SeqCst);
        shared.wake_tracker();
        Self {
            shared: Some(shared),
        }
    }

    /// Registers when a publisher is attached (`Some`); a no-op otherwise.
    pub(in crate::distributed::remote_db) fn option(shared: Option<&'a PublisherShared>) -> Self {
        match shared {
            Some(publisher) => Self::new(publisher),
            None => Self { shared: None },
        }
    }
}

impl Drop for ColdWaiterGuard<'_> {
    fn drop(&mut self) {
        if let Some(shared) = self.shared {
            // Release pairs with the harvester's Acquire load; a stale nonzero
            // read only costs one extra coalesced wake.
            shared.cold_waiters.fetch_sub(1, Ordering::Release);
        }
    }
}

impl PublisherShared {
    /// Wakes the tracker for a cold consumer outside `PublisherHandle`
    /// (durable-cut waits).
    pub(in crate::distributed::remote_db) fn wake_tracker(&self) {
        let _ = self.control_wake.try_send(ControlMsg::Wake);
    }
}

struct Running {
    join: JoinHandle<()>,
}

/// Marks the actor as exited, on the normal return and on unwinding out of
/// `run`. Declared in `run`, so it drops before the channels do: a caller that
/// sees the channel disconnect also sees `exited`.
struct ExitGuard(Arc<PublisherShared>);

impl Drop for ExitGuard {
    fn drop(&mut self) {
        // Release confirms the exit to a caller that may install outcomes
        // locally.
        self.0.exited.store(true, Ordering::Release);
    }
}

/// RAII decrement of one quiescence count. Declared
/// inside [`PublisherHandle::publish_one`], so every exit path — early
/// returns and errors included — returns the count exactly once.
struct HarvestGuard<'a>(&'a AtomicUsize);

/// RAII return of one `harvesters_in_flight` entry, on the thread that made it.
struct HarvesterGuard<'a>(&'a ShardedCounter);

impl Drop for HarvesterGuard<'_> {
    fn drop(&mut self) {
        // Release: pairs with the Acquire sum in `drain_and_stop`, so a zero
        // read orders after this harvester's last slot touch and handoff.
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl Drop for HarvestGuard<'_> {
    fn drop(&mut self) {
        // Release: the bounded quiescence wait in `drain_and_stop` loads
        // Acquire, so observing zero orders after this harvester's last
        // slot touch (rustguides #ed2df6, The Rustonomicon: atomic
        // ordering hand-offs).
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// The publications that are timed: every 64th sequence, the stride of the row
/// shards' hold samples.
const PUBLISH_SAMPLE_STRIDE: u64 = 64;

/// Records one sampled publication's wall time on every exit path, as the
/// actor's busy sample records one pass. Evidence only.
struct PublishOneTimer<'a> {
    started: Instant,
    counters: &'a LiveNvmeCounters,
}

impl<'a> PublishOneTimer<'a> {
    fn new(counters: &'a LiveNvmeCounters) -> Self {
        Self {
            started: Instant::now(),
            counters,
        }
    }
}

impl Drop for PublishOneTimer<'_> {
    fn drop(&mut self) {
        self.counters
            .record_publish_one(super::super::elapsed(self.started));
    }
}

/// Fail-stops the database if the applying thread unwinds or leaves an error
/// path before the batch reaches terminal completion. Always dropped outside
/// `slot.data`: `finish_failure` locks every live slot.
pub(super) struct ApplyGuard<'a> {
    core: &'a WriteCore,
    sequence: u64,
    armed: bool,
}

impl<'a> ApplyGuard<'a> {
    pub(super) fn new(core: &'a WriteCore, sequence: u64) -> Self {
        Self {
            core,
            sequence,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }

    fn fail(mut self, cause: &LocalDbError) {
        self.armed = false;
        self.core.begin_failure(cause);
        self.core.finish_failure();
    }
}

impl Drop for ApplyGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let version = BatchVersion {
            epoch: self.core.epoch,
            sequence: self.sequence,
        };
        let error = LocalDbError::unknown(version, "publication apply panicked");
        self.core.begin_failure(&error);
        self.core.finish_failure();
    }
}

enum CallerWaitStep {
    /// Drop the slot lock to run a test hook.
    #[cfg(test)]
    Wait,
    Outcome(Result<BatchVersion, LocalDbError>),
    /// The handoff is consumed and the slot claimed for this caller.
    Apply,
    Failed(LocalDbError),
}

/// The admission charges of the versions one pass made terminal, copied under
/// their slot guards and returned in one release when dropped. It owns only
/// local values and a reference to the core, so slot reuse cannot change them.
/// Drop it outside every slot lock.
pub(super) struct ChargeToken<'a> {
    core: &'a WriteCore,
    charge: WriteGrant,
}

impl<'a> ChargeToken<'a> {
    pub(super) fn new(core: &'a WriteCore) -> Self {
        Self {
            core,
            charge: WriteGrant::default(),
        }
    }

    /// Adds one version's charge. A charge of another owner returns the held
    /// ones first, so call it outside every slot lock.
    pub(super) fn add(&mut self, more: WriteGrant) {
        if let Some(owner) = more.owner
            && !self.charge.add_owner(owner)
        {
            self.release();
            self.charge.owner = Some(owner);
        }
        self.charge.requests += more.requests;
        self.charge.bytes += more.bytes;
        self.charge.slots += more.slots;
    }

    fn release(&mut self) {
        let charge = std::mem::take(&mut self.charge);
        if charge.is_empty() {
            return;
        }
        #[cfg(test)]
        if let Some(owner) = charge.owner {
            self.core
                .test_hooks
                .lock()
                .terminal_returns
                .push((owner.owner, owner.batches));
        }
        // Outside every slot lock, so a fail-stop here cannot deadlock.
        if let Err(error) = self.core.admission.release(&charge) {
            self.core.begin_failure(&error);
            self.core.finish_failure();
        }
    }
}

impl Drop for ChargeToken<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

/// Whether a test holds the publication of `sequence` back.
fn publication_held(core: &WriteCore, sequence: u64) -> bool {
    #[cfg(test)]
    {
        let hooks = core.test_hooks.lock();
        hooks.hold_publication == Some(sequence)
            || hooks
                .hold_publication_above
                .is_some_and(|floor| sequence > floor)
    }
    #[cfg(not(test))]
    {
        let _ = (core, sequence);
        false
    }
}

fn outcome_from_slot(data: &SlotData, version: BatchVersion) -> Result<BatchVersion, LocalDbError> {
    match &data.outcome {
        Some(Ok(version)) => Ok(*version),
        Some(Err(error)) => Err(super::write::copy_error(error)),
        None => Err(LocalDbError::unknown(
            version,
            "write outcome is not installed",
        )),
    }
}

/// What the actor's wait returned.
enum ControlWait {
    /// A control message, or the synthetic wake of a publication that landed
    /// while the actor committed to its park.
    Message(ControlMsg),
    /// Every control sender dropped.
    Closed,
}

/// What the actor thread takes at spawn. A harvester may publish before the
/// thread starts: publication reads none of this.
struct PendingActor {
    inbox: mpsc::Receiver<ControlMsg>,
    state: PublisherState,
}

/// The owner's side of the actor. The put path harvests its own frame
/// (`publish_one`); the remaining methods are cold-path control or observation.
pub(in crate::distributed::remote_db) struct PublisherHandle {
    control: mpsc::SyncSender<ControlMsg>,
    pub(in crate::distributed::remote_db) shared: Arc<PublisherShared>,
    /// Deadline of a blocking control request, of the final flush and of the
    /// shutdown drain.
    timeout: Duration,
    /// Set once the actor is joined: a later request fails and its caller runs
    /// the local path, which is correct because no publisher exists then.
    stopped: AtomicBool,
    /// The actor's join handle until [`Self::stop_and_join`] takes it.
    running: std::sync::Mutex<Option<Running>>,
    /// The actor's channels until [`Self::spawn`] hands them to the thread.
    pending_actor: std::sync::Mutex<Option<PendingActor>>,
}

impl PublisherHandle {
    /// Creates the channels and the shared floor, and moves the recovered
    /// state to the pending actor; the thread starts in [`Self::spawn`],
    /// which needs the finished `Arc<WriteCore>` for its weak reference.
    pub(in crate::distributed::remote_db) fn new(
        config: &RemoteDatabaseConfig,
        counters: Option<Arc<LiveNvmeCounters>>,
        floor: Arc<PublishedFloor>,
        range: Arc<RangeGate>,
        state: PublisherState,
    ) -> Self {
        let timeout = config.timeout;
        // The tracker wakes on backlog, not per frame: a quarter of
        // `max_pending_batches` published generations uncrossed, at least one.
        let wake_k = (config.max_pending_batches / 4).max(1);
        let (control, inbox) = mpsc::sync_channel(CONTROL_CAPACITY);
        // The cold fencing snapshot starts from the recovered state; the
        // tracker swaps it on fence/trim changes.
        let epochs = ArcSwap::from(Arc::new(FencingSnapshot {
            retained_epochs: state.retained_epochs.clone(),
            positions: state.positions.clone(),
        }));
        let shared = Arc::new(PublisherShared {
            floor,
            range,
            epochs,
            counters,
            shut: AtomicBool::new(false),
            fail_requested: AtomicBool::new(false),
            exited: AtomicBool::new(false),
            harvesters_in_flight: ShardedCounter::new(),
            handoff_in_flight: CacheLine(AtomicUsize::new(0)),
            crossed: CacheLine(AtomicU64::new(0)),
            cursor_wake_k: wake_k,
            park_state: CacheLine(AtomicUsize::new(PARK_STATE_LINGERING)),
            linger: Duration::from_micros(config.tracker_linger_us),
            published_seq: CacheLine(AtomicU64::new(0)),
            seq_at_pass_start: CacheLine(AtomicU64::new(0)),
            cold_waiters: AtomicUsize::new(0),
            control_wake: control.clone(),
        });
        let pending = PendingActor { inbox, state };
        Self {
            control,
            shared,
            timeout,
            stopped: AtomicBool::new(false),
            running: std::sync::Mutex::new(None),
            pending_actor: std::sync::Mutex::new(Some(pending)),
        }
    }

    #[cfg(test)]
    pub(super) fn handoffs_in_flight(&self) -> usize {
        self.shared.handoff_in_flight.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn harvesters_in_flight(&self) -> usize {
        self.shared.harvesters_in_flight.load(Ordering::Acquire) as usize
    }

    /// Test-only: publishes one sequence on the calling thread, as
    /// `publish_one` does; also a duplicate or racing dispatch.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn redispatch(
        &self,
        core: &WriteCore,
        sequence: u64,
    ) -> Result<bool, LocalDbError> {
        self.publish_sequence(core, sequence, false, &mut ChargeToken::new(core))
    }

    /// Publishes one harvested frame on the calling thread (parallel mode):
    /// the design's harvester, steps 1-9 per sequence. Each receipt is
    /// validated (Ready->Durable), fencing admission runs against the cold
    /// ArcSwap snapshot, a bounded CAS claims the generation
    /// (Durable->Inserting), the row inserts, a second CAS releases it
    /// (Inserting->Published), and the outcome installs and wakes under the
    /// slot guard. Each sequence publishes exactly once: the claim CAS has one
    /// winner and the losers do nothing.
    ///
    /// Lock order: the caller may hold its `Client` mutex and the sealer
    /// token; this takes only leaf locks — the sequencer slot guard and the row
    /// shards — and never the owner `Client`. The off-path tracker advances the
    /// global prefix, floor and cut on its own
    /// thread.
    pub(in crate::distributed::remote_db) fn publish_one(
        &self,
        core: &WriteCore,
        ctx: HarvestContext,
    ) -> PublishOutcome {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.publish_one_inner(core, ctx)
        }));
        match result {
            Ok(outcome) => outcome,
            Err(_) => {
                let error = LocalDbError::new(
                    "publication callback panicked; unresolved write outcomes require recovery",
                );
                core.begin_failure(&error);
                core.finish_failure();
                PublishOutcome::Discarded
            }
        }
    }

    fn publish_one_inner(&self, core: &WriteCore, ctx: HarvestContext) -> PublishOutcome {
        // RAII in-flight count: inc before any claim, dec on every exit
        // path (early returns and errors included), so `drain_and_stop`'s
        // bounded quiescence wait never observes zero mid-publish.
        // Relaxed: the counter is quiescence evidence; the guard's Release
        // decrement pairs with the tracker's Acquire wait.
        self.shared
            .harvesters_in_flight
            .fetch_add(1, Ordering::Relaxed);
        let _in_flight = HarvesterGuard(&self.shared.harvesters_in_flight);
        if self.stopped() || self.exited() || self.shared.fail_requested.load(Ordering::Acquire) {
            return PublishOutcome::Discarded;
        }
        if core.ensure_healthy().is_err() {
            return PublishOutcome::Discarded;
        }
        let HarvestContext {
            owner, receipts, ..
        } = ctx;
        if !core.partition_indexes.contains_key(&owner) {
            let error = LocalDbError::new("receipt names an unregistered owner");
            core.begin_failure(&error);
            core.finish_failure();
            return PublishOutcome::Discarded;
        }
        let mut worker_applied = false;
        // The frame's terminal charges return together.
        let mut returns = ChargeToken::new(core);
        for (sequence, durable) in receipts {
            match self.publish_receipt(core, owner, sequence, durable, &mut returns) {
                Ok(applied) => worker_applied |= applied,
                Err(error) => {
                    core.begin_failure(&error);
                    core.finish_failure();
                    return PublishOutcome::Discarded;
                }
            }
        }
        if worker_applied && let Some(counters) = &self.shared.counters {
            counters.record_inline_install();
        }
        PublishOutcome::Published
    }

    /// Accepts one receipt of `owner`'s frame and publishes its batch. While no
    /// range drop is unresolved, the receipt check and the claim share one slot
    /// hold. `Ok` as in [`Self::publish_sequence`].
    fn publish_receipt(
        &self,
        core: &WriteCore,
        owner: u32,
        sequence: u64,
        durable: DurableBatch,
        returns: &mut ChargeToken<'_>,
    ) -> Result<bool, LocalDbError> {
        let receipt = durable.appended();
        let version = receipt.version();
        if version
            != (BatchVersion {
                epoch: core.epoch,
                sequence,
            })
            || receipt.address().partition != owner
            || sequence >= core.sequencer.next()
            || sequence < core.sequencer.reuse_next()
        {
            return Err(LocalDbError::unknown(
                version,
                "receipt outside active admission window",
            ));
        }
        let slot = core.sequencer.slot(sequence);
        // Read before the claim: a range drop below `sequence` raised its flag
        // before `sequence` was drawn. Behind a range, the barrier decides
        // after the receipt is in the slot, so the tracker finds it there.
        if self.shared.range.sequence().is_some() || publication_held(core, sequence) {
            self.accept_receipt(core, sequence, durable, &mut slot.data.lock())?;
            return self.publish_sequence(core, sequence, false, returns);
        }
        // Declared before the slot lock: see `claim_payload`.
        let mut apply_guard = None;
        let payload = {
            let mut data = slot.data.lock();
            self.accept_receipt(core, sequence, durable, &mut data)?;
            self.claim_or_hand_off(core, sequence, &mut data, &mut apply_guard)
        };
        self.apply_payload(core, sequence, payload?, apply_guard, returns)
    }

    /// Stores a receipt in its generation's slot: the slot identity must match,
    /// then Ready->Durable and the receipt is stored for the insert.
    fn accept_receipt(
        &self,
        core: &WriteCore,
        sequence: u64,
        durable: DurableBatch,
        data: &mut SlotData,
    ) -> Result<(), LocalDbError> {
        let receipt = durable.appended();
        let version = receipt.version();
        if core.sequencer.generation(sequence) != Some(sequence)
            || data.id != receipt.id()
            || data.digest != Some(receipt.digest())
            || data.publication.is_none()
            || data.receipt.is_some()
        {
            return Err(LocalDbError::unknown(
                version,
                "receipt differs from its admitted generation",
            ));
        }
        core.sequencer
            .transition(sequence, Resolution::Ready, Resolution::Durable)?;
        data.receipt = Some(durable);
        core.write_timeline
            .batch_event(version, WriteTimelineStage::DurableObserved, None, None);
        Ok(())
    }

    /// Whether `sequence` must wait behind the unresolved range: its batch has
    /// a row in a cell the range removes. Such a row applied early would lie in
    /// a removed cell; every other batch publishes beside the range, as native
    /// runs writes beside `drop_cells_in_range` (`db.rs`).
    fn waits_for_range(&self, core: &WriteCore, sequence: u64) -> bool {
        let Some(scope) = self.shared.range.scope() else {
            return true;
        };
        // Cloned out of the slot: the cell mapping of a large batch runs under
        // no lock. A slot with no payload has nothing left to publish.
        let batch = core
            .sequencer
            .slot(sequence)
            .data
            .lock()
            .publication
            .as_ref()
            .map(|publication| Arc::clone(&publication.batch));
        batch.is_some_and(|batch| {
            core.table
                .touches_cells(batch.mutations(), scope.keyspace, &scope.first, &scope.last)
        })
    }

    /// Publishes one durable sequence: `DropCells` barrier check, fencing
    /// admission, claim, insert, release CAS, outcome install and wake. A
    /// waiting caller receives a handoff and applies it itself. `Ok(false)`
    /// covers "handed off",
    /// "deferred behind the barrier", "held back for the tracker's range
    /// re-arm" and "lost the claim" alike.
    ///
    /// Parallel publication does not finalize the generation here: the
    /// tracker's cursor calls `complete_resolve` at its crossing, so the
    /// FINALIZED bit — and with it ring-slot reuse — stays behind the cursor
    /// (advisory 2026-12-08).
    ///
    /// `at_barrier` is true only for the tracker's re-arm of a fresh
    /// `DropCells` barrier's own sequence: the contiguous prefix has reached
    /// it, so the hold below does not apply. Harvesters always pass `false`.
    fn publish_sequence(
        &self,
        core: &WriteCore,
        sequence: u64,
        at_barrier: bool,
        returns: &mut ChargeToken<'_>,
    ) -> Result<bool, LocalDbError> {
        // (1) `DropCells` barrier, read as `publish_pass` reads it: a
        // sequence above a fresh range is deferred to the tracker, which
        // releases it when the prefix crosses the range and re-runs the
        // deferred suffix. The range's own sequence publishes only when the
        // contiguous prefix reaches it — a lower-version insert landing
        // after the clear would resurrect what the range dropped — so the
        // harvester holds it back and wakes the tracker; the tracker
        // re-arms it (`at_barrier`) at the crossing.
        if let Some(range) = self.shared.range.sequence() {
            if sequence > range && self.waits_for_range(core, sequence) {
                match self.shared.range.defer(sequence) {
                    Deferred::Accepted => return Ok(false),
                    Deferred::NoBarrier => {}
                    Deferred::Overflow => return Err(overflow_error()),
                }
            } else if sequence == range && !at_barrier {
                self.wake();
                return Ok(false);
            }
        }
        if publication_held(core, sequence) {
            return Ok(false);
        }
        // Declared before the slot lock: see `claim_payload`.
        let mut apply_guard = None;
        let payload = {
            let mut data = core.sequencer.slot(sequence).data.lock();
            self.claim_or_hand_off(core, sequence, &mut data, &mut apply_guard)
        };
        self.apply_payload(core, sequence, payload?, apply_guard, returns)
    }

    /// Claims a durable generation for this thread, or hands it to its waiting
    /// caller. `None`: nothing for this thread to apply.
    fn claim_or_hand_off<'a>(
        &self,
        core: &'a WriteCore,
        sequence: u64,
        data: &mut SlotData,
        apply_guard: &mut Option<ApplyGuard<'a>>,
    ) -> Result<Option<(DurableBatch, SlotPublication)>, LocalDbError> {
        if core.sequencer.generation(sequence) != Some(sequence)
            || core.sequencer.resolution(sequence) != Some(Resolution::Durable)
        {
            Ok(None)
        } else if data.caller_applies && data.waiting {
            if !data.handoff {
                let slot = core.sequencer.slot(sequence);
                data.handoff = true;
                self.shared.handoff_in_flight.fetch_add(1, Ordering::AcqRel);
                slot.turn_ready.store(true, Ordering::Release);
                slot.done.notify_all();
            }
            Ok(None)
        } else if data.handoff {
            Ok(None)
        } else {
            self.claim_payload(core, sequence, data, apply_guard)
        }
    }

    /// Applies what [`Self::claim_or_hand_off`] claimed, outside the slot lock.
    fn apply_payload(
        &self,
        core: &WriteCore,
        sequence: u64,
        payload: Option<(DurableBatch, SlotPublication)>,
        apply_guard: Option<ApplyGuard<'_>>,
        returns: &mut ChargeToken<'_>,
    ) -> Result<bool, LocalDbError> {
        let Some((durable, publication)) = payload else {
            return Ok(false);
        };
        let Some(apply_guard) = apply_guard else {
            return Err(LocalDbError::new(
                "claimed publication lost its apply guard",
            ));
        };
        self.apply_claimed(core, sequence, durable, publication, apply_guard, returns)?;
        Ok(true)
    }

    /// Claims a durable slot under its `slot.data` hold and takes its
    /// publication payload. The apply guard is armed in the caller's frame,
    /// declared before the slot guard, so an unwind drops the lock first:
    /// `finish_failure` locks every slot. `None`: another applier won.
    fn claim_payload<'a>(
        &self,
        core: &'a WriteCore,
        sequence: u64,
        data: &mut SlotData,
        apply_guard: &mut Option<ApplyGuard<'a>>,
    ) -> Result<Option<(DurableBatch, SlotPublication)>, LocalDbError> {
        let guard = apply_guard.insert(ApplyGuard::new(core, sequence));
        let payload = match core.sequencer.claim(sequence) {
            Err(error) => Err(error),
            Ok(false) => {
                if let Some(counters) = &self.shared.counters {
                    counters.record_claim_contention();
                }
                Ok(None)
            }
            Ok(true) => {
                #[cfg(test)]
                {
                    let panic_here = core
                        .test_hooks
                        .lock()
                        .panic_after_claim
                        .take_if(|target| *target == sequence)
                        .is_some();
                    assert!(!panic_here, "injected claim panic");
                }
                match (data.receipt, data.publication.take()) {
                    (Some(durable), Some(publication))
                        if data.last_mutation == Some(publication.last_mutation) =>
                    {
                        Ok(Some((durable, publication)))
                    }
                    _ => Err(LocalDbError::new(
                        "durable slot lost its publication payload",
                    )),
                }
            }
        };
        if !matches!(payload, Ok(Some(_))) {
            guard.disarm();
        }
        payload
    }

    /// Applies one generation whose claim this thread won. The armed guard is
    /// released only after the outcome and cache warm finish;
    /// any error releases the slot guard first and fail-stops.
    fn apply_claimed(
        &self,
        core: &WriteCore,
        sequence: u64,
        durable: DurableBatch,
        publication: SlotPublication,
        mut guard: ApplyGuard<'_>,
        returns: &mut ChargeToken<'_>,
    ) -> Result<BatchVersion, LocalDbError> {
        let version = BatchVersion {
            epoch: core.epoch,
            sequence,
        };
        #[cfg(test)]
        {
            let hook = core.test_hooks.lock().pause_after_claim.take();
            if let Some((entered, resume)) = hook {
                let _ = entered.try_send(());
                let _ = resume.recv();
            }
        }
        match self.apply_claimed_inner(core, sequence, durable, publication, returns) {
            Ok(version) => {
                guard.disarm();
                Ok(version)
            }
            Err(error) => {
                let failure = LocalDbError::unknown(version, error);
                let installed = self.installed_outcome(core, sequence);
                guard.fail(&failure);
                match installed {
                    Some(Ok(version)) => Ok(version),
                    Some(Err(error)) => Err(error),
                    None => Err(failure),
                }
            }
        }
    }

    /// The caller-visible outcome currently installed in `sequence`'s slot.
    fn installed_outcome(
        &self,
        core: &WriteCore,
        sequence: u64,
    ) -> Option<Result<BatchVersion, LocalDbError>> {
        let slot = core.sequencer.slot(sequence);
        let data = slot.data.lock();
        if core.sequencer.generation(sequence) != Some(sequence) {
            return None;
        }
        data.outcome.as_ref().map(|outcome| match outcome {
            Ok(version) => Ok(*version),
            Err(error) => Err(super::write::copy_error(error)),
        })
    }

    fn apply_claimed_inner(
        &self,
        core: &WriteCore,
        sequence: u64,
        durable: DurableBatch,
        SlotPublication { batch, .. }: SlotPublication,
        returns: &mut ChargeToken<'_>,
    ) -> Result<BatchVersion, LocalDbError> {
        let _timer = self
            .shared
            .counters
            .as_deref()
            .filter(|_| sequence.is_multiple_of(PUBLISH_SAMPLE_STRIDE))
            .map(PublishOneTimer::new);
        core.ensure_healthy()?;
        let address = durable.appended().address();
        let snapshot = self.shared.epochs.load();
        stream_positions::admit_stream(
            &snapshot.positions,
            &snapshot.retained_epochs,
            &core.partition_indexes,
            address.partition,
            address.segment_generation,
        )?;
        #[cfg(test)]
        crate::failpoints::write_model::boundary("publication_before");
        #[cfg(test)]
        if core.test_hooks.lock().fail_publication == Some(sequence) {
            return Err(LocalDbError::new("injected publication callback failure"));
        }
        #[cfg(test)]
        {
            let panic_here = core.test_hooks.lock().panic_publication == Some(sequence);
            if panic_here {
                panic!("injected publication callback panic");
            }
        }
        // (5) Insert. `DurableBatch` is `Copy`, so `durable` stays usable.
        native_publication::publish(&batch, durable, &core.table)
            .map_err(LocalDbError::component)?;
        #[cfg(test)]
        crate::failpoints::write_model::boundary("publication_after");
        let slot = core.sequencer.slot(sequence);
        let version = batch.version();
        let (charge, published) = {
            let mut data = slot.data.lock();
            if core.sequencer.generation(sequence) != Some(sequence) || data.outcome.is_some() {
                return Err(LocalDbError::new(
                    "publication slot changed during the index insert",
                ));
            }
            #[cfg(test)]
            {
                let hook = core.test_hooks.lock().pause_before_published_check.take();
                if let Some((entered, resume)) = hook {
                    let _ = entered.try_send(());
                    let _ = resume.recv();
                }
            }
            core.ensure_healthy()?;
            if core.sequencer.resolution(sequence) != Some(Resolution::Inserting) {
                return Err(LocalDbError::new(
                    "publication slot left Inserting during the index insert",
                ));
            }
            data.pending = Some(PendingExtent {
                address,
                encoded_len: batch.encoded().len(),
            });
            core.sequencer
                .transition(sequence, Resolution::Inserting, Resolution::Published)?;
            #[cfg(test)]
            {
                let panic_here = {
                    let mut hooks = core.test_hooks.lock();
                    let panic_here = hooks.panic_after_published_transition == Some(sequence);
                    if panic_here {
                        hooks.panic_after_published_transition = None;
                    }
                    panic_here
                };
                if panic_here {
                    panic!("injected post-Published transition panic");
                }
            }
            core.stats.published_batches.fetch_add(1, Ordering::Relaxed);
            data.outcome = Some(Ok(version));
            slot.mark_outcome_installed();
            debug_assert!(
                data.outcome.as_ref().is_some_and(|outcome| outcome.is_ok()
                    || outcome
                        .as_ref()
                        .is_err_and(|error| error.uncertain_version.is_some())),
                "a published outcome is Ok or carries an uncertain version",
            );
            let charge = data.capture_terminal();
            let published = self.shared.published_seq.fetch_add(1, Ordering::SeqCst) + 1;
            slot.done.notify_all();
            (charge, published)
        };
        if let Some(charge) = charge {
            returns.add(charge);
        }
        #[cfg(test)]
        {
            let hook = core.test_hooks.lock().before_terminal_drop.take();
            if let Some((entered, resume)) = hook {
                let _ = entered.try_send(());
                let _ = resume.recv();
            }
            let panic_here = core
                .test_hooks
                .lock()
                .panic_before_terminal_drop
                .take_if(|target| *target == sequence)
                .is_some();
            assert!(!panic_here, "injected panic before the charge drop");
        }
        #[cfg(test)]
        if core.test_hooks.lock().panic_after_published == Some(sequence) {
            panic!("injected post-publication panic");
        }
        #[cfg(test)]
        let suppress_wakes = core.test_hooks.lock().suppress_backlog_wakes;
        #[cfg(not(test))]
        let suppress_wakes = false;
        // Above an unpublished head the cursor cannot move, so neither a
        // backlog nor a parked tracker is a reason to wake it there; the head's
        // own publication wakes it.
        let head_published =
            || core.sequencer.resolution(self.shared.floor.value()) == Some(Resolution::Published);
        let cold_waiter = || self.shared.cold_waiters.load(Ordering::Acquire) > 0;
        // The second wake reads `park_state` before the head: seeing the park
        // (SeqCst) makes the floor read after it the one the tracker parked on.
        if !suppress_wakes
            // Relaxed: the backlog only picks when to wake; a stale `crossed`
            // wakes early, a newer one means the tracker is already passing.
            && ((published.saturating_sub(self.shared.crossed.load(Ordering::Relaxed))
                >= self.shared.cursor_wake_k as u64
                && head_published())
                || cold_waiter())
        {
            self.wake();
        }
        if !suppress_wakes
            && self.shared.park_state.load(Ordering::SeqCst) == PARK_STATE_INDEFINITELY
            && (head_published() || cold_waiter())
            && self
                .shared
                .park_state
                .compare_exchange(
                    PARK_STATE_INDEFINITELY,
                    PARK_STATE_LINGERING,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
        {
            self.wake();
        }
        warm_published(core, Published { batch, address })?;
        core.write_timeline
            .batch_event(version, WriteTimelineStage::CallerReplyQueued, None, None);
        Ok(version)
    }

    /// Wait for a caller-owned generation and apply its batch on this thread.
    pub(super) fn wait_owning_caller(
        &self,
        core: &WriteCore,
        version: BatchVersion,
        deadline: Instant,
        spin: std::time::Duration,
        counters: Option<&LiveNvmeCounters>,
    ) -> Result<BatchVersion, LocalDbError> {
        let slot = core.sequencer.slot(version.sequence);
        if !spin.is_zero() {
            const CLOCK_STRIDE: u32 = 256;
            let until = Instant::now() + spin;
            let mut hit = false;
            let mut iteration = 0u32;
            loop {
                if slot.turn_ready.load(Ordering::Acquire)
                    || slot.outcome_ready.load(Ordering::Acquire)
                {
                    hit = true;
                    break;
                }
                if iteration.is_multiple_of(CLOCK_STRIDE) && Instant::now() >= until {
                    break;
                }
                iteration = iteration.saturating_add(1);
                std::hint::spin_loop();
            }
            if let Some(counters) = counters {
                if hit {
                    counters.record_leased_ack_spin_hit();
                } else {
                    counters.record_leased_ack_spin_skip();
                }
            }
        }
        loop {
            #[cfg(test)]
            if slot.turn_ready.load(Ordering::Acquire) {
                let (panic_here, hook) = {
                    let mut hooks = core.test_hooks.lock();
                    let panic_here = std::mem::take(&mut hooks.panic_before_handoff_claim);
                    let hook = if panic_here {
                        None
                    } else {
                        hooks.before_handoff_claim.take()
                    };
                    (panic_here, hook)
                };
                if panic_here {
                    panic!("injected caller wait panic");
                }
                if let Some((entered, resume)) = hook {
                    let _ = entered.try_send(());
                    let _ = resume.recv();
                }
            }
            // Declaration order is drop order in reverse: an unwind drops the
            // slot lock first, then the apply guard (fail-stop), then the
            // handoff count, which stays until the outcome or the fail-stop.
            let mut _handoff = None;
            let mut apply_guard = None;
            let mut claimed = None;
            // A wake claims under the guard it returns with. Every pass of the
            // inner loop breaks, parks until the deadline or consumes the one
            // handoff.
            let step = {
                let mut data = slot.data.lock_parking();
                loop {
                    if core.sequencer.generation(version.sequence) != Some(version.sequence) {
                        break CallerWaitStep::Outcome(Err(LocalDbError::unknown(
                            version,
                            "write slot generation changed",
                        )));
                    }
                    if data.handoff {
                        data.handoff = false;
                        data.waiting = false;
                        _handoff = Some(HarvestGuard(&self.shared.handoff_in_flight));
                        slot.turn_ready.store(false, Ordering::Relaxed);
                        // Consume and claim in one hold, so no dispatcher
                        // applies the batch in between.
                        if core.sequencer.resolution(version.sequence) != Some(Resolution::Durable)
                        {
                            continue;
                        }
                        match self.claim_payload(
                            core,
                            version.sequence,
                            &mut data,
                            &mut apply_guard,
                        ) {
                            Ok(Some(payload)) => {
                                data.caller_claimed = true;
                                claimed = Some(payload);
                                break CallerWaitStep::Apply;
                            }
                            Ok(None) => continue,
                            Err(error) => break CallerWaitStep::Failed(error),
                        }
                    }
                    if data.outcome.is_some() {
                        break CallerWaitStep::Outcome(outcome_from_slot(&data, version));
                    }
                    if Instant::now() >= deadline {
                        data.waiting = false;
                        break CallerWaitStep::Outcome(Err(LocalDbError::unknown(
                            version,
                            "write outcome not resolved before deadline",
                        )));
                    }
                    #[cfg(test)]
                    {
                        core.test_hooks.lock().caller_parks += 1;
                    }
                    let _ = slot.done.wait_until(&mut data, deadline);
                    #[cfg(test)]
                    {
                        let mut hooks = core.test_hooks.lock();
                        hooks.caller_wakes += 1;
                        // The handoff hooks run without the slot lock, at the
                        // top of the outer loop.
                        if slot.turn_ready.load(Ordering::Acquire)
                            && (hooks.panic_before_handoff_claim
                                || hooks.before_handoff_claim.is_some())
                        {
                            break CallerWaitStep::Wait;
                        }
                    }
                }
            };
            match step {
                CallerWaitStep::Outcome(outcome) => return outcome,
                #[cfg(test)]
                CallerWaitStep::Wait => continue,
                CallerWaitStep::Apply => {
                    let (Some((durable, publication)), Some(guard)) =
                        (claimed.take(), apply_guard.take())
                    else {
                        return Err(LocalDbError::unknown(version, "claim lost its payload"));
                    };
                    let returns = &mut ChargeToken::new(core);
                    self.apply_claimed(
                        core,
                        version.sequence,
                        durable,
                        publication,
                        guard,
                        returns,
                    )?;
                    return Ok(version);
                }
                CallerWaitStep::Failed(error) => {
                    let failure = LocalDbError::unknown(version, error);
                    let installed = self.installed_outcome(core, version.sequence);
                    core.begin_failure(&failure);
                    core.finish_failure();
                    return installed.unwrap_or(Err(failure));
                }
            }
        }
    }

    /// Cleanup for a caller that exits before consuming its handoff.
    pub(super) fn abandon_window_sequence(&self, core: &WriteCore, sequence: u64) {
        let slot = core.sequencer.slot(sequence);
        // Same drop order as `wait_owning_caller`.
        let mut _handoff = None;
        let mut apply_guard = None;
        let claimed = {
            let mut data = slot.data.lock();
            if core.sequencer.generation(sequence) != Some(sequence) {
                return;
            }
            let resolution = core.sequencer.resolution(sequence);
            if resolution == Some(Resolution::Inserting) && (data.caller_claimed || data.waiting) {
                drop(data);
                let error = LocalDbError::unknown(
                    BatchVersion {
                        epoch: core.epoch,
                        sequence,
                    },
                    "caller dropped while its slot was inserting",
                );
                core.begin_failure(&error);
                core.finish_failure();
                return;
            }
            if data.handoff {
                data.handoff = false;
                data.waiting = false;
                _handoff = Some(HarvestGuard(&self.shared.handoff_in_flight));
                slot.turn_ready.store(false, Ordering::Relaxed);
                if resolution == Some(Resolution::Durable) {
                    let claimed = self.claim_payload(core, sequence, &mut data, &mut apply_guard);
                    data.caller_claimed |= matches!(claimed, Ok(Some(_)));
                    claimed
                } else {
                    Ok(None)
                }
            } else {
                data.waiting = false;
                Ok(None)
            }
        };
        match (claimed, apply_guard) {
            (Ok(Some((durable, publication))), Some(guard)) => {
                let returns = &mut ChargeToken::new(core);
                let _ = self.apply_claimed(core, sequence, durable, publication, guard, returns);
            }
            (Err(error), _) => {
                let failure = LocalDbError::unknown(
                    BatchVersion {
                        epoch: core.epoch,
                        sequence,
                    },
                    error,
                );
                core.begin_failure(&failure);
                core.finish_failure();
            }
            _ => {}
        }
    }

    /// Moves the recovered state into a dedicated thread. Runs once, before
    /// open returns; a spawn failure fails the open instead of leaving writes
    /// without a publisher.
    pub(in crate::distributed::remote_db) fn spawn(
        &self,
        core: &Arc<WriteCore>,
    ) -> Result<(), LocalDbError> {
        let Some(pending) = self
            .pending_actor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        else {
            return Err(LocalDbError::new("publication actor already started"));
        };
        let actor = PublisherActor {
            core: Arc::downgrade(core),
            shared: Arc::clone(&self.shared),
        };
        let join = thread::Builder::new()
            .name("value-wal-publisher".to_owned())
            .spawn(move || actor.run(pending.inbox, pending.state))
            .map_err(LocalDbError::component)?;
        *self
            .running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Running { join });
        Ok(())
    }

    /// Enqueues a control request, waiting at most the configured timeout for
    /// room. `std::sync::mpsc` has no timed blocking send, so the wait is a
    /// bounded retry; it only runs when the actor is behind a burst, and the
    /// actor drains the whole inbox every turn, so the retry cadence is a
    /// lost-wake bound rather than an expected delay.
    fn send_control(&self, mut message: ControlMsg) -> Result<(), ControlMsg> {
        let deadline = Instant::now() + self.timeout;
        loop {
            match self.control.try_send(message) {
                Ok(()) => return Ok(()),
                Err(mpsc::TrySendError::Full(returned)) => {
                    message = returned;
                    if Instant::now() >= deadline {
                        return Err(message);
                    }
                    thread::park_timeout(Duration::from_micros(100));
                }
                Err(mpsc::TrySendError::Disconnected(returned)) => return Err(returned),
            }
        }
    }

    pub(in crate::distributed::remote_db) fn wake(&self) {
        // Coalescing: `Full` means a request is already pending, and the actor
        // drains every inbox after it receives one.
        let _ = self.control.try_send(ControlMsg::Wake);
    }

    /// The backlog threshold that wakes the tracker (parallel publication):
    /// the write path's ring-occupancy pre-wake forces a pass before an
    /// admission reserve can block on cursor-gated slot credits.
    pub(super) fn cursor_wake_k(&self) -> usize {
        self.shared.cursor_wake_k
    }

    pub(in crate::distributed::remote_db) fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Raises the sticky failure for the actor to service between passes, and
    /// wakes it. Safe to call any number of times; the service is idempotent.
    fn signal_failure(&self) {
        self.shared.fail_requested.store(true, Ordering::Release);
        self.wake();
    }

    /// True once the actor thread has left `run`. The local fail-stop fallback
    /// requires this: a timed-out request means the actor was busy, not gone.
    pub(in crate::distributed::remote_db) fn exited(&self) -> bool {
        self.shared.exited.load(Ordering::Acquire)
    }

    /// Sends one control request and waits for its reply, both bounded by the
    /// configured timeout. No caller holds a lock the actor needs.
    pub(in crate::distributed::remote_db) fn request<T>(
        &self,
        build: impl FnOnce(mpsc::SyncSender<T>) -> ControlMsg,
    ) -> Result<T, LocalDbError> {
        if self.stopped() {
            return Err(LocalDbError::new("publication actor stopped"));
        }
        let (reply, pending) = mpsc::sync_channel(1);
        self.send_control(build(reply))
            .map_err(|_| LocalDbError::new("publication control inbox or actor is unavailable"))?;
        let value = pending
            .recv_timeout(self.timeout)
            .map_err(|_| LocalDbError::new("publication actor did not answer past its deadline"))?;
        Ok(value)
    }

    /// Drains, publishes the residue, fails the floor and joins. Idempotent;
    /// the only path that stops the thread.
    pub(in crate::distributed::remote_db) fn stop_and_join(&self) {
        if self.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        // Stop is a cold consumer of the tracker's progress: register while
        // waiting for the actor's reply, so a harvester still publishing
        // wakes the tracker between the drain and the join.
        let _cold = ColdWaiterGuard::new(&self.shared);
        // The flag makes the join independent of the stop message: the actor
        // checks it at the top of every turn, and the coalescing wake below
        // ends a blocking receive.
        self.shared.shut.store(true, Ordering::Release);
        self.wake();
        let (reply, pending) = mpsc::sync_channel(1);
        if self.send_control(ControlMsg::Stop { reply }).is_ok() {
            // The actor replies after its drain; a missed reply means it exited
            // already (panic), which is joined below.
            let _ = pending.recv_timeout(self.timeout);
        }
        let join = self
            .running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(Running { join }) = join {
            let _ = join.join();
        }
        // Confirmed exit: a caller may now install outcomes itself.
        self.shared.exited.store(true, Ordering::Release);
    }
}

impl Drop for PublisherHandle {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

struct Published {
    batch: Arc<CompleteBatch>,
    address: PhysicalValueAddress,
}

struct PublisherActor {
    /// The database the actor publishes into. Weak, so the actor never keeps its
    /// own owner alive: an owner that drops stops and joins this thread.
    core: Weak<WriteCore>,
    shared: Arc<PublisherShared>,
}

impl PublisherActor {
    /// The service loop. Every wait is a bounded spin followed by the blocking
    /// receive of the control channel (a coalescing wake), so it is bounded by
    /// the configured timeout and exits on the shutdown flag.
    fn run(self, control: mpsc::Receiver<ControlMsg>, mut state: PublisherState) {
        // Every way out of this function, panic included, confirms the exit.
        let _exit = ExitGuard(Arc::clone(&self.shared));
        loop {
            if self.shared.shut.load(Ordering::Acquire) {
                // A stop that reached the flag: drain what is left, then exit.
                self.drain_and_stop(None, &mut state);
                break;
            }
            let mut drained: SmallVec<[ControlMsg; 8]> = SmallVec::new();
            match self.wait_control(&control) {
                ControlWait::Message(message) => drained.push(message),
                // Every control sender dropped: the owner is gone.
                ControlWait::Closed => break,
            }
            #[cfg(test)]
            self.test_pause();
            while drained.len() < CONTROL_CAPACITY {
                match control.try_recv() {
                    Ok(message) => drained.push(message),
                    Err(_) => break,
                }
            }
            let mut stop = None;
            let mut failed = None;
            let mut capture_replies = Vec::new();
            // `drain` leaves the inline array where it is; iterating by value
            // would move all of it.
            for message in drained.drain(..) {
                match message {
                    ControlMsg::Wake => {}
                    ControlMsg::Capture { reply } => {
                        // Answered after this turn's tracker pass (see
                        // capture_replies below), so the checkpoint sees the
                        // cut it advanced.
                        capture_replies.push(reply);
                    }
                    ControlMsg::Frontier { reply } => {
                        let _ = reply.send(state.latest);
                    }
                    #[cfg(test)]
                    ControlMsg::PublishedNext { reply } => {
                        let _ = reply.send(state.published_next);
                    }
                    ControlMsg::Manifest { reply } => {
                        let _ = reply.send(state.manifest.clone());
                    }
                    ControlMsg::PrepareCallbackStarts { proposed, reply } => {
                        let _ = reply.send(prepare_callback_starts(&self.core, &state, &proposed));
                    }
                    ControlMsg::InstallCallbackStarts {
                        merged,
                        manifest,
                        reply,
                    } => {
                        let _ = reply.send(install_callback_starts(&mut state, merged, *manifest));
                    }
                    ControlMsg::TrimCommit { generation, reply } => {
                        let trimmed = trim_commit(&mut state, generation);
                        // The harvesters admit against the ArcSwap snapshot;
                        // a trim changes the retained generations and the
                        // position bound, so swap it in (cold path).
                        self.shared.epochs.store(Arc::new(FencingSnapshot {
                            retained_epochs: state.retained_epochs.clone(),
                            positions: state.positions.clone(),
                        }));
                        let _ = reply.send(trimmed);
                    }
                    ControlMsg::ClearTrimIntent { generation, reply } => {
                        let _ = reply.send(clear_trim_intent(&mut state, generation));
                    }
                    ControlMsg::Fail { reply } => {
                        failed = Some(reply);
                    }
                    ControlMsg::Stop { reply } => {
                        stop = Some(reply);
                    }
                    #[cfg(test)]
                    ControlMsg::Inspect { apply, reply } => {
                        apply(&mut state);
                        let _ = reply.send(());
                    }
                }
            }
            if let Some(reply) = failed {
                self.finish_failure();
                let _ = reply.send(());
            }
            if let Some(reply) = stop {
                self.drain_and_stop(Some(reply), &mut state);
                break;
            }
            // A sticky failure is serviced here and nowhere else: between
            // passes, never inside one, so exactly one thread writes outcomes.
            if self.shared.fail_requested.swap(false, Ordering::AcqRel) {
                self.finish_failure();
                continue;
            }
            // The harvesters published on their own threads and woke this
            // tracker with a coalescing `Wake`; this pass only advances the
            // global state.
            if let Some(core) = self.core.upgrade() {
                let from = state.published_next;
                // Baseline the publication counter for the linger park before
                // the pass scans: any publish landing during or after the pass
                // leaves published_seq above this, so the park wakes for it
                // instead of a backlog snapshot absorbing it.
                self.shared.seq_at_pass_start.store(
                    self.shared.published_seq.load(Ordering::SeqCst),
                    Ordering::SeqCst,
                );
                let TrackerOutcome { result, credits } =
                    tracker_pass(&self.shared, &core, &mut state);
                // The end-of-pass order: the durable cut, the applied cut,
                // then the floor. Release: a caller that observes the floor
                // with `Acquire` returns without any lock, so the state writes
                // above are visible to it.
                if result.is_ok() {
                    if let Some(cut) = core.durable_cut.get() {
                        cut.published(state.published_next);
                    }
                    core.table.advance_applied(BatchVersion {
                        epoch: core.epoch,
                        sequence: state.published_next,
                    });
                    self.shared.floor.advance(from, state.published_next);
                }
                // Slot credits leave the admission budget after the pass body;
                // a release error fail-stops.
                if let Err(error) = core.admission.return_slots(credits) {
                    core.begin_failure(&error);
                    core.finish_failure();
                }
                if let Err(error) = result {
                    core.begin_failure(&error);
                    core.finish_failure();
                }
                // Evidence: tracker lag (the sequencer window above the
                // cursor).
                if let Some(counters) = &self.shared.counters {
                    counters.record_tracker_lag(
                        core.sequencer.next().saturating_sub(state.published_next),
                    );
                }
            }
            // The Capture replies deferred in the drain loop are answered here,
            // after this turn's tracker pass, so a checkpoint records the cut
            // the pass advanced.
            for reply in capture_replies {
                let _ = reply.send(capture(&state));
            }
        }
        // The owner is gone or stopped: nothing else can be published.
        self.shared.floor.fail();
    }

    /// Waits for one control message: a timed linger park first, then a
    /// blocking park. After a pass that left the backlog empty the tracker parks with the
    /// linger timeout rather than blocking immediately, so a lone write on an
    /// idle database is crossed within about the window with no waiter
    /// registered. Only a linger window with no new publication commits to the
    /// indefinite park, which the harvester's CAS then wakes exactly once. Zero
    /// linger keeps the single blocking receive, which is counted as a park.
    fn wait_control(&self, control: &mpsc::Receiver<ControlMsg>) -> ControlWait {
        // A timed park bounds floor/cut/checkpoint staleness without a
        // per-write wake. The park-state stores and loads below and the
        // harvester's published_seq-increment/CAS form a Dekker pair under one
        // SeqCst total order (see the `park_state` field comment).
        if !self.shared.linger.is_zero() {
            self.shared
                .park_state
                .store(PARK_STATE_LINGERING, Ordering::SeqCst);
            match control.recv_timeout(self.shared.linger) {
                Ok(message) => return ControlWait::Message(message),
                Err(mpsc::RecvTimeoutError::Disconnected) => return ControlWait::Closed,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // Publish the park decision (SeqCst store) before the
                    // published_seq load: a harvester that publishes after
                    // this store always observes PARKED_INDEFINITELY and wakes
                    // the tracker (Rustonomicon, happens-before). Compare the
                    // monotonic publication counter against the value
                    // baselined before the last pass: any publish since then
                    // differs, so it is never absorbed. A hole no pass can
                    // cross stops the spinning once the re-baselined pass sets
                    // seq_at_pass_start to the current value; the CAS wake
                    // still fires on the next publish after an indefinite park.
                    self.shared
                        .park_state
                        .store(PARK_STATE_INDEFINITELY, Ordering::SeqCst);
                    if self.shared.published_seq.load(Ordering::SeqCst)
                        != self.shared.seq_at_pass_start.load(Ordering::SeqCst)
                    {
                        // New work since the last pass: process it instead of
                        // parking. The synthetic Wake is a no-op in the drain
                        // loop but drives the tracker pass below.
                        self.shared
                            .park_state
                            .store(PARK_STATE_LINGERING, Ordering::SeqCst);
                        return ControlWait::Message(ControlMsg::Wake);
                    }
                }
            }
        }
        if let Some(counters) = &self.shared.counters {
            counters.record_actor_park();
        }
        match control.recv() {
            Ok(message) => {
                // Woken from the indefinite park by anything: reset the state
                // so the "wake at most once per park" invariant holds and a
                // publish during the following pass does not needlessly
                // CAS-wake an already-running tracker.
                self.shared
                    .park_state
                    .store(PARK_STATE_LINGERING, Ordering::SeqCst);
                ControlWait::Message(message)
            }
            Err(_) => ControlWait::Closed,
        }
    }

    /// Test rendezvous, taken after the wake, before anything is consumed. The hook is one-shot, so the actor runs
    /// free afterwards.
    #[cfg(test)]
    fn test_pause(&self) {
        let hook = self
            .core
            .upgrade()
            .and_then(|core| core.test_hooks.lock().actor_pause.take());
        if let Some((entered, resume)) = hook {
            let _ = entered.try_send(());
            let _ = resume.recv();
        }
    }

    fn finish_failure(&self) {
        if let Some(core) = self.core.upgrade() {
            core.finish_failure();
        } else {
            // The owner is gone, so nothing waits on it any more; still wake a
            // leftover floor waiter so it cannot sit out its deadline.
            self.shared.floor.fail();
        }
    }

    /// The shutdown drain: publish everything still durable, then fail the
    /// floor so a leftover waiter cannot hang, reply and exit.
    fn drain_and_stop(&self, reply: Option<mpsc::SyncSender<()>>, state: &mut PublisherState) {
        // Bounded quiescence: wait (configured timeout) for every harvester
        // that entered `publish_one` to finish, then cross the resolved
        // prefix once so the stop reply owes a finalized state. A harvester
        // that outlives the bound is answered by the failed floor below, as
        // any unresolved caller is.
        if let Some(core) = self.core.upgrade() {
            let deadline = Instant::now() + core.stop_timeout();
            let expired = loop {
                // Harvesters first: a harvester raises the handoff count
                // before it releases its own, so this order never sees both
                // zero while a handoff is owed.
                if self.shared.harvesters_in_flight.load(Ordering::Acquire) == 0
                    && self.shared.handoff_in_flight.load(Ordering::Acquire) == 0
                {
                    break false;
                }
                if Instant::now() >= deadline {
                    break true;
                }
                thread::park_timeout(Duration::from_micros(100));
            };
            if expired {
                let error = LocalDbError::new("publication quiescence stop bound expired");
                core.begin_failure(&error);
                core.finish_failure();
            }
            let mut credits = 0usize;
            // Best-effort: the floor below releases any leftover waiter.
            let _ = advance_cursor(&core, state, &mut credits, &self.shared.crossed);
            let _ = core.admission.return_slots(credits);
        }
        if self.shared.fail_requested.swap(false, Ordering::AcqRel) {
            self.finish_failure();
        }
        // Batches that arrive after the shutdown checkpoint only make the
        // in-memory state newer than the stored region, which replay covers.
        self.shared.floor.fail();
        if let Some(reply) = reply {
            let _ = reply.send(());
        }
    }
}

fn capture(state: &PublisherState) -> CaptureView {
    CaptureView {
        positions: state.positions.clone(),
        callback_starts: state.callback_starts.clone(),
        manifest: state.manifest.clone(),
        retained_epochs: state.retained_epochs.clone(),
        published_next: state.published_next,
    }
}

fn prepare_callback_starts(
    core: &Weak<WriteCore>,
    state: &PublisherState,
    proposed: &CallbackStartSet,
) -> Result<Option<(AuthorityManifest, CallbackStartSet)>, LocalDbError> {
    let Some(core) = core.upgrade() else {
        return Err(LocalDbError::new("publication actor lost its owner"));
    };
    let merged = super::super::relocation::merge_callback_starts(
        &state.callback_starts,
        proposed,
        &state.retained_epochs,
        &core.partition_indexes,
        core.config.storage.wal_file_bytes,
    )?;
    if merged == state.callback_starts {
        return Ok(None);
    }
    let mut manifest = state.manifest.clone();
    manifest.callback_starts = super::super::callback_starts::to_manifest(&merged);
    Ok(Some((manifest, merged)))
}

fn install_callback_starts(
    state: &mut PublisherState,
    merged: BTreeMap<(u32, u64), u64>,
    manifest: AuthorityManifest,
) -> Result<(), LocalDbError> {
    // Monotone: a stream the state does not know yet is a first adoption and
    // may enter at any aligned offset; a stream it already knows may only
    // rise, because installing a smaller start would un-adopt a copied
    // prefix. `merged` is a superset of the starts the prepare observed, so
    // the only key that can be absent here is a new one.
    if let Some(((partition, generation), from, adopted)) =
        merged.iter().find_map(|(key, &from)| {
            let old = state.callback_starts.get(key)?;
            (from < *old).then_some((*key, from, *old))
        })
    {
        return Err(LocalDbError::new(format!(
            "callback-start install would lower an adopted start: stream \
             ({partition}, {generation}) from {from}, adopted {adopted}"
        )));
    }
    state.manifest.callback_starts = manifest.callback_starts;
    state.callback_starts = merged;
    Ok(())
}

fn trim_commit(
    state: &mut PublisherState,
    generation: u64,
) -> Result<AuthorityManifest, LocalDbError> {
    for streams in state.retained_epochs.iter_mut() {
        streams.retain(|stream| *stream != generation);
    }
    state
        .positions
        .retain(|(_, stream), _| *stream != generation);
    state
        .callback_starts
        .retain(|(_, stream), _| *stream != generation);
    state
        .manifest
        .generations
        .retain(|entry| entry.generation != generation);
    state.manifest.trim_pending = Some(generation);
    Ok(state.manifest.clone())
}

fn clear_trim_intent(
    state: &mut PublisherState,
    generation: u64,
) -> Result<AuthorityManifest, LocalDbError> {
    if state.manifest.trim_pending != Some(generation) {
        return Err(LocalDbError::new("authority trim intent changed"));
    }
    state.manifest.trim_pending = None;
    Ok(state.manifest.clone())
}

/// Applies one crossed prefix entry from a caller-supplied pending extent:
/// the checkpoint-visible state and the extent record, then advances
/// `published_next`. Parallel publication feeds it the extent taken from the
/// slot's `pending` field at the cursor crossing; the default pass feeds it
/// the map entry. The two callers differ only in where the extent lived.
fn apply_crossed_extent(
    state: &mut PublisherState,
    sequence: u64,
    last: MutationVersion,
    pending: PendingExtent,
) -> Result<(), LocalDbError> {
    let view = state.checkpoint_state();
    *view.latest = Some(last);
    *view.live_latest = Some(view.live_latest.map_or(last, |previous| previous.max(last)));
    *view.checkpoint_tail_batches += 1;
    *view.checkpoint_tail_bytes += pending.encoded_len;
    // The relocation scan and file retirement read these: the stream's durable
    // end only grows, and only at a crossing.
    stream_positions::record_extent(
        view.positions,
        pending.address.partition,
        pending.address.segment_generation,
        pending.address.offset,
        pending.address.len,
    );
    state.published_next = sequence + 1;
    Ok(())
}

/// The off-path tracker's pass over the resolved prefix (parallel
/// publication). Scans from `published_next`,
/// bounded by the sequencer capacity: a `Published` sequence is crossed under
/// its slot guard — the harvester installed its outcome and wrote `pending`
/// before the Release CAS, and the guard
/// hand-off orders the crossing after all of it — then the generation is
/// finalized with `complete_resolve`, whose returned credits go to `credits`
/// for the caller's `return_slots`. The scan stops at the first unresolved
/// sequence; `Inserting` and holes wait for their harvesters.
///
/// Finalizing here — and only here, in parallel mode — is what gates ring
/// reuse behind the cursor (advisory 2026-12-08, Option 1): `advance()`
/// reclaims a slot only once RELEASED and FINALIZED are both set, and the
/// tracker sets FINALIZED only after it consumed the crossing, so a
/// producer can never wrap past the tracker. No credits strand: the
/// `complete_resolve` call that sets FINALIZED is the call that retires and
/// returns the credit. Ordering rationale: rustguides #ed2df6 (The
/// Rustonomicon, atomic Release/Acquire hand-offs).
fn advance_cursor(
    core: &WriteCore,
    state: &mut PublisherState,
    credits: &mut usize,
    crossed: &AtomicU64,
) -> Result<(), LocalDbError> {
    for _ in 0..core.sequencer.capacity() {
        // Fail-stop freeze: once a failure has begun the tracker stops
        // crossing here, so the floor, the durable cut and the checkpoint
        // freeze at the failure point exactly as the single-writer actor's
        // failed publication call returns before advancing the floor; a
        // sequence published inside a failing call is not installed into the
        // floor. Checked before every crossing so a failure observed
        // mid-pass halts the next one.
        if core.concurrent_failure.load(Ordering::Acquire) {
            break;
        }
        let sequence = state.published_next;
        match core.sequencer.resolution(sequence) {
            Some(Resolution::Published) => {
                let (last, pending) = {
                    let mut data = core.sequencer.slot(sequence).data.lock();
                    let last = data.last_mutation.ok_or_else(|| {
                        LocalDbError::new("published slot lost its last mutation")
                    })?;
                    let pending = data.pending.take().ok_or_else(|| {
                        LocalDbError::new("published slot lost its pending extent")
                    })?;
                    (last, pending)
                };
                state.upper = Some(state.upper.map_or(last, |upper| upper.max(last)));
                apply_crossed_extent(state, sequence, last, pending)?;
                *credits += core.sequencer.complete_resolve(sequence);
                // Relaxed: advisory, see `PublisherShared::crossed`.
                crossed.fetch_add(1, Ordering::Relaxed);
            }
            _ => break,
        }
    }
    Ok(())
}

/// What one tracker pass owes its caller: the pass result and the slot
/// credits (`return_slots`).
struct TrackerOutcome {
    result: Result<(), LocalDbError>,
    credits: usize,
}

/// One off-path tracker pass: advance the cursor
/// over the resolved prefix and honor the `DropCells` barrier (release and
/// publish the deferred suffix, re-arm of the range's own sequence). Bounded:
/// at most three barrier passes, each bounded by the sequencer capacity.
fn tracker_pass(
    shared: &PublisherShared,
    core: &WriteCore,
    state: &mut PublisherState,
) -> TrackerOutcome {
    let mut credits = 0usize;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        for _pass in 0..3 {
            advance_cursor(core, state, &mut credits, &shared.crossed)?;
            // Publishing the range does not cross it: the cursor must advance
            // past the range on one more pass to release the deferred suffix.
            // Force that pass so a suffix cannot strand behind the armed range
            // with no wake source left.
            match shared.range.sequence() {
                // The range published: release it and publish its suffix.
                Some(range) if state.published_next > range => {
                    let deferred = shared.range.release().unwrap_or_default();
                    if deferred.is_empty() {
                        break;
                    }
                    let mut returns = ChargeToken::new(core);
                    for sequence in deferred {
                        core.publisher
                            .publish_sequence(core, sequence, false, &mut returns)?;
                    }
                }
                // The lower prefix became contiguous with the range
                // durable: the tracker publishes the range itself.
                Some(range)
                    if state.published_next == range
                        && core.sequencer.resolution(range) == Some(Resolution::Durable) =>
                {
                    let returns = &mut ChargeToken::new(core);
                    core.publisher
                        .publish_sequence(core, range, true, returns)?;
                }
                _ => break,
            }
        }
        Ok(())
    }))
    .unwrap_or_else(|_| Err(LocalDbError::new("native publication callback panicked")));
    TrackerOutcome { result, credits }
}

/// The read-cache warm for one published batch: the DropCells eviction, or the
/// per-put prepared insertion. The cache is derivative: the native index is
/// authoritative and resolves reads to positions, so a cache hit is never
/// authoritative.
fn warm_published(core: &WriteCore, entry: Published) -> Result<(), LocalDbError> {
    let Published { batch, address, .. } = entry;
    #[cfg(test)]
    if core.test_hooks.lock().fail_warm_published == Some(batch.version().sequence) {
        return Err(LocalDbError::new("injected cache warm failure"));
    }
    if core.config.read_cache_bytes != 0 {
        if let Some((keyspace, _, _)) = batch.drop_cells() {
            core.read_cache.evict_dropped(keyspace, batch.version());
        } else if !batch.is_relocated() {
            let mut fills = SmallVec::<[_; 1]>::with_capacity(batch.mutations().len());
            for (operation, mutation) in batch.mutations().iter().enumerate() {
                let Mutation::Put {
                    keyspace, value, ..
                } = mutation
                else {
                    continue;
                };
                let descriptor = batch
                    .record_reference(address, operation)
                    .map_err(LocalDbError::component)?
                    .descriptor;
                let identity = MutationVersion {
                    batch: batch.version(),
                    operation_index: descriptor.operation_index,
                };
                fills.push(
                    core.read_cache
                        .prepare_post_publish(identity, keyspace.0, value),
                );
            }
            core.read_cache.insert_batch(fills);
        }
    }
    #[cfg(test)]
    {
        core.test_hooks.lock().warmed_batches += 1;
    }
    Ok(())
}

impl WriteCore {
    /// Publishes one harvested frame on the calling owner worker.
    pub(super) fn on_durable(&self, owner: u32, receipts: Harvested) -> Offered {
        #[cfg(test)]
        {
            // One-shot pause on the worker before the hand-off: a dropped
            // resume sender also unblocks.
            let pause = self.test_hooks.lock().before_publish.take();
            if let Some((entered, resume)) = pause {
                let _ = entered.try_send(());
                let _ = resume.recv();
            }
        }
        // The leased worker's ordered receipt release entered W3 for these
        // receipts; publication leaves it after the hand-off below.
        self.write_timeline
            .wait_leave(super::super::WriteWait::HarvestToDurable, receipts.len());
        if let Some(cut) = self.durable_cut.get()
            && let Some(&index) = self.partition_indexes.get(&owner)
            && let Some(last) = receipts.iter().map(|(sequence, _)| *sequence).max()
        {
            // Before the publisher stores the floor; see `DurableCut::receipted`.
            cut.receipted(index, last.saturating_add(1));
        }
        if self.ensure_healthy().is_err() {
            // A failed authority publishes nothing: every unresolved outcome is
            // already installed as unknown by the failure path.
            return Offered::Discarded;
        }
        // The harvesting thread publishes its own frame and the tracker is an
        // off-path scanner. The acknowledgement is the slot outcome
        // `publish_one` installs, so no hand-off runs here.
        let outcome = self
            .publisher
            .publish_one(self, HarvestContext { owner, receipts });
        match outcome {
            PublishOutcome::Published => Offered::Accepted,
            PublishOutcome::Discarded => Offered::Discarded,
        }
    }

    pub(super) fn on_append_failed(&self, owner: u32, sequences: &[u64], error: LocalDbError) {
        let version = error.uncertain_version.or_else(|| {
            sequences.first().map(|&sequence| BatchVersion {
                epoch: self.epoch,
                sequence,
            })
        });
        super::super::record_first_failure(
            &self.first_failure,
            Some(owner),
            version,
            "owner_append",
            &error,
        );
        // An uncertain append can already have changed WAL bytes. Fail
        // finalization marks every unresolved generation UNKNOWN, poisons
        // value delivery and closes/wakes all admissions.
        self.fail(match version {
            Some(version) => LocalDbError::unknown(version, error),
            None => error,
        });
    }

    /// Serialised fail-stop: publish the atomic failure state here, then let the
    /// actor install the slot outcomes, so exactly one thread writes them while
    /// the actor is alive. The sticky flag is raised unconditionally, before the
    /// request: a request that cannot be enqueued loses nothing, because the
    /// actor services the flag between passes. Only a *confirmed* actor exit
    /// permits the local fallback; a timed-out request means the actor was busy,
    /// and it may still be inserting — running `finish_failure` then could
    /// overwrite an outcome it is about to publish.
    pub(in crate::distributed::remote_db) fn fail(&self, cause: LocalDbError) {
        self.begin_failure(&cause);
        self.publisher.signal_failure();
        if self
            .publisher
            .request(|reply| ControlMsg::Fail { reply })
            .is_err()
            && self.publisher.exited()
        {
            self.finish_failure();
        }
    }
}

#[cfg(test)]
mod parallel_tests;
