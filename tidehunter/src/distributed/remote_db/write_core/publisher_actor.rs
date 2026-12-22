//! Publication: harvesters publish their own frames and one off-path tracker
//! thread advances the global state.
//!
//! A harvested frame validates its receipts, checks the range barrier and the
//! dependency gate, claims each sequence (`Durable -> Inserting`), inserts its
//! index rows and releases the slot (`Inserting -> Published`) with the caller
//! outcome. The tracker scans the resolved prefix under the publication lock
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
//! Waiting: the tracker spins on `try_recv` for at most
//! `PUBLICATION_ACTOR_SPIN_BUDGET` before it blocks on `control`, so a
//! wake that arrives just after a pass does not pay the park-to-wake latency.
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
use super::core::{PendingExtent, PublisherState, WriteCore};
use super::floor::PublishedFloor;
use super::range::{Deferred, RangeGate, overflow_error};
use super::receipts::{ReceiptIndex, ReceiptWindow};
use super::sequencer::{Resolution, SlotData, SlotPublication, TerminalCharge, TerminalTag};
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounters;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Control requests the actor keeps queued. A full inbox means the actor is
/// behind a burst; the producer waits with its own deadline instead of growing
/// this queue.
const CONTROL_CAPACITY: usize = 64;
/// Spin budget before the actor blocks on its control channel.
///
/// The actor is busy only 16.0/19.2/19.4 us per pass (21% of one core), yet a
/// receipt message waited 69.6/83.8/78.2 us from hand-off to watermark at c16
/// 64 B native. That difference is the park-to-wake latency, not queueing, so
/// a message that lands inside this window is cheaper to take by spinning than
/// to park for. The budget equals the measured pass cost, so one empty spin
/// spends at most the CPU of the pass it would have run and every later
/// arrival still blocks.
const PUBLICATION_ACTOR_SPIN_BUDGET: Duration = Duration::from_micros(20);
/// Spin iterations between two clock reads of the spin budget, borrowed from
/// `LEASED_WAIT_SPIN_CHUNK` in `tcp/live_client.rs`. That loop's basis (one
/// `spin_loop` of a few nanoseconds, one `Instant::now` of 12 ns) does not
/// cover this loop: each iteration also calls `mpsc::try_recv`, which takes
/// the channel's atomics and costs tens of nanoseconds. The overshoot past the
/// 20 us budget for this loop is therefore not measured here; one clock read
/// per 64 iterations keeps it to a few microseconds and spends far less than
/// the park-to-wake latency the spin is there to avoid.
const PUBLICATION_ACTOR_SPIN_CHUNK: u32 = 64;

/// The tracker's park state, published in an atomic so a harvester can wake a
/// tracker that is parked indefinitely exactly once. `LINGERING`: the tracker
/// is spinning or in a timed linger park, where a publish is caught by the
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
    pub receipts: Vec<(u64, DurableBatch)>,
}

/// What [`PublisherHandle::publish_one`] did with one frame. The caller's
/// acknowledgement is the sequencer slot outcome, which `publish_one`
/// installs; this is a success signal for the harvester's own bookkeeping,
/// never a second reply.
pub(crate) enum PublishOutcome {
    /// Every receipt published or registered as a dependent; the acknowledgements
    /// settle as each sequence publishes.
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
    /// Every receipt published or registered as a dependent; the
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
/// slot guard, the dependency shards, the retry-window short lock and the row
/// shards). The tracker holds `state` and takes only leaf locks relative to
/// it. No holder of `state` may take a `Client` mutex or an owner-queue/flight
/// lock; the tracker wakes a worker through a channel `try_send` plus `unpark`,
/// never through the worker's `Client`.
pub(in crate::distributed::remote_db) struct PublisherShared {
    pub(super) floor: Arc<PublishedFloor>,
    pub(super) range: Arc<RangeGate>,
    /// The tracker's publication state, under one lock so one tracker pass
    /// writes it at a time.
    state: Mutex<PublisherState>,
    /// The retry window: moved out of `PublisherState.recent` at open behind
    /// its own short lock, so a harvester pushes and the tracker evicts without
    /// the publication lock.
    recent: Mutex<ReceiptWindow>,
    /// The cold fencing snapshot harvesters admit against. The tracker swaps
    /// it on fence/trim changes; harvesters load it lock-free.
    epochs: ArcSwap<FencingSnapshot>,
    /// `PublisherState.recent` resident bytes, published so the metadata
    /// observation never asks the actor.
    resident_bytes: AtomicUsize,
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
    /// before it fails the floor.
    harvesters_in_flight: AtomicUsize,
    /// Handoffs from the grant until the owning caller installed its batch's
    /// outcome (or gave the handoff up). `drain_and_stop` waits for this and
    /// `harvesters_in_flight`, so a caller inside its insert is never missed.
    handoff_in_flight: AtomicUsize,
    /// Set when a caller hands a dependent without a waiting caller to the
    /// tracker. The tracker scans the active window once and clears it.
    dispatch_needed: AtomicBool,
    /// Published generations the tracker's cursor has not crossed yet.
    /// Harvesters increment after the Release CAS;
    /// `advance_cursor` decrements at each Published crossing. The
    /// coalescing wake fires only when the backlog reaches `cursor_wake_k`,
    /// so a single harvester at low concurrency does not pay a tracker pass
    /// per frame. Advisory only — liveness comes from the write path's
    /// ring-occupancy pre-wake, the cold-consumer wakes (control messages)
    /// and the drain/Stop crossings.
    cursor_backlog: AtomicUsize,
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
    park_state: AtomicUsize,
    /// Parallel publication only: the linger window. After a pass that left the
    /// backlog empty the tracker parks with this timeout before committing to
    /// an indefinite park, bounding floor/cut/checkpoint staleness on an idle
    /// database. Zero parks immediately (the pre-linger behaviour).
    linger: Duration,
    /// Parallel publication only: a monotonically increasing count of the
    /// batches the harvesters have published. Each harvester bumps it with
    /// SeqCst next to its backlog increment, so it never decreases when a pass
    /// crosses the batches.
    published_seq: AtomicU64,
    /// Parallel publication only: the `published_seq` value the tracker read
    /// just before its last pass started. The linger park wakes only while
    /// `published_seq` differs from this. A monotonic counter cannot absorb a
    /// publish that lands mid-pass the way a backlog snapshot can, and a hole
    /// no pass can cross stops the spinning once a pass re-baselines this to
    /// the current value. Written by the tracker thread before each pass;
    /// SeqCst pairs with the harvesters' increments (Rustonomicon,
    /// happens-before).
    seq_at_pass_start: AtomicU64,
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

/// Most non-publishing pops allowed between two publications: a re-park walks
/// one dependency edge, and every generation in the window is re-parked at most
/// once before another generation publishes.
fn publication_stall_bound(core: &WriteCore) -> usize {
    // One non-publishing pop walks one dependency edge of one generation. A
    // generation records at most one edge per predecessor representation
    // (`park_on_predecessor`), and every generation in the window is re-parked
    // at most once before another generation publishes, so a stall is bounded
    // by the window. The bound is tight: a livelock, not slow progress, trips it.
    core.sequencer.capacity().saturating_add(1)
}

/// Parks `sequence` on its first unresolved predecessor and returns `true`;
/// `false` means every predecessor already resolved.
///
/// The claim cannot precede this gate. `Durable -> Inserting` means "this
/// publisher owns the generation's progress", and the tracker's cursor skips
/// `Inserting` until `Published`; a generation that claimed and then waited for
/// a predecessor would park a slot the prefix can no longer cross. The gate
/// must also take lower-numbered slot guards and release them before the claim
/// takes this generation's guard, which is what keeps slot guards ascending.
///
/// Every re-check under the predecessor's guard must use the generation-aware
/// [`Sequencer::resolved`], not [`Sequencer::resolution`]: a slot whose
/// generation was recycled returns `None` from `resolution` even though the
/// sequence itself resolved before the recycle. The fast check above the guard
/// already uses `resolved`, so the two must agree; a generation-blind re-check
/// would park this dependent on the new generation that now owns the recycled
/// slot, record an edge no predecessor resolution consumes, and push the
/// dependent on an unrelated generation.
///
/// One edge per predecessor per generation: the tracker and the owning worker
/// both run this gate before the claim arbitrates, so the second attempt must
/// not append a second edge.
fn park_on_predecessor(
    counters: Option<&LiveNvmeCounters>,
    core: &WriteCore,
    sequence: u64,
) -> Result<bool, LocalDbError> {
    let predecessors: SmallVec<[u64; 8]> = core
        .sequencer
        .slot(sequence)
        .data
        .lock()
        .predecessors
        .iter()
        .copied()
        .collect();
    for predecessor in predecessors {
        loop {
            if core.sequencer.resolved(predecessor) {
                break;
            }
            let mut pred_data = core.sequencer.slot(predecessor).data.lock();
            // Generation aware: a recycled slot proves the sequence resolved
            // even though `resolution` cannot name a state for it.
            if core.sequencer.resolved(predecessor) {
                drop(pred_data);
                continue;
            }
            // One edge per predecessor per generation: the tracker and the
            // owning worker both run this gate before the claim arbitrates, so
            // the second attempt must not append a second edge. The check is
            // under the predecessor's guard, so the other append is either
            // visible here or ordered after this one.
            if pred_data.dependents.contains(&sequence) {
                return Ok(true);
            }
            pred_data.dependents.push(sequence);
            // Mailbox depth evidence (design §5.10): the per-slot dependent
            // list this registration grew. Gauge peak.
            if let Some(counters) = counters {
                counters.record_dependent_mailbox(pred_data.dependents.len() as u64);
            }
            return Ok(true);
        }
    }
    Ok(false)
}

impl PublisherShared {
    pub(in crate::distributed::remote_db) fn resident_bytes(&self) -> usize {
        self.resident_bytes.load(Ordering::Relaxed)
    }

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

impl Drop for HarvestGuard<'_> {
    fn drop(&mut self) {
        // Release: the bounded quiescence wait in `drain_and_stop` loads
        // Acquire, so observing zero orders after this harvester's last
        // slot touch (rustguides #ed2df6, The Rustonomicon: atomic
        // ordering hand-offs).
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Records one frame's `publish_one` wall time on every exit path, as the
/// actor's busy sample records one pass. Evidence only.
struct PublishOneTimer<'a> {
    started: Instant,
    counters: Option<&'a LiveNvmeCounters>,
}

impl<'a> PublishOneTimer<'a> {
    fn new(counters: Option<&'a LiveNvmeCounters>) -> Self {
        Self {
            started: Instant::now(),
            counters,
        }
    }
}

impl Drop for PublishOneTimer<'_> {
    fn drop(&mut self) {
        if let Some(counters) = self.counters {
            counters.record_publish_one(super::super::elapsed(self.started));
        }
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

/// Result of inspecting a slot after its caller consumed a handoff.
enum HandoffClaim {
    Claimed(DurableBatch, Box<SlotPublication>),
    Retry,
    Outcome(Result<BatchVersion, LocalDbError>),
}

enum CallerWaitStep {
    Outcome(Result<BatchVersion, LocalDbError>),
    Handoff(Option<Resolution>),
    Wait,
}

/// Returns the admission charge copied under the slot guard. It owns only a
/// local value and a reference to the core, so slot reuse cannot change it.
pub(super) struct ChargeToken<'a> {
    core: &'a WriteCore,
    charge: Option<TerminalCharge>,
}

impl<'a> ChargeToken<'a> {
    pub(super) fn new(core: &'a WriteCore, charge: TerminalCharge) -> Self {
        Self {
            core,
            charge: Some(charge),
        }
    }
}

impl Drop for ChargeToken<'_> {
    fn drop(&mut self) {
        let Some(charge) = self.charge.take() else {
            return;
        };
        let TerminalCharge {
            partition,
            batches,
            records,
            unfinished,
            terminal,
        } = charge;
        let partition_error = partition.and_then(|partition| {
            self.core
                .admission
                .release_partition(partition, batches, records)
                .err()
        });
        // Both parts are attempted independently: the unfinished return is
        // the CrossOwner PR1 hook point and must run even after a partition
        // return error.
        self.core.return_unfinished(unfinished, terminal);
        // The charge token is dropped outside every slot lock, so a fail-stop
        // here cannot deadlock.
        if let Some(error) = partition_error {
            self.core.begin_failure(&error);
            self.core.finish_failure();
        }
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

/// What the actor's pre-park wait returned.
enum ControlWait {
    /// A control message, taken by the spin or by the blocking receive.
    Message(ControlMsg),
    /// The owner set the shutdown flag during the spin.
    Shutdown,
    /// Every control sender dropped.
    Closed,
}

/// The control receiver the actor thread takes at spawn. The publication state
/// is already in [`PublisherShared`]: a harvester may publish before the actor
/// thread starts.
struct PendingActor {
    inbox: mpsc::Receiver<ControlMsg>,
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
    /// state into the publication lock; the thread starts in [`Self::spawn`],
    /// which needs the finished `Arc<WriteCore>` for its weak reference.
    pub(in crate::distributed::remote_db) fn new(
        config: &RemoteDatabaseConfig,
        counters: Option<Arc<LiveNvmeCounters>>,
        floor: Arc<PublishedFloor>,
        range: Arc<RangeGate>,
        mut state: PublisherState,
    ) -> Self {
        let timeout = config.timeout;
        // The tracker wakes on backlog, not per frame: capacity/4 published
        // generations uncrossed, at least one. (concurrent.rs pins the
        // sequencer capacity to max_pending_batches.)
        let wake_k = (config.max_pending_batches / 4).max(1);
        let (control, inbox) = mpsc::sync_channel(CONTROL_CAPACITY);
        // The retry window lives outside the publication state behind its own
        // short lock, so a harvester pushes and the tracker evicts without the
        // publication lock. The move keeps the recovered window intact: ring
        // and index travel together.
        let recent = std::mem::replace(&mut state.recent, ReceiptWindow::new());
        // The cold fencing snapshot starts from the recovered state; the
        // tracker swaps it on fence/trim changes.
        let epochs = ArcSwap::from(Arc::new(FencingSnapshot {
            retained_epochs: state.retained_epochs.clone(),
            positions: state.positions.clone(),
        }));
        let resident_bytes = recent.resident_bytes();
        let shared = Arc::new(PublisherShared {
            floor,
            range,
            state: Mutex::new(state),
            recent: Mutex::new(recent),
            epochs,
            resident_bytes: AtomicUsize::new(resident_bytes),
            counters,
            shut: AtomicBool::new(false),
            fail_requested: AtomicBool::new(false),
            exited: AtomicBool::new(false),
            harvesters_in_flight: AtomicUsize::new(0),
            handoff_in_flight: AtomicUsize::new(0),
            dispatch_needed: AtomicBool::new(false),
            cursor_backlog: AtomicUsize::new(0),
            cursor_wake_k: wake_k,
            park_state: AtomicUsize::new(PARK_STATE_LINGERING),
            linger: Duration::from_micros(config.tracker_linger_us),
            published_seq: AtomicU64::new(0),
            seq_at_pass_start: AtomicU64::new(0),
            cold_waiters: AtomicUsize::new(0),
            control_wake: control.clone(),
        });
        let pending = PendingActor { inbox };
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
        self.shared.harvesters_in_flight.load(Ordering::Acquire)
    }

    /// Test-only: a second dispatch of one sequence, as a duplicate worklist
    /// entry or a racing resolver makes.
    #[cfg(test)]
    pub(super) fn redispatch(&self, core: &WriteCore, sequence: u64) -> Result<bool, LocalDbError> {
        self.publish_sequence(core, sequence, &mut SmallVec::new(), false, true)
    }

    /// Test-only: the request a caller's dependent dispatch raises.
    #[cfg(test)]
    pub(super) fn request_dispatch(&self) {
        self.shared.dispatch_needed.store(true, Ordering::Release);
        self.wake();
    }

    /// The retry window's probe index.
    pub(in crate::distributed::remote_db) fn receipt_probe(&self) -> Arc<ReceiptIndex> {
        self.shared.recent.lock().probe()
    }

    /// Publishes one harvested frame on the calling thread (parallel mode):
    /// the design's harvester, steps 1-9 per sequence. Each receipt is
    /// validated (Ready->Durable), the dependency gate registers the sequence
    /// on any unresolved predecessor, fencing admission runs against the cold
    /// ArcSwap snapshot, a bounded CAS claims the generation
    /// (Durable->Inserting), the row inserts, a second CAS releases it
    /// (Inserting->Published), the outcome installs and wakes under the slot
    /// guard, the retry window pushes and the in-flight entry retires, and
    /// resolved dependents go onto a bounded worklist. Each sequence publishes
    /// exactly once: the claim CAS has one winner and the losers do nothing.
    ///
    /// Lock order: the caller may hold its `Client` mutex and the sealer
    /// token; this takes only leaf locks — the sequencer slot guard, the
    /// dependency shards, the retry-window short lock and the row shards — and
    /// never the publication lock or the owner `Client`. The off-path tracker
    /// advances the global prefix, floor and cut on its own thread.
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
        let _in_flight = HarvestGuard(&self.shared.harvesters_in_flight);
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
        let mut work: SmallVec<[u64; 16]> = SmallVec::new();
        let mut worker_applied = false;
        for (sequence, durable) in receipts {
            if let Err(error) = self.validate_one(core, owner, sequence, durable) {
                core.begin_failure(&error);
                core.finish_failure();
                return PublishOutcome::Discarded;
            }
            match self.publish_sequence(core, sequence, &mut work, false, true) {
                Ok(applied) => worker_applied |= applied,
                Err(error) => {
                    core.begin_failure(&error);
                    core.finish_failure();
                    return PublishOutcome::Discarded;
                }
            }
        }
        match self.drain_work(core, &mut work) {
            Ok(applied) => worker_applied |= applied,
            Err(error) => {
                core.begin_failure(&error);
                core.finish_failure();
                return PublishOutcome::Discarded;
            }
        }
        if worker_applied && let Some(counters) = &self.shared.counters {
            counters.record_inline_install();
        }
        PublishOutcome::Published
    }

    /// Validates one receipt and marks its generation durable, exactly as
    /// `validate_receipts` does for a single receipt: the admission window and
    /// the slot identity must match, then Ready->Durable and the receipt is
    /// stored for the insert.
    fn validate_one(
        &self,
        core: &WriteCore,
        owner: u32,
        sequence: u64,
        durable: DurableBatch,
    ) -> Result<(), LocalDbError> {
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
        let mut data = slot.data.lock();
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

    /// Publishes one durable sequence: `DropCells` barrier check, dependency
    /// gate, fencing admission, claim, insert, release CAS, outcome install
    /// and wake, retry-window push and in-flight retire. Resolved dependents
    /// are pushed onto `work` for the caller's bounded worklist, so a
    /// dependency chain is iterative, not recursive. `Ok(())` covers "published
    /// now", "registered as a dependent", "deferred behind the barrier",
    /// "held back for the tracker's range re-arm" and "lost the claim" alike.
    ///
    /// Parallel publication does not finalize the generation here: the
    /// tracker's cursor calls `complete_resolve` at its crossing, so the
    /// FINALIZED bit — and with it ring-slot reuse — stays behind the cursor
    /// (advisory 2026-12-08). This function's last slot touch is the
    /// dependent claim under the first guard hold, before the tracker can
    /// observe `Published` and finalize.
    ///
    /// `at_barrier` is true only for the tracker's re-arm of a fresh
    /// `DropCells` barrier's own sequence: the contiguous prefix has reached
    /// it, so the hold below does not apply. Harvesters always pass `false`.
    fn publish_sequence(
        &self,
        core: &WriteCore,
        sequence: u64,
        work: &mut SmallVec<[u64; 16]>,
        at_barrier: bool,
        allow_inline: bool,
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
            if sequence > range {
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
        // (2) Dependency gate: same-key order. A sequence publishes only after
        // every predecessor resolves; otherwise it registers on the first
        // unresolved predecessor and stops.
        if self.gate_dependencies(core, sequence)? {
            return Ok(false);
        }
        let slot = core.sequencer.slot(sequence);
        // The guard is constructed before the slot lock: declaration order
        // drops the lock first on unwind, and `finish_failure` locks every
        // slot, so a guard dropped while `slot.data` is held would deadlock.
        let mut apply_guard = allow_inline.then(|| ApplyGuard::new(core, sequence));
        let payload = {
            let mut data = slot.data.lock();
            if core.sequencer.generation(sequence) != Some(sequence)
                || core.sequencer.resolution(sequence) != Some(Resolution::Durable)
            {
                Ok(None)
            } else if data.caller_applies && data.waiting {
                if !data.handoff {
                    data.handoff = true;
                    self.shared.handoff_in_flight.fetch_add(1, Ordering::AcqRel);
                    slot.turn_ready.store(true, Ordering::Release);
                    slot.done.notify_all();
                }
                Ok(None)
            } else if data.handoff {
                Ok(None)
            } else if !allow_inline {
                // The caller's dispatch may not apply another generation.
                // Mark the tracker so its next pass scans the active window
                // and applies this generation (or hands it to a waiting
                // caller) itself.
                // Release pairs with the tracker's AcqRel swap of this flag:
                // its later slot reads observe the caller's dispatch state.
                self.shared.dispatch_needed.store(true, Ordering::Release);
                self.wake();
                Ok(None)
            } else {
                match core.sequencer.claim(sequence) {
                    Err(error) => Err(error),
                    Ok(false) => {
                        if let Some(counters) = &self.shared.counters {
                            counters.record_claim_contention();
                        }
                        Ok(None)
                    }
                    Ok(true) => {
                        if data.receipt.is_none() {
                            Err(LocalDbError::new("durable slot has no receipt"))
                        } else {
                            match data.publication.take() {
                                Some(publication)
                                    if data.last_mutation == Some(publication.last_mutation) =>
                                {
                                    Ok(data.receipt.map(|durable| (durable, publication)))
                                }
                                Some(_) => Err(LocalDbError::new(
                                    "publication mutation frontier differs from its slot",
                                )),
                                None => Err(LocalDbError::new(
                                    "durable slot has no publication payload",
                                )),
                            }
                        }
                    }
                }
            }
        };
        let payload = match payload {
            Ok(Some(payload)) => payload,
            Ok(None) => {
                if let Some(guard) = apply_guard.as_mut() {
                    guard.disarm();
                }
                return Ok(false);
            }
            Err(error) => {
                if let Some(guard) = apply_guard.as_mut() {
                    guard.disarm();
                }
                return Err(error);
            }
        };
        let Some(apply_guard) = apply_guard else {
            return Err(LocalDbError::new(
                "claimed publication lost its apply guard",
            ));
        };
        self.apply_claimed(
            core,
            sequence,
            payload.0,
            payload.1,
            apply_guard,
            work,
            false,
        )?;
        Ok(true)
    }

    /// Applies one generation whose claim this thread won. The armed guard is
    /// released only after the outcome, retry window, cache warm and dependent
    /// dispatch finish; any error releases the slot guard first and fail-stops.
    #[allow(clippy::too_many_arguments)] // The claimed payload and its guard are moved, not copied.
    fn apply_claimed(
        &self,
        core: &WriteCore,
        sequence: u64,
        durable: DurableBatch,
        publication: SlotPublication,
        mut guard: ApplyGuard<'_>,
        work: &mut SmallVec<[u64; 16]>,
        caller_mode: bool,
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
        let result = self.apply_claimed_inner(core, sequence, durable, publication, work);
        match result {
            Ok(version) => {
                if caller_mode {
                    // The caller dispatches its dependents while the guard
                    // stays armed, but never applies another batch. A
                    // dependent with a waiting caller receives a handoff;
                    // every other dependent is left for the tracker. The
                    // caller's own installed outcome wins even if the
                    // dispatch fails and fail-stops the database.
                    if let Err(error) = self.dispatch_dependents(core, work) {
                        let failure = LocalDbError::unknown(version, error);
                        guard.fail(&failure);
                        return Ok(version);
                    }
                    guard.disarm();
                    Ok(version)
                } else {
                    if let Err(error) = self.drain_work(core, work) {
                        let failure = LocalDbError::unknown(version, error);
                        guard.fail(&failure);
                        return Err(failure);
                    }
                    guard.disarm();
                    Ok(version)
                }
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

    /// Dispatches resolved dependents from a caller's publication without
    /// applying any of them. A dependent with a waiting caller receives a
    /// handoff through `publish_sequence`; a dependent without one is left for
    /// the tracker, which `publish_sequence` wakes through the shared request
    /// flag.
    fn dispatch_dependents(
        &self,
        core: &WriteCore,
        work: &mut SmallVec<[u64; 16]>,
    ) -> Result<(), LocalDbError> {
        let mut discarded: SmallVec<[u64; 16]> = SmallVec::new();
        while let Some(sequence) = work.pop() {
            #[cfg(test)]
            {
                let (fail, panic_here) = {
                    let mut hooks = core.test_hooks.lock();
                    let fail = hooks.fail_dependent_dispatch == Some(sequence);
                    if fail {
                        hooks.fail_dependent_dispatch = None;
                    }
                    let panic_here = hooks.panic_dependent_dispatch == Some(sequence);
                    if panic_here {
                        hooks.panic_dependent_dispatch = None;
                    }
                    (fail, panic_here)
                };
                if panic_here {
                    panic!("injected dependent dispatch panic");
                }
                if fail {
                    return Err(LocalDbError::new("injected dependent dispatch failure"));
                }
            }
            self.publish_sequence(core, sequence, &mut discarded, false, false)?;
        }
        Ok(())
    }

    /// Claims a durable slot whose handoff the caller already consumed. The
    /// caller's `ApplyGuard` is armed before this call and owns the unwind
    /// cleanup; this method holds `slot.data` only while it inspects or claims.
    fn claim_handoff(&self, core: &WriteCore, sequence: u64) -> Result<HandoffClaim, LocalDbError> {
        let slot = core.sequencer.slot(sequence);
        let version = BatchVersion {
            epoch: core.epoch,
            sequence,
        };
        let mut data = slot.data.lock();
        if core.sequencer.generation(sequence) != Some(sequence) {
            return Ok(HandoffClaim::Outcome(Err(LocalDbError::unknown(
                version,
                "write slot generation changed",
            ))));
        }
        if core.sequencer.resolution(sequence) != Some(Resolution::Durable) {
            return Ok(if data.outcome.is_some() {
                HandoffClaim::Outcome(outcome_from_slot(&data, version))
            } else {
                HandoffClaim::Retry
            });
        }
        match core.sequencer.claim(sequence) {
            Err(error) => Err(error),
            Ok(false) => {
                if let Some(counters) = &self.shared.counters {
                    counters.record_claim_contention();
                }
                Ok(HandoffClaim::Retry)
            }
            Ok(true) => {
                #[cfg(test)]
                {
                    let panic_here = {
                        let mut hooks = core.test_hooks.lock();
                        let panic_here = hooks.panic_after_claim == Some(sequence);
                        if panic_here {
                            hooks.panic_after_claim = None;
                        }
                        panic_here
                    };
                    if panic_here {
                        panic!("injected claim panic");
                    }
                }
                let payload = match (data.receipt, data.publication.take()) {
                    (Some(durable), Some(publication))
                        if data.last_mutation == Some(publication.last_mutation) =>
                    {
                        Some((durable, publication))
                    }
                    _ => None,
                };
                let Some((durable, publication)) = payload else {
                    return Err(LocalDbError::new("handoff lost its publication payload"));
                };
                data.caller_claimed = true;
                Ok(HandoffClaim::Claimed(durable, Box::new(publication)))
            }
        }
    }

    fn apply_claimed_inner(
        &self,
        core: &WriteCore,
        sequence: u64,
        durable: DurableBatch,
        SlotPublication { batch, routing, .. }: SlotPublication,
        work: &mut SmallVec<[u64; 16]>,
    ) -> Result<BatchVersion, LocalDbError> {
        let _timer = PublishOneTimer::new(self.shared.counters.as_deref());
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
        routing
            .publish(&batch, durable, &core.table)
            .map_err(LocalDbError::component)?;
        #[cfg(test)]
        crate::failpoints::write_model::boundary("publication_after");
        let slot = core.sequencer.slot(sequence);
        let version = batch.version();
        let (keys, dependents, charge, backlog) = {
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
            let charge = data.capture_terminal(TerminalTag::Published);
            let backlog = self.shared.cursor_backlog.fetch_add(1, Ordering::SeqCst) + 1;
            self.shared.published_seq.fetch_add(1, Ordering::SeqCst);
            slot.done.notify_all();
            (
                std::mem::take(&mut data.keys),
                std::mem::take(&mut data.dependents),
                charge,
                backlog,
            )
        };
        // Move the dependents out before cache warm: a post-publication warm
        // failure fail-stops the database, and the worklist/memory must still
        // own the list until the failure sweep installs Unknown outcomes.
        work.extend(dependents);
        let token = charge.map(|charge| ChargeToken::new(core, charge));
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
        drop(token);
        #[cfg(test)]
        if core.test_hooks.lock().panic_after_published == Some(sequence) {
            panic!("injected post-publication panic");
        }
        #[cfg(test)]
        let suppress_wakes = core.test_hooks.lock().suppress_backlog_wakes;
        #[cfg(not(test))]
        let suppress_wakes = false;
        if !suppress_wakes
            && (backlog >= self.shared.cursor_wake_k
                || self.shared.cold_waiters.load(Ordering::Acquire) > 0)
        {
            self.wake();
        }
        if !suppress_wakes
            && self.shared.park_state.load(Ordering::SeqCst) == PARK_STATE_INDEFINITELY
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
        core.dependencies.remove(&keys, sequence);
        self.shared.recent.lock().push(super::super::RecentReceipt {
            id: batch.id(),
            version,
            digest: batch.digest(),
        });
        core.in_flight.retire(batch.id().operation, sequence);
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
        let mut work: SmallVec<[u64; 16]> = SmallVec::new();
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
            let mut consumed_handoff = false;
            let step = {
                let mut data = slot.data.lock_parking();
                let resolution = core.sequencer.resolution(version.sequence);
                if core.sequencer.generation(version.sequence) != Some(version.sequence) {
                    CallerWaitStep::Outcome(Err(LocalDbError::unknown(
                        version,
                        "write slot generation changed",
                    )))
                } else if data.handoff {
                    data.handoff = false;
                    data.waiting = false;
                    consumed_handoff = true;
                    slot.turn_ready.store(false, Ordering::Relaxed);
                    CallerWaitStep::Handoff(resolution)
                } else if data.outcome.is_some() {
                    CallerWaitStep::Outcome(outcome_from_slot(&data, version))
                } else if Instant::now() >= deadline {
                    data.waiting = false;
                    CallerWaitStep::Outcome(Err(LocalDbError::unknown(
                        version,
                        "write outcome not resolved before deadline",
                    )))
                } else {
                    #[cfg(test)]
                    {
                        core.test_hooks.lock().caller_parks += 1;
                    }
                    let _ = slot.done.wait_until(&mut data, deadline);
                    #[cfg(test)]
                    {
                        core.test_hooks.lock().caller_wakes += 1;
                    }
                    CallerWaitStep::Wait
                }
            };
            // Declared before the apply guard, so it drops after it: the
            // count stays until the outcome or the fail-stop.
            let _handoff = consumed_handoff.then(|| HarvestGuard(&self.shared.handoff_in_flight));
            match step {
                CallerWaitStep::Outcome(outcome) => return outcome,
                CallerWaitStep::Wait => continue,
                CallerWaitStep::Handoff(resolution) => {
                    if resolution != Some(Resolution::Durable) {
                        if let Some(outcome) = self.installed_outcome(core, version.sequence) {
                            return outcome;
                        }
                        continue;
                    }
                    // Built after the phase-one slot lock is released and
                    // before claim_handoff takes the slot lock again, so the
                    // lock always drops before this guard on unwind.
                    let mut apply_guard = ApplyGuard::new(core, version.sequence);
                    match self.claim_handoff(core, version.sequence) {
                        Ok(HandoffClaim::Claimed(durable, publication)) => {
                            self.apply_claimed(
                                core,
                                version.sequence,
                                durable,
                                *publication,
                                apply_guard,
                                &mut work,
                                true,
                            )?;
                            return Ok(version);
                        }
                        Ok(HandoffClaim::Retry) => {
                            apply_guard.disarm();
                        }
                        Ok(HandoffClaim::Outcome(outcome)) => {
                            apply_guard.disarm();
                            return outcome;
                        }
                        Err(error) => {
                            apply_guard.disarm();
                            let failure = LocalDbError::unknown(version, error);
                            let installed = self.installed_outcome(core, version.sequence);
                            core.begin_failure(&failure);
                            core.finish_failure();
                            return match installed {
                                Some(outcome) => outcome,
                                None => Err(failure),
                            };
                        }
                    }
                }
            }
        }
    }

    /// Cleanup for a caller that exits before consuming its handoff.
    pub(super) fn abandon_window_sequence(&self, core: &WriteCore, sequence: u64) {
        let slot = core.sequencer.slot(sequence);
        let mut handoff_resolution = None;
        {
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
                slot.turn_ready.store(false, Ordering::Relaxed);
                handoff_resolution = Some(resolution);
            } else if data.waiting {
                data.waiting = false;
            }
        }
        let Some(resolution) = handoff_resolution else {
            return;
        };
        let _handoff = HarvestGuard(&self.shared.handoff_in_flight);
        if resolution != Some(Resolution::Durable) {
            return;
        }
        // Created with the phase-one slot lock already dropped; on unwind the
        // claim's slot lock drops before this guard.
        let mut apply_guard = ApplyGuard::new(core, sequence);
        match self.claim_handoff(core, sequence) {
            Ok(HandoffClaim::Claimed(durable, publication)) => {
                let mut work = SmallVec::new();
                let _ = self.apply_claimed(
                    core,
                    sequence,
                    durable,
                    *publication,
                    apply_guard,
                    &mut work,
                    true,
                );
            }
            Ok(HandoffClaim::Retry | HandoffClaim::Outcome(_)) => {
                apply_guard.disarm();
            }
            Err(error) => {
                apply_guard.disarm();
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
        }
    }

    /// The dependency gate: `true` when `sequence` registered itself as a
    /// dependent of an unresolved predecessor (same-key order) and must stop.
    /// Registration takes the predecessor's slot guard and rechecks the
    /// predecessor's state under it, so a predecessor that resolves between the
    /// fast check and the registration is never missed: the resolver claims
    /// dependents under the same guard. The predecessor list is copied to the
    /// stack so the gate takes predecessor guards without nesting them inside
    /// this sequence's own slot guard.
    fn gate_dependencies(&self, core: &WriteCore, sequence: u64) -> Result<bool, LocalDbError> {
        park_on_predecessor(self.shared.counters.as_deref(), core, sequence)
    }

    /// Drains the dependent worklist. Each entry re-runs the dependency gate,
    /// so a dependent whose other predecessors are still unresolved registers
    /// on them instead of publishing. A run of pops that publish nothing walks
    /// dependency edges; one longer than the stall bound is an invariant
    /// violation and fail-stops, as in the default pass.
    fn drain_work(
        &self,
        core: &WriteCore,
        work: &mut SmallVec<[u64; 16]>,
    ) -> Result<bool, LocalDbError> {
        let bound = publication_stall_bound(core);
        let mut pops = 0usize;
        let mut published = 0usize;
        let mut since_publish = 0usize;
        let mut stalled_high = 0usize;
        while let Some(sequence) = work.pop() {
            // A pop publishes nothing when the durable generation is still
            // parked on another predecessor: each time an earlier same-key
            // predecessor resolves, the generation is pushed again and the gate
            // parks it on the next unresolved one. One generation can be popped
            // at most once per member key before it publishes, so a stall that
            // never publishes is bounded by the dependency edges in the window.
            // A pass over a stream of admitted generations may publish without
            // limit, which is why the guard counts pops since the last
            // publication, not pops in total.
            if since_publish >= bound {
                return Err(LocalDbError::new(format!(
                    "publication dependency work exceeded the admitted window: \
                     pops={pops} published={published} since_publish={since_publish} \
                     bound={bound} capacity={}",
                    core.sequencer.capacity()
                )));
            }
            pops += 1;
            if self.publish_sequence(core, sequence, work, false, true)? {
                published += 1;
                since_publish = 0;
            } else {
                since_publish += 1;
                stalled_high = stalled_high.max(since_publish);
            }
        }
        #[cfg(test)]
        core.note_publication_pops(pops, published, stalled_high);
        Ok(published > 0)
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
            .spawn(move || actor.run(pending.inbox))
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
    batch: CompleteBatch,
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
    fn run(self, control: mpsc::Receiver<ControlMsg>) {
        // Every way out of this function, panic included, confirms the exit.
        let _exit = ExitGuard(Arc::clone(&self.shared));
        loop {
            if self.shared.shut.load(Ordering::Acquire) {
                // A stop that reached the flag: drain what is left, then exit.
                let mut state = self.shared.state.lock();
                self.drain_and_stop(None, &mut state);
                break;
            }
            let mut drained: SmallVec<[ControlMsg; 8]> = SmallVec::new();
            match self.wait_control(&control) {
                ControlWait::Message(message) => drained.push(message),
                // The shutdown flag is checked again at the loop top, which
                // runs the drain-and-stop path.
                ControlWait::Shutdown => continue,
                // Every control sender dropped: the owner is gone.
                ControlWait::Closed => break,
            }
            let mut state = self.shared.state.lock();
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
            for message in drained {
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
                        // Swap the live retry window into `state.recent` so the
                        // inspection closure sees and may edit it, then swap
                        // it back. The shared lock serialises harvester pushes,
                        // and no path takes the state lock under the window
                        // lock, so there is no cycle.
                        let mut window = self.shared.recent.lock();
                        std::mem::swap(&mut state.recent, &mut *window);
                        apply(&mut state);
                        std::mem::swap(&mut state.recent, &mut *window);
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
                // cursor) and the retry window's resident bytes.
                if let Some(counters) = &self.shared.counters {
                    counters.record_tracker_lag(
                        core.sequencer.next().saturating_sub(state.published_next),
                    );
                }
                self.shared.resident_bytes.store(
                    self.shared.recent.lock().resident_bytes(),
                    Ordering::Relaxed,
                );
            }
            // The Capture replies deferred in the drain loop are answered here,
            // after this turn's tracker pass, so a checkpoint records the cut
            // the pass advanced.
            for reply in capture_replies {
                let _ = reply.send(capture(&state));
            }
            drop(state);
        }
        // The owner is gone or stopped: nothing else can be published.
        self.shared.floor.fail();
    }

    /// Waits for one control message: a bounded spin, then the blocking
    /// receive exactly as before. The spin skips the park-to-wake latency (see
    /// [`PUBLICATION_ACTOR_SPIN_BUDGET`]) and consumes nothing but a message,
    /// so it is cancellation safe.
    fn wait_control(&self, control: &mpsc::Receiver<ControlMsg>) -> ControlWait {
        let started = Instant::now();
        let mut spins = 0u32;
        loop {
            match control.try_recv() {
                Ok(message) => {
                    if let Some(counters) = &self.shared.counters {
                        counters.record_actor_spin_hit();
                    }
                    return ControlWait::Message(message);
                }
                Err(mpsc::TryRecvError::Disconnected) => return ControlWait::Closed,
                Err(mpsc::TryRecvError::Empty) => {}
            }
            // The owner sets this before it wakes the actor, so a stop never
            // waits out the budget.
            if self.shared.shut.load(Ordering::Acquire) {
                return ControlWait::Shutdown;
            }
            if spins == PUBLICATION_ACTOR_SPIN_CHUNK {
                if started.elapsed() >= PUBLICATION_ACTOR_SPIN_BUDGET {
                    return self.block_control(control);
                }
                spins = 0;
            }
            spins += 1;
            std::hint::spin_loop();
        }
    }

    /// The pre-spin behaviour: a timed linger park first, then a blocking park.
    /// After a pass that left the backlog empty the tracker parks with the
    /// linger timeout rather than blocking immediately, so a lone write on an
    /// idle database is crossed within about the window with no waiter
    /// registered. Only a linger window with no new publication commits to the
    /// indefinite park, which the harvester's CAS then wakes exactly once. Zero
    /// linger keeps the single blocking receive. Counted as a park fallback
    /// because the spin found nothing.
    fn block_control(&self, control: &mpsc::Receiver<ControlMsg>) -> ControlWait {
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

    /// Test rendezvous, taken after the wake and under the publication lock,
    /// before anything is consumed. The hook is one-shot, so the actor runs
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
            let deadline = Instant::now() + core.config.timeout;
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
            let _ = advance_cursor(&core, state, &mut credits, &self.shared.cursor_backlog);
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
/// publication), under the publication lock. Scans from `published_next`,
/// bounded by the sequencer capacity: a `Published` sequence is crossed under
/// its slot guard — the harvester installed its outcome, claimed its
/// dependents and wrote `pending` before the Release CAS, and the guard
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
    backlog: &AtomicUsize,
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
                // The crossing retired this published generation: one fewer
                // backlog entry.
                backlog.fetch_sub(1, Ordering::AcqRel);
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

/// One off-path tracker pass, under the publication lock: advance the cursor
/// over the resolved prefix, honor the `DropCells` barrier (release + re-run
/// of the deferred suffix, re-arm of the range's own sequence), and run
/// released dependents through the harvester worklist. Bounded: at most three
/// barrier passes, each bounded by the sequencer capacity.
fn tracker_pass(
    shared: &PublisherShared,
    core: &WriteCore,
    state: &mut PublisherState,
) -> TrackerOutcome {
    let mut credits = 0usize;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut work: SmallVec<[u64; 16]> = SmallVec::new();
        for _pass in 0..3 {
            advance_cursor(core, state, &mut credits, &shared.cursor_backlog)?;
            // A caller dispatches its resolved dependents without applying
            // them: dependents with waiting callers receive a handoff in that
            // dispatch, and the rest are published here on the tracker. The
            // scan is bounded by the active window and runs only after such a
            // dispatch request, not on every tracker pass.
            if shared.dispatch_needed.swap(false, Ordering::AcqRel) {
                let start = core.sequencer.reuse_next();
                // `end` before the barrier: a sequence above an armed range
                // below `end` was allocated after the range, so the gate lock
                // shows that range. Those sequences are the barrier's: a
                // second publish would defer them twice and overflow it.
                let end = core.sequencer.next();
                let end = shared.range.sequence().map_or(end, |range| end.min(range));
                for sequence in start..end {
                    if core.sequencer.resolution(sequence) == Some(Resolution::Durable) {
                        core.publisher
                            .publish_sequence(core, sequence, &mut work, false, true)?;
                    }
                }
            }
            // Publishing the range does not cross it: the cursor must advance
            // past the range on one more pass to release the deferred suffix,
            // and the worklist can be empty when the range has no dependents.
            // Force that pass so a suffix cannot strand behind the armed range
            // with no wake source left.
            let mut range_published = false;
            match shared.range.sequence() {
                // The range published: release it and requeue its suffix.
                Some(range) if state.published_next > range => {
                    if let Some(deferred) = shared.range.release() {
                        work.extend(deferred);
                    }
                }
                // The lower prefix became contiguous with the range
                // durable: the tracker publishes the range itself.
                Some(range)
                    if state.published_next == range
                        && core.sequencer.resolution(range) == Some(Resolution::Durable) =>
                {
                    core.publisher
                        .publish_sequence(core, range, &mut work, true, true)?;
                    range_published = true;
                }
                _ => {}
            }
            if work.is_empty() && !range_published {
                break;
            }
            let _ = core.publisher.drain_work(core, &mut work)?;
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
                let prepared = core
                    .read_cache
                    .prepare_post_publish(identity, keyspace.0, value);
                core.read_cache.insert_prepared(prepared);
            }
        }
    }
    #[cfg(test)]
    {
        core.test_hooks.lock().warmed_batches += 1;
    }
    Ok(())
}

impl WriteCore {
    /// Terminal hook for the unfinished-work charge: one call per version with
    /// its terminal tag, after `slot.data` is released. The per-owner limits
    /// return their share here.
    pub(super) fn return_unfinished(&self, unfinished: usize, terminal: TerminalTag) {
        #[cfg(test)]
        self.test_hooks
            .lock()
            .terminal_returns
            .push((unfinished, terminal));
        #[cfg(not(test))]
        let _ = (unfinished, terminal);
    }

    /// Publishes one harvested frame on the calling owner worker.
    pub(super) fn on_durable(&self, owner: u32, receipts: Vec<(u64, DurableBatch)>) -> Offered {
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
