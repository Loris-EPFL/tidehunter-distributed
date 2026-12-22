//! Publication: one writer of [`PublisherState`] at a time, normally the actor.
//!
//! Publication is a total order over one global sequence space: the contiguous
//! prefix, the retry window's eviction order, the dependency map and the
//! checkpoint target all advance together. That is a state machine with one
//! writer, so the state sits behind a publication lock that only the actor and
//! an owner's inline fast path take. Callers observe the result through
//! [`PublishedFloor`](super::floor::PublishedFloor); cold paths (checkpoint
//! capture, relocation freeze, trim, callback starts, the published frontier,
//! metadata bytes, failure and stop) send a control request.
//!
//! Inline fast path: the owner worker that harvests a frame runs the actor's
//! receipt service step itself when it can do so without reordering
//! publication — it takes the publication lock by `try_lock`, drains the
//! queued receipts with the actor's own drain, appends its frame's message
//! last, and runs the one pass implementation on the burst
//! (`PublisherHandle::try_inline`). Otherwise it hands the frame to the actor
//! exactly as before. Both paths run the one pass implementation under the one
//! lock, so the order a caller can observe is the order of the publication
//! lock: the combined inline pass equals "enqueue, then one actor service turn
//! runs now", and the actor never drains a message without holding the lock.
//!
//! Channels and their bounds (owner: this module):
//!
//! | channel | producer → consumer | capacity | full policy |
//! |---|---|---|---|
//! | `receipts[owner]` | that owner's worker → actor | `RECEIPT_INBOX` messages, one per caller group of a harvested frame | applied before the seal: the worker reserves a slot per message from the owner's [`PublicationBudget`] and the receiving side returns the slot when it consumes the message — the actor's drain or an inline drain of the same function — while the inline frame's own message, which is never enqueued, returns its slot in the inline pass, so the inbox fills only from frames that were already submitted, and a reserved hand-off is never refused |
//! | `control` | cold callers and worker wakes → actor | `CONTROL_CAPACITY` | the caller waits with its deadline (`send_control`); `Wake` is coalescing, so a full inbox already guarantees a wake |
//!
//! Waiting: the actor spins on `try_recv` for at most
//! `PUBLICATION_ACTOR_SPIN_BUDGET` before it blocks on `control`, so a message
//! that arrives just after a pass does not pay the park-to-wake latency. The
//! spin only shortens that park; the coalescing `Wake` still ends a blocked
//! receive and the shutdown flag ends the spin at its next check.
//!
//! Shutdown: `ControlMsg::Stop` drains both inboxes, publishes what is still
//! durable, fails the floor so a leftover waiter cannot hang, replies and
//! exits; the owner joins the thread.
//!
//! Failure: `WriteCore::fail` publishes the fail-stop state with
//! `begin_failure` (atomic only, on the calling thread) and then asks this
//! thread to run `finish_failure`, the only other writer of slot outcomes. A
//! pass that fails runs the same sequence itself, after dropping its own slot
//! guards, so no two threads ever install outcomes for the same slot.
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
use super::completion::{PublicationBudget, PublicationPermit};
use super::core::{PendingExtent, PublisherState, WriteCore};
use super::floor::PublishedFloor;
use super::range::{Deferred, RangeGate, overflow_error};
use super::receipts::{ReceiptIndex, ReceiptWindow};
use super::sequencer::{Resolution, SlotPublication};
use crate::distributed::nvmeof::live_metrics::{InlineFallback, LiveNvmeCounters};
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Control requests the actor keeps queued. A full inbox means the actor is
/// behind a burst; the producer waits with its own deadline instead of growing
/// this queue.
const CONTROL_CAPACITY: usize = 64;
/// Receipt messages per owner. One message is one caller group of a harvested
/// frame; a frame holds its reserved slots from the seal until the actor
/// consumes its messages, so this bound must cover the largest leased window
/// the owner occupancy allows (`APPEND_COMMAND_WINDOW`, 31). Each frame carries
/// one message per caller group, so a frame with fewer groups than the window
/// leaves the rest for other frames; the owner worker caps one frame at the
/// room left (`PublicationBudget::available`). Derived from the window bound so
/// a larger control window can never silently shrink the frames in flight.
const RECEIPT_INBOX: usize = crate::distributed::tcp::APPEND_COMMAND_WINDOW + 1;
/// Receipt messages one publication pass consumes. Bounds how long a control
/// request waits behind a burst; a leftover is drained by the next pass before
/// the actor blocks.
const RECEIPT_BURST: usize = 8;
/// Bound of the deferred read-cache warm queue
/// (`publication_defer_finalize`). A full queue warms inline, so the bound
/// costs memory, never correctness: at most this many published batches are
/// held for a deferred warm.
const WARM_QUEUE_CAP: usize = 256;
/// The deferred finalize tail: sequences to notify and resolve, with the
/// batch version for the reply-queued timeline event. Non-empty only when
/// `publication_defer_finalize` is on and the pass succeeded.
type FinalizeTail = SmallVec<[(u64, BatchVersion); 8]>;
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

/// One harvested frame's receipts. Moved, never copied: `DurableBatch` is a
/// descriptor set (member address and digest), not the value bytes.
pub(in crate::distributed::remote_db) struct ReceiptMsg {
    owner: u32,
    receipts: Vec<(u64, DurableBatch)>,
    /// Hand-off time, for the publication-lag evidence.
    handed: Instant,
}

impl PublisherShared {
    /// Wakes every owner worker parked for receipt room: a failure or stop
    /// changes the waiter's closed predicate, and the releasing side then
    /// notifies each budget with the same SeqCst handshake as `release_slots`.
    fn notify_room_waiters(&self) {
        for budget in &self.budgets {
            budget.notify_waiter();
        }
    }
}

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
    /// The published prefix the view names: every batch below it is published
    /// or aborted, and every position in the view covers it.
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
    /// An allocation that never became owner READY: abort it under
    /// writer→publisher, release a range barrier it owns, requeue dependents.
    Abort {
        allocation: AbortedAllocation,
        error: LocalDbError,
        reply: mpsc::SyncSender<Result<(), LocalDbError>>,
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

/// What [`PublisherHandle::offer`] did with one frame's receipts.
pub(crate) enum Offered {
    Accepted,
    /// The owner's inbox is full. A producer that reserved its slots with
    /// [`PublisherHandle::try_reserve`] never sees this: it means the permit
    /// accounting and the channel disagree, so the owner worker fail-stops its
    /// stream instead of retaining the receipts.
    Retained(Vec<(u64, DurableBatch)>),
    /// The actor is gone, or the authority failed: the receipts are not needed,
    /// because every caller's outcome is already installed as unknown.
    Discarded,
}

/// Shared between the owner (`WriteCore`), the owner workers and the actor
/// thread.
///
/// Lock order at the types: an owner worker may hold its `Client` mutex (and
/// the owner queue/flight bookkeeping it covers) before it takes `state`, so
/// `Client → PublisherState → receipt receivers` is the one order the inline
/// fast path uses; the receivers lock is taken only by [`drain_receipts`],
/// under the publication lock. No holder of `state` may take a `Client` mutex
/// or an owner-queue/flight lock: the actor takes only slot-key shards,
/// admission and index locks (all leaf relative to this one), and it wakes a
/// worker through a channel `try_send` plus `unpark`, never through the
/// worker's `Client`.
pub(in crate::distributed::remote_db) struct PublisherShared {
    pub(super) floor: Arc<PublishedFloor>,
    pub(super) range: Arc<RangeGate>,
    /// Per-owner receipt-inbox capacity. The owner worker takes a token per
    /// message it will hand over before it seals a frame; the actor or an
    /// inline worker returns one token as it consumes a message (this module,
    /// `drain_receipts`), and the inline pass returns its own frame message's
    /// slot, which is never enqueued, after its pass. So the inbox fills only
    /// from frames that were already submitted, and a reserved hand-off is
    /// never refused.
    pub(super) budgets: Vec<Arc<PublicationBudget>>,
    /// The publication state. In serial mode the actor and an owner worker's
    /// inline fast path write it, and the lock makes one publication pass at a
    /// time. In parallel mode the actor is an off-path tracker and harvesters
    /// publish their own frames; the lock still makes one `PublisherState`
    /// writer at a time.
    state: Mutex<PublisherState>,
    /// Parallel publication mode flag (`config.parallel_publication`), fixed
    /// at open. When true, harvesters publish their own frames and the actor
    /// is an off-path tracker; when false, today's single-writer pass runs.
    parallel: bool,
    /// The retry window under parallel publication: moved out of
    /// `PublisherState.recent` at open behind its own short lock, so a
    /// harvester pushes and the tracker evicts without the publication lock.
    /// `None` in default mode, which keeps the window in `PublisherState`.
    recent: Option<Mutex<ReceiptWindow>>,
    /// The cold fencing snapshot harvesters admit against under parallel
    /// publication. The tracker swaps it on fence/trim changes; harvesters
    /// load it lock-free. Unused in default mode.
    epochs: ArcSwap<FencingSnapshot>,
    /// The receipt inboxes. The actor's service turn and an inline worker's
    /// combined pass drain them through the one [`drain_receipts`], under the
    /// publication lock: a message leaves an inbox exactly once, through that
    /// function.
    receipts: Mutex<Vec<mpsc::Receiver<ReceiptMsg>>>,
    /// Deferred read-cache warm entries under `publication_defer_finalize`:
    /// bounded by [`WARM_QUEUE_CAP`]; a full queue warms inline, so warm work
    /// is never lost, only moved off the publication lock. Entries left at
    /// shutdown are dropped with the publisher; the cache is derivative and
    /// starts empty after replay.
    warm: Mutex<VecDeque<Published>>,
    /// Receipt messages queued but not yet consumed by a pass (gauge).
    queue_depth: AtomicUsize,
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
    /// Parallel publication only: harvesters currently inside
    /// [`PublisherHandle::publish_one`], RAII-counted (inc before any
    /// claim, dec on every exit path, errors included). `drain_and_stop`'s
    /// bounded quiescence wait observes zero before it fails the floor.
    /// Unused in default mode.
    harvesters_in_flight: AtomicUsize,
    /// Parallel publication only: published generations the tracker's cursor
    /// has not crossed yet. Harvesters increment after the Release CAS;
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
    /// The actor holds the publication lock for its service turn (the drain
    /// plus the pass). Evidence only: `try_inline` reads it to name the reason
    /// its `try_lock` failed, so a drain is not counted as another inline
    /// publisher. Nothing orders against it.
    actor_draining: AtomicBool,
    /// Test rendezvous inside the pre-park spin: the actor sends once, then
    /// waits for the resume. Taken once, so the actor runs free afterwards.
    #[cfg(test)]
    spin_pause: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    /// Frames accepted into the actor inbox, the fallback path (test
    /// observation).
    #[cfg(test)]
    actor_offers: AtomicU64,
    /// A test parked the actor: inline publication must not bypass the park.
    #[cfg(test)]
    paused: AtomicBool,
    /// Frames the actor published since open (test observation).
    #[cfg(test)]
    published: AtomicU64,
    /// Sequences in the order the passes inserted them (test observation).
    #[cfg(test)]
    order: Mutex<Vec<u64>>,
    /// Receipt messages a full inbox returned to their producer (test
    /// observation).
    #[cfg(test)]
    retained: AtomicU64,
}

/// RAII registration of a cold waiter of publication state (parallel
/// publication only; a no-op in default mode). The consumer creates the
/// guard before its first check: the increment makes every harvester that
/// publishes afterwards wake the tracker immediately, and the entry wake
/// covers consumers whose target published before they registered. Dropping
/// the guard deregisters. Waiting consumers that park in slices should also
/// re-wake the tracker on each slice timeout: a coalescing wake can be
/// dropped (the control channel is already full) and its pass can run before
/// the consumer's own frame reaches `Published`.
pub(in crate::distributed::remote_db) struct ColdWaiterGuard<'a> {
    shared: Option<&'a PublisherShared>,
}

impl<'a> ColdWaiterGuard<'a> {
    /// Registers the cold waiter when `shared` runs parallel publication.
    pub(in crate::distributed::remote_db) fn new(shared: &'a PublisherShared) -> Self {
        if shared.parallel {
            // SeqCst pairs with the harvester's Acquire load of
            // `cold_waiters`: a publish that completes after this increment
            // always observes the waiter (Rustonomicon, happens-before).
            shared.cold_waiters.fetch_add(1, Ordering::SeqCst);
            shared.wake_tracker();
        }
        Self {
            shared: Some(shared),
        }
    }

    /// Registers when the publisher is attached (`Some`); a no-op otherwise.
    pub(in crate::distributed::remote_db) fn option(shared: Option<&'a PublisherShared>) -> Self {
        match shared {
            Some(publisher) => Self::new(publisher),
            None => Self { shared: None },
        }
    }
}

impl Drop for ColdWaiterGuard<'_> {
    fn drop(&mut self) {
        if let Some(shared) = self.shared
            && shared.parallel
        {
            // Release pairs with the harvester's Acquire load; a stale
            // nonzero read only costs one extra coalesced wake.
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
    pub(in crate::distributed::remote_db) fn queue_depth(&self) -> usize {
        self.queue_depth.load(Ordering::Relaxed)
    }

    pub(in crate::distributed::remote_db) fn resident_bytes(&self) -> usize {
        self.resident_bytes.load(Ordering::Relaxed)
    }

    /// Wakes the tracker for a cold consumer outside `PublisherHandle`
    /// (durable-cut waits). Parallel publication only: in default mode the
    /// actor is the publisher and its inline path already advances the
    /// state, so the wake is a no-op there.
    pub(in crate::distributed::remote_db) fn wake_tracker(&self) {
        if self.parallel {
            let _ = self.control_wake.try_send(ControlMsg::Wake);
        }
    }

    #[cfg(test)]
    pub(super) fn inline_installs(&self) -> u64 {
        self.counters
            .as_ref()
            .map_or(0, |counters| counters.inline_install_count())
    }

    #[cfg(test)]
    pub(super) fn inline_drained(&self) -> u64 {
        self.counters
            .as_ref()
            .map_or(0, |counters| counters.inline_drained_count())
    }

    #[cfg(test)]
    pub(super) fn combine_hits(&self) -> u64 {
        self.counters
            .as_ref()
            .map_or(0, |counters| counters.combine_hit_count())
    }

    #[cfg(test)]
    pub(super) fn combine_gives_up(&self) -> u64 {
        self.counters
            .as_ref()
            .map_or(0, |counters| counters.combine_give_up_count())
    }

    #[cfg(test)]
    pub(super) fn actor_offers(&self) -> u64 {
        self.actor_offers.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn published(&self) -> u64 {
        self.published.load(Ordering::Relaxed)
    }

    /// True when the actor is not inside a publication pass and its inbox is
    /// empty: the next frame takes the inline path. Test observation only; a
    /// production decision rechecks both under the lock.
    #[cfg(test)]
    pub(super) fn publication_lock_free(&self) -> bool {
        let Some(state) = self.state.try_lock() else {
            return false;
        };
        let free = self.queue_depth() == 0;
        drop(state);
        free
    }

    #[cfg(test)]
    pub(super) fn publication_order(&self) -> Vec<u64> {
        self.order.lock().clone()
    }

    #[cfg(test)]
    pub(super) fn retained(&self) -> u64 {
        self.retained.load(Ordering::Relaxed)
    }
}

/// Consumes at most `RECEIPT_BURST` messages, round-robin by owner so one
/// busy owner cannot starve another's lag, and accounts the queue gauge and
/// returns each consumed message's receipt slot.
///
/// The one drain of the inboxes: the actor's service turn and an inline
/// worker's combined pass call it alike, each under the publication lock (the
/// lock order is written at [`PublisherShared`]). A message leaves an inbox
/// exactly once, through this function, and its slot is returned exactly once
/// here.
fn drain_receipts(shared: &PublisherShared) -> SmallVec<[ReceiptMsg; RECEIPT_BURST]> {
    let receivers = shared.receipts.lock();
    let mut burst: SmallVec<[ReceiptMsg; RECEIPT_BURST]> = SmallVec::new();
    while burst.len() < RECEIPT_BURST {
        let mut progressed = false;
        for (index, receiver) in receivers.iter().enumerate() {
            if burst.len() == RECEIPT_BURST {
                break;
            }
            if let Ok(message) = receiver.try_recv() {
                shared.queue_depth.fetch_sub(1, Ordering::Relaxed);
                // The message left the inbox: its slot is free for the
                // owner's next frame, which is the whole bound the
                // publication permit applies.
                if let Some(budget) = shared.budgets.get(index) {
                    budget.release();
                }
                burst.push(message);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    burst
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
        // SeqCst pairs with a parked owner worker's closed-predicate load;
        // notify after the store wakes any waiter armed before it.
        self.0.exited.store(true, Ordering::SeqCst);
        self.0.notify_room_waiters();
    }
}

/// Clears the actor-draining flag when a turn ends, on the normal path, a
/// `continue`, or a panic out of `run`. Evidence only: a flag left set by a
/// panic only misnames one fallback counter.
struct DrainingGuard<'a>(&'a AtomicBool);

impl Drop for DrainingGuard<'_> {
    fn drop(&mut self) {
        // Relaxed: evidence only, nothing orders against it.
        self.0.store(false, Ordering::Relaxed);
    }
}

/// RAII decrement of [`PublisherShared::harvesters_in_flight`]. Declared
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

/// What the actor's pre-park wait returned.
enum ControlWait {
    /// A control message, taken by the spin or by the blocking receive.
    Message(ControlMsg),
    /// The owner set the shutdown flag during the spin.
    Shutdown,
    /// Every control sender dropped.
    Closed,
}

/// The control receiver the actor thread takes at spawn. The receipt
/// receivers and the publication state are already in [`PublisherShared`]: an
/// owner worker may publish inline before the actor thread starts.
struct PendingActor {
    inbox: mpsc::Receiver<ControlMsg>,
}

/// The owner's side of the actor. The put path reads the floor and either runs
/// the pass inline (`try_inline`) or hands receipts over with one `try_send`;
/// the remaining methods are cold-path control or observation.
pub(in crate::distributed::remote_db) struct PublisherHandle {
    receipts: Vec<mpsc::SyncSender<ReceiptMsg>>,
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
    partition_indexes: std::collections::HashMap<u32, usize>,
    /// The actor's channels until [`Self::spawn`] hands them to the thread.
    pending_actor: std::sync::Mutex<Option<PendingActor>>,
}

impl PublisherHandle {
    /// Creates the channels and the shared floor, and moves the recovered
    /// state into the publication lock; the thread starts in [`Self::spawn`],
    /// which needs the finished `Arc<WriteCore>` for its weak reference.
    pub(in crate::distributed::remote_db) fn new(
        owners: usize,
        config: &RemoteDatabaseConfig,
        counters: Option<Arc<LiveNvmeCounters>>,
        floor: Arc<PublishedFloor>,
        range: Arc<RangeGate>,
        partition_indexes: &std::collections::HashMap<u32, usize>,
        mut state: PublisherState,
    ) -> Self {
        let timeout = config.timeout;
        let parallel = config.parallel_publication;
        // The tracker wakes on backlog, not per frame: capacity/4 published
        // generations uncrossed, at least one. (concurrent.rs pins the
        // sequencer capacity to max_pending_batches.)
        let wake_k = (config.max_pending_batches / 4).max(1);
        let mut senders = Vec::with_capacity(owners);
        let mut receivers = Vec::with_capacity(owners);
        for _ in 0..owners {
            let (send, receive) = mpsc::sync_channel(RECEIPT_INBOX);
            senders.push(send);
            receivers.push(receive);
        }
        let (control, inbox) = mpsc::sync_channel(CONTROL_CAPACITY);
        let budgets = (0..owners)
            .map(|_| PublicationBudget::new(RECEIPT_INBOX))
            .collect();
        // Parallel mode moves the retry window out of the publication state
        // into its own short lock, so a harvester pushes and the tracker
        // evicts without the publication lock. Default mode keeps the window
        // in `PublisherState.recent`. The move keeps the recovered window
        // intact: ring and index travel together, and the emptied state slot
        // drops clean (its ring and index are both empty).
        let recent = if parallel {
            Some(Mutex::new(std::mem::replace(
                &mut state.recent,
                ReceiptWindow::new(),
            )))
        } else {
            None
        };
        // The cold fencing snapshot starts from the recovered state; the
        // tracker swaps it on fence/trim changes.
        let epochs = ArcSwap::from(Arc::new(FencingSnapshot {
            retained_epochs: state.retained_epochs.clone(),
            positions: state.positions.clone(),
        }));
        let resident_bytes = match &recent {
            Some(window) => window.lock().resident_bytes(),
            None => state.recent.resident_bytes(),
        };
        let shared = Arc::new(PublisherShared {
            floor,
            range,
            budgets,
            state: Mutex::new(state),
            parallel,
            recent,
            epochs,
            receipts: Mutex::new(receivers),
            warm: Mutex::new(VecDeque::new()),
            queue_depth: AtomicUsize::new(0),
            resident_bytes: AtomicUsize::new(resident_bytes),
            counters,
            shut: AtomicBool::new(false),
            fail_requested: AtomicBool::new(false),
            exited: AtomicBool::new(false),
            harvesters_in_flight: AtomicUsize::new(0),
            cursor_backlog: AtomicUsize::new(0),
            cursor_wake_k: wake_k,
            park_state: AtomicUsize::new(PARK_STATE_LINGERING),
            linger: Duration::from_micros(config.tracker_linger_us),
            published_seq: AtomicU64::new(0),
            seq_at_pass_start: AtomicU64::new(0),
            cold_waiters: AtomicUsize::new(0),
            control_wake: control.clone(),
            actor_draining: AtomicBool::new(false),
            #[cfg(test)]
            spin_pause: Mutex::new(None),
            #[cfg(test)]
            actor_offers: AtomicU64::new(0),
            #[cfg(test)]
            paused: AtomicBool::new(false),
            #[cfg(test)]
            published: AtomicU64::new(0),
            #[cfg(test)]
            order: Mutex::new(Vec::new()),
            #[cfg(test)]
            retained: AtomicU64::new(0),
        });
        // The control receiver is moved into the thread by `spawn`; the
        // receipt receivers are already in `shared`.
        let pending = PendingActor { inbox };
        Self {
            receipts: senders,
            control,
            shared,
            timeout,
            stopped: AtomicBool::new(false),
            running: std::sync::Mutex::new(None),
            partition_indexes: partition_indexes.clone(),
            pending_actor: std::sync::Mutex::new(Some(pending)),
        }
    }

    /// The retry window's probe index. Parallel publication probes the window
    /// moved into [`PublisherShared::recent`]; default mode probes
    /// `PublisherState.recent` under the publication lock. Open is cold, so
    /// taking the lock here is free; the write path then reads the index
    /// without it.
    pub(in crate::distributed::remote_db) fn receipt_probe(&self) -> Arc<ReceiptIndex> {
        match &self.shared.recent {
            Some(window) => window.lock().probe(),
            None => self.shared.state.lock().recent.probe(),
        }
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
        // This frame's partition charges, released in one transaction
        // below. Full length because `release_publication` validates the
        // slice against the budget's per-partition ledger. Slot credits are
        // not released here: parallel mode finalizes each generation with
        // `complete_resolve` at the tracker's crossing, and the credits
        // returned there flow through `return_slots`.
        let mut partitions: SmallVec<[(usize, usize); 4]> = SmallVec::new();
        partitions.resize(core.partition_indexes.len(), (0, 0));
        let mut work: SmallVec<[u64; 16]> = SmallVec::new();
        for (sequence, durable) in receipts {
            if let Err(error) = self.validate_one(core, owner, sequence, durable) {
                core.begin_failure(&error);
                core.finish_failure();
                return PublishOutcome::Discarded;
            }
            if let Err(error) =
                self.publish_sequence(core, sequence, &mut work, &mut partitions, false)
            {
                core.begin_failure(&error);
                core.finish_failure();
                return PublishOutcome::Discarded;
            }
        }
        if let Err(error) = self.drain_work(core, &mut work, &mut partitions) {
            core.begin_failure(&error);
            core.finish_failure();
            return PublishOutcome::Discarded;
        }
        if partitions.iter().any(|&(batches, _)| batches > 0)
            && let Err(error) = core.admission.release_publication(0, &partitions)
        {
            core.begin_failure(&error);
            core.finish_failure();
            return PublishOutcome::Discarded;
        }
        if let Some(counters) = &self.shared.counters {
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
        charges: &mut [(usize, usize)],
        at_barrier: bool,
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
        let publication = {
            let mut data = slot.data.lock();
            // (4) Claim first: bounded CAS Durable->Inserting; the loser does
            // nothing. Claiming before the payload is taken means a sequence
            // pushed onto the worklist twice — a dependent of two predecessors,
            // each pushing it in step 9 — finds the generation already resolved
            // on its second pass and loses the claim quietly, instead of failing
            // on the payload the winning pass already took.
            if !core.sequencer.claim(sequence)? {
                // Claim contention: another publisher already claimed or
                // resolved this generation. Evidence only (design §5.10).
                if let Some(counters) = &self.shared.counters {
                    counters.record_claim_contention();
                }
                return Ok(false);
            }
            let durable = data
                .receipt
                .ok_or_else(|| LocalDbError::new("durable slot has no receipt"))?;
            let publication = data
                .publication
                .take()
                .ok_or_else(|| LocalDbError::new("durable slot has no publication payload"))?;
            if data.last_mutation != Some(publication.last_mutation) {
                return Err(LocalDbError::new(
                    "publication mutation frontier differs from its slot",
                ));
            }
            (durable, publication)
        };
        self.apply_claimed(core, sequence, publication.0, publication.1, work, charges)
    }

    /// Applies one generation whose claim this thread won: fencing admission,
    /// index insert, pending extent, release CAS, outcome install and wake,
    /// retry-window push, in-flight retire and dependent dispatch. The slot
    /// guard is dropped across the insert, so a same-key gate or a failure
    /// sweep never waits for the insert to finish. The guard is taken again for
    /// the pending extent, the release CAS, the outcome and the dependents.
    fn apply_claimed(
        &self,
        core: &WriteCore,
        sequence: u64,
        durable: DurableBatch,
        SlotPublication { batch, routing, .. }: SlotPublication,
        work: &mut SmallVec<[u64; 16]>,
        charges: &mut [(usize, usize)],
    ) -> Result<bool, LocalDbError> {
        // The sample covers a publication, not a pop: parked, deferred and
        // claim-losing calls return before this timer.
        let _timer = PublishOneTimer::new(self.shared.counters.as_deref());
        // (3) Fencing admission against the cold snapshot the tracker stores.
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
        // (5) Insert. `DurableBatch` is `Copy`, so `durable` stays usable.
        routing
            .publish(&batch, durable, &core.table)
            .map_err(LocalDbError::component)?;
        #[cfg(test)]
        crate::failpoints::write_model::boundary("publication_after");
        // This frame's partition charge for the inserted batch; the caller
        // releases the accumulator with one `release_publication` call.
        if let Some(&index) = core.partition_indexes.get(&address.partition)
            && let Some(entry) = charges.get_mut(index)
        {
            entry.0 += 1;
            entry.1 += batch.mutations().len();
        }
        let slot = core.sequencer.slot(sequence);
        let mut data = slot.data.lock();
        // Re-check under the slot guard after the lock-free insert: a failure
        // sweep or a duplicate publisher may have moved this generation while
        // the guard was dropped. Never release an insert that raced a failure.
        if core.sequencer.generation(sequence) != Some(sequence) || data.outcome.is_some() {
            return Err(LocalDbError::new(
                "publication slot changed during the index insert",
            ));
        }
        core.ensure_healthy()?;
        if core.sequencer.resolution(sequence) != Some(Resolution::Inserting) {
            return Err(LocalDbError::new(
                "publication slot left Inserting during the index insert",
            ));
        }
        // The extent the tracker's crossing records, written under this
        // guard hold before the Release CAS: the crossing is the only
        // reader, and slot reuse cannot precede it (FINALIZED gates it).
        data.pending = Some(PendingExtent {
            address,
            encoded_len: batch.encoded().len(),
        });
        // (6) Release CAS Inserting->Published.
        core.sequencer
            .transition(sequence, Resolution::Inserting, Resolution::Published)?;
        core.stats.published_batches.fetch_add(1, Ordering::Relaxed);
        // (6b) Batched tracker wake: the backlog counts published
        // generations the cursor has not crossed; the coalescing wake fires
        // when it reaches `cursor_wake_k`, so one harvester at low
        // concurrency does not pay a tracker pass per frame. It fires
        // immediately while a cold consumer is registered: the Acquire load
        // pairs with the guard's SeqCst increment, so a publish completing
        // after a consumer registered can never miss its wake. A tracker
        // parked indefinitely (an idle DB past its linger window) is woken by
        // the CAS below: the backlog increment is SeqCst and precedes the CAS
        // load, and the tracker stores PARKED_INDEFINITELY before its final
        // backlog load, so a publish landing after the tracker decided to park
        // always observes the parked state and wakes it exactly once (Dekker
        // store-then-load under one SeqCst total order; Rustonomicon,
        // happens-before). The ack never waits for the tracker (the outcome
        // installs below on this thread); progress without this wake comes
        // from the write path's ring-occupancy pre-wake, the cold-consumer
        // wakes (control messages), the linger timeout and the drain/Stop
        // crossings. The test hook suppresses all sources; the gating-wake
        // tests pin the tracker sleeping.
        let backlog = self.shared.cursor_backlog.fetch_add(1, Ordering::SeqCst) + 1;
        // Monotonic publication counter: the linger park compares it against
        // the value baselined before the last pass, so a publish that lands
        // while a pass runs is never absorbed into a backlog snapshot.
        self.shared.published_seq.fetch_add(1, Ordering::SeqCst);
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
        // Parked-indefinitely wake: a plain SeqCst load first (a plain mov on
        // x86) so the common LINGERING case never takes the cache line
        // exclusive with a failed lock cmpxchg; only a hit attempts the CAS,
        // keeping at most one harvester waking the tracker per park. The
        // backlog RMW above is a full barrier, so it orders this load and the
        // CAS for the Dekker pairing with the tracker's park decision
        // (Rustonomicon, happens-before).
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
        // (7) Outcome install and wake under the slot guard, exactly once.
        let version = batch.version();
        if data.outcome.is_none() {
            data.outcome = Some(
                core.ensure_healthy()
                    .map(|()| version)
                    .map_err(|error| LocalDbError::unknown(version, error)),
            );
            slot.mark_outcome_installed();
            debug_assert!(
                data.outcome.as_ref().is_some_and(|outcome| outcome.is_ok()
                    || outcome
                        .as_ref()
                        .is_err_and(|error| error.uncertain_version.is_some())),
                "a published outcome is Ok or carries an uncertain version",
            );
        }
        slot.done.notify_all();
        let keys = std::mem::take(&mut data.keys);
        // (9) Dependents claimed under the same guard hold that covered the
        // Release CAS: once the tracker sees `Published` it may finalize
        // this generation (and a released caller may retire its slot), so
        // no slot touch may follow this guard's drop.
        let dependents = std::mem::take(&mut data.dependents);
        drop(data);
        core.dependencies.remove(&keys, sequence);
        // (8) Retry-window push, then in-flight retire: push-before-retire on
        // one thread, so a repeated operation id finds the receipt in one
        // structure at every instant.
        if let Some(recent) = &self.shared.recent {
            recent.lock().push(super::super::RecentReceipt {
                id: batch.id(),
                version: batch.version(),
                digest: batch.digest(),
            });
        }
        core.in_flight.retire(batch.id().operation, sequence);
        // The per-batch read-cache warm runs on the harvester (design §8c).
        warm_published(
            core,
            Published {
                sequence,
                batch,
                address,
            },
        )?;
        core.write_timeline
            .batch_event(version, WriteTimelineStage::CallerReplyQueued, None, None);
        work.extend(dependents);
        Ok(true)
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
    /// violation and fail-stops, as in the default pass. Partition charges of
    /// the published dependents accumulate into `charges` for the caller's
    /// single `release_publication`.
    fn drain_work(
        &self,
        core: &WriteCore,
        work: &mut SmallVec<[u64; 16]>,
        charges: &mut [(usize, usize)],
    ) -> Result<(), LocalDbError> {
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
            if self.publish_sequence(core, sequence, work, charges, false)? {
                published += 1;
                since_publish = 0;
            } else {
                since_publish += 1;
                stalled_high = stalled_high.max(since_publish);
            }
        }
        #[cfg(test)]
        core.note_publication_pops(pops, published, stalled_high);
        Ok(())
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

    /// Binds an owner worker's wake channel to its receipt budget so a slot
    /// returned by the publication drain wakes the worker parked for room.
    pub(in crate::distributed::remote_db) fn bind_worker_wake(
        &self,
        owner: u32,
        thread: std::thread::Thread,
        eventfd: Weak<std::os::fd::OwnedFd>,
    ) {
        if let Some(index) = self.partition_indexes.get(&owner)
            && let Some(budget) = self.shared.budgets.get(*index)
        {
            budget.bind_worker_wake(thread, eventfd);
        }
    }

    /// Blocks the owner worker until its receipt budget has room or the
    /// publication route stopped gating batches (stop, exit, failure).
    pub(in crate::distributed::remote_db) fn await_room(&self, owner: u32, failure: &AtomicBool) {
        if self.shared.parallel {
            // Parallel publication has no receipt inbox; room is unmetered.
            return;
        }
        let Some(index) = self.partition_indexes.get(&owner) else {
            return;
        };
        let Some(budget) = self.shared.budgets.get(*index) else {
            return;
        };
        budget.wait_for_available(|| {
            self.stopped.load(Ordering::SeqCst)
                || self.shared.parallel
                || self.shared.exited.load(Ordering::SeqCst)
                || failure.load(Ordering::SeqCst)
        });
    }

    /// Wakes every owner worker parked for receipt room. Called after a stop
    /// or failure store; the same SeqCst handshake as a slot return closes the
    /// store/park race.
    pub(in crate::distributed::remote_db) fn wake_room_waiters(&self) {
        self.shared.notify_room_waiters();
    }

    /// Arms the owner's wake channel around an io_uring flight wait. Returns
    /// `false` when room is already free or the route stopped gating batches.
    pub(in crate::distributed::remote_db) fn arm_room_wait(
        &self,
        owner: u32,
        failure: &AtomicBool,
    ) -> bool {
        if self.shared.parallel {
            return false;
        }
        let Some(index) = self.partition_indexes.get(&owner) else {
            return false;
        };
        let Some(budget) = self.shared.budgets.get(*index) else {
            return false;
        };
        budget.arm_waiter(|| {
            self.stopped.load(Ordering::SeqCst)
                || self.shared.exited.load(Ordering::SeqCst)
                || failure.load(Ordering::SeqCst)
        })
    }

    /// Disarms the owner's wake channel after that wait returns.
    pub(in crate::distributed::remote_db) fn disarm_room_wait(&self, owner: u32) {
        if self.shared.parallel {
            return;
        }
        if let Some(index) = self.partition_indexes.get(&owner)
            && let Some(budget) = self.shared.budgets.get(*index)
        {
            budget.disarm_waiter();
        }
    }

    /// Reserves `messages` receipt-inbox slots for one owner, or `None` when
    /// the bound is reached. Runs on the owner worker before it seals a frame:
    /// holding the slots is what makes its later hand-off unrefusable, so a
    /// durable frame never waits behind the actor.
    pub(in crate::distributed::remote_db) fn try_reserve(
        &self,
        owner: u32,
        messages: usize,
    ) -> Option<PublicationPermit> {
        if self.stopped() || self.shared.parallel {
            // Parallel publication publishes on the harvesting thread: there
            // is no inbox to reserve for and no permit to release, so the
            // admission is unmetered. A stopped actor likewise discards every
            // later offer, so no inbox slot is needed.
            return Some(PublicationPermit::unmetered());
        }
        let index = *self.partition_indexes.get(&owner)?;
        self.shared.budgets.get(index)?.take(messages)
    }

    /// Receipt messages one owner's inbox can admit now. The owner worker
    /// sizes a frame's message count with it, so `try_reserve` never asks for
    /// more slots than the whole inbox holds.
    pub(in crate::distributed::remote_db) fn receipt_room(&self, owner: u32) -> usize {
        if self.stopped() || self.shared.parallel {
            // Parallel publication has no receipt inbox: the harvesting thread
            // publishes its own frame, so a frame is not sized against a
            // budget and any frame may be admitted.
            return usize::MAX;
        }
        self.partition_indexes
            .get(&owner)
            .and_then(|index| self.shared.budgets.get(*index))
            .map_or(0, |budget| budget.available())
    }

    /// Hands one frame's receipts over without blocking. Runs on the owner
    /// worker, which holds its `Client` mutex, so a blocking send here could
    /// deadlock shutdown against `close_live_writer`.
    pub(in crate::distributed::remote_db) fn offer(
        &self,
        owner: u32,
        receipts: Vec<(u64, DurableBatch)>,
    ) -> Offered {
        if self.stopped() {
            return Offered::Discarded;
        }
        let Some(sender) = self
            .partition_indexes
            .get(&owner)
            .and_then(|index| self.receipts.get(*index))
        else {
            return Offered::Retained(receipts);
        };
        let message = ReceiptMsg {
            owner,
            receipts,
            handed: Instant::now(),
        };
        let depth = self.shared.queue_depth.fetch_add(1, Ordering::Relaxed) + 1;
        if let Some(counters) = &self.shared.counters {
            counters.record_publication_queue_depth(depth as u64);
        }
        match sender.try_send(message) {
            Ok(()) => {
                // Counted only once the message is in the inbox: a test that
                // waits for the count also waits for the enqueue.
                #[cfg(test)]
                self.shared.actor_offers.fetch_add(1, Ordering::Release);
                // Enqueue, then wake: a token enqueued after the actor's drain
                // is seen by its next blocking receive.
                self.wake();
                Offered::Accepted
            }
            Err(mpsc::TrySendError::Full(message)) => {
                self.shared.queue_depth.fetch_sub(1, Ordering::Relaxed);
                #[cfg(test)]
                self.shared.retained.fetch_add(1, Ordering::Relaxed);
                Offered::Retained(message.receipts)
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                self.shared.queue_depth.fetch_sub(1, Ordering::Relaxed);
                Offered::Discarded
            }
        }
    }

    /// Publishes one frame on the calling owner worker when that cannot
    /// reorder publication, or returns the receipts for [`Self::offer`].
    ///
    /// The worker runs the actor's receipt service step itself, under the
    /// publication lock: it drains the queued receipt messages with the
    /// actor's own drain ([`drain_receipts`]: the same order and the same slot
    /// accounting), appends its frame's message last, and runs
    /// [`run_publication`] on the burst, in [`RECEIPT_BURST`] chunks if the
    /// inbox held more than one chunk. A frame above a hole is allowed: the
    /// actor publishes beyond the frontier in its pass too, and the pass's
    /// work heap inserts in sequence order.
    ///
    /// Order argument: the result equals "enqueue, then one actor service turn
    /// runs now", because the same drain and the same pass function run under
    /// the same lock on the same inbox state with the own message last. The
    /// actor cannot interleave — it takes this lock for its whole service
    /// turn — so every message already queued is drained here, and a message
    /// enqueued during the pass is drained by the actor's next turn: its
    /// enqueue sent the wake, and the recheck below wakes the actor again if
    /// this pass left the queue non-empty. A frame cannot overtake an earlier
    /// admitted frame that has not reached its receipt: that frame's sequence
    /// is neither in the inbox nor durable, so this pass cannot insert it —
    /// the work heap waits for the receipt exactly as the actor's pass would.
    ///
    /// A failed chunk runs the fail-stop sequence inside [`run_publication`],
    /// as the actor's pass does: every caller outcome is installed as unknown
    /// and the attempt returns [`Offered::Discarded`].
    ///
    /// Slot accounting: the frame's own message is never enqueued, so its
    /// reserved inbox slot is returned here; every drained message's slot was
    /// returned by the drain. Each slot is returned exactly once on every
    /// path.
    ///
    /// Lock order: the caller holds its `Client` mutex, then takes
    /// `PublisherState`, then the receipt receivers inside [`drain_receipts`];
    /// see [`PublisherShared`].
    pub(in crate::distributed::remote_db) fn try_inline(
        &self,
        core: &WriteCore,
        owner: u32,
        receipts: Vec<(u64, DurableBatch)>,
    ) -> Result<Offered, Vec<(u64, DurableBatch)>> {
        if receipts.is_empty()
            || self.stopped()
            || self.exited()
            || self.shared.fail_requested.load(Ordering::Acquire)
        {
            return Err(receipts);
        }
        // A parked actor is a test state: the fast path must not bypass it. The
        // hook is taken and `paused` is stored under the same `test_hooks`
        // lock, so a worker that sees no hook also sees the park.
        #[cfg(test)]
        {
            let parked = {
                let hooks = core.test_hooks.lock();
                hooks.actor_pause.is_some() || self.shared.paused.load(Ordering::Acquire)
            };
            if parked {
                return Err(receipts);
            }
        }
        #[cfg(test)]
        self.inline_pause(core);
        let Some(mut state) = self.shared.state.try_lock() else {
            // The actor holds the lock for its service turn; another inline
            // pass is the other holder. Evidence only, so a flag read that is
            // one turn late only misnames a fallback.
            let reason = if self.shared.actor_draining.load(Ordering::Relaxed) {
                InlineFallback::ActorDraining
            } else {
                InlineFallback::LockBusy
            };
            self.record_inline_fallback(reason);
            return Err(receipts);
        };
        // The control work the actor owns — a stop, an exit, a failure — is
        // rechecked under the lock: no pass runs while the actor still owes
        // the database a fail-stop or a shutdown drain.
        if self.stopped() || self.exited() || self.shared.fail_requested.load(Ordering::Acquire) {
            return Err(receipts);
        }
        // Drain everything the inboxes hold now, in the actor's round-robin
        // order and slot accounting, then append this frame's message last:
        // the burst is what "enqueue, then drain" would produce. The loop is
        // bounded by the inbox capacity: every iteration removes at least one
        // message, and one owner's inbox holds at most `RECEIPT_INBOX`.
        let mut burst: SmallVec<[ReceiptMsg; RECEIPT_BURST]> = SmallVec::new();
        let mut drained = 0usize;
        loop {
            let more = drain_receipts(&self.shared);
            if more.is_empty() {
                break;
            }
            drained += more.len();
            burst.extend(more);
        }
        burst.push(ReceiptMsg {
            owner,
            receipts,
            handed: Instant::now(),
        });
        // One pass per chunk: a pass pops at most the admitted window, exactly
        // as the actor's turn pops one drain.
        let mut installed = true;
        let mut tail: FinalizeTail = SmallVec::new();
        let defer = core.config.publication_defer_finalize;
        while !burst.is_empty() {
            let take = burst.len().min(RECEIPT_BURST);
            let chunk: SmallVec<[ReceiptMsg; RECEIPT_BURST]> = burst.drain(..take).collect();
            let (chunk_installed, chunk_tail) = run_publication(
                &self.shared,
                core,
                &mut state,
                chunk,
                SmallVec::new(),
                PassRunner::Worker(owner),
                defer,
            );
            installed = chunk_installed;
            tail.extend(chunk_tail);
            if !installed {
                break;
            }
        }
        // The frame's own message was never enqueued: its reserved inbox slot
        // is returned here.
        self.release_receipt_slot(owner);
        if installed && let Some(counters) = &self.shared.counters {
            counters.record_inline_install();
        }
        if drained > 0
            && let Some(counters) = &self.shared.counters
        {
            counters.record_inline_drained(drained as u64);
        }
        drop(state);
        // The deferred finalize tail runs outside the publication lock, on
        // this thread, immediately after the release (empty when the mode is
        // off or the last pass failed).
        if !tail.is_empty() {
            run_finalize_tail(core, &self.shared, tail);
        }
        // Liveness: a message enqueued during the pass is woken by its own
        // enqueue; this recheck keeps the guarantee local — the actor cannot
        // sleep on a queue this pass left non-empty.
        if self.shared.queue_depth() != 0 {
            self.wake();
        }
        Ok(if installed {
            Offered::Accepted
        } else {
            // The pass already ran the fail-stop sequence (same as the actor's):
            // every caller outcome is installed as unknown.
            Offered::Discarded
        })
    }

    /// Flat-combining retry: the writer's hand-off is already queued (its
    /// `offer` returned `Accepted`), so it retries the publication lock for a
    /// bounded budget. On acquisition it drains every inbox — its own enqueued
    /// receipts included — and runs the same pass implementation in
    /// [`RECEIPT_BURST`] chunks under [`PassRunner::Worker`], then releases
    /// the lock and runs any deferred tail. On budget expiry it returns false
    /// and the actor services the burst as today.
    ///
    /// The retry waits for the writer's own publication, never for a write:
    /// the writer's frame is already submitted and durable at this point (F1a),
    /// and the receipts were queued before the first spin. The budget is a
    /// fixed upper bound on the spin; no timer is read beyond it.
    ///
    /// Slot accounting: the hand-off message was enqueued by `offer`; its
    /// reserved inbox slot is returned by the drain that consumes it, exactly
    /// as on the actor's path. This method reserves and releases nothing.
    ///
    /// Lock order: as [`Self::try_inline`] — the caller holds its `Client`
    /// mutex, then `PublisherState`, then the receipt receivers. The deferred
    /// tail runs after the state lock is released and takes only leaf locks.
    pub(in crate::distributed::remote_db) fn try_combine(
        &self,
        core: &WriteCore,
        owner: u32,
        budget: Duration,
    ) -> bool {
        if self.stopped() || self.exited() || self.shared.fail_requested.load(Ordering::Acquire) {
            return false;
        }
        let defer = core.config.publication_defer_finalize;
        let started = Instant::now();
        loop {
            // Bounded spin: `budget` is the fixed upper bound; expiry hands
            // the burst back to the actor.
            let Some(mut state) = self.shared.state.try_lock() else {
                if started.elapsed() >= budget {
                    if let Some(counters) = &self.shared.counters {
                        counters.record_combine_give_up();
                    }
                    return false;
                }
                std::hint::spin_loop();
                continue;
            };
            // Recheck under the lock, as `try_inline` does: no pass runs while
            // the actor still owes the database a fail-stop or a shutdown drain.
            if self.stopped() || self.exited() || self.shared.fail_requested.load(Ordering::Acquire)
            {
                return false;
            }
            let mut burst: SmallVec<[ReceiptMsg; RECEIPT_BURST]> = SmallVec::new();
            let mut drained = 0usize;
            loop {
                let more = drain_receipts(&self.shared);
                if more.is_empty() {
                    break;
                }
                drained += more.len();
                burst.extend(more);
            }
            let mut installed = true;
            let mut tail: FinalizeTail = SmallVec::new();
            while !burst.is_empty() {
                let take = burst.len().min(RECEIPT_BURST);
                let chunk: SmallVec<[ReceiptMsg; RECEIPT_BURST]> = burst.drain(..take).collect();
                let (chunk_installed, chunk_tail) = run_publication(
                    &self.shared,
                    core,
                    &mut state,
                    chunk,
                    SmallVec::new(),
                    PassRunner::Worker(owner),
                    defer,
                );
                installed = chunk_installed;
                tail.extend(chunk_tail);
                if !installed {
                    break;
                }
            }
            if installed && let Some(counters) = &self.shared.counters {
                counters.record_combine_hit();
            }
            if drained > 0
                && let Some(counters) = &self.shared.counters
            {
                counters.record_inline_drained(drained as u64);
            }
            drop(state);
            if !tail.is_empty() {
                run_finalize_tail(core, &self.shared, tail);
            }
            // Liveness: a message enqueued during the pass is woken by its own
            // enqueue; this recheck keeps the guarantee local, as `try_inline`
            // does.
            if self.shared.queue_depth() != 0 {
                self.wake();
            }
            return installed;
        }
    }

    /// Counts one fallback of the inline fast path to the actor, by the check
    /// that refused it. Evidence only: a missing counter registry is inert.
    fn record_inline_fallback(&self, reason: InlineFallback) {
        if let Some(counters) = &self.shared.counters {
            counters.record_inline_fallback(reason);
        }
    }

    /// Test rendezvous between the first depth check and the publication
    /// `try_lock`: a test enqueues a receipt in this window and asserts the
    /// worker falls back instead of publishing past it.
    #[cfg(test)]
    fn inline_pause(&self, core: &WriteCore) {
        let pause = core.test_hooks.lock().before_inline_lock.take();
        if let Some((entered, resume)) = pause {
            let _ = entered.try_send(());
            let _ = resume.recv();
        }
    }

    /// Returns one reserved receipt-message slot the inline path did not use.
    fn release_receipt_slot(&self, owner: u32) {
        if let Some(index) = self.partition_indexes.get(&owner)
            && let Some(budget) = self.shared.budgets.get(*index)
        {
            budget.release();
        }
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
        // A worker parked on receipt room must observe the stop and return;
        // the SeqCst store above pairs with its closed-predicate load.
        self.wake_room_waiters();
        // Stop is a cold consumer of the tracker's progress: register while
        // waiting for the actor's reply, so a harvester still publishing
        // wakes the tracker between the drain and the join. No-op in
        // default mode.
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

/// Grant-time dimensions for an allocation that never became owner READY.
pub(in crate::distributed::remote_db) struct AbortedAllocation {
    pub(super) sequence: u64,
    pub(super) owner_sequence: u64,
    pub(super) owner: usize,
    /// The operation id whose in-flight ownership this abort releases.
    pub(super) operation: [u8; 16],
    pub(super) records: usize,
}

struct AbortRequest {
    allocation: AbortedAllocation,
    error: LocalDbError,
    reply: mpsc::SyncSender<Result<(), LocalDbError>>,
}

struct Published {
    sequence: u64,
    batch: CompleteBatch,
    address: PhysicalValueAddress,
}

/// Min-heap of the durable generations one publication pass still has to
/// resolve. A generation enters only as a receipt, or as a dependent of the
/// generation being published or aborted. Key-shard registration gives every
/// predecessor a lower sequence than its dependent, so each push exceeds the
/// current pop and pops strictly increase: every lower predecessor in the heap
/// resolves before its dependents, and a generation is popped at most once.
#[derive(Default)]
pub(super) struct PublicationWork(SmallVec<[u64; 16]>);

impl PublicationWork {
    pub(super) fn push(&mut self, sequence: u64) {
        let heap = &mut self.0;
        heap.push(sequence);
        let mut child = heap.len() - 1;
        while child > 0 {
            let parent = (child - 1) / 2;
            if heap[parent] <= heap[child] {
                break;
            }
            heap.swap(parent, child);
            child = parent;
        }
    }

    fn pop(&mut self) -> Option<u64> {
        let heap = &mut self.0;
        let last = heap.pop()?;
        let Some(first) = heap.first_mut() else {
            return Some(last);
        };
        let minimum = std::mem::replace(first, last);
        let mut parent = 0;
        loop {
            let left = 2 * parent + 1;
            if left >= heap.len() {
                break;
            }
            let right = left + 1;
            let child = if right < heap.len() && heap[right] < heap[left] {
                right
            } else {
                left
            };
            if heap[parent] <= heap[child] {
                break;
            }
            heap.swap(parent, child);
            parent = child;
        }
        Some(minimum)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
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
            // A queued receipt is work to do before blocking: `queue_depth`
            // counts the messages the inboxes hold, so a leftover from a
            // capped burst cannot be slept on.
            if self.shared.queue_depth() == 0 {
                match self.wait_control(&control) {
                    ControlWait::Message(message) => drained.push(message),
                    // The shutdown flag is checked again at the loop top, which
                    // runs the drain-and-stop path.
                    ControlWait::Shutdown => continue,
                    // Every control sender dropped: the owner is gone.
                    ControlWait::Closed => break,
                }
            }
            #[cfg(test)]
            self.before_drain_pause();
            // One publication lock from before the drain to after the pass. A
            // worker's inline attempt therefore either sees a queued receipt
            // (and falls back behind it) or finds this lock taken: no frame can
            // publish between a drained message and the pass that applies it.
            let mut state = self.shared.state.lock();
            // Evidence for `try_inline`'s fallback reason: this turn owns the
            // lock until the guard drops, after the pass.
            self.shared.actor_draining.store(true, Ordering::Relaxed);
            let _draining = DrainingGuard(&self.shared.actor_draining);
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
            let mut aborts: SmallVec<[AbortRequest; 2]> = SmallVec::new();
            let mut capture_replies = Vec::new();
            for message in drained {
                match message {
                    ControlMsg::Wake => {}
                    ControlMsg::Capture { reply } => {
                        if self.shared.parallel {
                            // Parallel: answered after this turn's tracker
                            // pass (see capture_replies below), so the
                            // checkpoint sees the cut it advanced.
                            capture_replies.push(reply);
                        } else {
                            let _ = reply.send(capture(&state));
                        }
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
                        if self.shared.parallel {
                            // The harvesters admit against the ArcSwap
                            // snapshot; a trim changes the retained
                            // generations and the position bound, so swap
                            // it in (cold path).
                            self.shared.epochs.store(Arc::new(FencingSnapshot {
                                retained_epochs: state.retained_epochs.clone(),
                                positions: state.positions.clone(),
                            }));
                        }
                        let _ = reply.send(trimmed);
                    }
                    ControlMsg::ClearTrimIntent { generation, reply } => {
                        let _ = reply.send(clear_trim_intent(&mut state, generation));
                    }
                    ControlMsg::Abort {
                        allocation,
                        error,
                        reply,
                    } => {
                        // Applied by the pass below; its reply follows it.
                        aborts.push(AbortRequest {
                            allocation,
                            error,
                            reply,
                        });
                    }
                    ControlMsg::Fail { reply } => {
                        failed = Some(reply);
                    }
                    ControlMsg::Stop { reply } => {
                        stop = Some(reply);
                    }
                    #[cfg(test)]
                    ControlMsg::Inspect { apply, reply } => {
                        // Parallel: the retry window lives in `shared.recent`
                        // under its own lock and the publication-state slot is
                        // empty. Swap the live window into `state.recent` so the
                        // inspection closure sees and may edit it, then swap it
                        // back. The `ReceiptIndex` travels with the window, so a
                        // probe stays valid; the shared lock serialises harvester
                        // pushes, and no path takes the state lock under the
                        // window lock, so there is no cycle. Default mode keeps
                        // the window in `state.recent` and swaps nothing.
                        let mut window = self.shared.recent.as_ref().map(|w| w.lock());
                        if let Some(w) = window.as_mut() {
                            std::mem::swap(&mut state.recent, w);
                        }
                        apply(&mut state);
                        if let Some(w) = window.as_mut() {
                            std::mem::swap(&mut state.recent, w);
                        }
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
            // The queued receipts are discarded: a failed authority publishes
            // nothing, and their callers already carry unknown outcomes. An
            // abort drained in this turn has not been applied: answer it with
            // the failure instead of dropping its reply channel, so the caller
            // reads the cause rather than a bare disconnect.
            if self.shared.fail_requested.swap(false, Ordering::AcqRel) {
                self.finish_failure();
                for request in aborts.drain(..) {
                    let _ = request.reply.send(Err(LocalDbError::new(
                        "publication authority failed before the abort was applied",
                    )));
                }
                if !self.shared.parallel {
                    // Parallel publication has no inboxes: the harvesters
                    // publish their own frames.
                    let _ = drain_receipts(&self.shared);
                }
                continue;
            }
            if self.shared.parallel {
                // Parallel publication: the harvesters published on their
                // own threads and woke this tracker with a coalescing
                // `Wake`; this pass only advances the global state. No
                // receipt drain: parallel mode has no inboxes.
                if let Some(core) = self.core.upgrade() {
                    let from = state.published_next;
                    // Baseline the publication counter for the linger park
                    // before the pass scans: any publish landing during or
                    // after the pass leaves published_seq above this, so the
                    // park wakes for it instead of a backlog snapshot
                    // absorbing it.
                    self.shared.seq_at_pass_start.store(
                        self.shared.published_seq.load(Ordering::SeqCst),
                        Ordering::SeqCst,
                    );
                    let TrackerOutcome {
                        result,
                        credits,
                        partitions,
                    } = tracker_pass(&self.shared, &core, &mut state, aborts);
                    // The default pass's end-of-pass order: the durable
                    // cut, the applied cut, then the floor. Release: a
                    // caller that observes the floor with `Acquire`
                    // returns without any lock, so the state writes above
                    // are visible to it.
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
                    // Slot credits and partition charges leave the
                    // admission budget after the pass body, as the
                    // default pass does; a release error fail-stops.
                    if let Err(error) = core.admission.return_slots(credits) {
                        core.begin_failure(&error);
                        core.finish_failure();
                    }
                    if partitions.iter().any(|&(batches, _)| batches > 0)
                        && let Err(error) = core.admission.release_publication(0, &partitions)
                    {
                        core.begin_failure(&error);
                        core.finish_failure();
                    }
                    if let Err(error) = result {
                        core.begin_failure(&error);
                        core.finish_failure();
                    }
                    // Evidence: tracker lag (the sequencer window above
                    // the cursor, design §5.10) and the retry window's
                    // resident bytes, which the harvesters moved.
                    if let Some(counters) = &self.shared.counters {
                        counters.record_tracker_lag(
                            core.sequencer.next().saturating_sub(state.published_next),
                        );
                    }
                    if let Some(window) = &self.shared.recent {
                        self.shared
                            .resident_bytes
                            .store(window.lock().resident_bytes(), Ordering::Relaxed);
                    }
                }
                // Parallel: the Capture replies deferred in the drain loop
                // are answered here, after this turn's tracker pass, so a
                // checkpoint records the cut the pass advanced.
                for reply in capture_replies {
                    let _ = reply.send(capture(&state));
                }
                drop(state);
                drop(_draining);
                continue;
            }
            let burst = drain_receipts(&self.shared);
            let mut tail: FinalizeTail = SmallVec::new();
            if (!burst.is_empty() || !aborts.is_empty())
                && let Some(core) = self.core.upgrade()
            {
                let defer = core.config.publication_defer_finalize;
                let (_installed, pass_tail) = run_publication(
                    &self.shared,
                    &core,
                    &mut state,
                    burst,
                    aborts,
                    PassRunner::Actor,
                    defer,
                );
                tail = pass_tail;
            }
            // Release the publication lock before the deferred tail: the tail
            // takes only leaf locks (sequencer slot, dependency shards,
            // admission budget, cache shards, timeline session). The draining
            // flag clears with it, so the tail is not counted as another
            // inline publisher.
            drop(state);
            drop(_draining);
            if !tail.is_empty()
                && let Some(core) = self.core.upgrade()
            {
                run_finalize_tail(&core, &self.shared, tail);
            }
        }
        // The owner is gone or stopped: nothing else can be published.
        self.shared.floor.fail();
    }

    /// Waits for one control message: a bounded spin, then the blocking
    /// receive exactly as before. The spin skips the park-to-wake latency (see
    /// [`PUBLICATION_ACTOR_SPIN_BUDGET`]) and consumes nothing but a message,
    /// so it is cancellation safe.
    fn wait_control(&self, control: &mpsc::Receiver<ControlMsg>) -> ControlWait {
        #[cfg(test)]
        self.spin_pause();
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

    /// The pre-spin behaviour: in parallel mode a timed linger park first, then
    /// a blocking park. After a pass that left the backlog empty the tracker
    /// parks with the linger timeout rather than blocking immediately, so a
    /// lone write on an idle database is crossed within about the window with
    /// no waiter registered. Only a linger window with no new publication
    /// commits to the indefinite park, which the harvester's CAS then wakes
    /// exactly once. Default mode and a zero linger keep the single blocking
    /// receive. Counted as a park fallback because the spin found nothing.
    fn block_control(&self, control: &mpsc::Receiver<ControlMsg>) -> ControlWait {
        // Parallel linger: a timed park bounds floor/cut/checkpoint staleness
        // without a per-write wake. The park-state stores and loads below and
        // the harvester's published_seq-increment/CAS form a Dekker pair under one
        // SeqCst total order (see the `park_state` field comment).
        if self.shared.parallel && !self.shared.linger.is_zero() {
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

    /// Test rendezvous inside the pre-park spin: the actor sends once, then
    /// waits for the resume before it checks the channel. Taken once, so the
    /// actor runs free afterwards.
    #[cfg(test)]
    fn spin_pause(&self) {
        let pause = self.shared.spin_pause.lock().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.try_send(());
            let _ = resume.recv();
        }
    }

    /// Test rendezvous, taken after the wake and under the publication lock,
    /// before anything is consumed: the actor stops draining and no worker can
    /// publish inline, so a producer's bounded inbox can fill. The hook is
    /// one-shot, so the actor runs free afterwards.
    #[cfg(test)]
    fn test_pause(&self) {
        let hook = self.core.upgrade().and_then(|core| {
            let mut hooks = core.test_hooks.lock();
            let hook = hooks.actor_pause.take();
            // Set under the same lock the inline check takes, so a worker that
            // observes the hook gone also observes the park.
            self.shared.paused.store(hook.is_some(), Ordering::Release);
            hook
        });
        if let Some((entered, resume)) = hook {
            let _ = entered.try_send(());
            let _ = resume.recv();
            self.shared.paused.store(false, Ordering::Release);
        }
    }

    /// Test rendezvous after the wake and before the publication guard, so a
    /// queued receipt stays queued while a test holds a worker between its two
    /// inline checks. Taken once.
    #[cfg(test)]
    fn before_drain_pause(&self) {
        let pause = self
            .core
            .upgrade()
            .and_then(|core| core.test_hooks.lock().before_drain.take());
        if let Some((entered, resume)) = pause {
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
        if self.shared.parallel {
            // Parallel publication: the harvesters publish on their own
            // threads; there are no inbox messages to drain. Bounded
            // quiescence: wait (configured timeout) for every harvester
            // that entered `publish_one` to finish, then cross the
            // resolved prefix once so the stop reply owes a finalized
            // state. A harvester that outlives the bound is answered by
            // the failed floor below, as any unresolved caller is.
            if let Some(core) = self.core.upgrade() {
                let deadline = Instant::now() + core.config.timeout;
                while self.shared.harvesters_in_flight.load(Ordering::Acquire) > 0
                    && Instant::now() < deadline
                {
                    thread::park_timeout(Duration::from_micros(100));
                }
                let mut credits = 0usize;
                // Best-effort, as the default drain ignores publication
                // errors: the floor below releases any leftover waiter.
                let _ = advance_cursor(&core, state, &mut credits, &self.shared.cursor_backlog);
                let _ = core.admission.return_slots(credits);
            }
            if self.shared.fail_requested.swap(false, Ordering::AcqRel) {
                self.finish_failure();
            }
            // Batches that arrive after the shutdown checkpoint only make
            // the in-memory state newer than the stored region, which
            // replay covers.
            self.shared.floor.fail();
            if let Some(reply) = reply {
                let _ = reply.send(());
            }
            return;
        }
        // Bounded passes, as in the service loop: each pass pops at most the
        // admitted window, which is exactly the number of distinct sequences a
        // burst can hold.
        loop {
            let burst = drain_receipts(&self.shared);
            if burst.is_empty() {
                break;
            }
            // Without an owner nothing can publish; the outcome installs are
            // moot and the stop reply below still releases the joiner.
            if let Some(core) = self.core.upgrade() {
                // Shutdown finalizes inline: the stop reply owes a settled
                // database, and a deferred tail would outlive this turn.
                let _ = run_publication(
                    &self.shared,
                    &core,
                    state,
                    burst,
                    SmallVec::new(),
                    PassRunner::Actor,
                    false,
                );
            }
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

/// Who runs a publication pass and what the pass owes after it.
///
/// The actor samples its own busy time and wakes every owner of the burst: a
/// worker that stopped submitting on a full inbox retries when the pass frees
/// its permit. An inline pass runs on an owner worker: it owes no busy sample
/// (this is not the actor thread) and no wake for its own caller's owner — the
/// caller is that worker, which rechecks its owner queue every turn — but
/// every other owner of the burst, whose worker may be parked on the room
/// gate.
enum PassRunner {
    /// The actor thread.
    Actor,
    /// An owner worker, named by the owner whose frame it publishes.
    Worker(u32),
}

/// One publication pass over a burst of receipts plus the aborts collected
/// before it. Runs under the publication lock, on the actor thread or on the
/// owner worker of an inline frame: `PassRunner` marks which, and what the
/// pass owes afterwards.
fn run_publication(
    shared: &PublisherShared,
    core: &WriteCore,
    state: &mut PublisherState,
    burst: SmallVec<[ReceiptMsg; RECEIPT_BURST]>,
    aborts: SmallVec<[AbortRequest; 2]>,
    runner: PassRunner,
    defer: bool,
) -> (bool, FinalizeTail) {
    let started = Instant::now();
    let from = state.published_next;
    // `work` is seeded by `validate_receipts` only, after a receipt passes
    // every check: seeding it here as well would push each sequence twice
    // and the strictly-increasing pop invariant would fail-stop the pass.
    let work = PublicationWork::default();
    let mut workers: SmallVec<[u32; RECEIPT_BURST]> = SmallVec::new();
    for message in &burst {
        if let Some(counters) = &shared.counters {
            counters.record_publication_lag(super::super::elapsed(message.handed));
        }
        workers.push(message.owner);
    }
    let mut published = SmallVec::<[Published; 4]>::new();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        publish_pass(state, shared, core, burst, &aborts, &mut published, work)
    }))
    .unwrap_or_else(|_| Err(LocalDbError::new("native publication callback panicked")));
    if matches!(runner, PassRunner::Actor) {
        let busy = super::super::elapsed(started);
        if let Some(counters) = &shared.counters {
            counters.record_actor_busy(busy);
        }
    }
    #[cfg(test)]
    {
        shared
            .published
            .fetch_add(published.len() as u64, Ordering::Relaxed);
        shared
            .order
            .lock()
            .extend(published.iter().map(|entry| entry.sequence));
    }
    let result = match outcome {
        Ok(next) => {
            // Release: a caller that observes this value with `Acquire`
            // returns without any lock, so the index cut advanced just
            // before is visible to it.
            shared.floor.advance(from, next);
            Ok(())
        }
        Err(error) => {
            core.begin_failure(&error);
            Err(error)
        }
    };
    // The deferred tail applies only to a successful pass: a failed pass
    // finalizes inline, as today (the failure path installs the unknown
    // outcomes and releases the slots under the lock).
    let defer_effective = defer && result.is_ok();
    shared
        .resident_bytes
        .store(state.recent.resident_bytes(), Ordering::Relaxed);
    if core.write_timeline.enabled() && !defer_effective {
        for entry in &published {
            core.write_timeline.batch_event(
                entry.batch.version(),
                WriteTimelineStage::Published,
                None,
                None,
            );
        }
    }
    if result.is_err() {
        core.finish_failure();
    }
    // Finalization runs for every entry the pass inserted, on the failure
    // path too: `finalize_published` installs the unknown outcome when the
    // authority is failed, and the slot/charge release must still happen so
    // shutdown's settle wait can finish.
    let mut slots = 0usize;
    let mut partitions = SmallVec::<[(usize, usize); 4]>::new();
    partitions.resize(core.partition_indexes.len(), (0, 0));
    for request in &aborts {
        if let Some(entry) = partitions.get_mut(request.allocation.owner) {
            entry.0 += 1;
            entry.1 += request.allocation.records;
        }
        slots += finalize_slot(core, request.allocation.sequence);
    }
    let published_count = published.len() as u64;
    // Counted before `finalize_published` installs any caller outcome, so an
    // acknowledged write always observes its own publication.
    core.stats
        .published_batches
        .fetch_add(published_count, Ordering::Relaxed);
    let mut tail: FinalizeTail = SmallVec::new();
    let mut finalize_error = None;
    for entry in published.drain(..) {
        let partition = core
            .partition_indexes
            .get(&entry.address.partition)
            .copied();
        if let Some(charges) = partition.and_then(|partition| partitions.get_mut(partition)) {
            charges.0 += 1;
            charges.1 += entry.batch.mutations().len();
        }
        if defer_effective && core.write_timeline.enabled() {
            // Batched with the finalize walk in defer mode (C1 Change 2
            // item 2): one pass emits the event instead of the separate
            // walk above.
            core.write_timeline.batch_event(
                entry.batch.version(),
                WriteTimelineStage::Published,
                None,
                None,
            );
        }
        match finalize_published(core, entry, defer_effective, shared, &mut tail) {
            Ok(count) => slots += count,
            Err(error) => {
                if finalize_error.is_none() {
                    finalize_error = Some(error);
                }
            }
        }
    }
    if let Err(error) = core.admission.release_publication(slots, &partitions)
        && finalize_error.is_none()
    {
        finalize_error = Some(error);
    }
    if let Some(error) = finalize_error {
        core.begin_failure(&error);
        core.finish_failure();
    }
    // A worker that stopped submitting on a full inbox retries as soon as a
    // pass consumed its message. The actor wakes every owner of the burst; an
    // inline pass wakes every owner except its own caller — the caller is that
    // worker, which rechecks its owner queue every turn and needs no wake.
    let wake_skip = match runner {
        PassRunner::Actor => None,
        PassRunner::Worker(caller) => Some(caller),
    };
    for owner in workers {
        if Some(owner) != wake_skip
            && let Some(index) = core.partition_indexes.get(&owner).copied()
        {
            let _ = core.wake_owner(index);
        }
    }
    for request in aborts {
        let _ = request.reply.send(match &result {
            Ok(()) => Ok(()),
            Err(error) => Err(LocalDbError::new(error.message())),
        });
    }
    (result.is_ok(), tail)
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

/// The resolution and insert of one pass. Mirrors the pre-actor publication
/// pass, with the caller's publication state and the range barrier read through
/// [`RangeGate`].
fn publish_pass(
    state: &mut PublisherState,
    shared: &PublisherShared,
    core: &WriteCore,
    burst: SmallVec<[ReceiptMsg; RECEIPT_BURST]>,
    aborts: &[AbortRequest],
    published: &mut SmallVec<[Published; 4]>,
    mut work: PublicationWork,
) -> Result<u64, LocalDbError> {
    // C1 Change 2 item 1 (defer mode): cross the contiguous prefix inside the
    // insert loop, under the slot guard the iteration already holds.
    let defer = core.config.publication_defer_finalize;
    core.ensure_healthy()?;
    validate_receipts(core, burst, &mut work)?;
    for request in aborts {
        abort_allocation(state, shared, core, request, &mut work)?;
    }
    // Pass 1 publishes below any range barrier, pass 2 the range once its prefix
    // is contiguous, pass 3 the suffix it deferred. Without a barrier only pass 1
    // runs. Within a pass, pops strictly increase (PublicationWork) and every
    // popped generation is durable, unresolved and inside the admitted window
    // [reuse_next, next), whose length is at most the ring capacity. The bound
    // therefore covers all work; leftover work or a non-increasing pop is an
    // invariant violation and fail-stops.
    let stall_bound = publication_stall_bound(core);
    for _pass in 0..3 {
        let mut previous = None;
        let mut pops = 0usize;
        let mut published_count = 0usize;
        let mut since_publish = 0usize;
        let mut stalled_high = 0usize;
        loop {
            let Some(sequence) = work.pop() else { break };
            if since_publish >= stall_bound {
                return Err(LocalDbError::new(format!(
                    "publication dependency work exceeded the admitted window: \
                     pops={pops} published={published_count} since_publish={since_publish} \
                     bound={stall_bound} capacity={}",
                    core.sequencer.capacity()
                )));
            }
            pops += 1;
            if previous.is_some_and(|previous| sequence <= previous) {
                return Err(LocalDbError::new(
                    "publication work did not increase in sequence order",
                ));
            }
            previous = Some(sequence);
            if core.sequencer.resolved(sequence) {
                since_publish += 1;
                stalled_high = stalled_high.max(since_publish);
                continue;
            }
            if core.sequencer.resolution(sequence) != Some(Resolution::Durable) {
                return Err(LocalDbError::new(
                    "publication work has no durable generation",
                ));
            }
            match shared.range.sequence() {
                // Durable, unpublished: requeued when the range resolves.
                Some(range) if sequence > range => match shared.range.defer(sequence) {
                    Deferred::Accepted => {
                        since_publish += 1;
                        stalled_high = stalled_high.max(since_publish);
                        continue;
                    }
                    Deferred::NoBarrier => {}
                    Deferred::Overflow => return Err(overflow_error()),
                },
                // Rearmed below once the lower prefix is contiguous.
                Some(range) if sequence == range && state.published_next != sequence => {
                    since_publish += 1;
                    stalled_high = stalled_high.max(since_publish);
                    continue;
                }
                _ => {}
            }
            let slot = core.sequencer.slot(sequence);
            let mut data = slot.data.lock();
            if let Some(predecessor) = data
                .predecessors
                .iter()
                .copied()
                .find(|predecessor| !core.sequencer.resolved(*predecessor))
            {
                state
                    .dependents
                    .entry(predecessor)
                    .or_default()
                    .push(sequence);
                since_publish += 1;
                stalled_high = stalled_high.max(since_publish);
                continue;
            }
            let durable = data
                .receipt
                .ok_or_else(|| LocalDbError::new("durable slot has no receipt"))?;
            let SlotPublication {
                batch,
                routing,
                last_mutation,
            } = data
                .publication
                .take()
                .ok_or_else(|| LocalDbError::new("durable slot has no publication payload"))?;
            if data.last_mutation != Some(last_mutation) {
                return Err(LocalDbError::new(
                    "publication mutation frontier differs from its slot",
                ));
            }
            // The position key is the address's (partition, segment generation).
            // It must be a retained fencing generation of that owner, or the
            // entry this publication creates is one no scan reads and the
            // stream's files could be retired unseen: fail the database before
            // anything publishes.
            {
                let address = durable.appended().address();
                stream_positions::admit_stream(
                    &state.positions,
                    &state.retained_epochs,
                    &core.partition_indexes,
                    address.partition,
                    address.segment_generation,
                )?;
            }
            #[cfg(test)]
            crate::failpoints::write_model::boundary("publication_before");
            // Test-only leaf mutex: injects a native publication callback error
            // for one generation.
            #[cfg(test)]
            if core.test_hooks.lock().fail_publication == Some(sequence) {
                return Err(LocalDbError::new("injected publication callback failure"));
            }
            // The tracker pass publishes receipts the inline path did not
            // take, so it samples the publish time of those frames too: the
            // gauge must count every publication, not only harvester ones.
            let _timer = PublishOneTimer::new(shared.counters.as_deref());
            routing
                .publish(&batch, durable, &core.table)
                .map_err(LocalDbError::component)?;
            #[cfg(test)]
            crate::failpoints::write_model::boundary("publication_after");
            core.sequencer
                .transition(sequence, Resolution::Durable, Resolution::Published)?;
            // The retry window answers a repeated operation id with this receipt
            // instead of appending the batch again.
            state.recent.push(super::super::RecentReceipt {
                id: batch.id(),
                version: batch.version(),
                digest: batch.digest(),
            });
            state.upper = Some(
                state
                    .upper
                    .map_or(last_mutation, |upper| upper.max(last_mutation)),
            );
            // The checkpoint-visible state advances only when the contiguous
            // prefix crosses this sequence, never at insert: a batch inserted
            // beyond an unresolved hole must not make `positions` name an end
            // that the stored region does not cover (I3). The crossing consumes
            // this entry under the slot guard.
            state.pending_extents.insert(
                sequence,
                PendingExtent {
                    address: durable.appended().address(),
                    encoded_len: batch.encoded().len(),
                },
            );
            published_count += 1;
            since_publish = 0;
            published.push(Published {
                sequence,
                batch,
                address: durable.appended().address(),
            });
            // The insert crosses the contiguous prefix: apply the checkpoint-
            // visible state now, under the slot guard this iteration already
            // holds, instead of re-locking the sequence in advance_prefix.
            // Crossing stays conditional on the contiguous prefix (I3): a
            // sequence inserted beyond a hole records nothing here.
            if defer && sequence == state.published_next {
                apply_crossed_prefix(state, sequence, last_mutation)?;
            }
            if let Some(dependents) = state.dependents.remove(&sequence) {
                for dependent in dependents {
                    work.push(dependent);
                }
            }
        }
        #[cfg(test)]
        core.note_publication_pops(pops, published_count, stalled_high);
        advance_prefix(core, state)?;
        match shared.range.sequence() {
            // The range published: release it and requeue its suffix.
            Some(range) if state.published_next > range => {
                if let Some(deferred) = shared.range.release() {
                    for sequence in deferred {
                        work.push(sequence);
                    }
                }
            }
            // The lower prefix became contiguous with the range durable.
            Some(range)
                if state.published_next == range
                    && core.sequencer.resolution(range) == Some(Resolution::Durable) =>
            {
                work.push(range);
            }
            _ => {}
        }
        if work.is_empty() {
            break;
        }
    }
    if !work.is_empty() {
        return Err(LocalDbError::new(
            "publication barrier work exceeded its passes",
        ));
    }
    advance_prefix(core, state)?;
    if let Some(cut) = core.durable_cut.get() {
        cut.published(state.published_next);
    }
    // Every member of every batch below `published_next` is inserted into the
    // native index; the aborted generations in between have no effect. This is
    // the loader's contiguous applied cut and the exclusive flush bound.
    core.table.advance_applied(BatchVersion {
        epoch: core.epoch,
        sequence: state.published_next,
    });
    Ok(state.published_next)
}

/// Walks the contiguous `Published`/`Aborted` prefix from `published_next` and
/// applies, per crossed sequence, everything the checkpoint may observe: the
/// latest mutation, the batch's extent and the tail counters. A batch that was
/// inserted beyond a hole records nothing until the hole resolves, so a
/// `Capture` taken at any instant names a frontier that covers every position
/// it reports.
fn advance_prefix(core: &WriteCore, state: &mut PublisherState) -> Result<(), LocalDbError> {
    for _ in 0..core.sequencer.capacity() {
        let sequence = state.published_next;
        match core.sequencer.resolution(sequence) {
            Some(Resolution::Published) => {
                let data = core.sequencer.slot(sequence).data.lock();
                let last = data
                    .last_mutation
                    .ok_or_else(|| LocalDbError::new("published slot lost its last mutation"))?;
                drop(data);
                apply_crossed_prefix(state, sequence, last)?;
            }
            Some(Resolution::Aborted) => {}
            _ => break,
        }
        state.published_next = sequence + 1;
    }
    Ok(())
}

/// Applies one crossed prefix entry: the checkpoint-visible state and the
/// extent record, then advances `published_next`. The caller holds the
/// sequence's `last_mutation`, read under the slot guard as before; the entry
/// leaves the pending-extent map only at the contiguous crossing, so a
/// `Capture` at any instant names a frontier covering every position it
/// reports (I3).
fn apply_crossed_prefix(
    state: &mut PublisherState,
    sequence: u64,
    last: MutationVersion,
) -> Result<(), LocalDbError> {
    let pending = state
        .pending_extents
        .remove(&sequence)
        .ok_or_else(|| LocalDbError::new("published slot lost its pending extent"))?;
    apply_crossed_extent(state, sequence, last, pending)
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

/// Receipt validation, in message order per owner. Every check fail-stops
/// instead of publishing a generation that does not match its admission.
fn validate_receipts(
    core: &WriteCore,
    burst: SmallVec<[ReceiptMsg; RECEIPT_BURST]>,
    work: &mut PublicationWork,
) -> Result<(), LocalDbError> {
    for message in burst {
        if !core.partition_indexes.contains_key(&message.owner) {
            return Err(LocalDbError::new("receipt names an unregistered owner"));
        }
        for (sequence, durable) in message.receipts {
            let receipt = durable.appended();
            let version = receipt.version();
            if version
                != (BatchVersion {
                    epoch: core.epoch,
                    sequence,
                })
                || receipt.address().partition != message.owner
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
            // The timeline session mutex is a leaf lock.
            core.write_timeline.batch_event(
                version,
                WriteTimelineStage::DurableObserved,
                None,
                None,
            );
            work.push(sequence);
        }
    }
    Ok(())
}

/// Aborts an allocation that never became owner READY.
fn abort_allocation(
    state: &mut PublisherState,
    shared: &PublisherShared,
    core: &WriteCore,
    request: &AbortRequest,
    work: &mut PublicationWork,
) -> Result<(), LocalDbError> {
    let sequence = request.allocation.sequence;
    if core.sequencer.resolution(sequence) != Some(Resolution::Allocated) {
        return Err(LocalDbError::new("abort has no allocated generation"));
    }
    let slot = core.sequencer.slot(sequence);
    let mut data = slot.data.lock();
    if data.receipt.is_some() || data.publication.is_some() || data.outcome.is_some() {
        return Err(LocalDbError::new(
            "allocated abort already has write effects",
        ));
    }
    core.sequencer
        .transition(sequence, Resolution::Allocated, Resolution::Aborted)?;
    data.outcome = Some(Err(LocalDbError::new(request.error.message())));
    slot.mark_outcome_installed();
    debug_assert!(
        data.outcome.as_ref().is_some_and(|outcome| outcome
            .as_ref()
            .is_err_and(|error| error.uncertain_version.is_none())),
        "an abort must install a definite outcome with no uncertain version",
    );
    if let Some(dependents) = state.dependents.remove(&sequence) {
        for dependent in dependents {
            work.push(dependent);
        }
    }
    drop(data);
    // A DropCells slot aborted before READY has no WAL effect: release its
    // barrier and requeue the deferred suffix.
    if let Some(deferred) = shared.range.release_if(sequence) {
        for deferred in deferred {
            work.push(deferred);
        }
    }
    Ok(())
}

/// Parallel-mode abort: the same transition and outcome install as
/// [`abort_allocation`], but the released dependents come from the aborted
/// slot's `SlotData.dependents` (parallel mode tracks them per slot; the
/// state map stays empty) and run through the harvester worklist. The
/// aborted generation is NOT finalized here: the tracker's cursor calls
/// `complete_resolve` at its crossing, which is also what returns its slot
/// credits. The allocation's partition charge is accumulated for the
/// caller's `release_publication`.
fn abort_allocation_parallel(
    shared: &PublisherShared,
    core: &WriteCore,
    request: &AbortRequest,
    work: &mut SmallVec<[u64; 16]>,
    charges: &mut [(usize, usize)],
) -> Result<(), LocalDbError> {
    let sequence = request.allocation.sequence;
    if core.sequencer.resolution(sequence) != Some(Resolution::Allocated) {
        return Err(LocalDbError::new("abort has no allocated generation"));
    }
    let slot = core.sequencer.slot(sequence);
    let mut data = slot.data.lock();
    if data.receipt.is_some() || data.publication.is_some() || data.outcome.is_some() {
        return Err(LocalDbError::new(
            "allocated abort already has write effects",
        ));
    }
    core.sequencer
        .transition(sequence, Resolution::Allocated, Resolution::Aborted)?;
    data.outcome = Some(Err(LocalDbError::new(request.error.message())));
    slot.mark_outcome_installed();
    debug_assert!(
        data.outcome.as_ref().is_some_and(|outcome| outcome
            .as_ref()
            .is_err_and(|error| error.uncertain_version.is_none())),
        "an abort must install a definite outcome with no uncertain version",
    );
    // Wake the waiting caller and clean the generation's dependency keys,
    // as the default pass does in `finalize_slot`; here it happens before
    // the guard drops, so the last slot touches stay in one hold. The
    // tracker's cursor finalizes the generation (FINALIZED and its slot
    // credits) when it crosses.
    slot.done.notify_all();
    let keys = std::mem::take(&mut data.keys);
    let dependents = std::mem::take(&mut data.dependents);
    drop(data);
    core.dependencies.remove(&keys, sequence);
    work.extend(dependents);
    if let Some(entry) = charges.get_mut(request.allocation.owner) {
        entry.0 += 1;
        entry.1 += request.allocation.records;
    }
    // A DropCells slot aborted before READY has no WAL effect: release its
    // barrier and requeue the deferred suffix.
    if let Some(deferred) = shared.range.release_if(sequence) {
        work.extend(deferred);
    }
    Ok(())
}

/// The off-path tracker's pass over the resolved prefix (parallel
/// publication), under the publication lock. Scans from `published_next`,
/// bounded by the sequencer capacity: a `Published` sequence is crossed under
/// its slot guard — the harvester installed its outcome, claimed its
/// dependents and wrote `pending` before the Release CAS, and the guard
/// hand-off orders the crossing after all of it — then the generation is
/// finalized with `complete_resolve`, whose returned credits go to `credits`
/// for the caller's `return_slots`. An `Aborted` sequence is crossed and
/// finalized without a payload: the abort path installed its outcome. The
/// scan stops at the first unresolved sequence; `Inserting` and holes wait
/// for their harvesters.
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
                // backlog entry. The Aborted branch never incremented it.
                backlog.fetch_sub(1, Ordering::AcqRel);
            }
            Some(Resolution::Aborted) => {
                state.published_next = sequence + 1;
                *credits += core.sequencer.complete_resolve(sequence);
            }
            _ => break,
        }
    }
    Ok(())
}

/// What one tracker pass owes its caller: the pass result, the slot credits
/// (`return_slots`) and the accumulated partition charges
/// (`release_publication`). The pass answers the abort requests itself, as
/// the default pass does.
struct TrackerOutcome {
    result: Result<(), LocalDbError>,
    credits: usize,
    partitions: SmallVec<[(usize, usize); 4]>,
}

/// One off-path tracker pass (parallel publication), under the publication
/// lock: apply the collected aborts, advance the cursor over the resolved
/// prefix, honor the `DropCells` barrier (release + re-run of the deferred
/// suffix, re-arm of the range's own sequence), and run released dependents
/// through the harvester worklist. Bounded like [`publish_pass`]: at most
/// three barrier passes, each bounded by the sequencer capacity.
fn tracker_pass(
    shared: &PublisherShared,
    core: &WriteCore,
    state: &mut PublisherState,
    aborts: SmallVec<[AbortRequest; 2]>,
) -> TrackerOutcome {
    let mut partitions: SmallVec<[(usize, usize); 4]> = SmallVec::new();
    partitions.resize(core.partition_indexes.len(), (0, 0));
    let mut credits = 0usize;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut work: SmallVec<[u64; 16]> = SmallVec::new();
        // Aborts under the state: outcome install, released dependents and
        // any deferred suffix onto the worklist.
        for request in &aborts {
            abort_allocation_parallel(shared, core, request, &mut work, &mut partitions)?;
        }
        for _pass in 0..3 {
            advance_cursor(core, state, &mut credits, &shared.cursor_backlog)?;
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
                    core.publisher.publish_sequence(
                        core,
                        range,
                        &mut work,
                        &mut partitions,
                        true,
                    )?;
                    range_published = true;
                }
                _ => {}
            }
            if work.is_empty() && !range_published {
                break;
            }
            core.publisher
                .drain_work(core, &mut work, &mut partitions)?;
        }
        Ok(())
    }))
    .unwrap_or_else(|_| Err(LocalDbError::new("native publication callback panicked")));
    // Answer the aborts with the pass outcome, as the default pass does.
    for request in aborts {
        let _ = request.reply.send(match &result {
            Ok(()) => Ok(()),
            Err(error) => Err(LocalDbError::new(error.message())),
        });
    }
    TrackerOutcome {
        result,
        credits,
        partitions,
    }
}

/// The read-cache warm for one published batch: the DropCells eviction, or
/// the per-put prepared insertion. It runs inline today; under
/// `publication_defer_finalize` the entry moves to the bounded warm queue
/// and this runs from [`drain_warm`], outside the publication lock. The cache
/// is derivative: the native index is authoritative and resolves reads to
/// positions, so a deferred warm costs a tier-2 read until drained and never
/// serves a wrong value. A DropCells eviction deferral extends the residency
/// of covered rows; a cache hit is never authoritative and [`WARM_QUEUE_CAP`]
/// bounds the queue.
fn warm_published(core: &WriteCore, entry: Published) -> Result<(), LocalDbError> {
    let Published { batch, address, .. } = entry;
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
    Ok(())
}

/// The in-flight retirement, the caller outcome and the caller tail for one
/// published batch. Under `publication_defer_finalize` on a successful pass
/// the warm entry moves to the bounded queue and the notify/cleanup/resolve
/// tail moves to `tail`; [`run_finalize_tail`] runs it after the publication
/// lock is released and returns the slot credits. The return is the slot
/// count this call releases now (zero when deferred).
fn finalize_published(
    core: &WriteCore,
    entry: Published,
    defer: bool,
    shared: &PublisherShared,
    tail: &mut FinalizeTail,
) -> Result<usize, LocalDbError> {
    let Published {
        sequence,
        batch,
        address,
    } = entry;
    // Copies the retirement, the outcome and the event need; the batch itself
    // moves to the warm queue when the warm is deferred.
    let operation = batch.id().operation;
    let version = batch.version();
    if defer {
        let mut warm = shared.warm.lock();
        if warm.len() < WARM_QUEUE_CAP {
            warm.push_back(Published {
                sequence,
                batch,
                address,
            });
        } else {
            // A full queue warms inline: warm work is never lost, only moved.
            warm_published(
                core,
                Published {
                    sequence,
                    batch,
                    address,
                },
            )?;
        }
    } else {
        warm_published(
            core,
            Published {
                sequence,
                batch,
                address,
            },
        )?;
    }
    // The receipt is already in the window, so the in-flight entry can go: a
    // retry now answers from the window. The in-flight-first lookup sees one of
    // them at every instant, which is what makes retiring after the push safe.
    core.in_flight.retire(operation, sequence);
    let slot = core.sequencer.slot(sequence);
    {
        let mut data = slot.data.lock();
        if data.outcome.is_none() {
            data.outcome = Some(
                core.ensure_healthy()
                    .map(|()| version)
                    .map_err(|error| LocalDbError::unknown(version, error)),
            );
            slot.mark_outcome_installed();
            debug_assert!(
                data.outcome.as_ref().is_some_and(|outcome| outcome.is_ok()
                    || outcome
                        .as_ref()
                        .is_err_and(|error| error.uncertain_version.is_some())),
                "a published outcome is Ok or carries an uncertain version",
            );
        }
    }
    if defer {
        // The caller tail runs after the publication lock is released; the
        // reply-queued event travels with it, and the slot credits come from
        // `run_finalize_tail`.
        tail.push((sequence, version));
        return Ok(0);
    }
    let slots = finalize_slot(core, sequence);
    // finalize_slot notified the caller: the old reply-queued point.
    core.write_timeline
        .batch_event(version, WriteTimelineStage::CallerReplyQueued, None, None);
    Ok(slots)
}

fn finalize_slot(core: &WriteCore, sequence: u64) -> usize {
    let slot = core.sequencer.slot(sequence);
    let mut data = slot.data.lock();
    slot.done.notify_all();
    let mut keys = std::mem::take(&mut data.keys);
    drop(data);
    core.dependencies.remove(&keys, sequence);
    // Only a spilled key table is worth returning for reuse. A scalar write's
    // keys are inline, so the second slot acquisition would buy nothing: skip
    // it and let the next generation rebuild inline.
    if keys.spilled() {
        keys.clear();
        slot.data.lock().keys = keys;
    }
    // FINALIZED follows outcome, notification and dependency cleanup. The caller
    // may already have released, but cannot reuse this generation.
    core.sequencer.complete_resolve(sequence)
}

/// Runs the deferred finalize tail outside the publication lock, on the
/// publishing thread, immediately after the release: per sequence the notify,
/// dependency cleanup and FINALIZED of [`finalize_slot`] — the old order
/// inside one critical section — then the reply-queued events, then the
/// bounded warm drain, then the slot credits the completions earned. The tail
/// takes only leaf locks (sequencer slot, dependency shards, admission
/// budget, cache shards, timeline session); the publication lock is not held.
/// Publication writes no disk bytes, so the tail moves completion work, never
/// durability. A credit-release mismatch is a programmer error: fail-stop, as
/// the in-lock release does.
fn run_finalize_tail(core: &WriteCore, shared: &PublisherShared, tail: FinalizeTail) {
    let mut slots = 0usize;
    for (sequence, version) in tail {
        slots += finalize_slot(core, sequence);
        core.write_timeline
            .batch_event(version, WriteTimelineStage::CallerReplyQueued, None, None);
    }
    drain_warm(core, shared);
    if let Err(error) = core.admission.return_slots(slots) {
        core.begin_failure(&error);
        core.finish_failure();
    }
}

/// Drains the deferred read-cache warm queue outside the publication lock.
/// The queue is bounded ([`WARM_QUEUE_CAP`]); entries that could not enter it
/// were warmed inline, so nothing is lost. A warm failure fail-stops, as the
/// inline warm's error does in [`finalize_published`].
fn drain_warm(core: &WriteCore, shared: &PublisherShared) {
    let entries = std::mem::take(&mut *shared.warm.lock());
    let mut failed = None;
    for entry in entries {
        if let Err(error) = warm_published(core, entry) {
            failed = Some(error);
            break;
        }
    }
    if let Some(error) = failed {
        core.begin_failure(&error);
        core.finish_failure();
    }
}

impl WriteCore {
    /// Publishes one harvested frame inline or hands it to the actor. Runs on
    /// the owner worker: neither path blocks on publication, and the inline
    /// path takes the shared publication lock for the actor's receipt service
    /// step and its passes.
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
        // Parallel publication: the harvesting thread publishes its own frame
        // and the actor is an off-path tracker. The acknowledgement is the
        // slot outcome `publish_one` installs, so no inbox hand-off runs here.
        if self.config.parallel_publication {
            let outcome = self
                .publisher
                .publish_one(self, HarvestContext { owner, receipts });
            return match outcome {
                PublishOutcome::Published => Offered::Accepted,
                PublishOutcome::Discarded => Offered::Discarded,
            };
        }
        match self.publisher.try_inline(self, owner, receipts) {
            Ok(offered) => offered,
            Err(receipts) => {
                let offered = self.publisher.offer(owner, receipts);
                // Flat combining: the hand-off is queued, so this writer may
                // itself take the lock and publish the combined burst instead
                // of waiting for the actor's next turn. Bounded by the config
                // budget; zero keeps today's behaviour: no spin, and the
                // receipt waits for the actor's next turn as before. A
                // nonzero budget spins here for this writer's own
                // publication. The spin occupies the owner worker, so a write
                // that arrives during the spin can wait up to the budget for
                // its next turn (its seal). Budget 0 is the non-waiting option.
                if matches!(offered, Offered::Accepted)
                    && self.config.publication_combine_budget_us > 0
                {
                    let budget = Duration::from_micros(self.config.publication_combine_budget_us);
                    if self.publisher.try_combine(self, owner, budget) {
                        return Offered::Accepted;
                    }
                }
                offered
            }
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
        // An uncertain append can already have changed WAL bytes. It is never an
        // abort: fail finalization marks every unresolved generation UNKNOWN,
        // poisons value delivery and closes/wakes all admissions.
        self.fail(match version {
            Some(version) => LocalDbError::unknown(version, error),
            None => error,
        });
    }

    pub(super) fn abort_allocated(
        self: &Arc<Self>,
        queue: &super::owner_queue::OwnerQueue,
        allocation: AbortedAllocation,
        error: LocalDbError,
    ) -> Result<(), LocalDbError> {
        let result = (|| {
            let sequence = allocation.sequence;
            if self.sequencer.resolution(sequence) != Some(Resolution::Allocated) {
                return Err(LocalDbError::new("abort has no allocated generation"));
            }
            // Remove ownership before ABORTED becomes visible to the contiguous
            // floor, so a racing retry cannot be left waiting on a dead slot: it
            // re-looks up outside this lock and allocates a fresh generation.
            self.in_flight.retire(allocation.operation, sequence);
            // D6: the generation becomes ABORTED before writer→publisher can
            // expose it to the contiguous floor, so no later publication pass
            // waits on it and no retry observes it as in flight.
            if queue.abort(allocation.owner_sequence) {
                self.wake_owner(allocation.owner)?;
            }
            self.publisher.request(|reply| ControlMsg::Abort {
                allocation,
                error,
                reply,
            })?
        })();
        if let Err(error) = &result {
            self.fail(LocalDbError::new(error.message()));
        }
        result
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
mod tests;

#[cfg(test)]
mod inline_combine_tests;

#[cfg(test)]
mod parallel_tests;
