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

mod actor;
mod caller;
mod entry;
mod guards;
mod handle;
mod harvest;
mod tracker;

pub(super) use guards::ChargeToken;

use super::super::{AuthorityManifest, LocalDbError, StreamPosition};
use super::completion::Harvested;
use super::core::PublisherState;
use super::floor::PublishedFloor;
use super::hooks::TestRequest;
use super::range::RangeGate;
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounters;
use crate::distributed::sharded_counter::ShardedCounter;
use arc_swap::ArcSwap;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;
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
    /// A test's observation or state edit, serialised like any other request.
    #[allow(dead_code, reason = "no value of the type exists outside tests")]
    Test(TestRequest),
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

#[cfg(test)]
mod parallel_tests;
#[cfg(test)]
mod test_access;
