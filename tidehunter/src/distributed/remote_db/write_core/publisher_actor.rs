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
//! (`PublisherHandle::try_inline`). Otherwise it enqueues the frame's receipts
//! and combines the hand-off itself (`PublisherHandle::offer`): without waking
//! the actor it re-takes the lock when free, drains the queue, and runs the
//! passes, repeating while the queue is non-empty. A worker whose `try_lock`
//! failed relies on the holder it failed behind re-checking `queue_depth`
//! after it releases — a SeqCst store-load pair argued at
//! [`PublisherHandle::try_enqueue`] — and the actor's bounded control wait is
//! the backstop for a holder that exits without the re-check. Both paths run
//! the one pass implementation under the one lock, so the order a caller can
//! observe is the order of the publication lock, and no message is drained
//! without the lock.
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
//! block is a bounded `recv_timeout` of `PUBLICATION_ACTOR_BACKSTOP`: after
//! each timeout the actor re-checks the receipt queue and drains a non-empty
//! one, so a message whose lock holder exited without the post-release
//! re-check is still published within one timeout. The coalescing `Wake` ends
//! a blocked receive and the shutdown flag ends the spin at its next check.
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
    StreamPosition, WriteTimelineStage,
};
use super::completion::{PublicationBudget, PublicationPermit};
use super::core::{PendingExtent, PublisherState, WriteCore};
use super::floor::PublishedFloor;
use super::range::{Deferred, RangeGate, overflow_error};
use super::sequencer::{Resolution, SlotPublication};
use crate::distributed::nvmeof::live_metrics::{InlineFallback, LiveNvmeCounters};
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::collections::BTreeMap;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
/// Backstop bound for the actor's blocking control wait. The wait is now a
/// bounded `recv_timeout`: after each timeout the actor re-checks the receipt
/// queue and drains a non-empty one, so a message whose lock holder exited
/// without the post-release re-check (a stop or fail path) is published within
/// one timeout even if every re-check is missed. The `backstop_drains` counter
/// is expected to stay near zero: the holder re-check is the primary
/// guarantee, this is the bound that catches a missed one.
const PUBLICATION_ACTOR_BACKSTOP: Duration = Duration::from_millis(1);

/// One harvested frame's receipts. Moved, never copied: `DurableBatch` is a
/// descriptor set (member address and digest), not the value bytes.
pub(in crate::distributed::remote_db) struct ReceiptMsg {
    owner: u32,
    receipts: Vec<(u64, DurableBatch)>,
    /// Hand-off time, for the publication-lag evidence.
    handed: Instant,
}

/// `(partition, fencing generation) → adopted callback start`.
type CallbackStartSet = BTreeMap<(u32, u64), u64>;

/// The merge step's answer: `None` when the proposal changes nothing.
type PreparedStarts = Result<Option<(AuthorityManifest, CallbackStartSet)>, LocalDbError>;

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
    /// The one publication state. The actor and an owner worker's inline fast
    /// path write it; the lock makes one publication pass at a time, which is
    /// the actor design's single-writer rule. The actor holds it across
    /// `drain_receipts` and its pass, so a drained message is never in flight
    /// while a worker can take the lock and publish a later frame.
    state: Mutex<PublisherState>,
    /// The receipt inboxes. The actor's service turn and an inline worker's
    /// combined pass drain them through the one [`drain_receipts`], under the
    /// publication lock: a message leaves an inbox exactly once, through that
    /// function.
    receipts: Mutex<Vec<mpsc::Receiver<ReceiptMsg>>>,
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
    /// The actor holds the publication lock for its service turn (the drain
    /// plus the pass). Evidence only: `try_inline` reads it to name the reason
    /// its `try_lock` failed, so a drain is not counted as another inline
    /// publisher. Nothing orders against it.
    actor_draining: AtomicBool,
    /// Test rendezvous inside the pre-park spin: the actor sends once, then
    /// waits for the resume. Taken once, so the actor runs free afterwards.
    #[cfg(test)]
    spin_pause: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    /// Test rendezvous under the publication lock, after a drain and before
    /// the pass: the holder sends once, then waits for the resume. Taken once,
    /// so the holder runs free afterwards. It parks a lock holder between its
    /// drain and its release, so a message enqueued in that window is published
    /// by the holder's post-release re-check rather than by the holder's
    /// current-turn drain (see `after_drain_pause`).
    #[cfg(test)]
    after_drain: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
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

impl PublisherShared {
    pub(in crate::distributed::remote_db) fn queue_depth(&self) -> usize {
        self.queue_depth.load(Ordering::Relaxed)
    }

    pub(in crate::distributed::remote_db) fn resident_bytes(&self) -> usize {
        self.resident_bytes.load(Ordering::Relaxed)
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
    pub(super) fn combining_passes(&self) -> u64 {
        self.counters
            .as_ref()
            .map_or(0, |counters| counters.combining_pass_count())
    }

    #[cfg(test)]
    pub(super) fn backstop_drains(&self) -> u64 {
        self.counters
            .as_ref()
            .map_or(0, |counters| counters.backstop_drain_count())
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

    /// Test rendezvous under the publication lock, after a drain and before
    /// the pass: the holder sends once, then waits for the resume. Taken once,
    /// so the holder runs free afterwards. It lets a test exercise the
    /// post-release re-check deterministically: park a holder between its
    /// drain and its release, enqueue from another thread (whose `try_lock`
    /// fails and whose deferred offer returns), then release the holder — the
    /// holder's post-release re-check publishes the enqueued frame.
    #[cfg(test)]
    pub(super) fn after_drain_pause(&self) {
        let pause = self.after_drain.lock().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.try_send(());
            let _ = resume.recv();
        }
    }
}

/// Consumes at most `RECEIPT_BURST` messages, round-robin by owner so one
/// busy owner cannot starve another's lag, and accounts the queue gauge and
/// returns each consumed message's receipt slot.
///
/// The one drain of the inboxes: the actor's service turn, an inline
/// worker's combined pass, and a worker's combining loop
/// (`PublisherHandle::combine_receipts`) call it alike, each under the
/// publication lock (the lock order is written at [`PublisherShared`]). A
/// message leaves an inbox exactly once, through this function, and its slot
/// is returned exactly once here.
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
                // Relaxed: this is the holder's own gauge accounting under
                // the publication lock. It is not the load of the store-load
                // pair argued at `try_enqueue` (that is the post-release
                // `queue_depth` re-check), so the lock's release orders it.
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
        self.0.exited.store(true, Ordering::Release);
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

/// What the actor's pre-park wait returned.
enum ControlWait {
    /// A control message, taken by the spin or by the blocking receive.
    Message(ControlMsg),
    /// The owner set the shutdown flag during the spin.
    Shutdown,
    /// Every control sender dropped.
    Closed,
    /// The bounded control wait expired and the receipt queue was non-empty:
    /// the backstop drain. No control message was taken.
    Backstop,
}

/// The control receiver the actor thread takes at spawn. The receipt
/// receivers and the publication state are already in [`PublisherShared`]: an
/// owner worker may publish inline before the actor thread starts.
struct PendingActor {
    inbox: mpsc::Receiver<ControlMsg>,
}

/// The owner's side of the actor. The put path reads the floor and either runs
/// the pass inline (`try_inline`) or offers the receipts: `offer` enqueues
/// them and the offering worker combines them itself (`combine_receipts`),
/// waking the actor only for control, stop and failure paths. The remaining
/// methods are cold-path control or observation.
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
        timeout: Duration,
        counters: Option<Arc<LiveNvmeCounters>>,
        floor: Arc<PublishedFloor>,
        range: Arc<RangeGate>,
        partition_indexes: &std::collections::HashMap<u32, usize>,
        state: PublisherState,
    ) -> Self {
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
        let resident_bytes = state.recent.resident_bytes();
        let shared = Arc::new(PublisherShared {
            floor,
            range,
            budgets,
            state: Mutex::new(state),
            receipts: Mutex::new(receivers),
            queue_depth: AtomicUsize::new(0),
            resident_bytes: AtomicUsize::new(resident_bytes),
            counters,
            shut: AtomicBool::new(false),
            fail_requested: AtomicBool::new(false),
            exited: AtomicBool::new(false),
            actor_draining: AtomicBool::new(false),
            #[cfg(test)]
            spin_pause: Mutex::new(None),
            #[cfg(test)]
            after_drain: Mutex::new(None),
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

    /// Reserves `messages` receipt-inbox slots for one owner, or `None` when
    /// the bound is reached. Runs on the owner worker before it seals a frame:
    /// holding the slots is what makes its later hand-off unrefusable, so a
    /// durable frame never waits behind the actor.
    pub(in crate::distributed::remote_db) fn try_reserve(
        &self,
        owner: u32,
        messages: usize,
    ) -> Option<PublicationPermit> {
        if self.stopped() {
            // Every later offer is discarded, so no inbox slot is needed.
            return Some(PublicationPermit::unmetered());
        }
        let index = *self.partition_indexes.get(&owner)?;
        self.shared.budgets.get(index)?.take(messages)
    }

    /// Receipt messages one owner's inbox can admit now. The owner worker
    /// sizes a frame's message count with it, so `try_reserve` never asks for
    /// more slots than the whole inbox holds.
    pub(in crate::distributed::remote_db) fn receipt_room(&self, owner: u32) -> usize {
        if self.stopped() {
            return usize::MAX;
        }
        self.partition_indexes
            .get(&owner)
            .and_then(|index| self.shared.budgets.get(*index))
            .map_or(0, |budget| budget.available())
    }

    /// Hands one frame's receipts over and combines the publication hand-off.
    /// Runs on the owner worker, which holds its `Client` mutex, so neither
    /// the enqueue nor the combining pass blocks on publication.
    ///
    /// This is the fallback path for a frame whose [`Self::try_inline`] could
    /// not take the publication lock. The receipts are pushed into the owner's
    /// inbox (the slot was reserved before the seal, so the enqueue is never
    /// refused), and then — without waking the actor — the worker runs the
    /// combining loop ([`Self::combine_receipts`]): it re-takes the lock when
    /// it is free, drains every queued receipt (this frame's message is in the
    /// inbox), runs the passes, and repeats while the queue is non-empty. If
    /// the lock is busy the worker returns: the holder it failed behind
    /// re-checks `queue_depth` after it releases (the store-load pair argued
    /// in [`Self::try_enqueue`]) and drains this message, so nothing is
    /// stranded and the actor is not woken for the receipt path.
    ///
    /// A pass that fail-stops maps to [`Offered::Discarded`] (every caller
    /// outcome is installed as unknown); a deferred or published hand-off maps
    /// to [`Offered::Accepted`]. [`Offered::Retained`] never occurs for a
    /// reserved hand-off: it means the permit accounting and the channel
    /// disagree, and the caller fail-stops its stream.
    pub(in crate::distributed::remote_db) fn offer(
        &self,
        core: &WriteCore,
        owner: u32,
        receipts: Vec<(u64, DurableBatch)>,
    ) -> Offered {
        match self.try_enqueue(owner, receipts) {
            Offered::Accepted => self.combine_receipts(core, owner),
            offered => offered,
        }
    }

    /// Pushes one frame's receipts into the owner's inbox without waking the
    /// actor. The slot was reserved by [`Self::try_reserve`] before the seal,
    /// so the enqueue is never refused for a reserved hand-off.
    ///
    /// Ordering: the `queue_depth` increment is `SeqCst` and happens before
    /// this caller's `try_lock` (in [`Self::combine_receipts`]) and before the
    /// actor's or a worker's post-pass depth re-check. The increment and a
    /// lock holder's post-release depth load form a store-load pair across two
    /// threads: the holder that a `try_lock` failed behind loads the depth
    /// after a `SeqCst` fence once it releases the lock. `SeqCst` on both sides
    /// is what guarantees the holder observes this increment, so the message
    /// this enqueue added is drained by that holder and is never stranded.
    /// `Relaxed` would let the store be reordered after the load on weakly
    /// ordered cores, stranding the message until the backstop fires.
    fn try_enqueue(&self, owner: u32, receipts: Vec<(u64, DurableBatch)>) -> Offered {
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
        // SeqCst: the store of the store-load pair argued above; the holder's
        // load is fenced after its unlock.
        let depth = self.shared.queue_depth.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(counters) = &self.shared.counters {
            counters.record_publication_queue_depth(depth as u64);
        }
        match sender.try_send(message) {
            Ok(()) => {
                // Counted only once the message is in the inbox: a test that
                // waits for the count also waits for the enqueue.
                #[cfg(test)]
                self.shared.actor_offers.fetch_add(1, Ordering::Release);
                Offered::Accepted
            }
            Err(mpsc::TrySendError::Full(message)) => {
                // Relaxed: accounting only. This decrement pairs with a
                // refused enqueue, never with a holder's re-check.
                self.shared.queue_depth.fetch_sub(1, Ordering::Relaxed);
                #[cfg(test)]
                self.shared.retained.fetch_add(1, Ordering::Relaxed);
                Offered::Retained(message.receipts)
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                // Relaxed: accounting only, as above.
                self.shared.queue_depth.fetch_sub(1, Ordering::Relaxed);
                Offered::Discarded
            }
        }
    }

    /// Test primitive: enqueue one frame's receipts and wake the actor, the
    /// pre-combining hand-off. The combining [`Self::offer`] would drain a
    /// queued message itself, so a test that needs a message to stay queued
    /// while the actor parks uses this instead. Production receipt hand-off is
    /// [`Self::offer`], which does not wake.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn enqueue_and_wake(
        &self,
        owner: u32,
        receipts: Vec<(u64, DurableBatch)>,
    ) -> Offered {
        let offered = self.try_enqueue(owner, receipts);
        if matches!(offered, Offered::Accepted) {
            self.wake();
        }
        offered
    }

    /// The combining loop. Takes the publication lock when it is free, drains
    /// every queued receipt (the caller's frame message is in the inbox), runs
    /// the passes in [`RECEIPT_BURST`] chunks with [`PassRunner::Worker`],
    /// releases, fences, and repeats while the queue is non-empty.
    ///
    /// This is the holder side of the store-load pair argued in
    /// [`Self::try_enqueue`]: after releasing, the fence orders the unlock
    /// before the `queue_depth` load, so a message a concurrent enqueuer added
    /// after this loop's drain is seen and drained here. The loop is bounded:
    /// each iteration drains the whole queue, so it makes progress, and it
    /// ends when a drain leaves the queue empty or the lock is busy (whose
    /// holder re-checks after its release).
    ///
    /// Control work the actor owns — a stop, an exit, a failure — is rechecked
    /// under the lock: no pass runs once one is requested. On those paths the
    /// actor is woken so it runs its drain-and-stop or services the failure.
    ///
    /// Slot accounting: the frame's own message was enqueued, so its slot is
    /// returned by the drain that consumes it; every drained message's slot is
    /// returned by [`drain_receipts`]. Each slot is returned exactly once.
    fn combine_receipts(&self, core: &WriteCore, owner: u32) -> Offered {
        // A parked actor is a test state that the combining path must not
        // bypass either: mirror `try_inline`'s refusal so a fallback worker
        // leaves its message queued (the actor's backstop then drives it to
        // the park) instead of publishing it itself.
        #[cfg(test)]
        {
            let parked = {
                let hooks = core.test_hooks.lock();
                hooks.actor_pause.is_some() || self.shared.paused.load(Ordering::Acquire)
            };
            if parked {
                return Offered::Accepted;
            }
        }
        loop {
            let Some(mut state) = self.shared.state.try_lock() else {
                // The lock is busy: another holder is running a pass. That
                // holder re-checks `queue_depth` after it releases (the
                // store-load pair in `try_enqueue`), so this frame's queued
                // message is drained by it. Nothing is stranded; do not wake
                // the actor for the receipt path.
                return Offered::Accepted;
            };
            // Control work the actor owns is rechecked under the lock: no pass
            // runs once a stop, an exit, or a failure is requested. Wake the
            // actor so it runs its drain-and-stop or services the failure.
            if self.stopped() || self.exited() || self.shared.fail_requested.load(Ordering::Acquire)
            {
                drop(state);
                self.wake();
                return Offered::Discarded;
            }
            // Drain everything the inboxes hold now, in the actor's
            // round-robin order and slot accounting. The loop is bounded by
            // the inbox capacity: every iteration removes at least one
            // message, and one owner's inbox holds at most `RECEIPT_INBOX`.
            let mut burst: SmallVec<[ReceiptMsg; RECEIPT_BURST]> = SmallVec::new();
            loop {
                let more = drain_receipts(&self.shared);
                if more.is_empty() {
                    break;
                }
                burst.extend(more);
            }
            #[cfg(test)]
            self.shared.after_drain_pause();
            // One pass per chunk, as the actor's turn and `try_inline` do. A
            // failed chunk runs the fail-stop sequence inside
            // [`run_publication`]: every caller outcome, including the
            // sequences of the chunks not yet run, is installed as unknown.
            let mut installed = true;
            while !burst.is_empty() {
                let take = burst.len().min(RECEIPT_BURST);
                let chunk: SmallVec<[ReceiptMsg; RECEIPT_BURST]> = burst.drain(..take).collect();
                // Evidence ordering: record the pass before it runs. The
                // pass publishes the chunk's outcomes and notifies their
                // callers from inside `run_publication`, so an observer of a
                // published outcome must already see this count.
                if let Some(counters) = &self.shared.counters {
                    counters.record_combining_pass();
                }
                installed = run_publication(
                    &self.shared,
                    core,
                    &mut state,
                    chunk,
                    SmallVec::new(),
                    PassRunner::Worker(owner),
                );
                if !installed {
                    break;
                }
            }
            drop(state);
            // Ordering: the fence orders this release before the depth load
            // below (the store-load pair with a concurrent enqueuer's
            // `try_enqueue`), so a message enqueued during the passes is seen
            // and drained here rather than slept on.
            std::sync::atomic::fence(Ordering::SeqCst);
            if self.shared.queue_depth() == 0 {
                return if installed {
                    Offered::Accepted
                } else {
                    Offered::Discarded
                };
            }
            // The queue is non-empty: a message arrived during the passes.
            // Loop and re-take the lock (bounded: each iteration drains).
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
    /// enqueued during the pass is drained by the post-release re-check below:
    /// the re-check re-takes the lock and combines, by the same SeqCst
    /// store-load pair `offer` argues (the enqueuer's increment precedes its
    /// `try_lock`; this holder's fenced depth load follows its release). A
    /// frame cannot overtake an earlier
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
        #[cfg(test)]
        self.shared.after_drain_pause();
        // One pass per chunk: a pass pops at most the admitted window, exactly
        // as the actor's turn pops one drain.
        let mut installed = true;
        while !burst.is_empty() {
            let take = burst.len().min(RECEIPT_BURST);
            let chunk: SmallVec<[ReceiptMsg; RECEIPT_BURST]> = burst.drain(..take).collect();
            installed = run_publication(
                &self.shared,
                core,
                &mut state,
                chunk,
                SmallVec::new(),
                PassRunner::Worker(owner),
            );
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
        // Liveness re-check (holder side of the store-load pair with an
        // enqueuer's `try_enqueue`): the fence orders this release before the
        // depth load, so a message enqueued during the pass is seen here and
        // combined now instead of waking the actor. The combining result is
        // this worker's extra work, not its own frame's outcome, so it is
        // ignored here. On a failed pass the fail-stop already ran, so wake
        // the actor to service the failure.
        if installed {
            std::sync::atomic::fence(Ordering::SeqCst);
            if self.shared.queue_depth() != 0 {
                self.combine_receipts(core, owner);
            }
        } else if self.shared.queue_depth() != 0 {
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

    fn wake(&self) {
        // Coalescing: `Full` means a request is already pending, and the actor
        // drains every inbox after it receives one.
        let _ = self.control.try_send(ControlMsg::Wake);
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
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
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
            // Ordering: this fence orders the previous turn's lock release
            // (the `state` guard dropping at the end of the loop body) before
            // this turn's `queue_depth` load below. With the enqueuer's SeqCst
            // depth increment (`PublisherHandle::try_enqueue`) this is the
            // holder side of the store-load pair that guarantees a queued
            // message is never slept on: an enqueuer whose `try_lock` failed
            // knows the holder it failed behind re-checks the depth here after
            // releasing, and drains. SeqCst on both sides is what makes the
            // pair hold on weakly ordered cores (see `try_enqueue`).
            std::sync::atomic::fence(Ordering::SeqCst);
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
                    // The bounded wait expired on a non-empty queue: the
                    // backstop. Fall through and drain it below.
                    ControlWait::Backstop => {}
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
            for message in drained {
                match message {
                    ControlMsg::Wake => {}
                    ControlMsg::Capture { reply } => {
                        let _ = reply.send(capture(&state));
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
                        let _ = reply.send(trim_commit(&mut state, generation));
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
                let _ = drain_receipts(&self.shared);
                continue;
            }
            let burst = drain_receipts(&self.shared);
            #[cfg(test)]
            self.shared.after_drain_pause();
            if (!burst.is_empty() || !aborts.is_empty())
                && let Some(core) = self.core.upgrade()
            {
                let _ = run_publication(
                    &self.shared,
                    &core,
                    &mut state,
                    burst,
                    aborts,
                    PassRunner::Actor,
                );
            }
        }
        // The owner is gone or stopped: nothing else can be published.
        self.shared.floor.fail();
    }

    /// Waits for one control message: a bounded spin, then the bounded
    /// blocking receive ([`Self::block_control`]). The spin skips the
    /// park-to-wake latency (see [`PUBLICATION_ACTOR_SPIN_BUDGET`]) and
    /// consumes nothing but a message, so it is cancellation safe.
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

    /// The pre-park wait: a bounded receive, not an unbounded block. The spin
    /// found nothing, so the actor parks; the timeout is the backstop bound.
    /// After each timeout the actor re-checks the receipt queue and returns
    /// [`ControlWait::Backstop`] for a non-empty queue, so a message whose
    /// lock holder exited without the post-release re-check (a stop or fail
    /// path) is still published within one timeout. Counted as a park fallback
    /// because the spin found nothing; a backstop drain is counted separately
    /// when it fires.
    fn block_control(&self, control: &mpsc::Receiver<ControlMsg>) -> ControlWait {
        if let Some(counters) = &self.shared.counters {
            counters.record_actor_park();
        }
        loop {
            // The owner sets this before it wakes the actor, so a stop never
            // waits out the backstop timeout.
            if self.shared.shut.load(Ordering::Acquire) {
                return ControlWait::Shutdown;
            }
            match control.recv_timeout(PUBLICATION_ACTOR_BACKSTOP) {
                Ok(message) => return ControlWait::Message(message),
                Err(mpsc::RecvTimeoutError::Disconnected) => return ControlWait::Closed,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // Backstop: the bounded wait expired with no control
                    // message. A non-empty receipt queue means a holder left a
                    // message behind without the post-release re-check, so the
                    // actor drains it now. The timeout is far longer than any
                    // store visibility delay, so the plain depth load observes
                    // a queued increment.
                    if self.shared.queue_depth() != 0 {
                        if let Some(counters) = &self.shared.counters {
                            counters.record_backstop_drain();
                        }
                        return ControlWait::Backstop;
                    }
                    // The queue is still empty: keep waiting.
                }
            }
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
                let _ = run_publication(
                    &self.shared,
                    &core,
                    state,
                    burst,
                    SmallVec::new(),
                    PassRunner::Actor,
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
) -> bool {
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
    shared
        .resident_bytes
        .store(state.recent.resident_bytes(), Ordering::Relaxed);
    if core.write_timeline.enabled() {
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
        match finalize_published(core, entry) {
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
    result.is_ok()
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
    for _pass in 0..3 {
        let mut previous = None;
        for _ in 0..core.sequencer.capacity() {
            let Some(sequence) = work.pop() else { break };
            if previous.is_some_and(|previous| sequence <= previous) {
                return Err(LocalDbError::new(
                    "publication work did not increase in sequence order",
                ));
            }
            previous = Some(sequence);
            if core.sequencer.resolved(sequence) {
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
                    Deferred::Accepted => continue,
                    Deferred::NoBarrier => {}
                    Deferred::Overflow => return Err(overflow_error()),
                },
                // Rearmed below once the lower prefix is contiguous.
                Some(range) if sequence == range && state.published_next != sequence => {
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
            published.push(Published {
                sequence,
                batch,
                address: durable.appended().address(),
            });
            if let Some(dependents) = state.dependents.remove(&sequence) {
                for dependent in dependents {
                    work.push(dependent);
                }
            }
        }
        if !work.is_empty() {
            return Err(LocalDbError::new(
                "publication dependency work exceeded the admitted window",
            ));
        }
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
                let pending = state
                    .pending_extents
                    .remove(&sequence)
                    .ok_or_else(|| LocalDbError::new("published slot lost its pending extent"))?;
                let view = state.checkpoint_state();
                *view.latest = Some(last);
                *view.live_latest =
                    Some(view.live_latest.map_or(last, |previous| previous.max(last)));
                *view.checkpoint_tail_batches += 1;
                *view.checkpoint_tail_bytes += pending.encoded_len;
                // The relocation scan and file retirement read these: the
                // stream's durable end only grows, and only at a crossing.
                stream_positions::record_extent(
                    view.positions,
                    pending.address.partition,
                    pending.address.segment_generation,
                    pending.address.offset,
                    pending.address.len,
                );
            }
            Some(Resolution::Aborted) => {}
            _ => break,
        }
        state.published_next = sequence + 1;
    }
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
    let mut data = core.sequencer.slot(sequence).data.lock();
    if data.receipt.is_some() || data.publication.is_some() || data.outcome.is_some() {
        return Err(LocalDbError::new(
            "allocated abort already has write effects",
        ));
    }
    core.sequencer
        .transition(sequence, Resolution::Allocated, Resolution::Aborted)?;
    data.outcome = Some(Err(LocalDbError::new(request.error.message())));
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

/// The read-cache warm, the in-flight retirement, the caller outcome and the
/// slot's return for one published batch.
fn finalize_published(core: &WriteCore, entry: Published) -> Result<usize, LocalDbError> {
    let Published {
        sequence,
        batch,
        address,
    } = entry;
    if core.config.read_cache_bytes != 0 {
        if let Some((keyspace, _, _)) = batch.drop_cells() {
            // No warming for DropCells: the index drop hides the covered rows,
            // and the keyspace's older cached values are evicted before the
            // caller completes (conservative: a hit is never authoritative).
            core.read_cache.evict_dropped(keyspace, batch.version());
        } else if !batch.is_relocated() {
            // A relocated copy is not indexed, so nothing would read it by its
            // own identity; warming would only evict live entries.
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
    // The receipt is already in the window, so the in-flight entry can go: a
    // retry now answers from the window. The in-flight-first lookup sees one of
    // them at every instant, which is what makes retiring after the push safe.
    core.in_flight.retire(batch.id().operation, sequence);
    let slot = core.sequencer.slot(sequence);
    {
        let mut data = slot.data.lock();
        if data.outcome.is_none() {
            data.outcome = Some(
                core.ensure_healthy()
                    .map(|()| batch.version())
                    .map_err(|error| LocalDbError::unknown(batch.version(), error)),
            );
            debug_assert!(
                data.outcome.as_ref().is_some_and(|outcome| outcome.is_ok()
                    || outcome
                        .as_ref()
                        .is_err_and(|error| error.uncertain_version.is_some())),
                "a published outcome is Ok or carries an uncertain version",
            );
        }
    }
    let slots = finalize_slot(core, sequence);
    // finalize_slot notified the caller: the old reply-queued point.
    core.write_timeline.batch_event(
        batch.version(),
        WriteTimelineStage::CallerReplyQueued,
        None,
        None,
    );
    Ok(slots)
}

fn finalize_slot(core: &WriteCore, sequence: u64) -> usize {
    let slot = core.sequencer.slot(sequence);
    let mut data = slot.data.lock();
    slot.done.notify_all();
    let mut keys = std::mem::take(&mut data.keys);
    drop(data);
    core.dependencies.remove(&keys, sequence);
    keys.clear();
    slot.data.lock().keys = keys;
    // FINALIZED follows outcome, notification and dependency cleanup. The caller
    // may already have released, but cannot reuse this generation.
    core.sequencer.complete_resolve(sequence)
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
        match self.publisher.try_inline(self, owner, receipts) {
            Ok(offered) => offered,
            Err(receipts) => self.publisher.offer(self, owner, receipts),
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
