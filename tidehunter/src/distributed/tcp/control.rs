//! One bounded FIFO owner for this node's stream requests and controls.
//!
//! Accepted work owns its payload through completion, drains on shutdown and
//! never runs synchronous WAL I/O on network progress. Stream requests (live
//! extent leases and adoptions, record resolution, durable progress polls)
//! overlap; every other control is an exclusive barrier that first drains the
//! ordered flush queue.

use super::super::durability::DurabilityConfig;
use super::super::durability::frontier::{Frontier, Syncer, flush_all};
use super::super::nvmeof::live_target::Teardown;
use super::super::storage::LogDurableProgress;
use super::archive_retirement_wait;
use super::durable_progress::{self, HubSender, PollIdentity, Wake};
use super::inventory::InventoryAccess;
use super::reactor::reply::request_kind_name;
use super::*;
use durable_poll::{DurablePoll, durable_progress_poll};
use parking_lot::Condvar;
use std::collections::VecDeque;
use std::sync::mpsc;
use std::thread::JoinHandle;

#[path = "control/completion.rs"]
mod completion;
#[path = "control/durable_poll.rs"]
mod durable_poll;
#[path = "control/flush.rs"]
mod flush;
#[path = "control/publication.rs"]
mod publication;

use completion::{complete, release};
use flush::{FlushCommand, fail_queued_flush, flush_run};

#[cfg(test)]
#[path = "control_forced_pause_tests.rs"]
mod forced_pause_tests;
#[cfg(test)]
mod retired_syncer_tests;
mod storage_node;
#[cfg(test)]
#[path = "control_tests.rs"]
mod tests;

/// Namespaces the deferred teardown removes per hold of the lifecycle gate. A
/// resolve of an exported file, a pin release and a grant take that gate, so
/// each waits for one step, and a removal takes 7 to 45 ms. A larger step made
/// reads miss their deadline right after a reopen.
const ARCHIVE_TEARDOWN_STEP: usize = 1;
const MAX_COMMANDS: usize = 64;
const MAX_COMMAND_BYTES: usize = 256 * 1024 * 1024;
// See `Shared::flush` for the capacity bound.
pub(super) const FLUSH_QUEUE: usize = 2 * MAX_COMMANDS + 16;

/// Outcome of the non-blocking barrier enqueue under the queue lock.
enum BarrierEnqueue {
    Sent,
    /// The flusher has not drained the channel: reject only this control.
    Full,
    /// The flusher stopped or persistence already failed: keep the poison path.
    Failed,
}
// Fixed worker set. Stream requests overlap up to this many at a time; the
// partition's state lock orders their state changes, not this pool.
const CONTROL_WORKERS: usize = 4;
// Bound of one control's flush barrier. The barrier runs `flush_logs`, which
// syncs every log, so a loaded disk can take seconds. A fence adds the time to
// write back the bytes it reports (`fence_write_back`), as its deadline does.
// For a lifecycle-class control the limit stays below the deadline and the
// owner answers first; a data-path control's shorter budget can expire first
// (peer timeout, not a lost reply). A timeout fails only that control: no
// metadata was touched, nothing is poisoned, and the flusher may still
// complete the barrier.
const FLUSH_BARRIER_TIMEOUT: Duration = Duration::from_secs(20);

/// A control request whose queue wait plus handling passed this many
/// milliseconds logs one timestamped line: the diagnostic evidence a stalled
/// owner FIFO is measured with. Slow events are rare, so the line volume
/// stays bounded by the completions themselves.
const SLOW_REQUEST_LOG_MS: u64 = 250;
/// Pacing of the resume-probe lines. Ordinary adoptions share the probe's
/// wire kind (`AdoptLiveExtent { close: false }`), so at most one probe line
/// per second keeps a healthy run's log bounded. A probe that is slow never
/// relies on this slot: the slow clause logs it unconditionally.
const PROBE_LOG_INTERVAL_MS: u64 = 1_000;

type PublishedLiveLeases = (
    [u8; 16],
    Vec<(
        super::super::nvmeof::live_storage::LiveWalSegment,
        super::super::nvmeof::live_storage::LiveTargetBinding,
        u64,
        u64,
    )>,
);

/// Test-only pause on an admitted live-extent control, with its request kind.
#[cfg(test)]
pub(super) type AdoptPause = std::sync::Arc<dyn Fn(u8) + Send + Sync>;

/// Test-only sink of the control request log lines, called once per logged
/// line so a test observes the lines without reading stderr.
#[cfg(test)]
pub(super) type ControlLogSink = std::sync::Arc<dyn Fn(&str) + Send + Sync>;

/// Result of one deferred archive teardown worker: on failure it returns the
/// NQNs that still need teardown so the next retirement retry can repeat it.
pub(super) type ArchiveRevokeResult = Result<(), (Vec<String>, TcpError)>;
pub(super) type ArchiveRevokerHandle = JoinHandle<ArchiveRevokeResult>;

/// The extent grant a request asks for, with what makes its repeat the same
/// grant.
pub(super) enum LiveGrant {
    Lease { request: [u8; 16] },
    Prelease { after: [u8; 16] },
}

pub(super) struct ControlContext {
    pub(super) partition: PartitionConfig,
    pub(super) inventory: Arc<Mutex<NodeInventory>>,
    /// Node lifecycle gate (see `inventory::LifecycleGate`): taken before
    /// `inventory`, held across lifecycle and live target syncs.
    pub(super) lifecycle: inventory::LifecycleGate,
    pub(super) readers: Arc<parking_lot::RwLock<inventory::ReaderAuthority>>,
    /// The active stream as the inventory publishes it; see [`Self::active_log`].
    pub(super) active: inventory::ActiveStream,
    /// A lifecycle drop sets this under the live-control and lifecycle gates.
    /// Session sweeps acquire it; a queued fence rechecks under those gates.
    pub(super) closed: AtomicBool,
    pub(super) terminal: Arc<AtomicBool>,
    pub(super) poison_pending: Arc<AtomicBool>,
    /// Sticky for this owner incarnation: set by both poison funnels, never cleared,
    /// not even by a successful live recovery fence. Shared with the inventory, which
    /// reports `NodeStatus::recovery_clean = false` once it is set.
    pub(super) persistence_failed: Arc<AtomicBool>,
    pub(super) recoverable_live_failure: AtomicBool,
    pub(super) poison_gate: Mutex<()>,
    /// Data-free live-control gate. Lock order: this gate, then the lifecycle
    /// gate, then the inventory, then `readers`. Fence, seal, generation trim,
    /// older-stream retirement, live read publication, live pin release and
    /// target shutdown take it first. The scheduler orders every file
    /// retirement against exclusive controls; serving retirement does not take
    /// this gate. Terminal publication only `try_lock`s it and defers while it
    /// is held.
    pub(super) live_control_gate: Mutex<()>,
    /// Deferred teardown of superseded archive shards. Each worker takes the
    /// lifecycle gate then the inventory, matching the control lock order.
    pub(super) archive_revoker: Mutex<Vec<ArchiveRevokerHandle>>,
    /// Archive shard NQNs whose deferred teardown failed. The next retirement
    /// step starts their teardown again.
    pub(super) failed_archive_revoke: Mutex<Vec<String>>,
    /// Archive shard NQNs that wait because a teardown was in flight when they
    /// were superseded. The next retirement step starts their teardown.
    pub(super) deferred_archive_revoke: Mutex<Vec<String>>,
    /// Background staging of the next epoch's archive shard after Seal.
    pub(super) archive_stager: Mutex<Vec<JoinHandle<Result<(), TcpError>>>>,
    /// Last background staging error, surfaced at the next archive open.
    pub(super) failed_archive_stage: Mutex<Option<String>>,
    /// Epoch of the single in-flight background stager, if any.
    pub(super) archive_stager_epoch: Arc<Mutex<Option<u64>>>,
    /// The coordinator lease of the current authority epoch. A leaf lock: the
    /// reactor renews it and the lapse watchdog takes it, never with I/O.
    pub(super) coordinator_lease: Arc<coordinator_lease::CoordinatorLeaseCell>,
    /// Owner control liveness counters, reported by `PartitionStats` and read
    /// by the reactor and the control workers. Relaxed: evidence only, never
    /// publication of owner state.
    pub(super) flush_barrier_expired: std::sync::atomic::AtomicU64,
    /// Control requests whose queue wait plus handling passed the slow-log
    /// threshold; each one logs a line. Relaxed: evidence only, never
    /// publication of owner state.
    pub(super) control_slow_requests: std::sync::atomic::AtomicU64,
    /// Largest control queue wait (enqueue to dequeue), in nanoseconds, over
    /// every request this owner admitted. Relaxed: evidence only.
    pub(super) control_queue_wait_max_ns: std::sync::atomic::AtomicU64,
    /// Sessions closed on a request deadline, indexed by the stable request
    /// kind code. Index 0 is an undecoded frame or a session that sent no
    /// `Status`.
    pub(super) deadline_closes: [std::sync::atomic::AtomicU64; DEADLINE_CLOSE_KINDS],
    /// Test hook: parks every admitted live-extent control (lease, prelease,
    /// adoption) before its handler reads the extent. The control worker is the
    /// owner path the design names as the stalled storage reader.
    #[cfg(test)]
    pub(super) adopt_pause: Mutex<Option<AdoptPause>>,
    #[cfg(test)]
    pub(super) before_fence: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test hook: parks an admitted `OpenLiveExports` inside its handler.
    #[cfg(test)]
    pub(super) before_open_live_exports: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test hook: the next `OpenLiveExports` fails.
    #[cfg(test)]
    pub(super) fail_next_live_exports: AtomicBool,
    /// Test hook: the next coordinator lease renewal is refused.
    #[cfg(test)]
    pub(super) refuse_next_renewal: AtomicBool,
    /// Test hook: parks an admitted `OpenLiveArchive` inside its handler.
    #[cfg(test)]
    pub(super) before_open_live_archive: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test hook: runs after an `OpenLiveArchive` handler completes.
    #[cfg(test)]
    pub(super) after_open_live_archive: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test hook: runs at the top of a `ReplayLiveWal` handler.
    #[cfg(test)]
    pub(super) before_replay_live_wal: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test hook: runs in the background stager before its first shard.
    #[cfg(test)]
    pub(super) before_stage_shard: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test hook: runs in the next deferred teardown after its first removal,
    /// with no gate held.
    #[cfg(test)]
    pub(super) after_first_teardown_step: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test hook: parks a `ResolveLiveRecords` after its file leases exist
    /// (counters incremented) and before the token is published.
    #[cfg(test)]
    pub(super) before_publish_live_leases: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test-only: `OpenLiveExports` requests this owner began serving, so a
    /// test can prove a read sent its own export exchange instead of reusing
    /// a covering reply (see `StorageNode::live_exports_served`).
    #[cfg(test)]
    pub(super) live_exports_served: AtomicUsize,
    /// Test-only: `OpenLiveArchive` requests this owner began serving.
    #[cfg(test)]
    pub(super) live_archives_served: AtomicUsize,
}

pub(super) struct ControlWork {
    pub(super) id: u64,
    /// The accepted control connection that sent this request. Pins it creates
    /// are released when that session ends.
    pub(super) session: u64,
    pub(super) request: Request,
    pub(super) limits: TcpLimits,
    pub(super) measured: bool,
    pub(super) queued: Option<Instant>,
    pub(super) submitted: Option<Instant>,
    pub(super) charge: usize,
    pub(super) completed: mpsc::SyncSender<reactor::WorkCompletion>,
    /// Wakes the session once the reply is published. Drops after
    /// `complete`/`deliver` on every path of `run`, or moves into the parked
    /// hub waiter. `None` for a submission that has no session.
    pub(super) progress: Option<super::progress_wait::CompletionNotify>,
}

/// Admission answer for one control request.
// `Full` hands the caller's request back by value for a retry, as the earlier
// `Result<(), ControlWork>` did. Boxing it would allocate on the backpressure
// path, and the enum only lives on the stack between admission and the reply.
#[allow(clippy::large_enum_variant)]
pub(super) enum Submit {
    /// Queued for the control workers.
    Accepted,
    /// The queue is full; the session retries this same request later.
    Full(ControlWork),
    /// The owner stopped (a failed persistence or shutdown) and its workers
    /// have exited. The request can never run on this owner; it was dropped.
    Stopped,
}

struct Queue {
    work: VecDeque<ControlWork>,
    // Includes the command executing off-lock, not just waiting commands.
    requests: usize,
    bytes: usize,
    stopped: bool,
    flush_failed: bool,
    // Stream operations between dequeue and completion/flush hand-off.
    active_appends: usize,
    // Live exports and file retirements in flight. They exclude each other;
    // both count in `active_appends`, so a fence or seal waits for them.
    active_exports: usize,
    active_retirements: usize,
    // The older-stream ones among `active_retirements`: each holds the
    // live-control gate in its handler.
    active_sealed_retirements: usize,
    // Resolves and pin releases in flight. An older-stream retirement starts
    // only when there is none, so it cannot take the gate ahead of them.
    active_gated: usize,
    // Requests set aside while such a retirement runs, in arrival order: each
    // would only park a worker on that gate, another such retirement included. They still count in `requests` and
    // go back to the front of `work` when the last one leaves.
    gated: VecDeque<ControlWork>,
    // An exclusive control is executing; nothing else may start.
    control_active: bool,
    /// Diagnostic: the request kind name of the exclusive control executing
    /// now. Set when a `WorkClass::Control` is dequeued and cleared when its
    /// slot leaves, paired with `control_active`.
    active_control: Option<&'static str>,
    /// Diagnostic: what gated the FIFO at the last park — the executing
    /// exclusive control, or the front request every later request waits
    /// behind. Taken by the next dequeue, so a slow request can name its
    /// head-of-line blocker.
    last_blocker: Option<&'static str>,
}
struct Shared {
    queue: Mutex<Queue>,
    ready: Condvar,
    context: Arc<ControlContext>,
    // Owner: the flusher thread (sole receiver). Capacity: `FLUSH_QUEUE`
    // barriers. A worker uses `try_send` under the queue lock; shutdown sets
    // `stopped` there, releases it, then sends, so no enqueue blocks under the
    // mutex. Full-queue policy: reject only that control with a typed
    // `WouldBlock`, touch no metadata and poison nothing; the worker continues.
    // An abandoned barrier stays queued until the flusher serves it. Shutdown:
    // `Stop` after the workers joined; queued items are served first.
    flush: mpsc::SyncSender<FlushCommand>,
    // Lock order: `durability` before `syncers`. Both are cold on the append
    // path (first append of each log, configuration and live fencing). A live
    // extent request (lease or adoption) reads the tier under `durability`
    // once per request; no lock here is taken per put.
    durability: Mutex<DurabilityState>,
    // One syncer thread per log that received appends. Live fencing retires the
    // old log's worker before recovery; shutdown joins any remaining workers.
    syncers: Mutex<Vec<SyncerSlot>>,
    // Leaf lock: never hold with `durability` or `syncers`; join off-lock.
    preparers: Mutex<Vec<PreparerSlot>>,
    // Parked durable-progress polls. Log syncers notify it after each sync.
    progress: HubSender,
    // Parked archive-retirement status waits. Retirement handlers notify it
    // after each status revision change.
    archive_retirement_wait: archive_retirement_wait::HubSender,
    // Test-only cap of a poll's wait (ms), default `DURABLE_PROGRESS_MAX_WAIT`.
    // A long cap lets a test tell a wake from a deadline reply without a clock.
    #[cfg(test)]
    progress_cap_ms: std::sync::atomic::AtomicU64,
    // Test-only cap of one flush barrier (ms), default `FLUSH_BARRIER_TIMEOUT`.
    // A short cap lets a test see the named barrier timeout.
    #[cfg(test)]
    barrier_cap_ms: std::sync::atomic::AtomicU64,
    // Test-only pause inside a stream request's worker, before it takes any
    // storage lock. A test holds the append ticket without blocking the flusher.
    #[cfg(test)]
    before_stream_request: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test hook: runs after a control enqueues its flush barrier and before it
    /// waits for the barrier reply.
    #[cfg(test)]
    pub(super) barrier_enqueued: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test-only: owner-wide flush barriers this owner enqueued, so a test can
    /// see that a request took no flush instead of inferring it from a timing.
    #[cfg(test)]
    flush_barriers_sent: std::sync::atomic::AtomicU64,
    /// Test-only: requests answered by the `Submit::Stopped` arm, so a test
    /// can prove a read-lane pin release reached a stopped owner.
    #[cfg(test)]
    owner_failed_answers: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    grant_profiles: Mutex<(Vec<TestGrantProfile>, u64)>,
    #[cfg(test)]
    before_target_shutdown: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    /// A control request logs one line when its queue wait plus handling
    /// passed this many milliseconds. Default `SLOW_REQUEST_LOG_MS`; a test
    /// may lower it.
    slow_log_threshold_ms: std::sync::atomic::AtomicU64,
    /// Epoch-ms of the last rate-limited resume-probe line. Relaxed: pacing
    /// of one diagnostic line per second, never a coordination value.
    probe_log_last_ms: std::sync::atomic::AtomicU64,
    /// Test-only sink of the control request log lines, so a test observes
    /// the slow-request and probe lines without reading stderr.
    #[cfg(test)]
    control_log_sink: Mutex<Option<ControlLogSink>>,
}

/// Highest request kind code plus one, so every recorded close has a slot.
pub(super) const DEADLINE_CLOSE_KINDS: usize = 64;

struct DurabilityState {
    config: DurabilityConfig,
    // Remains fixed even after a live fence retires the last syncer slot.
    started: bool,
}

struct SyncerSlot {
    log: Arc<super::super::storage::PartitionLog>,
    // Dropping stops the syncer after one final sync of everything appended.
    syncer: Syncer,
}

struct PreparerSlot {
    log: Arc<super::super::storage::PartitionLog>,
    trigger: mpsc::SyncSender<()>,
    stopping: Arc<AtomicBool>,
    #[cfg(test)]
    waiting_for_gate: Arc<AtomicBool>,
    worker: JoinHandle<()>,
}

#[cfg(test)]
#[derive(Clone, serde::Serialize)]
struct TestGrantProfile {
    envelope_id: u64,
    file_index: u64,
    new_file: bool,
    profile: LeaseProfile,
    prepared: u64,
    published: u64,
    timing: super::super::storage::LiveTestLeaseTiming,
    prelog_inventory_ns: u64,
    prelog_frontier_ns: u64,
}

impl Shared {
    /// Stop admitting work and wake every parked worker.
    ///
    /// The queue mutex is held across the notify. `next_work` checks `stopped`
    /// under it and then parks; parking_lot's `Condvar` registers a waiter only
    /// inside `wait`, so a notify issued between that check and the registration
    /// finds no waiter and is dropped. Holding the same lock makes this store
    /// visible to the check or finds the worker already parked.
    fn stop_workers(&self) {
        let mut queue = self.queue.lock();
        queue.stopped = true;
        self.ready.notify_all();
    }

    /// Claim the once-per-second slot for a resume-probe line. Relaxed: a
    /// lost race only drops or duplicates one diagnostic line.
    fn claim_probe_log_slot(&self) -> bool {
        let now = super::wall_clock_ms();
        let last = self.probe_log_last_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < PROBE_LOG_INTERVAL_MS {
            return false;
        }
        self.probe_log_last_ms.store(now, Ordering::Relaxed);
        true
    }

    /// Prepare the first live file of a fenced epoch in the background, as the
    /// native mapper pre-allocates at open: allocation, file and directory
    /// durability, then the permanent export. The epoch's first lease then takes
    /// the ready (memory-only) grant path instead of syncing under its deadline.
    ///
    /// Skipped on a sealing, poisoned or closed owner: the preparer would only
    /// fail, and `lease_live_extent_impl` keeps the inline path as the fallback.
    fn prepare_fenced_epoch(&self, epoch: u64) {
        if self.context.terminal.load(Ordering::Acquire)
            || self.context.poison_pending.load(Ordering::Acquire)
        {
            return;
        }
        // `active_log` rejects a stale or sealed authority and an unhealthy
        // inventory, so a poisoned or closing owner is skipped cleanly. The
        // log handle is taken first: `trigger_file_preparation` takes the
        // preparer registry (a leaf lock) and must not run under the inventory.
        if let Ok(log) = self.context.active_log(epoch) {
            self.trigger_file_preparation(&log);
        }
    }

    /// One worker owns each log's preparation triggers. Capacity one: a full
    /// queue coalesces triggers because the worker recomputes the target.
    /// Shutdown sets stopping, wakes publication retries, drops the sender and joins.
    fn trigger_file_preparation(&self, log: &Arc<super::super::storage::PartitionLog>) {
        let mut slots = self.preparers.lock();
        let slot = if let Some(index) = slots.iter().position(|slot| Arc::ptr_eq(&slot.log, log)) {
            &slots[index]
        } else {
            let (trigger, receiver) = mpsc::sync_channel::<()>(1);
            let owner = log.clone();
            let context = self.context.clone();
            let stopping = Arc::new(AtomicBool::new(false));
            let worker_stopping = stopping.clone();
            #[cfg(test)]
            let waiting_for_gate = Arc::new(AtomicBool::new(false));
            #[cfg(test)]
            let worker_waiting = waiting_for_gate.clone();
            let worker = match thread::Builder::new()
                .name("value-wal-file-prep".into())
                .spawn(move || {
                    // Intended receive loop: sender closure terminates it.
                    while receiver.recv().is_ok() {
                        // Acquire observes shutdown before any new preparation.
                        if worker_stopping.load(Ordering::Acquire) {
                            break;
                        }
                        // Fatal I/O errors poison the log in this method.
                        // Allocation errors leave the grant path as the retry.
                        if let Ok(Some(file)) = owner.prepare_next_live_file() {
                            context.publish_prepared_file(
                                &owner,
                                file,
                                &worker_stopping,
                                #[cfg(test)]
                                &worker_waiting,
                            );
                        }
                        // Maintenance after preparation: the prepared
                        // successor always goes first. A seal is bounded,
                        // takes no lifecycle gate and changes no namespace.
                        if !worker_stopping.load(Ordering::Acquire) {
                            context.seal_ready_files(&owner);
                        }
                    }
                }) {
                Ok(worker) => worker,
                // Preparation is optional; the grant still performs the work.
                Err(_) => return,
            };
            slots.push(PreparerSlot {
                log: log.clone(),
                trigger,
                stopping,
                #[cfg(test)]
                waiting_for_gate,
                worker,
            });
            &slots[slots.len() - 1]
        };
        let _ = slot.trigger.try_send(());
    }

    fn join_preparer(&self, slot: PreparerSlot) -> Result<(), TcpError> {
        let PreparerSlot {
            log,
            trigger,
            stopping,
            worker,
            ..
        } = slot;
        // Release hands shutdown to the worker; unpark interrupts its retry wait.
        stopping.store(true, Ordering::Release);
        worker.thread().unpark();
        drop(trigger);
        let result = worker.join();
        drop(log);
        result.map_err(|_| {
            self.context.poison_readers();
            TcpError::new("log file preparer panicked; restart required")
        })
    }

    /// The log's frontier, creating it and its syncer on the first append.
    fn frontier_for(
        &self,
        log: &Arc<super::super::storage::PartitionLog>,
    ) -> Result<Arc<Frontier>, TcpError> {
        if let Some(frontier) = log.frontier() {
            return Ok(frontier.clone());
        }
        let mut durability = self.durability.lock();
        let mut slots = self.syncers.lock();
        if let Some(frontier) = log.frontier() {
            return Ok(frontier.clone());
        }
        let frontier = log
            .attach_frontier(&durability.config)
            .map_err(TcpError::component)?;
        let worker = log.clone();
        let progress = self.progress.clone();
        let syncer = Syncer::spawn("value-wal-syncer", frontier.clone(), move |_end| {
            let result = worker.sync_for_frontier();
            // After the publication, so a woken poll sees this sync. A WAL I/O failure
            // has already failed the frontier (`PartitionLog::persist_scope`); any other
            // failure fails it after this call and a parked nudge sees it at its deadline.
            progress.advanced();
            result
        })?;
        slots.push(SyncerSlot {
            log: log.clone(),
            syncer,
        });
        durability.started = true;
        drop(slots);
        drop(durability);
        Ok(frontier)
    }

    /// Wait until every log's synced frontier covers what it had appended when
    /// this began. The cold flush behind every non-append control.
    fn flush_logs(&self) -> Result<(), TcpError> {
        let logs: Vec<_> = self
            .syncers
            .lock()
            .iter()
            .map(|slot| slot.log.clone())
            .collect();
        // Adopt before asking for a sync: request_sync only wakes the syncer when
        // appended_end > synced_end, so idle live bytes must be adopted first.
        for log in &logs {
            log.self_adopt_live_extent().map_err(TcpError::component)?;
        }
        let frontiers: Vec<_> = logs
            .iter()
            .filter_map(|log| log.frontier().cloned())
            .collect();
        // Start every flush before waiting for any: logs sync in parallel.
        let report = flush_all(&frontiers, None);
        report
            .into_synced()
            .map(|_| ())
            .map_err(|error| TcpError::new(format!("log frontier flush failed: {error}")))
    }

    /// Called only by an exclusive, validated live fence after target revocation.
    /// Release the registry lock before joining: the worker owns the WAL I/O.
    fn retire_syncer(
        &self,
        log: &Arc<super::super::storage::PartitionLog>,
    ) -> Result<(), TcpError> {
        {
            let slot = {
                let mut slots = self.preparers.lock();
                slots
                    .iter()
                    .position(|slot| Arc::ptr_eq(&slot.log, log))
                    .map(|index| slots.swap_remove(index))
            };
            if let Some(slot) = slot {
                self.join_preparer(slot)?;
            }
        }
        let slot = {
            let mut slots = self.syncers.lock();
            slots
                .iter()
                .position(|slot| Arc::ptr_eq(&slot.log, log))
                .map(|index| slots.swap_remove(index))
        };
        if let Some(SyncerSlot { log, syncer }) = slot {
            // The log marks its retirement transition before the frontier stops.
            let result = log.retire_syncer(syncer).map_err(|error| error.to_string());
            drop(log);
            result.map_err(|error| {
                self.context.poison_readers();
                TcpError::new(format!(
                    "log syncer drain failed; restart required: {error}"
                ))
            })?;
        }
        Ok(())
    }
}

pub(super) struct ControlOwner {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
    flush_thread: Option<JoinHandle<()>>,
    // Joined before the workers: a lapse protection may be waiting for the
    // inventory or the lifecycle gate a worker holds.
    lease_thread: Option<JoinHandle<()>>,
    // Declared last: drops after `Drop::drop` joined the workers, then answers every
    // parked poll and joins the hub thread.
    _progress: durable_progress::Hub,
    _archive_retirement_wait: archive_retirement_wait::Hub,
}
impl ControlOwner {
    pub(super) fn start(context: Arc<ControlContext>) -> Result<Self, TcpError> {
        let progress = durable_progress::Hub::start()?;
        let archive_retirement_wait = archive_retirement_wait::Hub::start()?;
        let (flush, receiver) = mpsc::sync_channel(FLUSH_QUEUE);
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                work: VecDeque::new(),
                requests: 0,
                bytes: 0,
                stopped: false,
                flush_failed: false,
                active_appends: 0,
                active_exports: 0,
                active_retirements: 0,
                active_sealed_retirements: 0,
                active_gated: 0,
                gated: VecDeque::new(),
                control_active: false,
                active_control: None,
                last_blocker: None,
            }),
            ready: Condvar::new(),
            context,
            flush,
            progress: progress.sender(),
            archive_retirement_wait: archive_retirement_wait.sender(),
            #[cfg(test)]
            progress_cap_ms: std::sync::atomic::AtomicU64::new(
                super::DURABLE_PROGRESS_MAX_WAIT.as_millis() as u64,
            ),
            #[cfg(test)]
            barrier_cap_ms: std::sync::atomic::AtomicU64::new(
                FLUSH_BARRIER_TIMEOUT.as_millis() as u64
            ),
            #[cfg(test)]
            before_stream_request: Mutex::new(None),
            #[cfg(test)]
            barrier_enqueued: Mutex::new(None),
            durability: Mutex::new(DurabilityState {
                config: DurabilityConfig::default(),
                started: false,
            }),
            syncers: Mutex::new(Vec::new()),
            preparers: Mutex::new(Vec::new()),
            #[cfg(test)]
            grant_profiles: Mutex::new((Vec::new(), 0)),
            #[cfg(test)]
            before_target_shutdown: Mutex::new(None),
            slow_log_threshold_ms: std::sync::atomic::AtomicU64::new(SLOW_REQUEST_LOG_MS),
            probe_log_last_ms: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            control_log_sink: Mutex::new(None),
            #[cfg(test)]
            flush_barriers_sent: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            owner_failed_answers: std::sync::atomic::AtomicU64::new(0),
        });
        let flush_shared = shared.clone();
        let flush_thread = thread::Builder::new()
            .name("value-wal-flusher".into())
            .spawn(move || {
                let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    flush_run(&flush_shared, &receiver)
                }))
                .is_err();
                if panicked {
                    flush_shared.context.poison_readers();
                    {
                        let mut queue = flush_shared.queue.lock();
                        queue.flush_failed = true;
                        queue.stopped = true;
                    }
                    fail_queued_flush(&receiver);
                }
            })?;
        let mut threads = Vec::with_capacity(CONTROL_WORKERS);
        for index in 0..CONTROL_WORKERS {
            let owner = shared.clone();
            match thread::Builder::new()
                .name(format!("value-wal-control-{index}"))
                .spawn(move || run(&owner))
            {
                Ok(thread) => threads.push(thread),
                Err(error) => {
                    shared.stop_workers();
                    for thread in threads {
                        let _ = thread.join();
                    }
                    let _ = shared.flush.send(FlushCommand::Stop);
                    let _ = flush_thread.join();
                    return Err(TcpError::from(error));
                }
            }
        }
        // One watchdog per database: it write-protects the epoch whose lease
        // lapsed. It takes no control slot, so a renewal can never wait for it.
        let lease_thread = {
            let watchdog = shared.clone();
            match thread::Builder::new()
                .name("coordinator-lease-watch".into())
                .spawn(move || coordinator_lease::lease_watch(&watchdog.context))
            {
                Ok(thread) => thread,
                Err(error) => {
                    shared.stop_workers();
                    for thread in threads {
                        let _ = thread.join();
                    }
                    shared.context.coordinator_lease.stop_waiting();
                    let _ = shared.flush.send(FlushCommand::Stop);
                    let _ = flush_thread.join();
                    return Err(TcpError::from(error));
                }
            }
        };
        Ok(Self {
            shared,
            threads,
            flush_thread: Some(flush_thread),
            lease_thread: Some(lease_thread),
            _progress: progress,
            _archive_retirement_wait: archive_retirement_wait,
        })
    }

    /// Select policy before the first append or lease starts a stream frontier.
    /// A frontier and syncer freeze the policy so queued writes cannot mix two
    /// acknowledgement contracts.
    pub(super) fn set_durability(&self, config: DurabilityConfig) -> Result<(), TcpError> {
        let mut current = self.shared.durability.lock();
        if current.started {
            return if current.config == config {
                Ok(())
            } else {
                Err(TcpError::new(
                    "durability configuration cannot change after a stream frontier starts",
                ))
            };
        }
        current.config = config;
        Ok(())
    }

    pub(super) fn durability(&self) -> DurabilityConfig {
        self.shared.durability.lock().config
    }

    /// Test hook: cap of one flush barrier, so a test sees the named timeout.
    #[cfg(test)]
    pub(super) fn set_flush_barrier_cap_for_test(&self, cap: Duration) {
        // Relaxed: read by the next barrier; tests order it before the request.
        self.shared.barrier_cap_ms.store(
            u64::try_from(cap.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// Test hook: park the next stream request in its worker, before it takes
    /// any storage lock. It holds the append ticket, not the flusher. Returns
    /// (entered, resume).
    #[cfg(test)]
    pub(super) fn pause_next_stream_request(&self) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, started) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.shared.before_stream_request.lock() = Some(Box::new(move || {
            let _ = entered.send(());
            let _ = released.recv();
        }));
        (started, resume)
    }

    #[cfg(test)]
    pub(super) fn stopped_for_test(&self) -> bool {
        self.shared.queue.lock().stopped
    }

    /// Test-only: count a request the session answered through `Submit::Stopped`.
    #[cfg(test)]
    pub(super) fn note_owner_failed(&self) {
        self.shared
            .owner_failed_answers
            .fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn owner_failed_answers(&self) -> u64 {
        self.shared.owner_failed_answers.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn pending_requests_for_test(&self) -> usize {
        self.shared.queue.lock().requests
    }

    #[cfg(test)]
    pub(super) fn exclusive_waits_for_stream(&self) -> bool {
        let queue = self.shared.queue.lock();
        queue.active_appends != 0
            && queue
                .work
                .front()
                .is_some_and(|work| !is_stream_request(&work.request))
    }

    /// Test-only: lower the slow-request log threshold, so a test can observe
    /// the slow line without waiting the production threshold.
    #[cfg(test)]
    pub(super) fn set_slow_request_threshold_ms_for_test(&self, ms: u64) {
        // Relaxed: a test observes the value through the lines it produces.
        self.shared
            .slow_log_threshold_ms
            .store(ms, Ordering::Relaxed);
    }

    /// Test-only: install a sink of the control request log lines, or clear
    /// it with `None`.
    #[cfg(test)]
    pub(super) fn set_control_log_sink_for_test(&self, sink: Option<ControlLogSink>) {
        *self.shared.control_log_sink.lock() = sink;
    }

    /// Full admission returns ownership unchanged; the session retains its
    /// original deadline and credits and retries without blocking progress.
    /// A stopped owner returns `Stopped` instead: its workers already exited
    /// (a failed persistence or shutdown), so a retry could only wait out the
    /// request deadline on a lane that will never answer.
    pub(super) fn try_submit(&self, mut work: ControlWork) -> Submit {
        let mut queue = self.shared.queue.lock();
        if queue.stopped {
            return Submit::Stopped;
        }
        if queue.requests == MAX_COMMANDS
            || work.charge > MAX_COMMAND_BYTES.saturating_sub(queue.bytes)
        {
            return Submit::Full(work);
        }
        // Stamp the enqueue of every admitted request, not only a measured
        // one: the queue wait is diagnostic evidence for every request, and
        // the measured admission stamp above stays the earlier of the two.
        if work.queued.is_none() {
            work.queued = Some(Instant::now());
        }
        queue.requests += 1;
        queue.bytes += work.charge;
        queue.work.push_back(work);
        queue.wake_for_front(&self.shared.ready);
        Submit::Accepted
    }
    /// Final process teardown: prevent new controls only after the session
    /// owner and all admitted work have quiesced.
    pub(super) fn finish_live_target_shutdown(
        &self,
    ) -> Result<super::super::nvmeof::LiveTargetStats, TcpError> {
        let context = &self.shared.context;
        let _gate = context.live_control_gate.lock();
        // Teardown owns the lifecycle gate from here on, so the preparer cannot
        // expose a capability after teardown starts. The inventory is taken
        // only to check and, at the end, to install the shutdown state.
        let mut lifecycle = context.lifecycle.lock();
        // Final process teardown releases every pin: no retirement follows it,
        // so a zombie coordinator's pins must not block shutdown.
        context.inventory.lock().release_all_pins("shutdown");
        let (done, completed) = mpsc::sync_channel(0);
        {
            let mut queue = self.shared.queue.lock();
            if queue.requests != 0 || queue.stopped || queue.flush_failed {
                return Err(TcpError::new("log control owner is not quiescent"));
            }
            queue.stopped = true;
            self.shared.ready.notify_all();
        }
        // Released first: the channel can hold abandoned barriers and the
        // flusher's failure path needs this lock. `requests == 0` + `stopped`
        // keep workers out in between, so the barrier keeps its FIFO position.
        self.shared
            .flush
            .send(FlushCommand::Barrier(done))
            .map_err(|_| TcpError::new("log flusher stopped before shutdown"))?;
        completed
            .recv()
            .map_err(|_| TcpError::new("log flusher stopped before shutdown"))?;
        #[cfg(test)]
        if let Some((entered, resume)) = self.shared.before_target_shutdown.lock().take() {
            let _ = entered.send(());
            let _ = resume.recv_timeout(Duration::from_secs(5));
        }
        let slots = std::mem::take(&mut *self.shared.preparers.lock());
        let mut join_error = None;
        for slot in slots {
            if let Err(error) = self.shared.join_preparer(slot) {
                join_error.get_or_insert(error);
            }
        }
        if let Some(error) = join_error {
            return Err(error);
        }
        NodeInventory::finish_live_target_shutdown(&mut context.inventory.lock(), &mut lifecycle)
    }
}

#[cfg(test)]
impl ControlOwner {
    pub(super) fn grant_profiles(&self) -> serde_json::Value {
        let profiles = self.shared.grant_profiles.lock();
        serde_json::json!({"records": profiles.0, "dropped": profiles.1})
    }

    pub(super) fn preparer_count(&self) -> usize {
        self.shared.preparers.lock().len()
    }

    /// Owner-wide flush barriers this owner enqueued so far.
    pub(super) fn flush_barriers_sent(&self) -> u64 {
        self.shared.flush_barriers_sent.load(Ordering::Relaxed)
    }

    /// Test-only: whether an admitted fence is still queued behind earlier work.
    pub(super) fn queued_fence_for_test(&self) -> bool {
        self.shared
            .queue
            .lock()
            .work
            .iter()
            .any(|work| matches!(&work.request, Request::Fence { .. }))
    }

    /// Test-only: whether an admitted live-export request is still queued
    /// behind earlier work.
    pub(super) fn queued_live_exports_for_test(&self) -> bool {
        self.shared
            .queue
            .lock()
            .work
            .iter()
            .any(|work| matches!(&work.request, Request::OpenLiveExports { .. }))
    }
}

#[cfg(test)]
#[path = "control_preparation_tests.rs"]
mod preparation_tests;

impl Drop for ControlOwner {
    fn drop(&mut self) {
        // The watchdog may be protecting exports under the gates the workers
        // take, so stop and join it before them.
        self.shared.context.coordinator_lease.stop_waiting();
        if let Some(thread) = self.lease_thread.take()
            && thread.join().is_err()
        {
            self.shared.context.poison_readers();
        }
        self.shared.stop_workers();
        for thread in self.threads.drain(..) {
            if thread.join().is_err() {
                self.shared.context.poison_readers();
            }
        }
        let _ = self.shared.context.join_archive_revoker();
        self.shared.context.join_archive_stager();
        {
            let slots = std::mem::take(&mut *self.shared.preparers.lock());
            for slot in slots {
                let _ = self.shared.join_preparer(slot);
            }
        }
        let _ = self.shared.flush.send(FlushCommand::Stop);
        if let Some(thread) = self.flush_thread.take()
            && thread.join().is_err()
        {
            self.shared.context.poison_readers();
        }
        // Shutdown drains each syncer. The registry lock is released before any
        // join or file sync.
        let syncers = std::mem::take(&mut *self.shared.syncers.lock());
        for SyncerSlot { log, syncer } in syncers {
            // Retirement marks its transition before the frontier stops, so
            // its drain may adopt and cover a written frame.
            if log.retire_syncer(syncer).is_err() {
                self.shared.context.poison_readers();
            }
        }
    }
}
#[cfg(test)]
impl ControlOwner {
    /// Test-only: join every file preparer after its current step, so an
    /// in-process crash image is taken at a step boundary (journal and
    /// configfs agree) rather than across a running export.
    pub(super) fn stop_preparers_for_test(&self) {
        let slots = std::mem::take(&mut *self.shared.preparers.lock());
        for slot in slots {
            // A log poisoned by an injected cut still stops its preparer; the
            // join result only reports that poison.
            let _ = self.shared.join_preparer(slot);
        }
    }
}

/// Holds the scheduling state of one running command and releases it on drop
/// (also on unwind).
///
/// No wake is lost: workers check the queue under its lock and park only when
/// the front cannot run. Each change that can make a front runnable leaves one
/// worker that will check it: `try_submit` and a dequeue wake one when the
/// front can run ([`Queue::wake_for_front`]), and the worker that drops a
/// `Slot` checks the queue next itself. Only a worker that
/// cannot check (unwinding) or a stopped owner, whose parked workers must see
/// the queue drain and exit, wakes every worker.
struct Slot<'a> {
    shared: &'a Shared,
    class: WorkClass,
}
impl Drop for Slot<'_> {
    fn drop(&mut self) {
        let mut queue = self.shared.queue.lock();
        self.class.leave(&mut queue);
        if queue.stopped || std::thread::panicking() {
            self.shared.ready.notify_all();
        }
    }
}

/// Requests that move data through one log's WAL. They overlap each other; the
/// log's own state lock orders them. Everything else is an exclusive control.
// Seal/fence are exclusive barriers: they wait for active stream operations,
// including an unlocked close scan. Direct storage callers use `sealing`.
// A durable-progress poll overlaps writes: it takes no append ticket and no
// flush barrier, and leaves its slot before it parks.
// A live pin release removes one inventory entry under the live-control gate
// and moves no bytes. As an exclusive control it waited for every active
// stream operation, so a read lane's release at the queue front blocked every
// later progress, adoption and resolve request while a parked stream request
// held the append ticket (observed: a `DurableProgress` poll queued 65 s). It
// has no ordering dependency on those operations, so it overlaps them; the
// live-control gate still orders it against fence, seal and retirement.
pub(super) fn is_stream_request(request: &Request) -> bool {
    matches!(
        request,
        Request::DurableProgress { .. }
            | Request::WaitLiveArchiveRetirementStatus { .. }
            | Request::LeaseLiveExtent { .. }
            | Request::PreleaseLiveExtent { .. }
            | Request::AdoptLiveExtent { .. }
            | Request::ResolveLiveRecords { .. }
            | Request::ReleaseLiveEpochPin { .. }
    )
}

/// Live export creation. It overlaps stream work, so a read never waits for a
/// close scan, but it is mutually exclusive with file maintenance: a serving
/// retirement revokes a victim's binding before its retirement root is
/// durable, and an export in that window would republish a tombstoned file.
pub(super) fn is_export_request(request: &Request) -> bool {
    matches!(request, Request::OpenLiveExports { .. })
}

/// File retirement and read-only file inventory. They overlap stream requests
/// and never take control's exclusive slot, so grants of published files,
/// adoptions and durable-progress polls keep running while a retirement revokes
/// namespaces and unlinks files. Fence, seal and shutdown still wait for them
/// as active stream work.
///
/// The retirement of an older sealed stream's files also holds the live-control
/// and lifecycle gates in its handler. Live read publication, pin release and
/// another older-stream retirement are set aside until it ends; a grant that
/// must first publish its file waits for it in its worker.
pub(super) fn is_maintenance_request(request: &Request) -> bool {
    is_retirement_request(request)
        || matches!(
            request,
            Request::FileInventoryPage { .. }
                | Request::RelocationPage { .. }
                | Request::RetirementFiles { .. }
        )
}

/// Maintenance that revokes and unlinks WAL files, of the serving stream or of
/// an older sealed one. Only this maintenance excludes live export creation and
/// sealed replay pages; the read-only inventory, relocation and retirement file
/// pages overlap them like any stream work.
fn is_retirement_request(request: &Request) -> bool {
    matches!(request, Request::RetireWalFiles { .. })
}

/// Retirement of an older sealed stream's files. It takes the owner-wide flush
/// barrier, which the serving stream's retirement does not.
fn is_sealed_retirement(request: &Request) -> bool {
    matches!(
        request,
        Request::RetireWalFiles {
            authority_epoch,
            epoch,
            ..
        } if epoch != authority_epoch
    )
}

/// Stream requests whose handler takes the live-control gate.
fn is_gated_stream_request(request: &Request) -> bool {
    matches!(
        request,
        Request::ResolveLiveRecords { .. } | Request::ReleaseLiveEpochPin { .. }
    )
}

/// Requests that may start beside a retirement and whose handler takes the
/// live-control gate. A second older-stream retirement is one: admitted, it
/// would park a worker and overtake the requests set aside before it.
fn takes_live_control_gate(request: &Request) -> bool {
    is_gated_stream_request(request) || is_sealed_retirement(request)
}

/// How a dequeued command holds the owner.
#[derive(Clone, Copy)]
enum WorkClass {
    /// Appends, grants and adoptions.
    Stream,
    /// Record resolution and pin release: stream work under the live-control
    /// gate.
    GatedStream,
    /// Read-only file inventory and relocation pages.
    Maintenance,
    /// File retirement: maintenance that revokes and unlinks files.
    Retirement,
    /// The same for an older sealed stream, under the live-control gate.
    SealedRetirement,
    /// Live export creation.
    Export,
    /// Everything else: an exclusive barrier for the whole owner.
    Control,
}

impl WorkClass {
    /// Count a dequeued command. Lock: the queue lock, held by the caller.
    /// Exports and retirements also count in `active_appends`, so a fence or
    /// seal waits for them; `enter` and `leave` must stay paired.
    fn enter(self, queue: &mut Queue) {
        match self {
            Self::Stream | Self::Maintenance => queue.active_appends += 1,
            Self::GatedStream => {
                queue.active_appends += 1;
                queue.active_gated += 1;
            }
            Self::Retirement => {
                queue.active_appends += 1;
                queue.active_retirements += 1;
            }
            Self::SealedRetirement => {
                queue.active_appends += 1;
                queue.active_retirements += 1;
                queue.active_sealed_retirements += 1;
            }
            Self::Export => {
                queue.active_appends += 1;
                queue.active_exports += 1;
            }
            Self::Control => queue.control_active = true,
        }
        debug_assert!(queue.active_exports + queue.active_retirements <= queue.active_appends);
    }

    /// Undo `enter` when the command completes or unwinds.
    fn leave(self, queue: &mut Queue) {
        match self {
            Self::Stream | Self::Maintenance => queue.active_appends -= 1,
            Self::GatedStream => {
                queue.active_appends -= 1;
                queue.active_gated -= 1;
            }
            Self::Retirement => {
                queue.active_appends -= 1;
                queue.active_retirements -= 1;
            }
            Self::SealedRetirement => {
                queue.active_appends -= 1;
                queue.active_retirements -= 1;
                queue.active_sealed_retirements -= 1;
                if queue.active_sealed_retirements == 0 {
                    // Back to the front in arrival order. The worker that
                    // leaves dequeues next and wakes the others.
                    while let Some(work) = queue.gated.pop_back() {
                        queue.work.push_front(work);
                    }
                }
            }
            Self::Export => {
                queue.active_appends -= 1;
                queue.active_exports -= 1;
            }
            Self::Control => {
                queue.control_active = false;
                queue.active_control = None;
            }
        }
        debug_assert!(queue.active_exports + queue.active_retirements <= queue.active_appends);
    }
}

/// A read-only page of a sealed owner epoch. Its handler accepts only a
/// `Sealed` (or abandoned) source generation, so the bytes it reads are
/// immutable and stream work on the active epoch cannot change them. The live
/// control gate still orders it against fence, seal and generation trim. It
/// therefore does not wait for active stream work before it starts, except for
/// a file retirement, which may unlink files of its source epoch.
pub(super) fn is_sealed_replay_page(request: &Request) -> bool {
    matches!(request, Request::ReplayLiveWal { .. })
}

/// Bounded milliseconds of a duration for a diagnostic line.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// One request's control diagnostic, captured at dequeue under the queue lock
/// and reported once at completion. The blocker names the control that gated
/// the FIFO at the last park before this request was dequeued: a request
/// waits only behind the FIFO front or an executing exclusive control, so
/// that gate is its head-of-line blocker.
struct ControlDiag {
    id: u64,
    kind: &'static str,
    detail: &'static str,
    queue_wait: Duration,
    depth: usize,
    blocker: Option<&'static str>,
    probe: bool,
}

impl ControlDiag {
    /// Capture the diagnostic of one request the queue is about to dequeue.
    /// Lock: the queue lock, held by [`next_work`].
    fn capture(work: &ControlWork, depth: usize, blocker: Option<&'static str>) -> Self {
        let queue_wait = work
            .queued
            .map_or(Duration::ZERO, |queued| queued.elapsed());
        let (kind, detail) = match &work.request {
            Request::AdoptLiveExtent { close, .. } => (
                request_kind_name(&work.request),
                if *close {
                    " close=true"
                } else {
                    " close=false"
                },
            ),
            request => (request_kind_name(request), ""),
        };
        Self {
            id: work.id,
            kind,
            detail,
            queue_wait,
            depth,
            blocker,
            probe: matches!(&work.request, Request::AdoptLiveExtent { close: false, .. }),
        }
    }

    /// Report this request once, when it completes: one timestamped line if
    /// its queue wait plus handling passed the slow threshold, or if it is a
    /// write-resume probe and the per-second pacing slot is free. The slow
    /// count rises with every request that passed the threshold, logged or
    /// not. A parked durable-progress poll is excluded: it leaves the FIFO at
    /// park time and its wait is the sync it asks for.
    fn report(self, shared: &Shared, handling: Duration) {
        // Relaxed: evidence only, never publication of owner state.
        let total = self.queue_wait.saturating_add(handling);
        let threshold = Duration::from_millis(shared.slow_log_threshold_ms.load(Ordering::Relaxed));
        let slow = total > threshold;
        if slow {
            shared
                .context
                .control_slow_requests
                .fetch_add(1, Ordering::Relaxed);
        }
        let probe = self.probe;
        // A slow request always logs; a probe logs when its pacing slot is
        // free. The short-circuit order matters: a slow probe never spends a
        // pacing slot.
        let line_wanted = slow || (probe && shared.claim_probe_log_slot());
        if !line_wanted {
            return;
        }
        let line = format!(
            "control {}: t={} partition={} request={}{} id={} queue_wait_ms={} handle_ms={} total_ms={} fifo_depth={} blocker={}",
            if slow { "slow" } else { "probe" },
            super::wall_clock_ms(),
            shared.context.partition.partition,
            self.kind,
            self.detail,
            self.id,
            millis(self.queue_wait),
            millis(handling),
            millis(total),
            self.depth,
            self.blocker.unwrap_or("none"),
        );
        #[cfg(test)]
        {
            // Clone the sink off its lock: a test closure runs off-lock, and
            // a cold path must not hold a mutex across user code.
            let sink = shared.control_log_sink.lock().clone();
            if let Some(sink) = sink {
                sink(&line);
            }
        }
        eprintln!("{line}");
    }
}

impl Queue {
    /// How the front request would run now, or `None` if it must wait or the
    /// queue is empty. Stream requests overlap; the log orders their state
    /// changes. Exports overlap stream work and read-only file pages, but not a
    /// file retirement, and a retirement waits for an export in flight, an
    /// older stream's also for resolves and pin releases in flight. A
    /// sealed replay page starts beside stream work but waits for a retirement.
    /// Other exclusive controls wait for all earlier stream, maintenance and
    /// export operations, including stream requests, and block later work until
    /// completion.
    fn runnable(&self) -> Option<WorkClass> {
        match self.work.front() {
            None => None,
            Some(_) if self.control_active => None,
            Some(front) if is_gated_stream_request(&front.request) => Some(WorkClass::GatedStream),
            Some(front) if is_stream_request(&front.request) => Some(WorkClass::Stream),
            Some(front) if is_maintenance_request(&front.request) => {
                if is_retirement_request(&front.request) {
                    let (class, gate_free) = if is_sealed_retirement(&front.request) {
                        (WorkClass::SealedRetirement, self.active_gated == 0)
                    } else {
                        (WorkClass::Retirement, true)
                    };
                    (self.active_exports == 0 && gate_free).then_some(class)
                } else {
                    Some(WorkClass::Maintenance)
                }
            }
            Some(front) if is_export_request(&front.request) => {
                (self.active_retirements == 0).then_some(WorkClass::Export)
            }
            Some(front) if is_sealed_replay_page(&front.request) => {
                (self.active_retirements == 0).then_some(WorkClass::Control)
            }
            Some(_) => (self.active_appends == 0).then_some(WorkClass::Control),
        }
    }

    /// Wake one worker if the front can run. Otherwise remember what gates the
    /// FIFO, so that a slow request can name its head-of-line blocker.
    fn wake_for_front(&mut self, ready: &Condvar) {
        // An exclusive control queued behind a set-aside request cannot start
        // before it returns: the retirement holds an append ticket.
        while self.active_sealed_retirements > 0
            && self
                .work
                .front()
                .is_some_and(|work| takes_live_control_gate(&work.request))
        {
            if let Some(work) = self.work.pop_front() {
                self.gated.push_back(work);
            }
        }
        if self.runnable().is_some() {
            ready.notify_one();
        } else if let Some(front) = self.work.front() {
            self.last_blocker = Some(
                self.active_control
                    .unwrap_or_else(|| request_kind_name(&front.request)),
            );
        }
    }
}

/// Dequeue the front request once it can run (see [`Queue::runnable`]).
/// Returns `None` once stopped and empty.
fn next_work(shared: &Shared) -> Option<(ControlWork, Slot<'_>, ControlDiag)> {
    let mut queue = shared.queue.lock();
    loop {
        if queue.stopped && queue.work.is_empty() {
            return None;
        }
        let Some(class) = queue.runnable() else {
            // Diagnostic: name what gates the FIFO — the executing exclusive
            // control, or the front request every later request waits behind —
            // so a slow request can report its head-of-line blocker.
            let blocker = queue.active_control.or_else(|| {
                queue
                    .work
                    .front()
                    .map(|front| request_kind_name(&front.request))
            });
            if let Some(blocker) = blocker {
                queue.last_blocker = Some(blocker);
            }
            shared.ready.wait(&mut queue);
            continue;
        };
        // Diagnostic capture under the same lock: the FIFO depth, inclusive,
        // at dequeue, and the gate last recorded before this dequeue. A
        // drained FIFO clears the record, so the next gate starts fresh.
        let depth = queue.work.len();
        let blocker = queue.last_blocker;
        let work = queue.work.pop_front()?;
        if queue.work.is_empty() {
            queue.last_blocker = None;
        }
        if matches!(class, WorkClass::Control) {
            queue.active_control = Some(request_kind_name(&work.request));
        }
        // Relaxed: evidence only, never publication of owner state.
        if let Some(queued) = work.queued {
            let wait_ns = queued.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            shared
                .context
                .control_queue_wait_max_ns
                .fetch_max(wait_ns, Ordering::Relaxed);
        }
        let diag = ControlDiag::capture(&work, depth, blocker);
        class.enter(&mut queue);
        queue.wake_for_front(&shared.ready);
        return Some((work, Slot { shared, class }, diag));
    }
}

fn run(shared: &Shared) {
    // CONTROL_WORKERS identical workers drain one FIFO. Stream requests run in
    // parallel; controls are exclusive barriers (see `next_work`).
    while let Some((work, _slot, diag)) = next_work(shared) {
        let ControlWork {
            id,
            session,
            request,
            limits,
            measured,
            queued,
            submitted,
            charge,
            completed,
            progress,
        } = work;
        let mut profile = ConnectionProfile::default();
        // Every request is stamped at dequeue, not only a measured one: the
        // completion diagnostic reports the handling time of all requests.
        let began = Some(Instant::now());
        if measured && let (Some(queued), Some(began)) = (queued, began) {
            profile.control_queue_ns = queued.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            if let Some(submitted) = submitted {
                profile.session_admission_wait_ns = submitted
                    .duration_since(queued)
                    .as_nanos()
                    .min(u128::from(u64::MAX))
                    as u64;
                profile.appender_queue_ns = began
                    .duration_since(submitted)
                    .as_nanos()
                    .min(u128::from(u64::MAX)) as u64;
            }
            profile.control_queue_samples = 1;
            profile.handler_ns = began.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        }
        // The replay page is the one control whose start the owner must be able
        // to name: a session admission is not a worker start, and the peer's
        // control deadline is stamped before the owner's.
        if matches!(&request, Request::ReplayLiveWal { .. }) {
            super::super::owner_events::record(
                super::super::owner_events::OwnerEventKind::ReplayPageStart,
                shared.context.partition.partition,
                id,
                0,
            );
        }
        #[cfg(test)]
        if is_stream_request(&request) {
            // Drop the guard before the pause: the test resumes from another thread.
            let pause = shared.before_stream_request.lock().take();
            if let Some(pause) = pause {
                pause();
            }
        }
        if matches!(&request, Request::RetiredCheckpointPosition { .. }) {
            complete(
                shared,
                id,
                charge,
                completed,
                Err(TcpError::new("CheckpointPosition protocol step is retired")),
                profile,
                measured,
                began,
                diag,
            );
            continue;
        }
        if shared.context.terminal.load(Ordering::Acquire)
            && !shared.context.permits_recovery_control(&request)
        {
            complete(
                shared,
                id,
                charge,
                completed,
                Err(TcpError::new(
                    "log control authority is poisoned; reopen required",
                )),
                profile,
                measured,
                began,
                diag,
            );
            continue;
        }
        let request = match request {
            request @ (Request::LeaseLiveExtent { .. }
            | Request::PreleaseLiveExtent { .. }
            | Request::AdoptLiveExtent { .. }) => {
                #[cfg(test)]
                {
                    // The stable request-kind codes of owner_events.rs: 33
                    // lease, 34 adoption, 36 prelease.
                    let kind = match &request {
                        Request::LeaseLiveExtent { .. } => 33,
                        Request::AdoptLiveExtent { .. } => 34,
                        Request::PreleaseLiveExtent { .. } => 36,
                        _ => 0,
                    };
                    shared.context.pause_adopt_for_test(kind);
                }
                let epoch = match &request {
                    Request::LeaseLiveExtent { epoch, .. }
                    | Request::PreleaseLiveExtent { epoch, .. }
                    | Request::AdoptLiveExtent { epoch, .. } => *epoch,
                    _ => unreachable!("matched live extent request"),
                };
                let response = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    // A lapsed lease refuses every write of its epoch before any
                    // owner file is touched.
                    shared.context.coordinator_lease.check_writable(epoch)?;
                    #[cfg(test)]
                    let prelog_started = Instant::now();
                    let log = shared.context.active_log(epoch)?;
                    #[cfg(test)]
                    let prelog_inventory_ns =
                        prelog_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    #[cfg(test)]
                    let prelog_started = Instant::now();
                    let frontier = shared.frontier_for(&log)?;
                    #[cfg(test)]
                    let prelog_frontier_ns =
                        prelog_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    let adoption = matches!(&request, Request::AdoptLiveExtent { .. });
                    let closes_extent =
                        matches!(&request, Request::AdoptLiveExtent { close: true, .. });
                    // frontier_for freezes this authoritative policy before
                    // any extent can be returned to the coordinator.
                    let reply = shared.context.handle_live_extent(request)?;
                    #[cfg(test)]
                    {
                        let lease = match &reply {
                            Response::LiveLeased(leased) => Some(leased),
                            _ => None,
                        };
                        if let Some(leased) = lease {
                            let stats = log.live_file_preparation_stats();
                            let mut profiles = shared.grant_profiles.lock();
                            if profiles.0.len() < 64 {
                                let file_index = leased.extent.segment.file_index;
                                let new_file = profiles
                                    .0
                                    .last()
                                    .is_none_or(|last| last.file_index != file_index);
                                profiles.0.push(TestGrantProfile {
                                    envelope_id: id,
                                    file_index,
                                    new_file,
                                    profile: leased.profile,
                                    prepared: stats.live_files_prepared,
                                    published: stats.live_files_published,
                                    timing: log.live_test_lease_timing(),
                                    prelog_inventory_ns,
                                    prelog_frontier_ns,
                                });
                            } else {
                                profiles.1 += 1;
                            }
                        }
                    }
                    if matches!(&reply, Response::LiveLeased(_)) {
                        shared.trigger_file_preparation(&log);
                    }
                    // Adoption itself requests no per-frame sync. Extent close
                    // requests the fragment-boundary sync.
                    if adoption && closes_extent {
                        frontier.request_sync().map_err(TcpError::component)?;
                    }
                    Ok(reply)
                }))
                .unwrap_or_else(|_| {
                    shared.context.poison_readers();
                    Err(TcpError::new(
                        "live extent owner panicked; outcome unknown; reopen authority",
                    ))
                });
                complete(
                    shared, id, charge, completed, response, profile, measured, began, diag,
                );
                continue;
            }
            Request::DurableProgress {
                authority_epoch,
                epoch,
                after,
                max_wait_ms,
                sync,
            } => {
                let poll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    durable_progress_poll(shared, authority_epoch, epoch, after, max_wait_ms, sync)
                }))
                .unwrap_or_else(|_| {
                    shared.context.poison_readers();
                    Err(TcpError::new(
                        "durable progress poll panicked; outcome unknown; reopen authority",
                    ))
                });
                match poll {
                    Ok(DurablePoll::Park {
                        identity,
                        log,
                        wake,
                        deadline,
                    }) => {
                        // The hub bounds parked polls itself. The control admission
                        // ends here, so a parked poll never holds a control slot or
                        // delays the quiescence check of a live target shutdown.
                        release(shared, charge);
                        shared.progress.park(Box::new(durable_progress::Waiter {
                            id,
                            completed,
                            profile,
                            measured,
                            began,
                            identity,
                            log,
                            wake,
                            deadline,
                            progress,
                        }));
                    }
                    Ok(DurablePoll::Ready(report)) => complete(
                        shared,
                        id,
                        charge,
                        completed,
                        Ok(Response::DurableProgress(report)),
                        profile,
                        measured,
                        began,
                        diag,
                    ),
                    Err(error) => complete(
                        shared,
                        id,
                        charge,
                        completed,
                        Err(error),
                        profile,
                        measured,
                        began,
                        diag,
                    ),
                }
                continue;
            }
            Request::WaitLiveArchiveRetirementStatus {
                epoch,
                include_carryover,
                after_status_revision,
                after_retired,
                limit,
                wait_after_revision,
                max_wait_ms,
            } => {
                let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let inventory = shared.context.inventory.lock();
                    inventory.live_archive_retirement_status(
                        epoch,
                        include_carryover,
                        after_status_revision,
                        after_retired,
                        limit,
                        limits.max_frame_bytes,
                    )
                }))
                .unwrap_or_else(|_| {
                    shared.context.poison_readers();
                    Err(TcpError::new(
                        "archive retirement status wait panicked; outcome unknown; reopen authority",
                    ))
                });
                match reply {
                    Ok(reply) if reply.status_revision > wait_after_revision => complete(
                        shared,
                        id,
                        charge,
                        completed,
                        Ok(Response::LiveArchiveRetirementStatus(reply)),
                        profile,
                        measured,
                        began,
                        diag,
                    ),
                    Ok(_) => {
                        let deadline =
                            Instant::now() + archive_retirement_wait::capped_wait(max_wait_ms);
                        release(shared, charge);
                        shared.archive_retirement_wait.park(Box::new(
                            archive_retirement_wait::Waiter {
                                id,
                                completed,
                                profile,
                                measured,
                                began,
                                context: shared.context.clone(),
                                epoch,
                                include_carryover,
                                after_status_revision,
                                after_retired,
                                limit,
                                wait_after_revision,
                                frame_limit: limits.max_frame_bytes,
                                deadline,
                                progress,
                            },
                        ));
                    }
                    Err(error) => complete(
                        shared,
                        id,
                        charge,
                        completed,
                        Err(error),
                        profile,
                        measured,
                        began,
                        diag,
                    ),
                }
                continue;
            }
            request => request,
        };

        // Cold record grants establish their own covering data barrier. A grant
        // must not join the flusher: that barrier may
        // self-adopt an unrelated predecessor or wait for durable metadata.
        // Lifecycle controls other than pin release still drain the ordered flush queue.
        // File maintenance needs no flush: a sealed file's bytes are already
        // covered by the WAL root's synced end. The retirement of an older
        // sealed stream still takes it, on its own worker: only its scheduling
        // differs from the other exclusive controls.
        // Live export creation reads file names and inodes and grants no
        // bytes: an owner-wide flush would only delay a read. So despite its
        // name, `read_owned_barrier` means "takes no owner-wide flush".
        // A pin release removes one inventory entry and touches no WAL byte:
        // an owner-wide flush would only couple read-side bookkeeping to the
        // flusher, and a parked persist would hold the release (and, with it,
        // the lane's control turn) for as long as the flush barrier stalls.
        // Status reports the in-memory inventory and session snapshot; health
        // is a snapshot either way. An owner-wide flush would only couple the
        // status reply to the flusher's health: a wedged syncer turned every
        // status into a 20 s exclusive-control FIFO blockage. Diagnostics
        // (Status, Stats, StatsDetailed, PartitionStats, LiveTargetStats) read
        // counters or snapshots and must not join the barrier either.
        let read_owned_barrier = match &request {
            Request::ResolveLiveRecords { .. }
            | Request::OpenLiveExports { .. }
            | Request::OpenLiveArchive { .. }
            | Request::LiveArchiveMapPage { .. }
            | Request::LiveArchiveRetirementStatus { .. }
            | Request::ReleaseLiveEpochPin { .. }
            | Request::Status { .. }
            | Request::Stats
            | Request::StatsDetailed
            | Request::PartitionStats
            | Request::LiveTargetStats => true,
            request => is_maintenance_request(request) && !is_sealed_retirement(request),
        };
        let (barrier_ok, barrier_wait_ns, barrier_expired) = if read_owned_barrier {
            (true, 0, false)
        } else {
            let (barrier_done, barrier_result) = mpsc::sync_channel(0);
            let barrier_started = measured.then(Instant::now);
            // Enqueue without blocking under the queue lock: the channel can
            // hold the abandoned barriers of earlier timed-out controls, and a
            // blocking send here would stop every path that needs that lock.
            let enqueued = {
                let queue = shared.queue.lock();
                if queue.flush_failed {
                    BarrierEnqueue::Failed
                } else {
                    match shared.flush.try_send(FlushCommand::Barrier(barrier_done)) {
                        Ok(()) => BarrierEnqueue::Sent,
                        Err(mpsc::TrySendError::Full(_)) => BarrierEnqueue::Full,
                        Err(mpsc::TrySendError::Disconnected(_)) => BarrierEnqueue::Failed,
                    }
                }
            };
            #[cfg(test)]
            if matches!(enqueued, BarrierEnqueue::Sent) {
                // Relaxed: test observation only, not a synchronization hand-off.
                shared.flush_barriers_sent.fetch_add(1, Ordering::Relaxed);
            }
            if matches!(enqueued, BarrierEnqueue::Full) {
                // The flusher is slower than the whole queue. Nothing was
                // touched, so only this control fails; the worker continues and
                // the flusher keeps serving what it already holds.
                complete(
                    shared,
                    id,
                    charge,
                    completed,
                    Err(TcpError::with_kind(
                        std::io::ErrorKind::WouldBlock,
                        "flush barrier: the owner flush queue is full",
                    )),
                    profile,
                    measured,
                    began,
                    diag,
                );
                continue;
            }
            if matches!(enqueued, BarrierEnqueue::Sent) {
                #[cfg(test)]
                {
                    let hook = shared.barrier_enqueued.lock().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                #[cfg(test)]
                let limit = Duration::from_millis(shared.barrier_cap_ms.load(Ordering::Relaxed));
                #[cfg(not(test))]
                let limit = FLUSH_BARRIER_TIMEOUT;
                let timeout = match &request {
                    Request::Fence { unsynced_bytes, .. } => {
                        limit.saturating_add(super::fence_write_back(*unsynced_bytes))
                    }
                    _ => limit,
                };
                let result = barrier_result.recv_timeout(timeout);
                let wait = barrier_started.map_or(0, elapsed_ns);
                if measured {
                    profile.control_queue_ns = profile.control_queue_ns.saturating_add(wait);
                }
                let expired = result == Err(mpsc::RecvTimeoutError::Timeout);
                (result.is_ok(), wait, expired)
            } else {
                (false, 0, false)
            }
        };
        if barrier_expired {
            // The flusher did not answer this barrier in time; it may still be
            // running. Nothing was touched, so only this control fails with its
            // named stage and the authority stays live.
            shared
                .context
                .flush_barrier_expired
                .fetch_add(1, Ordering::Relaxed);
            complete(
                shared,
                id,
                charge,
                completed,
                Err(TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "flush barrier: the owner flusher did not answer a flush barrier in time",
                )),
                profile,
                measured,
                began,
                diag,
            );
            continue;
        }
        if !barrier_ok {
            shared.context.poison_readers();
            {
                let mut queue = shared.queue.lock();
                queue.flush_failed = true;
                queue.stopped = true;
            }
            complete(
                shared,
                id,
                charge,
                completed,
                Err(TcpError::new("log persistence owner stopped")),
                profile,
                measured,
                began,
                diag,
            );
            continue;
        }
        // Parked polls belong to the authority or stream this control may end. The
        // hub drops them (and their log references) before it runs: a live fence
        // requires the old log to have no other strong handle.
        if matches!(&request, Request::Fence { .. } | Request::Seal { .. }) {
            shared.progress.retire_parked();
        }
        let fenced_epoch = match &request {
            Request::Fence { epoch, .. } => Some(*epoch),
            _ => None,
        };
        let retirement_status_changed = matches!(
            &request,
            Request::RetireArchiveFiles { .. }
                | Request::AckArchiveRetirement { .. }
                | Request::DeleteArchiveShard { .. }
                | Request::OpenLiveArchive { .. }
                | Request::Fence { .. }
        );
        let response = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            shared
                .context
                .handle_profiled_draining(session, request, limits, |log| shared.retire_syncer(log))
        }))
        .unwrap_or_else(|_| {
            shared.context.poison_readers();
            Err(TcpError::new(
                "log control owner panicked; outcome may be unknown; reopen authority",
            ))
        });
        if let (Some(epoch), Ok(_)) = (fenced_epoch, &response) {
            // The epoch is live and its first lease will come soon: prepare its
            // first file while the coordinator replays and loads its index.
            shared.prepare_fenced_epoch(epoch);
        }
        if retirement_status_changed {
            shared.archive_retirement_wait.changed();
        }
        if measured {
            profile.control_execution_ns =
                began.map_or(0, elapsed_ns).saturating_sub(barrier_wait_ns);
        }
        complete(
            shared, id, charge, completed, response, profile, measured, began, diag,
        );
    }
}

/// Publish a command's reply to its session. The admission must already be retired.
pub(super) fn deliver(
    id: u64,
    completed: mpsc::SyncSender<reactor::WorkCompletion>,
    response: Result<Response, TcpError>,
    mut profile: ConnectionProfile,
    measured: bool,
    began: Option<Instant>,
) {
    profile.handler_ns = began.map_or(0, elapsed_ns);
    if measured {
        profile.control_execution_samples = 1;
    }
    let _ = completed.try_send(reactor::WorkCompletion {
        id,
        response,
        profile,
    });
}

impl ControlContext {
    /// The active log of `epoch`. A published stream is read without the
    /// inventory lock; every other case takes it and gets its error.
    pub(super) fn active_log(
        &self,
        epoch: u64,
    ) -> Result<Arc<super::super::storage::PartitionLog>, TcpError> {
        if !self.terminal.load(Ordering::Acquire)
            && let Some(active) = self.active.load().as_deref()
            && active.0 == epoch
        {
            return Ok(Arc::clone(&active.1));
        }
        self.inventory.lock().active(epoch)
    }
    /// Join the teardowns that ended and keep what failed for a retry. Returns
    /// whether one panicked, which poisons the owner.
    fn reap_finished_revokers(&self) -> bool {
        let mut handles = self.archive_revoker.lock();
        let mut panicked = false;
        let mut index = 0;
        while index < handles.len() {
            if handles[index].is_finished() {
                let handle = handles.remove(index);
                match handle.join() {
                    Ok(Ok(())) => {}
                    Ok(Err((pending, error))) => {
                        eprintln!("warning: deferred archive teardown failed: {error}");
                        self.failed_archive_revoke.lock().extend(pending);
                    }
                    Err(_) => {
                        self.poison_readers();
                        panicked = true;
                    }
                }
            } else {
                index += 1;
            }
        }
        panicked
    }

    fn reap_finished_stagers(&self) {
        let mut handles = self.archive_stager.lock();
        let mut index = 0;
        while index < handles.len() {
            if handles[index].is_finished() {
                let handle = handles.remove(index);
                match handle.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => *self.failed_archive_stage.lock() = Some(error.to_string()),
                    Err(_) => {
                        self.poison_readers();
                        *self.failed_archive_stage.lock() =
                            Some("archive stager panicked".to_string());
                    }
                }
            } else {
                index += 1;
            }
        }
        *self.archive_stager_epoch.lock() = None;
    }

    /// Queue the deferred teardown of superseded archive shards. Does not
    /// join earlier workers, so ArchiveReady is never delayed by a previous
    /// teardown. A spawn failure keeps the NQNs for the next retirement retry.
    /// Behind a teardown in flight they are deferred.
    fn spawn_archive_revoke(&self, pending: Vec<String>) {
        self.reap_finished_revokers();
        // At most one revoker in flight; a later batch waits for the next
        // retirement step instead of spawning another worker.
        if !self.archive_revoker.lock().is_empty() {
            self.deferred_archive_revoke.lock().extend(pending);
            return;
        }
        let inventory = self.inventory.clone();
        let lifecycle = self.lifecycle.clone();
        let worker_pending = pending.clone();
        #[cfg(test)]
        let mut after_first_step = self.after_first_teardown_step.lock().take();
        match thread::Builder::new()
            .name("archive-revoker".into())
            // The gates are released after each step, so a grant or a
            // publication of the new epoch waits for one step at most.
            .spawn(move || {
                let mut teardown = Teardown::new(&worker_pending);
                loop {
                    let mut lifecycle = lifecycle.lock();
                    let mut inventory = inventory.lock();
                    let Some(target) = lifecycle.as_mut() else {
                        return Ok(());
                    };
                    let step = inventory
                        .released(|| target.teardown_step(&mut teardown, ARCHIVE_TEARDOWN_STEP));
                    match step {
                        Ok(true) => return Ok(()),
                        Ok(false) => {}
                        Err(error) => return Err((worker_pending, TcpError::component(error))),
                    }
                    drop(inventory);
                    parking_lot::MutexGuard::unlock_fair(lifecycle);
                    #[cfg(test)]
                    if let Some(hook) = after_first_step.take() {
                        hook();
                    }
                }
            }) {
            Ok(handle) => self.archive_revoker.lock().push(handle),
            Err(_) => self.failed_archive_revoke.lock().extend(pending),
        }
    }

    /// Stage the next epoch's archive shard in the background after Seal so
    /// the Seal reply keeps its latency. The next OpenLiveArchive takes the
    /// lifecycle gate and waits for the stager if it is still running.
    fn spawn_archive_stage(&self, epoch: u64) {
        self.reap_finished_stagers();
        {
            let mut in_flight = self.archive_stager_epoch.lock();
            if in_flight.is_some() {
                // At most one stager in flight; the next open falls back to
                // the full build if this epoch was not staged.
                return;
            }
            *in_flight = Some(epoch);
        }
        let inventory = self.inventory.clone();
        let lifecycle = self.lifecycle.clone();
        let stager_epoch = self.archive_stager_epoch.clone();
        #[cfg(test)]
        let before_stage = self.before_stage_shard.lock().take();
        if let Ok(handle) = thread::Builder::new()
            .name("archive-stager".into())
            .spawn(move || {
                #[cfg(test)]
                if let Some(before_stage) = before_stage {
                    before_stage();
                }
                let result = (|| -> Result<(), TcpError> {
                    let segments = {
                        let mut lifecycle = lifecycle.lock();
                        let mut inventory = inventory.lock();
                        NodeInventory::staging_segments(&mut inventory, &mut lifecycle, epoch)?
                    };
                    let files_per_shard = usize::try_from(
                        crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM,
                    )
                    .unwrap_or(usize::MAX);
                    for (shard, chunk) in segments.chunks(files_per_shard).enumerate() {
                        let shard = u32::try_from(shard)
                            .map_err(|_| TcpError::new("archive shard index exceeds u32"))?;
                        let mut lifecycle = lifecycle.lock();
                        let mut inventory = inventory.lock();
                        NodeInventory::stage_next_archive_chunk(
                            &mut inventory,
                            &mut lifecycle,
                            epoch,
                            shard,
                            chunk,
                        )?;
                    }
                    Ok(())
                })();
                let mut in_flight = stager_epoch.lock();
                if *in_flight == Some(epoch) {
                    *in_flight = None;
                }
                result
            })
        {
            self.archive_stager.lock().push(handle);
        } else {
            let mut in_flight = self.archive_stager_epoch.lock();
            if *in_flight == Some(epoch) {
                *in_flight = None;
            }
        }
    }

    /// Wait for every background archive stager at shutdown.
    pub(super) fn join_archive_stager(&self) {
        let handles = std::mem::take(&mut *self.archive_stager.lock());
        for handle in handles {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => *self.failed_archive_stage.lock() = Some(error.to_string()),
                Err(_) => {
                    self.poison_readers();
                    *self.failed_archive_stage.lock() = Some("archive stager panicked".to_string());
                }
            }
        }
        *self.archive_stager_epoch.lock() = None;
    }

    /// The deferred teardown, as a retirement step meets it. The step never
    /// waits for one, which takes one removal per superseded namespace while
    /// everything behind the step waits: it removes the superseded exports of
    /// its own files before it unlinks them (`revoke_unpublished_file`). Once
    /// none is in flight, the step starts the failed and the deferred ones
    /// beside itself.
    fn settle_archive_revoker(&self) -> Result<(), TcpError> {
        if self.reap_finished_revokers() {
            return Err(TcpError::new("archive revoker panicked; restart required"));
        }
        if !self.archive_revoker.lock().is_empty() {
            return Ok(());
        }
        let mut pending = std::mem::take(&mut *self.failed_archive_revoke.lock());
        pending.append(&mut self.deferred_archive_revoke.lock());
        if !pending.is_empty() {
            self.spawn_archive_revoke(pending);
        }
        Ok(())
    }

    /// Wait for every deferred archive teardown, and run the failed and the
    /// deferred ones. Returns a typed error until they succeed.
    pub(super) fn join_archive_revoker(&self) -> Result<(), TcpError> {
        let handles = std::mem::take(&mut *self.archive_revoker.lock());
        let mut first_error = None;
        let mut panicked = false;
        for handle in handles {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err((pending, error))) => {
                    self.failed_archive_revoke.lock().extend(pending);
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
                Err(_) => panicked = true,
            }
        }
        if panicked {
            self.poison_readers();
            return Err(TcpError::new("archive revoker panicked; restart required"));
        }
        let mut failed = std::mem::take(&mut *self.failed_archive_revoke.lock());
        failed.append(&mut self.deferred_archive_revoke.lock());
        if !failed.is_empty() {
            let mut lifecycle = self.lifecycle.lock();
            let mut inventory = self.inventory.lock();
            let Some(target) = lifecycle.as_mut() else {
                return Ok(());
            };
            if let Err(error) = inventory.released(|| target.revoke_subsystems(&failed)) {
                self.failed_archive_revoke.lock().extend(failed);
                return Err(TcpError::component(error));
            }
            // The retry succeeded: the teardown invariant holds now.
            return Ok(());
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Test-only: install or clear the live-extent control pause.
    #[cfg(test)]
    pub(super) fn set_adopt_pause_for_test(&self, pause: Option<AdoptPause>) {
        *self.adopt_pause.lock() = pause;
    }

    /// Run the installed live-extent pause, if any, without holding its lock.
    #[cfg(test)]
    fn pause_adopt_for_test(&self, kind: u8) {
        let pause = self.adopt_pause.lock().clone();
        if let Some(pause) = pause {
            pause(kind);
        }
    }

    /// Record one session the owner closed on `kind`'s request deadline.
    pub(super) fn record_deadline_close(&self, kind: u64) {
        if let Some(counter) = usize::try_from(kind)
            .ok()
            .and_then(|kind| self.deadline_closes.get(kind))
        {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The owner control counters a `PartitionStats` reply reports.
    fn control_stats(&self) -> super::ControlStats {
        super::ControlStats {
            flush_barrier_expired: self.flush_barrier_expired.load(Ordering::Relaxed),
            deadline_closes: self
                .deadline_closes
                .iter()
                .map(|counter| counter.load(Ordering::Relaxed))
                .collect(),
            // Relaxed: evidence only, never publication of owner state.
            control_slow_requests: self.control_slow_requests.load(Ordering::Relaxed),
            control_queue_wait_max_ns: self.control_queue_wait_max_ns.load(Ordering::Relaxed),
        }
    }

    fn status(&self) -> Result<NodeStatus, TcpError> {
        if self.poison_pending.load(Ordering::Acquire)
            && self.recoverable_live_failure.load(Ordering::Acquire)
        {
            return self.inventory.lock().recoverable_status();
        }
        self.inventory.lock().status()
    }

    /// The authenticated session status: the inventory snapshot plus the
    /// session's negotiated limits. `Status` and the inline `SessionProbe` share
    /// these checks and fields, so a probe's decision state is the same.
    pub(super) fn session_status(
        &self,
        protocol: u32,
        database: Option<[u8; 16]>,
        limits: TcpLimits,
    ) -> Result<NodeStatus, TcpError> {
        if protocol != PROTOCOL {
            return Err(TcpError::new("unsupported wire protocol"));
        }
        // A database session is bound to exactly this database.
        if database != Some(self.partition.inventory.database) {
            return Err(TcpError::with_kind(
                std::io::ErrorKind::InvalidInput,
                "status scope differs from the bound database",
            ));
        }
        let mut status = self.status()?;
        status.max_frame_bytes = limits.max_frame_bytes;
        status.max_reads = limits.max_reads;
        status.recovery_page_batches = limits.recovery_page_batches;
        status.polling = limits.polling;
        Ok(status)
    }
    fn permits_recovery_control(&self, request: &Request) -> bool {
        self.recoverable_live_failure.load(Ordering::Acquire)
            && matches!(request, Request::Status { .. } | Request::Fence { .. })
    }

    fn poison_incomplete_live(&self) {
        // Release: before the flags below, so a fence that observes the recoverable
        // failure (Acquire) also observes the latch.
        self.persistence_failed.store(true, Ordering::Release);
        {
            let _gate = self.poison_gate.lock();
            if !self.poison_pending.load(Ordering::Acquire) {
                self.recoverable_live_failure.store(true, Ordering::Release);
                self.poison_pending.store(true, Ordering::Release);
            }
        }
        self.finish_poison_if_quiescent();
    }
    pub(super) fn poison_readers(&self) {
        let _gate = self.poison_gate.lock();
        self.recoverable_live_failure
            .store(false, Ordering::Release);
        // Release, before `poison_pending`: see `poison_incomplete_live`.
        self.persistence_failed.store(true, Ordering::Release);
        self.poison_pending.store(true, Ordering::Release);
        drop(_gate);
        self.finish_poison_if_quiescent();
    }
    pub(super) fn finish_poison_if_quiescent(&self) {
        if !self.poison_pending.load(Ordering::Acquire) {
            return;
        }
        // Record pins protect in-flight I/O. Idle controller pins protect
        // exports only and must not delay terminal authority publication.
        // A held live-control gate defers publication, as a held lifecycle
        // gate does below.
        let Some(_gate) = self.live_control_gate.try_lock() else {
            return;
        };
        // A lifecycle step holds the gate while it releases the inventory
        // across its syncs; its intermediate states (cleared pins, a fence
        // that resets `terminal` at its end) must not publish terminal
        // authority. Defer, as the held inventory did before: the next
        // release or completion retries. The export, release and lease paths
        // drop their gate guard before poisoning; a poison raised inside a
        // gated step (drain, history failure) defers exactly as it did when
        // that step held the inventory.
        {
            let Some(_lifecycle) = self.lifecycle.try_lock() else {
                return;
            };
            let Some(inventory) = self.inventory.try_lock() else {
                return;
            };
            if !inventory.live_pins.is_empty() {
                return;
            }
        }
        if !self.terminal.swap(true, Ordering::AcqRel) {
            self.readers.write().invalidate();
        }
    }
    fn bounded_live_response(
        &self,
        epoch: u64,
        token: [u8; 16],
        response: Response,
        limit: usize,
    ) -> Result<Response, TcpError> {
        let size = wire_codec(limit).serialized_size(&reactor::Envelope {
            protocol: PROTOCOL,
            id: u64::MAX,
            body: &response,
        });
        if size.is_ok_and(|size| size <= limit as u64) {
            return Ok(response);
        }
        let released = NodeInventory::release_live_pin(&mut self.inventory.lock(), epoch, token);
        if let Err(error) = released {
            self.poison_readers();
            return Err(error);
        }
        Err(TcpError::new(
            "live metadata response exceeds negotiated frame",
        ))
    }
    /// One bounded seal kick on the file preparer thread. A storage-detected
    /// corruption below the durable position has already poisoned the log;
    /// readers follow it. An I/O error only leaves the file unsealed until a
    /// later kick. Takes the inventory only to count, never the gate.
    fn seal_ready_files(&self, log: &Arc<super::super::storage::PartitionLog>) {
        let result = log.seal_ready_files();
        if matches!(result, Ok(0)) {
            return;
        }
        if let Err(error) = &result
            && !matches!(error, StorageError::Io(_))
        {
            self.poison_readers();
            return;
        }
        // Read the durable seals before the inventory lock (state lock only);
        // the events follow the root installs they name. A kick that ends in
        // an I/O error keeps the seals it installed before it, so they are
        // reported too.
        let seals = log.file_retirement_state().0;
        let generation = log.config().inventory.epoch;
        let mut inventory = self.inventory.lock();
        if let Ok(sealed) = result {
            let stats = &mut inventory.file_maintenance;
            stats.sealed_files = stats.sealed_files.saturating_add(sealed as u64);
        }
        if let Some(events) = inventory.r1_events.as_mut() {
            events.seals(generation, &seals);
        }
    }
    /// The preparer never waits for the lifecycle gate: fence, seal and final
    /// shutdown hold it while joining us. Retry at most 30,000 times, parking
    /// 1 ms between attempts. Once it holds the gate it may wait for the
    /// inventory, whose holders never wait for the gate or for this worker.
    fn publish_prepared_file(
        &self,
        log: &Arc<super::super::storage::PartitionLog>,
        file: u64,
        stopping: &AtomicBool,
        #[cfg(test)] waiting_for_gate: &AtomicBool,
    ) {
        let segment = match log.live_segment(file) {
            Ok(segment) => segment,
            Err(_) => {
                log.poison_writer();
                self.poison_readers();
                return;
            }
        };
        for _attempt in 0..30_000 {
            // Acquire observes retirement before trying the lifecycle gate.
            if stopping.load(Ordering::Acquire) {
                return;
            }
            let Some(mut lifecycle) = self.lifecycle.try_lock() else {
                #[cfg(test)]
                // Release lets the test observe a real failed lock attempt.
                waiting_for_gate.store(true, Ordering::Release);
                thread::park_timeout(Duration::from_millis(1));
                continue;
            };
            let Some(target) = lifecycle.as_mut() else {
                return;
            };
            let mut inventory = self.inventory.lock();
            // Acquire observes authority loss during unlocked file preparation.
            if self.poison_pending.load(Ordering::Acquire)
                || self.terminal.load(Ordering::Acquire)
                || !inventory
                    .active(segment.epoch)
                    .is_ok_and(|current| Arc::ptr_eq(&current, log))
            {
                return;
            }
            #[cfg(test)]
            let export_started = Instant::now();
            let result =
                NodeInventory::publish_permanent_segment(&mut inventory, target, &segment, false);
            #[cfg(test)]
            log.record_test_file_export(
                file,
                _attempt + 1,
                export_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                result.is_ok(),
            );
            drop(inventory);
            drop(lifecycle);
            match result {
                Ok((_, true)) => log.live_file_published(),
                Ok((_, false)) => {}
                Err(_) => {
                    log.poison_writer();
                    self.poison_readers();
                }
            }
            return;
        }
        // Optional preparation timed out; a later grant publishes the file.
    }

    fn map_lease_error(&self, error: StorageError) -> TcpError {
        if matches!(error, StorageError::Unknown(_) | StorageError::Poisoned) {
            self.poison_readers();
        }
        match error {
            StorageError::CurrentFileCapExhausted(cap) => TcpError::current_file_cap(cap),
            error => TcpError::component(error),
        }
    }

    /// `kind` names the request (lease, prelease or rollover) that counts an
    /// export created inline here.
    pub(super) fn lease_live_published(
        &self,
        epoch: u64,
        grant: LiveGrant,
        kind: super::inventory::InlineExport,
    ) -> Result<LiveLeased, TcpError> {
        #[cfg(test)]
        let lookup_started = Instant::now();
        let log = self.active_log(epoch)?;
        #[cfg(test)]
        let lookup_inventory_wait_ns =
            lookup_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        // A prelease or plain lease whose reply was lost is answered with the
        // reservation it already made: the same grant, no second allocation and
        // no second grant event. The repeat check and the grant share the
        // owner's state lock, so two sessions cannot both pass the check before
        // one grants.
        let authority = RequestAuthority { epoch };
        let (extent, mut profile, granted) = match grant {
            LiveGrant::Lease { request } => log.lease_live_extent_or_repeated(authority, request),
            LiveGrant::Prelease { after } => log.prelease_live_extent_or_repeated(authority, after),
        }
        .map_err(|error| self.map_lease_error(error))?;
        let publish_started = Instant::now();
        // Prepared file: answer from its published binding with only the
        // inventory mutex. No reap, no target work, no lifecycle gate, so a
        // seal, retirement revoke or tombstone removal never delays it.
        let published = {
            let mut inventory = self.inventory.lock();
            // A repeated prelease answers a reservation that already exists, so
            // it is not a new grant and records no grant event.
            if granted && let Some(events) = inventory.r1_events.as_mut() {
                events.grant(&extent.segment);
            }
            let ready = (|| {
                // Acquire observes terminal authority published during unlocked I/O.
                if self.poison_pending.load(Ordering::Acquire)
                    || self.terminal.load(Ordering::Acquire)
                {
                    return Err(TcpError::new(
                        "live lease authority poisoned during pregrant",
                    ));
                }
                inventory.ready_permanent_binding(epoch, &log, &extent.segment)
            })();
            match ready {
                Ok(Some(binding)) => {
                    drop(inventory);
                    #[cfg(test)]
                    log.record_test_lease_publication(0, 0, lookup_inventory_wait_ns);
                    profile.publish_ns =
                        publish_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    return Ok(LiveLeased {
                        extent,
                        binding,
                        profile,
                    });
                }
                Ok(None) => inventory.has_live_binding(epoch, extent.segment.file_index),
                Err(error) => {
                    // Same contract as the gated path: the granted extent
                    // has no usable binding, so its outcome is unknown.
                    drop(inventory);
                    log.poison_writer();
                    self.poison_readers();
                    return Err(TcpError::new(format!(
                        "live target publication failed; outcome unknown: {error}"
                    )));
                }
            }
        };
        // Missing binding: the only grant path that consults the lifecycle
        // gate. Lock order: lifecycle gate, then inventory. The reap and the
        // export release the inventory across their syncs, so appends and live
        // completions on the other workers never wait for them.
        let gate_started = Instant::now();
        let mut lifecycle = self.lifecycle.lock();
        let gate_wait_ns = gate_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let mut inventory = self.inventory.lock();
        inventory.record_grant_gate_wait(published, gate_wait_ns);
        #[cfg(test)]
        let inventory_wait_ns = publish_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        #[cfg(test)]
        let publication_started = Instant::now();
        let binding = (|| {
            let current = inventory.active(epoch)?;
            // Acquire observes terminal authority published during unlocked I/O.
            if self.poison_pending.load(Ordering::Acquire) || self.terminal.load(Ordering::Acquire)
            {
                return Err(TcpError::new(
                    "live lease authority poisoned during pregrant",
                ));
            }
            if !Arc::ptr_eq(&current, &log) {
                return Err(TcpError::new("live lease authority changed"));
            }
            drop(current);
            let target = lifecycle
                .as_mut()
                .ok_or_else(|| TcpError::new("live target not configured"))?;
            let (binding, created) = NodeInventory::publish_permanent_segment(
                &mut inventory,
                target,
                &extent.segment,
                false,
            )?;
            if created {
                // Background preparation had not published this file yet.
                inventory.record_inline_export(kind);
            }
            Ok(binding)
        })();
        #[cfg(test)]
        let publication_call_ns = publication_started
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        drop(inventory);
        drop(lifecycle);
        profile.publish_ns = publish_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        #[cfg(test)]
        log.record_test_lease_publication(
            inventory_wait_ns,
            publication_call_ns,
            lookup_inventory_wait_ns,
        );
        let binding = binding.map_err(|error| {
            log.poison_writer();
            self.poison_readers();
            TcpError::new(format!(
                "live target publication failed; outcome unknown: {error}"
            ))
        })?;
        Ok(LiveLeased {
            extent,
            binding,
            profile,
        })
    }

    fn handle_live_extent(&self, request: Request) -> Result<Response, TcpError> {
        // Acquire observes a terminal authority published after queue admission.
        if self.poison_pending.load(Ordering::Acquire) || self.terminal.load(Ordering::Acquire) {
            return Err(TcpError::new(
                "log control authority is poisoned; reopen required",
            ));
        }
        match request {
            Request::LeaseLiveExtent { epoch, request } => self
                .lease_live_published(
                    epoch,
                    LiveGrant::Lease { request },
                    super::inventory::InlineExport::Lease,
                )
                .map(Response::LiveLeased),
            Request::PreleaseLiveExtent { epoch, after } => self
                .lease_live_published(
                    epoch,
                    LiveGrant::Prelease { after },
                    super::inventory::InlineExport::Prelease,
                )
                .map(Response::LiveLeased),
            Request::AdoptLiveExtent {
                epoch,
                token,
                through,
                close,
            } => {
                let log = self.active_log(epoch)?;
                let (adoption, profile) = log
                    .adopt_live_extent(RequestAuthority { epoch }, token, through, close)
                    .map_err(|error| {
                        // A close is executing for this extent and its reply is
                        // not readable yet. It changed nothing, so the caller
                        // retries after the close completes: `WouldBlock` is
                        // the wire's retry-later class.
                        if matches!(error, StorageError::LiveCloseInProgress) {
                            return TcpError::with_kind(
                                io::ErrorKind::WouldBlock,
                                "live extent close is in progress",
                            );
                        }
                        if matches!(error, StorageError::IncompleteLiveFrame) {
                            self.poison_incomplete_live();
                        } else if matches!(error, StorageError::Unknown(_) | StorageError::Poisoned)
                        {
                            self.poison_readers();
                        }
                        TcpError::component(error)
                    })?;
                Ok(Response::LiveAdopted(LiveAdopted { adoption, profile }))
            }
            _ => Err(TcpError::new("not a live extent control request")),
        }
    }

    #[cfg(test)]
    pub(super) fn handle_profiled(
        &self,
        request: Request,
        limits: TcpLimits,
    ) -> Result<Response, TcpError> {
        self.handle_profiled_draining(0, request, limits, |_| Ok(()))
    }

    fn handle_profiled_draining(
        &self,
        session: u64,
        request: Request,
        limits: TcpLimits,
        _drain_log: impl FnOnce(&Arc<super::super::storage::PartitionLog>) -> Result<(), TcpError>,
    ) -> Result<Response, TcpError> {
        if let Request::ReleaseLiveEpochPin { epoch, token } = &request {
            // No lifecycle gate, as for a lease of exported files: a release
            // only removes a pin, and the pin checks it could pass by either
            // hold the live-control gate or closed the file's counter.
            let (result, failed) = {
                let _gate = self.live_control_gate.lock();
                let mut inventory = self.inventory.lock();
                let result = if inventory.live_pins.contains_key(token) {
                    NodeInventory::release_live_pin(&mut inventory, *epoch, *token)
                } else {
                    Err(TcpError::new(
                        "unknown live epoch pin; outcome may be unknown",
                    ))
                };
                (result, !inventory.healthy())
            };
            if failed {
                self.poison_readers();
            }
            result?;
            self.finish_poison_if_quiescent();
            return Ok(Response::NvmeofEpochReleased);
        }
        // Admission can precede an earlier command's panic or uncertain I/O.
        // Queued work must recheck terminal health before decoding or mutation.
        if (self.poison_pending.load(Ordering::Acquire) || self.terminal.load(Ordering::Acquire))
            && !self.permits_recovery_control(&request)
        {
            return Err(TcpError::new(
                "log control authority is poisoned; reopen required",
            ));
        }
        match request {
            Request::OpenLiveArchive {
                epoch,
                geometry,
                archive_shards,
                write_geometry,
            } => {
                // Relaxed: a test-only counter of served exchanges. It is
                // evidence, not a synchronization point.
                #[cfg(test)]
                self.live_archives_served.fetch_add(1, Ordering::Relaxed);
                #[cfg(test)]
                {
                    let before_archive = self.before_open_live_archive.lock().take();
                    if let Some(before_archive) = before_archive {
                        before_archive();
                    }
                }
                let _gate = self.live_control_gate.lock();
                self.join_archive_stager();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                let ready = match NodeInventory::open_live_archive(
                    &mut inventory,
                    &mut lifecycle,
                    epoch,
                    geometry,
                    archive_shards,
                    write_geometry,
                ) {
                    Ok(ready) => {
                        *self.failed_archive_stage.lock() = None;
                        ready
                    }
                    Err(error) => {
                        let staging = self.failed_archive_stage.lock().take();
                        return Err(match staging {
                            Some(staging) => TcpError::new(format!(
                                "{error}; prior archive staging failed: {staging}"
                            )),
                            None => error,
                        });
                    }
                };
                let pending = std::mem::take(&mut inventory.pending_archive_revoke);
                if !pending.is_empty() {
                    self.spawn_archive_revoke(pending);
                }
                #[cfg(test)]
                {
                    let after_archive = self.after_open_live_archive.lock().take();
                    if let Some(after_archive) = after_archive {
                        after_archive();
                    }
                }
                Ok(Response::LiveArchiveReady(ready))
            }
            Request::LiveArchiveMapPage {
                epoch,
                map_revision,
                after,
                limit,
            } => {
                let inventory = self.inventory.lock();
                let page = inventory.live_archive_page(
                    epoch,
                    map_revision,
                    after,
                    limit,
                    limits.max_frame_bytes,
                )?;
                Ok(Response::LiveArchiveMap(page))
            }
            Request::RetireArchiveFiles {
                epoch,
                request_id,
                victims,
                proofs,
            } => {
                self.settle_archive_revoker()?;
                let _gate = self.live_control_gate.lock();
                self.join_archive_stager();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                NodeInventory::invalidate_staged_archive(&mut inventory, &mut lifecycle)?;
                let accepted = NodeInventory::retire_archive_files(
                    &mut inventory,
                    epoch,
                    request_id,
                    &victims,
                    &proofs,
                )?;
                Ok(Response::RetireArchiveFilesAccepted(accepted))
            }
            Request::LiveArchiveRetirementStatus {
                epoch,
                include_carryover,
                after_status_revision,
                after_retired,
                limit,
            } => {
                let inventory = self.inventory.lock();
                let reply = inventory.live_archive_retirement_status(
                    epoch,
                    include_carryover,
                    after_status_revision,
                    after_retired,
                    limit,
                    limits.max_frame_bytes,
                )?;
                Ok(Response::LiveArchiveRetirementStatus(reply))
            }
            Request::AckArchiveRetirement {
                epoch,
                request_id,
                identities,
                map_revision,
            } => {
                self.settle_archive_revoker()?;
                let _gate = self.live_control_gate.lock();
                self.join_archive_stager();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                NodeInventory::invalidate_staged_archive(&mut inventory, &mut lifecycle)?;
                let acked = NodeInventory::ack_archive_retirement(
                    &mut inventory,
                    &mut lifecycle,
                    epoch,
                    request_id,
                    &identities,
                    map_revision,
                )?;
                Ok(Response::ArchiveRetirementAcked(acked))
            }
            Request::DeleteArchiveShard {
                epoch,
                shard,
                request_id,
            } => {
                let _gate = self.live_control_gate.lock();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                let deleted = NodeInventory::delete_archive_shard(
                    &mut inventory,
                    &mut lifecycle,
                    epoch,
                    shard,
                    request_id,
                )?;
                Ok(Response::ArchiveShardDeleted(deleted))
            }
            Request::OpenLiveExports { authority_epoch } => {
                // Relaxed: a test-only counter of served exchanges. It is
                // evidence, not a synchronization point.
                #[cfg(test)]
                self.live_exports_served.fetch_add(1, Ordering::Relaxed);
                #[cfg(test)]
                {
                    let before_export = self.before_open_live_exports.lock().take();
                    if let Some(before_export) = before_export {
                        before_export();
                    }
                }
                // Relaxed: a test arms this before it starts the request.
                #[cfg(test)]
                if self.fail_next_live_exports.swap(false, Ordering::Relaxed) {
                    return Err(TcpError::new("injected live export failure"));
                }
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                let log = inventory.active(authority_epoch)?;
                let target = lifecycle
                    .as_mut()
                    .ok_or_else(|| TcpError::new("live target not configured"))?;
                let (address, service, transport) = target.endpoint();
                let count = log.live_file_count().map_err(TcpError::component)?;
                // A retirement root is durable but its unlinks may not be:
                // never export a file whose inode this owner is retiring or
                // still has to unlink. The scheduler keeps a live retirement
                // and an export apart; this covers the restart case. Read in
                // place, once per file: no list is materialized.
                let file_bytes = log.config().wal_file_bytes;
                for file in 0..count {
                    // An exported file needs no new export and no file stat.
                    if inventory
                        .live_bindings
                        .contains_key(&(authority_epoch, file))
                        || log.is_pending_file_retirement(file * file_bytes)
                    {
                        continue;
                    }
                    let segment = match log.live_segment(file) {
                        Ok(segment) => segment,
                        Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                            continue;
                        }
                        Err(error) => return Err(TcpError::component(error)),
                    };
                    if let Err(error) = NodeInventory::publish_permanent_segment(
                        &mut inventory,
                        target,
                        &segment,
                        false,
                    ) {
                        drop(inventory);
                        drop(lifecycle);
                        log.poison_writer();
                        self.poison_readers();
                        return Err(TcpError::new(format!(
                            "live target publication failed; outcome unknown: {error}"
                        )));
                    }
                }
                Ok(Response::LiveExports(LiveExportInfo {
                    address,
                    service,
                    transport,
                    wal_file_bytes: log.config().wal_file_bytes,
                    block_size: 4096,
                    exported_files: count,
                }))
            }
            Request::LeaseLiveExtent { .. }
            | Request::PreleaseLiveExtent { .. }
            | Request::AdoptLiveExtent { .. } => Err(TcpError::new(
                "live extent requires the stream durability dispatch",
            )),
            Request::ResolveLiveRecords {
                authority_epoch,
                members,
            } => {
                // A serving-generation member resolves like any other: the
                // grant pins it, so a sealed file of that generation cannot be
                // retired under the read. The permanent export is the transport,
                // never a pin-free bypass.
                if members.is_empty() || members.len() > limits.max_reads.min(256) {
                    return Err(TcpError::new("live record count exceeds negotiated bound"));
                }
                let snapshot =
                    self.readers
                        .read()
                        .snapshot(authority_epoch, &members, &self.terminal)?;
                let mut plans = Vec::with_capacity(snapshot.members.len());
                for (log, member) in &snapshot.members {
                    // The storage error's kind is the wire kind: flattening a
                    // retired member's `NotFound` would disable the retry.
                    plans.push(log.resolve_live_member(*member).map_err(|error| {
                        TcpError::with_kind(error.wire_kind(), error.to_string())
                    })?);
                }
                #[cfg(test)]
                let before = self.before_publish_live_leases.lock().take();
                #[cfg(test)]
                if let Some(before) = before {
                    before();
                }
                let (token, locations) = self.publish_live_leases(
                    authority_epoch,
                    session,
                    plans,
                    super::inventory::InlineExport::Resolve,
                )?;
                let entries = members
                    .into_iter()
                    .zip(locations)
                    .map(
                        |(member, (segment, binding, offset, len))| LiveRecordLocation {
                            member,
                            segment,
                            binding,
                            offset,
                            len,
                        },
                    )
                    .collect();
                self.bounded_live_response(
                    authority_epoch,
                    token,
                    Response::LiveRecords(LiveRecordLocations {
                        entries,
                        epoch_pin_token: token,
                    }),
                    limits.max_frame_bytes,
                )
            }
            Request::ReplayLiveWal {
                authority_epoch,
                source_epoch,
                from,
                limit,
                require_end,
            } => {
                #[cfg(test)]
                {
                    let before_replay = self.before_replay_live_wal.lock().take();
                    if let Some(before_replay) = before_replay {
                        before_replay();
                    }
                }
                let log = self
                    .inventory
                    .lock()
                    .live_recovery_log(authority_epoch, source_epoch)?;
                if limit == 0 || limit > limits.recovery_page_batches || limit > 256 {
                    return Err(TcpError::new("live recovery page count exceeds bound"));
                }
                let reply = if let Some(log) = log {
                    // The coordinator replays from a stored stream front (a
                    // member offset or a batch end) that can lie inside a
                    // group frame: start at the group boundary at or below it
                    // instead of flooring the whole fragment.
                    let page = log
                        .replay_page_from_front(
                            from.offset,
                            limit,
                            limits.max_frame_bytes.saturating_sub(32),
                            require_end,
                        )
                        .map_err(TcpError::component)?;
                    live_wire::LiveRecoveryWire::fill(
                        page.groups,
                        from,
                        page.next,
                        limits.max_frame_bytes,
                    )?
                } else {
                    if from != live_wire::ReplayCursor::at(0) {
                        return Err(TcpError::new("invalid abandoned epoch cursor"));
                    }
                    live_wire::LiveRecoveryWire {
                        batches: Vec::new(),
                        next: None,
                    }
                };
                Ok(Response::LiveRecovery(reply))
            }
            Request::LiveTargetStats => {
                // Stats verify configfs objects: file I/O, gate only.
                let mut lifecycle = self.lifecycle.lock();
                let target = lifecycle
                    .as_mut()
                    .ok_or_else(|| TcpError::new("live target not configured"))?;
                Ok(Response::LiveTargetStats(
                    target.stats().map_err(TcpError::component)?,
                ))
            }
            Request::ShutdownLiveTarget { epoch } => {
                let _gate = self.live_control_gate.lock();
                let mut lifecycle = self.lifecycle.lock();
                let target = lifecycle
                    .as_mut()
                    .ok_or_else(|| TcpError::new("live target not configured"))?;
                NodeInventory::shutdown_live_target(&mut self.inventory.lock(), target, epoch)
                    .map(Response::LiveTargetStats)
            }
            Request::ReleaseLiveEpochPin { .. } => {
                unreachable!("release handled before health check")
            }
            Request::RetiredCheckpointPosition { .. } => {
                Err(TcpError::new("CheckpointPosition protocol step is retired"))
            }
            Request::FileInventoryPage {
                authority_generation,
                source_generation,
                after,
                limit,
            } => NodeInventory::file_inventory_page(
                &self.inventory,
                authority_generation,
                source_generation,
                after,
                limit,
            )
            .map(|reply| Response::FileInventoryPage(Box::new(reply))),
            Request::RelocationPage {
                authority_generation,
                source_generation,
                from,
                end,
                cut,
                limit,
            } => NodeInventory::relocation_page(
                &self.inventory,
                authority_generation,
                source_generation,
                from,
                end,
                cut,
                limit,
                limits,
            )
            .map(|page| Response::RelocationPage(Box::new(page))),
            Request::RetirementFiles {
                authority_epoch,
                epoch,
                after,
                limit,
            } => {
                // List the sealed stream outside the inventory lock: stream
                // requests overlap this page.
                let log = self
                    .inventory
                    .lock()
                    .retirement_log(authority_epoch, epoch)?;
                log.wal_file_page(after, limit)
                    .map(Response::RetirementFiles)
                    .map_err(TcpError::component)
            }
            Request::RetireWalFiles {
                authority_epoch,
                epoch,
                files,
                witness,
            } => {
                if epoch > authority_epoch {
                    return Err(TcpError::new("retirement of a future stream"));
                }
                if epoch == authority_epoch {
                    // The scheduler counts a retirement as active stream
                    // work. Fence, Seal and target shutdown wait for that work
                    // to finish. Do not block live read publication here: the
                    // coordinator has drained the victims, whose pins are
                    // rechecked in retire_active_files.
                    let witness = witness.ok_or_else(|| {
                        TcpError::new("serving stream retirement requires an Exact witness")
                    })?;
                    return NodeInventory::retire_active_files(
                        &self.inventory,
                        &self.lifecycle,
                        authority_epoch,
                        &files,
                        &witness,
                    )
                    .map(Response::Retired);
                }
                if witness.is_some() {
                    return Err(TcpError::new(
                        "older sealed stream retirement takes no Exact witness",
                    ));
                }
                self.settle_archive_revoker()?;
                let _gate = self.live_control_gate.lock();
                self.join_archive_stager();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                NodeInventory::invalidate_staged_archive(&mut inventory, &mut lifecycle)?;
                NodeInventory::retire_wal_files(
                    &mut inventory,
                    &mut lifecycle,
                    authority_epoch,
                    epoch,
                    &files,
                )
                .map(Response::Retired)
            }
            Request::Status { protocol, database } => Ok(Response::Status(StatusReply::Database(
                self.session_status(protocol, database, limits)?,
            ))),
            Request::Fence { epoch, starts, .. } => {
                #[cfg(test)]
                {
                    let before_fence = self.before_fence.lock().take();
                    if let Some(before_fence) = before_fence {
                        before_fence();
                    }
                }
                let _gate = self.live_control_gate.lock();
                // Lock order: live-control gate, lifecycle gate, inventory. The
                // fence releases the inventory across every revocation and sync.
                let mut lifecycle = self.lifecycle.lock();
                if self.closed.load(Ordering::Acquire) {
                    return Err(TcpError::new("database closed for drop"));
                }
                let mut status = if self.recoverable_live_failure.load(Ordering::Acquire) {
                    let mut status = NodeInventory::fence_recoverable_live(
                        &mut self.inventory.lock(),
                        &mut lifecycle,
                        epoch,
                        &starts,
                        _drain_log,
                    )?;
                    status.fence_prepare = Some(Box::new(
                        self.inventory
                            .lock()
                            .fence_prepare_report(&mut lifecycle, epoch)?,
                    ));
                    drop(lifecycle);
                    let _gate = self.poison_gate.lock();
                    if !self.recoverable_live_failure.swap(false, Ordering::AcqRel) {
                        return Err(TcpError::new(
                            "owner failed during live fence; restart required",
                        ));
                    }
                    self.poison_pending.store(false, Ordering::Release);
                    status
                } else {
                    let mut status = NodeInventory::fence(
                        &mut self.inventory.lock(),
                        &mut lifecycle,
                        epoch,
                        &starts,
                        false,
                        _drain_log,
                    )?;
                    status.fence_prepare = Some(Box::new(
                        self.inventory
                            .lock()
                            .fence_prepare_report(&mut lifecycle, epoch)?,
                    ));
                    status
                };
                // The epoch is active and installed: from here its coordinator
                // may renew. A new epoch starts with no holder and not lapsed.
                self.coordinator_lease.activate(epoch);
                status.max_frame_bytes = limits.max_frame_bytes;
                status.max_reads = limits.max_reads;
                status.recovery_page_batches = limits.recovery_page_batches;
                status.polling = limits.polling;
                Ok(Response::Status(StatusReply::Database(status)))
            }
            // The long-poll needs the control owner's progress hub.
            Request::DurableProgress { .. } => Err(TcpError::new(
                "durable progress poll bypassed the log control owner",
            )),
            // The revision wait needs the control owner's archive retirement hub.
            Request::WaitLiveArchiveRetirementStatus { .. } => Err(TcpError::new(
                "archive retirement status wait bypassed the control owner",
            )),
            Request::Seal { epoch } => {
                let _gate = self.live_control_gate.lock();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                let already_sealed = inventory.epoch_is_sealed(epoch);
                NodeInventory::seal_epoch(&mut inventory, &mut lifecycle, epoch, _drain_log)?;
                drop(inventory);
                drop(lifecycle);
                // A sealed epoch grants no lease; the watchdog parks.
                self.coordinator_lease.deactivate(epoch);
                // Stage the next epoch's archive shard after the reply so the
                // Seal latency is unchanged. An idempotent Seal retry must not
                // spawn a duplicate stager.
                if !already_sealed {
                    self.spawn_archive_stage(epoch + 1);
                }
                Ok(Response::Sealed)
            }
            Request::StatsDetailed => {
                let stats = self.inventory.lock().stats()?;
                Ok(Response::StatsDetailed {
                    groups: stats.appended_groups,
                    barriers: stats.persistence_barriers,
                    namespace_syncs: stats.namespace_syncs,
                    records: stats.registered_records,
                    metadata: stats.reference_metadata_bytes,
                })
            }
            Request::PartitionStats => {
                let partition = {
                    let inventory = self.inventory.lock();
                    let mut stats = inventory.stats()?;
                    stats.deferred_retirements = inventory.file_maintenance.deferred_retirements;
                    stats
                };
                Ok(Response::PartitionStats(Box::new(PartitionStatsReply {
                    partition,
                    control: self.control_stats(),
                })))
            }
            Request::Stats => {
                let stats = self.inventory.lock().stats()?;
                Ok(Response::Stats {
                    groups: stats.appended_groups,
                    barriers: stats.persistence_barriers,
                    records: stats.registered_records,
                    metadata: stats.reference_metadata_bytes,
                })
            }
            Request::ConnectionProfile { .. }
            | Request::OwnerTimelineArm { .. }
            | Request::OwnerTimelineFetch { .. } => Err(TcpError::new(
                "connection diagnostics require an authenticated session",
            )),
            #[cfg(not(all(target_os = "linux", feature = "test-utils")))]
            Request::ReadEvidence { .. } | Request::ProcessResources { .. } => {
                Err(TcpError::new(super::EVIDENCE_UNAVAILABLE))
            }
            #[cfg(all(target_os = "linux", feature = "test-utils"))]
            Request::ReadEvidence { epoch, evict } => {
                let inventory = self.inventory.lock();
                inventory.active(epoch)?;
                inventory
                    .read_evidence_for_benchmark(epoch, evict)
                    .map(Response::ReadEvidence)
            }
            #[cfg(all(target_os = "linux", feature = "test-utils"))]
            Request::ProcessResources { epoch } => self
                .inventory
                .lock()
                .process_resources_for_benchmark(epoch)
                .map(Response::ProcessResources),
            Request::InventoryPage(page) => self
                .inventory
                .lock()
                .inventory_page(&page, limits.max_frame_bytes)
                .map(Response::InventoryPage),
            Request::CheckTrimGeneration(check) => {
                let _gate = self.live_control_gate.lock();
                let _lifecycle = self.lifecycle.lock();
                let (result, _) = NodeInventory::trim_readiness(
                    &mut self.inventory.lock(),
                    check.authority_generation,
                    check.generation,
                )?;
                Ok(Response::CheckTrimGeneration(
                    super::generation_control::CheckTrimReply {
                        generation: check.generation,
                        result,
                    },
                ))
            }
            Request::TrimGeneration(trim) => {
                NodeInventory::trim_generation_online(
                    &self.inventory,
                    &self.lifecycle,
                    &self.live_control_gate,
                    trim.authority_generation,
                    trim.generation,
                )?;
                Ok(Response::TrimGeneration(
                    super::generation_control::TrimReply {
                        generation: trim.generation,
                    },
                ))
            }
            Request::ProvisionDatabase { .. } | Request::DropDatabase { .. } => {
                Err(TcpError::with_kind(
                    std::io::ErrorKind::InvalidInput,
                    "provision and drop require a host-scope session",
                ))
            }
            // The reactor answers a renewal and a session probe inline, ahead
            // of this queue, so an exclusive control or a flush barrier can
            // never delay the resume's handshake.
            Request::RenewCoordinatorLease { .. } => {
                Err(TcpError::new("lease renewal requires the session reactor"))
            }
            Request::SessionProbe { .. } => {
                Err(TcpError::new("session probe requires the session reactor"))
            }
        }
    }
}
