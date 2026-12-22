//! Shared write engine. Callers allocate/encode; owner workers hand durable
//! batches to the publication actor, which is the only writer of the
//! publication state. Checkpoint persistence owns no foreground lock.

use super::super::{
    AuthorityManifest, AuthorityWriteStats, ControlHandle, LocalDbError, LocalDbStats,
    MutationVersion, ReadCache, ReadService, RecentReceipt, RecoveryStats, RemoteDatabaseConfig,
    ShutdownStats, StaticInventory, StreamPosition, WriteProfileSnapshot, WriteTimeline,
    concurrent, failure_context, record_first_failure,
};
use super::dependencies::DependencyRegistry;
use super::floor::{FloorWait, PublishedFloor};
use super::inflight::InFlight;
use super::publisher_actor::{ColdWaiterGuard, PublisherHandle};
use super::range::RangeGate;
use super::receipts::{ReceiptIndex, ReceiptWindow};
use super::sequencer::{Resolution, Sequencer};
use crate::distributed::hybrid::table::HybridTable;
use crate::distributed::nvmeof::live_metrics::LiveTimingStage;
use crate::key_shape::KeyShape;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, hash_map::RandomState};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
#[cfg(test)]
use std::sync::mpsc;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

/// Disjoint mutable references into the publication state. The actor builds one
/// per update; nothing outside the actor thread ever holds it, so no lock
/// guards these fields.
pub(in crate::distributed::remote_db) struct PublisherCheckpoint<'a> {
    pub positions: &'a mut BTreeMap<(u32, u64), StreamPosition>,
    pub latest: &'a mut Option<MutationVersion>,
    pub live_latest: &'a mut Option<MutationVersion>,
    pub checkpoint_tail_batches: &'a mut usize,
    pub checkpoint_tail_bytes: &'a mut usize,
}

pub(in crate::distributed::remote_db) struct PublisherState {
    /// The retry window: the last `WAL_REPLAY_WINDOW_BATCHES` published batches,
    /// oldest first. Filled at publication and replaced by a persisted window at
    /// open.
    pub recent: ReceiptWindow,
    pub positions: BTreeMap<(u32, u64), StreamPosition>,
    /// Adopted R1 callback starts; they only rise.
    pub callback_starts: BTreeMap<(u32, u64), u64>,
    pub latest: Option<MutationVersion>,
    pub live_latest: Option<MutationVersion>,
    pub manifest: AuthorityManifest,
    pub retained_epochs: Vec<Vec<u64>>,
    pub checkpoint_tail_batches: usize,
    pub checkpoint_tail_bytes: usize,
    /// Exclusive contiguous publication frontier, including an empty epoch 0.
    pub published_next: u64,
    pub upper: Option<MutationVersion>,
    pub dependents: HashMap<u64, Vec<u64>>,
    /// Every inserted batch whose sequence the contiguous prefix has not reached
    /// yet, keyed by sequence. RAM only, never checkpointed: the entry is
    /// consumed by the crossing that publishes it, so `positions`,
    /// `live_latest` and the checkpoint-tail counters can never name a batch
    /// above `published_next` (the design's I3). Bounded by the sequencer
    /// window: one entry per admitted, unresolved-below batch.
    pub pending_extents: BTreeMap<u64, PendingExtent>,
}

/// One batch inserted into the index but not yet crossed by the published
/// prefix: what the crossing still has to record.
#[derive(Clone, Copy)]
pub(in crate::distributed::remote_db) struct PendingExtent {
    pub address: crate::distributed::types::PhysicalValueAddress,
    /// Canonical encoded length, for `checkpoint_tail_bytes`.
    pub encoded_len: usize,
}

impl PublisherState {
    pub(in crate::distributed::remote_db) fn checkpoint_state(
        &mut self,
    ) -> PublisherCheckpoint<'_> {
        PublisherCheckpoint {
            positions: &mut self.positions,
            latest: &mut self.latest,
            live_latest: &mut self.live_latest,
            checkpoint_tail_batches: &mut self.checkpoint_tail_batches,
            checkpoint_tail_bytes: &mut self.checkpoint_tail_bytes,
        }
    }
}

/// The engine's runtime counters, one atomic word each.
///
/// They are diagnostics: no ownership, payload, admission or ordering decision
/// reads them, so every update is `Relaxed` and the put path never takes a lock
/// for them (the earlier `Mutex<CoreStats>` made each caller's ack serialize
/// against every other caller's). A snapshot loads the words individually and is
/// weakly consistent, which is the contract the mutex-protected struct already
/// had for concurrent readers.
pub(in crate::distributed::remote_db) struct CoreCounters {
    // LocalDbStats
    pub admitted_batches: AtomicU64,
    pub published_batches: AtomicU64,
    pub validation_ns: AtomicU64,
    pub storage_wait_ns: AtomicU64,
    // AuthorityWriteStats
    pub authority_windows: AtomicU64,
    pub authority_batches: AtomicU64,
    pub authority_prepare_ns: AtomicU64,
    pub authority_admit_ns: AtomicU64,
    // PipelineStats
    pub prepare_calls: AtomicU64,
    pub prepare_wall_ns: AtomicU64,
    pub prepare_task_ns: AtomicU64,
    pub concurrent_admitted: AtomicU64,
    // ShutdownStats
    pub shutdown_drain_ns: AtomicU64,
    pub shutdown_checkpoint_ns: AtomicU64,
    pub shutdown_join_ns: AtomicU64,
    pub shutdown_seal_ns: AtomicU64,
    /// The open's recovery outcome; immutable after construction.
    recovery: RecoveryStats,
}

impl CoreCounters {
    fn new(recovery: RecoveryStats) -> Self {
        Self {
            admitted_batches: AtomicU64::new(0),
            published_batches: AtomicU64::new(0),
            validation_ns: AtomicU64::new(0),
            storage_wait_ns: AtomicU64::new(0),
            authority_windows: AtomicU64::new(0),
            authority_batches: AtomicU64::new(0),
            authority_prepare_ns: AtomicU64::new(0),
            authority_admit_ns: AtomicU64::new(0),
            prepare_calls: AtomicU64::new(0),
            prepare_wall_ns: AtomicU64::new(0),
            prepare_task_ns: AtomicU64::new(0),
            concurrent_admitted: AtomicU64::new(0),
            shutdown_drain_ns: AtomicU64::new(0),
            shutdown_checkpoint_ns: AtomicU64::new(0),
            shutdown_join_ns: AtomicU64::new(0),
            shutdown_seal_ns: AtomicU64::new(0),
            recovery,
        }
    }

    pub(in crate::distributed::remote_db) fn recovery(&self) -> RecoveryStats {
        self.recovery
    }

    /// The stored `LocalDbStats` fields; the caller adds the read-side timers.
    pub(in crate::distributed::remote_db) fn database(&self) -> LocalDbStats {
        LocalDbStats {
            admitted_batches: self.admitted_batches.load(Ordering::Relaxed),
            published_batches: self.published_batches.load(Ordering::Relaxed),
            validation_ns: self.validation_ns.load(Ordering::Relaxed),
            storage_wait_ns: self.storage_wait_ns.load(Ordering::Relaxed),
            ..LocalDbStats::default()
        }
    }

    pub(in crate::distributed::remote_db) fn write(&self) -> AuthorityWriteStats {
        let database = self.database();
        AuthorityWriteStats {
            storage_wait_ns: database.storage_wait_ns,
            publication_ns: database.publication_ns,
            dispatch_ns: database.dispatch_ns,
            authority_prepare_ns: self.authority_prepare_ns.load(Ordering::Relaxed),
            authority_admit_ns: self.authority_admit_ns.load(Ordering::Relaxed),
            authority_windows: self.authority_windows.load(Ordering::Relaxed),
            authority_batches: self.authority_batches.load(Ordering::Relaxed),
            ..AuthorityWriteStats::default()
        }
    }

    pub(in crate::distributed::remote_db) fn pipeline(&self) -> super::super::PipelineStats {
        super::super::PipelineStats {
            prepare_calls: self.prepare_calls.load(Ordering::Relaxed),
            prepare_wall_ns: self.prepare_wall_ns.load(Ordering::Relaxed),
            prepare_task_ns: self.prepare_task_ns.load(Ordering::Relaxed),
            concurrent_admitted: self.concurrent_admitted.load(Ordering::Relaxed),
            ..super::super::PipelineStats::default()
        }
    }

    pub(in crate::distributed::remote_db) fn shutdown(&self) -> ShutdownStats {
        ShutdownStats {
            drain_ns: self.shutdown_drain_ns.load(Ordering::Relaxed),
            checkpoint_ns: self.shutdown_checkpoint_ns.load(Ordering::Relaxed),
            join_ns: self.shutdown_join_ns.load(Ordering::Relaxed),
            seal_ns: self.shutdown_seal_ns.load(Ordering::Relaxed),
        }
    }
}

/// Gated observation of one readable wait: the interval until this caller's own
/// batch published. The rest of the wait is an earlier unresolved prefix, the
/// head-of-line component a stalled frame turns into a wave of slow callers.
///
/// The observation is one acquire load of the sequence's resolution word at
/// entry and at each wake, so it adds no lock and no syscall to the wait, and it
/// exists only while the leased put stage gate is armed.
struct ReadableSplit {
    sequence: u64,
    started: std::time::Instant,
    /// Wait until own publication in nanoseconds; `None` until observed.
    own_ns: Option<u64>,
}

impl ReadableSplit {
    fn new(sequence: u64, started: std::time::Instant) -> Self {
        Self {
            sequence,
            started,
            own_ns: None,
        }
    }

    /// Observe the current resolution. The first observation of `Published`
    /// fixes the own-publication interval; later wakes leave it alone.
    fn observe(&mut self, sequencer: &Sequencer) {
        if self.own_ns.is_none()
            && sequencer.resolution(self.sequence) == Some(Resolution::Published)
        {
            self.own_ns = Some(super::super::elapsed(self.started));
        }
    }

    /// The own-publication interval for a wait of `total`. A wait that ended
    /// before the own batch published spent all of it on the own batch.
    fn own_ns(&self, total: u64) -> u64 {
        self.own_ns.unwrap_or(total)
    }
}

/// Recovered, validated ownership transferred once at the end of open.
pub(in crate::distributed::remote_db) struct OpenState {
    pub config: RemoteDatabaseConfig,
    pub shape: KeyShape,
    pub path: PathBuf,
    pub epoch: u64,
    /// The native index stack (LargeTable + IndexFlusher + index WAL) and its
    /// loader. Publication inserts version-carrying positions here.
    pub table: Arc<HybridTable>,
    pub partition_indexes: HashMap<u32, usize>,
    pub inventory: StaticInventory,
    pub reads: Arc<ReadService>,
    pub read_cache: Arc<ReadCache>,
    pub write_profile: Arc<Mutex<WriteProfileSnapshot>>,
    pub write_timeline: Arc<WriteTimeline>,
    pub clients: Vec<super::super::ClientWorker>,
    pub live_pool: Option<Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>>,
    pub live_metrics: Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>>,
    pub publisher: PublisherState,
    /// The open's recovery outcome. Immutable while the engine serves; the
    /// runtime counters start at zero and the recovered frontier is the floor.
    pub recovery: RecoveryStats,
    pub concurrent_failure: Arc<AtomicBool>,
    pub first_failure: Arc<OnceLock<super::super::FirstFailure>>,
}

/// Sends the keyspace and first reduced key, then waits for the resume signal.
#[cfg(test)]
type RelocationCopyPause = (
    mpsc::SyncSender<(crate::key_shape::KeySpace, Option<minibytes::Bytes>)>,
    mpsc::Receiver<()>,
);

#[cfg(test)]
#[derive(Default)]
pub(in crate::distributed::remote_db) struct TestHooks {
    pub after_grant: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
    pub before_preparation: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
    pub fail_prepared_operation: Option<[u8; 16]>,
    pub concurrent_progress: Option<mpsc::SyncSender<super::super::PipelineStats>>,
    /// Sent once by the first drain, or acknowledged write, that is about to
    /// wait for the published prefix.
    pub drain_wait_entered: Option<mpsc::SyncSender<()>>,
    pub panic_after_concurrent_admissions: Option<u64>,
    pub skip_shutdown_checkpoint: bool,
    pub before_publish: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
    /// Parks the publication actor at the top of its service loop: it sends
    /// once, then waits for the resume. Taken once, so the actor runs free
    /// afterwards.
    pub actor_pause: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
    /// Parks the publication actor after its wake and before it takes the
    /// publication guard: an already queued receipt then stays queued while a
    /// worker is paused between its two inline checks. Taken once.
    pub before_drain: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
    /// Parks an owner worker before its publication `try_lock`, so a test can
    /// enqueue a receipt in that window. Taken once.
    pub before_inline_lock: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
    pub before_release: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
    pub fail_publication: Option<u64>,
    /// Parallel publication: suppress the backlog wakes in `publish_sequence`
    /// so the tracker sleeps. The write path's ring-occupancy pre-wake and
    /// the cold-consumer wakes still fire — this proves slot reuse never
    /// deadlocks on a sleeping tracker.
    pub suppress_backlog_wakes: bool,
    /// Highest `(pops, published, stalled pops)` one publication pass reached. The work bound
    /// is expressed in dependency edges, so a test asserts pops stay inside it.
    #[cfg(test)]
    pub publication_pops: (usize, usize, usize),
    /// One-shot: the next caller's resolution deadline is already expired, so a
    /// held resolution times that caller out on an observed event instead of
    /// after a real delay.
    pub expire_next_write_deadline: bool,
    /// Replaces the configuration-derived bound of `await_copies_durable`.
    pub copy_durable_timeout: Option<std::time::Duration>,
    /// Sends the keyspace and first reduced key, then parks before re-point.
    pub relocation_copy_pause: Option<RelocationCopyPause>,
    /// Parks the shutdown snapshot: sends on the first, waits on the second.
    pub checkpoint_pause: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
    /// Fails the shutdown snapshot before it stores anything.
    pub checkpoint_interruption: Option<usize>,
    /// Fails a relocation pass after its covering store and its callback-start
    /// adoption, before any physical pruning: the crash boundary between the
    /// durable relocation capture and the owner-file retirement.
    pub relocation_prune_interruption: bool,
}

/// Lock order for the final engine: fresh-range gate → ascending key shards →
/// owner order, release all, then slot data. Admission is never held with these
/// locks. A publication pass takes the publication lock and no caller
/// allocation lock: it reads the range gate alone, then releases it before it
/// touches an index, owner or slot lock. The inline fast path takes the
/// publication lock after its `Client` mutex; no holder of the publication
/// lock takes a `Client`, owner-queue or flight lock. Transport I/O, encoding,
/// index flush, checkpoint persistence and worker joins happen after all
/// foreground guards are dropped.
pub(in crate::distributed::remote_db) struct WriteCore {
    pub config: RemoteDatabaseConfig,
    /// The caller's outcome, readable and retry deadline, fixed at open from
    /// [`RemoteDatabaseConfig::effective_outcome_timeout`]: a caller must not
    /// declare a write unknown while the live transport still owns it. No call
    /// recomputes it.
    pub outcome_timeout: Duration,
    pub shape: KeyShape,
    pub path: PathBuf,
    pub epoch: u64,
    /// Native index stack; publication inserts into it and the loader reads its
    /// frontiers. No Exact index writer exists any more.
    pub table: Arc<HybridTable>,
    pub partition_indexes: HashMap<u32, usize>,
    pub inventory: StaticInventory,
    pub reads: Arc<ReadService>,
    pub read_cache: Arc<ReadCache>,
    pub write_profile: Arc<Mutex<WriteProfileSnapshot>>,
    pub write_timeline: Arc<WriteTimeline>,
    /// The publication actor's owner side: receipt inboxes, the control
    /// channel and the thread handle. The publisher state lives behind one
    /// publication lock shared with the owner worker's inline fast path.
    pub(in crate::distributed::remote_db) publisher: PublisherHandle,
    /// The published watermark every caller tests before it parks. Stored with
    /// `Release` by the actor after it advanced the index cut, loaded with
    /// `Acquire` by a caller that asks whether its own batch is readable, so a
    /// covering value also makes the cut it named visible. It never regresses:
    /// every write is a publication pass under the publication lock and its
    /// value is monotone.
    pub(super) floor: Arc<PublishedFloor>,
    /// The fresh-`DropCells` publication barrier: owner of the deferred
    /// publication suffix and the atomic install of a range's sequence.
    pub(super) range: Arc<RangeGate>,
    /// Retirement gate and the relocation shadow witness kept between passes.
    /// Serialises retirement with the callback-start adoption of a relocation
    /// pass; the witness is never persisted (see `RetirementGate`).
    pub(crate) retirement: Mutex<super::super::dead_wal_files::RetirementGate>,
    /// Opt-in ordered R1 evidence stream; inert until enabled.
    pub(crate) r1_events: super::super::r1_events::R1EventSlot,
    pub stats: CoreCounters,
    pub read_resolve_ns: AtomicU64,
    /// Relocation passes that applied nothing because the durable cut did not
    /// cover their copies in time. Diagnostic only (a persistent value means an
    /// owner cannot sync): relaxed, nothing is ordered against it.
    pub(crate) copy_deferrals: AtomicU64,
    /// Retirement passes that refused every stream because a reader latch sat
    /// below the stored cut (`dead_wal_files::take_snapshot`). Diagnostic only:
    /// relaxed, nothing is ordered against it.
    pub(crate) retirement_latch_caps: AtomicU64,
    /// Retirement passes whose per-stream watermark a shadowed relocation
    /// re-point capped (`dead_wal_files::take_snapshot`, from the retained
    /// `RetirementGate` witness, not from one pass's copies). Diagnostic only:
    /// relaxed, nothing is ordered against it.
    pub(crate) retirement_pin_caps: AtomicU64,
    /// Stream watermarks lowered by that cap, summed over passes. Diagnostic
    /// only: relaxed, nothing is ordered against it.
    pub(crate) retirement_pin_streams: AtomicU64,
    /// Seeded start streams that a retirement pass found with no row in the
    /// region this process stored (`dead_wal_files::take_snapshot`), summed
    /// over passes. Every store names every retained generation, so a
    /// non-zero value is a broken invariant: the stream is skipped (nothing
    /// retires without a replay floor) and the state stays visible.
    /// Diagnostic only: relaxed, nothing is ordered against it.
    pub(crate) retirement_missing_rows: AtomicU64,
    /// Retirement requests an owner or the controller pool answered `Busy`
    /// (a pin on a victim file): one count per reply, summed over passes.
    /// Non-zero for long means a reader holds old files and a generation stays
    /// untrimmed. Diagnostic only: relaxed, nothing is ordered against it.
    pub(crate) retirement_busy_replies: AtomicU64,
    pub value_read_ns: AtomicU64,
    pub admission: Arc<concurrent::Admission>,
    pub concurrent_failure: Arc<AtomicBool>,
    pub first_failure: Arc<OnceLock<super::super::FirstFailure>>,
    pub stopped: AtomicBool,
    pub closing: AtomicBool,
    pub clients: Vec<super::super::ClientWorker>,
    /// Set when this epoch is tracked under durable-prefix recovery. Open
    /// attaches it after offline fencing-generation maintenance, before the
    /// handle is returned and before any write can be admitted.
    pub durable_cut: OnceLock<super::super::durable_cut::DurableCut>,
    pub live_pool: Option<Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>>,
    pub live_metrics: Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>>,
    /// Evidence counters for the publication actor and the readable wait,
    /// registered once on `live_metrics` so both the evidence JSON and the
    /// Prometheus forwarder carry them. Inert when no registry was given.
    pub(super) publication_counters:
        Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>>,
    #[cfg(test)]
    pub test_hooks: Mutex<TestHooks>,
    owner_controls: Vec<(u32, ControlHandle)>,
    pub(super) sequencer: Sequencer,
    pub(super) dependencies: DependencyRegistry,
    /// Operation id → the one generation that owns it between allocation and
    /// publication. Sharded; taken before the key shards.
    pub(super) in_flight: InFlight,
    /// The retry window's probe index, shared with `publisher.recent`. Read on
    /// the write hot path, so it never reaches the publication actor.
    pub(super) receipts: Arc<ReceiptIndex>,
}

impl WriteCore {
    pub(in crate::distributed::remote_db) fn new(
        open: OpenState,
    ) -> Result<Arc<Self>, LocalDbError> {
        let parallelism = crate::parallelism::available();
        let admission = concurrent::Admission::for_open(&open);
        let hash = RandomState::new();
        let in_flight = InFlight::new(parallelism, hash.clone());
        // The actor re-stores this on every advance; a reopen starts from the
        // recovered frontier (an empty epoch 0 before any publication).
        let published_next = open.publisher.published_next;
        let floor = Arc::new(PublishedFloor::new(published_next));
        // The deferred suffix is one entry per admitted sequence above the
        // range, so the sequencer window bounds it.
        let range = Arc::new(RangeGate::new(open.config.max_pending_batches));
        let capacity = open.config.max_pending_batches;
        let owner_controls = open
            .clients
            .iter()
            .zip(&open.config.endpoints)
            .map(|(worker, endpoint)| (endpoint.partition, worker.control_handle()))
            .collect();
        // Evidence-only registration; a refused producer leaves the counters
        // absent and never fails the open.
        let publication_counters = open
            .live_metrics
            .as_ref()
            .and_then(|metrics| metrics.register().ok());
        // The live-read fence is on the read path of the table, which exists
        // before these counters; attach them once, before the first write.
        if let Some(counters) = &publication_counters {
            open.table.attach_publication_counters(Arc::clone(counters));
        }
        // The state moves into the actor thread as soon as the core exists.
        let publisher_state = open.publisher;
        let publisher = PublisherHandle::new(
            open.clients.len(),
            &open.config,
            publication_counters.clone(),
            Arc::clone(&floor),
            Arc::clone(&range),
            &open.partition_indexes,
            publisher_state,
        );
        // The retry window's probe index: parallel publication probes the
        // window moved into the publisher, default mode the one in the state.
        let receipts = publisher.receipt_probe();
        // Fixed once: every caller deadline below reads this field.
        let outcome_timeout = open.config.effective_outcome_timeout();
        let core = Arc::new(Self {
            config: open.config,
            outcome_timeout,
            shape: open.shape,
            path: open.path,
            epoch: open.epoch,
            table: open.table,
            partition_indexes: open.partition_indexes,
            inventory: open.inventory,
            reads: open.reads,
            read_cache: open.read_cache,
            write_profile: open.write_profile,
            write_timeline: open.write_timeline,
            floor,
            range,
            retirement: Mutex::new(Default::default()),
            r1_events: Default::default(),
            stats: CoreCounters::new(open.recovery),
            admission,
            read_resolve_ns: AtomicU64::new(0),
            copy_deferrals: AtomicU64::new(0),
            retirement_latch_caps: AtomicU64::new(0),
            retirement_pin_caps: AtomicU64::new(0),
            retirement_pin_streams: AtomicU64::new(0),
            retirement_missing_rows: AtomicU64::new(0),
            retirement_busy_replies: AtomicU64::new(0),
            value_read_ns: AtomicU64::new(0),
            concurrent_failure: open.concurrent_failure,
            first_failure: open.first_failure,
            stopped: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            owner_controls,
            clients: open.clients,
            durable_cut: OnceLock::new(),
            live_pool: open.live_pool,
            live_metrics: open.live_metrics,
            publication_counters,
            #[cfg(test)]
            test_hooks: Mutex::new(TestHooks::default()),
            sequencer: Sequencer::new(capacity),
            dependencies: DependencyRegistry::new(parallelism, hash),
            in_flight,
            receipts,
            publisher,
        });
        // The actor exists before open returns, so the first admitted write
        // already has its publisher and the offline maintenance below can use
        // the control path.
        core.publisher.spawn(&core)?;
        // The leased put stage sample budget follows the write profile: an open
        // that arms the profile gets the stage split, and a zero limit leaves
        // every stage timer disarmed (one relaxed load per check, no clock).
        if let Some(metrics) = &core.live_metrics {
            metrics.arm_write_stages(core.config.write_profile_limit as u64);
        }
        Ok(core)
    }

    /// Binds each owner worker's wake channel to its publication budget. Called
    /// once when the completion route binds the core, after the workers have
    /// stored their thread tokens.
    pub(in crate::distributed::remote_db) fn bind_publication_wakes(&self) {
        for (owner, control) in &self.owner_controls {
            let Some(thread) = control.worker_thread() else {
                continue;
            };
            self.publisher
                .bind_worker_wake(*owner, thread, control.worker_wake_handle());
        }
    }

    pub(in crate::distributed::remote_db) fn ensure_writable(&self) -> Result<(), LocalDbError> {
        self.ensure_healthy()?;
        // Acquire pairs with shutdown's Release store under every owner order.
        if self.closing.load(Ordering::Acquire) {
            return Err(LocalDbError::new("write authority closed"));
        }
        Ok(())
    }

    pub(super) fn close_allocations(&self) -> Option<u64> {
        let owners: Vec<_> = self
            .clients
            .iter()
            .enumerate()
            .map(|(owner, worker)| (owner, worker.queue.as_ref()))
            .collect();
        let first = super::owner_queue::OwnerQueue::with_owners(&owners, |_| {
            // Every allocation holds at least one of these orders while
            // checking closing and fetch_add. It either allocated before this
            // store (and is included in next below), or sees closing after it.
            !self.closing.swap(true, Ordering::AcqRel)
        });
        if !first {
            return None;
        }
        self.admission.close();
        Some(self.sequencer.next())
    }

    pub(in crate::distributed::remote_db) fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        // Acquire observes the first fail-stop transition before control work.
        if self.concurrent_failure.load(Ordering::Acquire)
            || self.reads.failed()
            || self.stopped.load(Ordering::Acquire)
        {
            Err(LocalDbError::new(failure_context(
                &self.first_failure,
                "write core requires recovery",
            )))
        } else {
            Ok(())
        }
    }

    /// Returns whether the QueueReady hint was coalesced: `true` when the
    /// bounded command channel was full (the worker already has pending
    /// commands and rechecks its queue), `false` when a hint was sent.
    pub(super) fn wake_owner(&self, owner: usize) -> Result<bool, LocalDbError> {
        let handle = &self
            .owner_controls
            .get(owner)
            .ok_or_else(|| LocalDbError::new("unknown write owner"))?
            .1;
        let sender = handle
            .sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?;
        let coalesced = match sender.try_send(super::super::Command::QueueReady) {
            Ok(()) => false,
            Err(std::sync::mpsc::TrySendError::Full(_)) => true,
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                return Err(LocalDbError::new("TCP worker stopped"));
            }
        };
        handle.wake_worker()?;
        Ok(coalesced)
    }

    /// The published receipt of `operation`, when it is still in the retry
    /// window. A hit returns the original version and spends no owner byte; a
    /// miss allocates a fresh version and re-applies the write, which is the
    /// owner-accepted behaviour outside the window. One index shard, never the
    /// publication actor's control channel.
    pub(super) fn lookup_receipt(
        &self,
        operation: [u8; 16],
    ) -> Result<Option<RecentReceipt>, LocalDbError> {
        self.ensure_healthy()?;
        Ok(self.receipts.get(&operation))
    }

    /// Admitted-but-unpublished operation ids (test observation).
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn active_identities(&self) -> usize {
        self.in_flight.len()
    }

    /// Resident completed/in-flight write bookkeeping, excluding allocator
    /// overhead and the separately reported index. The retry window's size is
    /// published by the actor; the in-flight and key shards are locked one at a
    /// time.
    pub(in crate::distributed::remote_db) fn metadata_history_bytes(&self) -> usize {
        self.publisher.shared.resident_bytes()
            + self.in_flight.resident_bytes()
            + self.dependencies.resident_bytes()
    }

    /// Static upper bound of [`Self::metadata_history_bytes`] under the fixed
    /// WAL-replay retry window (`WAL_REPLAY_WINDOW_BATCHES` receipts), from
    /// configuration and entry sizes only. Live entries: the retry window is
    /// bounded by its cap; one in-flight entry exists per unresolved admitted
    /// generation, so at most `max_admitted_batches`; dependency keys belong to
    /// admitted batches. A std `HashMap` holding at most `n` live entries never
    /// keeps more than `4 * (n + 1) + 8` slots (it grows only when over half
    /// full, and the registry shrinks a shard above four slots per entry), so the
    /// shard sums add at most 12 slots per shard. A `VecDeque` at most doubles
    /// past its peak length or its initial capacity.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn metadata_history_bound(&self) -> usize {
        let admitted = self.config.max_admitted_batches;
        // Spilled key storage of one batch is below its encoded size; a
        // spilled buffer at most doubles past its length.
        let dependencies =
            (4 * admitted * self.config.storage.batch_limits.max_operations as usize
                + 12 * self.dependencies.shard_count())
                * DependencyRegistry::entry_bytes()
                + 2 * admitted * self.config.storage.batch_limits.max_encoded_bytes;
        let in_flight =
            (4 * admitted + 12 * self.in_flight.shard_count()) * InFlight::entry_bytes();
        ReceiptWindow::resident_bound() + in_flight + dependencies
    }

    /// Metrics variant: contention on an in-flight shard or on any key shard
    /// makes the value unavailable; sampling never blocks a writer.
    pub(in crate::distributed::remote_db) fn try_metadata_history_bytes(&self) -> Option<usize> {
        Some(
            self.publisher.shared.resident_bytes()
                + self.in_flight.try_resident_bytes()?
                + self.dependencies.try_resident_bytes()?,
        )
    }

    pub(super) fn release_sequence(&self, sequence: u64) -> Result<(), LocalDbError> {
        let slots = self.sequencer.complete_release(sequence);
        self.admission.return_slots(slots).inspect_err(|error| {
            self.fail(LocalDbError::new(error.message()));
        })
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn next_sequence(&self) -> u64 {
        self.sequencer.next()
    }

    /// A failed wait carries the uncertain version named by the first causal
    /// failure record, which is written before any failure flag is stored.
    pub(in crate::distributed::remote_db) fn wait_published_before(
        &self,
        next: u64,
    ) -> Result<(), LocalDbError> {
        self.wait_published_inner(next)
            .map_err(|error| self.with_first_failure_version(error))
    }

    /// Names the first causal failure's uncertain version on `error` unless
    /// it already names one. Every fail-stop error a waiter can observe
    /// (early health check or wait) must carry it.
    pub(super) fn with_first_failure_version(&self, mut error: LocalDbError) -> LocalDbError {
        if error.uncertain_version.is_none() {
            error.uncertain_version = self
                .first_failure
                .get()
                .and_then(super::super::FirstFailure::version);
        }
        error
    }

    /// The old authority filled the post-publish read cache and installed the
    /// outcome before any drain could return. Workers do that after dropping
    /// writer → publisher, so after the published prefix covers `next` this
    /// also waits, per slot, until each generation below `next` has its
    /// outcome (installed after its read-cache fill) or has been reused.
    fn wait_published_inner(&self, next: u64) -> Result<(), LocalDbError> {
        self.ensure_healthy()?;
        let deadline = std::time::Instant::now() + self.config.timeout;
        self.wait_floor_covers(next, deadline)?;
        // Live sequences span at most the ring capacity above reuse_next. The
        // resolver sets the outcome under slot.data and finalize_slot notifies
        // slot.done under it: the standard predicate wait, no lost wakeup.
        // Allocation resets the outcome under slot.data before publishing a
        // new generation, so a matching generation never shows a stale outcome.
        for sequence in (self.sequencer.reuse_next()..next).take(self.sequencer.capacity()) {
            let slot = self.sequencer.slot(sequence);
            let mut data = slot.data.lock_parking();
            loop {
                let current = self
                    .sequencer
                    .generation(sequence)
                    .is_some_and(|generation| generation == sequence);
                if !current || data.outcome.is_some() {
                    break;
                }
                self.ensure_healthy()?;
                if slot.done.wait_until(&mut data, deadline).timed_out()
                    && self.sequencer.generation(sequence) == Some(sequence)
                    && data.outcome.is_none()
                {
                    return Err(LocalDbError::new("published prefix wait deadline expired"));
                }
            }
        }
        self.ensure_healthy()
    }

    /// Waits until the published contiguous prefix covers every sequence below
    /// `next`. The actor sets the table's publication cut before it stores the
    /// watermark, so a read at `table.current()` sees every batch below `next`
    /// once this returns. A caller the floor already covers reads one atomic and
    /// takes no lock; otherwise it parks on one floor shard, holds no other lock
    /// and is woken by the crossing or by a failure.
    fn wait_floor_covers(
        &self,
        next: u64,
        deadline: std::time::Instant,
    ) -> Result<(), LocalDbError> {
        self.wait_floor_covers_observed(next, deadline, None)
    }

    /// [`Self::wait_floor_covers`] with an optional sampled observation of when
    /// the caller's own batch published. The observation is one acquire load of
    /// the sequencer word at entry and at each wake, so a gate that is not armed
    /// costs nothing here.
    fn wait_floor_covers_observed(
        &self,
        next: u64,
        deadline: std::time::Instant,
        mut own: Option<&mut ReadableSplit>,
    ) -> Result<(), LocalDbError> {
        // Fast path for a caller whose batch already published (the common case
        // for an acknowledged write: the owner worker publishes, then this
        // caller asks). The actor stored the watermark with `Release` after it
        // advanced the index cut, so an `Acquire` load that covers `next` is
        // exactly the readable contract and costs no lock. A caller that is not
        // covered parks on its shard, whose under-gate re-check makes the load
        // above unable to lose a wake-up.
        if let Some(own) = own.as_deref_mut() {
            own.observe(&self.sequencer);
        }
        if self.floor.covers(next) {
            return Ok(());
        }
        // Parallel publication: the floor advances only on a tracker pass,
        // and the pass wakes are batched behind the cursor backlog. This
        // readable/global_prefix wait is a cold consumer of those passes:
        // register as a waiter (harvesters then wake the tracker on every
        // publish until the guard drops), wake on entry, and re-wake on
        // each short park slice, so neither a wake whose pass ran before the
        // caller's own frame published nor a coalesced-away wake can strand
        // the wait. Covered callers return above and never reach this.
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        loop {
            let started = std::time::Instant::now();
            let slice_end = if self.config.parallel_publication {
                deadline.min(started + std::time::Duration::from_millis(50))
            } else {
                deadline
            };
            let (outcome, parked) = self.floor.wait_until(next, slice_end, || {
                self.concurrent_failure.load(Ordering::Acquire)
                    || self.reads.failed()
                    || self.stopped.load(Ordering::Acquire)
            });
            if let Some(counters) = &self.publication_counters {
                // Exactly this invocation's park: a park woken with the value
                // covered is the normal case, and a shared counter would let
                // overlapping waiters charge each other's parks twice.
                counters.record_floor_wait(super::super::elapsed(started), u64::from(parked));
            }
            match outcome {
                FloorWait::Covered => return Ok(()),
                FloorWait::Woken => {
                    if let Some(own) = own.as_deref_mut() {
                        own.observe(&self.sequencer);
                    }
                    self.ensure_healthy()?;
                }
                FloorWait::TimedOut => {
                    // The deadline can pass after the own publication but before
                    // a prefix advance: keep the last observation so the split
                    // still names the interval that consumed the wait.
                    if let Some(own) = own.as_deref_mut() {
                        own.observe(&self.sequencer);
                    }
                    if self.config.parallel_publication && std::time::Instant::now() < deadline {
                        // A slice ended, not the deadline: re-wake the tracker
                        // and keep waiting; the guard's registration keeps
                        // harvesters waking it on every publish meanwhile.
                        self.publisher.wake();
                        continue;
                    }
                    return Err(LocalDbError::new("published prefix wait deadline expired"));
                }
            }
        }
    }

    /// Returns `version` once a read can see it. Reads resolve at the published
    /// prefix (paper 3.2; PARITY.md "Read visibility past an unresolved
    /// prefix"), and a batch can publish beyond an unresolved earlier one, so
    /// an acknowledged write waits here for the prefix to cover it: Ok means
    /// readable, as in native, where the index insert precedes the return.
    ///
    /// The caller holds no slot, credit or lock here, and the earlier batches
    /// resolve through the owners and the publisher, never through this caller,
    /// so the wait has no cycle. The publisher crosses an aborted earlier slot.
    /// When the prefix can never advance (fail-stop, fence, shutdown) or the
    /// deadline passes, the error names `version` as uncertain: the batch is
    /// durable at its owner and recovery replays it.
    pub(super) fn wait_readable(
        &self,
        version: crate::distributed::types::BatchVersion,
        deadline: std::time::Instant,
        staged: Option<&crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>,
    ) -> Result<crate::distributed::types::BatchVersion, LocalDbError> {
        if version.epoch != self.epoch {
            return Ok(version);
        }
        if self.config.visibility.is_native() {
            // `native` visibility: the slot outcome is installed by
            // `finalize_published`, after the batch's index insert, so the
            // caller's own batch is already readable and no floor wait belongs
            // on the acknowledgement. A live read resolves at the unbounded
            // all-epoch cut behind the batch fence, so an earlier
            // unresolved batch on another owner delays nobody. The drain, a
            // held checkpoint, the durable cut and recovery still wait for the
            // global floor.
            if let Some(counters) = &self.publication_counters {
                counters.record_native_ack_wait_avoided();
            }
            return self
                .ensure_healthy()
                .map(|()| version)
                .map_err(|error| LocalDbError::unknown(version, error));
        }
        #[cfg(test)]
        if !self.floor.covers(version.sequence + 1) {
            // The same signal a drain sends before it waits for the prefix.
            // Read from the lock-free floor so the observation costs the caller
            // no lock.
            let entered = self.test_hooks.lock().drain_wait_entered.take();
            if let Some(entered) = entered {
                let _ = entered.try_send(());
            }
        }
        let started = std::time::Instant::now();
        // The handle was resolved at write entry, so the split belongs to the
        // same sampled put as the stage timers: no second gate read and no
        // clock when the put was not sampled.
        let mut split = staged.map(|_| ReadableSplit::new(version.sequence, started));
        let result =
            self.wait_floor_covers_observed(version.sequence + 1, deadline, split.as_mut());
        let waited = super::super::elapsed(started);
        if let Some(counters) = &self.publication_counters {
            counters.record_wait_readable(waited);
        }
        if let (Some(counters), Some(split)) = (staged, split) {
            let own = split.own_ns(waited);
            counters.record_timing(LiveTimingStage::LeasedPutReadableOwn, own, 1);
            counters.record_timing(
                LiveTimingStage::LeasedPutReadablePrefix,
                waited.saturating_sub(own),
                1,
            );
        }
        result
            .map(|()| version)
            .map_err(|error| LocalDbError::unknown(version, error))
    }

    pub(in crate::distributed::remote_db) fn control_owner<T: Send + 'static>(
        &self,
        owner: usize,
        operation: impl FnOnce(
            &mut crate::distributed::tcp::Client,
        ) -> Result<T, crate::distributed::tcp::TcpError>
        + Send
        + 'static,
    ) -> Result<T, LocalDbError> {
        self.owner_controls
            .get(owner)
            .ok_or_else(|| LocalDbError::new("unknown checkpoint owner"))?
            .1
            .control(operation)
    }

    /// Called before dropping publisher and slot guards on a publication failure.
    /// Only the causal cell and atomic serving gates change here; notification
    /// locks, Admission and owner.order belong to finish_failure instead.
    pub(in crate::distributed::remote_db) fn begin_failure(&self, cause: &LocalDbError) {
        record_first_failure(
            &self.first_failure,
            None,
            cause.uncertain_version,
            "write_core",
            cause,
        );
        // Release fences all later reads/admissions before a partial native
        // index mutation can escape the publication critical section. SeqCst
        // pairs with a worker parked on receipt room: its closed predicate
        // loads this flag with SeqCst, and the wake below closes the handshake.
        self.concurrent_failure.store(true, Ordering::SeqCst);
        self.publisher.wake_room_waiters();
        self.reads.begin_poison();
    }

    /// Idempotent completion. It may run under the publication guard (a failing
    /// pass, and the actor's `fail_requested` sweep between passes) and, on an
    /// inline pass, under that worker's `Client` mutex as well. That is safe:
    /// this path takes only slot, admission and floor leaf paths, holds no
    /// identity/key/owner/index lock, and every call except the post-exit local
    /// fallback is serialized by the publication guard. Each outcome is
    /// installed under its own condition predicate.
    pub(super) fn finish_failure(&self) {
        self.admission.close();
        self.reads.poison();
        let next = self.sequencer.next();
        for sequence in (self.sequencer.reuse_next()..next).take(self.sequencer.capacity()) {
            let slot = self.sequencer.slot(sequence);
            let mut data = slot.data.lock();
            let Some(resolution) = self.sequencer.resolution(sequence) else {
                continue;
            };
            if resolution == Resolution::Aborted {
                continue;
            }
            if matches!(
                resolution,
                Resolution::Allocated
                | Resolution::Ready
                | Resolution::Durable
                // Parallel publication: a generation that won the claim but
                // whose harvester then failed must be sweepable, so it cannot
                // stay Inserting and block the tracker cursor and slot reuse.
                // A live mid-insert harvester races this CAS; the winner and
                // the outcome `is_none` guard decide, and both paths end
                // unknown. The record below is a no-op once the first failure
                // is already set.
                | Resolution::Inserting
            ) && let Err(error) =
                self.sequencer
                    .transition(sequence, resolution, Resolution::Unknown)
            {
                record_first_failure(&self.first_failure, None, None, "failure_slot", &error);
            }
            if data.outcome.is_none() {
                data.outcome = Some(Err(LocalDbError::unknown(
                    crate::distributed::types::BatchVersion {
                        epoch: self.epoch,
                        sequence,
                    },
                    failure_context(&self.first_failure, "write outcome requires recovery"),
                )));
                slot.mark_outcome_installed();
                debug_assert!(
                    data.outcome.as_ref().is_some_and(|outcome| outcome
                        .as_ref()
                        .is_err_and(|error| error.uncertain_version.is_some())),
                    "a fail-stop outcome must carry the uncertain version",
                );
            }
            slot.done.notify_all();
        }
        // Every floor shard is gated and notified, so a caller that registered
        // in the failure window cannot park: it re-checks its health under the
        // gate and returns the failure instead of waiting out its deadline.
        self.floor.fail();
        for (_, owner) in &self.owner_controls {
            if let Some(sender) = owner.sender.upgrade() {
                let _ = sender.try_send(super::super::Command::QueueReady);
                let _ = owner.wake_worker();
            }
        }
    }

    /// The receipt of a live generation (DURABLE or PUBLISHED). None before
    /// its owner receipt arrives, or after its slot has been reused.
    pub(in crate::distributed::remote_db) fn durable_receipt(
        &self,
        sequence: u64,
    ) -> Option<super::super::DurableBatch> {
        let data = self.sequencer.slot(sequence).data.lock();
        if self.sequencer.generation(sequence) == Some(sequence) {
            data.receipt
        } else {
            None
        }
    }
}

/// Exact test observations of the shared write state. Each helper takes at
/// most one lock at a time and never holds it across another call.
#[cfg(test)]
impl WriteCore {
    /// True when this epoch's version is published in its live slot, or has
    /// left the ring below the published floor (aborts are not distinguished
    /// after reuse; tests that abort inspect the slot before reuse).
    pub(in crate::distributed::remote_db) fn is_published(
        &self,
        version: crate::distributed::types::BatchVersion,
    ) -> bool {
        if version.epoch != self.epoch {
            return false;
        }
        if self.sequencer.generation(version.sequence) == Some(version.sequence) {
            return self.sequencer.resolution(version.sequence) == Some(Resolution::Published);
        }
        version.sequence < self.sequencer.reuse_next() && version.sequence < self.floor.value()
    }

    /// The actor's authoritative frontier. Tests compare it with
    /// [`Self::published_floor`] to prove the two never diverge.
    pub(in crate::distributed::remote_db) fn published_next(&self) -> u64 {
        match self
            .publisher
            .request(|reply| super::publisher_actor::ControlMsg::PublishedNext { reply })
        {
            Ok(next) => next,
            // A stopped actor: the floor is the frozen truth.
            Err(_) => self.floor.value(),
        }
    }

    /// The watermark a covered caller reads. Tests compare it with the
    /// authoritative value after publication settled, which is the only time a
    /// difference could matter.
    pub(in crate::distributed::remote_db) fn published_floor(&self) -> u64 {
        self.floor.value()
    }

    /// Runs `apply` on the actor's state and returns its result. Unknown to the
    /// put path: only tests inspect published state this way.
    pub(in crate::distributed::remote_db) fn with_publisher<T: Send + 'static>(
        &self,
        apply: impl FnOnce(&mut PublisherState) -> T + Send + 'static,
    ) -> Result<T, LocalDbError> {
        let slot = std::sync::Arc::new(Mutex::new(None));
        let writer = std::sync::Arc::clone(&slot);
        self.publisher
            .request(|reply| super::publisher_actor::ControlMsg::Inspect {
                apply: Box::new(move |state| {
                    *writer.lock() = Some(apply(state));
                }),
                reply,
            })?;
        slot.lock()
            .take()
            .ok_or_else(|| LocalDbError::new("publication inspection returned no value"))
    }

    /// Allocated generations whose slot has not yet returned to the ring.
    pub(in crate::distributed::remote_db) fn retained_slots(&self) -> u64 {
        self.sequencer.next() - self.sequencer.reuse_next()
    }

    pub(in crate::distributed::remote_db) fn pending_dependencies(&self) -> usize {
        self.dependencies.len()
    }

    /// Total bucket capacity across every key shard.
    pub(in crate::distributed::remote_db) fn dependency_capacity(&self) -> usize {
        self.dependencies.capacity()
    }

    /// Retained generations that are neither PUBLISHED nor ABORTED.
    pub(in crate::distributed::remote_db) fn unresolved_slots(&self) -> usize {
        (self.sequencer.reuse_next()..self.sequencer.next())
            .filter(|&sequence| !self.sequencer.resolved(sequence))
            .count()
    }

    /// Canonical encoded length of a READY or DURABLE generation whose
    /// publication payload has not yet been consumed by the publisher.
    /// Parallel publication consumes `publication` at the claim and carries
    /// the length in the slot's `pending` extent until the tracker's
    /// crossing consumes it, so both holders answer here.
    pub(in crate::distributed::remote_db) fn pending_encoded_len(
        &self,
        sequence: u64,
    ) -> Option<usize> {
        let data = self.sequencer.slot(sequence).data.lock();
        if self.sequencer.generation(sequence) != Some(sequence) {
            return None;
        }
        data.publication
            .as_ref()
            .map(|publication| publication.batch.encoded().len())
            .or_else(|| data.pending.as_ref().map(|pending| pending.encoded_len))
    }

    /// Highest pop, publication and stall counts one publication pass
    /// reached, so a test can check the dependency-edge stall bound instead of
    /// inferring it.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn note_publication_pops(
        &self,
        pops: usize,
        published: usize,
        stalled: usize,
    ) {
        let mut hooks = self.test_hooks.lock();
        hooks.publication_pops.0 = hooks.publication_pops.0.max(pops);
        hooks.publication_pops.1 = hooks.publication_pops.1.max(published);
        hooks.publication_pops.2 = hooks.publication_pops.2.max(stalled);
    }

    /// Recorded pop, publication and stall high-water marks (see
    /// [`Self::note_publication_pops`]).
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn publication_pops(&self) -> (usize, usize, usize) {
        self.test_hooks.lock().publication_pops
    }

    /// True once the owner worker has fully processed this generation under
    /// writer→publisher: PUBLISHED or ABORTED, or DURABLE and parked behind an
    /// unresolved predecessor. The actor answers one control request, which is
    /// ordered after the view install of the pass it reports. Parallel
    /// publication parks dependents on their predecessor's slot, so the
    /// parked check reads those lists instead (each predecessor guard is a
    /// leaf lock, taken one at a time).
    pub(in crate::distributed::remote_db) fn publication_settled(&self, sequence: u64) -> bool {
        if self.sequencer.resolved(sequence) {
            return true;
        }
        if self.sequencer.resolution(sequence) != Some(Resolution::Durable) {
            return false;
        }
        if self.config.parallel_publication {
            let predecessors = self
                .sequencer
                .slot(sequence)
                .data
                .lock()
                .predecessors
                .to_vec();
            return predecessors.iter().any(|&predecessor| {
                !self.sequencer.resolved(predecessor)
                    && self
                        .sequencer
                        .slot(predecessor)
                        .data
                        .lock()
                        .dependents
                        .contains(&sequence)
            });
        }
        self.with_publisher(move |state| {
            state
                .dependents
                .values()
                .any(|dependents| dependents.contains(&sequence))
        })
        .unwrap_or(false)
    }

    /// The dependents registered on `sequence`, or `None` when it has none.
    /// Default publication keeps them in `PublisherState.dependents`;
    /// parallel publication parks dependents on their predecessor's slot, so
    /// the state map stays empty and the slot list is the source of truth.
    pub(in crate::distributed::remote_db) fn dependents_of(
        &self,
        sequence: u64,
    ) -> Option<Vec<u64>> {
        if self.config.parallel_publication {
            let dependents = self.sequencer.slot(sequence).data.lock().dependents.clone();
            if dependents.is_empty() {
                None
            } else {
                Some(dependents)
            }
        } else {
            self.with_publisher(move |state| state.dependents.get(&sequence).cloned())
                .unwrap_or_default()
        }
    }

    /// Wait until every allocated generation has returned its slot and every
    /// per-window and per-publication Admission charge has been released.
    /// Publication finalization runs after the published floor is notified, so
    /// a drain alone does not order these releases.
    pub(in crate::distributed::remote_db) fn wait_settled(&self) -> Result<(), LocalDbError> {
        // Parallel publication: the slot credits settle only through the
        // tracker's cursor crossings, and the pass wakes are batched behind
        // the cursor backlog. A settle wait is a cold consumer of those
        // credits: register as a waiter (harvesters wake the tracker on
        // every publish until the guard drops), wake on entry, and re-wake
        // on each short park slice, so a single wake can never strand the
        // wait. Default mode keeps one full-deadline wait.
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        let deadline = std::time::Instant::now() + self.config.timeout;
        loop {
            let slice_end = if self.config.parallel_publication {
                deadline.min(std::time::Instant::now() + std::time::Duration::from_millis(50))
            } else {
                deadline
            };
            let settled = self.admission.wait_charges(slice_end, |charges| {
                self.sequencer.reuse_next() == self.sequencer.next()
                    && charges.requests == 0
                    && charges.bytes == 0
                    && charges.slots == 0
                    && charges.partition_batches == 0
                    && charges.partition_records == 0
            });
            if settled {
                return Ok(());
            }
            if !self.config.parallel_publication || std::time::Instant::now() >= deadline {
                return Err(LocalDbError::new(
                    "write core did not settle before deadline",
                ));
            }
            self.publisher.wake();
        }
    }
}

#[cfg(test)]
mod tests;
