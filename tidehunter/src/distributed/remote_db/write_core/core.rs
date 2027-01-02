//! Shared write engine. Callers allocate/encode; owner workers hand durable
//! batches to the publication actor, which is the only writer of the
//! publication state. Checkpoint persistence owns no foreground lock.

use super::super::{
    AuthorityManifest, LocalDbError, LocalDbStats, ReadCache, ReadService, RecoveryStats,
    RemoteDatabaseConfig, StreamPosition, concurrent, failure_context, record_first_failure,
};
use super::confirmed_mark::ConfirmedMark;
use super::floor::{FloorWait, PublishedFloor};
use super::hooks::CoreHooks;
use super::publisher_actor::{ChargeToken, ColdWaiterGuard, PublisherHandle};
use super::range::RangeGate;
use super::sequencer::{Resolution, Sequencer, SlotData};
use crate::distributed::hybrid::location::MAX_LOCATIONS;
use crate::distributed::hybrid::position::{MAX_EPOCH, SEQUENCE_LIMIT};
use crate::distributed::hybrid::table::HybridTable;
use crate::distributed::remote_db::owner_sessions::OwnerConnections;
use crate::distributed::remote_db::pending_read::PositionHashBuilder;
use crate::distributed::restarted_limit;
use crate::distributed::sharded_counter::ShardedCounter;
use crate::key_shape::KeyShape;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, AtomicU8, Ordering},
};
use std::time::Duration;
use tidehunter_sync_core::wake::WaitAt;

pub(in crate::distributed::remote_db) struct PublisherState {
    pub positions: BTreeMap<(u32, u64), StreamPosition>,
    /// Adopted callback starts; they only rise.
    pub callback_starts: BTreeMap<(u32, u64), u64>,
    pub manifest: AuthorityManifest,
    pub retained_epochs: Vec<Vec<u64>>,
    /// Exclusive contiguous publication frontier, including an empty epoch 0.
    pub published_next: u64,
}

/// The engine's runtime counters.
///
/// They are diagnostics: no ownership, payload, admission or ordering decision
/// reads them, so every update is `Relaxed` and the put path never takes a lock
/// for them. The counters that every write records are sharded per thread, so
/// writers do not share a cache line. A snapshot sums the shards and loads the
/// counters individually, so it is weakly consistent.
pub(in crate::distributed::remote_db) struct CoreCounters {
    /// Batches with a version. A batch is one window, so every reported count
    /// of admitted batches or windows is this one.
    pub admitted_batches: ShardedCounter,
    pub published_batches: ShardedCounter,
    /// The open's recovery outcome; immutable after construction.
    recovery: RecoveryStats,
}

impl CoreCounters {
    fn new(recovery: RecoveryStats) -> Self {
        Self {
            admitted_batches: ShardedCounter::new(),
            published_batches: ShardedCounter::new(),
            recovery,
        }
    }

    pub(in crate::distributed::remote_db) fn recovery(&self) -> RecoveryStats {
        self.recovery.clone()
    }

    pub(in crate::distributed::remote_db) fn database(&self) -> LocalDbStats {
        LocalDbStats {
            admitted_batches: self.admitted_batches.load(Ordering::Relaxed),
            published_batches: self.published_batches.load(Ordering::Relaxed),
        }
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
    pub partition_indexes: HashMap<u32, usize, PositionHashBuilder>,
    pub reads: Arc<ReadService>,
    pub read_cache: Arc<ReadCache>,
    /// Stream bytes per owner, from its oldest unretired file, that the RDMA
    /// controller budget can serve.
    pub controller_window: u64,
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

/// Lock order for the final engine: fresh-range gate → owner order, then slot
/// data with neither held. Admission is never held with these locks. A
/// publication takes no caller allocation lock: it reads the range gate alone,
/// then releases it before it touches an index, owner or slot lock. Transport
/// I/O, encoding, index flush, checkpoint persistence and worker joins happen
/// after all foreground guards are dropped.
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
    /// frontiers.
    pub table: Arc<HybridTable>,
    pub partition_indexes: HashMap<u32, usize, PositionHashBuilder>,
    pub reads: Arc<ReadService>,
    pub read_cache: Arc<ReadCache>,
    /// The publication actor's owner side: receipt inboxes, the control
    /// channel and the thread handle. The actor thread owns the publisher
    /// state.
    pub(in crate::distributed::remote_db) publisher: PublisherHandle,
    /// The published watermark every caller tests before it parks. Stored with
    /// `Release` by the actor after it advanced the index cut, loaded with
    /// `Acquire` by a caller that asks whether its own batch is readable, so a
    /// covering value also makes the cut it named visible. It never regresses:
    /// only the actor advances it, and its value is monotone.
    pub(super) floor: Arc<PublishedFloor>,
    /// The fresh-`DropCells` publication barrier: owner of the deferred
    /// publication suffix and the atomic install of a range's sequence.
    pub(super) range: Arc<RangeGate>,
    /// Serialises owner-file retirement with the callback-start adoption of a
    /// relocation pass: the watermark is computed from the stored terms under
    /// this lock. It holds only the owner sessions of the retries of left files.
    pub(in crate::distributed::remote_db) retirement: Mutex<OwnerConnections>,
    pub stats: CoreCounters,
    /// Files below an adopted start that the last retirement left; while it is
    /// not zero, the snapshot cadence, close and open retire again. Starts at
    /// one: an earlier run may have left files. Relaxed: a count, the
    /// `retirement` lock orders the retirements.
    pub(crate) retirement_left: AtomicU64,
    /// A failed retry of left files was logged since the last relocation run
    /// started.
    pub(crate) retirement_warned: AtomicBool,
    /// Reasons already logged for a region store deferred because a wait for
    /// the owners ended first, one bit each. Relaxed: it only limits the log.
    pub(crate) store_deferrals_logged: AtomicU8,
    /// True while a relocation pass runs. The snapshot cadence thread reads it
    /// to turn off the byte trigger (native `Db::relocation_running`): the
    /// pass's own copies advance the owner tails. The flag only selects the
    /// cadence and orders no data; `Release` on set/clear pairs with the
    /// thread's `Acquire` load.
    pub(crate) relocation_running: AtomicBool,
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
    /// Stops new batches before an owner stream reaches its limits.
    pub room: super::stream_room::StreamRoom,
    pub admission: Arc<concurrent::Admission>,
    pub concurrent_failure: Arc<AtomicBool>,
    pub first_failure: Arc<OnceLock<super::super::FirstFailure>>,
    pub stopped: AtomicBool,
    /// The record of the confirmed versions a fail-stop leaves.
    confirmed: Arc<ConfirmedMark>,
    pub closing: AtomicBool,
    pub clients: Vec<super::super::ClientWorker>,
    /// Set when this epoch is tracked under durable-prefix recovery. Open
    /// attaches it after offline fencing-generation maintenance, before the
    /// handle is returned and before any write can be admitted.
    pub durable_cut: OnceLock<super::super::durable_cut::DurableCut>,
    pub live_pool: Option<Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>>,
    pub live_metrics: Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>>,
    pub test_hooks: CoreHooks,
    /// The armed hold of one write.
    #[cfg(feature = "test-utils")]
    pub(super) write_hold: super::write_hold::HoldSlot,
    pub(super) sequencer: Sequencer,
}

impl WriteCore {
    pub(in crate::distributed::remote_db) fn new(
        open: OpenState,
    ) -> Result<Arc<Self>, LocalDbError> {
        let admission = concurrent::Admission::for_open(&open);
        // Admitted batches and the granted extents, with their padding. What
        // is admitted is one budget, or one write larger than it, which fits a
        // fragment; writers look for room again after their grant.
        let room = super::stream_room::StreamRoom::new(
            open.clients.len(),
            open.config.storage.wal_file_bytes,
            (open.config.max_pending_bytes as u64 + open.config.storage.fragment_bytes)
                .saturating_mul(4),
            open.controller_window,
        );
        // The actor re-stores this on every advance; a reopen starts from the
        // recovered frontier (an empty epoch 0 before any publication).
        let published_next = open.publisher.published_next;
        let floor = Arc::new(PublishedFloor::new(published_next));
        // The deferred suffix is one entry per admitted sequence above the
        // range, so the sequencer window bounds it.
        let bounds = admission.bounds();
        let range = Arc::new(RangeGate::new(bounds.unfinished));
        let capacity = bounds.ring;
        // The state moves into the actor thread as soon as the core exists.
        let publisher_state = open.publisher;
        let publisher = PublisherHandle::new(
            &open.config,
            Arc::clone(&floor),
            Arc::clone(&range),
            publisher_state,
        );
        #[cfg(test)]
        let publisher = publisher.with_test_counters(open.live_metrics.as_ref());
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
            reads: open.reads,
            read_cache: open.read_cache,
            floor,
            range,
            retirement: Default::default(),
            stats: CoreCounters::new(open.recovery),
            admission,
            retirement_left: AtomicU64::new(1),
            retirement_warned: AtomicBool::new(false),
            store_deferrals_logged: AtomicU8::new(0),
            relocation_running: AtomicBool::new(false),
            retirement_missing_rows: AtomicU64::new(0),
            retirement_busy_replies: AtomicU64::new(0),
            room,
            concurrent_failure: open.concurrent_failure,
            first_failure: open.first_failure,
            stopped: AtomicBool::new(false),
            confirmed: Arc::default(),
            closing: AtomicBool::new(false),
            clients: open.clients,
            durable_cut: OnceLock::new(),
            live_pool: open.live_pool,
            live_metrics: open.live_metrics,
            test_hooks: CoreHooks::default(),
            #[cfg(feature = "test-utils")]
            write_hold: Default::default(),
            sequencer: Sequencer::with_next(capacity, published_next),
            publisher,
        });
        // The actor exists before open returns, so the first admitted write
        // already has its publisher and the offline maintenance below can use
        // the control path.
        core.publisher.spawn(&core)?;
        Ok(core)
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

    /// The largest share of a limit that this open or database used, in
    /// percent: the batch sequences and the stream bytes of this open, the
    /// fencing generations and location IDs of the database.
    pub(in crate::distributed::remote_db) fn limit_used_percent(&self) -> u64 {
        let sequences = self.sequencer.next() / (SEQUENCE_LIMIT / 100);
        let streams = self
            .clients
            .iter()
            .enumerate()
            // Relaxed: a gauge.
            .map(|(node, owner)| {
                self.room
                    .used_percent(node, owner.granted_end.load(Ordering::Relaxed))
            })
            .max()
            .unwrap_or(0);
        let generations = self.epoch * 100 / MAX_EPOCH;
        let locations = self.table.locations().len() as u64 * 100 / MAX_LOCATIONS as u64;
        sequences.max(streams).max(generations).max(locations)
    }

    pub(in crate::distributed::remote_db) fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        // SeqCst pairs a writer's draw and then this check with a fail-stop's
        // flag store and then its sweep's read of the next sequence: a sweep
        // that misses the draw is seen here. With Acquire both could miss.
        if self.concurrent_failure.load(Ordering::SeqCst)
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

    /// Wakes the owner's worker for a READY queue entry, without a channel
    /// message or a lock: the entry is the message, published with `SeqCst`
    /// before `OwnerQueue::ready` claims the place the worker waits at. The
    /// wake is an unpark for a thread park or an eventfd write for an I/O wait;
    /// both keep a wake that arrives before the wait.
    pub(super) fn wake_owner(&self, owner: usize, at: WaitAt) -> Result<(), LocalDbError> {
        let worker = self
            .clients
            .get(owner)
            .ok_or_else(|| LocalDbError::new("unknown write owner"))?;
        if worker.sender.stopped() {
            return Err(LocalDbError::new("TCP worker stopped"));
        }
        match at {
            WaitAt::Thread => {
                worker.sender.unpark_worker();
                Ok(())
            }
            WaitAt::Io => super::super::signal_worker_wake(&worker.worker_wake),
        }
    }

    /// How long a stop waits for harvesters, handoffs and the publication
    /// drain.
    pub(in crate::distributed::remote_db) fn stop_timeout(&self) -> std::time::Duration {
        self.test_hooks
            .stop_timeout()
            .unwrap_or(self.config.timeout)
    }

    pub(super) fn release_sequence(&self, sequence: u64) -> Result<(), LocalDbError> {
        let slots = self.sequencer.complete_release(sequence);
        self.admission.return_slots(slots).inspect_err(|error| {
            self.fail(LocalDbError::new(error.message()));
        })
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

    /// Holds the next write unconfirmed until the returned hold drops.
    #[cfg(feature = "test-utils")]
    pub(in crate::distributed::remote_db) fn hold_next_write(
        &self,
    ) -> super::write_hold::WriteHold {
        self.write_hold.arm()
    }

    /// Waits until every version drawn before this call is published, so that
    /// the next open keeps all of them, also after a crash of the coordinator.
    /// This relies on the versions of an owner's log rising with its offsets
    /// (`OwnerQueue` draws them under the owner's lock and the worker consumes
    /// them in that order): frames complete in any order, but every frame below
    /// a waited version holds only waited versions.
    /// Unlike [`Self::wait_published_before`] it parks only on the slots of
    /// the unpublished versions: it registers no waiter for the tracker, so
    /// writes do no extra work for it.
    pub(in crate::distributed::remote_db) fn wait_confirmed_prefix(
        &self,
    ) -> Result<(), LocalDbError> {
        self.wait_confirmed_below(self.sequencer.next())
            .map_err(|error| self.with_first_failure_version(error))
    }

    fn wait_confirmed_below(&self, next: u64) -> Result<(), LocalDbError> {
        self.ensure_healthy()?;
        let mut deadline = std::time::Instant::now() + self.outcome_timeout;
        let mut sequence = self.floor.value();
        loop {
            // Every version below `reuse_next` is published and retired.
            sequence = sequence.max(self.sequencer.reuse_next());
            if sequence >= next {
                break;
            }
            if self.sequencer.resolution(sequence) != Some(Resolution::Published) {
                let slot = self.sequencer.slot(sequence);
                // The outcome is set and `slot.done` notified under
                // `slot.data`, so no wakeup is lost.
                let mut data = slot.data.lock();
                // A slot that is not yet initialised still holds the outcome of
                // its earlier generation.
                let resolved = |data: &SlotData| match self.sequencer.generation(sequence) {
                    // Retired and reused.
                    Some(generation) if generation > sequence => true,
                    Some(generation) => generation == sequence && data.outcome.is_some(),
                    None => false,
                };
                while !resolved(&data) {
                    self.ensure_healthy()?;
                    if slot.done.wait_until(&mut data, deadline).timed_out() && !resolved(&data) {
                        // A paused process starts its limit again, as every
                        // outcome wait does.
                        deadline =
                            restarted_limit(deadline, self.outcome_timeout).ok_or_else(|| {
                                LocalDbError::with_kind(
                                    std::io::ErrorKind::TimedOut,
                                    "an earlier write was not confirmed before the deadline",
                                )
                            })?;
                    }
                }
            }
            sequence += 1;
        }
        // A failed earlier write stops the database.
        self.ensure_healthy()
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

    /// A publisher installs the outcome after it advanced what a drain reads,
    /// so after the published prefix covers `next` this also waits, per slot,
    /// until each generation below `next` has its outcome or has been reused.
    /// The outcome is installed before the publication tail (cache warm), which
    /// this does not wait for.
    fn wait_published_inner(&self, next: u64) -> Result<(), LocalDbError> {
        self.ensure_healthy()?;
        let deadline = std::time::Instant::now() + self.config.timeout;
        self.wait_floor_covers(next, deadline)?;
        // Live sequences span at most the ring capacity above reuse_next. An
        // outcome is set and slot.done notified under slot.data: the standard
        // predicate wait, no lost wakeup.
        // Allocation resets the outcome under slot.data before publishing a
        // new generation, so a matching generation never shows a stale outcome.
        for sequence in (self.sequencer.reuse_next()..next).take(self.sequencer.capacity()) {
            let slot = self.sequencer.slot(sequence);
            let mut data = slot.data.lock();
            loop {
                if self.sequencer.generation(sequence) != Some(sequence) || data.outcome.is_some() {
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
        if self.floor.covers(next) {
            return Ok(());
        }
        // The floor advances only on a tracker pass, and the pass wakes are
        // batched behind the cursor backlog. This wait is a cold consumer of
        // those passes: register as a waiter (harvesters then wake the tracker
        // on every publish until the guard drops), wake on entry, and re-wake
        // on each short park slice, so neither a wake whose pass ran before the
        // caller's own frame published nor a coalesced-away wake can strand
        // the wait. Covered callers return above and never reach this.
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        loop {
            let slice_end =
                deadline.min(std::time::Instant::now() + std::time::Duration::from_millis(50));
            let (outcome, _) = self.floor.wait_until(next, slice_end, || {
                self.concurrent_failure.load(Ordering::Acquire)
                    || self.reads.failed()
                    || self.stopped.load(Ordering::Acquire)
            });
            match outcome {
                FloorWait::Covered => return Ok(()),
                FloorWait::Woken => self.ensure_healthy()?,
                FloorWait::TimedOut => {
                    if std::time::Instant::now() < deadline {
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

    /// Queues `operation` on the control client of `owner`: a caller that asks
    /// every owner queues all requests before it receives the first reply.
    pub(in crate::distributed::remote_db) fn start_owner_control<T: Send + 'static>(
        &self,
        owner: usize,
        operation: impl FnOnce(
            &mut crate::distributed::tcp::Client,
        ) -> Result<T, crate::distributed::tcp::TcpError>
        + Send
        + 'static,
    ) -> Result<super::super::Pending<T>, LocalDbError> {
        self.clients
            .get(owner)
            .ok_or_else(|| LocalDbError::new("unknown checkpoint owner"))?
            .control_handle()
            .start_control(operation)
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
        // SeqCst, as `ensure_healthy` explains: a writer the sweep misses sees
        // this flag. It also fences all later reads and admissions before a
        // partial index mutation can escape the publication critical section.
        self.concurrent_failure.store(true, Ordering::SeqCst);
        self.reads.begin_poison();
    }

    /// `error` as it leaves the database. After a fail-stop it waits until the
    /// confirmed versions are recorded, so that an application that exits on
    /// its first error leaves them to the next open. The caller holds no slot
    /// lock.
    pub(in crate::distributed::remote_db) fn after_fail_stop(
        &self,
        error: LocalDbError,
    ) -> LocalDbError {
        // SeqCst, as `ensure_healthy`: after this load no publisher confirms a
        // further version, see `highest_confirmed`.
        let failed = self.concurrent_failure.load(Ordering::SeqCst) || self.reads.failed();
        if !failed || self.record_confirmed() {
            error
        } else {
            error.note("the versions confirmed before the failure are not recorded on disk")
        }
    }

    /// Records the highest confirmed version for the next open to compare with
    /// what it recovers, once. True when it is on disk; see
    /// [`ConfirmedMark::wait`]. The caller holds no slot lock.
    fn record_confirmed(&self) -> bool {
        if self.confirmed.unclaimed() {
            // Read before the claim. No sweep turns a slot unknown before a
            // claim, so the value of the caller that gets it saw none.
            let (version, above_unfinished) = self.highest_confirmed();
            if self.confirmed.claim() {
                if above_unfinished {
                    eprintln!(
                        "the database stopped with confirmed writes above unfinished ones: \
                         unless those are still written out, the next open is refused, since it \
                         would drop confirmed writes"
                    );
                }
                match version {
                    Some(version) => self.confirmed.write(
                        self.path.clone(),
                        version,
                        self.test_hooks.before_confirmed_mark(),
                    ),
                    None => self.confirmed.finish(true),
                }
            }
        }
        self.confirmed.wait()
    }

    /// The highest version this failed open confirmed, and whether an
    /// unfinished one lies below it. A publisher checks health under its slot
    /// lock before it publishes, so each lock taken here after the failure flag
    /// leaves no version to appear later.
    fn highest_confirmed(&self) -> (Option<crate::distributed::types::BatchVersion>, bool) {
        let next = self.sequencer.next();
        // Below the floor, read before any slot turns unknown, every version
        // was published.
        let floor = self.sequencer.reuse_next();
        let mut confirmed = floor.checked_sub(1);
        let mut unfinished = None;
        for sequence in (floor..next).take(self.sequencer.capacity()) {
            let _data = self.sequencer.slot(sequence).data.lock();
            match self.sequencer.resolution(sequence) {
                Some(Resolution::Published) => confirmed = Some(sequence),
                Some(_) => {
                    unfinished.get_or_insert(sequence);
                }
                None => {}
            }
        }
        let above_unfinished = unfinished
            .zip(confirmed)
            .is_some_and(|(unfinished, confirmed)| unfinished < confirmed);
        let version = confirmed.map(|sequence| crate::distributed::types::BatchVersion {
            epoch: self.epoch,
            sequence,
        });
        (version, above_unfinished)
    }

    /// Idempotent completion. It may run from the publication actor and from
    /// several harvesters at once. That is safe: this path takes only slot, admission and floor leaf
    /// paths, holds no owner or index lock, and each outcome is
    /// installed under the slot lock with its condition predicate (the
    /// resolution CAS and `outcome.is_none()`), so concurrent callers converge
    /// on one `Unknown` outcome and one recorded failure.
    pub(super) fn finish_failure(&self) {
        self.admission.close();
        self.reads.poison();
        // Before any outcome is installed, on every sweep: a caller that takes
        // one finds the record of the confirmed versions.
        self.record_confirmed();
        let next = self.sequencer.next();
        for sequence in (self.sequencer.reuse_next()..next).take(self.sequencer.capacity()) {
            let slot = self.sequencer.slot(sequence);
            let mut data = slot.data.lock();
            let Some(resolution) = self.sequencer.resolution(sequence) else {
                continue;
            };
            if matches!(
                resolution,
                Resolution::Allocated
                | Resolution::Ready
                | Resolution::Durable
                // A generation that won the claim but whose harvester then
                // failed must be sweepable, so it cannot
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
            }
            let charge = data.capture_terminal();
            slot.done.notify_all();
            drop(data);
            if let Some(charge) = charge {
                ChargeToken::new(self).add(charge);
            }
        }
        // Every floor shard is gated and notified, so a caller that registered
        // in the failure window cannot park: it re-checks its health under the
        // gate and returns the failure instead of waiting out its deadline.
        self.floor.fail();
        // Best effort: a worker whose channel is full or closed has work or is
        // gone.
        for worker in &self.clients {
            let _ = worker.sender.try_send(super::super::Command::QueueReady);
            let _ = super::super::signal_worker_wake(&worker.worker_wake);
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

#[cfg(test)]
mod test_access;
#[cfg(test)]
mod tests;
