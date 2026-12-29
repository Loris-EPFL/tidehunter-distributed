//! The state one database's control handlers share, its poison funnels and its
//! status answers.

use super::*;

/// Highest request kind code plus one, so every recorded close has a slot.
pub(in crate::distributed::tcp) const DEADLINE_CLOSE_KINDS: usize = 64;

pub(in crate::distributed::tcp) struct ControlContext {
    pub(in crate::distributed::tcp) partition: PartitionConfig,
    pub(in crate::distributed::tcp) inventory: Arc<Mutex<NodeInventory>>,
    /// Node lifecycle gate (see `inventory::LifecycleGate`): taken before
    /// `inventory`, held across lifecycle and live target syncs.
    pub(in crate::distributed::tcp) lifecycle: inventory::LifecycleGate,
    pub(in crate::distributed::tcp) readers: Arc<parking_lot::RwLock<inventory::ReaderAuthority>>,
    /// The active stream as the inventory publishes it; see [`Self::active_log`].
    pub(in crate::distributed::tcp) active: inventory::ActiveStream,
    /// A lifecycle drop sets this under the live-control and lifecycle gates.
    /// Session sweeps acquire it; a queued fence rechecks under those gates.
    pub(in crate::distributed::tcp) closed: AtomicBool,
    pub(in crate::distributed::tcp) terminal: Arc<AtomicBool>,
    pub(in crate::distributed::tcp) poison_pending: Arc<AtomicBool>,
    /// Sticky for this owner incarnation: set by both poison funnels, never cleared,
    /// not even by a successful live recovery fence. Shared with the inventory, which
    /// reports `NodeStatus::recovery_clean = false` once it is set.
    pub(in crate::distributed::tcp) persistence_failed: Arc<AtomicBool>,
    pub(in crate::distributed::tcp) recoverable_live_failure: AtomicBool,
    pub(in crate::distributed::tcp) poison_gate: Mutex<()>,
    /// Data-free live-control gate. Lock order: this gate, then the lifecycle
    /// gate, then the inventory, then `readers`. Fence, seal, generation trim,
    /// older-stream retirement, live read publication, live pin release and
    /// target shutdown take it first. The scheduler orders every file
    /// retirement against exclusive controls; serving retirement does not take
    /// this gate. Terminal publication only `try_lock`s it and defers while it
    /// is held.
    pub(in crate::distributed::tcp) live_control_gate: Mutex<()>,
    /// Deferred teardown of superseded archive shards. Each worker takes the
    /// lifecycle gate then the inventory, matching the control lock order.
    pub(in crate::distributed::tcp) archive_revoker: Mutex<Vec<ArchiveRevokerHandle>>,
    /// Archive shard NQNs whose deferred teardown failed. The next retirement
    /// step starts their teardown again.
    pub(in crate::distributed::tcp) failed_archive_revoke: Mutex<Vec<String>>,
    /// Archive shard NQNs that wait because a teardown was in flight when they
    /// were superseded. The next retirement step starts their teardown.
    pub(in crate::distributed::tcp) deferred_archive_revoke: Mutex<Vec<String>>,
    /// Background staging of the next epoch's archive shard after Seal.
    pub(in crate::distributed::tcp) archive_stager: Mutex<Vec<JoinHandle<Result<(), TcpError>>>>,
    /// Last background staging error, surfaced at the next archive open.
    pub(in crate::distributed::tcp) failed_archive_stage: Mutex<Option<String>>,
    /// Epoch of the single in-flight background stager, if any.
    pub(in crate::distributed::tcp) archive_stager_epoch: Arc<Mutex<Option<u64>>>,
    /// The coordinator lease of the current authority epoch. A leaf lock: the
    /// reactor renews it and the lapse watchdog takes it, never with I/O.
    pub(in crate::distributed::tcp) coordinator_lease: Arc<coordinator_lease::CoordinatorLeaseCell>,
    /// Owner control liveness counters, reported by `PartitionStats` and read
    /// by the reactor and the control workers. Relaxed: evidence only, never
    /// publication of owner state.
    pub(in crate::distributed::tcp) flush_barrier_expired: std::sync::atomic::AtomicU64,
    /// Control requests whose queue wait plus handling passed the slow-log
    /// threshold; each one logs a line. Relaxed: evidence only, never
    /// publication of owner state.
    pub(in crate::distributed::tcp) control_slow_requests: std::sync::atomic::AtomicU64,
    /// Largest control queue wait (enqueue to dequeue), in nanoseconds, over
    /// every request this owner admitted. Relaxed: evidence only.
    pub(in crate::distributed::tcp) control_queue_wait_max_ns: std::sync::atomic::AtomicU64,
    /// Sessions closed on a request deadline, indexed by the stable request
    /// kind code. Index 0 is an undecoded frame or a session that sent no
    /// `Status`.
    pub(in crate::distributed::tcp) deadline_closes: [std::sync::atomic::AtomicU64; DEADLINE_CLOSE_KINDS],
    pub(in crate::distributed::tcp) hooks: ContextHooks,
}

impl ControlContext {
    /// The active log of `epoch`. A published stream is read without the
    /// inventory lock; every other case takes it and gets its error.
    pub(in crate::distributed::tcp) fn active_log(
        &self,
        epoch: u64,
    ) -> Result<Arc<PartitionLog>, TcpError> {
        if !self.terminal.load(Ordering::Acquire)
            && let Some(active) = self.active.load().as_deref()
            && active.0 == epoch
        {
            return Ok(Arc::clone(&active.1));
        }
        self.inventory.lock().active(epoch)
    }
    /// Record one session the owner closed on `kind`'s request deadline.
    pub(in crate::distributed::tcp) fn record_deadline_close(&self, kind: u64) {
        if let Some(counter) = usize::try_from(kind)
            .ok()
            .and_then(|kind| self.deadline_closes.get(kind))
        {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }
    /// The owner control counters a `PartitionStats` reply reports.
    pub(super) fn control_stats(&self) -> super::ControlStats {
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
    pub(in crate::distributed::tcp) fn session_status(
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
        Ok(status)
    }
    pub(super) fn permits_recovery_control(&self, request: &Request) -> bool {
        self.recoverable_live_failure.load(Ordering::Acquire)
            && matches!(request, Request::Status { .. } | Request::Fence { .. })
    }
    pub(super) fn poison_incomplete_live(&self) {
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
    pub(in crate::distributed::tcp) fn poison_readers(&self) {
        let _gate = self.poison_gate.lock();
        self.recoverable_live_failure
            .store(false, Ordering::Release);
        // Release, before `poison_pending`: see `poison_incomplete_live`.
        self.persistence_failed.store(true, Ordering::Release);
        self.poison_pending.store(true, Ordering::Release);
        drop(_gate);
        self.finish_poison_if_quiescent();
    }
    pub(in crate::distributed::tcp) fn finish_poison_if_quiescent(&self) {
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
}
