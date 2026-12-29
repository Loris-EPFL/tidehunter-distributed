//! One database's storage node.

use super::*;

/// One database's durable fencing authority within an [`OwnerHost`].
pub struct StorageNode {
    pub(super) inventory: Arc<Mutex<NodeInventory>>,
    pub(super) control: control::ControlOwner,
    pub(super) control_context: Arc<control::ControlContext>,
    pub(super) close_wake: WakeFd,
    #[cfg(test)]
    pub(super) progress_wait_hook: Mutex<Option<Arc<progress_wait::WaitHook>>>,
    /// Test-only: later `Status`/host requests that revalidated the TLS peer.
    #[cfg(test)]
    pub(super) revalidation_checks: AtomicU64,
    /// Test-only: owner sweeps that paused instead of waiting on readiness.
    #[cfg(test)]
    pub(super) paused_sweeps: AtomicU64,
    pub(in crate::distributed) live_nvme_selected: bool,
}

impl StorageNode {
    pub fn open(config: NodeConfig, metrics: Arc<Metrics>) -> Result<Arc<Self>, TcpError> {
        // A fixture opens one node per partition; several fixtures run at once
        // in a test binary. Take the environment's descriptor maximum before
        // the first owner image opens its WAL files.
        #[cfg(test)]
        crate::distributed::test_bounds::raise_open_file_limit();
        Self::open_inner(config, metrics, inventory::OpenMode::Prepare)
    }

    pub(super) fn open_inner(
        config: NodeConfig,
        metrics: Arc<Metrics>,
        mode: inventory::OpenMode,
    ) -> Result<Arc<Self>, TcpError> {
        if let Some(error) = crate::distributed::sys::route_unavailable() {
            return Err(TcpError::new(error));
        }
        let close_wake = WakeFd::for_progress("database close wake")?;
        let inventory = NodeInventory::open_with_mode(config, metrics, mode)?;
        let live_nvme_selected = inventory.live_target_configured;
        let lifecycle = inventory.lifecycle.clone();
        let readers = inventory.readers.clone();
        let active = inventory.active_stream();
        let terminal = inventory.terminal.clone();
        let persistence_failed = inventory.persistence_failed.clone();
        let partition = inventory.config.partition.clone();
        let inventory = Arc::new(Mutex::new(inventory));
        let control_context = Arc::new(control::ControlContext {
            partition,
            inventory: inventory.clone(),
            lifecycle,
            readers,
            active,
            closed: AtomicBool::new(false),
            terminal,
            poison_pending: Arc::new(AtomicBool::new(false)),
            persistence_failed,
            recoverable_live_failure: AtomicBool::new(false),
            poison_gate: Mutex::new(()),
            live_control_gate: Mutex::new(()),
            archive_revoker: Mutex::new(Vec::new()),
            failed_archive_revoke: Mutex::new(Vec::new()),
            deferred_archive_revoke: Mutex::new(Vec::new()),
            archive_stager: Mutex::new(Vec::new()),
            failed_archive_stage: Mutex::new(None),
            archive_stager_epoch: Arc::new(Mutex::new(None)),
            coordinator_lease: Arc::new(coordinator_lease::CoordinatorLeaseCell::new()),
            flush_barrier_expired: AtomicU64::new(0),
            control_slow_requests: AtomicU64::new(0),
            control_queue_wait_max_ns: AtomicU64::new(0),
            deadline_closes: std::array::from_fn(|_| AtomicU64::new(0)),
            #[cfg(test)]
            adopt_pause: Mutex::new(None),
            #[cfg(test)]
            before_fence: Mutex::new(None),
            #[cfg(test)]
            before_open_live_exports: Mutex::new(None),
            #[cfg(test)]
            fail_next_live_exports: AtomicBool::new(false),
            #[cfg(test)]
            refuse_next_renewal: AtomicBool::new(false),
            #[cfg(test)]
            before_open_live_archive: Mutex::new(None),
            #[cfg(test)]
            after_open_live_archive: Mutex::new(None),
            #[cfg(test)]
            before_replay_live_wal: Mutex::new(None),
            #[cfg(test)]
            before_stage_shard: Mutex::new(None),
            #[cfg(test)]
            after_first_teardown_step: Mutex::new(None),
            #[cfg(test)]
            before_publish_live_leases: Mutex::new(None),
            #[cfg(test)]
            live_exports_served: AtomicUsize::new(0),
            #[cfg(test)]
            live_archives_served: AtomicUsize::new(0),
        });
        let control = control::ControlOwner::start(control_context.clone())?;
        Ok(Arc::new(Self {
            inventory,
            control,
            control_context,
            close_wake,
            #[cfg(test)]
            progress_wait_hook: Mutex::new(None),
            #[cfg(test)]
            revalidation_checks: AtomicU64::new(0),
            #[cfg(test)]
            paused_sweeps: AtomicU64::new(0),
            live_nvme_selected,
        }))
    }
    /// Extend the database's keyspace shape in place, without opening a new
    /// owner incarnation. The lifecycle gate excludes fencing while streams
    /// persist their registrations, and the inventory lock releases around the
    /// manifest install.
    pub(crate) fn adopt_shape(&self, shape: crate::key_shape::KeyShape) -> Result<(), TcpError> {
        let _lifecycle = self.control_context.lifecycle.lock();
        let mut guard = self.inventory.lock();
        inventory::NodeInventory::adopt_shape(&mut guard, shape)
    }

    pub fn status(&self) -> Result<NodeStatus, TcpError> {
        if self.control_context.poison_pending.load(Ordering::Acquire) {
            return Err(TcpError::new("reader authority is poison-pending"));
        }
        // The gate orders status after any lifecycle step in progress: those
        // steps release the inventory across their syncs.
        let _lifecycle = self.control_context.lifecycle.lock();
        self.inventory.lock().status()
    }
    /// Final owner-process shutdown, after serving sessions have stopped.
    /// Returns actual target teardown evidence; ordinary database close must
    /// not call this because the owner cannot accept another epoch afterward.
    pub fn finish_live_target_shutdown(
        &self,
    ) -> Result<Option<crate::distributed::nvmeof::LiveTargetStats>, TcpError> {
        if !self.live_nvme_selected {
            return Ok(None);
        }
        self.control.finish_live_target_shutdown().map(Some)
    }

    /// Database drop: stop routing, close every session and invalidate read
    /// authority. Irreversible; the host drops the node once sessions exit.
    pub(crate) fn close_for_drop(&self, generation: u64) -> Result<(), TcpError> {
        let _gate = self.control_context.live_control_gate.lock();
        let _lifecycle = self.control_context.lifecycle.lock();
        let high_water = self.inventory.lock().highest_fenced_generation();
        if generation < high_water {
            return Err(TcpError::with_kind(
                io::ErrorKind::InvalidInput,
                format!("DropDatabase: stale fencing generation {generation} < {high_water}"),
            ));
        }
        self.control_context.closed.store(true, Ordering::Release);
        self.control_context.readers.write().invalidate();
        // Interrupt a parked DurableProgress request of this database.
        self.close_wake.signal().map_err(TcpError::component)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.control_context.closed.load(Ordering::Acquire)
    }

    /// Owner-process preparation totals (bytes, nanoseconds, completed files),
    /// including streams replaced by fencing. Not part of the wire protocol.
    pub fn wal_prewrite_stats(&self) -> (u64, u64, u64) {
        self.inventory.lock().wal_prewrite_stats()
    }

    /// Owner-process count of live exports that a request created inline, by
    /// request kind, including epochs replaced by fencing. Not part of the
    /// wire protocol.
    pub fn live_inline_export_stats(&self) -> LiveInlineExportStats {
        self.inventory.lock().inline_exports
    }

    /// Release every live read pin the control session `session` owned. A
    /// session that ended can no longer send `ReleaseLiveEpochPin`, so its pins
    /// must not defer a retirement forever. Called when the session loop exits
    /// (`reactor::serve_session`).
    ///
    /// Fault contract: losing the control session is a fault. RF1 has no
    /// failover, and the session is the incarnation's liveness. A read that is
    /// still in flight on a grant of that session is no longer pinned, so a
    /// concurrent retirement revoke may make it fail-stop. The coordinator's
    /// retry and the controller-loss probe bound it; it is never classified as
    /// a retired member.
    pub(crate) fn release_session_pins(&self, session: u64) {
        let present = self
            .inventory
            .lock()
            .live_pins
            .values()
            .any(|pin| pin.session == session);
        if present {
            // Lock order: live-control gate, then inventory.
            let _gate = self.control_context.live_control_gate.lock();
            self.inventory.lock().release_session_pins(session);
        }
        // The release can be what leaves a deferred poison quiescent; run it
        // without the gate, which its own `try_lock` needs.
        self.control_context.finish_poison_if_quiescent();
    }

    /// This database's geometry must fit the transport's frame bound and its
    /// largest Status reply.
    pub(crate) fn validate_limits(&self, limits: TcpLimits) -> Result<(), TcpError> {
        // The status no longer grows with retained history; the largest reply
        // carrying generation data is a full inventory page.
        let mut largest_status = self.status()?;
        largest_status.active_epoch = Some(u64::MAX);
        largest_status.highest_fenced_generation = u64::MAX;
        largest_status.inventory_revision = u64::MAX;
        wire_codec(limits.max_frame_bytes)
            .serialized_size(&reactor::Envelope {
                protocol: PROTOCOL,
                id: u64::MAX,
                body: Response::Status(StatusReply::Database(largest_status)),
            })
            .map_err(TcpError::component)?;
        wire_codec(limits.max_frame_bytes)
            .serialized_size(&reactor::Envelope {
                protocol: PROTOCOL,
                id: u64::MAX,
                body: Response::InventoryPage(generation_control::InventoryPageReply {
                    incarnation: [u8::MAX; 16],
                    revision: u64::MAX,
                    entries: vec![
                        InventoryGeneration {
                            generation: u64::MAX,
                            state: OwnerGenerationState::Abandoned,
                            durable_end: u64::MAX,
                        };
                        generation_control::page_capacity(limits.max_frame_bytes)
                    ],
                    next: Some(u64::MAX),
                }),
            })
            .map_err(TcpError::component)?;
        Ok(())
    }
}
