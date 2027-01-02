//! Test control and observation of one storage node.

use super::super::*;

impl StorageNode {
    /// Rootless unit tests for one directly attached inventory (no host RPCs).
    pub(crate) fn bench_open_live_fixture(
        config: NodeConfig,
        metrics: Arc<Metrics>,
        configfs: PathBuf,
    ) -> Result<Arc<Self>, TcpError> {
        inventory::with_live_target_fixture(configfs, || Self::open(config, metrics))
    }

    pub(crate) fn fail_next_shape_adopt_after_for_test(&self, streams: usize) {
        let inventory = self.inventory.lock();
        inventory.hooks.shape_adopt_fail_after.set(streams);
    }

    pub(crate) fn clear_shape_adopt_fail_for_test(&self) {
        self.inventory.lock().hooks.shape_adopt_fail_after.set(0);
    }

    pub(crate) fn fail_next_shape_adopt_install_for_test(&self) {
        self.inventory.lock().hooks.shape_adopt_install_fail = true;
    }

    pub(crate) fn stream_count_for_test(&self) -> usize {
        let _lifecycle = self.control_context.lifecycle.lock();
        self.inventory.lock().stream_count()
    }

    /// The database this node serves (session binding in protocol tests).
    pub(crate) fn database(&self) -> [u8; 16] {
        self.control_context.partition.inventory.database
    }

    /// Highest fencing generation this owner ever recorded for the database
    /// (its fence high-water). Zero when never fenced.
    pub(crate) fn fence_high_water(&self) -> Result<u64, TcpError> {
        let _lifecycle = self.control_context.lifecycle.lock();
        Ok(self.inventory.lock().highest_fenced_generation())
    }

    /// Owner-process retirement counts.
    pub(crate) fn file_maintenance_stats(&self) -> FileMaintenanceStats {
        self.inventory.lock().file_maintenance
    }

    pub(crate) fn config_for_test(&self) -> NodeConfig {
        self.inventory.lock().config.clone()
    }

    /// stop the file preparers after their current step (see
    /// `ControlOwner::stop_preparers_for_test`). No grant may follow.
    pub(crate) fn stop_file_preparers_for_test(&self) {
        self.control.stop_preparers_for_test();
    }

    pub(crate) fn bench_live_grant_profiles(&self) -> serde_json::Value {
        self.control.grant_profiles()
    }

    /// Install a live target manager after open: the gate owns the manager and
    /// the inventory records that one is installed.
    pub(crate) fn install_live_target(
        &self,
        target: crate::distributed::nvmeof::live_target::LiveTargetManager,
    ) -> Result<(), TcpError> {
        let mut slot = self.control_context.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        if slot.is_some() || inventory.live_target_configured {
            return Err(TcpError::new("live target fixture already installed"));
        }
        inventory.live_target_configured = true;
        inventory.set_archive_budget(
            crate::distributed::nvmeof::target_accounting::ArchiveBudget::of_export(Some(
                target.export(),
            ))
            .map_err(TcpError::component)?,
        );
        *slot = Some(target);
        Ok(())
    }

    /// Test access to the installed live bindings, taken through the gate.
    pub(crate) fn live_binding_snapshot_for_test(
        &self,
    ) -> Vec<(
        (u64, u64),
        crate::distributed::nvmeof::live_storage::LiveTargetBinding,
        bool,
    )> {
        self.inventory.lock().live_binding_snapshot()
    }

    pub(crate) fn with_live_target<R>(
        &self,
        f: impl FnOnce(&mut crate::distributed::nvmeof::live_target::LiveTargetManager) -> R,
    ) -> R {
        let mut slot = self.control_context.lifecycle.lock();
        f(slot.as_mut().expect("live target installed"))
    }

    /// Test access to a gated lifecycle step: the gate, then the inventory.
    pub(crate) fn with_lifecycle<R>(
        &self,
        f: impl FnOnce(
            &mut parking_lot::MutexGuard<'_, NodeInventory>,
            &mut inventory::LifecycleSlot,
        ) -> R,
    ) -> R {
        let mut slot = self.control_context.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        f(&mut inventory, &mut slot)
    }

    pub(crate) fn pause_next_persist(
        &self,
        epoch: u64,
    ) -> Result<
        (
            std::sync::mpsc::Receiver<()>,
            std::sync::mpsc::SyncSender<()>,
        ),
        TcpError,
    > {
        let log = self
            .inventory
            .lock()
            .active(epoch)
            .map_err(TcpError::component)?;
        Ok(log.pause_next_persist())
    }

    /// archive open requests this owner began serving.
    pub(crate) fn live_archives_served(&self) -> usize {
        // Relaxed, like the counter it reads: test evidence, not a barrier.
        self.control_context
            .hooks
            .live_archives_served
            .load(Ordering::Relaxed)
    }

    /// live export exchanges this owner began serving.
    pub(crate) fn live_exports_served(&self) -> usize {
        // Relaxed, like the counter it reads: test evidence, not a barrier.
        self.control_context
            .hooks
            .live_exports_served
            .load(Ordering::Relaxed)
    }

    /// whether `file_index`'s read-pin counter in `epoch` is closed.
    pub(crate) fn file_pin_closed_for_test(&self, epoch: u64, file_index: u64) -> bool {
        self.inventory
            .lock()
            .file_pin_closed_for_test(epoch, file_index)
    }

    /// take one owner read pin on a file of `epoch` under `session`.
    pub(crate) fn pin_file_for_test(
        &self,
        token: [u8; 16],
        epoch: u64,
        session: u64,
        file_index: u64,
    ) -> bool {
        self.inventory
            .lock()
            .pin_file_for_test(token, epoch, session, file_index)
    }

    /// `(token, authority epoch)` of every live owner read pin.
    pub(crate) fn live_pin_tokens(&self) -> Vec<([u8; 16], u64)> {
        self.inventory
            .lock()
            .live_pins
            .iter()
            .map(|(token, pin)| (*token, pin.epoch))
            .collect()
    }

    /// owner-wide flush barriers this owner enqueued so far.
    pub(crate) fn flush_barriers_sent(&self) -> u64 {
        self.control.flush_barriers_sent()
    }

    /// an admitted fence is queued behind earlier work.
    pub(crate) fn queued_fence_for_test(&self) -> bool {
        self.control.queued_fence_for_test()
    }

    /// an admitted live-export request is queued behind earlier work.
    pub(crate) fn queued_live_exports_for_test(&self) -> bool {
        self.control.queued_live_exports_for_test()
    }

    /// park the next serving retirement between its revoke and its
    /// root. Returns `(entered, resume)`.
    pub(crate) fn pause_retirement_after_revoke(&self) -> inventory::hooks::RevokeParkTest {
        self.inventory.lock().pause_after_revoke()
    }

    /// park the next serving retirement after its proofs are
    /// validated and before it closes the victims' counters. Returns
    /// `(entered, resume)`.
    pub(crate) fn pause_retirement_before_reserve(&self) -> inventory::hooks::RevokeParkTest {
        self.inventory.lock().pause_before_serving_reserve()
    }

    /// park the next serving retirement after it closes the
    /// victims' counters and before it revokes their bindings. Returns
    /// `(entered, resume)`.
    pub(crate) fn pause_retirement_after_reserve(&self) -> inventory::hooks::RevokeParkTest {
        self.inventory.lock().pause_after_serving_reserve()
    }

    pub(crate) fn join_archive_revoker_for_test(&self) -> Result<(), TcpError> {
        self.control_context.join_archive_revoker()
    }

    pub(crate) fn join_archive_stager_for_test(&self) {
        self.control_context.join_archive_stager();
    }

    pub(crate) fn join_space_sweep_for_test(&self) {
        self.control_context.join_space_sweep();
    }

    pub(crate) fn set_before_sweep_generation_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.hooks.before_sweep_generation.lock() = Some(hook);
    }

    pub(crate) fn set_archive_revoker_for_test(&self, handle: control::ArchiveRevokerHandle) {
        self.control_context.archive_revoker.lock().push(handle);
    }

    pub(crate) fn archive_revoker_finished_for_test(&self) -> bool {
        let handles = self.control_context.archive_revoker.lock();
        handles.iter().all(|handle| handle.is_finished())
    }

    pub(crate) fn archive_revoker_taken_for_test(&self) -> bool {
        self.control_context.archive_revoker.lock().is_empty()
    }

    pub(crate) fn set_before_open_live_archive_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.hooks.before_open_live_archive.lock() = Some(hook);
    }

    pub(crate) fn set_after_open_live_archive_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.hooks.after_open_live_archive.lock() = Some(hook);
    }

    pub(crate) fn set_before_replay_live_wal_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.hooks.before_replay_live_wal.lock() = Some(hook);
    }

    pub(crate) fn set_before_open_live_exports_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.hooks.before_open_live_exports.lock() = Some(hook);
    }

    pub(crate) fn fail_next_live_exports_for_test(&self) {
        // Relaxed: armed before the request that reads it is sent.
        self.control_context
            .hooks
            .fail_next_live_exports
            .store(true, Ordering::Relaxed);
    }

    pub(crate) fn refuse_next_holder_check_for_test(&self) {
        // Relaxed: armed before the request that reads it is sent.
        self.control_context
            .hooks
            .refuse_next_holder_check
            .store(true, Ordering::Relaxed);
    }

    pub(crate) fn set_before_stage_shard_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.hooks.before_stage_shard.lock() = Some(hook);
    }

    pub(crate) fn set_after_first_teardown_step_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.hooks.after_first_teardown_step.lock() = Some(hook);
    }

    /// Park the next `ResolveLiveRecords` after its file leases exist (counters
    /// incremented) and before its token is published. Returns
    /// `(entered, resume)`.
    pub(crate) fn pause_before_publish_live_leases(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(1);
        *self.control_context.hooks.before_publish_live_leases.lock() = Some(Box::new(move || {
            // A dropped test receiver means "do not park".
            if entered.send(()).is_ok() {
                let _ = resume_rx.recv();
            }
        }));
        (entered_rx, resume_tx)
    }

    pub(crate) fn contains_batch(&self, epoch: u64, id: BatchId) -> Result<bool, TcpError> {
        let log = self
            .inventory
            .lock()
            .active(epoch)
            .map_err(TcpError::component)?;
        log.lookup(id)
            .map(|batch| batch.is_some())
            .map_err(TcpError::component)
    }

    /// file indexes with an installed live binding for `epoch`.
    pub(crate) fn live_binding_files(&self, epoch: u64) -> Vec<u64> {
        self.inventory.lock().live_binding_files(epoch)
    }

    /// Serve this one database directly: protocol tests only. Production
    /// owners serve through [`OwnerHost::serve`], which routes by database.
    pub(crate) fn serve(
        self: &Arc<Self>,
        listener: TcpListener,
        tls: TlsFiles,
        limits: TcpLimits,
        shutdown: Arc<ServeShutdown>,
    ) -> Result<(), TcpError> {
        limits.validate()?;
        self.validate_limits(limits)?;
        let node = self.clone();
        listener::serve_listener(
            listener,
            tls,
            limits,
            shutdown,
            Arc::new(move |session_id, session, verifier, shutdown| {
                reactor::serve_session(&node, session_id, session, limits, shutdown, verifier, None)
            }),
        )
    }

    pub(in crate::distributed::tcp) fn handle(
        &self,
        request: Request,
        limits: TcpLimits,
    ) -> Result<Response, TcpError> {
        self.control_context.handle(request, limits)
    }
}
