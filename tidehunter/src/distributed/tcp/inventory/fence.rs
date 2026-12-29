//! Fencing to a new generation and sealing the current one.

use super::*;

impl NodeInventory {
    /// Fence prepare report: retained sealed live files of older generations,
    /// current-generation controller count and write geometry, owner NIC
    /// limits, and residual old attached controllers.
    pub(in crate::distributed::tcp) fn fence_prepare_report(
        &mut self,
        slot: &mut LifecycleSlot,
        epoch: u64,
    ) -> Result<crate::distributed::tcp::live_wire::FencePrepareReport, TcpError> {
        let target = live_target(self, slot)?;
        let archive_files = self.retained_archive_segments(epoch, target.as_deref())?;
        let archive_owner_files = archive_files.len() as u64;
        self.fenced_archive_files = Some((epoch, archive_files));
        let current_controllers = self.current_controller_count(epoch)?;
        Ok(crate::distributed::tcp::live_wire::FencePrepareReport {
            archive_owner_files,
            current_controllers,
            current_write_geometry: self.write_geometry,
            max_mr: self.archive_budget.max_mr,
            max_qp: self.archive_budget.max_qp,
        })
    }
    /// Current-generation controller/shard count at the write geometry. A
    /// fresh epoch reserves its first shard.
    pub(in crate::distributed::tcp) fn current_controller_count(
        &self,
        epoch: u64,
    ) -> Result<u32, TcpError> {
        let log = self.active(epoch)?;
        let files = match log.live_file_count() {
            Ok(files) => files,
            // A stream without a live export has no controllers.
            Err(StorageError::Invalid("not a live WAL stream")) => return Ok(0),
            Err(error) => return Err(TcpError::component(error)),
        };
        let shards = files
            .div_ceil(crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM)
            .max(1);
        u32::try_from(shards).map_err(|_| TcpError::new("current controller count exceeds u32"))
    }
    /// Live recovery fence after a recoverable live failure. Same gate contract
    /// as `fence`.
    pub(in crate::distributed::tcp) fn fence_recoverable_live<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
        starts: &[(u64, ScanStart)],
        drain_log: impl FnOnce(&Arc<PartitionLog>) -> Result<(), TcpError>,
    ) -> Result<NodeStatus, TcpError> {
        if !inventory.healthy()
            || !inventory.live_target_configured
            || !inventory
                .manifest
                .epochs
                .last()
                .is_some_and(|entry| entry.state == EpochState::Active && epoch > entry.epoch)
        {
            return Err(TcpError::new(
                "live recovery requires a strictly higher authority epoch",
            ));
        }
        Self::fence(inventory, slot, epoch, starts, true, drain_log)
    }
    /// Fence to `epoch`. The caller holds the lifecycle gate (`slot` is its
    /// content) or owns the inventory exclusively. Every sync runs with the
    /// inventory released; the gate keeps the manifest and log set single
    /// writer, and `healthy` stays false until the new epoch is installed.
    /// `drain_log` joins the control owner's workers of the old live log after
    /// target revocation and before the log is scanned. `starts` names, per
    /// generation, where the scan of an unsealed stream may start and what it
    /// must reach; a generation without one is read whole.
    #[allow(
        clippy::expect_used,
        reason = "an open manifest always retains its newest epoch entry"
    )]
    pub(in crate::distributed::tcp) fn fence<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
        starts: &[(u64, ScanStart)],
        recovering: bool,
        drain_log: impl FnOnce(&Arc<PartitionLog>) -> Result<(), TcpError>,
    ) -> Result<NodeStatus, TcpError> {
        if !recovering {
            inventory.ensure_healthy()?;
        }
        if inventory.live_shutdown {
            return Err(TcpError::new("live target has shut down; reopen required"));
        }
        // Only a retained Active entry at the high-water on a healthy owner makes
        // an equal fence idempotent; the high-water, never the retained list,
        // rejects every other stale or repeated generation.
        let highest = inventory.manifest.highest_fenced_generation;
        if epoch == highest
            && inventory.logs.contains_key(&epoch)
            && inventory
                .manifest
                .epochs
                .last()
                .is_some_and(|e| e.epoch == epoch && e.state == EpochState::Active)
        {
            return inventory.status();
        }
        if epoch == 0 || epoch <= highest {
            // `AlreadyExists` says another open took the generation.
            return Err(TcpError::with_kind(
                std::io::ErrorKind::AlreadyExists,
                format!(
                    "fencing generation {epoch} already fenced or sealed (owner high-water {highest})"
                ),
            ));
        }
        let target = live_target(inventory, slot)?;
        let live = target.is_some();
        if let Some(target) = target {
            // The new authority fences the prior coordinator before any old
            // allocation is scanned or its namespace-backed pins are dropped.
            inventory.set_healthy(false);
            {
                let mut readers = inventory.readers.write();
                readers.invalidate();
                readers.logs.clear();
            }
            let sealing = inventory
                .manifest
                .epochs
                .last()
                .filter(|e| e.state == EpochState::Active)
                .map(|e| e.epoch);
            if let Some(sealing) = sealing {
                Self::fence_live_targets(inventory, target, sealing)?;
            }
            // The new authority keeps every live pin. A pin holds only the
            // file's read-pin counters, never the old log, so the old stream
            // can be sealed and reopened below while `victims_pinned` still
            // defers its retirement. A pin of the fenced incarnation lives
            // until that session releases it or its control connection closes
            // (`release_session_pins`).
        }
        if let Some(old) = inventory
            .manifest
            .epochs
            .last()
            .filter(|e| e.state == EpochState::Active)
            .copied()
        {
            // An owner that restarted holds no log: its stream is scanned here.
            let serving = inventory.logs.get(&old.epoch).cloned();
            if !live && serving.is_some() {
                drop(serving);
                Self::seal_epoch(inventory, slot, old.epoch, |_| Ok(()))?;
            } else {
                if let Some(draining) = serving {
                    // Revocation and pin release above fence external writers/readers.
                    // Join the control owner's syncer too: both its slot and callback
                    // retain this log and its partition lock until the worker exits.
                    inventory.released(|| drain_log(&draining))?;
                    drop(draining);
                    let previous = inventory
                        .logs
                        .remove(&old.epoch)
                        .ok_or_else(|| TcpError::new("active live stream missing"))?;
                    if Arc::strong_count(&previous) != 1 {
                        inventory.logs.insert(old.epoch, previous);
                        return Err(TcpError::new(
                            "old live stream still has outstanding handles; reopen required",
                        ));
                    }
                    let preparation = previous.live_file_preparation_stats();
                    inventory.retired_prewrite_bytes = inventory
                        .retired_prewrite_bytes
                        .saturating_add(preparation.live_file_prewrite_bytes);
                    inventory.retired_prewrite_ns = inventory
                        .retired_prewrite_ns
                        .saturating_add(preparation.live_file_prewrite_ns);
                    inventory.retired_prewrite_files = inventory
                        .retired_prewrite_files
                        .saturating_add(preparation.live_file_prewrite_files);
                }
                let start = starts
                    .iter()
                    .find(|(generation, _)| *generation == old.epoch)
                    .map_or_else(ScanStart::default, |(_, start)| *start);
                let root = inventory.config.root.clone();
                let template = inventory.config.partition.clone();
                let shape = inventory.shape.clone();
                let metrics = inventory.metrics.clone();
                let authority = inventory.lock.clone();
                // All target capabilities were synchronously drained above.
                // The core opens its own partition DbLock; no lock is bypassed.
                let log = inventory.released(|| {
                    recover_epoch(
                        &root, &template, old.epoch, &shape, metrics, start, authority,
                    )
                })?;
                inventory.logs.insert(old.epoch, log);
                inventory
                    .manifest
                    .epochs
                    .last_mut()
                    .expect("newest epoch")
                    .state = EpochState::Sealed;
                Self::persist_manifest(inventory)?;
                inventory.set_healthy(true);
            }
        }
        inventory.set_healthy(false);
        inventory.readers.write().invalidate();
        // A Preparing entry left by a failed fence of this incarnation can never
        // grant; a strictly higher fence resolves it to Abandoned.
        if let Some(last) = inventory
            .manifest
            .epochs
            .last_mut()
            .filter(|e| e.state == EpochState::Preparing)
        {
            last.state = EpochState::Abandoned;
        }
        // The high-water and Preparing are installed together, before the
        // generation directory is touched.
        inventory.live_archive = None;
        inventory.pending_archive_revoke.clear();
        inventory.manifest.highest_fenced_generation = epoch;
        inventory.manifest.epochs.push(Epoch {
            epoch,
            state: EpochState::Preparing,
        });
        Self::persist_manifest(inventory)?;
        let path = epoch_path(&inventory.config.root, epoch);
        let partition = partition_at(&inventory.config.partition, epoch);
        let shape = inventory.shape.clone();
        let metrics = inventory.metrics.clone();
        let prewrite = inventory.config.wal_prewrite;
        let authority = inventory.lock.clone();
        let log = inventory.released(|| {
            let log = if live {
                PartitionLog::create_live_with_prewrite(&path, partition, &shape, metrics, prewrite)
            } else {
                PartitionLog::create(&path, partition, &shape, metrics)
            };
            let log = Arc::new(
                log.map_err(TcpError::component)?
                    .retain_local_authority(authority),
            );
            Ok::<_, TcpError>(log)
        })?;
        inventory
            .manifest
            .epochs
            .last_mut()
            .expect("newest epoch")
            .state = EpochState::Active;
        Self::persist_manifest(inventory)?;
        let inventory = &mut **inventory;
        inventory.logs.insert(epoch, log);
        inventory.readers.write().publish(epoch, &inventory.logs);
        inventory.set_healthy(true);
        if recovering {
            inventory.terminal.store(false, Ordering::Release);
        }
        inventory.status()
    }
    /// Install the manifest with the inventory released. Only lifecycle gate
    /// holders change the manifest, so installs happen in decision order.
    pub(super) fn persist_manifest<H: InventoryAccess>(inventory: &mut H) -> Result<(), TcpError> {
        inventory.bump_revision()?;
        let bytes = encode_metadata(&inventory.manifest).map_err(TcpError::component)?;
        let root = inventory.config.root.clone();
        inventory
            .released(|| install_metadata(&root, MANIFEST, &bytes))
            .map_err(TcpError::component)
    }

    /// Stop every write to the files of `epoch` before its log is scanned:
    /// write-protect the files in use (`protect_live_targets`), then drain
    /// every protected one, also one that a lease lapse protected. A write the
    /// target admitted before the protection would otherwise land behind the
    /// scan. Exports stay alive and readable. Same gate contract and failure
    /// state as `protect_live_targets`.
    fn fence_live_targets<H: InventoryAccess>(
        inventory: &mut H,
        target: &mut LiveTarget,
        epoch: u64,
    ) -> Result<(), TcpError> {
        Self::protect_live_targets(inventory, target, epoch)?;
        let protected: Vec<_> = inventory
            .live_bindings
            .iter()
            .filter(|((binding_epoch, _), (_, _, access))| {
                *binding_epoch == epoch && *access == BindingAccess::Protected
            })
            .map(|(_, (_, binding, _))| binding.clone())
            .collect();
        let result = inventory.released(|| target.drain(&protected));
        if let Err(error) = result {
            inventory.set_healthy(false);
            return Err(TcpError::component(error));
        }
        for ((binding_epoch, _), (_, _, access)) in &mut inventory.live_bindings {
            if *binding_epoch == epoch && *access == BindingAccess::Protected {
                *access = BindingAccess::ReadOnly;
            }
        }
        Ok(())
    }

    /// Write-protect the writable bindings of `epoch` whose file is still in
    /// use and mark them read-only. A file the allocator passed only gets its
    /// sealed marker and stays writable: one protect costs tens of
    /// milliseconds, and no writer is left. Its extents are closed, so even a
    /// coordinator that was fenced without knowing it has no write for it; the
    /// files it could still write are protected and drained here. It gets no
    /// new extent: after a fence its control requests fail the epoch check,
    /// and after a lease lapse, in the same epoch, it stops itself, because
    /// every resume step checks the lease again.
    /// Exports stay alive and readable. The caller holds the lifecycle gate;
    /// the target's configfs and controller work runs with the inventory
    /// released. On error the bindings are left as they were and the owner is
    /// unhealthy, because the device outcome is unknown.
    pub(super) fn protect_live_targets<H: InventoryAccess>(
        inventory: &mut H,
        target: &mut LiveTarget,
        epoch: u64,
    ) -> Result<(), TcpError> {
        let keys: Vec<_> = {
            let inventory: &NodeInventory = inventory;
            inventory
                .live_bindings
                .iter()
                .filter(|((binding_epoch, _), (_, _, access))| {
                    *binding_epoch == epoch && *access == BindingAccess::Writable
                })
                .map(|(key, (_, binding, _))| (*key, binding.clone()))
                .collect()
        };
        if keys.is_empty() {
            return Ok(());
        }
        let log = inventory.logs.get(&epoch).cloned();
        let result = inventory.released(|| {
            let (passed, in_use): (Vec<_>, Vec<_>) =
                keys.into_iter().partition(|((_, file), _)| {
                    log.as_ref().is_some_and(|log| log.live_file_passed(*file))
                });
            let passed: Vec<_> = passed.into_iter().map(|(_, binding)| binding).collect();
            let (keys, bindings): (Vec<_>, Vec<_>) = in_use.into_iter().unzip();
            target.write_protect(&bindings)?;
            target.mark_sealed(&passed)?;
            Ok::<_, io::Error>(keys)
        });
        let keys = match result {
            Ok(keys) => keys,
            Err(error) => {
                inventory.set_healthy(false);
                inventory
                    .health
                    .record_failure(format!("write-protect of epoch {epoch} failed: {error}"));
                return Err(TcpError::component(error));
            }
        };
        for key in keys {
            if let Some((_, binding, access)) = inventory.live_bindings.get_mut(&key) {
                *access = BindingAccess::Protected;
                binding.readonly = true;
            }
        }
        Ok(())
    }

    /// Whether `epoch` is already sealed or abandoned in the manifest.
    pub(in crate::distributed::tcp) fn epoch_is_sealed(&self, epoch: u64) -> bool {
        self.manifest.epochs.iter().any(|entry| {
            entry.epoch == epoch
                && matches!(entry.state, EpochState::Sealed | EpochState::Abandoned)
        })
    }

    /// Seal `epoch`. Same gate contract as `fence`: revocation, drain, the
    /// log seal and the manifest install all run with the inventory released.
    #[allow(
        clippy::expect_used,
        reason = "an open manifest always retains its newest epoch entry"
    )]
    pub(in crate::distributed::tcp) fn seal_epoch<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
        drain_log: impl FnOnce(&Arc<PartitionLog>) -> Result<(), TcpError>,
    ) -> Result<(), TcpError> {
        inventory.ensure_healthy()?;
        // Only pins of the generation being sealed hold it: a pin of an older,
        // fenced generation defers only that generation's retirement/trim
        // (`victims_pinned`, `trim_blocker`) and must not block the new
        // authority's seal. Owner shutdown releases every pin.
        if inventory.live_pins.values().any(|pin| pin.epoch == epoch) {
            return Err(TcpError::new("live NVMe-oF pins must drain before sealing"));
        }
        if inventory.epoch_is_sealed(epoch) {
            return Ok(());
        }
        let log = inventory.active(epoch)?;
        let target = live_target(inventory, slot)?;
        inventory.set_healthy(false);
        inventory.readers.write().invalidate();
        if let Some(target) = target {
            Self::fence_live_targets(inventory, target, epoch)?;
            inventory.released(|| {
                drain_log(&log)?;
                log.seal_live_epoch(RequestAuthority { epoch }, || Ok(()))
                    .map_err(TcpError::component)
            })?;
        } else {
            inventory
                .released(|| log.seal_epoch(RequestAuthority { epoch }))
                .map_err(TcpError::component)?;
        }
        drop(log);
        inventory
            .manifest
            .epochs
            .last_mut()
            .expect("open manifest retains its newest epoch")
            .state = EpochState::Sealed;
        Self::persist_manifest(inventory)?;
        inventory.set_healthy(true);
        Ok(())
    }
}
