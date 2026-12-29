//! Controls that change a stream or an authority: fence, seal, retirement,
//! generation trim and their statistics.

use super::*;

impl ControlContext {
    /// Retire files of the serving stream, or of an older sealed one.
    pub(super) fn retire_wal_files(
        &self,
        authority_epoch: u64,
        epoch: u64,
        files: Vec<crate::distributed::storage::RetireProof>,
        witness: Option<crate::distributed::storage::RetirementWitness>,
    ) -> Result<Response, TcpError> {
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
    /// Install the authority of `epoch`, held by `holder`, and end every older
    /// one.
    pub(super) fn fence(
        &self,
        epoch: u64,
        holder: [u8; 16],
        starts: Vec<(u64, ScanStart)>,
        limits: TcpLimits,
        drain_log: impl FnOnce(&Arc<PartitionLog>) -> Result<(), TcpError>,
    ) -> Result<Response, TcpError> {
        self.hooks.before_fence();
        let _gate = self.live_control_gate.lock();
        // Lock order: live-control gate, lifecycle gate, inventory. The
        // fence releases the inventory across every revocation and sync.
        let mut lifecycle = self.lifecycle.lock();
        if self.closed.load(Ordering::Acquire) {
            return Err(TcpError::new("database closed for drop"));
        }
        // Under the gates, so no other fence binds the generation between
        // this check and the activation below.
        self.coordinator_lease.check_holder(epoch, holder)?;
        let mut status = if self.recoverable_live_failure.load(Ordering::Acquire) {
            let mut status = NodeInventory::fence_recoverable_live(
                &mut self.inventory.lock(),
                &mut lifecycle,
                epoch,
                &starts,
                drain_log,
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
                drain_log,
            )?;
            status.fence_prepare = Some(Box::new(
                self.inventory
                    .lock()
                    .fence_prepare_report(&mut lifecycle, epoch)?,
            ));
            status
        };
        // The epoch is active and installed: from here its holder may renew.
        self.coordinator_lease.activate(epoch, holder);
        status.max_frame_bytes = limits.max_frame_bytes;
        status.max_reads = limits.max_reads;
        status.recovery_page_batches = limits.recovery_page_batches;
        Ok(Response::Status(StatusReply::Database(status)))
    }
    pub(super) fn seal(
        &self,
        epoch: u64,
        drain_log: impl FnOnce(&Arc<PartitionLog>) -> Result<(), TcpError>,
    ) -> Result<Response, TcpError> {
        let _gate = self.live_control_gate.lock();
        let mut lifecycle = self.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        let already_sealed = inventory.epoch_is_sealed(epoch);
        NodeInventory::seal_epoch(&mut inventory, &mut lifecycle, epoch, drain_log)?;
        drop(inventory);
        drop(lifecycle);
        // A sealed epoch grants no lease; the watchdog parks.
        self.coordinator_lease.deactivate(epoch);
        // Stage the next epoch's archive shard after the reply so the
        // Seal latency is unchanged. An idempotent Seal retry must not
        // spawn a duplicate stager.
        if !already_sealed && let Some(next) = epoch.checked_add(1) {
            self.spawn_archive_stage(next);
        }
        Ok(Response::Sealed)
    }
    pub(super) fn partition_stats(&self) -> Result<Response, TcpError> {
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
    pub(super) fn check_trim_generation(
        &self,
        check: super::generation_control::CheckTrimRequest,
    ) -> Result<Response, TcpError> {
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
    pub(super) fn trim_generation(
        &self,
        trim: super::generation_control::TrimRequest,
    ) -> Result<Response, TcpError> {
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
}
