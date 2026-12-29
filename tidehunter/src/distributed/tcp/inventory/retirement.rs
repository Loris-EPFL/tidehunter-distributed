//! Owner side of `RetireWalFiles` for both stream kinds.
//!
//! Older sealed stream: the original lifecycle-gated path, now finishing the
//! target tombstone from the durable pending entry before clearing it.
//!
//! Serving stream (`epoch == authority`): file maintenance, not a lifecycle
//! barrier. The lifecycle gate and the inventory are held together only to
//! check per-victim pins, check that the next grant's export is already
//! published (a prepared successor goes first) and revoke the victims' exact
//! namespaces (`enable=0` drains target I/O and leaves a durable tombstone).
//! The retirement root, unlink and directory sync run with neither held. The
//! gate is taken again only for tombstone removal. Lock order: lifecycle gate
//! -> inventory, as everywhere on the owner.
use super::*;
use crate::distributed::storage::{RetireProof, RetirementOutcome, RetirementWitness};

impl NodeInventory {
    /// Older sealed stream. The caller holds the lifecycle gate (`slot` is
    /// its content) or owns the inventory exclusively.
    pub(in crate::distributed::tcp) fn retire_wal_files<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        authority_epoch: u64,
        epoch: u64,
        proofs: &[RetireProof],
    ) -> Result<RetirementOutcome, TcpError> {
        if proofs.len() > 256 {
            return Err(TcpError::new("retirement file count exceeds bound"));
        }
        if proofs.iter().any(|proof| proof.seal_generation.is_some()) {
            return Err(TcpError::new(
                "older sealed stream files carry no file seal",
            ));
        }
        inventory.fenced_archive_files = None;
        let log = inventory.retirement_log(authority_epoch, epoch)?;
        let Some(reservation) = inventory
            .released(|| log.reserve_sealed_retirement(proofs))
            .map_err(TcpError::component)?
        else {
            inventory.file_maintenance.busy_retirements += 1;
            return Ok(RetirementOutcome::Busy);
        };
        if !Arc::ptr_eq(&inventory.retirement_log(authority_epoch, epoch)?, &log) {
            return Err(TcpError::new("retirement authority changed"));
        }
        let files = reservation.files().to_vec();
        let mut target = {
            // A pin on a victim file defers the request: a cached read-lane
            // connection or an in-flight read is transient, and the next pass
            // asks again (the same `Busy` the serving path answers). Pins on
            // other files never block it (`victims_pinned`). The coordinator
            // disconnects its own idle pool controllers of the victims before
            // it asks (`Client::evict_retirement_files`).
            if inventory.victims_pinned(epoch, &files) {
                #[cfg(test)]
                inventory.record_victim_pins(&log, epoch, &files);
                inventory.file_maintenance.busy_retirements += 1;
                return Ok(RetirementOutcome::Busy);
            }
            let target = live_target(inventory, slot)?;
            if let Some(target) = target {
                // A superseded subsystem that waits for the deferred teardown
                // can still export a file that is unlinked below: a victim, or
                // one an earlier retirement left pending. Nothing is committed
                // yet, so a failure leaves the owner healthy for a retry.
                inventory
                    .released(|| {
                        let pending = log.pending_file_retirements();
                        files
                            .iter()
                            .copied()
                            .chain(pending.iter().map(|entry| entry.start))
                            .try_for_each(|start| {
                                target.revoke_unpublished_file(&log.wal_file_path(start))
                            })
                    })
                    .map_err(TcpError::component)?;
                if let Err(error) = Self::revoke_live_files(inventory, target, epoch, &files) {
                    inventory.set_healthy(false);
                    return Err(error);
                }
                Some(target)
            } else {
                None
            }
        };
        // Counted on submission, before any root install or unlink, so a
        // partially failed retirement still shows that unlinks were attempted.
        inventory.value_wal_unlinks = inventory
            .value_wal_unlinks
            .saturating_add(u64::try_from(files.len()).unwrap_or(u64::MAX));
        let result = inventory.released(|| -> Result<_, TcpError> {
            let outcome = log
                .finish_sealed_retirement(reservation)
                .map_err(TcpError::component)?;
            if outcome == RetirementOutcome::Busy {
                return Ok(outcome);
            }
            let done = log.pending_file_retirements();
            if let Some(target) = target.as_mut() {
                finish_tombstones(target, &log, &done)?;
            }
            log.clear_retirement_cleanup(&done)
                .map_err(TcpError::component)?;
            Ok(outcome)
        });
        if result.is_err() {
            inventory.set_healthy(false);
        }
        result
    }

    /// Serving stream: retire durably sealed files proved dead by `witness`.
    /// No foreground grant or adoption waits for this call:
    /// it holds the lifecycle gate only for the scoped revoke, never across
    /// the root, unlink or directory syncs.
    pub(in crate::distributed::tcp) fn retire_active_files(
        inventory: &Mutex<NodeInventory>,
        lifecycle: &Mutex<LifecycleSlot>,
        authority_epoch: u64,
        proofs: &[RetireProof],
        witness: &RetirementWitness,
    ) -> Result<RetirementOutcome, TcpError> {
        if proofs.is_empty() || proofs.len() > 256 {
            return Err(TcpError::new("retirement file count exceeds bound"));
        }
        let log = inventory.lock().active(authority_epoch)?;
        // Validate seal, inode and witness before any namespace changes: a
        // wrong or stale proof must never disable a healthy binding. The
        // authorization below repeats every check before the root commit.
        if log
            .precheck_file_retirement(proofs, witness)
            .map_err(TcpError::component)?
            == RetirementOutcome::Busy
        {
            inventory.lock().file_maintenance.busy_retirements += 1;
            return Ok(RetirementOutcome::Busy);
        }
        let files: Vec<u64> = proofs.iter().map(|proof| proof.file_start).collect();
        // Test hook: the proofs are validated and no counter is closed yet.
        #[cfg(test)]
        let before_reserve = inventory.lock().before_serving_reserve.take();
        #[cfg(test)]
        // A test that dropped its receiver means "do not park".
        if let Some((entered, resumed)) = before_reserve
            && entered.send(()).is_ok()
        {
            let _ = resumed.recv();
        }
        // Close the victims' read-pin counters before the pin check and the
        // revoke. A resolve that already incremented a counter (but has not
        // published its token yet) therefore makes this pass Busy; a resolve
        // that starts after the close fails with NotFound in `live_lease`.
        // The log's retirement mutex is declared first and held through commit
        // or rollback, so a closed counter another pass observes always belongs
        // to a committed pass. Lock order: serving_retirement -> read_admission
        // (leaf), then serving_retirement -> lifecycle -> inventory; the
        // live-control gate sits above lifecycle -> inventory on the control
        // paths that take it.
        let _retirement = log.lock_serving_retirement();
        let Some(mut reservation) = log
            .reserve_serving_retirement(&files)
            .map_err(TcpError::component)?
        else {
            inventory.lock().file_maintenance.busy_retirements += 1;
            return Ok(RetirementOutcome::Busy);
        };
        // Test hook: the victims' counters are closed and no binding is
        // revoked yet, so a test reads a closed victim while it is still
        // fully mapped.
        #[cfg(test)]
        let after_reserve = inventory.lock().after_serving_reserve.take();
        #[cfg(test)]
        if let Some((entered, resumed)) = after_reserve
            && entered.send(()).is_ok()
        {
            let _ = resumed.recv();
        }
        #[cfg(test)]
        let parked: Option<RevokeParkOwner>;
        {
            let mut slot = lifecycle.lock();
            let mut guard = inventory.lock();
            if !Arc::ptr_eq(&guard.active(authority_epoch)?, &log) {
                return Err(TcpError::new("retirement authority changed"));
            }
            if guard.victims_pinned(authority_epoch, &files)
                || !guard.successor_published(&log, authority_epoch)?
            {
                #[cfg(test)]
                {
                    guard.record_victim_pins(&log, authority_epoch, &files);
                    if !guard.victims_pinned(authority_epoch, &files) {
                        for &file in &files {
                            log.record_busy(
                                file,
                                crate::distributed::storage::BusyCause::Other(
                                    "successor not published",
                                ),
                            );
                        }
                    }
                }
                guard.file_maintenance.busy_retirements += 1;
                return Ok(RetirementOutcome::Busy);
            }
            // The victims are clean and the successor exists: keep the
            // counters closed through the revoke and the durable root.
            let target = live_target(&guard, &mut slot)?;
            // A target error above drops the reservation and rolls the
            // counters back; only a resolved target commits.
            reservation.commit();
            if let Some(target) = target
                && let Err(error) =
                    Self::revoke_live_files(&mut guard, target, authority_epoch, &files)
            {
                guard.set_healthy(false);
                return Err(error);
            }
            #[cfg(test)]
            {
                parked = guard.after_revoke.take();
            }
        }
        #[cfg(test)]
        if let Some((entered, resumed)) = parked {
            // Test hook. This runs on an owner control thread, which must not
            // panic: a hook left installed by an early return or a failed
            // assertion has a dropped test end, and that means "do not park".
            if entered.send(()).is_ok() {
                // Err only when the test dropped its resume sender: proceed.
                let _ = resumed.recv();
            }
        }
        let outcome = log
            .authorize_file_retirement(proofs, witness)
            .map_err(TcpError::component)?;
        if outcome == RetirementOutcome::Busy {
            inventory.lock().file_maintenance.busy_retirements += 1;
            return Ok(outcome);
        }
        Self::finish_active_retirement(inventory, lifecycle, &log)?;
        Ok(outcome)
    }

    /// Finish every recorded cleanup of `log`: unlink and directory sync
    /// (no lock), tombstone removal (gate only), then the durable clear.
    pub(in crate::distributed::tcp) fn finish_active_retirement(
        inventory: &Mutex<NodeInventory>,
        lifecycle: &Mutex<LifecycleSlot>,
        log: &Arc<PartitionLog>,
    ) -> Result<(), TcpError> {
        let done = log.finish_file_retirement().map_err(TcpError::component)?;
        if done.is_empty() {
            // Pending entries with no outcome: the pass was deferred (see
            // `FileMaintenanceStats::deferred_retirements`), never lost.
            if !log.pending_file_retirements().is_empty() {
                let mut guard = inventory.lock();
                guard.file_maintenance.deferred_retirements = guard
                    .file_maintenance
                    .deferred_retirements
                    .saturating_add(1);
            }
            return Ok(());
        }
        // Read in its own statement: the inventory guard is dropped before
        // the lifecycle gate is taken (lock order: gate -> inventory).
        let configured = inventory.lock().live_target_configured;
        if configured {
            let mut slot = lifecycle.lock();
            let target = slot
                .as_mut()
                .ok_or_else(|| TcpError::new("live target disappeared"))?;
            finish_tombstones(target, log, &done)?;
        }
        log.clear_retirement_cleanup(&done)
            .map_err(TcpError::component)?;
        let mut guard = inventory.lock();
        let count = u64::try_from(done.len()).unwrap_or(u64::MAX);
        guard.value_wal_unlinks = guard.value_wal_unlinks.saturating_add(count);
        guard.file_maintenance.retired_files =
            guard.file_maintenance.retired_files.saturating_add(count);
        Ok(())
    }

    #[cfg(test)]
    fn record_victim_pins(&self, log: &PartitionLog, epoch: u64, files: &[u64]) {
        use crate::distributed::storage::BusyCause;
        let bytes = self.config.partition.wal_file_bytes;
        for pin in self.live_pins.values() {
            for file_pin in &pin.files {
                let file = file_pin.segment.file_index * bytes;
                if file_pin.segment.epoch == epoch && files.contains(&file) {
                    log.record_busy(file, BusyCause::RecordPin);
                }
            }
        }
    }

    /// Test hook: park the next serving retirement between its revoke and its
    /// retirement root. Nothing marks a victim in that window except the
    /// scheduler's exclusion of exports, so a test can observe it.
    #[cfg(test)]
    pub(in crate::distributed::tcp) fn pause_after_revoke(&mut self) -> RevokeParkTest {
        let (entered, waiting) = std::sync::mpsc::sync_channel(1);
        let (release, resumed) = std::sync::mpsc::sync_channel(1);
        self.after_revoke = Some((entered, resumed));
        (waiting, release)
    }

    /// Test hook: park the next serving retirement after its proofs are
    /// validated and before it closes the victims' counters. A test can then
    /// resolve a victim and observe the close against an unpublished pin.
    #[cfg(test)]
    pub(in crate::distributed::tcp) fn pause_before_serving_reserve(&mut self) -> RevokeParkTest {
        let (entered, waiting) = std::sync::mpsc::sync_channel(1);
        let (release, resumed) = std::sync::mpsc::sync_channel(1);
        self.before_serving_reserve = Some((entered, resumed));
        (waiting, release)
    }

    /// Test hook: park the next serving retirement after it closes the
    /// victims' counters and before it revokes their bindings. A test can then
    /// read a closed victim while its file is still fully mapped.
    #[cfg(test)]
    pub(in crate::distributed::tcp) fn pause_after_serving_reserve(&mut self) -> RevokeParkTest {
        let (entered, waiting) = std::sync::mpsc::sync_channel(1);
        let (release, resumed) = std::sync::mpsc::sync_channel(1);
        self.after_serving_reserve = Some((entered, resumed));
        (waiting, release)
    }

    /// Any record lease on a victim defers the request. Pins on other files
    /// of the stream never block it.
    pub(in crate::distributed::tcp) fn victims_pinned(&self, epoch: u64, files: &[u64]) -> bool {
        let bytes = self.config.partition.wal_file_bytes;
        let victim = |source: u64, file: u64| source == epoch && files.contains(&(file * bytes));
        self.live_pins.values().any(|pin| {
            pin.files
                .iter()
                .any(|file| victim(file.segment.epoch, file.segment.file_index))
        })
    }

    /// Prepared-successor priority: with a live target (permanent per-owner
    /// exports), maintenance takes the lifecycle gate only when the file of
    /// the next grant already has its published binding, so the grant needs
    /// no gate.
    fn successor_published(&self, log: &PartitionLog, epoch: u64) -> Result<bool, TcpError> {
        if !self.live_target_configured {
            return Ok(true);
        }
        let file = log.live_allocator_file().map_err(TcpError::component)?;
        Ok(self.live_bindings.contains_key(&(epoch, file)))
    }
}

/// Revoke-side helper of the retirement paths above. A separate impl block
/// keeps it out of the baselined `inventory.rs`; only this module calls it.
impl NodeInventory {
    /// Revoke the live bindings of `files` in `epoch`. A file without a
    /// binding (never exported, evicted, or revoked by an earlier attempt)
    /// needs no step here.
    fn revoke_live_files<H: InventoryAccess>(
        inventory: &mut H,
        target: &mut LiveTarget,
        epoch: u64,
        files: &[u64],
    ) -> Result<(), TcpError> {
        let bytes = inventory.config.partition.wal_file_bytes;
        let retired = |(binding_epoch, file): &(u64, u64)| {
            *binding_epoch == epoch && files.contains(&(file * bytes))
        };
        let keys: Vec<_> = inventory
            .live_bindings
            .keys()
            .copied()
            .filter(&retired)
            .collect();
        let claimed: Vec<_> = keys
            .iter()
            .filter_map(|key| inventory.live_bindings.remove_entry(key))
            .collect();
        let result = inventory.released(|| revoke_bindings(target, claimed.iter().map(|(_, b)| b)));
        if let Err(error) = result {
            inventory.live_bindings.extend(claimed);
            return Err(error);
        }
        Ok(())
    }
}

/// Finish the retirement of the files `pending` that `log`'s durable root names,
/// as its acknowledgement would: unlink, sync the directory, drop the target
/// tombstones. Repeatable after any crash. The entries stay in the root: the
/// caller clears them or deletes the whole generation.
pub(super) fn finish_pending_files(
    target: Option<&mut LiveTarget>,
    log: &PartitionLog,
    pending: &[crate::distributed::storage::PendingRetirement],
) -> Result<(), TcpError> {
    let Some(target) = target else {
        return log
            .unlink_pending_retirements(pending)
            .map_err(TcpError::component);
    };
    // A superseded subsystem that waits for the deferred teardown can still
    // export one of the files.
    for entry in pending {
        target
            .revoke_unpublished_file(&log.wal_file_path(entry.start))
            .map_err(TcpError::component)?;
    }
    log.unlink_pending_retirements(pending)
        .map_err(TcpError::component)?;
    finish_tombstones(target, log, pending)
}

/// Remove each retired inode's tombstone after its unlink and directory sync.
pub(super) fn finish_tombstones(
    target: &mut LiveTarget,
    log: &PartitionLog,
    done: &[crate::distributed::storage::PendingRetirement],
) -> Result<(), TcpError> {
    for entry in done {
        target
            .finish_retired_file(&log.wal_file_path(entry.start), entry.device, entry.inode)
            .map_err(TcpError::component)?;
    }
    Ok(())
}
