//! Retirement reservations: the read-pin counters of the victims are closed
//! before any target binding is revoked.

use super::*;

/// Serializes a sealed retirement while its target bindings are revoked.
/// Drop reopens only newly reserved files unless root installation began.
/// A serving-stream retirement reservation: the victims' per-file read-pin
/// counters are closed under the read-admission write lock before the pin
/// check and the revoke. A resolve that already incremented a counter makes
/// this reservation `Busy` (its pin is not published yet, so `victims_pinned`
/// cannot see it); a resolve that starts after the close fails in `live_lease`
/// with `NotFound`. Dropping without [`Self::commit`] reopens the counters.
///
/// Lock order: the caller holds the log's `serving_retirement` mutex from the
/// reservation through commit or rollback. `read_admission` is a leaf below the
/// lifecycle and inventory locks. Its takers (`live_lease`,
/// `pin_file_for_test`) never take either while holding it, so a rollback that
/// runs while those guards are held cannot cycle.
pub(crate) struct ServingRetirement<'a> {
    log: &'a PartitionLog,
    closed: Vec<Arc<std::sync::atomic::AtomicUsize>>,
    committed: bool,
}

impl ServingRetirement<'_> {
    /// Keep the counters closed: the victims are being revoked and unlinked.
    pub(crate) fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for ServingRetirement<'_> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let _admission = self.log.read_admission.write();
        for counter in &self.closed {
            counter.fetch_and(!Wal::READ_PIN_CLOSED, Ordering::Release);
        }
    }
}

pub(crate) struct SealedRetirement<'a> {
    log: &'a PartitionLog,
    _persistence: parking_lot::MutexGuard<'a, ()>,
    current: Arc<WalRoot>,
    entries: Vec<PendingRetirement>,
    files: Vec<u64>,
    rollback: Vec<Arc<std::sync::atomic::AtomicUsize>>,
    root_started: bool,
}

impl SealedRetirement<'_> {
    pub(crate) fn files(&self) -> &[u64] {
        &self.files
    }
}

impl Drop for SealedRetirement<'_> {
    fn drop(&mut self) {
        if !self.root_started {
            let _admission = self.log.read_admission.write();
            for pins in &self.rollback {
                pins.fetch_and(!Wal::READ_PIN_CLOSED, Ordering::Release);
            }
        }
    }
}

impl PartitionLog {
    /// Serialize a serving-stream retirement from its reservation through
    /// commit or rollback. A second pass cannot observe a counter closed by an
    /// uncommitted pass, because that pass still holds this mutex.
    pub(crate) fn lock_serving_retirement(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.serving_retirement.lock()
    }

    /// Reserve the serving-stream victims: under the read-admission write
    /// lock, verify and close their per-file read-pin counters. `None` means a
    /// victim is pinned, already closed, or the counter identity changed; the
    /// caller answers `Busy`. The caller holds
    /// [`Self::lock_serving_retirement`], so a counter it finds closed belongs
    /// to a committed pass.
    pub(crate) fn reserve_serving_retirement(
        &self,
        files: &[u64],
    ) -> Result<Option<ServingRetirement<'_>>, StorageError> {
        let admission = self.read_admission.write();
        if !*admission {
            return Err(StorageError::Poisoned);
        }
        let counters = self.wal.file_read_pin_counters(files.iter().copied());
        if !self.wal.file_read_pin_counters_current(&counters) {
            return Ok(None);
        }
        let mut closed: Vec<Arc<std::sync::atomic::AtomicUsize>> =
            Vec::with_capacity(counters.len());
        for (_, pins) in &counters {
            let Some(pins) = pins else {
                // No counter: `live_lease` cannot pin this file either.
                continue;
            };
            let value = pins.load(Ordering::Acquire);
            if value & !Wal::READ_PIN_CLOSED != 0 {
                for counter in &closed {
                    counter.fetch_and(!Wal::READ_PIN_CLOSED, Ordering::Release);
                }
                return Ok(None);
            }
            if value & Wal::READ_PIN_CLOSED != 0 {
                // The retirement mutex serializes passes, so this counter was
                // closed by a pass that committed. A repeated proof of a
                // retired file must not answer `Busy`.
                continue;
            }
            let previous = pins.fetch_or(Wal::READ_PIN_CLOSED, Ordering::Release);
            if previous & Wal::READ_PIN_CLOSED != 0 {
                for counter in &closed {
                    counter.fetch_and(!Wal::READ_PIN_CLOSED, Ordering::Release);
                }
                pins.fetch_and(!Wal::READ_PIN_CLOSED, Ordering::Release);
                return Ok(None);
            }
            closed.push(Arc::clone(pins));
        }
        Ok(Some(ServingRetirement {
            log: self,
            closed,
            committed: false,
        }))
    }

    /// Reserve all sealed victims before any target binding is revoked.
    /// The persistence guard serializes reservations and root updates; the
    /// admission guard covers only the bounded counter walk.
    pub(crate) fn reserve_sealed_retirement(
        &self,
        proofs: &[RetireProof],
    ) -> Result<Option<SealedRetirement<'_>>, StorageError> {
        let size = self.config().wal_file_bytes;
        check_proof_order(proofs, size)?;
        if proofs.iter().any(|proof| proof.seal_generation.is_some()) {
            return Err(StorageError::Invalid(
                "older sealed stream files carry no file seal",
            ));
        }
        self.hooks.retirement_before_persistence();
        let persistence = self.persistence.lock();
        self.hooks.retirement_persistence_locked();
        let current = {
            let state = self.state.lock();
            if state.poison.is_some() {
                return Err(StorageError::Poisoned);
            }
            if !state.sealed || state.writer.is_some() {
                return Err(StorageError::Invalid(
                    "retirement requires healthy sealed storage",
                ));
            }
            state
                .wal_root
                .clone()
                .ok_or(StorageError::Invalid("request requires WAL replay history"))?
        };
        let inventory_end = highest_wal_end(&self.path, self.config())?.max(current.retired.end());
        let mut entries = Vec::with_capacity(proofs.len());
        for proof in proofs {
            if proof.file_start >= inventory_end {
                return Err(StorageError::Invalid(
                    "retirement outside registered WAL inventory",
                ));
            }
            let observed = self.observe_wal_inode(proof.file_start)?;
            if current.retired.contains(proof.file_start) {
                check_repeated_retirement(&current, proof, observed)?;
                continue;
            }
            let observed = observed.ok_or(StorageError::Invalid("unexplained missing WAL file"))?;
            if proof.inode.is_some_and(|inode| inode != observed) {
                return Err(StorageError::Invalid(
                    "retirement proof differs from the WAL inode",
                ));
            }
            entries.push(PendingRetirement {
                start: proof.file_start,
                device: observed.device,
                inode: observed.inode,
                seal_generation: None,
            });
        }
        if current.cleanup_pending.len() + entries.len() > retired_files::MAX_PENDING_RETIREMENTS {
            self.hooks
                .retirement_over_capacity(self.config().inventory.epoch, &entries);
            return Ok(None);
        }
        let mut files: Vec<u64> = proofs.iter().map(|proof| proof.file_start).collect();
        files.extend(current.cleanup_pending.iter().map(|entry| entry.start));
        files.sort_unstable();
        files.dedup();
        let counters = self.wal.file_read_pin_counters(files.iter().copied());
        let mut reservation = SealedRetirement {
            log: self,
            _persistence: persistence,
            current,
            entries,
            rollback: Vec::with_capacity(counters.len()),
            files,
            root_started: false,
        };
        {
            let admission = self.read_admission.write();
            if !*admission {
                return Err(StorageError::Poisoned);
            }
            let epoch = self.config().inventory.epoch;
            let current = self.wal.file_read_pin_counters_current(&counters);
            if !current {
                self.hooks.pin_counters_changed(epoch, &reservation.files);
            }
            if !current
                || counters
                    .iter()
                    .zip(&reservation.files)
                    .any(|((_, pins), &start)| {
                        pins.as_ref().is_some_and(|pins| {
                            let value = pins.load(Ordering::Acquire);
                            let pinned = value & !Wal::READ_PIN_CLOSED != 0;
                            let closed = value & Wal::READ_PIN_CLOSED != 0
                                && !reservation.current.retired.contains(start);
                            self.hooks.victim_checked(epoch, start, pinned, closed);
                            pinned || closed
                        })
                    })
            {
                return Ok(None);
            }
            for ((_, pins), &start) in counters.iter().zip(&reservation.files) {
                if let Some(pins) = pins {
                    let previous = pins.fetch_or(Wal::READ_PIN_CLOSED, Ordering::Release);
                    if previous & Wal::READ_PIN_CLOSED == 0
                        && !reservation.current.retired.contains(start)
                    {
                        reservation.rollback.push(Arc::clone(pins));
                    }
                }
            }
        }
        Ok(Some(reservation))
    }

    /// Install the durable retirement root for reserved sealed victims without
    /// unlinking. The caller revokes archive namespaces, then calls
    /// `unlink_pending_retirements`.
    pub(crate) fn install_sealed_retirement_root(
        &self,
        mut reservation: SealedRetirement<'_>,
    ) -> Result<Vec<PendingRetirement>, StorageError> {
        let size = self.config().wal_file_bytes;
        let pending = if reservation.entries.is_empty() {
            reservation.root_started = true;
            reservation.current.cleanup_pending.clone()
        } else {
            let root = retirement_root(&reservation.current, &reservation.entries, size)?;
            // A failed install may have renamed the root. Keep files closed and
            // fail the owner until recovery resolves that ambiguous boundary.
            reservation.root_started = true;
            if let Err(error) = self.install_wal_root(&root) {
                self.state.lock().poison = Some(WriterPoison::Fatal);
                *self.read_admission.write() = false;
                return Err(error);
            }
            self.hooks.retire_root_installed()?;
            let pending = root.cleanup_pending.clone();
            self.state.lock().wal_root = Some(Arc::new(root));
            pending
        };
        Ok(pending)
    }

    /// Unlink the pending files of an installed sealed retirement root.
    pub(crate) fn unlink_pending_retirements(
        &self,
        pending: &[PendingRetirement],
    ) -> Result<(), StorageError> {
        let size = self.config().wal_file_bytes;
        self.hooks.before_sealed_unlink()?;
        let mut present = Vec::with_capacity(pending.len());
        for entry in pending {
            if self.check_unlink_target(entry)? {
                present.push(crate::wal::position::WalFileId::from_u64(
                    entry.start / size,
                ));
            }
        }
        self.wal.retire_files(&present)?;
        if present.is_empty() && !pending.is_empty() {
            File::open(&self.path)?.sync_all()?;
        }
        self.hooks.retirement_after_unlink();
        self.hooks.after_directory_sync()?;
        Ok(())
    }

    /// Commit a reserved sealed retirement, then unlink its pending files.
    pub(crate) fn finish_sealed_retirement(
        &self,
        reservation: SealedRetirement<'_>,
    ) -> Result<RetirementOutcome, StorageError> {
        let pending = self.install_sealed_retirement_root(reservation)?;
        self.unlink_pending_retirements(&pending)?;
        Ok(RetirementOutcome::Completed)
    }

}
