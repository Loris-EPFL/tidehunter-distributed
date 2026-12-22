//! Owner whole-file retirement of dead WAL files (native value watermark).
//!
//! Order for every retired file: durable root (offset retired, exact inode in
//! `cleanup_pending`, seal removed) -> detach from the in-process lookup ->
//! unlink of that inode -> WAL directory sync -> target tombstone cleanup (by
//! the node inventory) -> durable root without the pending entry. A crash at
//! any step either leaves the file in place (no durable decision) or leaves a
//! pending entry that recovery and the next retirement repeat. A different
//! inode at a retired offset, or a retired dirent without its pending entry,
//! is an error, never a permit to unlink.
//!
//! The coordinator decides death with the native two-term watermark
//! `min(relocation callback start, this stream's control-region replay_from)`
//! ([`RetirementWitness`]); the owner rechecks it against its own durable root
//! and its exact file seals. No index root and no reference walk take part.
//!
//! Deferral (bounded): the mapper refuses to detach a file while the writer's
//! open fragment map still covers it (`WouldBlock`, `wal/mapper.rs`
//! `detach_retired_files`; the whole batch waits, nothing is detached). A
//! sealed file that ends exactly at the allocator is in that state: its last
//! fragment map is finalized (`MapFinalized`, `wal/tracker.rs`) when the next
//! fragment gets its first allocation, i.e. at the next lease. The pass then
//! returns no outcomes with `cleanup_pending` still set, counted in
//! `FileMaintenanceStats::deferred_retirements`, and the next pass (any later
//! retirement request, or the repeat of recovery at open) unlinks every
//! pending file. The only wait is therefore the idle case: with no further
//! allocation (a quiet database can stay that way for hours), the last rolled
//! file and every file retired in the same pass stay on disk, durably retired
//! and never reused, until a retirement request after the next lease adoption
//! (adoption only finalizes the map; nothing retries on adoption itself) or
//! reopen. The leak is
//! bounded by the files of one pass (at most 256 per request,
//! `retire_active_files`) and by `MAX_PENDING_RETIREMENTS`, which blocks new
//! authorizations (`Busy`) before it can grow. `deferred_retirements` lives
//! in the engine's inventory stats (`FileMaintenanceStats`, read through
//! `StorageNode::file_maintenance_stats`) and shows the stuck state; it is
//! not exported to the Sui metrics (an open owner item, no new Sui surface
//! here). A
//! partial detach (skip only the writable file) would shrink the window to
//! one file; it needs a change in the native `wal/mapper.rs` and is not made.
//!
//! Lock order: `persistence` -> `state` or `read_admission`. Reservation and
//! rollback hold `persistence` before taking the admission write guard. The
//! lease paths do not wait for persistence while holding admission. The
//! admission write guard is never held across target I/O, root install or
//! unlink. A sealed rollback clears only newly closed, not-yet-retired counters.
use super::*;

/// Local inode identity of one WAL file; bound to the logical `WalFileKey`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WalInode {
    pub device: u64,
    pub inode: u64,
}

/// One file of a retirement decision. Files in a request are sorted by start.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RetireProof {
    pub file_start: u64,
    /// Required for an active-stream file. An older sealed stream may omit it;
    /// the owner then binds the inode it observes at authorization.
    pub inode: Option<WalInode>,
    /// `FileSeal.root_generation` of an active-stream file; `None` only for
    /// an older sealed stream.
    pub seal_generation: Option<u64>,
}

/// Coordinator witness for active-stream victims: the native two-term value
/// watermark `min(relocation callback start, this stream's replay_from)`,
/// from the durable control region and the adopted callback start. The owner
/// rechecks every bound it can compare with its own state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RetirementWitness {
    /// Durable control-region `replay_from` of this stream: every byte below
    /// it is represented by the stored index, so recovery never replays it.
    /// Per stream, never one global term (independent owner offset spaces).
    pub replay_from: u64,
    /// First byte relocation callbacks may still scan in this stream, over
    /// every adopted pass start. Bytes below it hold no live value: a `Keep`
    /// survivor is copied to the serving generation and re-pointed first.
    pub callback_from: u64,
    /// Persisted Version B `CutRecord.live.next` (Native tier); `None` for
    /// the Synchronous tier, which has no B cut.
    pub persisted_cut_next: Option<u64>,
}

/// `Busy` means this request made no durable decision; retry after a later
/// root, roll, unpin or cleanup event, never in a tight loop.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RetirementOutcome {
    Completed,
    Busy,
}

/// What the retirement unlink step found for one pending entry. Both are
/// covered by the same durable `cleanup_pending` record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UnlinkOutcome {
    /// This call removed the exact pending inode.
    Unlinked,
    /// The name was already gone (a repeated step after recovery or retry).
    AlreadyAbsent,
}

/// Result of one authorization: entries newly recorded in a durable root and
/// that root's generation (empty/`None` when it changed nothing).
#[derive(Debug)]
pub(crate) struct Authorized {
    pub(crate) outcome: RetirementOutcome,
    pub(crate) recorded: Vec<PendingRetirement>,
    pub(crate) root_generation: Option<u64>,
}

/// Entries one cleanup clear removed, and the root generation that did it.
#[derive(Debug)]
pub(crate) struct Cleared {
    pub(crate) root_generation: u64,
    pub(crate) removed: Vec<PendingRetirement>,
}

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

/// Test-only crash cuts between the persisted steps. Root install cuts reuse
/// `fail_wal_root` phases 1-3 (before temp write, after temp sync, after
/// rename before directory sync).
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum CrashCut {
    /// Seal root durable, not yet published in memory.
    SealAfterRoot = 1,
    /// Retirement root durable, not yet published in memory.
    RetireAfterRoot = 2,
    /// Published, before the in-process detach.
    BeforeDetach = 3,
    /// Detached, before any unlink.
    BeforeUnlink = 4,
    /// First victim unlinked, the rest not, no directory sync.
    AfterFirstUnlink = 5,
    /// Directory synced, pending entries not yet cleared.
    AfterDirectorySync = 6,
    /// Seal scan done; nothing synced, no root written.
    SealBeforeSync = 7,
    /// Sealed file and directory synced; no root written.
    SealAfterSync = 8,
    /// The seal's file sync fails (an I/O error): the stream must poison.
    SealSyncFails = 9,
}

impl PartitionLog {
    #[cfg(test)]
    pub(crate) fn arm_crash_cut(&self, cut: CrashCut) {
        self.r1_crash.store(cut as u8, Ordering::Release);
    }

    /// Wait until the WAL maintenance threads have handled every allocation
    /// made so far: a tracker round trip (every earlier allocation processed,
    /// its `MapFinalized` sent) followed by a mapper round trip (an empty
    /// detach request is refused with `InvalidInput`, but only after the
    /// mapper dequeued it behind every earlier message). Afterwards a retire
    /// pass sees the final map state, with no sleeps. Call with no unresolved
    /// extent: the latch waits for every allocated position to be processed,
    /// and the writer is borrowed under `state`.
    #[cfg(test)]
    pub(crate) fn quiesce_wal_maps(&self) {
        let state = self.state.lock();
        let Some(writer) = state.writer.as_ref() else {
            return;
        };
        let latch = writer.latch();
        writer.release_latch(latch);
        let refused = writer
            .external_file_preparer()
            .detach_retired_files(Vec::new());
        assert!(refused.is_err(), "an empty detach request is refused");
    }

    /// Park the next serving-stream retirement after its detach and before
    /// its unlinks. Returns (entered, resume).
    #[cfg(test)]
    pub(crate) fn pause_before_unlink(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, started) = std::sync::mpsc::sync_channel(1);
        let (resume, released) = std::sync::mpsc::sync_channel(1);
        *self.before_unlink.lock() = Some((entered, released));
        (started, resume)
    }

    #[cfg(test)]
    pub(super) fn crash_at(&self, cut: CrashCut) -> Result<(), StorageError> {
        if self
            .r1_crash
            .compare_exchange(cut as u8, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Err(StorageError::Invalid("injected seal or retirement crash"));
        }
        Ok(())
    }

    /// Durable seal and pending sets, for tests and the file inventory page.
    pub(crate) fn file_retirement_state(&self) -> (Vec<FileSeal>, Vec<PendingRetirement>) {
        let root = self.state.lock().wal_root.clone();
        root.map_or_else(Default::default, |root| {
            (root.sealed_files.clone(), root.cleanup_pending.clone())
        })
    }

    /// Snapshot of the exact WAL inodes still awaiting target cleanup.
    pub(crate) fn pending_file_retirements(&self) -> Vec<PendingRetirement> {
        let root = self.state.lock().wal_root.clone();
        root.map_or_else(Vec::new, |root| root.cleanup_pending.clone())
    }

    /// Whether a durable retirement root still lists the file at `start` for
    /// cleanup. Reads the root in place: no allocation, unlike
    /// `pending_file_retirements`, so a live export can ask per file.
    pub(crate) fn is_pending_file_retirement(&self, start: u64) -> bool {
        let state = self.state.lock();
        state.wal_root.as_ref().is_some_and(|root| {
            root.cleanup_pending
                .iter()
                .any(|entry| entry.start == start)
        })
    }

    /// Pending entries whose unlink this process's recovery repeated, with
    /// what it found. Returned once; later calls return nothing.
    pub(crate) fn take_recovered_cleanup(&self) -> Vec<(PendingRetirement, UnlinkOutcome)> {
        std::mem::take(&mut *self.recovered_cleanup.lock())
    }

    /// Encoded size of the installed root, for the constant-size tests.
    #[cfg(test)]
    pub(crate) fn wal_root_encoded_len(&self) -> usize {
        let root = self.state.lock().wal_root.clone();
        root.and_then(|root| root.encode().ok())
            .map_or(0, |bytes| bytes.len())
    }

    /// Retire without a target manager: decision, unlink, directory sync and
    /// cleanup clear in one call. The node inventory instead calls the steps
    /// and finishes target tombstones between the directory sync and the clear.
    pub fn retire_proved_files(
        &self,
        proofs: &[RetireProof],
        witness: Option<&RetirementWitness>,
    ) -> Result<RetirementOutcome, StorageError> {
        let (outcome, done) = if self.state.lock().sealed {
            if witness.is_some() {
                return Err(StorageError::Invalid(
                    "older sealed stream retirement takes no watermark witness",
                ));
            }
            let outcome = self.retire_sealed_stream_files(proofs)?;
            // Completed: every pending entry was unlinked and its directory synced.
            let done = if outcome == RetirementOutcome::Completed {
                self.pending_file_retirements()
            } else {
                Vec::new()
            };
            (outcome, done)
        } else {
            let witness = witness.ok_or(StorageError::Invalid(
                "active stream retirement requires the value watermark witness",
            ))?;
            let outcome = self.authorize_file_retirement(proofs, witness)?;
            (outcome, self.finish_file_retirement()?)
        };
        self.clear_retirement_cleanup(&done)?;
        Ok(outcome)
    }

    /// Validate an active-stream retirement against the current root, the
    /// observed inodes and the witness without any durable change. The node
    /// calls this before it revokes any namespace, so a wrong or stale proof
    /// never disables a healthy binding. Seals are only added and the root
    /// windows only grow, so a request valid here stays valid at
    /// `authorize_file_retirement` unless another retirement or the pending
    /// bound intervenes (that call rechecks everything).
    pub(crate) fn precheck_file_retirement(
        &self,
        proofs: &[RetireProof],
        witness: &RetirementWitness,
    ) -> Result<RetirementOutcome, StorageError> {
        let size = self.config().wal_file_bytes;
        check_proof_order(proofs, size)?;
        let observed = self.observe_proofs(proofs)?;
        let current = self.active_retirement_root()?;
        let entries = retirement_entries(&current, proofs, &observed, witness)?;
        #[cfg(test)]
        if pending_outcome(&current, &entries) == RetirementOutcome::Busy {
            for entry in &entries {
                self.record_busy(entry.start, BusyCause::PendingCapacity);
            }
        }
        Ok(pending_outcome(&current, &entries))
    }

    /// Durably authorize sealed files of this active stream. Validates each
    /// proof against the exact durable `FileSeal`, the observed inode and the
    /// witness, then installs a root that retires the offsets, moves their
    /// identities to `cleanup_pending` and drops their seals. Repeating an
    /// already retired file with the same identity is a no-op.
    pub(crate) fn authorize_file_retirement(
        &self,
        proofs: &[RetireProof],
        witness: &RetirementWitness,
    ) -> Result<RetirementOutcome, StorageError> {
        Ok(self
            .authorize_file_retirement_recorded(proofs, witness)?
            .outcome)
    }

    /// `authorize_file_retirement`, also reporting the entries this call
    /// recorded and the generation of the root that made them durable (both
    /// empty/`None` when every proof repeated an already retired file).
    pub(crate) fn authorize_file_retirement_recorded(
        &self,
        proofs: &[RetireProof],
        witness: &RetirementWitness,
    ) -> Result<Authorized, StorageError> {
        let size = self.config().wal_file_bytes;
        check_proof_order(proofs, size)?;
        // Path observations are I/O: take them before any lock.
        let observed = self.observe_proofs(proofs)?;
        #[cfg(test)]
        self.pause_live_at(LivePausePoint::RetirementBeforePersistence);
        let _persistence = self.persistence.lock();
        #[cfg(test)]
        self.pause_live_at(LivePausePoint::RetirementPersistenceLocked);
        let current = self.active_retirement_root()?;
        let entries = retirement_entries(&current, proofs, &observed, witness)?;
        let outcome = pending_outcome(&current, &entries);
        #[cfg(test)]
        if outcome == RetirementOutcome::Busy {
            for entry in &entries {
                self.record_busy(entry.start, BusyCause::PendingCapacity);
            }
        }
        if entries.is_empty() || outcome == RetirementOutcome::Busy {
            return Ok(Authorized {
                outcome,
                recorded: Vec::new(),
                root_generation: None,
            });
        }
        let root = retirement_root(&current, &entries, size)?;
        let root_generation = Some(root.generation);
        self.commit_root(root, CommitStep::Retire)?;
        Ok(Authorized {
            outcome: RetirementOutcome::Completed,
            recorded: entries,
            root_generation,
        })
    }

    fn observe_proofs(
        &self,
        proofs: &[RetireProof],
    ) -> Result<Vec<Option<WalInode>>, StorageError> {
        proofs
            .iter()
            .map(|proof| self.observe_wal_inode(proof.file_start))
            .collect()
    }

    fn active_retirement_root(&self) -> Result<Arc<WalRoot>, StorageError> {
        let state = self.state.lock();
        Self::check_active_retirement_state(&state)?;
        state
            .wal_root
            .clone()
            .ok_or(StorageError::Invalid("request requires WAL replay history"))
    }

    /// Unlink every pending file of this stream and sync the WAL directory.
    /// Returns the entries whose unlink and directory sync are durable; the
    /// caller finishes target tombstones and then clears them. An empty
    /// result with pending entries left means a victim is still mapped
    /// writable on this live mapper; a later call repeats the work.
    pub(crate) fn finish_file_retirement(&self) -> Result<Vec<PendingRetirement>, StorageError> {
        Ok(self
            .finish_file_retirement_outcomes()?
            .into_iter()
            .map(|(entry, _)| entry)
            .collect())
    }

    /// `finish_file_retirement`, also reporting what the unlink of each
    /// entry found (for the ordered R1 evidence stream).
    pub(crate) fn finish_file_retirement_outcomes(
        &self,
    ) -> Result<Vec<(PendingRetirement, UnlinkOutcome)>, StorageError> {
        let (pending, writer) = {
            let state = self.state.lock();
            let Some(root) = state.wal_root.as_ref() else {
                return Ok(Vec::new());
            };
            let writer = state.writer.as_ref().map(WalWriter::external_file_preparer);
            (root.cleanup_pending.clone(), writer)
        };
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        // Pending entries already belong to a durable retirement root. Close
        // all their counters together before the mapper can detach them.
        // The bounded victim walk holds admission only for atomic operations;
        // mapper IPC, unlink and sync run after the guard is released.
        let counters = self
            .wal
            .file_read_pin_counters(pending.iter().map(|entry| entry.start));
        {
            let admission = self.read_admission.write();
            if !*admission {
                return Err(StorageError::Poisoned);
            }
            if !self.wal.file_read_pin_counters_current(&counters)
                || counters
                    .iter()
                    .filter_map(|(_, pins)| pins.as_ref())
                    .any(|pins| pins.load(Ordering::Acquire) & !Wal::READ_PIN_CLOSED != 0)
            {
                return Ok(Vec::new());
            }
            for pins in counters.iter().filter_map(|(_, pins)| pins.as_ref()) {
                // Admission excludes increments; release publishes closure.
                pins.fetch_or(Wal::READ_PIN_CLOSED, Ordering::Release);
            }
        }
        #[cfg(test)]
        self.crash_at(CrashCut::BeforeDetach)?;
        if let Some(detacher) = writer {
            return self.finish_active_retirement(pending, &detacher);
        }
        // No writer or mapper: the registry has no other publisher.
        let size = self.config().wal_file_bytes;
        let mut present = Vec::with_capacity(pending.len());
        let mut outcomes = Vec::with_capacity(pending.len());
        for entry in pending {
            let outcome = if self.check_unlink_target(&entry)? {
                present.push(crate::wal::position::WalFileId::from_u64(
                    entry.start / size,
                ));
                UnlinkOutcome::Unlinked
            } else {
                UnlinkOutcome::AlreadyAbsent
            };
            outcomes.push((entry, outcome));
        }
        #[cfg(test)]
        self.crash_at(CrashCut::BeforeUnlink)?;
        self.wal.retire_files(&present)?;
        if present.is_empty() {
            File::open(&self.path)?.sync_all()?;
        }
        #[cfg(test)]
        self.crash_at(CrashCut::AfterDirectorySync)?;
        Ok(outcomes)
    }

    /// Live mapper: detach through the mapper (its sole publisher), then
    /// unlink and sync here. The mapper never waits for this I/O.
    fn finish_active_retirement(
        &self,
        pending: Vec<PendingRetirement>,
        detacher: &crate::wal::ExternalFilePreparer,
    ) -> Result<Vec<(PendingRetirement, UnlinkOutcome)>, StorageError> {
        let size = self.config().wal_file_bytes;
        let ids: Vec<_> = pending
            .iter()
            .map(|entry| crate::wal::position::WalFileId::from_u64(entry.start / size))
            .collect();
        // The handles stay open until after the unlink; readers holding their
        // own clones keep the inode alive, as Unix unlink allows.
        let _detached = match detacher.detach_retired_files(ids) {
            Ok(detached) => detached,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(Vec::new()),
            Err(error) => return Err(StorageError::Io(error)),
        };
        #[cfg(test)]
        self.crash_at(CrashCut::BeforeUnlink)?;
        #[cfg(test)]
        {
            // No lock is held here: foreground writes must keep going. The
            // wait is bounded so a failing test cannot hang its scope join.
            let pause = self.before_unlink.lock().take();
            if let Some((entered, resume)) = pause {
                let _ = entered.send(());
                let _ = resume.recv_timeout(std::time::Duration::from_secs(120));
            }
        }
        let mut outcomes = Vec::with_capacity(pending.len());
        for (index, entry) in pending.into_iter().enumerate() {
            let mut outcome = UnlinkOutcome::AlreadyAbsent;
            if self.check_unlink_target(&entry)? {
                match fs::remove_file(self.wal_file_path(entry.start)) {
                    Ok(()) => outcome = UnlinkOutcome::Unlinked,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            outcomes.push((entry, outcome));
            #[cfg(test)]
            if index == 0 {
                self.crash_at(CrashCut::AfterFirstUnlink)?;
            }
            #[cfg(not(test))]
            let _ = index;
        }
        File::open(&self.path)?.sync_all()?;
        #[cfg(test)]
        self.crash_at(CrashCut::AfterDirectorySync)?;
        Ok(outcomes)
    }

    /// Durably remove finished entries from `cleanup_pending`. Call only after
    /// their unlink, directory sync and target tombstone cleanup are durable.
    /// Returns the entries this call removed and the generation of the root
    /// that removed them, or `None` when none was still pending.
    pub(crate) fn clear_retirement_cleanup(
        &self,
        done: &[PendingRetirement],
    ) -> Result<Option<Cleared>, StorageError> {
        if done.is_empty() {
            return Ok(None);
        }
        let _persistence = self.persistence.lock();
        let current = self
            .state
            .lock()
            .wal_root
            .clone()
            .ok_or(StorageError::Invalid("request requires WAL replay history"))?;
        let mut root = WalRoot::clone(&current);
        root.cleanup_pending.retain(|entry| !done.contains(entry));
        if root.cleanup_pending.len() == current.cleanup_pending.len() {
            return Ok(None);
        }
        root.generation = root
            .generation
            .checked_add(1)
            .ok_or(StorageError::Capacity)?;
        let cleared = Cleared {
            root_generation: root.generation,
            removed: current
                .cleanup_pending
                .iter()
                .filter(|entry| done.contains(entry))
                .copied()
                .collect(),
        };
        self.commit_root(root, CommitStep::Clear)?;
        Ok(Some(cleared))
    }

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
        #[cfg(test)]
        self.pause_live_at(LivePausePoint::RetirementBeforePersistence);
        let persistence = self.persistence.lock();
        #[cfg(test)]
        self.pause_live_at(LivePausePoint::RetirementPersistenceLocked);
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
            #[cfg(test)]
            for entry in &entries {
                self.record_busy(entry.start, BusyCause::PendingCapacity);
            }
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
            let current = self.wal.file_read_pin_counters_current(&counters);
            #[cfg(test)]
            if !current {
                for &file in &reservation.files {
                    self.record_busy(file, BusyCause::Other("pin counters changed"));
                }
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
                            #[cfg(test)]
                            if pinned {
                                self.record_busy(start, BusyCause::RecordPin);
                            } else if closed {
                                self.record_busy(start, BusyCause::Other("counter closed"));
                            }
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
            #[cfg(test)]
            self.crash_at(CrashCut::RetireAfterRoot)?;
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
        #[cfg(test)]
        if self.fail_wal_retire.swap(false, Ordering::AcqRel) {
            return Err(StorageError::Invalid("injected crash before WAL unlink"));
        }
        #[cfg(test)]
        self.crash_at(CrashCut::BeforeUnlink)?;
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
        #[cfg(test)]
        self.crash_at(CrashCut::AfterDirectorySync)?;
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

    pub(crate) fn retire_sealed_stream_files(
        &self,
        proofs: &[RetireProof],
    ) -> Result<RetirementOutcome, StorageError> {
        if proofs.is_empty() {
            return Ok(RetirementOutcome::Completed);
        }
        let Some(reservation) = self.reserve_sealed_retirement(proofs)? else {
            return Ok(RetirementOutcome::Busy);
        };
        self.finish_sealed_retirement(reservation)
    }

    fn check_active_retirement_state(state: &State) -> Result<(), StorageError> {
        let live = state.live && !state.is_sealing();
        if state.sealed || state.writer.is_none() || !live {
            return Err(StorageError::Invalid(
                "active retirement requires the serving live stream",
            ));
        }
        if state.poison.is_some() {
            return Err(StorageError::Poisoned);
        }
        Ok(())
    }

    /// Install `root` with `persistence` held and `state` released during the
    /// syncs, then publish it. A failed install after its rename may have
    /// made the root durable: fail-stop the stream and require recovery.
    pub(super) fn commit_root(&self, root: WalRoot, step: CommitStep) -> Result<(), StorageError> {
        if let Err(error) = self.install_wal_root(&root) {
            self.state.lock().poison = Some(WriterPoison::Fatal);
            return Err(error);
        }
        #[cfg(test)]
        {
            let cut = match step {
                CommitStep::Seal => Some(CrashCut::SealAfterRoot),
                CommitStep::Retire => Some(CrashCut::RetireAfterRoot),
                CommitStep::Clear => None,
            };
            if let Some(cut) = cut
                && let Err(error) = self.crash_at(cut)
            {
                self.state.lock().poison = Some(WriterPoison::Fatal);
                return Err(error);
            }
        }
        let _ = step;
        self.state.lock().wal_root = Some(Arc::new(root));
        Ok(())
    }

    /// Canonical path of the WAL file at `start`, exactly as live segments
    /// and target markers name it.
    pub(crate) fn wal_file_path(&self, start: u64) -> PathBuf {
        self.config().layout().wal_file_name(
            &self.path,
            crate::wal::position::WalFileId::from_u64(start / self.config().wal_file_bytes),
        )
    }

    /// The inode the WAL path names now, or `None` when the name is absent.
    pub(super) fn observe_wal_inode(&self, start: u64) -> Result<Option<WalInode>, StorageError> {
        match fs::symlink_metadata(self.wal_file_path(start)) {
            Ok(metadata) if metadata.file_type().is_file() => Ok(Some(WalInode {
                device: metadata.dev(),
                inode: metadata.ino(),
            })),
            Ok(_) => Err(StorageError::Invalid("WAL path is not a regular file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Whether the exact pending inode still needs an unlink. Another inode
    /// at the path is never deleted.
    fn check_unlink_target(&self, entry: &PendingRetirement) -> Result<bool, StorageError> {
        match self.observe_wal_inode(entry.start)? {
            None => Ok(false),
            Some(found) if found.device == entry.device && found.inode == entry.inode => Ok(true),
            Some(_) => Err(StorageError::Invalid(
                "retired WAL path names another inode",
            )),
        }
    }
}

/// Which root writer installed a root; selects the test crash cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CommitStep {
    /// Only the lease-logical seal (NVMe-oF live streams) installs a seal.
    Seal,
    Retire,
    Clear,
}

fn check_proof_order(proofs: &[RetireProof], size: u64) -> Result<(), StorageError> {
    if proofs.len() > retired_files::MAX_PENDING_RETIREMENTS
        || proofs
            .windows(2)
            .any(|pair| pair[0].file_start >= pair[1].file_start)
        || proofs.iter().any(|proof| {
            !proof.file_start.is_multiple_of(size) || proof.file_start.checked_add(size).is_none()
        })
    {
        return Err(StorageError::Invalid(
            "retirement proofs are unsorted, misaligned or exceed the bound",
        ));
    }
    Ok(())
}

/// An already retired file may repeat only with its own identity.
fn check_repeated_retirement(
    root: &WalRoot,
    proof: &RetireProof,
    observed: Option<WalInode>,
) -> Result<(), StorageError> {
    let pending = root
        .cleanup_pending
        .binary_search_by_key(&proof.file_start, |entry| entry.start)
        .ok()
        .map(|index| root.cleanup_pending[index]);
    let recorded = pending.map(|entry| WalInode {
        device: entry.device,
        inode: entry.inode,
    });
    let conflicting = |inode: Option<WalInode>| {
        inode.is_some_and(|inode| recorded.is_none_or(|recorded| recorded != inode))
    };
    if conflicting(observed) || (recorded.is_some() && conflicting(proof.inode)) {
        return Err(StorageError::Invalid(
            "retired WAL offset names a different inode",
        ));
    }
    Ok(())
}

/// Pending entries newly authorized by `proofs` (sorted, not yet retired).
/// Every proof must match its exact durable seal, the observed inode and the
/// witness; an already retired file may repeat only with its own identity.
fn retirement_entries(
    current: &WalRoot,
    proofs: &[RetireProof],
    observed: &[Option<WalInode>],
    witness: &RetirementWitness,
) -> Result<Vec<PendingRetirement>, StorageError> {
    let mut entries = Vec::with_capacity(proofs.len());
    for (proof, observed) in proofs.iter().zip(observed.iter().copied()) {
        if current.retired.contains(proof.file_start) {
            check_repeated_retirement(current, proof, observed)?;
            continue;
        }
        let seal = current
            .sealed_files
            .binary_search_by_key(&proof.file_start, |seal| seal.start)
            .map(|index| current.sealed_files[index])
            .map_err(|_| StorageError::Invalid("retirement proof has no durable file seal"))?;
        let identity = WalInode {
            device: seal.device,
            inode: seal.inode,
        };
        if proof.seal_generation != Some(seal.root_generation) || proof.inode != Some(identity) {
            return Err(StorageError::Invalid(
                "retirement proof differs from the durable file seal",
            ));
        }
        if observed != Some(identity) {
            return Err(StorageError::Invalid(
                "WAL path no longer names the sealed inode",
            ));
        }
        check_witness(&seal, witness)?;
        entries.push(PendingRetirement {
            start: seal.start,
            device: seal.device,
            inode: seal.inode,
            seal_generation: Some(seal.root_generation),
        });
    }
    Ok(entries)
}

/// `Busy` when the new entries would exceed the bounded pending set.
fn pending_outcome(current: &WalRoot, entries: &[PendingRetirement]) -> RetirementOutcome {
    if current.cleanup_pending.len() + entries.len() > retired_files::MAX_PENDING_RETIREMENTS {
        RetirementOutcome::Busy
    } else {
        RetirementOutcome::Completed
    }
}

/// Owner-side recheck of the coordinator witness for one sealed file. Only the
/// two watermark terms are rechecked: the owner has no position root and no
/// reference information, exactly as native's `Wal::gc` has none.
fn check_witness(seal: &FileSeal, witness: &RetirementWitness) -> Result<(), StorageError> {
    let end = seal.end;
    // The two watermark terms are independent proofs: `replay_from` says the
    // durable index represents the bytes, `callback_from` says relocation
    // already copied every live value out of them.
    let windows = end <= witness.replay_from && end <= witness.callback_from;
    let sequences = seal
        .last_batch_sequence
        .is_none_or(|last| witness.persisted_cut_next.is_none_or(|next| last < next));
    if !windows || !sequences {
        return Err(StorageError::Invalid(
            "retirement witness does not cover the sealed file",
        ));
    }
    Ok(())
}

/// Root that retires `entries` (sorted, not yet retired): offsets enter the
/// retired intervals, identities enter `cleanup_pending`, seals leave.
fn retirement_root(
    current: &WalRoot,
    entries: &[PendingRetirement],
    size: u64,
) -> Result<WalRoot, StorageError> {
    let starts: Vec<u64> = entries.iter().map(|entry| entry.start).collect();
    let mut root = WalRoot::clone(current);
    root.retired.insert_authorized_batch(&starts, size)?;
    root.sealed_files
        .retain(|seal| starts.binary_search(&seal.start).is_err());
    root.cleanup_pending.extend_from_slice(entries);
    root.cleanup_pending
        .sort_unstable_by_key(|entry| entry.start);
    root.generation = root
        .generation
        .checked_add(1)
        .ok_or(StorageError::Capacity)?;
    Ok(root)
}

/// Every retired dirent present at recovery must be the exact inode of a
/// durable pending entry. `present` holds sorted `(start, device, inode)`.
pub(super) fn check_retired_dirents(
    pending: &[PendingRetirement],
    present: &[(u64, u64, u64)],
) -> Result<(), StorageError> {
    for &(start, device, inode) in present {
        let matches = pending
            .binary_search_by_key(&start, |entry| entry.start)
            .is_ok_and(|index| pending[index].device == device && pending[index].inode == inode);
        if !matches {
            return Err(StorageError::Invalid(
                "retired WAL file without its pending cleanup identity",
            ));
        }
    }
    Ok(())
}
