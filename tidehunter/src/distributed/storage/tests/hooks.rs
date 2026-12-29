//! The hooks of test builds: what a log reports, and what a test arms to
//! pause or fail it.
#![allow(clippy::unwrap_used, reason = "test builds only")]

use super::file_retirement::CommitStep;
use super::test_access::events::{
    BusyCause, BusyEvent, BusyEvents, CrashCut, LivePausePoint, LiveTestDiagnostics,
    LiveTestExport, LiveTestLeaseTiming,
};
use super::wal_replay::{DecodedGroup, ROOT, RecoveryRead, WalRoot};
use super::*;
use crate::distributed::nvmeof::live_storage::{LiveReadPin, LiveWriteExtent};
use crate::distributed::tcp::LeaseProfile;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize};
use std::sync::mpsc::{Receiver, SyncSender};

type LivePauseHook = (LivePausePoint, SyncSender<()>, Receiver<()>);

/// One-shot pause: the paused path sends on the first half when it arrives and
/// resumes when the test sends on the second.
type TestPause = Mutex<Option<(SyncSender<()>, Receiver<()>)>>;

fn arm(pause: &TestPause) -> (Receiver<()>, SyncSender<()>) {
    let (entered, started) = std::sync::mpsc::sync_channel(1);
    let (resume, released) = std::sync::mpsc::sync_channel(1);
    *pause.lock() = Some((entered, released));
    (started, resume)
}

/// Parks on an armed pause. The wait is bounded so a failing test cannot hang
/// its scope join.
fn park_bounded(pause: &TestPause) {
    let armed = pause.lock().take();
    if let Some((entered, resume)) = armed {
        let _ = entered.send(());
        let _ = resume.recv_timeout(Duration::from_secs(120));
    }
}

/// One armed persist pause. A persist can cover less than the appended end a
/// test is waiting for (a root-only catch-up, a lease namespace sync that runs
/// before any bytes are granted, or another writer's earlier persist), so a
/// covering pause names the captured appended end at which it fires and stays
/// armed below it.
struct PersistPause {
    entered: SyncSender<()>,
    resume: Receiver<()>,
    covering_appended: u64,
}

/// The persist-scope pause slot: one armed pause at a time.
#[derive(Default)]
pub(super) struct PersistPauseSlot(Mutex<Option<PersistPause>>);

impl PersistPauseSlot {
    /// Arms a pause that fires only for a persist whose captured appended end
    /// is at least `covering_appended`; `0` pauses the next persist.
    fn arm(&self, covering_appended: u64) -> (Receiver<()>, SyncSender<()>) {
        let (entered, started) = std::sync::mpsc::sync_channel(1);
        let (resume, released) = std::sync::mpsc::sync_channel(1);
        *self.0.lock() = Some(PersistPause {
            entered,
            resume: released,
            covering_appended,
        });
        (started, resume)
    }

    /// Arms a "next persist" pause from a caller-owned pair.
    pub(super) fn arm_raw(&self, entered: SyncSender<()>, resume: Receiver<()>) {
        *self.0.lock() = Some(PersistPause {
            entered,
            resume,
            covering_appended: 0,
        });
    }

    /// Takes the pause when this persist captured `appended_end`. A persist
    /// below the armed bound leaves it armed for the covering one.
    fn take_covering(&self, appended_end: u64) -> Option<PersistPause> {
        let mut slot = self.0.lock();
        match slot.as_ref() {
            Some(pause) if pause.covering_appended <= appended_end => slot.take(),
            _ => None,
        }
    }
}

#[derive(Default)]
pub(super) struct LogHooks {
    pub(super) busy_events: Mutex<BusyEvents>,
    pub(super) replay_decodes: AtomicU64,
    /// Bytes read from WAL files by recovery and page scans.
    pub(super) scan_read_bytes: AtomicU64,
    /// Directory reads that list WAL files, and the file `stat`s of the
    /// archive listing. Relaxed: test counters, they order nothing.
    listing_scans: AtomicU64,
    listing_stats: AtomicU64,
    pub(super) fail_wal_root: AtomicU8,
    pub(super) fail_wal_retire: AtomicBool,
    crash_cut: AtomicU8,
    /// Pause after the retirement detach, before the unlinks (no lock held).
    before_unlink: TestPause,
    /// Pause before a seal's file sync (no lock held).
    before_seal_sync: TestPause,
    pub(super) before_persist: PersistPauseSlot,
    fail_persist: AtomicBool,
    fail_live_progress: AtomicBool,
    failed_live_progress: AtomicBool,
    syncer_persist_hold_reached: AtomicBool,
    fail_appended_persist: AtomicBool,
    failed_appended_persist: AtomicBool,
    pub(super) fail_namespace_persist: AtomicBool,
    // Every grant prepares its file, so a test can hold a lease there.
    unready_grants: AtomicBool,
    // Test handshake owner: the selected live operation; capacity one in each
    // direction, blocking send/recv, dropping either peer unblocks shutdown.
    live_pause: Mutex<Option<LivePauseHook>>,
    pub(super) fail_after_live_publish: AtomicBool,
}

/// Hooks that live under the log's state lock.
#[derive(Default)]
pub(super) struct StateHooks {
    /// Every batch this handle adopted or recovered, with its frame end.
    pub(super) published: Vec<(AppendedBatch, u64)>,
    pub(super) diagnostics: LiveTestDiagnostics,
}

/// Hooks of one extent's adoption round gate.
#[derive(Default)]
pub(super) struct RoundHooks {
    pub(super) active: Arc<AtomicUsize>,
    pub(super) maximum_active: Arc<AtomicUsize>,
}

/// Where a batch lies in its frame.
#[derive(Clone, Copy)]
pub(super) struct BatchExtent {
    /// Offset of the batch header from the start of the frame.
    offset: u32,
    /// The batch header and its records, without padding.
    len: u32,
}

impl BatchExtent {
    pub(super) fn new(offset: u32, len: u32) -> Self {
        Self { offset, len }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Stopwatch(Instant);

impl Stopwatch {
    pub(super) fn start() -> Self {
        Self(Instant::now())
    }

    pub(super) fn elapsed_ns(self) -> u64 {
        duration_ns(self.0.elapsed())
    }
}

thread_local! {
    // Recovery runs on the calling thread, so a thread-local hook is deterministic.
    static READ_FAULT: std::cell::Cell<Option<(RecoveryRead, u64)>> =
        const { std::cell::Cell::new(None) };
}

/// Replace the result of the next `read` at WAL `offset` on this thread with
/// EIO. The faulted reads are on live streams, which need the NVMe-oF feature.
pub(crate) fn inject_read_fault(read: RecoveryRead, offset: u64) {
    READ_FAULT.with(|slot| slot.set(Some((read, offset))));
}

/// The failure that replaces the result of a recovery read, if any.
pub(super) fn read_fault(read: RecoveryRead, offset: u64) -> Option<StorageError> {
    if READ_FAULT.with(|slot| slot.get()) != Some((read, offset)) {
        return None;
    }
    READ_FAULT.with(|slot| slot.set(None));
    Some(StorageError::Io(io::Error::from_raw_os_error(libc::EIO)))
}

impl LogHooks {
    fn record_busy(&self, epoch: u64, file: u64, cause: BusyCause) {
        self.busy_events
            .lock()
            .record(BusyEvent { epoch, file, cause });
    }

    /// Take the armed hook of `point`, if any. The caller runs it, so it can
    /// record that the armed point engaged before it blocks.
    fn take_live_pause(&self, point: LivePausePoint) -> Option<LivePauseHook> {
        let mut slot = self.live_pause.lock();
        if slot.as_ref().is_some_and(|hook| hook.0 == point) {
            slot.take()
        } else {
            None
        }
    }

    fn run_live_pause(hook: LivePauseHook) {
        let (_, entered, resume) = hook;
        let _ = entered.send(());
        let _ = resume.recv();
    }

    fn pause(&self, point: LivePausePoint) {
        if let Some(hook) = self.take_live_pause(point) {
            Self::run_live_pause(hook);
        }
    }

    fn crash_at(&self, cut: CrashCut) -> Result<(), StorageError> {
        if self
            .crash_cut
            .compare_exchange(cut as u8, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Err(StorageError::Invalid("injected seal or retirement crash"));
        }
        Ok(())
    }

    pub(super) fn scan_snapshot(&self) {
        self.pause(LivePausePoint::ScanSnapshot);
    }

    pub(super) fn validate_unlocked(&self) {
        self.pause(LivePausePoint::ValidateUnlocked);
    }

    pub(super) fn round_read(&self) {
        self.pause(LivePausePoint::RoundRead);
    }

    pub(super) fn validated_before_publish(&self) {
        self.pause(LivePausePoint::ValidatedBeforePublish);
    }

    pub(super) fn after_frame(&self) {
        self.pause(LivePausePoint::AfterFrame);
    }

    pub(super) fn close_suffix(&self) {
        self.pause(LivePausePoint::CloseSuffix);
    }

    pub(super) fn lease_waiting_for_persistence(&self) {
        self.pause(LivePausePoint::LeaseWaitingForPersistence);
    }

    pub(super) fn lease_preparing_file(&self) {
        self.pause(LivePausePoint::LeasePreparingFile);
    }

    pub(super) fn prepare_before_publish(&self) {
        self.pause(LivePausePoint::PrepareBeforePublish);
    }

    pub(super) fn cold_read_before_pin(&self) {
        self.pause(LivePausePoint::ColdReadBeforePin);
    }

    pub(super) fn cold_read_after_pin(&self) {
        self.pause(LivePausePoint::ColdReadAfterPin);
    }

    pub(super) fn read_pin_before_increment(&self) {
        self.pause(LivePausePoint::ReadPinBeforeIncrement);
    }

    /// Hold point of the adoption-triggered persist: the copies are adopted,
    /// nothing is persisted yet, no lock is held. The flag is set only when the
    /// armed hook is taken, so it proves this pass engaged the hold.
    pub(super) fn syncer_before_persist(&self) {
        if let Some(hook) = self.take_live_pause(LivePausePoint::SyncerBeforePersist) {
            self.syncer_persist_hold_reached
                .store(true, Ordering::Release);
            Self::run_live_pause(hook);
        }
    }

    pub(super) fn appended_persistence_locked(&self) {
        self.pause(LivePausePoint::AppendedPersistenceLocked);
    }

    pub(super) fn before_persist(&self, appended_end: u64) {
        if let Some(pause) = self.before_persist.take_covering(appended_end) {
            let _ = pause.entered.send(());
            let _ = pause.resume.recv();
        }
    }

    pub(super) fn retirement_before_persistence(&self) {
        self.pause(LivePausePoint::RetirementBeforePersistence);
    }

    pub(super) fn retirement_persistence_locked(&self) {
        self.pause(LivePausePoint::RetirementPersistenceLocked);
    }

    pub(super) fn retirement_after_unlink(&self) {
        self.pause(LivePausePoint::RetirementAfterUnlink);
    }

    pub(super) fn persist_fails(&self) -> bool {
        let fail_appended = self.fail_appended_persist.swap(false, Ordering::AcqRel);
        if fail_appended {
            self.failed_appended_persist.store(true, Ordering::Release);
        }
        self.fail_persist.swap(false, Ordering::AcqRel) || fail_appended
    }

    pub(super) fn namespace_persist_fails(&self) -> bool {
        self.fail_namespace_persist.swap(false, Ordering::AcqRel)
    }

    pub(super) fn boundary(&self, name: &'static str) {
        crate::failpoints::write_model::boundary(name);
    }

    pub(super) fn after_live_publish(&self) -> Result<(), StorageError> {
        // AcqRel consumes the one-shot test fault published by its Release store.
        if self.fail_after_live_publish.swap(false, Ordering::AcqRel) {
            return Err(StorageError::Unknown(WalError::Io(io::Error::other(
                "injected crash after live reference publication",
            ))));
        }
        Ok(())
    }

    pub(super) fn grant_ready(&self, ready: bool) -> bool {
        ready && !self.unready_grants.load(Ordering::Relaxed)
    }

    pub(super) fn before_root_install(
        &self,
        path: &Path,
        root: &WalRoot,
    ) -> Result<(), StorageError> {
        let fail = self
            .fail_wal_root
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |phase| {
                (1..=3).contains(&phase).then_some(0)
            })
            .unwrap_or(0);
        if fail == 1 {
            return Err(StorageError::Invalid(
                "injected crash before WAL root write",
            ));
        }
        if fail == 2 || fail == 3 {
            let temporary = path.join(format!(".{ROOT}.pending"));
            let mut file = File::create(&temporary)?;
            file.write_all(&root.encode()?)?;
            file.sync_all()?;
            if fail == 3 {
                fs::rename(temporary, path.join(ROOT))?;
            }
            return Err(StorageError::Invalid(
                "injected crash during WAL root rename",
            ));
        }
        Ok(())
    }

    pub(super) fn root_installed(&self, step: CommitStep) -> Result<(), StorageError> {
        match step {
            CommitStep::Seal => self.crash_at(CrashCut::SealAfterRoot),
            CommitStep::Retire => self.crash_at(CrashCut::RetireAfterRoot),
            CommitStep::Clear => Ok(()),
        }
    }

    pub(super) fn retire_root_installed(&self) -> Result<(), StorageError> {
        self.crash_at(CrashCut::RetireAfterRoot)
    }

    pub(super) fn before_detach(&self) -> Result<(), StorageError> {
        self.crash_at(CrashCut::BeforeDetach)
    }

    pub(super) fn before_unlink(&self) -> Result<(), StorageError> {
        self.crash_at(CrashCut::BeforeUnlink)
    }

    pub(super) fn detached_before_unlink(&self) {
        park_bounded(&self.before_unlink);
    }

    pub(super) fn after_first_unlink(&self) -> Result<(), StorageError> {
        self.crash_at(CrashCut::AfterFirstUnlink)
    }

    pub(super) fn before_sealed_unlink(&self) -> Result<(), StorageError> {
        if self.fail_wal_retire.swap(false, Ordering::AcqRel) {
            return Err(StorageError::Invalid("injected crash before WAL unlink"));
        }
        self.crash_at(CrashCut::BeforeUnlink)
    }

    pub(super) fn after_directory_sync(&self) -> Result<(), StorageError> {
        self.crash_at(CrashCut::AfterDirectorySync)
    }

    pub(super) fn before_seal_sync(&self) -> Result<(), StorageError> {
        self.crash_at(CrashCut::SealBeforeSync)?;
        park_bounded(&self.before_seal_sync);
        Ok(())
    }

    pub(super) fn seal_sync_fault(&self) -> Option<io::Error> {
        self.crash_at(CrashCut::SealSyncFails)
            .is_err()
            .then(|| io::Error::other("injected seal fdatasync failure"))
    }

    pub(super) fn after_seal_sync(&self) -> Result<(), StorageError> {
        self.crash_at(CrashCut::SealAfterSync)
    }

    pub(super) fn listing_scan(&self) {
        self.listing_scans.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn file_stat(&self) {
        self.listing_stats.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn replay_decoded(&self) {
        self.replay_decodes.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn scan_read(&self, bytes: usize) {
        self.scan_read_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(super) fn replayed(&self, state: &Mutex<State>, group: &DecodedGroup) {
        state.lock().hooks.published.extend(
            group
                .receipts
                .iter()
                .map(|&receipt| (receipt, group.frame_end)),
        );
    }

    pub(super) fn round_filled(&self, state: &Mutex<State>, bytes: usize) {
        state.lock().hooks.diagnostics.adoption.read_bytes += bytes as u64;
    }

    pub(super) fn round_validated(
        &self,
        state: &Mutex<State>,
        round: &RoundHooks,
        timer: Stopwatch,
    ) {
        round.active.fetch_sub(1, Ordering::Relaxed);
        let mut state = state.lock();
        let adoption = &mut state.hooks.diagnostics.adoption;
        adoption.rounds += 1;
        adoption.validate_wall_ns += timer.elapsed_ns();
    }

    pub(super) fn retirement_over_capacity(&self, epoch: u64, entries: &[PendingRetirement]) {
        for entry in entries {
            self.record_busy(epoch, entry.start, BusyCause::PendingCapacity);
        }
    }

    pub(super) fn pin_counters_changed(&self, epoch: u64, files: &[u64]) {
        for &file in files {
            self.record_busy(epoch, file, BusyCause::Other("pin counters changed"));
        }
    }

    pub(super) fn victim_checked(&self, epoch: u64, file: u64, pinned: bool, closed: bool) {
        if pinned {
            self.record_busy(epoch, file, BusyCause::RecordPin);
        } else if closed {
            self.record_busy(epoch, file, BusyCause::Other("counter closed"));
        }
    }
}

impl StateHooks {
    pub(super) fn lease_waited(&mut self, persistence_ns: u64, state_ns: u64) {
        self.diagnostics.lease = LiveTestLeaseTiming {
            persistence_wait_ns: persistence_ns,
            state_wait_ns: state_ns,
            ..Default::default()
        };
    }

    pub(super) fn file_cap(&self, cap: u64) -> u64 {
        self.diagnostics.file_cap.unwrap_or(cap)
    }

    pub(super) fn publish_locked(&mut self) {
        self.diagnostics.adoption.publish_locks += 1;
    }

    pub(super) fn frame_adopted(&mut self, len: u64) {
        self.diagnostics.adoption.frames += 1;
        self.diagnostics.adoption.bytes += len;
    }

    pub(super) fn round_published(&mut self, timer: Stopwatch) {
        self.diagnostics.adoption.publish_state_ns += timer.elapsed_ns();
    }

    pub(super) fn published(
        &mut self,
        config: &PartitionConfig,
        batches: &[AdoptedBatch],
        position: WalPosition,
    ) {
        let group_end = position.offset() + position.frame_len() as u64;
        self.published.extend(batches.iter().map(|batch| {
            let version = BatchVersion {
                epoch: config.inventory.epoch,
                sequence: batch.sequence,
            };
            let receipt = AppendedBatch {
                id: BatchId::of_version(config.inventory.database, version),
                version,
                address: PhysicalValueAddress {
                    partition: config.partition,
                    segment_generation: config.inventory.segment_generation,
                    offset: position.offset() + u64::from(batch.extent.offset),
                    len: batch.extent.len,
                },
            };
            (receipt, group_end)
        }));
    }
}

impl RoundHooks {
    pub(super) fn entered(&self) {
        let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
        self.maximum_active.fetch_max(active, Ordering::Relaxed);
    }
}

/// What tests arm and observe on a log.
impl PartitionLog {
    pub(crate) fn record_busy(&self, file: u64, cause: BusyCause) {
        self.hooks
            .record_busy(self.config().inventory.epoch, file, cause);
    }

    /// Drain this log's bounded ring and reset its drop count. Events are
    /// recorded only where retirement returns `Busy`; a pin walk records the
    /// first blocker. The idle cleanup deferral is not a `Busy` and not recorded.
    pub(crate) fn take_busy_events(&self) -> (Vec<BusyEvent>, u64) {
        let mut events = self.hooks.busy_events.lock();
        (
            events.events.drain(..).collect(),
            std::mem::take(&mut events.dropped),
        )
    }

    pub(crate) fn repeated_prelease(
        &self,
        authority: RequestAuthority,
        after: [u8; 16],
    ) -> Option<(LiveWriteExtent, LeaseProfile)> {
        let state = self.state.lock();
        self.repeated_prelease_locked(&state, authority, after)
    }

    pub(crate) fn key_shape(&self) -> Arc<KeyShape> {
        self.shape.load_full()
    }

    pub(crate) fn pause_live(&self, point: LivePausePoint) -> (Receiver<()>, SyncSender<()>) {
        let (entered, started) = std::sync::mpsc::sync_channel(1);
        let (resume, released) = std::sync::mpsc::sync_channel(1);
        *self.hooks.live_pause.lock() = Some((point, entered, released));
        (started, resume)
    }

    /// Published position-root cut, distinct from the adopted receipt frontier.
    pub(crate) fn position_frontier_for_test(&self) -> u64 {
        self.state.lock().wal_root.as_ref().unwrap().synced_end
    }

    /// Generation, scan origin and fixed cut for root/lease interleaving tests.
    pub(crate) fn position_root_for_test(&self) -> (u64, u64, u64) {
        let state = self.state.lock();
        let root = state.wal_root.as_ref().unwrap();
        (root.generation, root.scan_from, root.synced_end)
    }

    /// The test hooks of a durable-progress nudge: the progress-persist pause
    /// and the injected nudge failure. They run at the top of every live nudge,
    /// before anything is inspected, including a nudge whose report is already
    /// current. The injected failure errors the nudge when armed.
    pub(crate) fn progress_nudge_hooks(&self) -> Result<(), StorageError> {
        // The hooks run with no lock held and only on a live stream.
        if self.state.lock().live {
            self.hooks.pause(LivePausePoint::ProgressBeforePersist);
            if self.hooks.fail_live_progress.swap(false, Ordering::AcqRel) {
                self.hooks
                    .failed_live_progress
                    .store(true, Ordering::Release);
                return Err(StorageError::Io(io::Error::other(
                    "injected live progress failure",
                )));
            }
        }
        Ok(())
    }

    /// Place the allocator at `position` and set the highest prepared file to
    /// `prepared`.
    pub(crate) fn set_live_position_for_test(&self, position: u64, prepared: u64) {
        let mut state = self.state.lock();
        if let Some(writer) = state.writer.as_ref() {
            writer.set_position_for_test(position);
        }
        state.prepared_file = Some(crate::wal::position::WalFileId::from_u64(prepared));
    }

    /// Replace the unretired file cap.
    pub(crate) fn set_file_cap_for_test(&self, cap: u64) {
        self.state.lock().hooks.diagnostics.file_cap = Some(cap);
    }

    /// Whether the file's read-pin counter is closed.
    pub(crate) fn file_pin_closed_for_test(&self, file_index: u64) -> bool {
        let global = file_index.saturating_mul(self.config().wal_file_bytes);
        self.wal
            .file_read_pin_counters(std::iter::once(global))
            .into_iter()
            .next()
            .and_then(|(_, pins)| pins)
            .is_some_and(|pins| pins.load(Ordering::Acquire) & Wal::READ_PIN_CLOSED != 0)
    }

    /// Pin one WAL file through its real read-pin counters, without a record
    /// plan.
    pub(crate) fn pin_file_for_test(&self, file_index: u64) -> Option<LiveReadPin> {
        let segment = self.live_segment(file_index).ok()?;
        let metadata = std::fs::metadata(&segment.path).ok()?;
        let global = file_index.checked_mul(self.config().wal_file_bytes)?;
        let file_pin = self.wal.read_pin_counter(global, &metadata).ok()??;
        let previous = file_pin.fetch_add(1, Ordering::AcqRel);
        if previous >= crate::wal::Wal::READ_PIN_CLOSED - 1 {
            file_pin.fetch_sub(1, Ordering::Release);
            return None;
        }
        let log_pins = self.live_read_pins_handle();
        log_pins.fetch_add(1, Ordering::AcqRel);
        Some(LiveReadPin::new(segment, file_pin, log_pins))
    }

    /// The file indices this log serves: registered in the WAL file table with
    /// a read-pin counter, extended to their final geometry and not closed. A
    /// retirement can target exactly these files. `wal_files()` in the dead-WAL
    /// tests is a directory view instead, and lists a preallocated file the
    /// mapper has not extended or registered yet, which
    /// [`Self::pin_file_for_test`] rejects.
    pub(crate) fn live_serving_files_for_test(&self) -> Vec<u64> {
        self.wal
            .registered_file_indices_for_test()
            .into_iter()
            .filter(|&file| {
                let Ok(segment) = self.live_segment(file) else {
                    return false;
                };
                let Ok(metadata) = std::fs::metadata(&segment.path) else {
                    return false;
                };
                let Some(global) = file.checked_mul(self.config().wal_file_bytes) else {
                    return false;
                };
                self.wal
                    .read_pin_counter(global, &metadata)
                    .ok()
                    .flatten()
                    .is_some_and(|pins| {
                        pins.load(Ordering::Acquire) & crate::wal::Wal::READ_PIN_CLOSED == 0
                    })
            })
            .collect()
    }

    pub(crate) fn live_test_lease_timing(&self) -> LiveTestLeaseTiming {
        self.state.lock().hooks.diagnostics.lease
    }

    pub(crate) fn preleased_record_extent_contains_for_test(
        &self,
        address: PhysicalValueAddress,
    ) -> bool {
        let state = self.state.lock();
        let Some(end) = address.offset.checked_add(u64::from(address.len)) else {
            return false;
        };
        state
            .next_live_extent
            .as_ref()
            .is_some_and(|open| address.offset >= open.extent.start && end <= open.extent.end)
    }

    pub(crate) fn record_test_lease_publication(
        &self,
        inventory_wait_ns: u64,
        publication_call_ns: u64,
        lookup_inventory_wait_ns: u64,
    ) {
        let mut state = self.state.lock();
        let lease = &mut state.hooks.diagnostics.lease;
        lease.inventory_wait_ns = inventory_wait_ns;
        lease.publication_call_ns = publication_call_ns;
        lease.lookup_inventory_wait_ns = lookup_inventory_wait_ns;
    }

    pub(crate) fn record_test_file_export(
        &self,
        file_index: u64,
        inventory_attempts: u64,
        export_ns: u64,
        success: bool,
    ) {
        let mut state = self.state.lock();
        let diagnostics = &mut state.hooks.diagnostics;
        if diagnostics.exports.len() < 64 {
            diagnostics.exports.push(LiveTestExport {
                file_index,
                inventory_attempts,
                export_ns,
                success,
            });
        } else {
            diagnostics.dropped_exports += 1;
        }
    }

    pub(crate) fn live_test_diagnostics(&self) -> LiveTestDiagnostics {
        self.state.lock().hooks.diagnostics.clone()
    }

    pub(crate) fn pause_next_persist(&self) -> (Receiver<()>, SyncSender<()>) {
        self.hooks.before_persist.arm(0)
    }

    /// Pauses the next persist that covers at least `appended_end`. A persist
    /// that captured a shorter prefix (a root catch-up or a lease namespace
    /// sync) does not take the pause, so a test that needs the persist of
    /// specific bytes parks on that persist rather than on whichever ran
    /// first.
    pub(crate) fn pause_persist_covering(
        &self,
        appended_end: u64,
    ) -> (Receiver<()>, SyncSender<()>) {
        self.hooks.before_persist.arm(appended_end)
    }

    pub(crate) fn fail_next_persist(&self) {
        self.hooks.fail_persist.store(true, Ordering::Release);
    }

    /// Fail the next live-progress nudge on a live stream, including an idle
    /// one that production would answer without persisting. Arm it only in a
    /// quiesced fixture: a background nudge can consume it first.
    pub(crate) fn fail_next_live_progress(&self) {
        self.hooks
            .failed_live_progress
            .store(false, Ordering::Release);
        self.hooks.fail_live_progress.store(true, Ordering::Release);
    }

    /// Whether the injected progress failure fired. It proves the nudge
    /// reached the hook, not that an appended persist was attempted.
    pub(crate) fn live_progress_failure_consumed(&self) -> bool {
        self.hooks.failed_live_progress.load(Ordering::Acquire)
    }

    /// Whether the syncer ever reached its hold point (after the
    /// self-adoption of the live extent, before the appended persist). The
    /// flag is set once and never cleared, so this reports that the setup
    /// happened, not that the persist ran or failed.
    pub(crate) fn syncer_persist_hold_reached(&self) -> bool {
        self.hooks
            .syncer_persist_hold_reached
            .load(Ordering::Acquire)
    }

    /// Fail one appended persist after its serialization lock is held.
    pub(crate) fn fail_next_appended_persist(&self) {
        self.hooks
            .failed_appended_persist
            .store(false, Ordering::Release);
        self.hooks
            .fail_appended_persist
            .store(true, Ordering::Release);
    }

    /// Whether the dedicated appended failure was consumed.
    pub(crate) fn appended_persist_failure_consumed(&self) -> bool {
        self.hooks.failed_appended_persist.load(Ordering::Acquire)
    }

    pub(crate) fn set_unready_grants(&self) {
        // Relaxed: a test calls this before it sends the lease commands.
        self.hooks.unready_grants.store(true, Ordering::Relaxed);
    }

    pub(crate) fn fail_next_namespace_persist(&self) {
        // Force the next persistence through the required namespace-sync path.
        self.state.lock().namespace_synced_file = None;
        self.hooks
            .fail_namespace_persist
            .store(true, Ordering::Release);
    }

    /// Directory reads and file `stat`s of the archive listing so far.
    pub(crate) fn listing_counts(&self) -> (u64, u64) {
        (
            self.hooks.listing_scans.load(Ordering::Relaxed),
            self.hooks.listing_stats.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn arm_crash_cut(&self, cut: CrashCut) {
        self.hooks.crash_cut.store(cut as u8, Ordering::Release);
    }

    /// The next WAL root install fails at `phase`: before the temporary file
    /// (1), after its sync (2) or after the rename (3).
    pub(crate) fn fail_next_wal_root(&self, phase: u8) {
        self.hooks.fail_wal_root.store(phase, Ordering::Release);
    }

    /// Wait until the WAL maintenance threads have handled every allocation
    /// made so far: a tracker round trip (every earlier allocation processed,
    /// its `MapFinalized` sent) followed by a mapper round trip (an empty
    /// detach request is refused with `InvalidInput`, but only after the
    /// mapper dequeued it behind every earlier message). Afterwards a retire
    /// pass sees the final map state, with no sleeps. Call with no unresolved
    /// extent: the latch waits for every allocated position to be processed,
    /// and the writer is borrowed under `state`.
    pub(crate) fn quiesce_wal_maps(&self) {
        let state = self.state.lock();
        let Some(writer) = state.writer.as_ref() else {
            return;
        };
        let latch = writer.latch();
        writer.release_latch(latch);
        let passed = crate::wal::position::WalFileId::from_u64(
            writer.position() / self.config().wal_file_bytes,
        );
        let refused = writer
            .external_file_preparer()
            .detach_retired_files(Vec::new(), passed);
        assert!(refused.is_err(), "an empty detach request is refused");
    }

    /// Park the next serving-stream retirement after its detach and before
    /// its unlinks. Returns (entered, resume).
    pub(crate) fn pause_before_unlink(&self) -> (Receiver<()>, SyncSender<()>) {
        arm(&self.hooks.before_unlink)
    }

    /// Park the next seal before its file sync, with no lock held: a lease and
    /// an append must proceed while a seal is mid-sync. Returns (entered,
    /// resume).
    pub(crate) fn pause_before_seal_sync(&self) -> (Receiver<()>, SyncSender<()>) {
        arm(&self.hooks.before_seal_sync)
    }

    /// Encoded size of the installed root, for the constant-size tests.
    pub(crate) fn wal_root_encoded_len(&self) -> usize {
        let root = self.state.lock().wal_root.clone();
        root.and_then(|root| root.encode().ok())
            .map_or(0, |bytes| bytes.len())
    }

    /// Sync every WAL file and raise the root to `through` as the synced end,
    /// with its fragment as the scan start. Production raises the synced end
    /// only with a file seal.
    pub(crate) fn persist_wal_through(&self, through: u64) -> Result<u64, StorageError> {
        self.wal.persist_registered_files()?;
        let _persistence = self.persistence.lock();
        let current = self.state.lock().wal_root.clone();
        let mut root = WalRoot::clone(
            current
                .as_deref()
                .ok_or(StorageError::Invalid("request requires WAL replay history"))?,
        );
        let fragment = self.config().fragment_bytes;
        root.synced_end = root.synced_end.max(through);
        root.scan_from = root
            .scan_from
            .max(through.saturating_sub(1) / fragment * fragment);
        root.generation += 1;
        self.install_wal_root(&root)?;
        let synced_end = root.synced_end;
        self.state.lock().wal_root = Some(Arc::new(root));
        Ok(synced_end)
    }
}
