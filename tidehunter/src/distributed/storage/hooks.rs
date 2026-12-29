//! Events a log reports so that tests can observe them or decide their
//! outcome. In a production build the hook types are zero-sized and every
//! method does nothing; test builds replace this file. A hook never takes a
//! lock or orders memory in production.

use super::file_retirement::CommitStep;
use super::wal_replay::{DecodedGroup, RecoveryRead, WalRoot};
use super::*;

#[derive(Default)]
pub(super) struct LogHooks;

/// Hooks that live under the log's state lock.
#[derive(Default)]
pub(super) struct StateHooks;

/// Hooks of one extent's adoption round gate.
#[derive(Default)]
pub(super) struct RoundHooks;

/// Where a batch lies in its frame. Only tests keep it.
#[derive(Clone, Copy)]
pub(super) struct BatchExtent;

impl BatchExtent {
    #[inline]
    pub(super) fn new(_offset: u32, _len: u32) -> Self {
        Self
    }
}

/// A clock that only test builds read.
#[derive(Clone, Copy)]
pub(super) struct Stopwatch;

impl Stopwatch {
    #[inline]
    pub(super) fn start() -> Self {
        Self
    }

    #[inline]
    pub(super) fn elapsed_ns(self) -> u64 {
        0
    }
}

/// The failure that replaces the result of a recovery read, if any.
#[inline]
pub(super) fn read_fault(_read: RecoveryRead, _offset: u64) -> Option<StorageError> {
    None
}

impl LogHooks {
    #[inline]
    pub(super) fn scan_snapshot(&self) {}

    #[inline]
    pub(super) fn validate_unlocked(&self) {}

    #[inline]
    pub(super) fn round_read(&self) {}

    #[inline]
    pub(super) fn validated_before_publish(&self) {}

    #[inline]
    pub(super) fn after_frame(&self) {}

    #[inline]
    pub(super) fn close_suffix(&self) {}

    #[inline]
    pub(super) fn lease_waiting_for_persistence(&self) {}

    #[inline]
    pub(super) fn lease_preparing_file(&self) {}

    #[inline]
    pub(super) fn prepare_before_publish(&self) {}

    #[inline]
    pub(super) fn cold_read_before_pin(&self) {}

    #[inline]
    pub(super) fn cold_read_after_pin(&self) {}

    #[inline]
    pub(super) fn read_pin_before_increment(&self) {}

    #[inline]
    pub(super) fn syncer_before_persist(&self) {}

    #[inline]
    pub(super) fn appended_persistence_locked(&self) {}

    /// A persist captured `_appended_end` and holds no state lock.
    #[inline]
    pub(super) fn before_persist(&self, _appended_end: u64) {}

    #[inline]
    pub(super) fn retirement_before_persistence(&self) {}

    #[inline]
    pub(super) fn retirement_persistence_locked(&self) {}

    #[inline]
    pub(super) fn retirement_after_unlink(&self) {}

    /// Whether a persist fails after its capture.
    #[inline]
    pub(super) fn persist_fails(&self) -> bool {
        false
    }

    #[inline]
    pub(super) fn namespace_persist_fails(&self) -> bool {
        false
    }

    /// Names a step of the write path for the write model.
    #[inline]
    pub(super) fn boundary(&self, _name: &'static str) {}

    #[inline]
    pub(super) fn after_live_publish(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Whether a grant treats its file as prepared.
    #[inline]
    pub(super) fn grant_ready(&self, ready: bool) -> bool {
        ready
    }

    #[inline]
    pub(super) fn before_root_install(
        &self,
        _path: &Path,
        _root: &WalRoot,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    #[inline]
    pub(super) fn root_installed(&self, _step: CommitStep) -> Result<(), StorageError> {
        Ok(())
    }

    #[inline]
    pub(super) fn retire_root_installed(&self) -> Result<(), StorageError> {
        Ok(())
    }

    #[inline]
    pub(super) fn before_detach(&self) -> Result<(), StorageError> {
        Ok(())
    }

    #[inline]
    pub(super) fn before_unlink(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// The files are detached and no lock is held.
    #[inline]
    pub(super) fn detached_before_unlink(&self) {}

    #[inline]
    pub(super) fn after_first_unlink(&self) -> Result<(), StorageError> {
        Ok(())
    }

    #[inline]
    pub(super) fn before_sealed_unlink(&self) -> Result<(), StorageError> {
        Ok(())
    }

    #[inline]
    pub(super) fn after_directory_sync(&self) -> Result<(), StorageError> {
        Ok(())
    }

    #[inline]
    pub(super) fn before_seal_sync(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// The error that replaces a seal's file sync, if any.
    #[inline]
    pub(super) fn seal_sync_fault(&self) -> Option<io::Error> {
        None
    }

    #[inline]
    pub(super) fn after_seal_sync(&self) -> Result<(), StorageError> {
        Ok(())
    }

    #[inline]
    pub(super) fn listing_scan(&self) {}

    #[inline]
    pub(super) fn file_stat(&self) {}

    #[inline]
    pub(super) fn replay_decoded(&self) {}

    #[inline]
    pub(super) fn scan_read(&self, _bytes: usize) {}

    /// Recovery accepted `_group`.
    #[inline]
    pub(super) fn replayed(&self, _state: &Mutex<State>, _group: &DecodedGroup) {}

    #[inline]
    pub(super) fn round_filled(&self, _state: &Mutex<State>, _bytes: usize) {}

    #[inline]
    pub(super) fn round_validated(
        &self,
        _state: &Mutex<State>,
        _round: &RoundHooks,
        _timer: Stopwatch,
    ) {
    }

    #[inline]
    pub(super) fn retirement_over_capacity(&self, _epoch: u64, _entries: &[PendingRetirement]) {}

    #[inline]
    pub(super) fn pin_counters_changed(&self, _epoch: u64, _files: &[u64]) {}

    #[inline]
    pub(super) fn victim_checked(&self, _epoch: u64, _file: u64, _pinned: bool, _closed: bool) {}
}

impl StateHooks {
    #[inline]
    pub(super) fn lease_waited(&mut self, _persistence_ns: u64, _state_ns: u64) {}

    /// The unretired file cap that applies.
    #[inline]
    pub(super) fn file_cap(&self, cap: u64) -> u64 {
        cap
    }

    #[inline]
    pub(super) fn publish_locked(&mut self) {}

    #[inline]
    pub(super) fn frame_adopted(&mut self, _len: u64) {}

    #[inline]
    pub(super) fn round_published(&mut self, _timer: Stopwatch) {}

    /// The batches of one accepted live frame are about to be published.
    #[inline]
    pub(super) fn published(
        &mut self,
        _config: &PartitionConfig,
        _batches: &[AdoptedBatch],
        _position: WalPosition,
    ) {
    }
}

impl RoundHooks {
    #[inline]
    pub(super) fn entered(&self) {}
}
