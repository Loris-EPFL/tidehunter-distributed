//! The points, cuts and records that tests name when they arm a log or read
//! what it reported.

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum LivePausePoint {
    ScanSnapshot,
    RoundRead,
    ValidateUnlocked,
    ValidatedBeforePublish,
    CloseSuffix,
    AfterFrame,
    LeaseWaitingForPersistence,
    LeasePreparingFile,
    PrepareBeforePublish,
    ColdReadBeforePin,
    ColdReadAfterPin,
    ReadPinBeforeIncrement,
    ProgressBeforePersist,
    SyncerBeforePersist,
    RetirementBeforePersistence,
    AppendedPersistenceLocked,
    RetirementPersistenceLocked,
    /// Retired files are unlinked and their directory synced; nothing is
    /// cleared and nobody has been answered.
    RetirementAfterUnlink,
}

/// Crash cuts between the persisted steps of a seal or a retirement. Root
/// install cuts use `fail_next_wal_root` phases 1-3 (before temp write, after
/// temp sync, after rename before directory sync).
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

#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub(crate) struct LiveTestLeaseTiming {
    pub persistence_wait_ns: u64,
    pub state_wait_ns: u64,
    pub inventory_wait_ns: u64,
    pub publication_call_ns: u64,
    pub lookup_inventory_wait_ns: u64,
}

#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct LiveTestExport {
    pub(in crate::distributed::storage) file_index: u64,
    pub(in crate::distributed::storage) inventory_attempts: u64,
    pub(in crate::distributed::storage) export_ns: u64,
    pub(in crate::distributed::storage) success: bool,
}

#[derive(Clone, Debug, Default, serde::Serialize)]
pub(crate) struct LiveTestDiagnostics {
    pub(in crate::distributed::storage) lease: LiveTestLeaseTiming,
    pub(in crate::distributed::storage) exports: Vec<LiveTestExport>,
    pub(in crate::distributed::storage) dropped_exports: u64,
    pub adoption: LiveTestAdoption,
    /// Replaces `MAX_UNRETIRED_FILES_PER_OWNER`.
    pub file_cap: Option<u64>,
}

#[derive(Clone, Debug, Default, serde::Serialize)]
pub(crate) struct LiveTestAdoption {
    pub bytes: u64,
    /// File bytes the rounds read.
    pub read_bytes: u64,
    pub frames: u64,
    pub rounds: u64,
    pub validate_wall_ns: u64,
    pub publish_state_ns: u64,
    /// State-lock acquisitions of the publish phase. The contiguous validated
    /// prefix publishes under one acquisition per round.
    pub publish_locks: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BusyCause {
    RecordPin,
    PendingCapacity,
    Other(&'static str),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct BusyEvent {
    pub epoch: u64,
    pub file: u64,
    pub cause: BusyCause,
}

#[derive(Default)]
pub(in crate::distributed::storage) struct BusyEvents {
    pub(in crate::distributed::storage) events: std::collections::VecDeque<BusyEvent>,
    pub(in crate::distributed::storage) dropped: u64,
}

impl BusyEvents {
    pub(in crate::distributed::storage) fn record(&mut self, event: BusyEvent) {
        if self.events.len() == 64 {
            self.events.pop_front();
            self.dropped = self.dropped.saturating_add(1);
        }
        self.events.push_back(event);
    }
}

