//! Owner-protocol payloads of the live NVMe-oF requests. They are compiled in
//! every feature set so the wire tags of `Request`/`Response` never depend on
//! features; only the live route itself is gated.

use super::Receipt;
use crate::distributed::nvmeof::NvmeofTransport;
use crate::distributed::nvmeof::live_storage::{
    LiveAdoption, LiveTargetBinding, LiveWalSegment, LiveWriteExtent,
};
use crate::distributed::types::PhysicalValueAddress;
use serde::{Deserialize, Serialize};

/// The owner's permanent per-owner export (`OpenLiveExports`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveExportInfo {
    pub address: String,
    pub service: u16,
    pub transport: NvmeofTransport,
    pub wal_file_bytes: u64,
    pub block_size: u32,
    pub exported_files: u64,
}

/// Lifecycle state of one archive shard in the status overlay.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ArchiveShardState {
    Active,
    TearingDown,
    Deleted,
}

/// One non-empty archive shard built at open for older sealed generations.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveArchiveShard {
    pub shard: u32,
    pub nqn: String,
    pub address: String,
    pub service: u16,
    pub transport: NvmeofTransport,
    pub geometry: crate::distributed::nvmeof::LiveQueueGeometry,
    /// Number of controllers the coordinator connects to this shard.
    pub paths: u8,
    pub allocated_namespaces: u32,
    pub live_namespaces: u32,
    pub state: ArchiveShardState,
}

/// One archived file entry in the immutable open snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveArchiveEntry {
    pub generation: u64,
    pub file_index: u64,
    pub shard: u32,
    pub archive_nqn: String,
    pub nsid: u32,
    pub uuid: [u8; 16],
    pub bytes: u64,
    pub readonly: bool,
}

/// Fence prepare report: the owner's retained archive files, current
/// controller count and write geometry, NIC limits, and residual old attached
/// controllers. Returned on a Fence reply before any archive decision.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FencePrepareReport {
    pub archive_owner_files: u64,
    pub current_controllers: u32,
    pub current_write_geometry: Option<crate::distributed::nvmeof::LiveQueueGeometry>,
    pub max_mr: u64,
    pub max_qp: u64,
    pub old_attached_controllers: u32,
}

/// Single owner barrier: returned only after the archive is verified and all
/// old incarnation subsystems are disabled. No map or connect precedes it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveArchiveReady {
    pub epoch: u64,
    pub map_revision: u64,
    pub archive_shards: Vec<LiveArchiveShard>,
    pub entry_count: u64,
}

/// Bounded page of the immutable archive snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveArchiveMapPage {
    pub epoch: u64,
    pub map_revision: u64,
    pub entries: Vec<LiveArchiveEntry>,
    pub shards: Vec<LiveArchiveShard>,
    pub next: Option<(u64, u64)>,
}

/// One archived file retirement victim.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveRetirementVictim {
    pub generation: u64,
    pub file_index: u64,
}

/// State of one retired archive namespace in the status overlay.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ArchiveRetirementState {
    Retiring,
    Removed,
}

/// Phase of an accepted archive retirement request.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ArchiveRetirementPhase {
    PendingDetach,
    RetirePending,
}

/// One retired archive namespace entry.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveRetiredEntry {
    pub generation: u64,
    pub file_index: u64,
    pub nsid: u32,
    pub state: ArchiveRetirementState,
}

/// Owner reply to `RetireArchiveFiles`: accepted/pending, not completion.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RetireArchiveFilesAccepted {
    pub request_id: u64,
    pub pending_ids: Vec<(u64, u64)>,
    pub state: ArchiveRetirementPhase,
    pub durable_root: bool,
}

/// Incremental or carryover archive retirement status.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveArchiveRetirementStatusReply {
    pub status_revision: u64,
    pub retired: Vec<ArchiveRetiredEntry>,
    pub shards: Vec<LiveArchiveShard>,
    pub next_status: Option<u64>,
    pub next_retired: Option<(u64, u64)>,
    pub archive_map_revision: u64,
}

/// Owner acknowledgement of an archive retirement acknowledgement.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveRetirementAcked {
    pub request_id: u64,
    pub identities: Vec<(u64, u64)>,
}

/// Owner reply to `DeleteArchiveShard`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveShardDeleted {
    pub shard: u32,
    pub request_id: u64,
}

/// Writable binding for one fragment remainder; never a durability proof.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveLeased {
    pub extent: LiveWriteExtent,
    pub binding: LiveTargetBinding,
    /// Authoritative, immutable policy of the stream whose frontier is started.
    pub tier: crate::distributed::durability::DurabilityTier,
    pub profile: LeaseProfile,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveAdopted {
    pub adoption: LiveAdoption,
    pub next: Option<LiveLeased>,
    pub profile: AdoptProfile,
}

/// Owner-local intervals; they must not be subtracted from coordinator clocks.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct LeaseProfile {
    pub reserve_ns: u64,
    pub namespace_sync_ns: u64,
    pub publish_ns: u64,
}

/// Adoption time includes close scanning. Frames counts only newly adopted frames.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct AdoptProfile {
    pub frames: u64,
    pub adopt_ns: u64,
    pub close_scan_ns: u64,
    pub close_scan_bytes: u64,
}

/// One resolved member: the owner-pinned file range of `member`, the member
/// frame address the request named. The reply is keyed by the address alone
/// (no batch version or descriptor), exactly what a hybrid index position holds.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveRecordLocation {
    pub member: PhysicalValueAddress,
    pub segment: LiveWalSegment,
    pub binding: LiveTargetBinding,
    pub offset: u64,
    pub len: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveRecordLocations {
    pub entries: Vec<LiveRecordLocation>,
    pub epoch_pin_token: [u8; 16],
}

#[derive(Serialize, Deserialize)]
pub(super) struct LiveRecoveryEntryWire {
    pub(super) receipt: Receipt,
    pub(super) segment: LiveWalSegment,
    pub(super) binding: LiveTargetBinding,
    pub(super) offset: u64,
    pub(super) len: u64,
}

/// One `ReplayLiveWal` page.
#[derive(Serialize, Deserialize)]
pub(super) struct LiveRecoveryWire {
    pub(super) entries: Vec<LiveRecoveryEntryWire>,
    pub(super) next: Option<usize>,
    pub(super) epoch_pin_token: [u8; 16],
}
