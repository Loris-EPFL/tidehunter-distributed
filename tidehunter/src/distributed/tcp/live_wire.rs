//! Owner-protocol payloads of the live NVMe-oF requests. They are compiled in
//! every feature set so the wire tags of `Request`/`Response` never depend on
//! features; only the live route itself is gated.

use super::{Receipt, TcpError};
use crate::distributed::nvmeof::NvmeofTransport;
use crate::distributed::nvmeof::live_storage::{
    LiveAdoption, LiveTargetBinding, LiveWalSegment, LiveWriteExtent,
};
use crate::distributed::storage::DecodedGroup;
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
/// controller count and write geometry, and NIC limits. Returned on a Fence
/// reply before any archive decision.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FencePrepareReport {
    pub archive_owner_files: u64,
    pub current_controllers: u32,
    pub current_write_geometry: Option<crate::distributed::nvmeof::LiveQueueGeometry>,
    pub max_mr: u64,
    pub max_qp: u64,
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
    pub profile: LeaseProfile,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveAdopted {
    pub adoption: LiveAdoption,
    pub profile: AdoptProfile,
}

/// Owner-local intervals; they must not be subtracted from coordinator clocks.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct LeaseProfile {
    pub reserve_ns: u64,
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

/// Where a replay page starts: the group frame at WAL offset `offset`, after
/// `batches` of its batches and `bytes` of the next batch's replay form. Both
/// are zero at a frame boundary.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub(super) struct ReplayCursor {
    pub(super) offset: u64,
    pub(super) batches: u32,
    pub(super) bytes: u64,
}

impl ReplayCursor {
    pub(super) fn at(offset: u64) -> Self {
        Self {
            offset,
            batches: 0,
            bytes: 0,
        }
    }

    /// Inside a group frame, so the reply that names it ends inside a page.
    pub(super) fn is_split(self) -> bool {
        self.batches != 0 || self.bytes != 0
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct LiveRecoveryEntryWire {
    pub(super) receipt: Receipt,
    /// [`CompleteBatch::replay_bytes`], or the part of them that fits: the
    /// members without their values.
    ///
    /// [`CompleteBatch::replay_bytes`]: crate::distributed::codec::CompleteBatch
    pub(super) members: Vec<u8>,
}

/// One `ReplayLiveWal` reply.
#[derive(Serialize, Deserialize)]
pub(super) struct LiveRecoveryWire {
    pub(super) batches: Vec<LiveRecoveryEntryWire>,
    pub(super) next: Option<ReplayCursor>,
}

/// Bytes of a replay reply besides its entries: envelope, tags, entry count and
/// cursor.
const REPLAY_REPLY_BYTES: usize = 64;
/// Bytes of a reply entry besides its `members`: the receipt and their length.
const REPLAY_ENTRY_BYTES: usize = 80;

impl LiveRecoveryWire {
    /// The batches of `groups` from `from` on, as far as one reply of
    /// `frame_bytes` holds them. A batch that does not fit is cut, between
    /// batches or inside one, and `next` names the first byte left out; without
    /// a cut it is `page_next`. A frame limit is at least 1024, so a reply
    /// always advances.
    pub(super) fn fill(
        groups: Vec<DecodedGroup>,
        from: ReplayCursor,
        page_next: Option<u64>,
        frame_bytes: usize,
    ) -> Result<Self, TcpError> {
        if from.is_split()
            && groups
                .first()
                .is_none_or(|group| group.position.offset() != from.offset)
        {
            return Err(TcpError::new("replay cursor names no group frame"));
        }
        let mut room = frame_bytes.saturating_sub(REPLAY_REPLY_BYTES);
        let mut batches = Vec::new();
        for decoded in groups {
            let offset = decoded.position.offset();
            let (skipped, mut sent) = if offset == from.offset {
                (from.batches, from.bytes)
            } else {
                (0, 0)
            };
            let members = decoded.group.batches().iter().zip(decoded.receipts);
            for (index, (batch, receipt)) in (0u32..).zip(members).skip(skipped as usize) {
                let mut members = batch.replay_bytes();
                let done = std::mem::take(&mut sent);
                if done != 0 && done >= members.len() as u64 {
                    return Err(TcpError::new("replay cursor is past its batch"));
                }
                members.drain(..done as usize);
                let space = room.checked_sub(REPLAY_ENTRY_BYTES);
                let whole = space.is_some_and(|space| members.len() <= space);
                let space = space.unwrap_or(0);
                if whole {
                    room = space - members.len();
                } else {
                    members.truncate(space);
                }
                if whole || !members.is_empty() {
                    batches.push(LiveRecoveryEntryWire {
                        receipt: Receipt {
                            id: receipt.id(),
                            version: receipt.version(),
                            address: receipt.address(),
                        },
                        members,
                    });
                }
                if !whole {
                    return Ok(Self {
                        batches,
                        next: Some(ReplayCursor {
                            offset,
                            batches: index,
                            bytes: done + space as u64,
                        }),
                    });
                }
            }
        }
        Ok(Self {
            batches,
            next: page_next.map(ReplayCursor::at),
        })
    }
}
