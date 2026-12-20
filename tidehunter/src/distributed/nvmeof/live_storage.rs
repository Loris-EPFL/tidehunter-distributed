//! Metadata for direct writes to owner-allocated native WAL frames.
//!
//! These messages are not authorization or durability proofs. The owner must
//! validate them under the partition lock before allocating any bytes.
//!
//! Leased writes acknowledge page-cache completion in the native tier; an owner
//! kernel or power failure can lose its unsynced suffix. Synchronous leased
//! writes acknowledge a successful Data/FUA completion on the final WAL inode,
//! after the lease made its preallocation, name and inventory witness durable.
//! Neither completion implies that the owner's frontier root has caught up.
//! Adoption publishes only APPENDED authority and requests no per-frame sync
//! in either tier. A synchronous owner read beyond the durable prefix syncs the
//! WAL on demand. Extent close requests the fragment-boundary sync; the live
//! root is installed there and at explicit barriers (flush, seal, fence,
//! retirement, shutdown).
//! Synchronous cold record grants require a covering owner barrier on the pinned
//! inode; its scoped proof never advances the adopted or durable prefix.
//! Checkpoint proofs still require the contiguous owner barrier. Recovery scans
//! the complete valid prefix beyond the root: it cannot
//! distinguish corruption of acknowledged data there from a torn tail. A live
//! coordinator must fail stop on a receipt mismatch or adopted-prefix shortfall.
//! Alignment is not a power-fail atomicity guarantee.

use crate::distributed::group::{CompleteGroup, GroupError};
use crate::distributed::storage::AppendedBatch;
use crate::distributed::types::{BatchId, BatchVersion, PayloadDigest};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;

/// WAL files per permanent export subsystem: one subsystem per owner covers
/// 1024 files of an epoch, one namespace each.
pub const FILES_PER_SUBSYSTEM: u64 = 1024;

/// Maximum archive controllers per owner when `live_nvme.archive_shards` is
/// set.
pub const MAX_ARCHIVE_SHARDS: u32 = 8;

/// Number of archive shards for `files` retained files and the optional
/// `archive_shards` cap. `None` uses one shard per `FILES_PER_SUBSYSTEM`
/// files. `Some(max)` caps the shard count at `max`, never exceeds one shard
/// per file, and never puts more than `FILES_PER_SUBSYSTEM` files in one
/// shard.
pub fn archive_shard_count(files: u64, archive_shards: Option<u32>) -> u64 {
    if files == 0 {
        return 0;
    }
    let min_shards = files.div_ceil(FILES_PER_SUBSYSTEM);
    match archive_shards {
        None => min_shards,
        Some(max) => min_shards.max(u64::from(max).min(files)),
    }
}

/// Contiguous range `(start, len)` of `files` items split into `shards`
/// groups. With `archive_shards` unset, groups are chunks of
/// `FILES_PER_SUBSYSTEM` files (today's behaviour). With it set, groups are
/// near-equal: the first `files % shards` groups have one extra item.
pub fn archive_shard_range(
    files: u64,
    shards: u64,
    shard: u64,
    archive_shards: Option<u32>,
) -> (u64, u64) {
    debug_assert!(shards > 0 && shard < shards);
    if archive_shards.is_none() {
        let start = shard.saturating_mul(FILES_PER_SUBSYSTEM);
        let len = files.saturating_sub(start).min(FILES_PER_SUBSYSTEM);
        return (start, len);
    }
    let base = files / shards;
    let extra = files % shards;
    let start = shard.saturating_mul(base).saturating_add(shard.min(extra));
    let len = base.saturating_add(u64::from(shard < extra));
    (start, len)
}

/// Hard owner-side cap on live epoch pins (`NodeInventory::live_pins`).
pub(crate) const LIVE_PIN_CAPACITY: usize = 1024;

/// Pins kept below [`LIVE_PIN_CAPACITY`] for non-lane publication: recovery
/// replay pages (`ReplayLiveWal`) and other transient coordinator sessions or
/// their not-yet-released pins. Read lanes may claim only the remaining budget.
pub(crate) const NON_LANE_LIVE_PIN_RESERVE: usize = 64;

/// Deterministic active-epoch subsystem and namespace identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalExportName {
    pub subsystem: u64,
    pub subsystem_id: [u8; 16],
    pub nqn: String,
    pub nsid: u32,
    pub uuid: [u8; 16],
}

/// Deterministic archive subsystem identity. The archive read-only snapshot
/// is built once at open and never gains namespaces during an incarnation.
pub fn archive_shard_nqn(
    database: [u8; 16],
    partition: u32,
    archive_epoch: u64,
    shard: u32,
) -> String {
    format!(
        "nqn.2026-01.local.tidehunter:{}sub-arch-{archive_epoch:016x}-s{shard:04x}",
        crate::distributed::tcp::host_identity::subsystem_scope(&database, partition)
    )
}

/// Parse the archive epoch from an archive shard NQN of `database` and
/// `partition`, or `None` when the NQN is not an archive shard of that scope.
pub fn parse_archive_shard_epoch(nqn: &str, database: [u8; 16], partition: u32) -> Option<u64> {
    let prefix = format!(
        "nqn.2026-01.local.tidehunter:{}sub-arch-",
        crate::distributed::tcp::host_identity::subsystem_scope(&database, partition)
    );
    let rest = nqn.strip_prefix(&prefix)?;
    let (epoch_hex, shard_hex) = rest.split_once("-s")?;
    if epoch_hex.len() != 16 || shard_hex.len() != 4 {
        return None;
    }
    let epoch = u64::from_str_radix(epoch_hex, 16).ok()?;
    let shard = u32::from_str_radix(shard_hex, 16).ok()?;
    // Rebuild with the canonical builder so `+`/uppercase forms and trailing
    // junk are rejected and the parser cannot drift from the builder.
    (archive_shard_nqn(database, partition, epoch, shard) == nqn).then_some(epoch)
}

/// Deterministic archive namespace identity for a retained `(generation,
/// file_index)` at `slot` in its archive shard. UUID is stable per file
/// identity; NSID is the slot (`1..=1024`).
pub fn archive_export_name(
    database: [u8; 16],
    partition: u32,
    archive_epoch: u64,
    shard: u32,
    slot: u64,
    generation: u64,
    file_index: u64,
) -> WalExportName {
    let digest = |domain: &[u8], epoch: u64, index: u64| {
        let mut hash = blake2b_simd::Params::new().hash_length(16).to_state();
        hash.update(domain);
        hash.update(&database);
        hash.update(&partition.to_be_bytes());
        hash.update(&epoch.to_be_bytes());
        hash.update(&index.to_be_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(hash.finalize().as_bytes());
        id
    };
    let subsystem_id = {
        let mut hash = blake2b_simd::Params::new().hash_length(16).to_state();
        hash.update(b"tidehunter-live-archive-sub-v1");
        hash.update(&database);
        hash.update(&partition.to_be_bytes());
        hash.update(&archive_epoch.to_be_bytes());
        hash.update(&shard.to_be_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(hash.finalize().as_bytes());
        id
    };
    debug_assert!(slot < FILES_PER_SUBSYSTEM);
    WalExportName {
        subsystem: u64::from(shard),
        subsystem_id,
        nqn: archive_shard_nqn(database, partition, archive_epoch, shard),
        nsid: u32::try_from(slot + 1).unwrap_or(u32::MAX),
        uuid: digest(b"tidehunter-live-archive-v1", generation, file_index),
    }
}

pub fn wal_export_name(
    files_per_subsystem: u64,
    database: [u8; 16],
    partition: u32,
    epoch: u64,
    file_index: u64,
) -> WalExportName {
    let subsystem = file_index / files_per_subsystem;
    let digest = |domain: &[u8], index: u64| {
        let mut hash = blake2b_simd::Params::new().hash_length(16).to_state();
        hash.update(domain);
        hash.update(&database);
        hash.update(&partition.to_be_bytes());
        hash.update(&epoch.to_be_bytes());
        hash.update(&index.to_be_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(hash.finalize().as_bytes());
        id
    };
    let subsystem_id = digest(b"tidehunter-live-sub-v1", subsystem);
    let id = subsystem_id;
    let text = format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        id[0],
        id[1],
        id[2],
        id[3],
        id[4],
        id[5],
        id[6],
        id[7],
        id[8],
        id[9],
        id[10],
        id[11],
        id[12],
        id[13],
        id[14],
        id[15]
    );
    WalExportName {
        subsystem,
        subsystem_id,
        // DB/partition scope first (L2): databases sharing a host target never
        // share a subsystem name, and both sides derive the same name.
        nqn: format!(
            "nqn.2026-01.local.tidehunter:{}sub-{text}",
            crate::distributed::tcp::host_identity::subsystem_scope(&database, partition)
        ),
        nsid: (file_index % files_per_subsystem) as u32 + 1,
        uuid: digest(b"tidehunter-live-wal-v1", file_index),
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveBatchSummary {
    pub id: BatchId,
    pub version: BatchVersion,
    pub digest: PayloadDigest,
    pub encoded_len: u32,
    pub descriptor_count: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveGroupDescriptor {
    /// Complete native outer CRC frame size, including canonical padding.
    pub frame_len: u32,
    /// Outer frame CRC over the padded group payload.
    pub frame_crc: u32,
    pub batches: Vec<LiveBatchSummary>,
}

impl LiveGroupDescriptor {
    /// Construct metadata and exact bytes together so their CRC cannot diverge.
    pub fn from_group(group: &CompleteGroup) -> Result<(Self, Vec<u8>), GroupError> {
        let frame = group.live_frame()?;
        let batches = group
            .batches()
            .iter()
            .map(|batch| {
                Ok(LiveBatchSummary {
                    id: batch.id(),
                    version: batch.version(),
                    digest: batch.digest(),
                    encoded_len: u32::try_from(batch.encoded().len())
                        .map_err(|_| GroupError::TooLarge)?,
                    descriptor_count: u32::try_from(batch.record_descriptors().len())
                        .map_err(|_| GroupError::TooLarge)?,
                })
            })
            .collect::<Result<Vec<_>, GroupError>>()?;
        let descriptor = Self {
            frame_len: u32::try_from(frame.len()).map_err(|_| GroupError::TooLarge)?,
            frame_crc: u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]),
            batches,
        };
        Ok((descriptor, frame))
    }
}

/// Exact owner-derived WAL file identity. The file must remain pinned while
/// any target namespace or in-flight I/O can refer to it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveWalSegment {
    pub database: [u8; 16],
    pub partition: u32,
    pub epoch: u64,
    pub generation: u64,
    pub file_index: u64,
    pub path: PathBuf,
    pub bytes: u64,
    pub device: u64,
    pub inode: u64,
    pub block_size: u32,
}

/// One live namespace exposing one owner WAL file. Returned by the owner for
/// leases, record resolution and replay; also persisted in the live target
/// registry.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveTargetBinding {
    pub nqn: String,
    pub uuid: [u8; 16],
    pub nsid: u32,
    pub bytes: u64,
    pub block_size: u32,
    pub address: String,
    pub service: u16,
    pub transport: super::NvmeofTransport,
    pub readonly: bool,
    #[serde(default)]
    pub permanent: bool,
}

/// Owner-local authority and inode pin. Keep it until namespace and read
/// completions retire; it is not a transport message.
pub struct LiveRecordLease {
    pub segment: LiveWalSegment,
    pub offset: u64,
    pub len: u32,
    pub(crate) _plan: crate::distributed::storage::RecordReadPlan,
    pub(crate) _file_pin: Arc<std::sync::atomic::AtomicUsize>,
    /// Set by [`Self::into_read_pin`]: the returned pin owns both counters, so
    /// this lease must not release them again.
    pub(crate) moved: bool,
}

impl Drop for LiveRecordLease {
    fn drop(&mut self) {
        if self.moved {
            return;
        }
        // Release publishes the end of this lease to the retirement check.
        self._file_pin
            .fetch_sub(1, std::sync::atomic::Ordering::Release);
        self._plan._log.release_live_read_pin();
    }
}

impl LiveRecordLease {
    /// Split this lease into its metadata and a pin that holds both read-pin
    /// counters only.
    ///
    /// The owner keeps this pin in `NodeInventory::live_pins`. It deliberately
    /// does not retain the log or the record plan, so a fence can seal and
    /// reopen the log while the pin still defers a retirement of its file.
    pub(crate) fn into_read_pin(mut self) -> LiveReadPin {
        self.moved = true;
        LiveReadPin {
            // The pin owns the segment identity; the lease still drops it.
            segment: self.segment.clone(),
            file_pin: Arc::clone(&self._file_pin),
            log_pins: self._plan._log.live_read_pins_handle(),
        }
    }
}

/// One pinned owner WAL file: the file's read-pin counter and the log's total
/// counter. It holds no log handle, so the owner can drop the log at a fence
/// while `victims_pinned` still defers that file's retirement.
pub(crate) struct LiveReadPin {
    pub(crate) segment: LiveWalSegment,
    file_pin: Arc<std::sync::atomic::AtomicUsize>,
    log_pins: Arc<std::sync::atomic::AtomicUsize>,
}

#[cfg(test)]
impl LiveReadPin {
    /// Test-only constructor for a pin built without a record lease.
    pub(crate) fn new(
        segment: LiveWalSegment,
        file_pin: Arc<std::sync::atomic::AtomicUsize>,
        log_pins: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        Self {
            segment,
            file_pin,
            log_pins,
        }
    }
}

impl Drop for LiveReadPin {
    fn drop(&mut self) {
        // Release publishes the end of this pin to both retirement checks.
        self.file_pin
            .fetch_sub(1, std::sync::atomic::Ordering::Release);
        self.log_pins
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// One owner pin token: the authority epoch it was granted under, the control
/// session that asked for it, and the pinned files. It holds no log handle, so
/// it survives a fence that seals and reopens the log. The owner releases it
/// on the coordinator's `ReleaseLiveEpochPin`, or when the owning session
/// disconnects, so a zombie coordinator cannot defer retirement forever.
pub(crate) struct LiveEpochPin {
    pub(crate) epoch: u64,
    pub(crate) session: u64,
    pub(crate) files: Vec<LiveReadPin>,
}

/// One fragment remainder granted to a single writer. Offsets are global WAL
/// offsets; the final inode remains pinned until close or fenced recovery.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveWriteExtent {
    pub token: [u8; 16],
    pub segment: LiveWalSegment,
    pub start: u64,
    pub end: u64,
}

/// Cumulative adoption proof for one extent, not a persisted-root proof.
/// Summaries include opportunistically adopted frames. Compare the cumulative
/// count and digest at `adopted_end`, not merely at the requested lower bound.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveAdoption {
    pub token: [u8; 16],
    pub adopted_end: u64,
    pub receipt_count: u64,
    pub receipt_digest: [u8; 32],
    pub closed: bool,
}

/// The coordinator's committed-prefix witness for one extent (design §6.1).
///
/// Every frame below `committed_end` has a durable commit record; no frame at
/// or above it is acknowledged. The owner bounds its own scan, its adoption
/// rounds and the sealed replay at `committed_end`, and verifies the receipt
/// count and digest when it adopts exactly that prefix.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveCommitWitness {
    pub epoch: u64,
    pub token: [u8; 16],
    /// Absolute WAL offset the extent was granted at; the digest chain starts
    /// there, so a recovery can verify the witness without the live extent.
    pub start: u64,
    pub committed_end: u64,
    /// Cumulative receipts of the extent's prefix at `committed_end`.
    pub receipt_count: u64,
    pub receipt_digest: [u8; 32],
}

/// Extend the bounded I5 proof in physical receipt order. The fixed-width
/// fields below are exactly AppendedBatch's little-endian bincode encoding.
pub fn extend_live_receipt_digest(previous: [u8; 32], receipt: AppendedBatch) -> [u8; 32] {
    use blake2::{Blake2b, Digest, digest::consts::U32};
    let mut hash = Blake2b::<U32>::new();
    hash.update(b"tidehunter-live-extent-receipt-v1");
    hash.update(previous);
    hash.update(receipt.id().database);
    hash.update(receipt.id().operation);
    hash.update(receipt.version().epoch.to_le_bytes());
    hash.update(receipt.version().sequence.to_le_bytes());
    hash.update(receipt.digest().0);
    hash.update(receipt.address().partition.to_le_bytes());
    hash.update(receipt.address().segment_generation.to_le_bytes());
    hash.update(receipt.address().offset.to_le_bytes());
    hash.update(receipt.address().len.to_le_bytes());
    hash.finalize().into()
}

#[cfg(test)]
mod archive_name_tests;
#[cfg(test)]
mod export_name_tests;
