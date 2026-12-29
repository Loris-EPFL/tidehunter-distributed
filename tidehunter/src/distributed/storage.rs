//! Native WAL-backed partition authority with bounded resident pending metadata.
//!
//! WAL replay keeps a bounded retry window.
//! Recovery permanently seals an old epoch and scans from its owner position.
//! Whole-file retirement requires a durable recovery/reachability decision;
//! relocation copies live values first, and physical addresses are never reused.

use super::MAX_FRAME_BYTES;
use super::codec::{BatchLimits, CodecError, CompleteBatch, Mutation};
use super::durability::frontier::FrontierError;
use super::frame::{self, Kind, Stream};
use super::group::{CompleteGroup, FRAME_HEADER_LEN, GroupError, GroupLimits, LIVE_BLOCK_SIZE};
use super::types::{BatchId, BatchVersion, PhysicalValueAddress, RequestAuthority};
use super::{durability, nvmeof, tcp};
use crate::crc::CrcFrame;
use crate::key_shape::KeyShape;
use crate::lock::DbLock;
use crate::metrics::Metrics;
#[cfg(test)]
pub(crate) use crate::wal::WalMemberReadPolicy;
use crate::wal::{Wal, WalError, WalWriter};
use crate::{WalKind, WalLayout, WalPosition};
use arc_swap::ArcSwap;
use minibytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::FileExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const REGISTRATION: &str = "partition-registration-v5";
const OLD_REGISTRATION: &str = "partition-registration-v4";
pub(super) const SEAL: &str = "partition-seal-v5";
/// Bound of one metadata file. The largest is the authority manifest at the
/// stream bound: about 8 MiB.
const MAX_METADATA_BYTES: u64 = 16 * 1024 * 1024;
const LIVE_REGISTRATION: &str = "partition-live-nvmeof-v1";
/// [`LIVE_BLOCK_SIZE`] for offsets and lengths.
const BLOCK_BYTES: u64 = LIVE_BLOCK_SIZE as u64;
/// Exclusive end of the 45-bit stream offset space: a frame must end below
/// this bound so its start offset fits the V5 packed address.
pub(crate) const MAX_STREAM_END: u64 = 1u64 << 45;

/// Refuses a frame whose exclusive end reaches the 45-bit offset bound.
fn check_stream_end(start: u64, len: u64) -> Result<(), StorageError> {
    let end = start.checked_add(len).ok_or(StorageError::Capacity)?;
    if end >= MAX_STREAM_END {
        return Err(StorageError::Capacity);
    }
    Ok(())
}
/// Bound of the batches a coordinator keeps a retry window for.
pub const WAL_REPLAY_WINDOW_BATCHES: usize = 4096;
mod adopt;
pub(crate) use adopt::ADOPTION_ROUND_FRAMES;
use adopt::{AdoptedBatch, AdoptionRound, LiveFrameStep, retained};
mod close;
mod error;
pub use error::StorageError;
mod lease;
mod listing;
mod metadata;
pub use metadata::ScanStart;
use metadata::{Registration, SEAL_FORMAT, SealedEnd, read_seal};
pub(crate) use metadata::{
    decode_metadata, encode_metadata, install_empty_trim_seal, install_metadata, read_metadata,
    read_metadata_payload, trim_sealed_end,
};
use metadata::{highest_wal_end, wal_file_entry, wal_file_id};
mod open;
mod partition;
#[cfg(test)]
pub use partition::NATIVE_FRAGMENT_BYTES;
pub use partition::{PartitionConfig, StaticInventory};
mod persist;
mod receipt;
use receipt::validate_batch;
pub use receipt::{AppendedBatch, DurableBatch};
pub(crate) use receipt::{log_stream, member_position, receipt_for};
mod frame_limit;
mod record_lease;
pub(crate) use frame_limit::check_frame_capacity;
mod wal_replay;
pub use wal_replay::DecodedGroup;
#[cfg(test)]
pub use wal_replay::ReplayPage;
use wal_replay::WalRoot;
pub(crate) use wal_replay::aligned_replay_start;
#[cfg_attr(test, path = "storage/tests/hooks.rs")]
mod hooks;
use hooks::{BatchExtent, LogHooks, RoundHooks, StateHooks, Stopwatch};
#[cfg(test)]
pub(crate) use test_access::events::{
    BusyCause, BusyEvent, CrashCut, LivePausePoint, LiveTestAdoption, LiveTestLeaseTiming,
};
mod durable_progress;
#[cfg(test)]
mod test_access;
pub use durable_progress::LogDurableProgress;
use durable_progress::ProgressTail;
mod file_inventory_page;
#[cfg(test)]
pub(crate) mod live_append;
mod local_types;
pub use local_types::{LocalDbError, LocalDbStats, LocalInventoryConfig, LostWrites};
mod retired_files;
pub use retired_files::{FileSeal, PendingRetirement};
use retired_files::{RetiredFiles, validate_root_sets};
mod file_retirement;
pub use file_retirement::{RetireProof, RetirementOutcome, RetirementWitness, WalInode};
mod relocation_scan;
pub use relocation_scan::{RelocationBatch, RelocationCursor, RelocationPage, RelocationPut};
mod file_seal;
mod leased_member;
mod lifecycle;
pub(crate) use leased_member::RecordReadPlan;
use lifecycle::Lifecycle;
#[cfg(test)]
pub(crate) use test_access::member_address_of_reference;

fn duration_ns(duration: std::time::Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

struct OpenLiveExtent {
    extent: super::nvmeof::live_storage::LiveWriteExtent,
    allocation: crate::wal::ExternalWalAllocation,
    adoption: super::nvmeof::live_storage::LiveAdoption,
    closing: bool,
    // Independent scratch for close and the revoked-tail seal scan.
    buffer: Vec<u8>,
    round: Arc<Mutex<AdoptionRound>>,
    /// The lease timings this grant was answered with. A repeated prelease
    /// answers from them, so its reply repeats the grant instead of measuring
    /// a new one.
    lease: super::tcp::LeaseProfile,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum WriterPoison {
    // Validation failed before publication. Only the earlier appended prefix
    // may still be synced; the unresolved external allocation stays pinned.
    IncompleteLiveFrame,
    Fatal,
}

struct State {
    // This must drop before writer: the tracker can be waiting for this pin.
    open_live_extent: Option<OpenLiveExtent>,
    next_live_extent: Option<OpenLiveExtent>,
    /// The last plain lease request this log granted, with its extent's token.
    /// A repeat of that request never grants a second extent.
    plain_lease: Option<([u8; 16], [u8; 16])>,
    last_live_adoption: Option<super::nvmeof::live_storage::LiveAdoption>,
    live: bool,
    lifecycle: Lifecycle,
    // Writer drops before the directory lock. It joins its native workers, so
    // shutdown can wait but cannot release a live path.
    writer: Option<WalWriter>,
    // Shared immutable snapshot: lock holders clone the `Arc`, never the seal
    // set. Writers copy it outside `state` under `persistence`, then swap it.
    wal_root: Option<Arc<WalRoot>>,
    /// Sequence of the last batch of the last adopted or recovered frame; a
    /// live frame must start above it.
    last_sequence: Option<u64>,
    /// Last batch sequence of each live file without a seal yet, by the
    /// file's start. The file seal records it.
    file_last_sequences: std::collections::BTreeMap<u64, u64>,
    appended_end: u64,
    durable_end: u64,
    // Versions at the appended and durable ends; moves with them under this lock.
    progress: ProgressTail,
    // Proof owned by this append-only handle, never a highest allocated file.
    // A new file requires a new namespace barrier. Rooted history permits
    // sealed whole-file retirement, never physical address reuse.
    namespace_synced_file: Option<crate::wal::position::WalFileId>,
    // The highest file preallocated for a grant, by preparation or by a grant.
    prepared_file: Option<crate::wal::position::WalFileId>,
    poison: Option<WriterPoison>,
    sealed: bool,
    stats: PartitionStats,
    live_file_preparation: LiveFilePreparationStats,
    hooks: StateHooks,
}

/// Counters for this open handle, not recovered durability or publication proof.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct PartitionStats {
    pub appended_groups: u64,
    /// Completed explicit per-group file persistence calls. Creation and sealing
    /// also perform I/O, and background native syncs are not counted here.
    pub persistence_barriers: u64,
    /// Successful explicit WAL-directory syncs for used files. Creation,
    /// sealing and recovery namespace I/O are excluded.
    pub namespace_syncs: u64,
    /// WAL file data syncs (fdatasync) of completed persistence barriers; a
    /// failed barrier does not add to it. Cold-read scoped proofs, creation and
    /// recovery are excluded.
    pub wal_file_syncs: u64,
    /// Stays 0: an owner read requests no persistence. Leaves the wire with the
    /// next format change.
    pub read_persist_requests: u64,
    /// Retirement finish passes deferred because the allocator had not passed
    /// a victim. Exported from the owner's file maintenance counters.
    pub deferred_retirements: u64,
    /// Both stay 0: the owner retains no record descriptors. They leave the
    /// wire with the next format change.
    pub registered_records: usize,
    pub reference_metadata_bytes: usize,
}

/// Owner-local preparation counters; not carried by the statistics protocol.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LiveFilePreparationStats {
    pub live_files_prepared: u64,
    pub live_files_published: u64,
    pub live_file_prepare_failures: u64,
    pub live_file_prewrite_bytes: u64,
    pub live_file_prewrite_ns: u64,
    pub live_file_prewrite_files: u64,
}

#[cfg(test)]
mod busy_events_tests;

/// A local storage node component; caller threads serialize appends per partition.
/// Different instances/partitions may append concurrently.
pub struct PartitionLog {
    hooks: LogHooks,
    state: Mutex<State>,
    durable_frontier: AtomicU64,
    // A successful sealed-stream page proves its next cursor is a frame boundary.
    replay_next: AtomicU64,
    // Appended/synced frontier of the durability layer. Set once by the node's
    // control owner, which also owns the single syncer thread. Appends publish
    // into it under `state`, so the frontier follows WAL order exactly.
    frontier: std::sync::OnceLock<Arc<super::durability::frontier::Frontier>>,
    // Serialize disk barriers/sealing without blocking immutable reference reads.
    persistence: Mutex<()>,
    // New file pins serialize only with retirement, never ordinary WAL fsync.
    // False permanently closes read admission after an interrupted retirement.
    read_admission: parking_lot::RwLock<bool>,
    // Serializes serving-stream retirements of this log from the counter
    // reservation through commit or rollback, so a closed counter another pass
    // observes always belongs to a committed pass. Lock order:
    // `serving_retirement` -> `read_admission` (leaf below the lifecycle and
    // inventory locks), and `serving_retirement` -> lifecycle -> inventory.
    // The live-control gate sits above the lifecycle gate on the control paths
    // that take it; no path takes this mutex while holding either.
    serving_retirement: Mutex<()>,
    /// Total record pins of this log. The handle is shared with the owner's
    /// in-memory pins, which hold no log reference.
    live_read_pins: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    live_stream: bool,
    // Recovery of this handle stopped at a lost, torn or invalid frame and a valid
    // frame followed later: a hole below the recovered tail. Owner continuity input.
    recovery_hole: bool,
    wal: Arc<Wal>,
    registration: Registration,
    /// `registration.config.layout()`, kept so that naming a WAL file
    /// allocates nothing but the path.
    layout: WalLayout,
    shape: ArcSwap<KeyShape>,
    path: PathBuf,
    _lock: DbLock,
    // A local database root cannot reopen while any partition/worker handle
    // survives. Drop this after the partition lock and all native WAL workers.
    _local_authority: Option<Arc<DbLock>>,
}

impl PartitionLog {
    pub fn config(&self) -> &PartitionConfig {
        &self.registration.config
    }

    pub(crate) fn retain_local_authority(mut self, lock: Arc<DbLock>) -> Self {
        self._local_authority = Some(lock);
        self
    }

    pub fn stats(&self) -> PartitionStats {
        self.state.lock().stats
    }

    pub fn live_file_preparation_stats(&self) -> LiveFilePreparationStats {
        let mut stats = self.state.lock().live_file_preparation;
        (
            stats.live_file_prewrite_bytes,
            stats.live_file_prewrite_ns,
            stats.live_file_prewrite_files,
        ) = self.wal.external_prewrite_stats();
        stats
    }
}

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod native_layout_tests;
#[cfg(test)]
mod tests;
