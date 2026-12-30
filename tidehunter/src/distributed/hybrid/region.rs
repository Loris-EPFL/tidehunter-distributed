//! The control region of the remote index and its byte-cadence arithmetic.
//!
//! Native Tidehunter stores a `ControlRegion` (sentinel, version, bincode)
//! whose cut is a local WAL offset. The hybrid control region stores the same
//! native snapshot container with a [`BatchVersion`] cut, plus two things the
//! multi-owner value WAL needs and native never did:
//!
//! * `streams` — the per-owner replay table
//!   `[(partition, generation, replay_from, synced_end)]`. A single cut cannot
//!   address N independent offset spaces, so recovery replays each stream from
//!   its own offset and merges by version.
//! * `cell_bytes` — each cell's `flushed_at`, a value-byte position. Native's
//!   cadence thresholds are byte distances (`snapshot_written_bytes`,
//!   `snapshot_unload_threshold`); a version cut cannot be compared to a byte
//!   distance, so the byte position is a separate scalar. It is advisory for
//!   pacing only and never decides what the index may flush or what is
//!   durable.
//!
//! The file uses the native layout — 8-byte sentinel `u64::MAX`, 4-byte
//! little-endian version, then the bincode payload — with the version of
//! [`CONTROL_REGION_VERSION`]. The native reader refuses it and this
//! reader refuses every other version: such a directory is never silently
//! reinterpreted as a native one, whose 12-byte positions would be misread, and
//! older regions are refused instead of migrating their semantics.

use super::location::{LocationTable, LocationTableBuilder, MAX_LOCATIONS, StreamLocation};
use crate::cell::CellId;
use crate::container::LargeTableContainer;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::index::position::IndexCut;
use crate::key_shape::{KeyShape, KeyType};
use crate::large_table::SnapshotEntryData;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg_attr(test, path = "region/tests/hooks.rs")]
mod hooks;
mod index;

use index::IndexRegion;

/// Size of the native sentinel + version header.
const HEADER_LEN: usize = 12;
/// Native sentinel ("this is a versioned control region, not V1 bincode").
const SENTINEL: u64 = u64::MAX;
/// Format 10 of the remote index's control region (native keeps 3 and 4). Rows
/// carry 59-bit offsets, 25-bit length codes, 18-bit epochs and 49-bit
/// sequences; `StreamFront` carries `synced_end`.
pub(super) const CONTROL_REGION_VERSION: u32 = 10;

/// Upper bound on the owner streams one control region (and the coordinator's
/// position and callback-start tables) may name.
///
/// A stream is one `(owner partition, fencing generation)` pair the database
/// still references. A generation that holds data stays until relocation has
/// passed it, so without relocation every open that writes keeps one, and this
/// fixed number is the failure boundary. The open's invariant is
/// `owners × (retained generations + 1) <= bound`, enforced at the generation
/// reservation before anything is persisted: with the production bound of
/// 65,536, 4,095 retained generations at 16 owners and 2,047 at 32. Size at
/// that bound: a stored `StreamFront` is 4 + 8 + 8 = 20 B, so the region part
/// is about 1.3 MiB, and the authority manifest stays below its metadata limit.
/// A store refuses a region over the bound and a publication fails closed;
/// nothing is ever truncated, because dropping a stream would drop its replay
/// start. At 75 % the open warns, raises the pressure gauge and asks for a
/// priority relocation. Unit tests use a smaller bound, so that opens at the
/// bound stay fast.
pub(crate) const MAX_REGION_STREAMS: usize = hooks::REGION_STREAM_BOUND;
/// [`MAX_REGION_STREAMS`] outside unit tests.
pub(crate) const PRODUCTION_REGION_STREAMS: usize = 65_536;

/// One owner stream's replay start, persisted with the snapshot.
///
/// `replay_from` is inclusive: replay batches with version `>= replay_from`'s
/// owner offset. It is the lowest offset of a published batch above the flush
/// target, or the stream tail when there is none.
///
/// `synced_end` is the end of the last frame the owner had reported synced
/// when the region was stored (0 when it reported none). A recovery scan that
/// stops below it has lost synced data.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct StreamFront {
    pub(crate) partition: u32,
    pub(crate) generation: u64,
    pub(crate) replay_from: u64,
    pub(crate) synced_end: u64,
}

/// A retained older fencing generation of one owner, as the coordinator knows
/// it when it builds the rows of a region store.
///
/// Older generations are sealed: nothing is appended to them any more, so the
/// owner's `durable_end` is final for the process that holds it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OlderStream {
    pub(crate) partition: u32,
    pub(crate) generation: u64,
    /// The publisher position's `durable_end` (the quantity trim eligibility
    /// compares a row against), or `None` when the coordinator holds no
    /// position for the stream.
    pub(crate) durable_end: Option<u64>,
}

/// The row an older stream gets in a region stored at `cut`, and whether the
/// row had to be carried because its end is unknown.
///
/// Epoch and fencing generation are one counter, so every version of
/// generation `k` is below `{k + 1, 0}`. A store whose `cut.epoch > k` has every
/// batch of `k` in the stored blobs (native `replay_from`: nothing below the
/// cut is replayed), so the stream needs no replay: its row is the owner's
/// `durable_end`. Below that cut the row only carries `previous` (the row
/// already stored, else 0): replay starts no later than the last store said.
/// The row never moves back. An unknown end carries `previous` and reports
/// itself, so a stream is never dropped from the region and never advanced
/// without proof.
pub(super) fn older_replay_from(
    previous: u64,
    cut: BatchVersion,
    stream: &OlderStream,
) -> (u64, bool) {
    match stream.durable_end {
        Some(end) if cut.epoch > stream.generation => {
            // An older stream was replayed at open from its stored row, and the
            // replay refuses a start above the owner's end, so `max` equals
            // `end` in every reachable state. The assert documents it.
            debug_assert!(
                previous <= end,
                "older row {previous} of generation {} is above its durable end {end}",
                stream.generation
            );
            (previous.max(end), false)
        }
        Some(_) => (previous, false),
        None => (previous, true),
    }
}

/// Native control-region payload plus the hybrid-only fields.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct HybridControlRegion {
    pub(crate) region: IndexRegion,
    pub(crate) streams: Vec<StreamFront>,
    pub(crate) cell_bytes: BTreeMap<(u8, CellId), u64>,
    /// Append-only location table: ID `i` names `locations[i]`. Never truncated
    /// or reused, so an old index row can never resolve to another stream.
    pub(crate) locations: Vec<StreamLocation>,
    /// Live value-byte counter at this store. Reopen restarts the counter here.
    pub(super) byte_counter: u64,
    /// Exclusive published floor read immediately before `byte_counter` at this
    /// store. Replay adds only bytes of batches at or above this version.
    pub(crate) published_floor: BatchVersion,
    /// The highest version any stored region named through (its head, the
    /// `DropCells` floor, the captured cell frontiers and the relocation
    /// copies), never lowered; `{0, 0}` with no region. Open compares it with
    /// the recovered state cut and refuses a stored index above the recovered
    /// end.
    pub(crate) stored_head: BatchVersion,
}

impl HybridControlRegion {
    #[allow(
        clippy::too_many_arguments,
        reason = "constructor mirrors the persisted control-region fields"
    )]
    pub(crate) fn new(
        snapshot: LargeTableContainer<SnapshotEntryData<BatchVersion>>,
        cut: BatchVersion,
        key_shape: &KeyShape,
        streams: Vec<StreamFront>,
        cell_bytes: BTreeMap<(u8, CellId), u64>,
        locations: Vec<StreamLocation>,
        byte_counter: u64,
        published_floor: BatchVersion,
        stored_head: BatchVersion,
    ) -> Self {
        Self {
            region: IndexRegion::new(snapshot, cut, key_shape),
            streams,
            cell_bytes,
            locations,
            byte_counter,
            published_floor,
            stored_head,
        }
    }

    /// The cut this region represents (exclusive: every batch below it is in
    /// the stored index).
    pub(crate) fn last_position(&self) -> BatchVersion {
        self.region.last_position()
    }

    /// Open preparation: the snapshot extension for newly declared keyspaces,
    /// then the native shape check.
    ///
    /// Both steps are the native control-region methods; a
    /// removed keyspace still fails the shape check, and a newly declared one
    /// gets an empty cell map so the table's `SnapshotEntryData` list matches
    /// the shape. The cut and the stored snapshot content are unchanged.
    fn prepare_for_open(&mut self, key_shape: &KeyShape) {
        self.region.extend_snapshot_if_needed(key_shape);
        self.region.verify_shape(key_shape);
    }

    /// Bound check against the fixed stream bound and the shape's cell count.
    ///
    /// Called after a read, before the region is trusted: a corrupt or foreign
    /// file cannot name more streams or cells than the bound allows. Partition
    /// membership is a separate check (`HybridTable::validate_partitions`),
    /// because partition ids are arbitrary owner ids, not indexes.
    pub(super) fn validate_bounds(
        &self,
        max_streams: usize,
        max_cells: usize,
    ) -> Result<(), LocalDbError> {
        if self.streams.len() > max_streams {
            return Err(LocalDbError::new(format!(
                "control region names {} owner streams; the bound is {max_streams}",
                self.streams.len()
            )));
        }
        if self.cell_bytes.len() > max_cells {
            return Err(LocalDbError::new(format!(
                "control region names {} cells; the shape has {max_cells}",
                self.cell_bytes.len()
            )));
        }
        if self.locations.len() > MAX_LOCATIONS {
            return Err(LocalDbError::new(format!(
                "control region names {} locations; the 19-bit bound is {MAX_LOCATIONS}",
                self.locations.len()
            )));
        }
        Ok(())
    }
}

/// The most cells `shape` can name in a control region: the exact count of
/// every uniform keyspace. A prefix-addressed keyspace has a data-dependent
/// cell set, so it adds no static bound.
pub(super) fn max_region_cells(shape: &KeyShape) -> usize {
    shape
        .iter_ks()
        .fold(0usize, |total, ks| match ks.key_type() {
            KeyType::Uniform(config) => total.saturating_add(config.num_cells(ks)),
            KeyType::PrefixedUniform(_) => usize::MAX,
        })
}

/// The control-region file of one database.
pub(crate) struct HybridRegionStore {
    path: PathBuf,
    last_position: BatchVersion,
    stored_head: BatchVersion,
    streams: Vec<StreamFront>,
    /// The stored location table; a store must extend it by an append-only
    /// prefix and never remove, change or reorder an entry.
    locations: Vec<StreamLocation>,
    hooks: hooks::Hooks,
}

impl std::fmt::Debug for HybridRegionStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridRegionStore")
            .field("path", &self.path)
            .field("last_position", &self.last_position)
            .field("streams", &self.streams)
            .finish()
    }
}

impl HybridRegionStore {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self {
            path,
            last_position: <BatchVersion as IndexCut>::NONE,
            stored_head: <BatchVersion as IndexCut>::NONE,
            streams: Vec::new(),
            locations: Vec::new(),
            hooks: Default::default(),
        }
    }

    /// Prepares the region the caller read from `path` for open: the native
    /// shape check plus the snapshot extension for newly declared keyspaces
    /// A fresh directory has none and passes without a check.
    ///
    /// The caller **MUST** also call [`HybridControlRegion::validate_bounds`]
    /// with the configured stream count and the shape's cell count before
    /// trusting the replay table or `cell_bytes`.
    pub(crate) fn loaded(
        path: PathBuf,
        key_shape: &KeyShape,
        region: Option<HybridControlRegion>,
    ) -> (Self, Option<HybridControlRegion>) {
        let mut store = Self::new(path);
        let region = region.map(|mut region| {
            region.prepare_for_open(key_shape);
            store.last_position = region.last_position();
            store.stored_head = region.stored_head;
            store.streams = region.streams.clone();
            store.locations = region.locations.clone();
            region
        });
        (store, region)
    }

    /// Low-level read and header/format validation.
    ///
    /// The caller **MUST** call [`HybridControlRegion::prepare_for_open`]
    /// (native `verify_shape` plus the snapshot extension for newly declared
    /// keyspaces) before trusting the snapshot; [`Self::loaded`] does it.
    pub(crate) fn read(path: &Path) -> Result<Option<HybridControlRegion>, LocalDbError> {
        // No size limit, as native: the file is one this engine stored.
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(LocalDbError::new(format!(
                    "failed to read control region {}: {error}",
                    path.display()
                )));
            }
        };
        if bytes.len() < HEADER_LEN {
            return Err(LocalDbError::new(format!(
                "control region {} is {} bytes, shorter than the {HEADER_LEN}-byte header",
                path.display(),
                bytes.len(),
            )));
        }
        let sentinel = read_u64(&bytes, 0);
        if sentinel != SENTINEL {
            return Err(LocalDbError::new(format!(
                "control region {} is not a versioned Tidehunter control region; \
                 refusing legacy or foreign data (expected sentinel {SENTINEL:#x})",
                path.display(),
            )));
        }
        let found = read_u32(&bytes, 8);
        let expected = CONTROL_REGION_VERSION;
        if found != expected {
            let reason = if matches!(found, 5..=9) {
                "an older hybrid format is refused without migration; load the database \
                 again into a new directory"
            } else {
                "a native version-3 or Exact directory is also refused; load the \
                 database again into a new directory"
            };
            return Err(LocalDbError::new(format!(
                "control region {} has version {found}; the hybrid index requires \
                 version {expected} ({reason})",
                path.display(),
            )));
        }
        bincode::deserialize(&bytes[HEADER_LEN..])
            .map(Some)
            .map_err(|error| {
                LocalDbError::new(format!(
                    "control region {} is corrupt: {error}",
                    path.display()
                ))
            })
    }

    /// The `stored_head` of the loaded region (`{0, 0}` with no region).
    pub(crate) fn stored_head(&self) -> BatchVersion {
        self.stored_head
    }

    /// Durably replaces the control region. When this returns, a crash reopens
    /// this region, so the caller may then delete index files only the
    /// previous region referenced.
    pub(crate) fn store(&mut self, region: HybridControlRegion) -> Result<(), LocalDbError> {
        // Fail closed before anything is written: never truncate a stream, since
        // dropping one would drop its replay start.
        if region.streams.len() > MAX_REGION_STREAMS {
            return Err(LocalDbError::new(format!(
                "control region would name {} owner streams; the bound is {MAX_REGION_STREAMS}",
                region.streams.len()
            )));
        }
        if region.locations.len() > MAX_LOCATIONS {
            return Err(LocalDbError::new(format!(
                "control region would name {} locations; the 19-bit bound is {MAX_LOCATIONS}",
                region.locations.len()
            )));
        }
        let new_position = region.last_position();
        if new_position < self.last_position {
            return Err(LocalDbError::new(format!(
                "control region last_position regressed: new={new_position:?} < old={:?}",
                self.last_position
            )));
        }
        if region.stored_head < self.stored_head {
            return Err(LocalDbError::new(format!(
                "control region stored_head regressed: new={:?} < old={:?}",
                region.stored_head, self.stored_head
            )));
        }
        // The location table is append-only and never reused: a new region may
        // extend the stored table but may not remove, change or reorder an
        // entry, or an old index row would resolve to another stream.
        if region.locations.len() < self.locations.len()
            || region.locations[..self.locations.len()] != self.locations[..]
        {
            return Err(LocalDbError::new(format!(
                "control region location table is not an append-only prefix of the stored \
                 table (new {} entries, stored {})",
                region.locations.len(),
                self.locations.len()
            )));
        }
        let mut serialized = Vec::with_capacity(HEADER_LEN + 64 * 1024);
        serialized.extend_from_slice(&SENTINEL.to_le_bytes());
        serialized.extend_from_slice(&CONTROL_REGION_VERSION.to_le_bytes());
        bincode::serialize_into(&mut serialized, &region).map_err(|error| {
            LocalDbError::new(format!(
                "failed to serialize control region {}: {error}",
                self.path.display()
            ))
        })?;

        let temp = self.path.with_extension("v7.tmp");
        let write = || -> std::io::Result<()> {
            let mut file = fs::File::create(&temp)?;
            file.write_all(&serialized)?;
            file.sync_all()
        };
        write().map_err(|error| {
            LocalDbError::new(format!(
                "failed to write control region {}: {error}",
                temp.display()
            ))
        })?;
        fs::rename(&temp, &self.path).map_err(|error| {
            LocalDbError::new(format!(
                "failed to rename control region {} to {}: {error}",
                temp.display(),
                self.path.display()
            ))
        })?;
        self.hooks.after_rename();
        // Make the new name durable. Until then a crash can reopen the
        // previous control region, which can reference files the caller
        // deletes after this call.
        let directory = self.path.parent().ok_or_else(|| {
            LocalDbError::new(format!(
                "control region file {} has no parent directory",
                self.path.display()
            ))
        })?;
        fs::File::open(directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| {
                LocalDbError::new(format!(
                    "failed to sync control region directory {}: {error}",
                    directory.display()
                ))
            })?;
        self.last_position = new_position;
        self.stored_head = region.stored_head;
        self.streams = region.streams;
        self.locations = region.locations;
        Ok(())
    }

    /// Appends the retained manifest streams and the serving generation to the
    /// stored location table and freezes the result for the open lifetime.
    ///
    /// The stored table is updated in memory so the next region store persists
    /// the new rows. A crash before that store leaves the previous region
    /// authoritative; its table names only the streams its own blobs reference.
    pub(super) fn allocate_locations(
        &mut self,
        retained: &[(u32, u64)],
        serving_epoch: u64,
        partitions: &[u32],
    ) -> Result<Arc<LocationTable>, LocalDbError> {
        let mut builder = LocationTableBuilder::new(self.locations.clone())?;
        for &(partition, generation) in retained {
            builder.allocate(partition, generation)?;
        }
        for &partition in partitions {
            builder.allocate(partition, serving_epoch)?;
        }
        let table = builder.freeze(partitions)?;
        self.locations = table.stored();
        Ok(table)
    }

    pub(crate) fn last_position(&self) -> BatchVersion {
        self.last_position
    }

    pub(crate) fn stream_fronts(&self) -> &[StreamFront] {
        &self.streams
    }
}

fn read_u64(bytes: &[u8], at: usize) -> u64 {
    let mut raw = [0u8; 8];
    raw.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(raw)
}

fn read_u32(bytes: &[u8], at: usize) -> u32 {
    let mut raw = [0u8; 4];
    raw.copy_from_slice(&bytes[at..at + 4]);
    u32::from_le_bytes(raw)
}

impl HybridControlRegion {
    /// Refuses, as the table open would, `streams` that need more location IDs
    /// than the database has left, and warns when 90 percent are used.
    pub(crate) fn check_location_room(
        &self,
        streams: impl Iterator<Item = (u32, u64)>,
    ) -> Result<(), LocalDbError> {
        let mut builder = LocationTableBuilder::new(self.locations.clone())?;
        for (partition, generation) in streams {
            builder.allocate(partition, generation)?;
        }
        let used = builder.len();
        if used >= MAX_LOCATIONS / 10 * 9 {
            eprintln!(
                "warning: the database used {used} of the {MAX_LOCATIONS} location IDs of its \
                 life (one per owner and open); load it into a new database before it uses them all"
            );
        }
        Ok(())
    }
}

/// Native root trigger: `written > snapshot_written_bytes` (strictly greater),
/// expressed over the value-byte counter and the stored offsets.
pub(super) fn snapshot_due(current: u64, stored: u64, snapshot_written_bytes: u64) -> bool {
    current.saturating_sub(stored) > snapshot_written_bytes
}

/// Native staleness threshold: `current - snapshot_unload_threshold`.
pub(super) fn stale_threshold(current: u64, snapshot_unload_threshold: u64) -> u64 {
    current.saturating_sub(snapshot_unload_threshold)
}

#[cfg(test)]
mod tests;
