use crate::WalPosition;
use crate::config::Config;
use crate::container::LargeTableContainer;
use crate::key_shape::{KeyShape, KeySpace};
use crate::large_table::SnapshotEntryData;
use crate::metrics::Metrics;
use crate::wal::layout::WalLayout;
use crate::wal::position::{IndexCut, LastProcessed, WalFileId};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufReader, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

/// On-disk control-region format version.
///
/// The file layout is either:
///
/// - **V1** (legacy): raw `bincode`-serialized [`legacy_v1::ControlRegionV1`]
///   starting at byte 0. No header. Distinguished by the fact that the first
///   8 bytes decode as a plausible `last_position: u64` — never the
///   versioned-header sentinel.
/// - **V2** (legacy) / **V3** / **V4**: 8-byte little-endian sentinel
///   `u64::MAX`, followed by a 4-byte little-endian version number, followed
///   by the `bincode`-serialized control-region payload. The version field
///   selects the payload schema: V2 = pre-sharding `IndexLevels` (positions
///   only); V3 = current layout with optional shard btrees per cell; V4 = a
///   `bincode`-serialized [`SideWalState`] followed by the V3 payload. Using
///   `u64::MAX` as the discriminator works because the first field of the
///   V1 layout is `last_position: u64`, which would only take the value
///   `u64::MAX` in a pathological/corrupt file — never in a real database.
///
/// Writers emit their instantiation's version: native V4 when the snapshot
/// may hold generation-flagged positions (see [`SideWalState`]) and V3
/// otherwise, a version-carrying instantiation its own version. Readers detect
/// the sentinel and accept only their instantiation's version (plus, for the
/// native instantiation, the V4 side-WAL layout and the legacy V2/V1 layouts
/// it can migrate). A binary that does not know side WALs stops at the V4
/// version number instead of resolving flagged positions against the main WAL,
/// where they read as garbage-collected records.
const CONTROL_REGION_V2_SENTINEL: u64 = u64::MAX;
const CONTROL_REGION_V2_VERSION: u32 = 2;
const CONTROL_REGION_V3_VERSION: u32 = 3;
const CONTROL_REGION_V4_VERSION: u32 = 4;
const CONTROL_REGION_V2_HEADER_LEN: usize = 12;

/// Named refusal message for the index-format gate (plan I9): the control
/// region on disk was written by a different index instantiation — a native
/// byte cut and a hybrid batch version are not interchangeable, so either side
/// refuses the other's file instead of reinterpreting it.
pub(crate) const CONTROL_REGION_VERSION_MISMATCH: &str = "control region version mismatch";

/// What a control region records about the side WALs its snapshot points
/// into. Present exactly when a side WAL held bytes at the store, which is
/// when the snapshot may hold generation-flagged positions.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[doc(hidden)] // Reachable through `ControlRegion`, which tools/tideconsole reads
pub struct SideWalState {
    /// `Config::wal_generations` the flagged positions are encoded with.
    wal_generations: u8,
    /// Durable watermark of each side WAL at the store, indexed by
    /// `generation - 1`. Every flagged position in the snapshot lies below
    /// the watermark of its generation.
    watermarks: Vec<u64>,
    /// The key spaces that have had records promoted to a side WAL: the
    /// only ones whose levels can hold a flagged position.
    promoted_keyspaces: Vec<KeySpace>,
    /// The files of each side WAL that were reclaimed, indexed by
    /// `generation - 1`: no position in the snapshot points into one, and a
    /// database opened from this control region neither needs them nor
    /// keeps them.
    reclaimed_files: Vec<Vec<WalFileId>>,
}

impl SideWalState {
    /// The state to store next to a snapshot taken with the side WALs at
    /// `watermarks`, after records of `promoted_keyspaces` were promoted.
    /// `None` while every side WAL is empty: no position can point into
    /// one, and the control region stays readable by a binary that does not
    /// know side WALs.
    pub(crate) fn for_store(
        wal_generations: u8,
        watermarks: Vec<u64>,
        promoted_keyspaces: Vec<KeySpace>,
        reclaimed_files: Vec<Vec<WalFileId>>,
    ) -> Option<Self> {
        assert_eq!(
            watermarks.len() + 1,
            wal_generations as usize,
            "one watermark per side WAL"
        );
        if watermarks.iter().all(|watermark| *watermark == 0) {
            return None;
        }
        Some(Self {
            wal_generations,
            watermarks,
            promoted_keyspaces,
            reclaimed_files,
        })
    }

    /// The reclaimed files of side WAL `generation` (1-based).
    pub fn reclaimed_files(&self, generation: u8) -> &[WalFileId] {
        self.reclaimed_files
            .get(generation as usize - 1)
            .map_or(&[], Vec::as_slice)
    }

    /// The key spaces that had records promoted to a side WAL when the
    /// control region was stored.
    pub fn promoted_keyspaces(&self) -> &[KeySpace] {
        &self.promoted_keyspaces
    }

    pub fn wal_generations(&self) -> u8 {
        self.wal_generations
    }

    /// Durable watermark of side WAL `generation` (1-based) at the store; 0
    /// for a generation the storing database did not have.
    pub fn watermark(&self, generation: u8) -> u64 {
        self.watermarks
            .get(generation as usize - 1)
            .copied()
            .unwrap_or(0)
    }

    /// Whether a database with this state can be opened with
    /// `wal_generations`; the error says why not.
    ///
    /// Every side WAL that holds records must still be configured, and the
    /// positions stored for it must decode to the same generation and
    /// offset. The generation id occupies the `Config::generation_bits`
    /// bits below the flag bit, so under another id width only the
    /// positions of generation 1 (id 0) keep their meaning. A side WAL that
    /// holds nothing has no position pointing into it and does not restrict
    /// the value.
    pub(crate) fn check_wal_generations(&self, wal_generations: u8) -> Result<(), String> {
        if wal_generations == self.wal_generations {
            return Ok(());
        }
        let stored_bits = Config::generation_bits_for(self.wal_generations);
        let bits = Config::generation_bits_for(wal_generations);
        for (idx, watermark) in self.watermarks.iter().enumerate() {
            if *watermark == 0 {
                continue;
            }
            let generation = idx as u8 + 1;
            if generation >= wal_generations {
                return Err(format!(
                    "generation {generation} holds records and would not be configured"
                ));
            }
            // The highest offset a position of this generation can have. If
            // it decodes unchanged every lower one does: the id bits are the
            // same for all of them and a lower offset has no higher bit set.
            let highest = *watermark - 1;
            let stored = WalPosition::encode_offset(generation, highest, stored_bits);
            if WalPosition::decode_offset(stored, bits) != (generation, highest) {
                return Err(format!(
                    "positions of generation {generation} are stored with a {stored_bits}-bit \
                     generation id and would be read with a {bits}-bit one"
                ));
            }
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(bound = "C: IndexCut")]
#[doc(hidden)] // Used by tools/tideconsole for control region inspection
pub struct ControlRegion<C: IndexCut = LastProcessed> {
    /// The durable index frontier: natively `LastProcessed(0)` when the WAL is
    /// empty or nothing has been processed; the hybrid keeps its batch version.
    last_position: C,
    snapshot: LargeTableContainer<SnapshotEntryData<C>>,
    /// Keyspace names in canonical id order — used to verify that the
    /// canonical shape resolved at open matches the one this snapshot was
    /// written with, and to recover the canonical order for databases that
    /// predate the shape file.
    #[serde(default)]
    keyspace_names: Vec<String>,
    /// Not part of the V3 payload: a V4 file carries it ahead of the payload.
    #[serde(skip)]
    side_wals: Option<SideWalState>,
}

pub(crate) struct ControlRegionStore<C: IndexCut = LastProcessed> {
    path: PathBuf,
    last_position: C,
}

/// Set of index WAL files that should be force-relocated because their
/// live-byte occupancy is below threshold. Owns the `WalLayout` used to
/// compute it so membership can be tested directly against a `WalPosition`.
pub struct RelocateFiles {
    files: HashSet<WalFileId>,
    layout: WalLayout,
}

impl RelocateFiles {
    pub(crate) fn new(files: HashSet<WalFileId>, layout: WalLayout) -> Self {
        Self { files, layout }
    }

    /// Builds a `RelocateFiles` from a per-file live-bytes accumulator.
    ///
    /// A file is selected for relocation when its live bytes are below
    /// `wal_file_size * min_occupancy_pct / 100`. Files whose id is at or
    /// above the file id holding `exclude_from` are skipped — those files
    /// were created during or after the snapshot pass that built the
    /// accumulator, so their occupancy is transient.
    ///
    /// `min_occupancy_pct == 0` disables relocation and yields an empty set.
    pub(crate) fn from_accumulator(
        alive_bytes: HashMap<WalFileId, u64>,
        layout: WalLayout,
        min_occupancy_pct: u8,
        exclude_from: u64,
    ) -> Self {
        if min_occupancy_pct == 0 {
            return Self::new(HashSet::new(), layout);
        }
        let exclude_from_file = layout.locate_file(exclude_from);
        let threshold_bytes = layout
            .wal_file_size
            .saturating_mul(min_occupancy_pct as u64)
            / 100;
        let files = alive_bytes
            .into_iter()
            .filter_map(|(file_id, bytes)| {
                if file_id >= exclude_from_file {
                    return None;
                }
                if bytes < threshold_bytes {
                    Some(file_id)
                } else {
                    None
                }
            })
            .collect();
        Self::new(files, layout)
    }

    /// Returns true if `pos` lives in one of the low-occupancy files.
    pub fn contains(&self, pos: &WalPosition) -> bool {
        if self.files.is_empty() {
            return false;
        }
        self.files.contains(&self.layout.locate_file(pos.offset()))
    }

    /// Returns true if any position in `positions` lives in a low-occupancy file.
    pub fn contains_any(&self, mut positions: impl Iterator<Item = WalPosition>) -> bool {
        if self.files.is_empty() {
            return false;
        }
        positions.any(|p| self.contains(&p))
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }
}

impl ControlRegion<LastProcessed> {
    /// Every on-disk index-blob position the serialized control region
    /// `bytes` references, read without checking it against a key shape.
    pub(crate) fn index_positions(bytes: &[u8]) -> io::Result<Vec<WalPosition>> {
        let control_region = Self::deserialize_any_version(bytes)?;
        Ok(control_region.snapshot.iter_valid_val_positions().collect())
    }

    /// `Config::wal_generations` recorded in the control region file at
    /// `path`: `Some` when the file carries side-WAL state, `None` when it
    /// does not or does not exist. Reads only the head of the file.
    pub(crate) fn stored_wal_generations(path: &Path) -> io::Result<Option<u8>> {
        let mut file = match File::open(path) {
            Ok(file) => BufReader::new(file),
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        };
        let mut header = [0u8; CONTROL_REGION_V2_HEADER_LEN];
        match file.read_exact(&mut header) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => return Ok(None),
            Err(err) => return Err(err),
        }
        let sentinel = u64::from_le_bytes(header[..8].try_into().unwrap());
        let version = u32::from_le_bytes(header[8..].try_into().unwrap());
        if sentinel != CONTROL_REGION_V2_SENTINEL || version != CONTROL_REGION_V4_VERSION {
            return Ok(None);
        }
        let side_wals: SideWalState = bincode::deserialize_from(&mut file)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
        Ok(Some(side_wals.wal_generations))
    }
}

impl<C: IndexCut> ControlRegion<C> {
    pub fn new_empty(key_shape: &KeyShape) -> Self {
        let snapshot =
            LargeTableContainer::new_from_key_shape(key_shape, SnapshotEntryData::empty());
        let keyspace_names = key_shape
            .iter_ks()
            .map(|ks| ks.name().to_string())
            .collect();
        Self {
            last_position: C::NONE,
            snapshot,
            keyspace_names,
            side_wals: None,
        }
    }

    pub fn new(
        snapshot: LargeTableContainer<SnapshotEntryData<C>>,
        last_position: C,
        key_shape: &KeyShape,
        side_wals: Option<SideWalState>,
    ) -> Self {
        let keyspace_names = key_shape
            .iter_ks()
            .map(|ks| ks.name().to_string())
            .collect();
        Self {
            snapshot,
            last_position,
            keyspace_names,
            side_wals,
        }
    }

    pub fn read_or_create(path: &Path, key_shape: &KeyShape) -> Self {
        match Self::read(path, key_shape) {
            Ok(control_region) => control_region,
            Err(err) if err.kind() == ErrorKind::NotFound => ControlRegion::new_empty(key_shape),
            Err(err) => {
                panic!("Failed to read control region file: {err:?}")
            }
        }
    }

    #[doc(hidden)] // Used by tools/tideconsole for control region inspection
    pub fn read(path: &Path, key_shape: &KeyShape) -> io::Result<Self> {
        let bytes = fs::read(path)?;
        let mut control_region = Self::deserialize_any_version(&bytes)?;
        control_region.populate_keyspace_names_if_empty(key_shape);
        control_region.verify_shape(key_shape);
        control_region.extend_snapshot_if_needed(key_shape);
        Ok(control_region)
    }

    /// Deserializes a control region from bytes written by *this*
    /// instantiation, transparently handling V1 (pre-levels), V2 (pre-sharding
    /// `IndexLevels`), V3 and V4 (V3 with the side-WAL state ahead of it)
    /// formats for the native cut.
    ///
    /// V1 control regions are migrated on read: each single-position cell
    /// becomes a one-level `IndexLevels`. V2 control regions are migrated
    /// on read: each cell's `IndexLevels` is rebuilt with an empty shard
    /// btree. The migration is one-way — the next successful `store`
    /// rewrites the file in the current format.
    ///
    /// A file written by another instantiation (a native V3 file read by a
    /// batch-version instantiation, or the reverse) is refused with
    /// [`CONTROL_REGION_VERSION_MISMATCH`] instead of being reinterpreted:
    /// the payload's frontier type is part of the format.
    fn deserialize_any_version(bytes: &[u8]) -> io::Result<Self> {
        let invalid = |e: bincode::Error| io::Error::new(ErrorKind::InvalidData, e);
        if bytes.len() >= CONTROL_REGION_V2_HEADER_LEN {
            let sentinel = u64::from_le_bytes(
                bytes[..8]
                    .try_into()
                    .expect("slice length checked against the header length"),
            );
            if sentinel == CONTROL_REGION_V2_SENTINEL {
                let version = u32::from_le_bytes(
                    bytes[8..12]
                        .try_into()
                        .expect("slice length checked against the header length"),
                );
                let payload = &bytes[CONTROL_REGION_V2_HEADER_LEN..];
                if version == C::CONTROL_REGION_VERSION {
                    return bincode::deserialize::<ControlRegion<C>>(payload).map_err(invalid);
                }
                // The legacy native layouts carry a byte frontier, and V4
                // carries the side-WAL state ahead of the V3 payload.
                if C::CONTROL_REGION_VERSION == CONTROL_REGION_V3_VERSION {
                    match version {
                        CONTROL_REGION_V4_VERSION => {
                            let mut payload = payload;
                            let side_wals: SideWalState =
                                bincode::deserialize_from(&mut payload).map_err(invalid)?;
                            let mut control_region: ControlRegion<C> =
                                bincode::deserialize(payload).map_err(invalid)?;
                            control_region.side_wals = Some(side_wals);
                            return Ok(control_region);
                        }
                        CONTROL_REGION_V2_VERSION => {
                            let v2: legacy_v2::ControlRegionV2 =
                                bincode::deserialize(payload).map_err(invalid)?;
                            return v2.migrate();
                        }
                        _ => {}
                    }
                }
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!(
                        "{CONTROL_REGION_VERSION_MISMATCH}: file has version {version}, this \
                         build writes {}. This binary is older than the database it is trying to \
                         open, or the database was written by a different index mode.",
                        C::CONTROL_REGION_VERSION
                    ),
                ));
            }
        }
        // No sentinel ⇒ legacy V1 layout, which only the native cut can read.
        if C::CONTROL_REGION_VERSION != CONTROL_REGION_V3_VERSION {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "{CONTROL_REGION_VERSION_MISMATCH}: file has the legacy V1 layout, this build \
                     writes version {}",
                    C::CONTROL_REGION_VERSION
                ),
            ));
        }
        let v1: legacy_v1::ControlRegionV1 = bincode::deserialize(bytes).map_err(invalid)?;
        v1.migrate()
    }

    /// Populates keyspace names from key_shape if they're empty (for old control regions)
    fn populate_keyspace_names_if_empty(&mut self, key_shape: &KeyShape) {
        if self.keyspace_names.is_empty() {
            // This is an old control region without keyspace names
            // Populate names for existing keyspaces from the current key_shape
            self.keyspace_names = key_shape
                .iter_ks()
                .take(self.snapshot.data.len())
                .map(|ks| ks.name().to_string())
                .collect();
        }
    }

    /// Extends the snapshot to include new keyspaces if the key_shape has more keyspaces.
    ///
    /// Crate-visible for a reader on another instantiation: a control region
    /// written before a keyspace was declared must grow the same way whichever
    /// cut type reads it.
    pub(crate) fn extend_snapshot_if_needed(&mut self, key_shape: &KeyShape) {
        let snapshot_len = self.snapshot.data.len();
        let num_ks = key_shape.num_ks();

        if snapshot_len < num_ks {
            // Add empty entries for new keyspaces
            for ks in key_shape.iter_ks().skip(snapshot_len) {
                let new_ks_snapshot =
                    LargeTableContainer::new_keyspace(ks, SnapshotEntryData::empty());
                self.snapshot.data.push(new_ks_snapshot);
                self.keyspace_names.push(ks.name().to_string());
            }
        }
    }

    /// Verifies that the canonical `key_shape` matches the shape this control
    /// region was written with. `Db::open` resolves the declared keyspace
    /// order to the canonical one before reading the control region, so a
    /// mismatch here means the canonical registry (shape file) and the
    /// control region have diverged — not a user-level reorder.
    ///
    /// Crate-visible so a region reader on another instantiation (the hybrid
    /// coordinator reading its own payload) reuses this one check instead of
    /// carrying a second copy of the name list.
    pub(crate) fn verify_shape(&self, key_shape: &KeyShape) {
        let snapshot_len = self.snapshot.data.len();
        let num_ks = key_shape.num_ks();

        // We allow adding keyspaces at the end of the canonical order, but
        // not removing them
        if snapshot_len > num_ks {
            panic!(
                "Control region has {snapshot_len} key spaces, while configuration has {num_ks}. Removing key spaces is not supported"
            );
        }

        // Verify that existing keyspaces match by name in canonical order
        let stored_names = self.keyspace_names();
        for (idx, ks_desc) in key_shape.iter_ks().enumerate().take(snapshot_len) {
            let current_name = ks_desc.name();

            // Check if we have stored keyspace names (backward compatibility: might be empty for old control regions)
            if idx < stored_names.len() {
                let stored_name = &stored_names[idx];
                if current_name != stored_name {
                    panic!(
                        "Keyspace mismatch at canonical position {idx}: control region has keyspace '{stored_name}', \
                         but configuration resolved to '{current_name}'. \
                         The shape file and control region disagree; renaming keyspaces is not supported."
                    );
                }
            }
        }
    }

    /// Canonical keyspace names this region was written with, in id order.
    /// Crate-visible for the same reason as [`Self::verify_shape`]; its
    /// in-slice caller is `verify_shape` itself.
    pub(crate) fn keyspace_names(&self) -> &[String] {
        &self.keyspace_names
    }

    pub fn snapshot(&self) -> &LargeTableContainer<SnapshotEntryData<C>> {
        &self.snapshot
    }

    pub fn last_position(&self) -> C {
        self.last_position
    }

    pub fn last_index_wal_position(&self) -> Option<WalPosition> {
        self.snapshot.iter_valid_val_positions().max()
    }

    /// The side-WAL state stored with this control region, `None` when its
    /// snapshot cannot hold a generation-flagged position.
    pub fn side_wals(&self) -> Option<&SideWalState> {
        self.side_wals.as_ref()
    }
}

impl<C: IndexCut> ControlRegionStore<C> {
    pub fn new(path: PathBuf, control_region: &ControlRegion<C>) -> Self {
        Self {
            path,
            last_position: control_region.last_position,
        }
    }

    /// Stores a control region. `side_wals` is the state of the side WALs
    /// the snapshot was taken against (see [`SideWalState::for_store`]).
    ///
    /// The control region is durable when this returns: the file is synced
    /// before it is renamed into place, and the rename is synced through
    /// the directory. Callers delete what only the previous control region
    /// pointed at right afterwards (main-WAL files, index files, reclaimed
    /// side-WAL files), so a power loss must not bring that one back.
    pub fn store(
        &mut self,
        snapshot: LargeTableContainer<SnapshotEntryData<C>>,
        last_position: C,
        key_shape: &KeyShape,
        side_wals: Option<SideWalState>,
        metrics: &Metrics,
    ) {
        assert!(
            last_position >= self.last_position,
            "control region last_position regressed: new={last_position:?} < old={:?}",
            self.last_position,
        );
        let control_region = ControlRegion::new(snapshot, last_position, key_shape, side_wals);
        // Sentinel + version + payload; with side-WAL state the native payload
        // is V4, the state followed by the V3 payload. See the comment on
        // `CONTROL_REGION_V2_SENTINEL` for the rationale.
        let mut serialized = Vec::with_capacity(CONTROL_REGION_V2_HEADER_LEN + 4 * 1024);
        serialized.extend_from_slice(&CONTROL_REGION_V2_SENTINEL.to_le_bytes());
        if C::CONTROL_REGION_VERSION == CONTROL_REGION_V3_VERSION {
            match &control_region.side_wals {
                Some(side_wals) => {
                    serialized.extend_from_slice(&CONTROL_REGION_V4_VERSION.to_le_bytes());
                    bincode::serialize_into(&mut serialized, side_wals)
                        .expect("Failed to serialize side WAL state");
                }
                None => {
                    serialized.extend_from_slice(&CONTROL_REGION_V3_VERSION.to_le_bytes());
                }
            }
        } else {
            assert!(
                control_region.side_wals.is_none(),
                "side WAL state is native-only"
            );
            serialized.extend_from_slice(&C::CONTROL_REGION_VERSION.to_le_bytes());
        }
        bincode::serialize_into(&mut serialized, &control_region)
            .expect("Failed to serialize control region");
        let temp_file = self.path.with_extension(".bak");
        Self::write_synced(&temp_file, &serialized).unwrap_or_else(|e| {
            panic!(
                "Failed to write control region file {}: {}",
                temp_file.display(),
                e
            )
        });
        metrics
            .snapshot_written_bytes
            .inc_by(serialized.len() as u64);
        fs::rename(&temp_file, &self.path).unwrap_or_else(|e| {
            panic!(
                "Failed to rename control region file from {} to {}: {}",
                temp_file.display(),
                self.path.display(),
                e
            )
        });
        Self::sync_directory_of(&self.path).unwrap_or_else(|e| {
            panic!(
                "Failed to sync the directory of control region file {}: {}",
                self.path.display(),
                e
            )
        });
        self.last_position = last_position;
    }

    /// Writes `bytes` to a new file at `path` and syncs it.
    fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
        let mut file = File::create(path)?;
        file.write_all(bytes)?;
        file.sync_all()
    }

    /// Syncs the directory holding `path`, which makes a rename of `path`
    /// durable.
    fn sync_directory_of(path: &Path) -> io::Result<()> {
        let directory = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        File::open(directory)?.sync_all()
    }

    /// The path to the control region file
    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    pub fn last_position(&self) -> C {
        self.last_position
    }
}

/// Legacy on-disk representation — read-only, used for one-way migration of
/// V2 control regions to V3.
///
/// V2 stored each cell's `IndexLevels` as just the per-level positions
/// `SmallVec`. V3 keeps the same `positions` plus a `BTreeMap` of
/// auto-sharding shards (empty for cells that haven't split). The migration
/// rebuilds each cell's `IndexLevels` with `shards = BTreeMap::new()`.
mod legacy_v2 {
    use super::{CONTROL_REGION_VERSION_MISMATCH, ControlRegion};
    use crate::cell::CellId;
    use crate::container::LargeTableContainer;
    use crate::index::levels::{INLINE_LEVELS, IndexLevels};
    use crate::large_table::SnapshotEntryData;
    use crate::wal::position::{IndexCut, LastProcessed, WalPosition};
    use serde::{Deserialize, Serialize};
    use smallvec::SmallVec;
    use std::collections::BTreeMap;
    use std::io;

    /// Exact on-disk layout of `IndexLevels` prior to the auto-sharding
    /// schema change. Mirrors the V2 wire format so bincode reads cleanly.
    #[derive(Serialize, Deserialize, Debug)]
    pub(super) struct IndexLevelsV2 {
        pub(super) positions: SmallVec<[WalPosition; INLINE_LEVELS]>,
    }

    impl IndexLevelsV2 {
        fn migrate(self) -> IndexLevels {
            IndexLevels::from_legacy_v2_positions(self.positions)
        }
    }

    /// Exact on-disk layout of `SnapshotEntryData` prior to the
    /// auto-sharding schema change.
    #[derive(Serialize, Deserialize, Debug)]
    pub(super) struct SnapshotEntryDataV2 {
        pub(super) levels: IndexLevelsV2,
        pub(super) last_processed: LastProcessed,
    }

    impl SnapshotEntryDataV2 {
        fn migrate<C: IndexCut>(self) -> io::Result<SnapshotEntryData<C>> {
            let last_processed = C::from_byte_position(self.last_processed.byte_position())
                .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{CONTROL_REGION_VERSION_MISMATCH}: the V2 layout stores a byte frontier, \
                         this build writes version {}",
                        C::CONTROL_REGION_VERSION
                    ),
                )
            })?;
            Ok(SnapshotEntryData::from_levels(
                self.levels.migrate(),
                last_processed,
            ))
        }
    }

    /// Exact on-disk layout of `ControlRegion` prior to the auto-sharding
    /// schema change. `keyspace_names` keeps `#[serde(default)]` for
    /// pre-keyspace-names compatibility within V2 files.
    #[derive(Serialize, Deserialize, Debug)]
    pub(super) struct ControlRegionV2 {
        pub(super) last_position: u64,
        pub(super) snapshot: LargeTableContainer<SnapshotEntryDataV2>,
        #[serde(default)]
        pub(super) keyspace_names: Vec<String>,
    }

    impl ControlRegionV2 {
        pub(super) fn migrate<C: IndexCut>(self) -> io::Result<ControlRegion<C>> {
            let last_position = C::from_byte_position(self.last_position).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{CONTROL_REGION_VERSION_MISMATCH}: the V2 layout stores a byte frontier, \
                         this build writes version {}",
                        C::CONTROL_REGION_VERSION
                    ),
                )
            })?;
            let mut data: Vec<BTreeMap<CellId, SnapshotEntryData<C>>> =
                Vec::with_capacity(self.snapshot.data.len());
            for ks_map in self.snapshot.data {
                let mut migrated = BTreeMap::new();
                for (cell, entry) in ks_map {
                    migrated.insert(cell, entry.migrate::<C>()?);
                }
                data.push(migrated);
            }
            Ok(ControlRegion {
                last_position,
                snapshot: LargeTableContainer { data },
                keyspace_names: self.keyspace_names,
                side_wals: None,
            })
        }
    }
}

/// Legacy on-disk representation — read-only, used for one-way migration of
/// V1 control regions.
///
/// V1 stored a single `WalPosition` per cell. Modern formats (V2/V3) store an
/// `IndexLevels` (a `SmallVec` of per-level `WalPosition`s, inline capacity
/// `INLINE_LEVELS`). The migration maps every valid single position to a
/// one-element level list; `WalPosition::INVALID` maps to an empty list.
mod legacy_v1 {
    use super::{CONTROL_REGION_VERSION_MISMATCH, ControlRegion};
    use crate::cell::CellId;
    use crate::container::LargeTableContainer;
    use crate::index::levels::IndexLevels;
    use crate::large_table::SnapshotEntryData;
    use crate::wal::position::{IndexCut, LastProcessed, WalPosition};
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;
    use std::io;

    /// Exact on-disk layout of `SnapshotEntryData` prior to the two-level
    /// LSM schema change. Field names and ordering must stay in sync with
    /// the pre-change definition.
    #[derive(Serialize, Deserialize, Clone, Copy, Debug)]
    pub(super) struct SnapshotEntryDataV1 {
        pub(super) position: WalPosition,
        pub(super) last_processed: LastProcessed,
    }

    impl SnapshotEntryDataV1 {
        fn migrate<C: IndexCut>(self) -> io::Result<SnapshotEntryData<C>> {
            let last_processed = C::from_byte_position(self.last_processed.byte_position())
                .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{CONTROL_REGION_VERSION_MISMATCH}: the V1 layout stores a byte frontier, \
                         this build writes version {}",
                        C::CONTROL_REGION_VERSION
                    ),
                )
            })?;
            Ok(SnapshotEntryData::from_levels(
                IndexLevels::from_legacy_position(self.position),
                last_processed,
            ))
        }
    }

    /// Exact on-disk layout of `ControlRegion` prior to the two-level LSM
    /// schema change. `keyspace_names` keeps `#[serde(default)]` for
    /// pre-keyspace-names compatibility within V1 files.
    #[derive(Serialize, Deserialize, Debug)]
    pub(super) struct ControlRegionV1 {
        pub(super) last_position: u64,
        pub(super) snapshot: LargeTableContainer<SnapshotEntryDataV1>,
        #[serde(default)]
        pub(super) keyspace_names: Vec<String>,
    }

    impl ControlRegionV1 {
        pub(super) fn migrate<C: IndexCut>(self) -> io::Result<ControlRegion<C>> {
            let last_position = C::from_byte_position(self.last_position).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{CONTROL_REGION_VERSION_MISMATCH}: the V1 layout stores a byte frontier, \
                         this build writes version {}",
                        C::CONTROL_REGION_VERSION
                    ),
                )
            })?;
            let mut data: Vec<BTreeMap<CellId, SnapshotEntryData<C>>> =
                Vec::with_capacity(self.snapshot.data.len());
            for ks_map in self.snapshot.data {
                let mut migrated = BTreeMap::new();
                for (cell, entry) in ks_map {
                    migrated.insert(cell, entry.migrate::<C>()?);
                }
                data.push(migrated);
            }
            Ok(ControlRegion {
                last_position,
                snapshot: LargeTableContainer { data },
                keyspace_names: self.keyspace_names,
                side_wals: None,
            })
        }
    }
}

#[cfg(test)]
mod tests;
