use super::*;
use crate::cell::CellId;
use crate::index::levels::{IndexLevels, IndexShard};
use crate::key_shape::{KeyShape, KeyType, UniformKeyConfig};
use crate::wal::position::{LastProcessed, WalPosition};
use std::collections::BTreeMap;

/// Returns a minimal key_shape with one uniform keyspace of a few cells,
/// suitable for round-tripping control regions through disk.
fn tiny_shape() -> KeyShape {
    KeyShape::new_single(
        /*key_size=*/ 8,
        /*mutexes=*/ 2,
        KeyType::Uniform(UniformKeyConfig::new(/*cells_per_mutex=*/ 2)),
    )
}

#[test]
fn v3_roundtrip() {
    let dir = tempdir::TempDir::new("cr_v3_roundtrip").unwrap();
    let path = dir.path().join("cr");
    let shape = tiny_shape();

    let mut cr = ControlRegion::new_empty(&shape);
    // Populate two cells: one with a single L0, one with a sharded L1.
    // Round-tripping both flavors confirms the V3 payload handles the
    // shard btree (empty + non-empty) intact.
    cr.snapshot.data[0].insert(
        CellId::Integer(0),
        SnapshotEntryData::from_levels(
            IndexLevels::single(WalPosition::test_value(7777)),
            LastProcessed::new_test(42),
        ),
    );
    let mut shard_btree: BTreeMap<Vec<u8>, IndexShard> = BTreeMap::new();
    shard_btree.insert(
        b"aaaaaaaa".to_vec(),
        IndexShard::new(WalPosition::test_value(1001), b"low_max".to_vec()),
    );
    shard_btree.insert(
        b"mid".to_vec(),
        IndexShard::new(WalPosition::test_value(1002), b"zzzzzzzz".to_vec()),
    );
    cr.snapshot.data[0].insert(
        CellId::Integer(1),
        SnapshotEntryData::from_levels(
            IndexLevels::sharded(shard_btree.clone()),
            LastProcessed::new_test(43),
        ),
    );
    cr.last_position = LastProcessed::new_test(100);

    let mut store = ControlRegionStore::new(path.clone(), &cr);
    store.store(cr.snapshot, cr.last_position, &shape, None, &Metrics::new());

    assert_eq!(stored_version(&path), CONTROL_REGION_V3_VERSION);
    assert_eq!(ControlRegion::stored_wal_generations(&path).unwrap(), None);
    let read_cr = ControlRegion::<LastProcessed>::read(&path, &shape).unwrap();
    assert_eq!(read_cr.side_wals(), None);
    assert_eq!(read_cr.last_position, LastProcessed::new_test(100));
    let entry0 = read_cr.snapshot.data[0]
        .get(&CellId::Integer(0))
        .expect("cell 0 exists");
    assert_eq!(entry0.levels.len(), 1);
    assert_eq!(entry0.levels.latest(), Some(WalPosition::test_value(7777)));
    assert!(!entry0.levels.is_sharded());
    assert_eq!(entry0.last_processed, LastProcessed::new_test(42));

    let entry1 = read_cr.snapshot.data[0]
        .get(&CellId::Integer(1))
        .expect("cell 1 exists");
    assert!(entry1.levels.is_sharded());
    assert_eq!(entry1.levels.shards(), &shard_btree);
    assert_eq!(entry1.last_processed, LastProcessed::new_test(43));
}

/// The version number of the control region file at `path`.
fn stored_version(path: &Path) -> u32 {
    let bytes = fs::read(path).unwrap();
    assert_eq!(
        u64::from_le_bytes(bytes[..8].try_into().unwrap()),
        CONTROL_REGION_V2_SENTINEL
    );
    u32::from_le_bytes(bytes[8..12].try_into().unwrap())
}

#[test]
fn side_wal_state_is_stored_as_v4() {
    let dir = tempdir::TempDir::new("cr_v4_roundtrip").unwrap();
    let path = dir.path().join("cr");
    let shape = tiny_shape();

    let mut cr = ControlRegion::new_empty(&shape);
    cr.snapshot.data[0].insert(
        CellId::Integer(0),
        SnapshotEntryData::from_levels(
            IndexLevels::single(WalPosition::test_value(7777)),
            LastProcessed::new_test(42),
        ),
    );
    let reclaimed = vec![vec![WalFileId::new_for_test(0), WalFileId::new_for_test(2)]];
    let side_wals =
        SideWalState::for_store(3, vec![4096, 0], vec![KeySpace(0)], reclaimed.clone());
    assert!(side_wals.is_some());

    let mut store = ControlRegionStore::new(path.clone(), &cr);
    store.store(
        cr.snapshot,
        LastProcessed::new_test(100),
        &shape,
        side_wals.clone(),
        &Metrics::new(),
    );

    // The version number is what stops a binary that predates side WALs.
    assert_eq!(stored_version(&path), CONTROL_REGION_V4_VERSION);
    assert_eq!(
        ControlRegion::stored_wal_generations(&path).unwrap(),
        Some(3)
    );
    assert_eq!(
        ControlRegion::stored_wal_generations(&dir.path().join("missing")).unwrap(),
        None
    );
    let read_cr = ControlRegion::<LastProcessed>::read(&path, &shape).unwrap();
    assert_eq!(read_cr.side_wals(), side_wals.as_ref());
    let side_wals = read_cr.side_wals().unwrap();
    assert_eq!(side_wals.wal_generations(), 3);
    assert_eq!(side_wals.watermark(1), 4096);
    assert_eq!(side_wals.watermark(2), 0);
    assert_eq!(side_wals.promoted_keyspaces(), [KeySpace(0)]);
    assert_eq!(side_wals.reclaimed_files(1), reclaimed[0]);
    assert_eq!(side_wals.reclaimed_files(2), []);
    assert_eq!(read_cr.last_position, LastProcessed::new_test(100));
    let entry = read_cr.snapshot.data[0]
        .get(&CellId::Integer(0))
        .expect("cell 0 exists");
    assert_eq!(entry.levels.latest(), Some(WalPosition::test_value(7777)));
    assert_eq!(entry.last_processed, LastProcessed::new_test(42));
}

#[test]
fn side_wal_state_restricts_wal_generations() {
    let state = |wal_generations: u8, watermarks: &[u64]| {
        SideWalState::for_store(wal_generations, watermarks.to_vec(), vec![], vec![]).unwrap()
    };
    let allowed = |state: &SideWalState, wal_generations: u8| {
        state.check_wal_generations(wal_generations).is_ok()
    };

    // Records in generation 1 only: its id is 0 under every width, so
    // any value that keeps generation 1 opens.
    let g1_only = state(2, &[4096]);
    assert!(!allowed(&g1_only, 1), "generation 1 must stay configured");
    for wal_generations in [2, 3, 4, 5, 9, 255] {
        assert!(allowed(&g1_only, wal_generations), "{wal_generations}");
    }
    let g1_of_five = state(5, &[4096, 0, 0, 0]);
    for wal_generations in [2, 3, 4, 5, 6] {
        assert!(allowed(&g1_of_five, wal_generations), "{wal_generations}");
    }

    // Records in generation 2, stored with a 1-bit id (3 generations).
    let g2 = state(3, &[4096, 8192]);
    assert!(allowed(&g2, 3));
    assert!(!allowed(&g2, 2), "generation 2 must stay configured");
    assert!(!allowed(&g2, 4), "a 2-bit id reads generation 2 as 3");

    // Records in generation 3, stored with a 2-bit id (4 generations):
    // 5 generations use the same width, 3 and 6 do not.
    let g3 = state(4, &[0, 0, 8192]);
    assert!(allowed(&g3, 5));
    assert!(!allowed(&g3, 3));
    assert!(!allowed(&g3, 6));

    // An offset that needs the bit a wider id takes.
    let high_offset = state(2, &[(1 << 62) + 1]);
    assert!(allowed(&high_offset, 2));
    assert!(!allowed(&high_offset, 3));
}

#[test]
fn empty_side_wals_have_no_state() {
    assert_eq!(SideWalState::for_store(1, vec![], vec![], vec![]), None);
    assert_eq!(SideWalState::for_store(3, vec![0, 0], vec![], vec![]), None);
    // A key space marked before its first copy reached the side WAL.
    assert_eq!(
        SideWalState::for_store(2, vec![0], vec![KeySpace(0)], vec![]),
        None
    );
}

#[test]
fn v2_file_migrates_to_v3() {
    // Hand-build a V2 byte stream (sentinel + version=2 + V2 payload)
    // and read it through the public path to ensure the V2→V3 migration
    // walks every cell and zero-fills the shard btree.
    use smallvec::SmallVec;

    let dir = tempdir::TempDir::new("cr_v2_migrate").unwrap();
    let path = dir.path().join("cr_v2");
    let shape = tiny_shape();
    let num_ks = shape.num_ks();

    // [INVALID, L1] — the post-promote shape, exercised to make sure the
    // SmallVec round-trips faithfully through migration.
    let mut promoted: SmallVec<[WalPosition; 2]> = SmallVec::new();
    promoted.push(WalPosition::INVALID);
    promoted.push(WalPosition::test_value(9001));

    let mut single: SmallVec<[WalPosition; 2]> = SmallVec::new();
    single.push(WalPosition::test_value(9002));

    let mut ks_map: BTreeMap<CellId, legacy_v2::SnapshotEntryDataV2> = BTreeMap::new();
    ks_map.insert(
        CellId::Integer(0),
        legacy_v2::SnapshotEntryDataV2 {
            levels: legacy_v2::IndexLevelsV2 {
                positions: promoted,
            },
            last_processed: LastProcessed::new_test(10),
        },
    );
    ks_map.insert(
        CellId::Integer(1),
        legacy_v2::SnapshotEntryDataV2 {
            levels: legacy_v2::IndexLevelsV2 { positions: single },
            last_processed: LastProcessed::new_test(11),
        },
    );
    let mut data = vec![ks_map];
    for _ in 1..num_ks {
        data.push(BTreeMap::new());
    }
    let keyspace_names: Vec<String> = shape.iter_ks().map(|ks| ks.name().to_string()).collect();
    let v2 = legacy_v2::ControlRegionV2 {
        last_position: 77,
        snapshot: LargeTableContainer { data },
        keyspace_names,
    };
    let payload = bincode::serialize(&v2).unwrap();
    let mut bytes = Vec::with_capacity(CONTROL_REGION_V2_HEADER_LEN + payload.len());
    bytes.extend_from_slice(&CONTROL_REGION_V2_SENTINEL.to_le_bytes());
    bytes.extend_from_slice(&CONTROL_REGION_V2_VERSION.to_le_bytes());
    bytes.extend_from_slice(&payload);
    std::fs::write(&path, &bytes).unwrap();

    let read_cr = ControlRegion::<LastProcessed>::read(&path, &shape).unwrap();
    assert_eq!(read_cr.last_position, LastProcessed::new_test(77));
    let cell0 = read_cr.snapshot.data[0]
        .get(&CellId::Integer(0))
        .expect("cell 0 present");
    assert_eq!(cell0.levels.len(), 2);
    assert_eq!(cell0.levels.latest(), Some(WalPosition::test_value(9001)));
    assert!(
        !cell0.levels.is_sharded(),
        "V2 → V3 yields empty shard btree"
    );

    let cell1 = read_cr.snapshot.data[0]
        .get(&CellId::Integer(1))
        .expect("cell 1 present");
    assert_eq!(cell1.levels.len(), 1);
    assert_eq!(cell1.levels.latest(), Some(WalPosition::test_value(9002)));
    assert!(!cell1.levels.is_sharded());
}

#[test]
fn v1_file_migrates_to_v3() {
    // Hand-build a V1 byte stream and read it through the public `read`
    // path to ensure the sentinel detection and migration do the right
    // thing on a file that predates the schema change.
    let dir = tempdir::TempDir::new("cr_v1_migrate").unwrap();
    let path = dir.path().join("cr_v1");
    let shape = tiny_shape();
    let num_ks = shape.num_ks();

    let mut ks_map: BTreeMap<CellId, legacy_v1::SnapshotEntryDataV1> = BTreeMap::new();
    ks_map.insert(
        CellId::Integer(0),
        legacy_v1::SnapshotEntryDataV1 {
            position: WalPosition::test_value(1234),
            last_processed: LastProcessed::new_test(10),
        },
    );
    ks_map.insert(
        CellId::Integer(1),
        legacy_v1::SnapshotEntryDataV1 {
            position: WalPosition::INVALID,
            last_processed: LastProcessed::none(),
        },
    );
    let mut data = vec![ks_map];
    // Pad to match shape's keyspace count; verify_shape requires equality.
    for _ in 1..num_ks {
        data.push(BTreeMap::new());
    }
    let keyspace_names: Vec<String> = shape.iter_ks().map(|ks| ks.name().to_string()).collect();
    let v1 = legacy_v1::ControlRegionV1 {
        last_position: 55,
        snapshot: LargeTableContainer { data },
        keyspace_names,
    };
    let bytes = bincode::serialize(&v1).unwrap();
    std::fs::write(&path, &bytes).unwrap();

    let read_cr = ControlRegion::<LastProcessed>::read(&path, &shape).unwrap();
    assert_eq!(read_cr.last_position, LastProcessed::new_test(55));

    let cell0 = read_cr.snapshot.data[0]
        .get(&CellId::Integer(0))
        .expect("cell 0 present");
    assert_eq!(cell0.levels.len(), 1);
    assert_eq!(cell0.levels.latest(), Some(WalPosition::test_value(1234)));

    let cell1 = read_cr.snapshot.data[0]
        .get(&CellId::Integer(1))
        .expect("cell 1 present");
    assert!(cell1.levels.is_empty(), "INVALID ⇒ empty level list");
}

/// Test-only cut that reports the hybrid control-region version. Proves the
/// reader refuses a foreign version *before* parsing, without pulling the
/// distributed crate into native tests.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug, Serialize, Deserialize)]
struct VersionFiveCut(u64);

impl IndexCut for VersionFiveCut {
    const NONE: Self = Self(0);
    const CONTROL_REGION_VERSION: u32 = 5;

    fn saturating_lag(self, later: Self) -> u64 {
        later.0.saturating_sub(self.0)
    }

    fn byte_position(self) -> u64 {
        0
    }
}

/// Writes a control region in the native V3 format at `path`.
fn write_v3_region(path: &Path, shape: &KeyShape) {
    let snapshot = LargeTableContainer::new_from_key_shape(shape, SnapshotEntryData::empty());
    let mut store = ControlRegionStore::<LastProcessed>::new(
        path.to_path_buf(),
        &ControlRegion::new_empty(shape),
    );
    store.store(
        snapshot,
        LastProcessed::new_test(9),
        shape,
        None,
        &Metrics::new(),
    );
}

/// I9, one direction: a batch-version instantiation must refuse a native
/// V3 file instead of reading the `u64` frontier as a batch version.
#[test]
fn version_five_instantiation_refuses_v3_region() {
    let dir = tempdir::TempDir::new("cr_refuse_v3").unwrap();
    let path = dir.path().join("cr");
    let shape = tiny_shape();
    write_v3_region(&path, &shape);

    let err = ControlRegion::<VersionFiveCut>::read(&path, &shape)
        .expect_err("a V5 instantiation must refuse a V3 file");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(
        err.to_string().contains(CONTROL_REGION_VERSION_MISMATCH),
        "expected the named I9 refusal, got: {err}"
    );
    assert!(err.to_string().contains("version 3"), "got: {err}");
}

/// I9, other direction: the native instantiation must refuse a V5 file.
#[test]
fn native_instantiation_refuses_v5_region() {
    let dir = tempdir::TempDir::new("cr_refuse_v5").unwrap();
    let path = dir.path().join("cr");
    let shape = tiny_shape();

    // A V5 header with an empty payload: the version check must fire before
    // any attempt to deserialize it as a native payload.
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&CONTROL_REGION_V2_SENTINEL.to_le_bytes());
    bytes.extend_from_slice(&VersionFiveCut::CONTROL_REGION_VERSION.to_le_bytes());
    std::fs::write(&path, &bytes).unwrap();

    let err = ControlRegion::<LastProcessed>::read(&path, &shape)
        .expect_err("the native instantiation must refuse a V5 file");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(
        err.to_string().contains(CONTROL_REGION_VERSION_MISMATCH),
        "expected the named I9 refusal, got: {err}"
    );
    assert!(err.to_string().contains("version 5"), "got: {err}");
}

#[test]
fn test_relocate_files_from_accumulator() {
    let layout = WalLayout::new_simple(1000);
    let file = |off: u64| layout.locate_file(off);

    // 4 files (ids 0..=3) with varying live-byte counts.
    // wal_file_size = 1000, threshold pct = 15 ⇒ threshold_bytes = 150.
    // file 0: 100 bytes  → low.
    // file 1: 500 bytes  → keep.
    // file 2:  50 bytes  → low.
    // file 3: 200 bytes  → keep.
    let mut acc: HashMap<WalFileId, u64> = HashMap::new();
    acc.insert(file(100), 100);
    acc.insert(file(1500), 500);
    acc.insert(file(2500), 50);
    acc.insert(file(3500), 200);

    // Without exclusion (set exclude_from past every file), files 0 and 2 are flagged.
    let rf = RelocateFiles::from_accumulator(acc.clone(), layout.clone(), 15, u64::MAX);
    assert!(rf.contains(&WalPosition::new(100, 1)));
    assert!(!rf.contains(&WalPosition::new(1500, 1)));
    assert!(rf.contains(&WalPosition::new(2500, 1)));
    assert!(!rf.contains(&WalPosition::new(3500, 1)));

    // exclude_from inside file 2 ⇒ files 2 and 3 dropped from candidates.
    let rf = RelocateFiles::from_accumulator(acc.clone(), layout.clone(), 15, 2200);
    assert!(rf.contains(&WalPosition::new(100, 1)));
    assert!(!rf.contains(&WalPosition::new(2500, 1)));
    assert!(!rf.contains(&WalPosition::new(3500, 1)));

    // pct == 0 disables the mechanism.
    let rf = RelocateFiles::from_accumulator(acc, layout, 0, u64::MAX);
    assert!(rf.is_empty());
}
