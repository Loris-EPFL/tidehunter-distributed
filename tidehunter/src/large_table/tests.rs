use super::*;
use crate::index::levels::IndexShard;
use crate::key_shape::{KeyShapeBuilder, KeySpaceConfig};
use crate::wal::Wal;
use crate::wal::layout::WalKind;
use smallvec::SmallVec;
use std::io;

#[test]
fn test_ks_allocation() {
    let config = Config::small();
    let mut ks = KeyShapeBuilder::new();
    ks.add_key_space("a", 0, 1, KeyType::uniform(1));
    ks.add_key_space("b", 0, 1, KeyType::uniform(1));
    ks.add_key_space("c", 0, 1, KeyType::uniform(1));
    let ks = ks.build();
    let kss = crate::key_shape::KeySpaces::from_key_shape(&ks);
    let a = kss.ks("a");
    let b = kss.ks("b");
    let tmp_dir = tempdir::TempDir::new("test_ks_allocation").unwrap();
    let wal = Wal::open(
        tmp_dir.path(),
        config.wal_layout(WalKind::Replay),
        Metrics::new(),
    )
    .unwrap();
    let l = LargeTable::from_unloaded(
        &ks,
        &LargeTableContainer::new_from_key_shape(&ks, SnapshotEntryData::empty()),
        Arc::new(config),
        IndexFlusher::new_unstarted_for_test(),
        Metrics::new(),
        SharedLastProcessed::default(),
        wal.as_ref(),
    );
    let (mut row, cell) = l.row(l.ks_context(a), &[]);
    assert_eq!(row.entry_mut(&cell).0.context.name(), "a");
    let (mut row, cell) = l.row(l.ks_context(b), &[5, 2, 3, 4]);
    assert_eq!(row.entry_mut(&cell).0.context.name(), "b");
}

/// A two-keyspace table of a database with a side WAL, for the replay
/// filter tests. Neither key space has promoted records until a test
/// marks it. The WAL only backs the loader argument of `from_unloaded`.
fn replay_filter_table() -> (tempdir::TempDir, LargeTable, KeySpace, KeySpace) {
    let mut config = Config::small();
    config.wal_generations = 2;
    let mut ks = KeyShapeBuilder::new();
    ks.add_key_space("a", 8, 1, KeyType::uniform(1));
    ks.add_key_space("b", 8, 1, KeyType::uniform(1));
    let ks = ks.build();
    let kss = crate::key_shape::KeySpaces::from_key_shape(&ks);
    let tmp_dir = tempdir::TempDir::new("test_replay_filter").unwrap();
    let wal = Wal::open(
        tmp_dir.path(),
        config.wal_layout(WalKind::Replay),
        Metrics::new(),
    )
    .unwrap();
    let l = LargeTable::from_unloaded(
        &ks,
        &LargeTableContainer::new_from_key_shape(&ks, SnapshotEntryData::empty()),
        Arc::new(config),
        IndexFlusher::new_unstarted_for_test(),
        Metrics::new(),
        SharedLastProcessed::default(),
        wal.as_ref(),
    );
    (tmp_dir, l, kss.ks("a"), kss.ks("b"))
}

/// Puts `entry` in the state a control region loads a flushed cell in:
/// `Unloaded`, one level, `last_processed` at the store's frontier.
fn load_as_flushed(entry: &mut LargeTableEntry, last_processed: u64) {
    entry.levels = IndexLevels::single(WalPosition::test_value(42));
    entry.state = LargeTableEntryState::Unloaded;
    entry.last_processed = LastProcessed::new(last_processed);
}

fn replay_filter_key(n: u64) -> Bytes {
    n.to_be_bytes().to_vec().into()
}

/// One replayed write per `(key, offset)`, in WAL order.
fn replay_records(records: &[(u64, u64)]) -> crate::replay_buffer::CellReplayBuffer {
    use crate::index::index_table::TaggedWalPosition;
    records
        .iter()
        .map(|(key, offset)| {
            (
                replay_filter_key(*key),
                TaggedWalPosition::new_modified(WalPosition::test_value(*offset)),
            )
        })
        .collect()
}

struct ReplayFilterLoader;

impl Loader for ReplayFilterLoader {
    type Position = WalPosition;
    type Error = io::Error;

    fn load(
        &self,
        _ks: &KeySpaceDesc,
        _position: WalPosition,
    ) -> Result<IndexTable, Self::Error> {
        unreachable!("replay filter tests never load blobs")
    }

    fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, Self::Error> {
        unreachable!("replay filter tests never read index blobs")
    }

    fn flush_supported(&self) -> bool {
        false
    }

    fn flush(
        &self,
        _ks: KeySpace,
        _data: &IndexTable<Self::Position>,
    ) -> Result<WalPosition, Self::Error> {
        unreachable!("replay filter tests never flush")
    }

    fn last_processed(&self) -> LastProcessed {
        LastProcessed::none()
    }

    fn current(&self) -> LastProcessed {
        LastProcessed::none()
    }

    fn min_position(&self) -> LastProcessed {
        LastProcessed::none()
    }

    fn current_position(&self) -> WalPosition {
        WalPosition::test_value(1)
    }

    fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
        cut.byte_position()
    }
}

#[test]
fn test_apply_replay_buffer_skips_covered_records() {
    // Records below a cell's CR-loaded `last_processed` are already
    // covered by its persisted levels and must not be re-applied — the
    // global replay start is the minimum frontier across cells, so a
    // laggard cell can put another cell's covered records back into the
    // replay range. A replayed tombstone or stale value would shadow a
    // generation-flagged entry the levels hold (side WALs are not
    // replayed, so nothing would re-establish it).
    let (_dir, l, a, b) = replay_filter_table();
    l.ks_context(a).mark_promoted();
    l.ks_context(b).mark_promoted();
    let (key_below, key_above) = (replay_filter_key(1), replay_filter_key(2));

    let (mut row, cell) = l.row(l.ks_context(a), &key_below);
    let entry = row.entry_mut(&cell).0;
    load_as_flushed(entry, 500);
    entry.apply_replay_buffer(
        replay_records(&[(1, 100), (2, 700)]),
        None,
        &ReplayFilterLoader,
    );
    assert_eq!(
        entry.data.get(&key_below),
        None,
        "record below last_processed is covered by levels and must be skipped"
    );
    assert_eq!(
        entry.data.get(&key_above),
        Some(WalPosition::test_value(700)),
        "record at or above last_processed must be applied"
    );
    assert!(entry.state == LargeTableEntryState::DirtyUnloaded);
    assert_eq!(
        entry.last_processed,
        LastProcessed::new(500),
        "a cell with levels keeps the frontier its control region recorded"
    );

    // A fully-covered buffer must be a no-op that leaves the entry clean.
    let (mut row, cell) = l.row(l.ks_context(b), &key_below);
    let entry = row.entry_mut(&cell).0;
    load_as_flushed(entry, 500);
    entry.apply_replay_buffer(replay_records(&[(1, 100)]), None, &ReplayFilterLoader);
    assert!(
        entry.data.is_empty(),
        "fully-covered buffer must be a no-op"
    );
    assert!(
        entry.state == LargeTableEntryState::Unloaded,
        "a fully-covered replay must not dirty the entry"
    );
}

#[test]
fn test_apply_replay_buffer_keeps_records_of_cell_without_levels() {
    // A cell stored without levels has no blob that could cover a
    // record: the `last_processed` loaded for it is the anchor of its
    // unflushed writes, and a record below that anchor is still the only
    // copy of a write. The cell re-anchors on its first replayed record.
    let (_dir, l, a, _b) = replay_filter_table();
    l.ks_context(a).mark_promoted();
    let (key_below, key_above) = (replay_filter_key(1), replay_filter_key(2));

    let (mut row, cell) = l.row(l.ks_context(a), &key_below);
    let entry = row.entry_mut(&cell).0;
    assert!(entry.state.is_empty());
    entry.last_processed = LastProcessed::new(500);
    entry.apply_replay_buffer(
        replay_records(&[(1, 100), (2, 700)]),
        None,
        &ReplayFilterLoader,
    );
    assert_eq!(
        entry.data.get(&key_below),
        Some(WalPosition::test_value(100)),
        "a cell without levels must apply a record below its stored anchor"
    );
    assert_eq!(
        entry.data.get(&key_above),
        Some(WalPosition::test_value(700))
    );
    assert!(entry.state == LargeTableEntryState::DirtyLoaded);
    assert_eq!(entry.last_processed, LastProcessed::new(100));
}

#[test]
fn test_apply_replay_buffer_keeps_covered_records_of_key_space_without_promoted_records() {
    // The levels of a key space that never had a record promoted hold no
    // flagged position, so there is nothing a covered record could
    // shadow: every replayed record is applied, whatever frontier the
    // control region stored, also while another key space of the same
    // database has promoted records.
    let (_dir, l, a, b) = replay_filter_table();
    l.ks_context(a).mark_promoted();
    let (key_below, key_above) = (replay_filter_key(1), replay_filter_key(2));

    let (mut row, cell) = l.row(l.ks_context(b), &key_below);
    let entry = row.entry_mut(&cell).0;
    load_as_flushed(entry, 500);
    entry.apply_replay_buffer(
        replay_records(&[(1, 100), (2, 700)]),
        None,
        &ReplayFilterLoader,
    );
    assert_eq!(
        entry.data.get(&key_below),
        Some(WalPosition::test_value(100)),
        "a key space without promoted records must re-apply a covered record"
    );
    assert_eq!(
        entry.data.get(&key_above),
        Some(WalPosition::test_value(700))
    );
    assert!(entry.state == LargeTableEntryState::DirtyUnloaded);
    assert_eq!(entry.last_processed, LastProcessed::new(500));
}

#[test]
fn test_bloom_size() {
    let f = BloomFilter::with_false_pos(0.01).expected_items(8000);
    println!("hashes: {}, bytes: {}", f.num_hashes(), f.num_bits() / 8);
}

#[test]
fn test_next_in_cell() {
    // Create a test setup with different entry states
    let metrics = Metrics::new();

    // Create key space with unloaded_iterator enabled
    let config = KeySpaceConfig::default().with_unloaded_iterator(true);
    let shape = KeyShape::new_single_config(8, 1, KeyType::uniform(1), config);
    let ks_id = KeySpace::first();

    let ks = shape.ks(ks_id);
    let context = KsContext::new(
        Arc::new(Config::small()),
        ks.clone(),
        metrics.clone(),
        SharedLastProcessed::default(),
    );

    // A cell ID to use in our tests
    let cell_id = CellId::Integer(0);

    // Create mock loader implementation
    struct MockLoader {
        disk_index: IndexTable,
        serialized_data: Bytes,
    }

    impl Loader for MockLoader {
        type Position = WalPosition;
        type Error = io::Error;

        fn load(
            &self,
            _ks: &KeySpaceDesc,
            _position: WalPosition,
        ) -> Result<IndexTable, Self::Error> {
            Ok(self.disk_index.clone())
        }

        fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, Self::Error> {
            Ok(WalRandomRead::Mapped(self.serialized_data.clone()))
        }

        fn flush_supported(&self) -> bool {
            true
        }

        fn flush(
            &self,
            _ks: KeySpace,
            _data: &IndexTable<Self::Position>,
        ) -> Result<WalPosition, Self::Error> {
            Ok(WalPosition::test_value(100))
        }

        fn last_processed(&self) -> LastProcessed {
            // Return a test value for mock
            LastProcessed::none()
        }

        fn current(&self) -> LastProcessed {
            // Return a test value for mock
            LastProcessed::new(1000)
        }

        fn min_position(&self) -> LastProcessed {
            LastProcessed::none()
        }

        fn current_position(&self) -> WalPosition {
            WalPosition::test_value(1000)
        }

        fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
            cut.byte_position()
        }
    }

    // Create test data for our disk index
    let mut disk_index = IndexTable::default();
    for i in 1..6u64 {
        let key = (i * 10).to_be_bytes().to_vec();
        disk_index.insert(Bytes::from(key), WalPosition::test_value(i));
    }
    // We now have keys [10, 20, 30, 40, 50] in the on-disk index

    // Serialize the disk index for our mock reader
    let format = ks.index_format();
    let serialized_data = format.clean_serialize_index(&mut disk_index, ks);

    let loader = MockLoader {
        disk_index: disk_index.clone(),
        serialized_data,
    };

    // TEST CASE 1: Empty state
    {
        // Create a row with an Empty entry
        let mut row = Row {
            context: context.clone(),
            entries: Entries::Array(
                1,
                Box::new([LargeTableEntry::new_empty(
                    context.clone(),
                    cell_id.clone(),
                    0,
                )]),
            ),
        };

        // Test next_in_cell with empty state
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            None,
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_none(), "Empty state should return None");
    }

    // TEST CASE 2: Loaded state
    {
        // Create a row with a Loaded entry
        let mut entry = LargeTableEntry::new_empty(context.clone(), cell_id.clone(), 0);
        entry.data = ArcCow::new_owned(disk_index.clone());
        entry.levels = IndexLevels::single(WalPosition::test_value(42));
        entry.state = LargeTableEntryState::Loaded;

        let mut row = Row {
            context: context.clone(),
            entries: Entries::Array(1, Box::new([entry])),
        };

        // Test forward iteration with loaded state
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            None,
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_some(), "Loaded state should return first entry");
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 10_u64.to_be_bytes());
        assert_eq!(pos, WalPosition::test_value(1));

        // Test forward iteration from a key
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            Some(Bytes::from(20_u64.to_be_bytes().to_vec())),
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_some());
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 30_u64.to_be_bytes());
        assert_eq!(pos, WalPosition::test_value(3));

        // Test backward iteration
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            None,
            true,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_some());
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 50_u64.to_be_bytes());
        assert_eq!(pos, WalPosition::test_value(5));
    }

    // TEST CASE 3: Unloaded state
    {
        // Create a row with an Unloaded entry
        let entry = LargeTableEntry::new_unloaded(
            context.clone(),
            cell_id.clone(),
            IndexLevels::single(WalPosition::test_value(42)),
            0,
            None,
        );

        let mut row = Row {
            context: context.clone(),
            entries: Entries::Array(1, Box::new([entry])),
        };

        // Test forward iteration with unloaded state
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            None,
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(
            result.is_some(),
            "Unloaded state should return first entry from disk"
        );
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 10_u64.to_be_bytes());
        assert_eq!(pos, WalPosition::test_value(1));

        // Test forward iteration from a key
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            Some(Bytes::from(20_u64.to_be_bytes().to_vec())),
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_some());
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 30_u64.to_be_bytes());
        assert_eq!(pos, WalPosition::test_value(3));
    }

    // TEST CASE 4: DirtyLoaded state
    {
        // Create a row with a DirtyLoaded entry
        let mut entry = LargeTableEntry::new_empty(context.clone(), cell_id.clone(), 0);
        entry.data = ArcCow::new_owned(disk_index.clone());

        // Add a new key and mark one as deleted
        entry.data.make_mut().insert(
            Bytes::from(15_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(15),
        );
        entry.data.make_mut().remove(
            Bytes::from(40_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(18),
        ); // Deleted key

        entry.levels = IndexLevels::single(WalPosition::test_value(42));
        entry.state = LargeTableEntryState::DirtyLoaded;

        let mut row = Row {
            context: context.clone(),
            entries: Entries::Array(1, Box::new([entry])),
        };

        // Test iteration with deleted key
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            Some(Bytes::from(30_u64.to_be_bytes().to_vec())),
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_some());
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 50_u64.to_be_bytes()); // Should skip over the deleted 40
        assert_eq!(pos, WalPosition::test_value(5));

        // Test finding the new key
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            Some(Bytes::from(10_u64.to_be_bytes().to_vec())),
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_some());
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 15_u64.to_be_bytes()); // Should find our new key
        assert_eq!(pos, WalPosition::test_value(15));
    }

    // TEST CASE 5: DirtyUnloaded state
    {
        // Create a row with a DirtyUnloaded entry
        let mut entry = LargeTableEntry::new_unloaded(
            context.clone(),
            cell_id.clone(),
            IndexLevels::single(WalPosition::test_value(42)),
            0,
            None,
        );

        // Add a new key (in-memory but marked dirty)
        entry.data.make_mut().insert(
            Bytes::from(15_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(15),
        );
        // Add a deleted key (in-memory but marked as deleted)
        entry.data.make_mut().remove(
            Bytes::from(40_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(16),
        );

        entry.state = LargeTableEntryState::DirtyUnloaded;

        let mut row = Row {
            context: context.clone(),
            entries: Entries::Array(1, Box::new([entry])),
        };

        // Test finding the in-memory added key
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            Some(Bytes::from(10_u64.to_be_bytes().to_vec())),
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_some());
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 15_u64.to_be_bytes());
        assert_eq!(pos, WalPosition::test_value(15));

        // Test skipping the in-memory deleted key and finding the next on-disk key
        let result = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            Some(Bytes::from(30_u64.to_be_bytes().to_vec())),
            false,
            &mut IndexIterCaches::new(),
        )
        .unwrap();
        assert!(result.is_some());
        let (key, get_result) = result.unwrap();
        let pos = get_result.unwrap_wal_position();
        assert_eq!(key.as_ref(), 50_u64.to_be_bytes()); // Should skip over the deleted 40
        assert_eq!(pos, WalPosition::test_value(5));
    }
}

#[test]
fn test_disk_levels_to_walk_for_key_sharded() {
    let metrics = Metrics::new();
    let config = KeySpaceConfig::default().with_unloaded_iterator(true);
    let shape = KeyShape::new_single_config(8, 1, KeyType::uniform(1), config);
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id);
    let context = KsContext::new(
        Arc::new(Config::small()),
        ks.clone(),
        metrics.clone(),
        SharedLastProcessed::default(),
    );
    let cell_id = CellId::Integer(0);

    // Three-shard btree. Ranges are tight `[min, max]` content extents:
    // A: [b"a", b"l"], B: [b"m", b"t"], C: [b"u", b"z"].
    let mut shards = BTreeMap::new();
    shards.insert(
        b"a".to_vec(),
        IndexShard::new(WalPosition::test_value(11), b"l".to_vec()),
    );
    shards.insert(
        b"m".to_vec(),
        IndexShard::new(WalPosition::test_value(22), b"t".to_vec()),
    );
    shards.insert(
        b"u".to_vec(),
        IndexShard::new(WalPosition::test_value(33), b"z".to_vec()),
    );

    // Unloaded + sharded (no L0): just `shard_for(key).position`.
    let entry: LargeTableEntry = LargeTableEntry::new_unloaded(
        context.clone(),
        cell_id.clone(),
        IndexLevels::sharded(shards.clone()),
        0,
        None,
    );
    // Keys inside each shard's content range:
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"a").as_slice(),
        &[WalPosition::test_value(11)],
    );
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"p").as_slice(),
        &[WalPosition::test_value(22)],
    );
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"u").as_slice(),
        &[WalPosition::test_value(33)],
    );
    // Keys outside every shard's content range: no on-disk read needed.
    assert!(entry.disk_levels_to_walk_for_key(b"").is_empty()); // below A.min
    assert!(entry.disk_levels_to_walk_for_key(b"~").is_empty()); // above C.max

    // Unloaded + sharded with L0: L0 first, then the covering shard.
    let entry: LargeTableEntry = LargeTableEntry::new_unloaded(
        context.clone(),
        cell_id.clone(),
        IndexLevels::sharded_with_l0(WalPosition::test_value(7), shards.clone()),
        0,
        None,
    );
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"a").as_slice(),
        &[WalPosition::test_value(7), WalPosition::test_value(11)],
    );
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"z").as_slice(),
        &[WalPosition::test_value(7), WalPosition::test_value(33)],
    );
    // Out-of-range key still consults L0 (the dirty overlay might hold it).
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"~").as_slice(),
        &[WalPosition::test_value(7)],
    );

    // Loaded + sharded with L0: L0 is already folded into `self.data`, so
    // the disk walk drops it and only the covering shard remains.
    let mut entry: LargeTableEntry =
        LargeTableEntry::new_empty(context.clone(), cell_id.clone(), 0);
    entry.levels = IndexLevels::sharded_with_l0(WalPosition::test_value(7), shards.clone());
    entry.state = LargeTableEntryState::Loaded;
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"a").as_slice(),
        &[WalPosition::test_value(11)],
    );
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"q").as_slice(),
        &[WalPosition::test_value(22)],
    );

    // Unsharded: identical to `disk_levels_to_walk` regardless of `key`.
    let mut entry: LargeTableEntry =
        LargeTableEntry::new_empty(context.clone(), cell_id.clone(), 0);
    entry.levels = IndexLevels::promoted(WalPosition::test_value(99));
    entry.state = LargeTableEntryState::Loaded;
    assert_eq!(
        entry.disk_levels_to_walk_for_key(b"anything"),
        entry.disk_levels_to_walk(),
    );
}

/// Counts `load` and `index_reader` calls per position so tests can
/// assert the iterator opens shard readers on demand instead of all
/// at once.
struct CountingByPosLoader {
    blobs: HashMap<u64, (IndexTable, Bytes)>,
    opens_by_pos: parking_lot::Mutex<HashMap<u64, usize>>,
}

impl CountingByPosLoader {
    fn new(blobs: HashMap<u64, (IndexTable, Bytes)>) -> Self {
        Self {
            blobs,
            opens_by_pos: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    fn opens_for(&self, pos: WalPosition) -> usize {
        *self.opens_by_pos.lock().get(&pos.offset()).unwrap_or(&0)
    }

    fn total_opens(&self) -> usize {
        self.opens_by_pos.lock().values().sum()
    }
}

impl Loader for CountingByPosLoader {
    type Position = WalPosition;
    type Error = io::Error;
    fn load(&self, _ks: &KeySpaceDesc, position: WalPosition) -> Result<IndexTable, io::Error> {
        Ok(self.blobs.get(&position.offset()).unwrap().0.clone())
    }
    fn index_reader(&self, position: WalPosition) -> Result<WalRandomRead, io::Error> {
        *self
            .opens_by_pos
            .lock()
            .entry(position.offset())
            .or_insert(0) += 1;
        Ok(WalRandomRead::Mapped(
            self.blobs.get(&position.offset()).unwrap().1.clone(),
        ))
    }
    fn flush_supported(&self) -> bool {
        true
    }
    fn flush(
        &self,
        _ks: KeySpace,
        _data: &IndexTable<Self::Position>,
    ) -> Result<WalPosition, io::Error> {
        unreachable!("sharded iteration test never flushes")
    }
    fn last_processed(&self) -> LastProcessed {
        LastProcessed::none()
    }
    fn current(&self) -> LastProcessed {
        LastProcessed::new(1000)
    }
    fn min_position(&self) -> LastProcessed {
        LastProcessed::none()
    }
    fn current_position(&self) -> WalPosition {
        WalPosition::test_value(1000)
    }
    fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
        cut.byte_position()
    }
}

/// Builds a two-shard cell. Shard A: keys 10, 20. Shard B: keys 30, 40, 50.
/// Returns the loader, the row holding the entry, and the WAL positions of
/// each shard so callers can assert per-shard open counts.
fn make_two_shard_cell(
    context: KsContext,
    ks: &KeySpaceDesc,
    cell_id: CellId,
) -> (CountingByPosLoader, Row, WalPosition, WalPosition) {
    let mut shard_a_table = IndexTable::default();
    shard_a_table.insert(
        Bytes::from(10_u64.to_be_bytes().to_vec()),
        WalPosition::test_value(101),
    );
    shard_a_table.insert(
        Bytes::from(20_u64.to_be_bytes().to_vec()),
        WalPosition::test_value(102),
    );
    let mut shard_b_table = IndexTable::default();
    shard_b_table.insert(
        Bytes::from(30_u64.to_be_bytes().to_vec()),
        WalPosition::test_value(103),
    );
    shard_b_table.insert(
        Bytes::from(40_u64.to_be_bytes().to_vec()),
        WalPosition::test_value(104),
    );
    shard_b_table.insert(
        Bytes::from(50_u64.to_be_bytes().to_vec()),
        WalPosition::test_value(105),
    );

    let format = ks.index_format();
    let serialized_a = format.clean_serialize_index(&mut shard_a_table.clone(), ks);
    let serialized_b = format.clean_serialize_index(&mut shard_b_table.clone(), ks);

    let pos_a = WalPosition::test_value(201);
    let pos_b = WalPosition::test_value(202);

    let mut blobs = HashMap::new();
    blobs.insert(pos_a.offset(), (shard_a_table, serialized_a));
    blobs.insert(pos_b.offset(), (shard_b_table, serialized_b));
    let loader = CountingByPosLoader::new(blobs);

    // Shard A: [10, 20] at pos_a. Shard B: [30, 50] at pos_b.
    // Btree keys are real content mins (8-byte BE), values carry max_key.
    let mut shards = BTreeMap::new();
    shards.insert(
        10_u64.to_be_bytes().to_vec(),
        IndexShard::new(pos_a, 20_u64.to_be_bytes().to_vec()),
    );
    shards.insert(
        30_u64.to_be_bytes().to_vec(),
        IndexShard::new(pos_b, 50_u64.to_be_bytes().to_vec()),
    );

    let entry = LargeTableEntry::new_unloaded(
        context.clone(),
        cell_id.clone(),
        IndexLevels::sharded(shards),
        0,
        None,
    );
    let row = Row {
        context,
        entries: Entries::Array(1, Box::new([entry])),
    };
    (loader, row, pos_a, pos_b)
}

#[test]
fn test_next_in_cell_sharded() {
    // Two-shard cell, forward iteration. The min/max metadata on each
    // shard lets `shard_for_iter_forward` pick the right shard in one
    // btree probe per step — no boundary retries.
    let metrics = Metrics::new();
    let config = KeySpaceConfig::default().with_unloaded_iterator(true);
    let shape = KeyShape::new_single_config(8, 1, KeyType::uniform(1), config);
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id);
    let context = KsContext::new(
        Arc::new(Config::small()),
        ks.clone(),
        metrics.clone(),
        SharedLastProcessed::default(),
    );
    let cell_id = CellId::Integer(0);

    let (loader, mut row, pos_a, pos_b) = make_two_shard_cell(context, ks, cell_id.clone());

    let expected: Vec<(u64, WalPosition)> = vec![
        (10, WalPosition::test_value(101)),
        (20, WalPosition::test_value(102)),
        (30, WalPosition::test_value(103)),
        (40, WalPosition::test_value(104)),
        (50, WalPosition::test_value(105)),
    ];
    let mut yielded: Vec<(u64, WalPosition)> = Vec::new();
    let mut prev: Option<Bytes> = None;
    let mut caches = IndexIterCaches::new();
    loop {
        let next = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            prev.clone(),
            false,
            &mut caches,
        )
        .unwrap();
        let Some((key, get_result)) = next else {
            break;
        };
        let mut buf = [0u8; 8];
        buf.copy_from_slice(key.as_ref());
        yielded.push((u64::from_be_bytes(buf), get_result.unwrap_wal_position()));
        prev = Some(key);
    }
    assert_eq!(
        yielded, expected,
        "sharded iteration must merge in key order"
    );

    // Open accounting: one shard open per emitted key. The terminating
    // call (prev = 50 = max of B) returns no plan at all because
    // `shard_for_iter_forward` reports no shard past prev_key, so
    // prepare_walk short-circuits before opening any reader.
    // A handles emits 10, 20 → 2 opens. B handles 30, 40, 50 → 3 opens.
    assert_eq!(loader.opens_for(pos_a), 2);
    assert_eq!(loader.opens_for(pos_b), 3);
    assert_eq!(loader.total_opens(), 5);
}

#[test]
fn test_next_in_cell_sharded_reverse() {
    // Same cell, reverse iteration. `shard_for_iter_reverse` picks B
    // first and switches to A exactly when prev_key drops to B.min.
    let metrics = Metrics::new();
    let config = KeySpaceConfig::default().with_unloaded_iterator(true);
    let shape = KeyShape::new_single_config(8, 1, KeyType::uniform(1), config);
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id);
    let context = KsContext::new(
        Arc::new(Config::small()),
        ks.clone(),
        metrics.clone(),
        SharedLastProcessed::default(),
    );
    let cell_id = CellId::Integer(0);

    let (loader, mut row, pos_a, pos_b) = make_two_shard_cell(context, ks, cell_id.clone());

    let expected_keys: Vec<u64> = vec![50, 40, 30, 20, 10];
    let mut yielded: Vec<u64> = Vec::new();
    let mut prev: Option<Bytes> = None;
    let mut caches = IndexIterCaches::new();
    loop {
        let next = LargeTable::next_in_cell(
            &loader,
            &mut row,
            &cell_id,
            prev.clone(),
            true,
            &mut caches,
        )
        .unwrap();
        let Some((key, _)) = next else {
            break;
        };
        let mut buf = [0u8; 8];
        buf.copy_from_slice(key.as_ref());
        yielded.push(u64::from_be_bytes(buf));
        prev = Some(key);
    }
    assert_eq!(yielded, expected_keys);
    // Mirror of the forward case: B handles 50, 40, 30 → 3 opens, A
    // handles 20, 10 → 2 opens. The final call (prev = 10 = A.min)
    // short-circuits before any open.
    assert_eq!(loader.opens_for(pos_b), 3);
    assert_eq!(loader.opens_for(pos_a), 2);
    assert_eq!(loader.total_opens(), 5);
}

#[test]
fn test_next_cell_prefixed_uniform() {
    // This test verifies that next_cell correctly handles PrefixedUniform key types
    // where cells are distributed across mutexes by hashing.
    // The fix ensures cells are returned in sorted order regardless of mutex distribution.

    let config = Arc::new(Config::small());
    let mut ks_builder = KeyShapeBuilder::new();

    // Create a PrefixedUniform keyspace with 3-byte prefix and 1024 mutexes
    ks_builder.add_key_space(
        "test",
        36,   // key_size in bytes
        1024, // mutexes (must be power of 2)
        KeyType::prefix_uniform(3, 0),
    );
    let shape = ks_builder.build();
    let ks_id = crate::key_shape::KeySpaces::from_key_shape(&shape).ks("test");
    let tmp_dir = tempdir::TempDir::new("test_next_cell_prefixed").unwrap();
    let wal = Wal::open(
        tmp_dir.path(),
        config.wal_layout(WalKind::Replay),
        Metrics::new(),
    )
    .unwrap();

    let table = LargeTable::from_unloaded(
        &shape,
        &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
        config.clone(),
        IndexFlusher::new_unstarted_for_test(),
        Metrics::new(),
        SharedLastProcessed::default(),
        wal.as_ref(),
    );

    let context = table.ks_context(ks_id);

    // Insert test cells with prefixes that will hash to different mutexes
    // Using prefixes: [0,0,1], [0,0,2], [0,0,5], [0,0,10], [0,0,255]
    let test_cells = vec![
        vec![0u8, 0, 1],
        vec![0, 0, 2],
        vec![0, 0, 5],
        vec![0, 0, 10],
        vec![0, 0, 255],
    ];

    // Insert a key into each cell to make them non-empty
    for cell_bytes in &test_cells {
        let (mut row, cell) = table.row(context, cell_bytes);
        let (entry, _) = row.entry_mut(&cell);

        // Create a key for this cell (prefix + random bytes)
        let mut key = cell_bytes.clone();
        key.extend_from_slice(&[0u8; 33]); // Pad to 36 bytes total

        entry
            .data
            .make_mut()
            .insert(Bytes::from(key), WalPosition::test_value(1));

        // Manually update cell_index since we're bypassing LargeTable::insert
        if let CellId::Bytes(bytes) = &cell {
            let ks_table = table.ks_table(&context.ks_config);
            ks_table.cell_index.write().insert(bytes.clone());
        }
    }

    // Test forward iteration: should visit cells in sorted order
    let mut current_cell = CellId::Bytes(SmallVec::from_slice(&[0u8, 0, 0]));
    let mut visited_cells = Vec::new();

    for _ in 0..10 {
        // Safety limit
        match table.next_cell(context, &current_cell, false) {
            Some(next_cell) => {
                let bytes = next_cell.assume_bytes_id();
                visited_cells.push(bytes.to_vec());
                current_cell = next_cell;
            }
            None => break,
        }
    }

    // Verify forward iteration found all cells in sorted order
    assert_eq!(visited_cells.len(), 5, "Should find all 5 test cells");
    assert_eq!(visited_cells[0], vec![0u8, 0, 1]);
    assert_eq!(visited_cells[1], vec![0, 0, 2]);
    assert_eq!(visited_cells[2], vec![0, 0, 5]);
    assert_eq!(visited_cells[3], vec![0, 0, 10]);
    assert_eq!(visited_cells[4], vec![0, 0, 255]);

    // Test reverse iteration: should visit cells in reverse sorted order
    let mut current_cell = CellId::Bytes(SmallVec::from_slice(&[255u8, 255, 255]));
    let mut visited_cells_reverse = Vec::new();

    for _ in 0..10 {
        // Safety limit
        match table.next_cell(context, &current_cell, true) {
            Some(next_cell) => {
                let bytes = next_cell.assume_bytes_id();
                visited_cells_reverse.push(bytes.to_vec());
                current_cell = next_cell;
            }
            None => break,
        }
    }

    // Verify reverse iteration found all cells in reverse sorted order
    assert_eq!(
        visited_cells_reverse.len(),
        5,
        "Should find all 5 test cells in reverse"
    );
    assert_eq!(visited_cells_reverse[0], vec![0u8, 0, 255]);
    assert_eq!(visited_cells_reverse[1], vec![0, 0, 10]);
    assert_eq!(visited_cells_reverse[2], vec![0, 0, 5]);
    assert_eq!(visited_cells_reverse[3], vec![0, 0, 2]);
    assert_eq!(visited_cells_reverse[4], vec![0, 0, 1]);

    // Verify reverse is the exact reverse of forward
    let forward_reversed: Vec<_> = visited_cells.into_iter().rev().collect();
    assert_eq!(
        forward_reversed, visited_cells_reverse,
        "Reverse iteration should be exact reverse of forward"
    );

    // Test iteration from a specific cell (not the start/end)
    let start_cell = CellId::Bytes(SmallVec::from_slice(&[0u8, 0, 2]));
    let next = table
        .next_cell(context, &start_cell, false)
        .expect("Should find next cell after [0,0,2]");
    assert_eq!(
        next.assume_bytes_id().as_slice(),
        &[0u8, 0, 5],
        "Next cell after [0,0,2] should be [0,0,5]"
    );

    let prev = table
        .next_cell(context, &start_cell, true)
        .expect("Should find previous cell before [0,0,2]");
    assert_eq!(
        prev.assume_bytes_id().as_slice(),
        &[0u8, 0, 1],
        "Previous cell before [0,0,2] should be [0,0,1]"
    );
}

#[test]
fn test_report_entries_state() {
    let config = Arc::new(Config::small());
    let metrics = Arc::new(Metrics::new());
    let mut ks_builder = KeyShapeBuilder::new();
    // Single-cell KS: 1-byte key, 1 mutex
    ks_builder.add_key_space("test", 1, 1, KeyType::uniform(1));
    let shape = ks_builder.build();
    let ks_id = crate::key_shape::KeySpaces::from_key_shape(&shape).ks("test");
    let tmp_dir = tempdir::TempDir::new("test_report_entries_state").unwrap();
    let wal = Wal::open(
        tmp_dir.path(),
        config.wal_layout(WalKind::Replay),
        Metrics::new(),
    )
    .unwrap();
    let table = LargeTable::from_unloaded(
        &shape,
        &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
        config.clone(),
        IndexFlusher::new_unstarted_for_test(),
        Arc::clone(&metrics),
        SharedLastProcessed::default(),
        wal.as_ref(),
    );

    let entry_state = |state: &str| {
        metrics
            .entry_state
            .with_label_values(&["test", state])
            .get()
    };

    // Before any report: all label combinations are absent (metrics return 0 by default)
    table.report_entries_state();
    assert_eq!(entry_state("empty"), 1, "one cell should be in empty state");
    assert_eq!(
        metrics.entry_state.label_count(),
        1,
        "only one label after first report"
    );

    // Manually set the single entry to DirtyLoaded to simulate a write
    let context = table.ks_context(ks_id);
    let (mut row, cell) = table.row(context, &[0u8]);
    let (entry, _) = row.entry_mut(&cell);
    entry
        .data
        .make_mut()
        .insert(Bytes::from(vec![0u8]), WalPosition::test_value(1));
    entry.levels = IndexLevels::single(WalPosition::test_value(1));
    entry.state = LargeTableEntryState::DirtyLoaded;
    drop(row);

    table.report_entries_state();
    assert_eq!(entry_state("empty"), 0, "empty should be 0 after insert");
    assert_eq!(
        entry_state("dirty_loaded"),
        1,
        "one cell should be dirty_loaded"
    );
    assert_eq!(
        metrics.entry_state.label_count(),
        2,
        "empty + dirty_loaded after second report"
    );
}

#[test]
fn test_get_index_for_cell_view_covers_every_shard() {
    // The relocation as-of view of an unloaded sharded cell must carry
    // the keys of every shard, with the L0 blob winning on overlap.
    let key = |k: u64| Bytes::from(k.to_be_bytes().to_vec());
    let shard_a_pos = WalPosition::new(100, 64);
    let shard_b_pos = WalPosition::new(200, 64);
    let l0_pos = WalPosition::new(300, 64);
    let mut shards = BTreeMap::new();
    shards.insert(
        1u64.to_be_bytes().to_vec(),
        IndexShard::new(shard_a_pos, 3u64.to_be_bytes().to_vec()),
    );
    shards.insert(
        10u64.to_be_bytes().to_vec(),
        IndexShard::new(shard_b_pos, 12u64.to_be_bytes().to_vec()),
    );

    let config = Config::small();
    let mut ks = KeyShapeBuilder::new();
    ks.add_key_space("a", 8, 1, KeyType::uniform(1));
    let ks = ks.build();
    let a = crate::key_shape::KeySpaces::from_key_shape(&ks).ks("a");
    let tmp_dir = tempdir::TempDir::new("test_get_index_for_cell_sharded").unwrap();
    let wal = Wal::open(
        tmp_dir.path(),
        config.wal_layout(WalKind::Replay),
        Metrics::new(),
    )
    .unwrap();
    let table = LargeTable::from_unloaded(
        &ks,
        &LargeTableContainer::new_from_key_shape(&ks, SnapshotEntryData::empty()),
        Arc::new(config),
        IndexFlusher::new_unstarted_for_test(),
        Metrics::new(),
        SharedLastProcessed::default(),
        wal.as_ref(),
    );
    let context = table.ks_context(a);
    let cell = {
        let (mut row, cell) = table.row(context, &key(1));
        let (entry, _) = row.entry_mut(&cell);
        entry.levels = IndexLevels::sharded_with_l0(l0_pos, shards);
        entry.state = LargeTableEntryState::Unloaded;
        cell
    };

    // The view decodes shards from their serialized form, as from disk,
    // and loads L0 as a table; the loader serves both.
    let blob = |entries: &[(u64, u64)]| {
        let mut table = IndexTable::default();
        for (k, pos) in entries {
            table.insert(key(*k), WalPosition::test_value(*pos));
        }
        let serialized = context
            .ks_config
            .index_format()
            .clean_serialize_index(&mut table, &context.ks_config);
        (table, serialized)
    };
    let mut blobs = HashMap::new();
    blobs.insert(shard_a_pos.offset(), blob(&[(1, 1), (2, 2), (3, 3)]));
    blobs.insert(shard_b_pos.offset(), blob(&[(10, 10), (11, 11), (12, 12)]));
    blobs.insert(l0_pos.offset(), blob(&[(2, 500), (20, 501)]));
    let loader = CountingByPosLoader::new(blobs);

    let mut index = table
        .get_index_for_cell(context, &cell, &loader, LastProcessed::new(u64::MAX / 2))
        .unwrap()
        .expect("cell exists");
    // Shards are opened as readers, L0 is loaded as a table.
    assert_eq!(loader.opens_for(shard_a_pos), 1);
    assert_eq!(loader.opens_for(shard_b_pos), 1);
    assert_eq!(loader.opens_for(l0_pos), 0);
    let mut entries: Vec<(u64, u64)> = index
        .iter(context)
        .map(|(k, pos)| {
            let bytes: [u8; 8] = k.as_ref().try_into().unwrap();
            (u64::from_be_bytes(bytes), pos.offset())
        })
        .collect();
    // Levels are yielded in turn, not merged in key order.
    entries.sort();
    assert_eq!(
        entries,
        vec![
            (1, 1),
            (2, 500),
            (3, 3),
            (10, 10),
            (11, 11),
            (12, 12),
            (20, 501)
        ]
    );
}
