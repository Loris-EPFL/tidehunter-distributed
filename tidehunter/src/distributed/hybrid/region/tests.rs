//! Control-region and byte-cadence contract.

use super::super::location::{MAX_LOCATIONS, StreamLocation};
use super::{
    HybridControlRegion, HybridRegionStore, MAX_REGION_STREAMS, OlderStream, StreamFront,
    max_region_cells, older_replay_from, snapshot_due, stale_threshold,
};
use crate::cell::CellId;
use crate::container::LargeTableContainer;
use crate::control::ControlRegion;
use crate::db::CONTROL_REGION_FILE;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShape, KeyType, UniformKeyConfig};
use crate::wal::position::IndexCut;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

mod access;

fn v(epoch: u64, sequence: u64) -> BatchVersion {
    BatchVersion { epoch, sequence }
}

fn shape() -> KeyShape {
    KeyShape::new_single(8, 1, KeyType::Uniform(UniformKeyConfig::new(1)))
}

fn streams() -> Vec<StreamFront> {
    vec![
        StreamFront {
            partition: 0,
            generation: 4,
            replay_from: 1_024,
            synced_end: 4_096,
        },
        StreamFront {
            partition: 1,
            generation: 9,
            replay_from: 2_048,
            synced_end: 8_192,
        },
    ]
}

fn cell_bytes() -> BTreeMap<(u8, CellId), u64> {
    let mut cells = BTreeMap::new();
    cells.insert((0, CellId::Integer(3)), 4_096);
    cells.insert((2, CellId::Integer(7)), 8_192);
    cells
}

fn locations() -> Vec<StreamLocation> {
    vec![
        StreamLocation {
            partition: 0,
            generation: 4,
        },
        StreamLocation {
            partition: 1,
            generation: 9,
        },
    ]
}

fn region(cut: BatchVersion) -> HybridControlRegion {
    let shape = shape();
    HybridControlRegion::new(
        LargeTableContainer { data: Vec::new() },
        cut,
        &shape,
        streams(),
        cell_bytes(),
        locations(),
        0,
        cut,
        v(0, 0),
    )
}

/// An open that needs more location IDs than the database has left is refused
/// before it reserves a fencing generation.
#[test]
fn streams_past_the_last_location_id_are_refused() {
    let mut region = region(v(1, 1));
    region.locations = (0..MAX_LOCATIONS - 1)
        .map(|id| StreamLocation {
            partition: u32::try_from(id % 1024).expect("partition"),
            generation: u64::try_from(id / 1024).expect("generation"),
        })
        .collect();
    region
        .check_location_room([(0, 0), (1023, 1023)].into_iter())
        .expect("one known stream and one new");
    let error = region
        .check_location_room([(0, 1023), (1023, 1023)].into_iter())
        .expect_err("two new streams for one ID");
    assert!(error.to_string().contains("exhausted"), "{error}");
}

fn path() -> (tempdir::TempDir, PathBuf) {
    let dir = tempdir::TempDir::new("hybrid-region").expect("temp dir");
    let path = dir.path().join(CONTROL_REGION_FILE);
    (dir, path)
}

#[test]
fn an_older_hybrid_region_version_is_refused_with_the_load_again_error() {
    for version in [6u32, 7, 8, 9] {
        let (_dir, path) = path();
        let mut bytes = super::SENTINEL.to_le_bytes().to_vec();
        bytes.extend_from_slice(&version.to_le_bytes());
        bytes.resize(super::HEADER_LEN, 0);
        fs::write(&path, bytes).expect("write an old region header");
        let error = HybridRegionStore::open(path, &shape()).expect_err("refused");
        assert!(
            error.message().contains(&format!("has version {version}"))
                && error
                    .message()
                    .contains("an older hybrid format is refused without migration")
                && error.message().contains("load the database again"),
            "{error}"
        );
    }
}

#[test]
fn v6_round_trips_with_streams_cell_bytes_and_locations() {
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    store.store(region(v(2, 9))).expect("store");

    let (reopened, loaded) = HybridRegionStore::open(path, &shape()).expect("open");
    let loaded = loaded.expect("region exists");
    assert_eq!(loaded.last_position(), v(2, 9));
    assert_eq!(loaded.streams, streams());
    assert_eq!(loaded.cell_bytes, cell_bytes());
    assert_eq!(loaded.locations, locations());
    assert_eq!(loaded.byte_counter, 0);
    assert_eq!(loaded.published_floor, v(2, 9));
    assert_eq!(reopened.last_position(), v(2, 9));
    assert_eq!(reopened.stream_fronts(), streams().as_slice());
    assert_eq!(reopened.locations(), locations().as_slice());
}

#[test]
fn missing_file_is_not_an_error() {
    let (_dir, path) = path();
    assert!(HybridRegionStore::read(&path).expect("read").is_none());
}

#[test]
fn legacy_unversioned_bytes_are_refused() {
    let (_dir, path) = path();
    fs::write(&path, [0xABu8; 32]).expect("write");
    let error = HybridRegionStore::read(&path).expect_err("must refuse");
    assert!(error.to_string().contains("not a versioned"), "{error}");
}

#[test]
fn native_v3_is_refused_with_a_named_error() {
    let (_dir, path) = path();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&u64::MAX.to_le_bytes());
    bytes.extend_from_slice(&3u32.to_le_bytes());
    bytes.extend_from_slice(&[0u8; 16]);
    fs::write(&path, bytes).expect("write");

    let error = HybridRegionStore::read(&path).expect_err("must refuse V3");
    let message = error.to_string();
    assert!(message.contains("version 3"), "{message}");
    assert!(message.contains("requires version 10"), "{message}");
}

#[test]
fn newer_versions_are_refused() {
    let (_dir, path) = path();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&u64::MAX.to_le_bytes());
    bytes
        .extend_from_slice(&(<BatchVersion as IndexCut>::CONTROL_REGION_VERSION + 1).to_le_bytes());
    bytes.extend_from_slice(&[0u8; 16]);
    fs::write(&path, bytes).expect("write");

    let error = HybridRegionStore::read(&path).expect_err("must refuse newer");
    assert!(error.to_string().contains("requires version 10"), "{error}");
}

#[test]
fn the_native_v3_reader_refuses_v6() {
    // The other direction of the I9 format gate: the native reader must
    // refuse a hybrid directory with a typed error instead of reinterpreting
    // its rows.
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    store.store(region(v(1, 1))).expect("store");
    let error = ControlRegion::<crate::wal::position::LastProcessed>::read(&path, &shape())
        .expect_err("native must refuse the hybrid version");
    let message = error.to_string();
    assert!(
        message.contains(crate::control::CONTROL_REGION_VERSION_MISMATCH),
        "{message}"
    );
    assert!(
        message.contains(&format!(
            "file has version {}",
            <BatchVersion as IndexCut>::CONTROL_REGION_VERSION
        )),
        "{message}"
    );
}

#[test]
fn regressing_store_is_rejected_before_writing() {
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    store.store(region(v(2, 5))).expect("store");
    let error = store
        .store(region(v(2, 4)))
        .expect_err("must reject regression");
    assert!(error.to_string().contains("regressed"), "{error}");
    // The previous region remains readable.
    let loaded = HybridRegionStore::read(&path)
        .expect("read")
        .expect("present");
    assert_eq!(loaded.last_position(), v(2, 5));
}

#[test]
fn after_rename_hook_runs_before_the_directory_sync() {
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    let seen = Arc::new(AtomicBool::new(false));
    let hook_seen = Arc::clone(&seen);
    let hook_path = path.clone();
    store.set_after_rename_hook(Box::new(move || {
        assert!(hook_path.exists(), "renamed file must exist at the hook");
        hook_seen.store(true, Ordering::Release);
    }));
    store.store(region(v(1, 2))).expect("store");
    assert!(seen.load(Ordering::Acquire));
}

#[test]
fn root_trigger_is_strictly_greater_than_the_threshold() {
    assert!(!snapshot_due(100, 20, 80), "exactly at the threshold");
    assert!(snapshot_due(101, 20, 80));
    assert!(
        !snapshot_due(10, 20, 0),
        "stored above current saturates to zero distance, never due"
    );
}

#[test]
fn stale_threshold_matches_native_arithmetic() {
    let threshold = stale_threshold(1_000, 300);
    assert_eq!(threshold, 700);
    assert_eq!(stale_threshold(100, 300), 0, "saturating");
}

#[test]
fn verify_shape_uses_the_native_verifier() {
    let region = region(v(1, 1));
    region.verify_shape(&shape());
    assert_eq!(
        region.region.keyspace_names().first().map(String::as_str),
        Some("root"),
    );
}

#[test]
#[should_panic(expected = "Keyspace mismatch")]
fn verify_shape_rejects_a_different_keyspace_name() {
    let shape = shape();
    let region_with_entry = HybridControlRegion::new(
        LargeTableContainer {
            data: vec![BTreeMap::new()],
        },
        v(1, 1),
        &shape,
        streams(),
        cell_bytes(),
        locations(),
        0,
        v(1, 1),
        v(0, 0),
    );
    let mut builder = crate::key_shape::KeyShapeBuilder::new();
    builder.add_key_space("other", 8, 1, KeyType::Uniform(UniformKeyConfig::new(1)));
    let other = builder.build();
    region_with_entry.verify_shape(&other);
}

#[test]
fn open_extends_a_region_for_newly_declared_keyspaces() {
    let (_dir, path) = path();
    let stored_shape = shape();
    let mut store = HybridRegionStore::new(path.clone());
    store
        .store(HybridControlRegion::new(
            LargeTableContainer {
                data: vec![BTreeMap::new()],
            },
            v(1, 1),
            &stored_shape,
            streams(),
            cell_bytes(),
            locations(),
            0,
            v(1, 1),
            v(0, 0),
        ))
        .expect("store");

    let mut builder = crate::key_shape::KeyShapeBuilder::new();
    builder.add_key_space("root", 8, 1, KeyType::Uniform(UniformKeyConfig::new(1)));
    builder.add_key_space("added", 8, 1, KeyType::Uniform(UniformKeyConfig::new(1)));
    let wider = builder.build();

    let (_store, loaded) = HybridRegionStore::open(path, &wider).expect("open");
    let loaded = loaded.expect("region");
    assert_eq!(
        loaded.region.snapshot().data.len(),
        2,
        "the newly declared keyspace gets an empty cell map",
    );
    assert_eq!(
        loaded.region.keyspace_names(),
        ["root".to_owned(), "added".to_owned()].as_slice(),
    );
    assert_eq!(loaded.last_position(), v(1, 1), "the cut is unchanged");
}

#[test]
#[should_panic(expected = "Keyspace mismatch")]
fn open_refuses_a_region_from_a_different_keyspace() {
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    store
        .store(HybridControlRegion::new(
            LargeTableContainer {
                data: vec![BTreeMap::new()],
            },
            v(1, 1),
            &shape(),
            streams(),
            cell_bytes(),
            locations(),
            0,
            v(1, 1),
            v(0, 0),
        ))
        .expect("store");

    let mut builder = crate::key_shape::KeyShapeBuilder::new();
    builder.add_key_space("other", 8, 1, KeyType::Uniform(UniformKeyConfig::new(1)));
    let _ = HybridRegionStore::open(path, &builder.build());
}

#[test]
fn validate_bounds_rejects_streams_and_cells() {
    let stored = region(v(1, 1));
    assert!(stored.validate_bounds(2, 2).is_ok());

    let error = stored.validate_bounds(1, 2).expect_err("too many streams");
    assert!(error.to_string().contains("owner streams"), "{error}");

    let error = stored.validate_bounds(2, 1).expect_err("too many cells");
    assert!(error.to_string().contains("cells"), "{error}");
}

#[test]
fn a_region_file_above_64_mib_is_read() {
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    store.store(region(v(1, 1))).expect("store");
    // Trailing bytes stand in for the cells of a large region.
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open the file")
        .set_len(64 * 1024 * 1024 + 1)
        .expect("sparse length");
    HybridRegionStore::read(&path)
        .expect("a large region is read")
        .expect("the region exists");
}

fn region_with_streams(count: usize) -> HybridControlRegion {
    let mut over = region(v(1, 1));
    over.streams = (0..count)
        .map(|index| StreamFront {
            partition: 0,
            generation: 1 + index as u64,
            replay_from: 0,
            synced_end: 0,
        })
        .collect();
    over
}

#[test]
fn a_region_above_the_stream_bound_is_refused_at_open_and_at_store() {
    let at_bound = region_with_streams(MAX_REGION_STREAMS);
    assert!(at_bound.validate_bounds(MAX_REGION_STREAMS, 2).is_ok());
    let over = region_with_streams(MAX_REGION_STREAMS + 1);
    let error = over
        .validate_bounds(MAX_REGION_STREAMS, 2)
        .expect_err("open refuses it");
    assert!(error.to_string().contains("owner streams"), "{error}");

    // The same bound stops a store, before any byte is written.
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    let error = store.store(over).expect_err("store refuses it");
    assert!(error.to_string().contains("owner streams"), "{error}");
    assert!(!path.exists(), "a refused store wrote a region file");
    store
        .store(at_bound)
        .expect("a region at the bound is stored");
}

#[test]
fn max_region_cells_counts_uniform_cells_and_leaves_prefixed_keyspaces_open() {
    assert_eq!(max_region_cells(&shape()), 1);
    let mut builder = crate::key_shape::KeyShapeBuilder::new();
    builder.add_key_space("a", 8, 4, KeyType::Uniform(UniformKeyConfig::new(2)));
    builder.add_key_space("b", 8, 1, KeyType::Uniform(UniformKeyConfig::new(1)));
    assert_eq!(max_region_cells(&builder.build()), 4 * 2 + 1);
    let mut builder = crate::key_shape::KeyShapeBuilder::new();
    builder.add_key_space("p", 8, 1, KeyType::prefix_uniform(1, 0));
    assert_eq!(max_region_cells(&builder.build()), usize::MAX);
}

/// F2, open side: `HybridRegionStore::store` refuses an over-bound region, so a
/// file that names more than [`MAX_REGION_STREAMS`] streams can only be
/// hand-crafted (a different binary, a corrupted disk). The table must refuse
/// it at open with the stream-bound error, before it trusts any replay front,
/// and must leave the file untouched.
///
/// Negative control (mutation run): remove the `validate_bounds` call after
/// `HybridRegionStore::open` in `HybridTable::open_with_partitions` and the open
/// succeeds.
#[test]
fn a_hand_crafted_over_bound_region_file_is_refused_when_the_table_opens() {
    use crate::distributed::hybrid::config::HybridIndexConfig;
    use crate::distributed::hybrid::loader::CutSources;
    use crate::distributed::hybrid::table::HybridTable;
    use crate::metrics::Metrics;

    let dir = tempdir::TempDir::new("hybrid-region-over-bound-open").expect("temp dir");
    let path = dir.path().join(CONTROL_REGION_FILE);
    let mut over = region_with_streams(MAX_REGION_STREAMS + 1);
    over.cell_bytes = BTreeMap::new();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&super::SENTINEL.to_le_bytes());
    bytes.extend_from_slice(&<BatchVersion as IndexCut>::CONTROL_REGION_VERSION.to_le_bytes());
    bincode::serialize_into(&mut bytes, &over).expect("serialize the crafted region");
    fs::write(&path, &bytes).expect("write the crafted region");

    let opened = HybridTable::open(
        dir.path(),
        Arc::new(shape()),
        &HybridIndexConfig::default(),
        CutSources::new(2),
        Metrics::new(),
        &[],
    );
    let error = match opened {
        Ok(_) => panic!("an over-bound region must not open"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("owner streams"), "{error}");
    assert_eq!(
        fs::read(&path).expect("the file is still there"),
        bytes,
        "a refused open rewrites nothing"
    );
}

/// The cover rule of an older generation's row, at every boundary (pure
/// function `older_replay_from`). Rows: (previous row, store cut, stream,
/// expected row and "end unknown").
///
/// Negative controls (mutation runs): `cut.epoch > generation` replaced by `>=`
/// makes the `{1, MAX}` row jump to the end; a `None` end that returns 0 instead
/// of `previous` fails the 100 row. `previous.max(end)` replaced by `end` is an
/// equivalent mutant while the debug assertion below holds (a row above its end
/// panics instead of returning), so it has no control here.
#[test]
fn an_older_row_follows_the_cover_rule_at_every_boundary() {
    let stream = |generation, durable_end| OlderStream {
        partition: 0,
        generation,
        durable_end,
    };
    for (previous, cut, stream, expected) in [
        // The cut reaches {k + 1, 0} exactly: generation k is covered.
        (0, v(2, 0), stream(1, Some(500)), (500, false)),
        // One version below {k + 1, 0}: still inside generation k, carry.
        (0, v(1, u64::MAX), stream(1, Some(500)), (0, false)),
        // A cut far above covers too.
        (0, v(9, 9), stream(1, Some(500)), (500, false)),
        // The row never moves back below the cover (the carried row stays).
        (700, v(1, 5), stream(1, Some(500)), (700, false)),
        // A row already at the end stays there once covered.
        (500, v(3, 5), stream(1, Some(500)), (500, false)),
        // A carried row below the end advances to it once covered.
        (100, v(2, 0), stream(1, Some(500)), (500, false)),
        (100, v(1, 5), stream(1, Some(500)), (100, false)),
        // An unknown end carries the previous row and reports itself.
        (100, v(9, 9), stream(1, None), (100, true)),
        (0, v(0, 0), stream(1, None), (0, true)),
        // An end of zero (an empty stream) is covered like any other.
        (0, v(2, 0), stream(1, Some(0)), (0, false)),
    ] {
        assert_eq!(
            older_replay_from(previous, cut, &stream),
            expected,
            "previous {previous}, cut {cut:?}, stream {stream:?}"
        );
    }
}

/// A covered older stream whose carried row lies ABOVE its durable end is an
/// unreachable state (the open replays from the row and refuses a start above
/// the owner's end): the A'4b debug assertion names it.
///
/// Negative control (mutation run `TH_MUT=older_no_assert`): remove the assert;
/// this test then sees `max` return 700 and no panic.
#[test]
#[should_panic(expected = "is above its durable end")]
fn a_covered_older_row_above_its_end_is_refused_by_the_assertion() {
    let stream = OlderStream {
        partition: 0,
        generation: 1,
        durable_end: Some(500),
    };
    assert_eq!(older_replay_from(700, v(2, 0), &stream), (700, false));
}

#[test]
fn a_v4_region_is_refused_without_modifying_the_file() {
    let (_dir, path) = path();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&u64::MAX.to_le_bytes());
    bytes.extend_from_slice(&4u32.to_le_bytes());
    bytes.extend_from_slice(&[0u8; 16]);
    fs::write(&path, &bytes).expect("write");
    let error = HybridRegionStore::read(&path).expect_err("V4 must be refused");
    let message = error.to_string();
    assert!(message.contains("version 4"), "{message}");
    assert!(message.contains("requires version 10"), "{message}");
    assert_eq!(
        fs::read(&path).expect("the file is still there"),
        bytes,
        "a refused V4 open rewrites nothing"
    );
}

#[test]
fn a_v5_hybrid_region_is_refused_without_migration() {
    let (_dir, path) = path();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&u64::MAX.to_le_bytes());
    bytes.extend_from_slice(&5u32.to_le_bytes());
    bytes.extend_from_slice(&[0u8; 16]);
    fs::write(&path, &bytes).expect("write");
    let error = HybridRegionStore::read(&path).expect_err("V5 hybrid region must be refused");
    let message = error.to_string();
    assert!(message.contains("version 5"), "{message}");
    assert!(message.contains("older hybrid format"), "{message}");
    assert!(message.contains("load the database again"), "{message}");
    assert!(message.contains("requires version 10"), "{message}");
    assert_eq!(
        fs::read(&path).expect("the file is still there"),
        bytes,
        "a refused V5 open rewrites nothing"
    );
}

#[test]
fn a_location_table_store_must_be_an_append_only_prefix() {
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    let base = region(v(1, 1));
    store.store(base).expect("store base");
    let stored_bytes = fs::read(&path).expect("read stored region");

    let with_locations = |locations: Vec<StreamLocation>| {
        HybridControlRegion::new(
            LargeTableContainer { data: Vec::new() },
            v(1, 1),
            &shape(),
            streams(),
            cell_bytes(),
            locations,
            0,
            v(1, 1),
            v(0, 0),
        )
    };

    // Removing an entry is refused.
    let error = store
        .store(with_locations(vec![StreamLocation {
            partition: 0,
            generation: 4,
        }]))
        .expect_err("removing a location row must fail closed");
    assert!(error.to_string().contains("append-only prefix"), "{error}");
    assert_eq!(
        fs::read(&path).expect("read stored region"),
        stored_bytes,
        "a refused store rewrites nothing"
    );

    // Reordering entries is refused.
    let mut reordered = locations();
    reordered.reverse();
    let error = store
        .store(with_locations(reordered))
        .expect_err("reordering location rows must fail closed");
    assert!(error.to_string().contains("append-only prefix"), "{error}");

    // Changing an entry is refused.
    let mut changed = locations();
    changed[0].generation = 99;
    let error = store
        .store(with_locations(changed))
        .expect_err("changing a location row must fail closed");
    assert!(error.to_string().contains("append-only prefix"), "{error}");

    // Appending a new entry is accepted.
    let mut appended = locations();
    appended.push(StreamLocation {
        partition: 0,
        generation: 5,
    });
    store
        .store(with_locations(appended.clone()))
        .expect("appending a location row is allowed");
    let (_, loaded) = HybridRegionStore::open(path, &shape()).expect("open");
    assert_eq!(loaded.expect("region").locations, appended);
}

#[test]
fn trimming_a_generation_keeps_its_location_row() {
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path.clone());
    store.store(region(v(1, 1))).expect("store base");
    // A later store drops generation 4 from the replay table (trimmed) but
    // keeps its location row and appends the serving generation.
    let mut next_locations = locations();
    next_locations.push(StreamLocation {
        partition: 0,
        generation: 5,
    });
    let next = HybridControlRegion::new(
        LargeTableContainer { data: Vec::new() },
        v(2, 1),
        &shape(),
        vec![StreamFront {
            partition: 1,
            generation: 9,
            replay_from: 2_048,
            synced_end: 4_096,
        }],
        cell_bytes(),
        next_locations.clone(),
        0,
        v(2, 1),
        v(0, 0),
    );
    store.store(next).expect("store trimmed region");
    let (_, loaded) = HybridRegionStore::open(path, &shape()).expect("open");
    let loaded = loaded.expect("region");
    assert_eq!(loaded.locations, next_locations);
    assert_eq!(
        loaded.locations[0],
        StreamLocation {
            partition: 0,
            generation: 4,
        },
        "a trimmed generation keeps its location row so an old row cannot resolve to another stream"
    );
}

#[test]
fn location_allocation_fails_closed_at_the_19_bit_bound() {
    let (_dir, path) = path();
    let mut store = HybridRegionStore::new(path);
    store.locations = (0..super::MAX_LOCATIONS)
        .map(|id| StreamLocation {
            partition: u32::try_from(id % 1024).expect("partition"),
            generation: u64::try_from(id / 1024).expect("generation"),
        })
        .collect();
    let partitions: Vec<u32> = (0..1024).collect();
    let error = store
        .allocate_locations(&[], 1000, &partitions)
        .expect_err("a full location table must refuse a new stream");
    assert!(error.to_string().contains("exhausted"), "{error}");
}
