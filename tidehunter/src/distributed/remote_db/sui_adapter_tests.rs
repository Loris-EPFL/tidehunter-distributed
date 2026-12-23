//! Sui adapter tests over the five-owner leased fixture: paging, bounds,
//! snapshots, grouped scans, key reduction, cell pruning and reopen. Moved out
//! of `tests.rs` to keep that file under the length cap; the test names are
//! unchanged.
use super::pipeline_tests::Fixture;
use super::tests::recovery_metrics;
use super::write_core::write::owner_pin::on_owner;
use super::*;
use std::sync::{Arc, mpsc};
use std::thread;

#[test]
fn sui_adapter_pages_reverse_bounds_snapshot_and_reopen() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .unwrap();
    let ks = db.ks("root");
    for first in (0..260u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..first + 4 {
            batch.write(ks, key.to_be_bytes().to_vec(), vec![key as u8; 32]);
        }
        batch.commit().unwrap();
    }
    let snapshot = db.checkpoint();
    db.remove(ks, 255u32.to_be_bytes().to_vec()).unwrap();
    db.insert(ks, 256u32.to_be_bytes().to_vec(), vec![99; 32])
        .unwrap();
    let mut forward = db.iterator(ks);
    forward.set_lower_bound(253u32.to_be_bytes().to_vec());
    forward.set_upper_bound(259u32.to_be_bytes().to_vec());
    let rows = forward.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        rows.iter()
            .map(|(k, _)| u32::from_be_bytes(k.as_ref().try_into().unwrap()))
            .collect::<Vec<_>>(),
        vec![253, 254, 256, 257, 258]
    );
    let mut reverse = snapshot.iterator(ks);
    reverse.set_lower_bound(253u32.to_be_bytes().to_vec());
    reverse.set_upper_bound(259u32.to_be_bytes().to_vec());
    reverse.reverse();
    let rows = reverse.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        rows.iter()
            .map(|(k, _)| u32::from_be_bytes(k.as_ref().try_into().unwrap()))
            .collect::<Vec<_>>(),
        vec![258, 257, 256, 255, 254, 253]
    );
    assert_eq!(rows[2].1.as_ref(), &[0; 32]);
    let before_scan_rpcs = db.remote_counters().unwrap().2;
    let full_rows = db.iterator(ks).collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(full_rows.len(), 259);
    let scan_rpcs = db.remote_counters().unwrap().2 - before_scan_rpcs;
    assert!(
        scan_rpcs > 0 && scan_rpcs < 259,
        "the iterator resolves a bounded page per owner request, not one live \
         value per row: rpcs={scan_rpcs} rows=259"
    );
    assert_eq!(db.remote_counters().unwrap().0.inserts, 0);
    let before_short_scan = db.remote_counters().unwrap().2;
    let mut short = db.iterator(ks);
    assert!(short.next().unwrap().is_ok());
    drop(short);
    let short_scan_rpcs = db.remote_counters().unwrap().2 - before_short_scan;
    assert!(
        short_scan_rpcs > 0 && short_scan_rpcs < 64,
        "one yielded row prefetches a bounded page, fetched as owner-grouped \
         batches: rpcs={short_scan_rpcs}"
    );
    let mut timing = std::collections::BTreeMap::new();
    db.visit_timing_metrics(|name, value| {
        timing.insert(name, value);
    });
    assert!(timing.contains_key("write_durable_receipt_publication_blocked_batches"));
    assert!(timing.contains_key("write_durable_receipt_publication_waiting_batches"));
    assert!(timing.contains_key("write_durable_receipt_publication_waiting_peak"));
    // The Exact checkpoint cleanup metric and the foreground/concurrent
    // checkpoint family are gone with the Exact index (S11f): the native
    // checkpoint pair is what the hybrid still exports.
    assert!(timing.contains_key("write_checkpoint_count"));
    assert!(timing.contains_key("write_checkpoint_ns"));
    assert!(timing.contains_key("coordinator_io_durable_cut_bytes"));
    assert!(timing.contains_key("cache_inserts"));
    assert!(timing.contains_key("value_cache_hits"));
    for name in [
        "iterator_next_calls",
        "iterator_total_ns",
        "iterator_fetch_ns",
        "iterator_local_ns",
        "iterator_index_ns",
        "iterator_gap_ns",
        "iterator_refill_pages",
        "iterator_walked_entries",
        "iterator_fallback_pages",
        "iterator_fallback_records",
    ] {
        assert!(
            timing.contains_key(name),
            "the iterator timing metric {name} is exported: {timing:?}"
        );
    }
    assert!(
        timing["iterator_refill_pages"] > 0,
        "a scanned iterator counts its refill pages: {timing:?}"
    );
    assert!(
        timing["iterator_walked_entries"] >= 259,
        "the scanned pages walked every yielded row: {timing:?}"
    );
    assert!(timing.contains_key("write_profile_expected_connections"));
    assert!(timing.contains_key("write_profile_captured_connections"));
    assert!(timing.contains_key("write_profile_sampled_requests"));
    db.flush().unwrap();

    // Each collected iterator and the checkpoint above release their clone of
    // the authority. Join its workers before the reopen, so the new authority
    // cannot contend with the old one over the same owner files and controllers.
    db.wait_for_background_threads_to_finish()
        .expect("shutdown before reopen");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .unwrap();
    assert!(db.get(ks, &255u32.to_be_bytes()).unwrap().is_none());
    assert_eq!(
        db.get(ks, &256u32.to_be_bytes()).unwrap().unwrap().as_ref(),
        &[99; 32]
    );
}

#[test]
#[should_panic(
    expected = "TH_SYNC_WRITES=true: the distributed backend has only native durability"
)]
fn the_distributed_backend_refuses_the_sync_writes_setting_by_name() {
    use crate::distributed::sui::Db;
    let fixture = Fixture::new();
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    // The default of the setting is accepted.
    db.set_native_durable(false);
    db.set_native_durable(true);
}

#[test]
fn sui_iterator_rechecks_authority_health_before_yielding_prefetched_rows() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    let ks = db.ks("root");
    for key in 0..4u32 {
        db.insert(ks, key.to_be_bytes().to_vec(), vec![key as u8; 32])
            .unwrap();
    }

    let mut iterator = db.iterator(ks);
    // The second window holds two rows, so one row is buffered after this.
    assert!(iterator.next().unwrap().is_ok());
    assert!(iterator.next().unwrap().is_ok());
    db.remote_for_test().reads.poison();
    assert!(iterator.next().unwrap().is_err());
    assert!(iterator.next().is_none());
}

#[test]
fn sui_scan_filters_reduced_boundary_candidates_by_verified_full_key() {
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeyIndexing, KeyType};
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::key_reduction(4, 0..2),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let mut fixture = Fixture::new_with_shape(128, shape);
    fixture.config.read_cache_bytes = 0;
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    let ks = db.ks("root");
    db.insert(ks, vec![0x12, 0x34, 0x50, 0], vec![0x50; 32])
        .unwrap();
    db.insert(ks, vec![0x12, 0x35, 0, 0], vec![0x35; 32])
        .unwrap();

    let mut forward = db.iterator(ks);
    forward.set_lower_bound(vec![0x12, 0x34, 0x60, 0]);
    let rows = forward.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.as_ref(), &[0x12, 0x35, 0, 0]);

    let mut reverse = db.iterator(ks);
    reverse.set_upper_bound(vec![0x12, 0x34, 0x40, 0]);
    reverse.reverse();
    assert!(reverse.next().is_none());
}
#[test]
fn sui_adapter_concurrent_reads_with_one_credit_and_atomic_batch_failure() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.max_pending_reads = 1;
    fixture.config.read_cache_bytes = 0;
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    let ks = db.ks("root");
    let mut batch = db.write_batch();
    batch.write(ks, 1u32.to_be_bytes().to_vec(), vec![7; 32]);
    batch.write(ks, 2u32.to_be_bytes().to_vec(), vec![8; 32]);
    batch.commit().unwrap();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let db = &db;
            scope.spawn(move || {
                assert_eq!(
                    db.get(ks, &1u32.to_be_bytes()).unwrap().unwrap().as_ref(),
                    &[7; 32]
                );
                assert_eq!(
                    db.get(ks, &2u32.to_be_bytes()).unwrap().unwrap().as_ref(),
                    &[8; 32]
                );
            });
        }
    });
    let mut oversized = db.write_batch();
    for key in 1..=5u32 {
        oversized.write(ks, key.to_be_bytes().to_vec(), vec![9; 32]);
    }
    assert!(oversized.commit().is_err());
    assert_eq!(
        db.get(ks, &1u32.to_be_bytes()).unwrap().unwrap().as_ref(),
        &[7; 32]
    );
    assert!(db.get(ks, &5u32.to_be_bytes()).unwrap().is_none());
}

#[test]
fn sui_adapter_hash_enumeration_and_reduced_key_collisions() {
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeyIndexing, KeyType};
    for indexing in [KeyIndexing::Hash, KeyIndexing::key_reduction(4, 0..2)] {
        let shape = KeyShape::new_single_config_indexing(
            indexing.clone(),
            1,
            KeyType::uniform(1),
            Default::default(),
        );
        let fixture = Fixture::new_with_shape(128, shape);
        let db = Db::open_remote_local_fixture(
            &fixture.temp.path().join("authority"),
            fixture.shape.clone(),
            fixture.config.clone(),
        )
        .unwrap();
        let ks = db.ks("root");
        let a = vec![1, 2, 3, 4];
        let b = vec![1, 2, 9, 9];
        db.insert(ks, a.clone(), vec![7]).unwrap();
        db.insert(ks, b.clone(), vec![8]).unwrap();
        let rows = db.iterator(ks).collect::<Result<Vec<_>, _>>().unwrap();
        if matches!(indexing, KeyIndexing::Hash) {
            assert_eq!(rows.len(), 2);
            assert_eq!(db.get(ks, &a).unwrap().unwrap().as_ref(), &[7]);
        } else {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0.as_ref(), b.as_slice());
            assert!(db.get(ks, &a).unwrap().is_none());
            assert!(!db.exists(ks, &a).unwrap());
        }
        assert_eq!(db.get(ks, &b).unwrap().unwrap().as_ref(), &[8]);
        let batch = db
            .multi_get(ks, &[a.clone(), b.clone()])
            .into_iter()
            .map(|value| value.unwrap().map(|value| value.to_vec()))
            .collect::<Vec<_>>();
        let hashed = matches!(indexing, KeyIndexing::Hash);
        assert_eq!(batch, vec![hashed.then(|| vec![7]), Some(vec![8])]);
        db.remove(ks, b.clone()).unwrap();
        assert!(!db.exists(ks, &b).unwrap());
    }
}

#[test]
fn sui_adapter_variable_prefix_bounds_and_bulk_order() {
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeyIndexing, KeyType};
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::VariableLength,
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let mut fixture = Fixture::new_with_shape(128, shape);
    fixture.config.max_pending_reads = 1;
    fixture.config.read_cache_bytes = 0;
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    let ks = db.ks("root");
    for key in [vec![], vec![1], vec![1, 0], vec![1, 255], vec![2]] {
        db.insert(ks, key.clone(), key).unwrap();
    }
    let mut iter = db.iterator(ks);
    iter.set_lower_bound(vec![1]);
    iter.set_upper_bound(vec![2]);
    iter.reverse();
    let keys = iter.map(|row| row.unwrap().0.to_vec()).collect::<Vec<_>>();
    assert_eq!(keys, vec![vec![1, 255], vec![1, 0], vec![1]]);
    let queries = vec![vec![2], vec![3], vec![1, 0], vec![], vec![2]];
    let values = db
        .multi_get(ks, &queries)
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        values
            .into_iter()
            .map(|v| v.map(|v| v.to_vec()))
            .collect::<Vec<_>>(),
        vec![
            Some(vec![2]),
            None,
            Some(vec![1, 0]),
            Some(vec![]),
            Some(vec![2])
        ]
    );
}

#[test]
fn sui_cell_pruning_drops_more_keys_than_one_batch_admits() {
    // One DropCells batch replaces the bounded enumerate-and-delete batch, so
    // five keys drop although a batch admits four operations.
    use crate::distributed::sui::Db;
    let fixture = Fixture::new();
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    let ks = db.ks("root");
    for key in 0..5u32 {
        db.insert(ks, key.to_be_bytes().to_vec(), vec![7]).unwrap();
    }
    assert!(5 > fixture.config.storage.batch_limits.max_operations);
    db.drop_cells_in_range(ks, &[0; 4], &[255; 4]).unwrap();
    assert!(db.iterator(ks).next().is_none());
    for key in 0..5u32 {
        assert!(!db.exists(ks, &key.to_be_bytes()).unwrap());
    }
}

#[test]
fn sui_cell_pruning_uses_reduced_full_cell_range_and_survives_reopen() {
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeyIndexing, KeyType};
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::key_reduction(8, 0..4),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let fixture = Fixture::new_with_shape(128, shape);
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .unwrap();
    let ks = db.ks("root");
    db.insert(ks, vec![0; 8], vec![7]).unwrap();
    db.drop_cells_in_range(ks, &[0, 0, 0, 0, 255, 255, 255, 255], &[255; 8])
        .unwrap();
    assert!(!db.exists(ks, &[0; 8]).unwrap());
    drop(db);
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .unwrap();
    assert!(!db.exists(ks, &[0; 8]).unwrap());
}

#[test]
fn sui_native_cell_pruning_propagates_durability_barrier_failure() {
    use crate::distributed::sui::Db;
    let temp = tempdir::TempDir::new("sui-native-drop-barrier").unwrap();
    let path = temp.path().join("db");
    std::fs::create_dir(&path).unwrap();
    let moved = temp.path().join("moved");
    let mut config = crate::config::Config::small();
    config.snapshot_written_bytes = u64::MAX;
    let db = Db::open_native(
        &path,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        Arc::new(config),
        recovery_metrics(),
    )
    .unwrap();
    db.set_native_durable(true);
    let ks = db.ks("root");
    db.insert(ks, vec![0; 4], vec![7]).unwrap();
    // Registered WAL handles remain writable, but syncing their original
    // namespace must fail. A deletion may not acknowledge that failed barrier.
    std::fs::rename(&path, &moved).unwrap();
    let result = db.drop_cells_in_range(ks, &[0; 4], &[255; 4]);
    std::fs::rename(&moved, &path).unwrap();
    assert!(
        result.is_err(),
        "durable deletion must propagate the WAL namespace barrier failure"
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn sui_native_cell_pruning_durable_deletion_survives_reopen() {
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeyIndexing, KeyType};
    let temp = tempdir::TempDir::new("sui-native-drop-reopen").unwrap();
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::key_reduction(8, 0..4),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let mut config = crate::config::Config::small();
    config.snapshot_written_bytes = u64::MAX;
    let config = Arc::new(config);
    let db = Db::open_native(
        temp.path(),
        shape.clone(),
        config.clone(),
        recovery_metrics(),
    )
    .unwrap();
    db.set_native_durable(true);
    let ks = db.ks("root");
    db.insert(ks, vec![0; 8], vec![7]).unwrap();
    db.drop_cells_in_range(ks, &[0, 0, 0, 0, 255, 255, 255, 255], &[255; 8])
        .unwrap();
    assert!(!db.exists(ks, &[0; 8]).unwrap());
    db.wait_for_background_threads_to_finish().unwrap();
    let db = Db::open_native(temp.path(), shape, config, recovery_metrics()).unwrap();
    assert!(!db.exists(ks, &[0; 8]).unwrap());
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The Sui checkpoint drains before it pins. In `native` visibility a write is
/// acknowledged by its own insert, so an earlier unresolved batch can hold the
/// published floor below it; the pinned view must still contain every
/// acknowledged write, as native `DbCheckpoint` does.
#[test]
fn a_checkpoint_drains_before_it_pins_the_floor() {
    use crate::distributed::codec::Mutation;
    use crate::distributed::sui::Db;
    const WAIT: std::time::Duration = std::time::Duration::from_secs(30);
    let fixture = Fixture::new();
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the adapter");
    let ks = db.ks("root");
    let core = Arc::clone(db.remote_for_test().core_for_test());
    // Hold one owner's hand-off: the batch is durable at its owner and not yet
    // published, so the global floor cannot cover a later batch.
    let (entered, releasing) = mpsc::sync_channel(1);
    let (resume, released) = mpsc::sync_channel(1);
    core.test_hooks.lock().before_publish = Some((entered, released));
    let held = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            let held = vec![Mutation::Put {
                keyspace: ks,
                key: 1u32.to_be_bytes().to_vec().into(),
                value: vec![1; 32].into(),
            }];
            on_owner(0, || db.remote_for_test().write_batch(held))
        })
    };
    releasing.recv_timeout(WAIT).expect("owner 0 was paused");
    // A batch on another owner publishes and is acknowledged beyond the hole.
    on_owner(1, || {
        db.remote_for_test().write_batch(vec![Mutation::Put {
            keyspace: ks,
            key: 2u32.to_be_bytes().to_vec().into(),
            value: vec![2; 32].into(),
        }])
    })
    .expect("the independent write publishes");
    assert_eq!(core.published_next(), 0, "the held owner keeps the floor");
    // The drain signal proves the checkpoint reached the prefix wait.
    let (drained, drain_entered) = mpsc::sync_channel(1);
    core.test_hooks.lock().drain_wait_entered = Some(drained);
    let (sender, receiver) = mpsc::sync_channel(1);
    let checkpoint_thread = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            let _ = sender.send(db.checkpoint());
        })
    };
    drain_entered
        .recv_timeout(WAIT)
        .expect("the checkpoint drained before it pinned");
    assert!(
        matches!(receiver.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "the checkpoint must not pin a floor below an acknowledged write"
    );
    resume.send(()).unwrap();
    let checkpoint = receiver.recv_timeout(WAIT).expect("the checkpoint returns");
    let rows: Vec<(u32, Vec<u8>)> = checkpoint
        .iterator(ks)
        .map(|row| {
            let (key, value) = row.expect("a checkpoint row");
            (
                u32::from_be_bytes(key.as_ref().try_into().expect("4-byte key")),
                value.to_vec(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        vec![(1, vec![1; 32]), (2, vec![2; 32])],
        "the held checkpoint covers both acknowledged writes"
    );
    assert_eq!(
        held.join()
            .unwrap()
            .expect("the held write publishes")
            .sequence,
        0
    );
    checkpoint_thread.join().unwrap();
    let _ = db.wait_for_background_threads_to_finish();
}

type ScanBounds = (Option<Vec<u8>>, Option<Vec<u8>>, bool);

fn key_bytes(key: u32) -> Vec<u8> {
    key.to_be_bytes().to_vec()
}

fn scan_with_prefetch(
    db: &Arc<crate::distributed::sui::Db>,
    ks: crate::key_shape::KeySpace,
    prefetch: usize,
    bounds: &ScanBounds,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut iterator = db.iterator_with_prefetch(ks, prefetch);
    if bounds.2 {
        iterator.reverse();
    }
    if let Some(lower) = &bounds.0 {
        iterator.set_lower_bound(lower.clone());
    }
    if let Some(upper) = &bounds.1 {
        iterator.set_upper_bound(upper.clone());
    }
    iterator
        .map(|row| {
            let (key, value) = row.expect("the scan row is readable");
            (key.to_vec(), value.to_vec())
        })
        .collect()
}

fn model_rows(
    model: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    bounds: &ScanBounds,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let (lower, upper, reverse) = bounds;
    let in_bound = |key: &Vec<u8>| {
        lower.as_ref().is_none_or(|lower| key >= lower)
            && upper.as_ref().is_none_or(|upper| key < upper)
    };
    let mut rows: Vec<_> = model
        .iter()
        .filter(|(key, _)| in_bound(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if *reverse {
        rows.reverse();
    }
    rows
}

fn iterator_timing(
    db: &crate::distributed::sui::Db,
) -> std::collections::BTreeMap<&'static str, u64> {
    let mut counters = std::collections::BTreeMap::new();
    db.visit_timing_metrics(|name, value| {
        counters.insert(name, value);
    });
    counters
}

#[test]
fn iterator_prefetch_matches_the_scalar_order_across_windows_bounds_tombstones_and_cuts() {
    use crate::distributed::sui::Db;
    use std::collections::BTreeMap;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    let mut model = BTreeMap::new();
    for first in (0..200u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..(first + 4).min(200) {
            let value = vec![(key % 251) as u8; 32];
            batch.write(ks, key_bytes(key), value.clone());
            model.insert(key_bytes(key), value);
        }
        batch.commit().expect("commit insert batch");
    }
    let baseline = model.clone();
    let snapshot = db.checkpoint();
    // Overwrites and deletes across several batches: tombstones in the index
    // and a mixture of new and old values.
    for chunk in (0..24u32).collect::<Vec<_>>().chunks(4) {
        let mut batch = db.write_batch();
        for &key in chunk {
            let value = vec![(0x80 + key) as u8; 32];
            batch.write(ks, key_bytes(key * 3), value.clone());
            model.insert(key_bytes(key * 3), value);
        }
        batch.commit().expect("commit overwrite batch");
    }
    let deleted = [7u32, 13, 64, 65, 127, 128, 199];
    for chunk in deleted.chunks(4) {
        let mut batch = db.write_batch();
        for &key in chunk {
            batch.delete(ks, key_bytes(key));
            model.remove(&key_bytes(key));
        }
        batch.commit().expect("commit delete batch");
    }
    let cut_rows: Vec<(Vec<u8>, Vec<u8>)> = snapshot
        .iterator(ks)
        .map(|row| {
            let (key, value) = row.expect("a checkpoint row");
            (key.to_vec(), value.to_vec())
        })
        .collect();
    assert_eq!(
        cut_rows,
        model_rows(&baseline, &(None, None, false)),
        "the checkpoint read equals the model at the pinned cut"
    );
    let all = (None, None, false);
    let bounds_cases = vec![
        all.clone(),
        (None, None, true),
        (Some(key_bytes(60)), Some(key_bytes(140)), false),
        (Some(key_bytes(60)), Some(key_bytes(140)), true),
        (Some(key_bytes(128)), None, false),
        (None, Some(key_bytes(128)), false),
        (Some(key_bytes(127)), Some(key_bytes(129)), true),
        (Some(key_bytes(193)), None, true),
    ];
    for prefetch in [1usize, 2, 3, 5, 63, 64, 65, 256] {
        for bounds in &bounds_cases {
            let rows = scan_with_prefetch(&db, ks, prefetch, bounds);
            let expected = model_rows(&model, bounds);
            assert_eq!(
                rows, expected,
                "prefetch={prefetch} bounds={} differs from the scalar order",
                bounds.2
            );
        }
    }
    let before = db.remote_counters().unwrap().2;
    let rows = scan_with_prefetch(&db, ks, 64, &all);
    let batched_rpcs = db.remote_counters().unwrap().2 - before;
    assert_eq!(rows, model_rows(&model, &all));
    assert!(
        batched_rpcs > 0 && batched_rpcs < rows.len() as u64,
        "window 64 fetches rows in owner-grouped batches: rpcs={batched_rpcs} rows={}",
        rows.len()
    );
    let before = db.remote_counters().unwrap().2;
    let rows = scan_with_prefetch(&db, ks, 1, &all);
    let one_rpcs = db.remote_counters().unwrap().2 - before;
    assert_eq!(rows, model_rows(&model, &all));
    assert_eq!(
        one_rpcs,
        rows.len() as u64,
        "window 1 submits one owner request per live row"
    );
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn iterator_prefetch_falls_back_for_any_page_error() {
    use crate::distributed::sui::Db;
    use std::io;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    for first in (0..120u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..first + 4 {
            batch.write(ks, key_bytes(key), vec![key as u8; 32]);
        }
        batch.commit().expect("commit");
    }
    let deleted = [3u32, 17, 64, 65, 100];
    for &key in &deleted {
        db.remove(ks, key_bytes(key)).unwrap();
    }
    let expected: Vec<_> = (0..120u32)
        .filter(|key| !deleted.contains(key))
        .map(|key| (key_bytes(key), vec![key as u8; 32]))
        .collect();
    let reader = &db.remote_for_test().reader;
    let before = iterator_timing(&db);
    reader.set_read_many_fault_for_test(Some(io::ErrorKind::NotFound));
    let rows = scan_with_prefetch(&db, ks, 8, &(None, None, false));
    reader.set_read_many_fault_for_test(None);
    assert_eq!(
        rows, expected,
        "the retired-member fallback answers every page in order"
    );
    let after = iterator_timing(&db);
    let delta = |name: &str| after[name] - before[name];
    assert!(
        delta("iterator_fallback_pages") >= 1,
        "a retired batch page runs the scalar fallback"
    );
    assert!(
        delta("iterator_fallback_records") >= rows.len() as u64,
        "every position of a failed page goes through the scalar fallback"
    );
    // Any batch-page failure re-reads through the scalar path; an injected
    // batch-only PermissionDenied therefore yields the rows the scalar
    // iterator would.
    let before = iterator_timing(&db);
    reader.set_read_many_fault_for_test(Some(io::ErrorKind::PermissionDenied));
    let rows = scan_with_prefetch(&db, ks, 8, &(None, None, false));
    reader.set_read_many_fault_for_test(None);
    assert_eq!(
        rows, expected,
        "the scalar fallback answers every row of a failed batch page"
    );
    let after = iterator_timing(&db);
    assert!(
        after["iterator_fallback_pages"] > before["iterator_fallback_pages"],
        "a non-retired page error also runs the scalar fallback"
    );
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn iterator_prefetch_refills_at_every_page_boundary() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    for first in (0..130u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..(first + 4).min(130) {
            batch.write(ks, key_bytes(key), vec![key as u8; 32]);
        }
        batch.commit().expect("commit");
    }
    for prefetch in [1usize, 2, 3, 64, 256] {
        let window = prefetch.min(256);
        for count in [0u32, 1, 2, 63, 64, 65, 128, 129, 130] {
            for reverse in [false, true] {
                let bounds = if reverse {
                    (Some(key_bytes(130 - count)), None, true)
                } else {
                    (None, Some(key_bytes(count)), false)
                };
                let before = iterator_timing(&db);
                let rows = scan_with_prefetch(&db, ks, prefetch, &bounds);
                let after = iterator_timing(&db);
                let expected: Vec<_> = if reverse {
                    (130 - count..130)
                        .rev()
                        .map(|key| (key_bytes(key), vec![key as u8; 32]))
                        .collect()
                } else {
                    (0..count)
                        .map(|key| (key_bytes(key), vec![key as u8; 32]))
                        .collect()
                };
                assert_eq!(
                    rows, expected,
                    "prefetch={prefetch} count={count} reverse={reverse}"
                );
                assert_eq!(
                    after["iterator_walked_entries"] - before["iterator_walked_entries"],
                    u64::from(count),
                    "prefetch={prefetch} count={count} reverse={reverse} walks only the in-bound rows"
                );
                assert_eq!(
                    after["iterator_refill_pages"] - before["iterator_refill_pages"],
                    window_pages(u64::from(count), window as u64),
                    "prefetch={prefetch} count={count} reverse={reverse} refills at exact page boundaries"
                );
            }
        }
    }
    let _ = db.wait_for_background_threads_to_finish();
}

/// Pages a walk of `rows` live entries takes with a window that doubles from one
/// up to `prefetch`.
fn window_pages(rows: u64, prefetch: u64) -> u64 {
    let (mut left, mut window, mut pages) = (rows, 1, 0);
    while left > 0 {
        left = left.saturating_sub(window);
        window = (window * 2).min(prefetch);
        pages += 1;
    }
    pages
}

/// A caller that takes the first row of a seek pays for that row alone, in
/// every direction and view; an empty range costs no fetch.
#[test]
fn iterator_one_row_seek_fetches_one_value() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    for first in (0..200u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..first + 4 {
            batch.write(ks, key_bytes(key), vec![key as u8; 32]);
        }
        batch.commit().expect("commit");
    }
    for key in 60u32..70 {
        db.remove(ks, key_bytes(key)).expect("delete");
    }
    let reader = &db.remote_for_test().reader;
    let range =
        |lower: u32, upper: u32, reverse| (Some(key_bytes(lower)), Some(key_bytes(upper)), reverse);
    let cases: [(ScanBounds, Option<u32>); 10] = [
        ((None, None, false), Some(0)),
        ((None, None, true), Some(199)),
        (range(50, 150, false), Some(50)),
        // The newest version of an object: the last row of a bounded range.
        (range(50, 150, true), Some(149)),
        // Both ends of the bounded seek lie behind deleted rows.
        (range(60, 80, false), Some(70)),
        (range(40, 70, true), Some(59)),
        (range(60, 70, false), None),
        (range(60, 70, true), None),
        (range(500, 600, false), None),
        (range(500, 600, true), None),
    ];
    for checkpoint in [false, true] {
        for (bounds, expected) in &cases {
            let mut iterator = if checkpoint {
                db.checkpoint().iterator(ks)
            } else {
                db.iterator(ks)
            };
            if bounds.2 {
                iterator.reverse();
            }
            if let Some(lower) = &bounds.0 {
                iterator.set_lower_bound(lower.clone());
            }
            if let Some(upper) = &bounds.1 {
                iterator.set_upper_bound(upper.clone());
            }
            let before = reader.fetched_members_for_test();
            let first = iterator
                .next()
                .map(|row| row.expect("the seek row is readable").0.to_vec());
            assert_eq!(
                first,
                expected.map(key_bytes),
                "checkpoint={checkpoint} bounds={bounds:?}"
            );
            assert_eq!(
                reader.fetched_members_for_test() - before,
                u64::from(expected.is_some()),
                "checkpoint={checkpoint} bounds={bounds:?} fetches the returned row only"
            );
        }
    }
    // A caller that stops early has fetched less than twice what it took.
    let before = reader.fetched_members_for_test();
    let rows = db.iterator(ks).take(4).count();
    assert_eq!(rows, 4);
    assert_eq!(
        reader.fetched_members_for_test() - before,
        7,
        "windows 1, 2 and 4"
    );
    let _ = db.wait_for_background_threads_to_finish();
}

/// A full scan fetches every row once. With a window of 64 from the first
/// refill, 1000 rows took 16 value pages; the growing window takes 21.
#[test]
fn iterator_full_scan_of_1000_rows_costs_five_pages_more() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    for first in (0..1000u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..first + 4 {
            batch.write(ks, key_bytes(key), vec![key as u8; 32]);
        }
        batch.commit().expect("commit");
    }
    let reader = &db.remote_for_test().reader;
    for reverse in [false, true] {
        let fetched = reader.fetched_members_for_test();
        let before = iterator_timing(&db);
        let mut iterator = db.iterator(ks);
        if reverse {
            iterator.reverse();
        }
        let keys: Vec<Vec<u8>> = iterator
            .map(|row| row.expect("a scan row").0.to_vec())
            .collect();
        let after = iterator_timing(&db);
        let mut expected: Vec<Vec<u8>> = (0..1000u32).map(key_bytes).collect();
        if reverse {
            expected.reverse();
        }
        assert_eq!(keys, expected, "reverse={reverse}");
        assert_eq!(reader.fetched_members_for_test() - fetched, 1000);
        assert_eq!(
            after["iterator_refill_pages"] - before["iterator_refill_pages"],
            21,
            "reverse={reverse}: 7 growing pages and 14 pages of 64"
        );
        assert_eq!(window_pages(1000, 64), 21);
    }
    let _ = db.wait_for_background_threads_to_finish();
}

/// A live iterator reads ahead only what its window allows, so writes ahead of
/// it show up; while writers run, the order holds and no untouched row is lost.
#[test]
fn iterator_window_keeps_the_live_contract_under_concurrent_writes() {
    use crate::distributed::sui::Db;
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    // Keys divisible by ten are never written again.
    let value = |key: u32| vec![key as u8; 32];
    for key in (0..2000u32).step_by(10) {
        db.insert(ks, key_bytes(key), value(key)).expect("insert");
    }

    // One row taken, nothing behind it is buffered.
    let mut iterator = db.iterator(ks);
    let first = iterator.next().expect("a row").expect("readable");
    assert_eq!(first.0.as_ref(), key_bytes(0).as_slice());
    db.insert(ks, key_bytes(1), value(1)).expect("insert ahead");
    db.remove(ks, key_bytes(10)).expect("delete ahead");
    let second = iterator.next().expect("a row").expect("readable");
    assert_eq!(second.0.as_ref(), key_bytes(1).as_slice());
    drop(iterator);
    db.remove(ks, key_bytes(1)).expect("remove the extra row");
    db.insert(ks, key_bytes(10), value(10)).expect("restore");

    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            // Bounded, so that a failed assertion cannot leave it running.
            for round in 0..20_000u32 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let key = (round.wrapping_mul(7919) % 200) * 10 + 1 + round % 9;
                if round % 3 == 0 {
                    db.remove(ks, key_bytes(key)).expect("delete");
                } else {
                    db.insert(ks, key_bytes(key), value(key)).expect("insert");
                }
            }
        })
    };
    for pass in 0..6u32 {
        let reverse = pass % 2 == 1;
        let mut iterator = db.iterator(ks);
        if reverse {
            iterator.reverse();
        }
        let mut previous: Option<u32> = None;
        let mut untouched = 0u32;
        for row in iterator {
            let (key, got) = row.expect("a scan row");
            let key = u32::from_be_bytes(key.as_ref().try_into().expect("a 4 byte key"));
            assert!(
                previous.is_none_or(|previous| (key < previous) == reverse && key != previous),
                "pass {pass}: {key} after {previous:?}"
            );
            previous = Some(key);
            assert_eq!(
                got.as_ref(),
                value(key).as_slice(),
                "pass {pass}: key {key}"
            );
            untouched += u32::from(key % 10 == 0);
        }
        assert_eq!(untouched, 200, "pass {pass}: every untouched row");
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer");
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn iterator_prefetch_yields_prefix_rows_before_a_per_member_error() {
    use crate::distributed::sui::Db;
    use std::io;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    let corrupt = [0xABu8; 32];
    for first in (0..12u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..first + 4 {
            // Key 5 is in the third window (rows 3 to 6), after two rows of it.
            let value = if key == 5 {
                corrupt.to_vec()
            } else {
                vec![key as u8; 32]
            };
            batch.write(ks, key_bytes(key), value);
        }
        batch.commit().expect("commit");
    }
    let remote = db.remote_for_test();
    remote.write_core().wait_settled().expect("settled");
    remote.flush_durable().expect("durable");
    let flipped: usize = (0..fixture.nodes.len())
        .map(|owner| damage_wal_value(fixture.owner_database_root(owner), &corrupt))
        .sum();
    assert!(flipped > 0, "the corrupt member was found in an owner WAL");
    let results: Vec<_> = db.iterator_with_prefetch(ks, 8).collect();
    assert_eq!(
        results.len(),
        6,
        "five rows precede the corrupt member's error: {results:?}; first failure: {:?}",
        db.validate_cached_read()
    );
    for (index, result) in results.iter().take(5).enumerate() {
        let (key, value) = result.as_ref().expect("a prefix row");
        assert_eq!(key.as_ref(), key_bytes(index as u32).as_slice());
        assert_eq!(value.as_ref(), vec![index as u8; 32].as_slice());
    }
    let crate::db::DbError::Io(error) = results[5].as_ref().expect_err("the corrupt member") else {
        panic!("the corrupt member fails as an I/O error");
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn multi_get_reports_one_corrupt_key_without_stopping_the_database() {
    use crate::distributed::sui::Db;
    use std::io;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    let corrupt = [0xABu8; 32];
    for first in (0..8u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..first + 4 {
            let value = if key == 3 {
                corrupt.to_vec()
            } else {
                vec![key as u8; 32]
            };
            batch.write(ks, key_bytes(key), value);
        }
        batch.commit().expect("commit");
    }
    let remote = db.remote_for_test();
    remote.write_core().wait_settled().expect("settled");
    remote.flush_durable().expect("durable");
    let flipped: usize = (0..fixture.nodes.len())
        .map(|owner| damage_wal_value(fixture.owner_database_root(owner), &corrupt))
        .sum();
    assert!(flipped > 0, "the corrupt member was found in an owner WAL");
    let keys: Vec<Vec<u8>> = (0..8u32).map(key_bytes).collect();
    let results = db.multi_get(ks, &keys);
    assert_eq!(results.len(), keys.len(), "every key has a result");
    for (key, result) in results.iter().enumerate() {
        if key == 3 {
            let crate::db::DbError::Io(error) = result.as_ref().expect_err("the corrupt key fails")
            else {
                panic!("the corrupt key fails as an I/O error");
            };
            assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
        } else {
            let value = result
                .as_ref()
                .expect("a healthy key succeeds")
                .as_ref()
                .expect("a healthy key is present");
            assert_eq!(
                value.as_ref(),
                vec![key as u8; 32].as_slice(),
                "healthy key {key} returns its value"
            );
        }
    }
    assert!(
        db.remote_for_test().validate_cached_read().is_ok(),
        "one corrupt key does not poison the authority: {:?}",
        db.remote_for_test().validate_cached_read()
    );
    let value = db
        .get(ks, &key_bytes(0))
        .expect("a later read succeeds")
        .expect("the key is present");
    assert_eq!(
        value.as_ref(),
        vec![0u8; 32].as_slice(),
        "the later read returns the value"
    );
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn iterator_prefetch_mixes_resident_and_fetched_rows() {
    use crate::distributed::hybrid::table::ResolvedValue;
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeySpaceConfig, KeyType};
    let shape = KeyShape::new_single_config(
        4,
        4,
        KeyType::uniform(4),
        KeySpaceConfig::new().with_value_cache_size(2),
    );
    let mut fixture = Fixture::new_with_shape(128, shape);
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    let cell_key = |cell: u32, slot: u32| (((cell << 4) | slot) << 24).to_be_bytes().to_vec();
    let mut model = std::collections::BTreeMap::new();
    for cell in 0..16u32 {
        let mut batch = db.write_batch();
        for slot in 0..2u32 {
            let key = cell_key(cell, slot);
            let value = vec![(cell * 4 + slot) as u8; 32];
            batch.write(ks, key.clone(), value.clone());
            model.insert(key, value);
        }
        batch.commit().expect("commit cell batch");
        // Promotion order inside a batch is the PendingTable HashMap order, as
        // in native. After commit returned, a read runs get_checkpoint and
        // promotes both batch slots under the row lock before slots 2 and 3 are
        // installed.
        let _ = db
            .get(ks, &cell_key(cell, 0))
            .expect("read after commit promotes the batch slots");
        for slot in 2..4u32 {
            let key = cell_key(cell, slot);
            let value = vec![(cell * 4 + slot) as u8; 32];
            let mut single = db.write_batch();
            single.write(ks, key.clone(), value.clone());
            single.commit().expect("commit single resident put");
            model.insert(key, value);
        }
    }
    let remote = db.remote_for_test();
    remote.drain().expect("drain");
    remote.write_core().wait_settled().expect("settled");
    let cut = remote.hybrid_table().live_cut();
    let resident = remote
        .hybrid_table()
        .get_value(ks, &cell_key(0, 2), cut)
        .expect("resolve resident premise");
    assert!(
        matches!(resident, Some(ResolvedValue::Resident { .. })),
        "premise: the last two single puts of a cell are resident: {resident:?}"
    );
    let fetched = remote
        .hybrid_table()
        .get_value(ks, &cell_key(0, 0), cut)
        .expect("resolve fetched premise");
    assert!(
        matches!(fetched, Some(ResolvedValue::Position(_))),
        "premise: the first two batch keys of a cell are fetched: {fetched:?}"
    );
    for prefetch in [1usize, 2, 4, 8, 64] {
        for bounds in [
            (None, None, false),
            (None, None, true),
            (Some(cell_key(4, 0)), Some(cell_key(12, 0)), false),
            (Some(cell_key(4, 0)), Some(cell_key(12, 0)), true),
        ] {
            let rows = scan_with_prefetch(&db, ks, prefetch, &bounds);
            let expected = model_rows(&model, &bounds);
            assert_eq!(
                rows, expected,
                "prefetch={prefetch} reverse={} mixes resident and fetched rows",
                bounds.2
            );
        }
    }
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn iterator_prefetch_latched_skips_count_only_re_resolved_entries() {
    use crate::distributed::sui::{Db, ScalarTestFault};
    use std::io;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    for first in (0..9u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..(first + 4).min(9) {
            batch.write(ks, key_bytes(key), vec![key as u8; 32]);
        }
        batch.commit().expect("commit");
    }
    db.remove(ks, key_bytes(2)).unwrap();
    db.remove(ks, key_bytes(5)).unwrap();
    let live = 7u64;
    let reader = &db.remote_for_test().reader;
    let checkpoint = db
        .checkpoint()
        .with_scalar_fault(ScalarTestFault::RetiredGone);
    reader.set_read_many_fault_for_test(Some(io::ErrorKind::NotFound));
    let before = iterator_timing(&db);
    let rows: Vec<_> = checkpoint
        .iterator(ks)
        .collect::<Result<Vec<_>, _>>()
        .expect("the checkpoint scan answers");
    let after = iterator_timing(&db);
    reader.set_read_many_fault_for_test(None);
    assert!(rows.is_empty(), "every re-resolved-gone row is absent");
    assert!(
        after["iterator_fallback_pages"] > before["iterator_fallback_pages"],
        "the batch failure drove the scalar fallback"
    );
    assert_eq!(
        after["iterator_latched_skips"] - before["iterator_latched_skips"],
        live,
        "each re-resolved-gone live entry counts once and tombstones do not"
    );
    let checkpoint = db
        .checkpoint()
        .with_scalar_fault(ScalarTestFault::Tombstone);
    reader.set_read_many_fault_for_test(Some(io::ErrorKind::NotFound));
    let before = iterator_timing(&db);
    let rows: Vec<_> = checkpoint
        .iterator(ks)
        .collect::<Result<Vec<_>, _>>()
        .expect("the checkpoint scan answers");
    let after = iterator_timing(&db);
    reader.set_read_many_fault_for_test(None);
    assert!(rows.is_empty(), "plain tombstones yield no row");
    assert_eq!(
        after["iterator_latched_skips"], before["iterator_latched_skips"],
        "plain tombstones never increment the latched skip counter"
    );
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn iterator_prefetch_prefix_reduction_keeps_equal_prefix_candidates() {
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeyIndexing, KeyType};
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::key_reduction(4, 0..2),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let mut fixture = Fixture::new_with_shape(128, shape);
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    let keys = [
        vec![0x12, 0x33, 0x00, 0x00],
        vec![0x12, 0x34, 0x30, 0x00],
        vec![0x12, 0x35, 0x00, 0x00],
        vec![0x12, 0x36, 0x00, 0x00],
    ];
    for key in &keys {
        db.insert(ks, key.clone(), vec![key[2]; 32]).unwrap();
    }
    let forward_bounds = (
        Some(vec![0x12, 0x34, 0x18, 0x00]),
        Some(vec![0x12, 0x34, 0x38, 0x00]),
        false,
    );
    let reverse_bounds = (Some(vec![0x12, 0x34, 0x18, 0x00]), None, true);
    for prefetch in [1usize, 64] {
        let before = iterator_timing(&db);
        let rows = scan_with_prefetch(&db, ks, prefetch, &forward_bounds);
        let after = iterator_timing(&db);
        assert_eq!(
            rows,
            vec![(vec![0x12, 0x34, 0x30, 0x00], vec![0x30; 32])],
            "prefetch={prefetch} forward excludes whole index keys past the reduced bound"
        );
        assert_eq!(
            after["iterator_walked_entries"] - before["iterator_walked_entries"],
            1,
            "prefetch={prefetch} forward walks only the equal-prefix entry"
        );
        let before = iterator_timing(&db);
        let rows = scan_with_prefetch(&db, ks, prefetch, &reverse_bounds);
        let after = iterator_timing(&db);
        assert_eq!(
            rows,
            vec![
                (vec![0x12, 0x36, 0x00, 0x00], vec![0x00; 32]),
                (vec![0x12, 0x35, 0x00, 0x00], vec![0x00; 32]),
                (vec![0x12, 0x34, 0x30, 0x00], vec![0x30; 32]),
            ],
            "prefetch={prefetch} reverse keeps the candidate whose reduced key equals the bound prefix"
        );
        assert_eq!(
            after["iterator_walked_entries"] - before["iterator_walked_entries"],
            3,
            "prefetch={prefetch} reverse stops below the reduced lower bound"
        );
    }
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn sui_presence_checks_do_not_refill_reduced_value_cache() {
    use crate::distributed::hybrid::table::ResolvedValue;
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeyIndexing, KeySpaceConfig, KeyType};
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::key_reduction(8, 0..4),
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_value_cache_size(8),
    );
    let mut fixture = Fixture::new_with_shape(128, shape);
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let keys: Vec<Vec<u8>> = (0u32..3)
        .map(|index| {
            let mut key = vec![0u8; 8];
            key[..4].copy_from_slice(&index.to_be_bytes());
            key
        })
        .collect();
    {
        let db =
            Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
                .expect("open the fixture database");
        let ks = db.ks("root");
        let mut batch = db.write_batch();
        for (index, key) in keys.iter().enumerate() {
            batch.write(ks, key.clone(), vec![index as u8; 32]);
        }
        batch.commit().expect("commit the fixture batch");
        db.wait_for_background_threads_to_finish()
            .expect("close the fixture database");
    }

    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("reopen the fixture database");
    let ks = db.ks("root");
    let remote = db.remote_for_test();
    let cut = remote.hybrid_table().live_cut();
    assert!(
        matches!(
            remote
                .hybrid_table()
                .get_value(ks, &keys[0], cut)
                .expect("resolve the first key"),
            Some(ResolvedValue::Position(_))
        ),
        "premise: the reopened keyspace starts outside the value LRU"
    );
    let before = remote.live_read_submission_count();
    assert!(db.exists(ks, &keys[0]).expect("exists the first key"));
    assert!(
        remote.live_read_submission_count() > before,
        "premise: reduced-key exists reads the member to verify its full key"
    );
    assert!(
        matches!(
            remote
                .hybrid_table()
                .get_value(ks, &keys[0], cut)
                .expect("resolve after exists"),
            Some(ResolvedValue::Position(_))
        ),
        "exists must not seed the value LRU"
    );
    let after_exists = remote.live_read_submission_count();
    assert_eq!(
        db.get(ks, &keys[0]).expect("get the first key").as_deref(),
        Some(&[0u8; 32][..])
    );
    assert!(
        remote.live_read_submission_count() > after_exists,
        "a get after exists must read the owner because exists did not refill the LRU"
    );

    let before_multi = remote.live_read_submission_count();
    let present = db.multi_exists(ks, &keys[1..]);
    assert!(
        present
            .iter()
            .all(|found| *found.as_ref().expect("multi_exists result")),
        "both reduced keys are present: {present:?}"
    );
    assert!(
        remote.live_read_submission_count() > before_multi,
        "premise: reduced-key multi_exists reads members to verify full keys"
    );
    assert!(
        matches!(
            remote
                .hybrid_table()
                .get_value(ks, &keys[1], cut)
                .expect("resolve after multi_exists"),
            Some(ResolvedValue::Position(_))
        ),
        "multi_exists must not seed the value LRU"
    );
    let after_multi = remote.live_read_submission_count();
    assert_eq!(
        db.get(ks, &keys[1]).expect("get the second key").as_deref(),
        Some(&[1u8; 32][..])
    );
    assert!(
        remote.live_read_submission_count() > after_multi,
        "a get after multi_exists must read the owner because multi_exists did not refill the LRU"
    );
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn remote_open_refuses_requested_batch_compression() {
    use crate::compressed_batch::BatchCodec;
    use crate::config::Config;
    use crate::db::DbError;
    use crate::distributed::sui::Db;
    use crate::key_shape::KeyType;
    let shape = KeyShape::new_single(4, 1, KeyType::uniform(1));
    let fixture = Fixture::new_with_config(128, shape.clone(), 2, |config| {
        config.index.batch_codec = Some(BatchCodec::Lz4);
        config.index.compressed_batch_cache_bytes = Some(4096);
    });
    let path = fixture.temp.path().join("authority");
    let error = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .err()
        .expect("batch compression is refused on the distributed route");
    let DbError::Io(io) = error else {
        panic!("the compression refusal is a typed input error");
    };
    assert_eq!(io.kind(), std::io::ErrorKind::InvalidInput);
    let message = io.to_string();
    assert!(
        message.contains(&path.display().to_string()),
        "the error names the database: {message}"
    );
    assert!(
        message.contains("index.batch_codec")
            && message.contains("index.compressed_batch_cache_bytes"),
        "the error names the requested settings: {message}"
    );
    assert!(
        message.contains("local disk"),
        "the error states that the database can stay on local disk: {message}"
    );

    let native_dir = tempdir::TempDir::new("sui-native-compression").unwrap();
    let mut native_config = Config::small();
    native_config.batch_codec = Some(BatchCodec::Lz4);
    native_config.compressed_batch_cache_bytes = Some(4096);
    let native = Db::open_native(
        native_dir.path(),
        shape,
        Arc::new(native_config),
        crate::metrics::Metrics::new_in_enabled(&prometheus::Registry::new(), false),
    )
    .expect("native open keeps the compression setting");
    let ks = native.ks("root");
    let mut batch = native.write_batch();
    batch.write(ks, 1u32.to_be_bytes().to_vec(), vec![7u8; 16]);
    batch.commit().expect("native compressed batch commit");
    native
        .wait_for_background_threads_to_finish()
        .expect("close the native database");
}

#[test]
fn iterator_counters_publish_once_per_refill_page() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    for key in 0u32..5 {
        db.insert(ks, key.to_be_bytes().to_vec(), vec![key as u8; 16])
            .expect("insert a scan row");
    }
    let before = iterator_timing(&db);
    let scanned_before = db.scan_records.load(std::sync::atomic::Ordering::Relaxed);
    let mut iterator = db.iterator(ks);
    // The first window holds one row, the second two.
    assert!(iterator.next().expect("the first scan row").is_ok());
    assert!(iterator.next().expect("the second scan row").is_ok());
    let after_page = iterator_timing(&db);
    assert_eq!(
        after_page["iterator_refill_pages"] - before["iterator_refill_pages"],
        2,
        "two refill pages are published"
    );
    assert_eq!(
        after_page["iterator_walked_entries"] - before["iterator_walked_entries"],
        3,
        "pages of one and two rows add three walked entries"
    );
    assert!(
        after_page["iterator_next_calls"] > before["iterator_next_calls"],
        "the page publishes its call counters"
    );
    let scanned_after_page = scanned_before + 2;
    assert_eq!(
        db.scan_records.load(std::sync::atomic::Ordering::Relaxed),
        scanned_after_page,
        "the returned rows are published with their pages"
    );
    let calls_after_page = after_page["iterator_next_calls"];
    assert!(iterator.next().expect("the third scan row").is_ok());
    let after_second = iterator_timing(&db);
    assert_eq!(
        after_second["iterator_next_calls"], calls_after_page,
        "a row inside the page adds no shared counter update"
    );
    assert_eq!(
        after_second["iterator_walked_entries"], after_page["iterator_walked_entries"],
        "a row inside the page adds no walked-entry update"
    );
    assert_eq!(
        db.scan_records.load(std::sync::atomic::Ordering::Relaxed),
        scanned_after_page,
        "a row inside the page adds no scan-record update"
    );
    drop(iterator);
    let after_drop = iterator_timing(&db);
    assert!(
        after_drop["iterator_next_calls"] > after_second["iterator_next_calls"],
        "drop publishes the remaining call counters"
    );
    assert_eq!(
        db.scan_records.load(std::sync::atomic::Ordering::Relaxed),
        scanned_after_page + 1,
        "drop publishes the remaining returned rows"
    );
    let _ = db.wait_for_background_threads_to_finish();
}

#[test]
fn remote_traced_commit_is_visible_to_capture() {
    let root = tempdir::TempDir::new("sui-traced-capture").unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "distributed::remote_db::sui_adapter_tests::capture_traced_child",
            "--ignored",
            "--nocapture",
        ])
        .env("SUI_TH_KV_CAPTURE_DIR", root.path().join("trace"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events = std::fs::read_to_string(root.path().join("trace/events.tsv")).unwrap();
    let records: Vec<Vec<&str>> = events
        .lines()
        .skip(1)
        .map(|line| line.split('\t').collect())
        .collect();
    assert!(
        records.iter().any(|row| row[0] == "1" && row[6] == "7"),
        "commit_traced opens a BATCH call: {events}"
    );
    assert!(
        records
            .iter()
            .any(|row| row[0] == "2" && row[6] == "7" && row[15] == "1"),
        "commit_traced finishes its BATCH call successfully: {events}"
    );
    assert!(
        records
            .iter()
            .any(|row| row[0] == "5" && row[5] != "0" && row[14] == "1" && row[15] == "1"),
        "the batch end record belongs to the BATCH call and has one member: {events}"
    );
}

#[test]
#[ignore = "subprocess fixture used by remote_traced_commit_is_visible_to_capture"]
fn capture_traced_child() {
    use crate::distributed::sui::Db;
    let fixture = Fixture::new();
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .expect("open the remote fixture database");
    let ks = db.ks("root");
    let mut batch = db.write_batch();
    batch.write(ks, 1u32.to_be_bytes().to_vec(), vec![7u8; 16]);
    batch.commit_traced(1).expect("commit the traced batch");
    db.wait_for_background_threads_to_finish()
        .expect("close the fixture database");
    crate::distributed::sui::kv_capture::finish_for_test();
}

/// Flip one byte of every occurrence of `marker` inside an owner's `wal_`
/// files, so the member frame the index names no longer matches the payload
/// CRC the index carries.
fn damage_wal_value(root: &std::path::Path, marker: &[u8]) -> usize {
    let mut flipped = 0;
    let Ok(entries) = std::fs::read_dir(root) else {
        return flipped;
    };
    for entry in entries.flatten() {
        let epoch = entry.path();
        if !epoch.is_dir() {
            continue;
        }
        let Ok(files) = std::fs::read_dir(&epoch) else {
            continue;
        };
        for file in files.flatten() {
            let path = file.path();
            if !path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("wal_"))
            {
                continue;
            }
            let Ok(bytes) = std::fs::read(&path) else {
                continue;
            };
            let offsets: Vec<usize> = bytes
                .windows(marker.len())
                .enumerate()
                .filter_map(|(offset, window)| (window == marker).then_some(offset))
                .collect();
            if offsets.is_empty() {
                continue;
            }
            let wal = std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .expect("open the owner WAL");
            for offset in offsets {
                std::os::unix::fs::FileExt::write_all_at(&wal, &[0xAA], offset as u64)
                    .expect("flip the durable byte");
                flipped += 1;
            }
            wal.sync_all().expect("sync the owner WAL");
        }
    }
    flipped
}

/// A live iterator answers each step with what is committed at that moment, as
/// native: a row removed, overwritten or inserted between two `next` calls,
/// inside the buffered page or beyond it, is never served from that page.
#[test]
fn live_iterator_steps_match_native_under_writes_between_them() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let remote =
        Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
            .expect("open the fixture database");
    let native_dir = tempdir::TempDir::new("sui-iter-native").expect("scratch directory");
    let mut config = crate::config::Config::small();
    config.snapshot_written_bytes = u64::MAX;
    let native = Db::open_native(
        native_dir.path(),
        fixture.shape.clone(),
        Arc::new(config),
        crate::metrics::Metrics::new_in_enabled(&prometheus::Registry::new(), false),
    )
    .expect("open the native database");
    let ks = remote.ks("root");
    const FIRST: u32 = 1000;
    const LAST: u32 = 3000;
    let both = [&native, &remote];
    let put = |key: u32, version: u8| {
        for db in both {
            db.insert(ks, key_bytes(key), vec![version, key as u8])
                .expect("insert");
        }
    };
    let delete = |key: u32| {
        for db in both {
            db.remove(ks, key_bytes(key)).expect("remove");
        }
    };
    for prefetch in [1usize, 2, 4, 64] {
        for reverse in [false, true] {
            // What the round before left.
            let left: Vec<_> = native
                .iterator(ks)
                .map(|row| row.expect("a scan row").0)
                .collect();
            for key in left {
                for db in both {
                    db.remove(ks, key.clone()).expect("clear the range");
                }
            }
            for key in (FIRST..=LAST).step_by(10) {
                put(key, 0);
            }
            let mut model = native.iterator_with_prefetch(ks, prefetch);
            let mut iterator = remote.iterator_with_prefetch(ks, prefetch);
            if reverse {
                model.reverse();
                iterator.reverse();
            }
            for step in 0usize.. {
                let read = |row: Option<crate::db::DbResult<(Bytes, Bytes)>>| {
                    row.map(|row| {
                        let (key, value) = row.expect("a scan row");
                        (key.to_vec(), value.to_vec())
                    })
                };
                let expected = read(model.next());
                assert_eq!(
                    read(iterator.next()),
                    expected,
                    "prefetch={prefetch} reverse={reverse} step={step}"
                );
                let Some((key, _)) = expected else {
                    assert!(step > 50, "the scan walked the range: {step} steps");
                    break;
                };
                let at = u32::from_be_bytes(key.as_slice().try_into().expect("4 byte key"));
                // Writes ahead of the caller, kept inside the range so that the
                // scan ends.
                let ahead = |distance: u32| {
                    if reverse {
                        at.checked_sub(distance)
                    } else {
                        at.checked_add(distance)
                    }
                    .filter(|key| (FIRST..=LAST).contains(key))
                };
                let (distance, write) = match step % 7 {
                    0 => (10, None),
                    1 => (10, Some(1)),
                    2 => (5, Some(2)),
                    3 => (40, Some(3)),
                    4 => (20, None),
                    5 => (300, None),
                    _ => continue,
                };
                match (ahead(distance), write) {
                    (Some(key), Some(version)) => put(key, version),
                    (Some(key), None) => delete(key),
                    (None, _) => {}
                }
            }
        }
    }
    let _ = native.wait_for_background_threads_to_finish();
    let _ = remote.wait_for_background_threads_to_finish();
}

/// A retired record makes the step look its key up again. A key inserted just
/// before it in between must not hide it.
#[test]
fn live_iterator_keeps_a_moved_row_when_a_key_appears_before_it() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    let put = move |db: &Arc<Db>, key: u32, version: u8| {
        db.insert(ks, key_bytes(key), vec![version; 8])
            .expect("insert");
    };
    for key in [10, 20, 30] {
        put(&db, key, 0);
    }
    let mut iterator = db.iterator(ks);
    // The second page holds 20 and 30.
    for _ in 0..2 {
        iterator.next().expect("a row").expect("readable");
    }
    // The buffered 30 is stale now, so the step reads it by itself.
    put(&db, 30, 1);
    let writer = Arc::clone(&db);
    db.remote_for_test()
        .reader
        .retire_next_read_for_test(Box::new(move || {
            put(&writer, 25, 0);
            // The same value at a new position, as a relocation leaves it.
            put(&writer, 30, 1);
        }));
    let (key, value) = iterator.next().expect("the moved row").expect("readable");
    assert_eq!(
        (key.as_ref(), value.as_ref()),
        (&key_bytes(30)[..], &[1; 8][..])
    );
    assert!(iterator.next().is_none());
    drop(iterator);
    let inserted = db.get(ks, &key_bytes(25)).expect("point read");
    assert!(inserted.is_some(), "the hook ran");
    let _ = db.wait_for_background_threads_to_finish();
}

/// A page is bounded by bytes as well as by rows: with large records an
/// iterator buffers no more than native needs, plus the byte bound.
#[test]
fn iterator_pages_of_large_records_are_bounded_by_bytes() {
    use crate::distributed::sui::Db;
    use crate::key_shape::{KeyShape, KeyType};
    const ROWS: u32 = 64;
    const LEN: usize = 1 << 20;
    let shape = KeyShape::new_single(4, 1, KeyType::uniform(1));
    let fixture = Fixture::new_with_config(128, shape, 2, |config| {
        config.storage.batch_limits.max_encoded_bytes = LEN + 64 * 1024;
        config.storage.group_limits.max_encoded_bytes = LEN + 128 * 1024;
        config.storage.fragment_bytes = 2 * LEN as u64;
        config.storage.wal_file_bytes = 8 * LEN as u64;
        config.max_pending_bytes = 8 * LEN;
        config.live_nvme.max_inflight_bytes = 34 * LEN;
        config.read_cache_bytes = 0;
    });
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    for key in 0..ROWS {
        db.insert(ks, key_bytes(key), vec![key as u8; LEN])
            .expect("insert");
    }
    let reader = &db.remote_for_test().reader;
    let before = reader.fetched_members_for_test();
    let mut returned = 0;
    for row in db.iterator(ks) {
        let (key, value) = row.expect("readable");
        assert_eq!(key.as_ref(), &key_bytes(returned)[..]);
        assert!(value.len() == LEN && value[LEN - 1] == returned as u8);
        returned += 1;
        // One record fills the byte bound, so nothing is fetched ahead.
        assert_eq!(
            reader.fetched_members_for_test() - before,
            u64::from(returned)
        );
    }
    assert_eq!(returned, ROWS);

    // Four records of a quarter of the bound fill a page, inside a wider window.
    for key in 0..16 {
        db.insert(ks, key_bytes(key), vec![key as u8; LEN / 4])
            .expect("overwrite");
    }
    let before = reader.fetched_members_for_test();
    let fetched: Vec<u64> = db
        .iterator(ks)
        .take(8)
        .map(|row| {
            row.expect("readable");
            reader.fetched_members_for_test() - before
        })
        .collect();
    // Pages of 1, 2, 4 and 4 rows.
    assert_eq!(fetched, [1, 3, 3, 7, 7, 7, 7, 11]);
    let _ = db.wait_for_background_threads_to_finish();
}

/// A page deadline names its owner: the iterator fails at that owner's first
/// row and does not wait for the owner a second time.
#[test]
fn live_iterator_waits_once_for_a_dead_owner() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let path = fixture.temp.path().join("authority");
    let db = Db::open_remote_local_fixture(&path, fixture.shape.clone(), fixture.config.clone())
        .expect("open the fixture database");
    let ks = db.ks("root");
    for first in (0..100u32).step_by(4) {
        let mut batch = db.write_batch();
        for key in first..first + 4 {
            batch.write(ks, key_bytes(key), vec![key as u8; 32]);
        }
        batch.commit().expect("commit");
    }
    let reader = &db.remote_for_test().reader;
    reader.set_dead_owner_for_test(Some(0));
    let rows: Vec<_> = db.iterator(ks).collect();
    let batches = reader.dead_owner_batches_for_test();
    reader.set_dead_owner_for_test(None);
    assert_eq!(batches, 1, "one page waits for the dead owner: {rows:?}");
    let (last, served) = rows.split_last().expect("the scan yields");
    let crate::db::DbError::Io(error) = last.as_ref().expect_err("the dead owner's row") else {
        panic!("a late owner fails as an I/O error: {last:?}");
    };
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
    assert!(
        served.iter().all(Result::is_ok),
        "one error ends the scan: {rows:?}"
    );
    let _ = db.wait_for_background_threads_to_finish();
}
