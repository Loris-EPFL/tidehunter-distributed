//! Follow-up coverage for the parallel hybrid insert and commit pool.

mod commit_pool;

use super::parallel_insert::{keys_for_mutex, open, single_cell_shape};
use super::{HybridTable, PublishedMutation, RelocationApply, ResolvedValue, position, version};
use crate::cell::CellId;
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::storage::LocalDbError;
use crate::failpoints::FailPoint;
use crate::key_shape::{KeyShape, KeyShapeBuilder, KeySpace, KeySpaceConfig, KeyType};
use crate::latch::{Latch, LatchGuard};
use crate::metrics::Metrics;
use crate::replay_buffer::ReplayBuffer;
use minibytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::SyncSender;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tempdir::TempDir;

const WAIT: Duration = Duration::from_secs(5);

fn cached_shape() -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single_config(
        4,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_value_cache_size(8),
    ))
}

fn single_ks(table: &HybridTable) -> KeySpace {
    table.shape().iter_ks().next().expect("one keyspace").id()
}

fn point_batch(table: &HybridTable, ks: KeySpace, key: &[u8; 4]) -> Option<u64> {
    match table
        .get_value(ks, key, table.live_cut())
        .expect("lookup succeeds")
    {
        None => None,
        Some(ResolvedValue::Position(found)) => Some(found.batch().sequence),
        Some(ResolvedValue::Resident { .. }) => panic!("no value cache in this fixture"),
    }
}

fn assert_upper_promoted_with_anchor_4(table: &HybridTable, cell: &CellId, lower: usize) {
    let ks = single_ks(table);
    let context = table.contexts().ks_context(ks);
    assert_eq!(
        context.pending_table_len.get(),
        lower as i64,
        "the operation promotes the committed upper batch and leaves the lower pending",
    );
    let frontier = table
        .large_table()
        .last_processed_for_test(context, cell)
        .expect("cell exists after the upper batch promoted");
    assert_eq!(
        frontier,
        version(4),
        "the upper batch anchors the empty cell at the lower uncommitted v4: {frontier:?}",
    );
}

struct AnchorSetup {
    _dir: TempDir,
    table: HybridTable,
    ks: KeySpace,
    lower: JoinHandle<Result<(), LocalDbError>>,
    resume: SyncSender<()>,
    park_guard: LatchGuard,
    cell: CellId,
    lower_keys: Vec<[u8; 4]>,
    upper_keys: Vec<[u8; 4]>,
    upper_position: VersionPosition,
}

fn anchor_setup(name: &str, shape: Arc<KeyShape>) -> AnchorSetup {
    let config = HybridIndexConfig {
        num_pending_promotion_threads: 1,
        ..HybridIndexConfig::for_tests()
    };
    let (dir, table, _) = open(name, shape, config);
    let ks = single_ks(&table);
    let lower_keys = [[0u8, 0, 0, 1], [0u8, 0, 0, 2]];
    let upper_keys = [[0u8, 0, 0, 3], [0u8, 0, 0, 4]];
    let cell = table.shape().ks(ks).cell_id(&lower_keys[0]);

    let (park_latch, park_guard) = Latch::new();
    let arrivals = Arc::new(AtomicUsize::new(0));
    table.large_table().fp.0.write().fp_promote_dirty_pending =
        FailPoint::latch_counting(park_latch, arrivals.clone());

    let (entered, resume) = table.pause_after_member(0);
    let lower = {
        let table = table.clone();
        let keys = lower_keys;
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"v");
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .enumerate()
                .map(|(slot, key)| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(4, 1000 + slot as u64),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("the lower batch pauses after staging");

    table.advance_applied(version(4));
    let upper_position = position(5, 2000);
    let upper_value = Bytes::from_static(b"v");
    let upper_mutations: Vec<PublishedMutation<'_>> = upper_keys
        .iter()
        .enumerate()
        .map(|(slot, key)| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(5, 2000 + slot as u64),
            value: Some(&upper_value),
        })
        .collect();
    table
        .insert_published(&upper_mutations, 64)
        .expect("the upper batch publishes");

    let deadline = Instant::now() + WAIT;
    while arrivals.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the promotion thread parks before the test promotes the upper batch",
        );
        std::thread::yield_now();
    }

    AnchorSetup {
        _dir: dir,
        table,
        ks,
        lower,
        resume,
        park_guard,
        cell,
        lower_keys: lower_keys.to_vec(),
        upper_keys: upper_keys.to_vec(),
        upper_position,
    }
}

fn finish_anchor(setup: AnchorSetup) {
    let AnchorSetup {
        _dir,
        table,
        ks,
        resume,
        lower,
        park_guard,
        lower_keys,
        upper_keys,
        ..
    } = setup;
    resume.send(()).expect("resume the lower batch");
    lower
        .join()
        .expect("the lower writer joins")
        .expect("the lower batch commits");
    for key in lower_keys.iter().chain(upper_keys.iter()) {
        assert!(
            table
                .get_value(ks, key, table.live_cut())
                .expect("lookup after lower commit")
                .is_some(),
            "both batches stay visible for key {key:?}",
        );
    }
    drop(park_guard);
}

#[test]
fn anchor_bound_holds_through_relocation_view() {
    let setup = anchor_setup("hybrid-anchor-relocation-view", single_cell_shape());
    let view = setup
        .table
        .relocation_view(setup.ks, &setup.cell, version(6))
        .expect("relocation view promotes the upper batch");
    drop(view);
    assert_upper_promoted_with_anchor_4(&setup.table, &setup.cell, setup.lower_keys.len());
    assert_eq!(
        point_batch(&setup.table, setup.ks, &setup.upper_keys[0]),
        Some(5),
        "relocation view promotes the upper entry into view",
    );
    for key in &setup.lower_keys {
        assert_eq!(
            point_batch(&setup.table, setup.ks, key),
            None,
            "the lower uncommitted batch stays invisible",
        );
    }
    finish_anchor(setup);
}

#[test]
fn anchor_bound_holds_through_relocation_apply() {
    let setup = anchor_setup("hybrid-anchor-relocation-apply", single_cell_shape());
    setup
        .table
        .relocation_apply(setup.ks, &setup.cell, RelocationApply::Repoint(&[]), &[])
        .expect("relocation apply promotes the upper batch");
    assert_upper_promoted_with_anchor_4(&setup.table, &setup.cell, setup.lower_keys.len());
    assert_eq!(
        point_batch(&setup.table, setup.ks, &setup.upper_keys[0]),
        Some(5),
        "relocation apply promotes the upper entry into view",
    );
    for key in &setup.lower_keys {
        assert_eq!(
            point_batch(&setup.table, setup.ks, key),
            None,
            "the lower uncommitted batch stays invisible",
        );
    }
    finish_anchor(setup);
}

#[test]
fn anchor_bound_holds_through_refill_lru() {
    let setup = anchor_setup("hybrid-anchor-refill-lru", cached_shape());
    let key = setup.upper_keys[0];
    setup.table.refill_value(
        setup.ks,
        Bytes::copy_from_slice(&key),
        setup.upper_position,
        Bytes::copy_from_slice(&key),
        Bytes::from_static(b"v"),
    );
    assert_upper_promoted_with_anchor_4(&setup.table, &setup.cell, setup.lower_keys.len());
    match setup
        .table
        .get_value(setup.ks, &key, setup.table.live_cut())
        .expect("resident lookup succeeds")
    {
        Some(ResolvedValue::Resident { full_key, value }) => {
            assert_eq!(
                full_key.as_ref(),
                key.as_slice(),
                "the LRU holds the upper key"
            );
            assert_eq!(value.as_ref(), b"v", "the LRU holds the upper value");
        }
        other => panic!(
            "refill_lru must promote the upper batch and make its value resident, got {other:?}"
        ),
    }
    for key in &setup.lower_keys {
        assert_eq!(
            point_batch(&setup.table, setup.ks, key),
            None,
            "the lower uncommitted batch stays invisible",
        );
    }
    finish_anchor(setup);
}

#[test]
fn anchor_bound_holds_through_the_flusher_callback() {
    let config = HybridIndexConfig {
        max_dirty_keys: 4,
        num_pending_promotion_threads: 1,
        num_flusher_threads: 1,
        ..HybridIndexConfig::for_tests()
    };
    let (_dir, table, _) = open(
        "hybrid-anchor-flusher-callback",
        single_cell_shape(),
        config,
    );
    let ks = single_ks(&table);
    let context = table.contexts().ks_context(ks);

    let (completion_latch, completion_guard) = Latch::new();
    let completions = Arc::new(AtomicUsize::new(0));
    let (park_latch, park_guard) = Latch::new();
    let park_promotion = Arc::new(AtomicBool::new(false));
    let park_arrivals = Arc::new(AtomicUsize::new(0));
    {
        let mut fp = table.large_table().fp.0.write();
        let completions = Arc::clone(&completions);
        fp.fp_flush_before_completion = FailPoint::from_fn(move || {
            let _: usize = completions.fetch_add(1, Ordering::SeqCst);
            completion_latch.latch();
        });
        let park_promotion = Arc::clone(&park_promotion);
        let park_arrivals = Arc::clone(&park_arrivals);
        fp.fp_promote_dirty_pending = FailPoint::from_fn(move || {
            if park_promotion.load(Ordering::SeqCst) {
                let _: usize = park_arrivals.fetch_add(1, Ordering::SeqCst);
                park_latch.latch();
            }
        });
    }

    // Seed the cell and let the promotion thread request an async flush.
    let seed_keys: Vec<[u8; 4]> = (0..6u8).map(|slot| [0, 0, 0, slot]).collect();
    let seed_value = Bytes::from_static(b"v");
    let seed_mutations: Vec<PublishedMutation<'_>> = seed_keys
        .iter()
        .enumerate()
        .map(|(slot, key)| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(2, 100 + slot as u64),
            value: Some(&seed_value),
        })
        .collect();
    table
        .insert_published(&seed_mutations, 64)
        .expect("seed batch publishes");
    let deadline = Instant::now() + WAIT;
    while completions.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the seed flush reaches its completion callback",
        );
        std::thread::yield_now();
    }
    park_promotion.store(true, Ordering::SeqCst);

    let lower_keys = [[0u8, 0, 0, 10], [0u8, 0, 0, 11]];
    let upper_keys = [[0u8, 0, 0, 12], [0u8, 0, 0, 13]];
    let cell = table.shape().ks(ks).cell_id(&lower_keys[0]);
    let (entered, resume) = table.pause_after_member(0);
    let lower = {
        let table = table.clone();
        let keys = lower_keys;
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"v");
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .enumerate()
                .map(|(slot, key)| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(4, 1000 + slot as u64),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("the lower batch pauses after staging");
    table.advance_applied(version(4));
    let upper_value = Bytes::from_static(b"v");
    let upper_mutations: Vec<PublishedMutation<'_>> = upper_keys
        .iter()
        .enumerate()
        .map(|(slot, key)| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(5, 2000 + slot as u64),
            value: Some(&upper_value),
        })
        .collect();
    table
        .insert_published(&upper_mutations, 64)
        .expect("the upper batch publishes");
    let deadline = Instant::now() + WAIT;
    while park_arrivals.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the promotion thread parks before the flusher callback",
        );
        std::thread::yield_now();
    }

    drop(completion_guard);
    let deadline = Instant::now() + WAIT;
    while table
        .large_table()
        .pending_flush_for_test(context, &cell)
        .is_some()
    {
        assert!(
            Instant::now() < deadline,
            "the flusher completes its callback",
        );
        std::thread::yield_now();
    }
    let gauge = context.pending_table_len.clone();
    assert_eq!(
        gauge.get(),
        lower_keys.len() as i64,
        "the flusher callback promotes the committed upper batch and leaves the lower pending",
    );
    let frontier = table
        .large_table()
        .last_processed_for_test(context, &cell)
        .expect("cell exists after the flusher callback");
    assert!(
        frontier <= version(4),
        "the flusher callback must not anchor the cell above the lower uncommitted v4: {frontier:?}",
    );
    assert_eq!(
        point_batch(&table, ks, &lower_keys[0]),
        None,
        "the lower uncommitted batch stays invisible"
    );
    assert_eq!(
        point_batch(&table, ks, &upper_keys[0]),
        Some(5),
        "the upper batch is visible after the flusher callback promotes it"
    );

    resume.send(()).expect("resume the lower batch");
    lower
        .join()
        .expect("the lower writer joins")
        .expect("the lower batch commits");
    for key in lower_keys.iter().chain(upper_keys.iter()) {
        assert!(
            table
                .get_value(ks, key, table.live_cut())
                .expect("lookup after lower commit")
                .is_some(),
            "both batches stay visible for key {key:?}",
        );
    }
    drop(park_guard);
}

#[test]
fn snapshot_clean_cell_advance_replays_a_staged_batch() {
    let (dir, table, _) = open(
        "hybrid-snapshot-clean-advance",
        single_cell_shape(),
        HybridIndexConfig::for_tests(),
    );
    let ks = single_ks(&table);
    let seed_key = [0u8, 0, 0, 9];
    let seed_value = Bytes::from_static(b"seed");
    table
        .insert_published(
            &[PublishedMutation {
                keyspace: ks,
                key: &seed_key,
                kind: RecordKind::Put,
                position: position(2, 100),
                value: Some(&seed_value),
            }],
            64,
        )
        .expect("seed publishes");
    table.advance_applied(version(3));
    let first = table
        .snapshot_for_relocation(version(3))
        .expect("seed snapshot flushes the cell clean");
    assert!(first.stored, "the seed snapshot stores a control region");
    let cell = table.shape().ks(ks).cell_id(&seed_key);
    let context = table.contexts().ks_context(ks);
    let before = table
        .large_table()
        .last_processed_for_test(context, &cell)
        .expect("the clean cell exists");
    assert!(
        before < version(4),
        "the clean cell frontier starts below the staged batch: {before:?}",
    );

    let lower_keys = [[0u8, 0, 0, 1], [0u8, 0, 0, 2]];
    let (entered, resume) = table.pause_after_member(0);
    let lower = {
        let table = table.clone();
        let keys = lower_keys;
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"staged");
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .enumerate()
                .map(|(slot, key)| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(4, 1000 + slot as u64),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("the lower batch pauses after staging");
    table.advance_applied(version(4));
    let stored = table
        .snapshot()
        .expect("snapshot stores while the clean cell advances");
    assert!(stored.stored, "the snapshot stores the advanced region");
    assert!(
        stored.cut <= version(4),
        "the stored cut cannot skip the staged v4 batch: {stored:?}",
    );
    let after = table
        .large_table()
        .last_processed_for_test(context, &cell)
        .expect("the clean cell exists");
    assert!(
        after >= version(4),
        "the clean cell frontier moved forward to the applied cut: {after:?}",
    );

    resume.send(()).expect("resume the lower batch");
    lower
        .join()
        .expect("the lower writer joins")
        .expect("the lower batch commits");
    drop(table);

    let reopened_cuts = CutSources::new(2);
    let reopened = HybridTable::open(
        dir.path(),
        single_cell_shape(),
        &HybridIndexConfig::for_tests(),
        reopened_cuts,
        Metrics::new(),
        &[0, 1],
    )
    .expect("reopen table");
    let replay_from = reopened.stored_cut();
    assert!(
        replay_from <= version(4),
        "recovery replay must include the staged v4 batch: {replay_from:?}",
    );
    let mut replay = ReplayBuffer::new(reopened.shape());
    if version(4) >= replay_from {
        for (slot, key) in lower_keys.iter().enumerate() {
            let cell = reopened.shape().ks(ks).cell_id(key);
            replay.insert(
                ks,
                cell,
                Bytes::copy_from_slice(key),
                position(4, 1000 + slot as u64),
            );
        }
    }
    reopened
        .large_table()
        .apply_replay_buffer_hybrid(replay, None, &*reopened);
    reopened.advance_applied(version(5));
    for (slot, key) in lower_keys.iter().enumerate() {
        let found = reopened
            .get(ks, key, version(5))
            .expect("reopened lookup")
            .map(|found| found.offset());
        assert_eq!(
            found,
            Some(super::member_offset(1000 + slot as u64)),
            "the staged batch {key:?} survives the crash",
        );
    }
}

#[test]
fn two_pending_batches_to_the_same_key_stay_in_version_order() {
    let (_dir, table, _cuts) = open(
        "hybrid-two-pending-same-key",
        single_cell_shape(),
        HybridIndexConfig::for_tests(),
    );
    let ks = single_ks(&table);
    let target = [0u8, 0, 0, 1];
    let companion_lower = [0u8, 0, 0, 2];
    let companion_upper = [0u8, 0, 0, 3];
    let value_lower = Bytes::from_static(b"lower");
    let value_upper = Bytes::from_static(b"upper");

    let (entered_lower, resume_lower) = table.pause_after_member(0);
    let lower = {
        let table = table.clone();
        std::thread::spawn(move || {
            let mutations = [
                PublishedMutation {
                    keyspace: ks,
                    key: &target,
                    kind: RecordKind::Put,
                    position: position(4, 100),
                    value: Some(&value_lower),
                },
                PublishedMutation {
                    keyspace: ks,
                    key: &companion_lower,
                    kind: RecordKind::Put,
                    position: position(4, 200),
                    value: Some(&value_lower),
                },
            ];
            table.insert_published(&mutations, 64)
        })
    };
    entered_lower
        .recv_timeout(WAIT)
        .expect("the lower batch pauses after staging");

    let (entered_upper, resume_upper) = table.pause_after_member(0);
    let upper = {
        let table = table.clone();
        std::thread::spawn(move || {
            let mutations = [
                PublishedMutation {
                    keyspace: ks,
                    key: &target,
                    kind: RecordKind::Put,
                    position: position(5, 300),
                    value: Some(&value_upper),
                },
                PublishedMutation {
                    keyspace: ks,
                    key: &companion_upper,
                    kind: RecordKind::Put,
                    position: position(5, 400),
                    value: Some(&value_upper),
                },
            ];
            table.insert_published(&mutations, 64)
        })
    };
    entered_upper
        .recv_timeout(WAIT)
        .expect("the upper batch pauses after staging");

    assert_eq!(point_batch(&table, ks, &target), None);
    resume_upper.send(()).expect("resume upper batch");
    upper
        .join()
        .expect("upper writer joins")
        .expect("upper batch commits");
    assert_eq!(
        point_batch(&table, ks, &target),
        Some(5),
        "the upper version is visible while the lower batch stays pending",
    );
    assert_eq!(point_batch(&table, ks, &companion_upper), Some(5));
    assert_eq!(point_batch(&table, ks, &companion_lower), None);
    resume_lower.send(()).expect("resume lower batch");
    lower
        .join()
        .expect("lower writer joins")
        .expect("lower batch commits");
    assert_eq!(
        point_batch(&table, ks, &target),
        Some(5),
        "the higher version wins when the lower batch commits after it",
    );
    assert_eq!(point_batch(&table, ks, &companion_lower), Some(4));
    assert_eq!(point_batch(&table, ks, &companion_upper), Some(5));
}

#[test]
fn range_drop_tree_cell_discards_committed_and_reverted_updates() {
    let shape = Arc::new(KeyShape::new_single(4, 1, KeyType::prefix_uniform(1, 0)));
    let config = HybridIndexConfig {
        num_pending_promotion_threads: 1,
        ..HybridIndexConfig::for_tests()
    };
    let (_dir, table, _cuts) = open("hybrid-tree-range-drop", shape, config);
    let ks = single_ks(&table);
    let gauge = table.contexts().ks_context(ks).pending_table_len.clone();
    let (latch, guard) = Latch::new();
    let arrivals = Arc::new(AtomicUsize::new(0));
    table.large_table().fp.0.write().fp_promote_dirty_pending =
        FailPoint::latch_counting(latch, arrivals.clone());

    let value = Bytes::from_static(b"v");
    let committed_keys = [[1u8, 0, 0, 1], [1u8, 0, 0, 2]];
    let committed: Vec<PublishedMutation<'_>> = committed_keys
        .iter()
        .map(|key| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(6, 100),
            value: Some(&value),
        })
        .collect();
    table
        .insert_published(&committed, 64)
        .expect("committed tree batch publishes");
    let deadline = Instant::now() + WAIT;
    while arrivals.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the promotion thread parks before the range drop",
        );
        std::thread::yield_now();
    }

    let reverted_keys = [[1u8, 0, 0, 3], [1u8, 0, 0, 4]];
    let reverted: Vec<PublishedMutation<'_>> = reverted_keys
        .iter()
        .map(|key| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(7, 200),
            value: Some(&value),
        })
        .collect();
    table.fail_insert_at_member(0);
    table
        .insert_published(&reverted, 64)
        .expect_err("the reverted batch fails before commit");
    assert_eq!(
        gauge.get(),
        (committed_keys.len() + reverted_keys.len()) as i64,
        "the tree cell holds committed and reverted pending updates",
    );
    let cell = table.shape().ks(ks).cell_id(&committed_keys[0]);
    table
        .drop_cells(ks, cell.clone(), cell, version(8))
        .expect("tree range drop clears the cell");
    assert_eq!(
        gauge.get(),
        0,
        "range drop discards committed and reverted pending updates and updates the gauge",
    );
    drop(guard);
    for key in committed_keys.iter().chain(reverted_keys.iter()) {
        assert_eq!(
            point_batch(&table, ks, key),
            None,
            "a dropped tree cell exposes no key {key:?}",
        );
    }
}
