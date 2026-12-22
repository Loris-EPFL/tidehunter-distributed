//! Bounded WAL replay: the spill path, its memory bound, and its crash
//! behaviour.
//!
//! Replay buffers every record it reads and applies the buffer in bulk, so an
//! unbounded buffer holds the whole replayed log. These tests use a keyspace
//! whose `max_dirty_keys` (and therefore replay's budget) is tiny, so a reopen
//! spills many times, and compare it against a database whose budget covers
//! every record.

use super::super::*;
use super::db_tests::{read_all, tiny_budget_shape, unbounded_budget_shape};
use crate::config::Config;
use crate::metrics::Metrics;
use crate::wal_replay::hooks;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

fn config() -> Arc<Config> {
    let mut config = Config::small();
    // These tests exercise the opt-in bounded replay path.
    config.replay_buffer_max_entries = Some(usize::MAX);
    Arc::new(config)
}

/// Two generations of values per key, a delete every third key, and one
/// re-insert after its delete: overwrites and tombstones reach replay.
fn fill_plain(db: &Arc<Db>) {
    let ks = db.single_ks();
    for key in 0..KEYS {
        db.insert(ks, key.to_be_bytes().to_vec(), vec![1]).unwrap();
        db.insert(ks, key.to_be_bytes().to_vec(), vec![2]).unwrap();
        if key % 3 == 0 {
            db.remove(ks, key.to_be_bytes().to_vec()).unwrap();
        }
    }
    db.insert(ks, 1u32.to_be_bytes().to_vec(), vec![3]).unwrap();
}

/// [`fill_plain`] plus one committed batch at the tail, so a `BatchStart` group
/// reaches replay too.
fn fill(db: &Arc<Db>) {
    fill_plain(db);
    let ks = db.single_ks();
    let mut batch = db.write_batch();
    for key in 0..BATCH_KEYS {
        batch.write(ks, (KEYS + key).to_be_bytes().to_vec(), vec![9, key as u8]);
    }
    batch.commit().unwrap();
}

const KEYS: u32 = 120;
const BATCH_KEYS: u32 = 8;

/// Every buffered-entry count a spill reported, in order.
fn spill_log(hook: &Rc<RefCell<Vec<hooks::Spill>>>) -> Vec<hooks::Spill> {
    hook.borrow().clone()
}

#[test]
fn native_default_replay_spills_nothing_and_keeps_cells_loaded() {
    let dir = tempdir::TempDir::new("replay-native-default").unwrap();
    let shape = tiny_budget_shape();
    let db = Db::open(
        dir.path(),
        shape.clone(),
        Arc::new(Config::small()),
        Metrics::new(),
    )
    .unwrap();
    let ks = db.single_ks();
    // More dirty keys in one cell than its max_dirty_keys bound (2): the
    // automatic budget would spill if bounded replay were enabled.
    for key in 0u16..200u16 {
        db.insert(ks, vec![0, 0, (key >> 8) as u8, key as u8], vec![1; 8])
            .unwrap();
    }
    drop(db);

    let spills = Rc::new(RefCell::new(Vec::new()));
    let log = spills.clone();
    let hook = hooks::install(move |spill| log.borrow_mut().push(*spill));
    let db = Db::open(dir.path(), shape, Arc::new(Config::small()), Metrics::new()).unwrap();
    drop(hook);
    assert!(
        spill_log(&spills).is_empty(),
        "the native default must not spill during replay: {:?}",
        spill_log(&spills)
    );
    let mut entries = 0usize;
    db.large_table.each_entry(|entry| {
        entries += 1;
        assert!(
            entry.is_index_loaded(),
            "native replay must leave the replayed cell loaded"
        );
    });
    assert!(entries > 0, "replay must have created a cell");
}

#[test]
fn a_tiny_budget_reproduces_an_unbounded_replay() {
    let bounded_dir = tempdir::TempDir::new("replay-bounded").unwrap();
    let unbounded_dir = tempdir::TempDir::new("replay-unbounded").unwrap();
    let bounded_shape = tiny_budget_shape();
    let unbounded_shape = unbounded_budget_shape();

    for (dir, shape) in [
        (bounded_dir.path(), bounded_shape.clone()),
        (unbounded_dir.path(), unbounded_shape.clone()),
    ] {
        let db = Db::open(dir, shape, config(), Metrics::new()).unwrap();
        fill(&db);
    }

    let spills = Rc::new(RefCell::new(Vec::new()));
    let log = spills.clone();
    let hook = hooks::install(move |spill| log.borrow_mut().push(*spill));
    let bounded = Db::open(bounded_dir.path(), bounded_shape, config(), Metrics::new()).unwrap();
    drop(hook);
    let unbounded = Db::open(
        unbounded_dir.path(),
        unbounded_shape,
        config(),
        Metrics::new(),
    )
    .unwrap();

    assert!(
        !spill_log(&spills).is_empty(),
        "the bounded reopen must spill; its budget is {} entries",
        bounded.large_table.replay_buffer_budget()
    );
    let bounded_contents = read_all(&bounded);
    let unbounded_contents = read_all(&unbounded);
    assert_eq!(
        bounded_contents, unbounded_contents,
        "a spilled replay must reach the same contents as an unbounded one"
    );

    // Spot checks that the contents are the workload's, not two empty maps.
    let ks = bounded.single_ks();
    assert_eq!(
        bounded.get(ks, &0u32.to_be_bytes()).unwrap(),
        None,
        "key 0 was deleted and never re-inserted"
    );
    assert_eq!(
        bounded.get(ks, &1u32.to_be_bytes()).unwrap(),
        Some(vec![3].into()),
        "key 1 was re-inserted after its delete"
    );
    assert_eq!(
        bounded.get(ks, &2u32.to_be_bytes()).unwrap(),
        Some(vec![2].into()),
        "key 2 keeps its last write"
    );
    assert_eq!(
        bounded.get(ks, &(KEYS + 3).to_be_bytes()).unwrap(),
        Some(vec![9, 3].into()),
        "key 124 comes from the reopened batch"
    );

    // The first snapshot after replay must persist the spilled blobs, and the
    // database must still read back the same contents.
    for db in [&bounded, &unbounded] {
        db.wal_writer.wal_tracker_barrier();
        db.rebuild_control_region().unwrap();
    }
    drop(bounded);
    drop(unbounded);
    let bounded = Db::open(
        bounded_dir.path(),
        tiny_budget_shape(),
        config(),
        Metrics::new(),
    )
    .unwrap();
    let unbounded = Db::open(
        unbounded_dir.path(),
        unbounded_budget_shape(),
        config(),
        Metrics::new(),
    )
    .unwrap();
    assert_eq!(
        read_all(&bounded),
        bounded_contents,
        "the snapshot of a spilled replay must persist its contents"
    );
    assert_eq!(read_all(&unbounded), unbounded_contents);
}

#[test]
fn a_spill_never_buffers_more_than_its_budget() {
    let dir = tempdir::TempDir::new("replay-budget").unwrap();
    {
        let db = Db::open(dir.path(), tiny_budget_shape(), config(), Metrics::new()).unwrap();
        // No batch: a `BatchStart` group reaches the cells whole, so it may
        // overshoot the budget by its own size. This workload proves the
        // per-frame bound exactly.
        fill_plain(&db);
    }

    let spills = Rc::new(RefCell::new(Vec::new()));
    let log = spills.clone();
    let hook = hooks::install(move |spill| log.borrow_mut().push(*spill));
    let db = Db::open(dir.path(), tiny_budget_shape(), config(), Metrics::new()).unwrap();
    drop(hook);

    let logged = spill_log(&spills);
    assert!(
        !logged.is_empty(),
        "no spill happened, so the bound is untested"
    );
    assert_eq!(
        logged.iter().map(|spill| spill.ordinal).collect::<Vec<_>>(),
        (1..=logged.len()).collect::<Vec<_>>(),
        "spill ordinals count up from one"
    );
    for spill in &logged {
        assert!(
            spill.buffered <= spill.budget,
            "spill {} buffered {} entries, above its budget of {}",
            spill.ordinal,
            spill.buffered,
            spill.budget
        );
    }
    // No batch group spans a spill in this workload, so every record but the
    // ones still buffered at the end passed through a spill: the spills cover
    // the replay.
    let applied: usize = logged.iter().map(|spill| spill.buffered).sum();
    assert!(
        applied >= 2 * KEYS as usize,
        "the spills applied {applied} entries, too few for {KEYS} keys written twice"
    );
    assert_eq!(
        db.large_table.replay_buffer_budget(),
        2,
        "the tiny shape's budget is one cell of max_dirty_keys two"
    );
}

#[test]
fn a_crash_after_a_spill_reopens_to_the_same_state() {
    // No control region is ever stored, so a reopen replays the whole log, as
    // it does after a crash that landed between a spill and the next store.
    let expected_dir = tempdir::TempDir::new("replay-crash-reference").unwrap();
    let crash_dir = tempdir::TempDir::new("replay-crash").unwrap();

    for dir in [expected_dir.path(), crash_dir.path()] {
        let db = Db::open(dir, tiny_budget_shape(), config(), Metrics::new()).unwrap();
        fill(&db);
        db.wal_writer.wal_tracker_barrier();
    }
    let expected = {
        let db = Db::open(
            expected_dir.path(),
            tiny_budget_shape(),
            config(),
            Metrics::new(),
        )
        .unwrap();
        let contents = read_all(&db);
        assert!(
            !contents.is_empty(),
            "the reference replay read nothing, so the comparison is empty"
        );
        contents
    };

    let crashes = Rc::new(RefCell::new(Vec::new()));
    let log = crashes.clone();
    let hook = hooks::install(move |spill| {
        log.borrow_mut().push(spill.ordinal);
        if spill.ordinal == 2 {
            panic!("injected crash after spill {}", spill.ordinal);
        }
    });
    let crashed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Db::open(
            crash_dir.path(),
            tiny_budget_shape(),
            config(),
            Metrics::new(),
        )
        .expect("the open must not get past the injected crash")
    }));
    drop(hook);
    assert!(
        crashed.is_err(),
        "the injected crash did not fire; spills: {:?}",
        crashes.borrow()
    );

    // Two reopens from the surviving control region: the first replay spills
    // again and leaves the database dirty, the second replays the same log.
    for attempt in ["first", "second"] {
        let db = Db::open(
            crash_dir.path(),
            tiny_budget_shape(),
            config(),
            Metrics::new(),
        )
        .unwrap_or_else(|error| panic!("{attempt} reopen failed: {error:?}"));
        assert_eq!(
            read_all(&db),
            expected,
            "{attempt} reopen after a crash between a spill and the control region store"
        );
    }
}

/// Keys the torn batch writes: above every key [`fill`] writes.
const TORN_BASE: u32 = 1_000;

#[test]
fn an_incomplete_batch_at_the_tail_is_discarded_after_spills() {
    let dir = tempdir::TempDir::new("replay-torn-batch").unwrap();
    let reference = {
        let db = Db::open(dir.path(), tiny_budget_shape(), config(), Metrics::new()).unwrap();
        fill(&db);
        let reference = read_all(&db);

        // Three members, and the writer panics on the second frame it writes:
        // the WAL keeps the `BatchStart(3)` frame and none of the members, the
        // tail a crash during a batch write leaves.
        use crate::wal::WalFailPointsInner;
        db.wal_writer.fp.0.store(Arc::new(WalFailPointsInner {
            fp_multi_write_before_write_buf: crate::failpoints::FailPoint::panic_after_n_calls(2),
            ..WalFailPointsInner::default()
        }));
        let ks = db.single_ks();
        let mut batch = db.write_batch();
        for offset in 0..3u8 {
            batch.write(
                ks,
                (TORN_BASE + u32::from(offset)).to_be_bytes().to_vec(),
                vec![0xEE, offset],
            );
        }
        let torn = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| batch.commit()));
        assert!(
            torn.is_err(),
            "the batch write did not panic, so the WAL tail is not torn"
        );
        db.wait_for_background_threads_to_finish();
        reference
    };

    let spills = Rc::new(RefCell::new(Vec::new()));
    let log = spills.clone();
    let hook = hooks::install(move |spill| log.borrow_mut().push(*spill));
    let db = Db::open(dir.path(), tiny_budget_shape(), config(), Metrics::new()).unwrap();
    drop(hook);

    assert!(
        !spill_log(&spills).is_empty(),
        "no spill happened before the torn batch, so the case is untested"
    );
    assert_eq!(
        read_all(&db),
        reference,
        "spills must not change what the torn batch leaves behind"
    );
    let ks = db.single_ks();
    for offset in 0..3u8 {
        assert_eq!(
            db.get(ks, &(TORN_BASE + u32::from(offset)).to_be_bytes())
                .unwrap(),
            None,
            "the torn batch's member {offset} must not be indexed"
        );
    }
}

#[test]
fn a_spill_flushes_sharded_levels_and_reproduces_the_contents() {
    // Auto-sharding at 64 bytes: a promoted L1 splits into shards, so a later
    // spill's promote re-shards, which asks the loader for the tail position
    // the sharded-promote tombstone placeholder is built from. Replay answers
    // it from its frontier; an unbounded replay never reaches that call.
    let mut config = Config::small();
    config.replay_buffer_max_entries = Some(usize::MAX);
    config.with_index_auto_shard_threshold(64);
    let config = Arc::new(config);
    let dir = tempdir::TempDir::new("replay-sharded").unwrap();

    // No control region: the reopen replays the whole log, so it spills. A
    // stored region could start replay at the tail and skip every record.
    let expected = {
        let db = Db::open(
            dir.path(),
            tiny_budget_shape(),
            config.clone(),
            Metrics::new(),
        )
        .unwrap();
        let ks = db.single_ks();
        for key in 0..40u32 {
            db.insert(ks, key.to_be_bytes().to_vec(), vec![1]).unwrap();
            db.insert(ks, key.to_be_bytes().to_vec(), vec![2]).unwrap();
            if key % 4 == 0 {
                db.remove(ks, key.to_be_bytes().to_vec()).unwrap();
            }
        }
        let expected = read_all(&db);
        db.wal_writer.wal_tracker_barrier();
        expected
    };

    let spills = Rc::new(RefCell::new(Vec::new()));
    let log = spills.clone();
    let hook = hooks::install(move |spill| log.borrow_mut().push(*spill));
    let db = Db::open(
        dir.path(),
        tiny_budget_shape(),
        config.clone(),
        Metrics::new(),
    )
    .unwrap();
    drop(hook);

    assert!(
        !spill_log(&spills).is_empty(),
        "no spill happened, so no spill flushed a sharded level"
    );
    assert_eq!(
        read_all(&db),
        expected,
        "a spill that re-shards a cell must keep its contents"
    );

    // The first snapshot after the spill must persist the sharded state.
    db.wal_writer.wal_tracker_barrier();
    db.rebuild_control_region().unwrap();
    drop(db);
    let db = Db::open(dir.path(), tiny_budget_shape(), config, Metrics::new()).unwrap();
    assert_eq!(
        read_all(&db),
        expected,
        "the snapshot of a spilled sharded cell must persist its contents"
    );
}

/// Part two of [`a_crash_after_a_spill_from_a_stored_region_reopens_to_the_same_state`]:
/// overwrites and deletes keys part one wrote, and adds new ones. Never
/// snapshotted, so a reopen replays it from the stored control region.
fn fill_part_two(db: &Arc<Db>) {
    let ks = db.single_ks();
    for key in 0..60u32 {
        db.insert(ks, key.to_be_bytes().to_vec(), vec![7, key as u8])
            .unwrap();
        if key % 2 == 0 {
            db.remove(ks, key.to_be_bytes().to_vec()).unwrap();
        }
        db.insert(ks, (KEYS + key).to_be_bytes().to_vec(), vec![8, key as u8])
            .unwrap();
    }
}

#[test]
fn a_crash_after_a_spill_from_a_stored_region_reopens_to_the_same_state() {
    // The control region is stored between the two parts, so it names index
    // blobs and a nonzero replay start, and part two sits above it. A crash
    // after a spill must reopen from that region and reach the same contents.
    let expected_dir = tempdir::TempDir::new("replay-region-reference").unwrap();
    let crash_dir = tempdir::TempDir::new("replay-region-crash").unwrap();

    for dir in [expected_dir.path(), crash_dir.path()] {
        let db = Db::open(dir, tiny_budget_shape(), config(), Metrics::new()).unwrap();
        fill_plain(&db);
        // The forced store flushes every dirty cell, so the region names the
        // index blobs part one wrote. Its replay start is the minimum cell
        // frontier, which a flush conservatively cuts at the tracker frontier
        // and can therefore be 0; the tail after part two is what must be
        // above it.
        let replay_from = db.force_rebuild_control_region().unwrap();
        fill_part_two(&db);
        let tail = db.wal_writer.position();
        assert!(
            replay_from <= tail,
            "part two (tail {tail}) must sit at or above the stored replay start {replay_from}"
        );
    }
    let expected = {
        let db = Db::open(
            expected_dir.path(),
            tiny_budget_shape(),
            config(),
            Metrics::new(),
        )
        .unwrap();
        read_all(&db)
    };

    let crashes = Rc::new(RefCell::new(Vec::new()));
    let log = crashes.clone();
    let hook = hooks::install(move |spill| {
        log.borrow_mut().push(spill.ordinal);
        if spill.ordinal == 2 {
            panic!("injected crash after spill {}", spill.ordinal);
        }
    });
    let crashed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Db::open(
            crash_dir.path(),
            tiny_budget_shape(),
            config(),
            Metrics::new(),
        )
        .expect("the open must not get past the injected crash")
    }));
    drop(hook);
    assert!(
        crashed.is_err(),
        "the injected crash did not fire; spills: {:?}",
        crashes.borrow()
    );

    for attempt in ["first", "second"] {
        let db = Db::open(
            crash_dir.path(),
            tiny_budget_shape(),
            config(),
            Metrics::new(),
        )
        .unwrap_or_else(|error| panic!("{attempt} reopen failed: {error:?}"));
        assert_eq!(
            read_all(&db),
            expected,
            "{attempt} reopen from the stored region after a crash between a spill and the \
             next store"
        );
    }
}
