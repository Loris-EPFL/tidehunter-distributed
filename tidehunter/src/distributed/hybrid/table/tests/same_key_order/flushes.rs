//! Late writes against flushes and level promotion.

use super::*;

/// A flush that captured its cut before the older and newer writes arrived
/// completes over them: nothing that arrived is unmerged with what it wrote.
#[test]
fn writes_arriving_while_a_flush_runs_survive_it() {
    let mut fixture = Order::new(
        "hybrid-same-key-during-flush",
        Layout {
            keys: 4,
            mutexes: 1,
            value_cache: 0,
            reduced: false,
            unloaded_iterator: false,
            disable_unload: false,
        },
        small_config(),
    );
    fixture.put(1, 0);
    // Version 2 is held; the flush below captures the cut 2.
    fixture.put(3, 0);
    fixture.applied(2);
    let (latch, release) = Latch::new();
    let arrivals = Arc::new(AtomicUsize::new(0));
    fixture
        .table
        .large_table()
        .fp
        .0
        .write()
        .fp_flush_before_completion = FailPoint::latch_counting(latch, Arc::clone(&arrivals));
    std::thread::scope(|scope| {
        // Owned here so a failed assertion releases the flush.
        let release = release;
        let flush = scope.spawn(|| fixture.flush());
        wait_for_arrivals(&arrivals, 1);
        fixture.put(2, 0);
        fixture.delete(4, 1);
        fixture.put(5, 2);
        drop(release);
        flush.join().expect("flush");
    });
    assert_eq!(fixture.live(0), Some((3, 0)));
    assert_eq!(fixture.live(1), None);
    assert_eq!(fixture.live(2), Some((5, 0)));
    // The late write is still the value between itself and the newer one.
    fixture.applied(3);
    let (cut, latch) = fixture.table.pin_checkpoint();
    assert_eq!(cut, version(3));
    assert_eq!(fixture.position(0, cut).batch(), version(2));
    drop(latch);
    fixture.applied(6);
    fixture.flush();
    for reopened in [false, true] {
        if reopened {
            fixture.reopen();
        }
        assert_eq!(fixture.live(0), Some((3, 0)), "reopened {reopened}");
        assert_eq!(fixture.live(1), None, "reopened {reopened}");
        assert_eq!(fixture.live(2), Some((5, 0)), "reopened {reopened}");
    }
}

/// Flat promotion compacts a snapshot outside the row lock. A late older write
/// that lands meanwhile makes it discard the result, so the write is not lost.
#[test]
fn a_flat_promotion_racing_a_late_write_keeps_it() {
    for older_is_delete in [false, true] {
        let case = format!("older is delete {older_is_delete}");
        let mut fixture = Order::new(
            "hybrid-same-key-flat-race",
            Layout {
                keys: 4,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            small_config(),
        );
        fixture.put(1, 0);
        // Version 2 is held.
        fixture.put(3, 0);
        fixture.applied(2);
        let (latch, release) = Latch::new();
        let arrivals = Arc::new(AtomicUsize::new(0));
        fixture
            .table
            .large_table()
            .fp
            .0
            .write()
            .fp_promote_flat_before_write_back =
            FailPoint::latch_counting(latch, Arc::clone(&arrivals));
        std::thread::scope(|scope| {
            let release = release;
            let promote = scope.spawn(|| {
                fixture
                    .table
                    .large_table()
                    .promote_flat_job(&*fixture.table)
                    .expect("promotion job")
            });
            wait_for_arrivals(&arrivals, 1);
            fixture.publish(2, &[(0, older_is_delete)]);
            drop(release);
            promote.join().expect("promotion");
        });
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}");
        fixture.applied(3);
        let (cut, latch) = fixture.table.pin_checkpoint();
        assert_eq!(
            seen(&fixture.keys[0], fixture.get(0, cut)),
            (!older_is_delete).then_some((2, 0)),
            "{case}: between the two"
        );
        drop(latch);
        assert_eq!(
            fixture.table.metrics().promote_flat_arc_miss.get(),
            1,
            "{case}: the job did not race the write"
        );
        fixture.applied(4);
        fixture
            .table
            .large_table()
            .promote_flat_job(&*fixture.table)
            .expect("promotion job");
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}: promoted");
        fixture.flush();
        fixture.reopen();
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}: reopened");
    }
}

/// L0 promotes into L1, or into shards, around late writes: the older versions
/// sink first, the newer ones over them.
#[test]
fn level_promotion_keeps_the_newer_version_of_late_writes() {
    for shard_threshold in [None, Some(1600)] {
        let case = format!("shard threshold {shard_threshold:?}");
        let mut fixture = Order::new(
            "hybrid-same-key-levels",
            Layout {
                keys: 64,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            HybridIndexConfig {
                l0_max_entries: Some(8),
                index_auto_shard_threshold: shard_threshold,
                ..small_config()
            },
        );
        let baseline: Vec<_> = (0..64).map(|key| (key, false)).collect();
        fixture.publish(1, &baseline);
        fixture.applied(2);
        fixture.flush();
        // Version 2 (the lower half) is held; version 4 (every second key)
        // applies first.
        let older: Vec<_> = (0..32).map(|key| (key, key % 4 == 0)).collect();
        let newer: Vec<_> = (0..64).step_by(2).map(|key| (key, key % 8 == 2)).collect();
        fixture.publish(4, &newer);
        fixture.flush();
        fixture.publish(2, &older);
        let expected = |key: usize| {
            if key.is_multiple_of(2) {
                (key % 8 != 2).then_some((4, key as u32 / 2))
            } else if key < 32 {
                Some((2, key as u32))
            } else {
                Some((1, key as u32))
            }
        };
        let check = |fixture: &Order, stage: &str| {
            for key in 0..64 {
                assert_eq!(
                    fixture.live(key),
                    expected(key),
                    "{case}, {stage}: key {key}"
                );
            }
        };
        check(&fixture, "applied late");
        fixture.applied(3);
        // The older versions go down first, the newer stay in memory.
        fixture.flush();
        check(&fixture, "cut between");
        fixture.applied(5);
        fixture.flush();
        check(&fixture, "cut above");
        let levels = fixture.levels(0);
        if shard_threshold.is_some() {
            assert!(levels.is_sharded(), "{case}: {levels:?}");
        } else {
            assert!(levels.l1().is_some(), "{case}: {levels:?}");
        }
        fixture.reopen();
        check(&fixture, "reopened");
    }
}

/// An older batch that is committed but still in the pending table when a flush
/// captures its cut is applied before the cell is written, so it neither misses
/// the blob nor returns over a newer write afterwards.
#[test]
fn a_flush_applies_a_committed_older_batch_that_is_still_pending() {
    for first_cut in [3, 4] {
        let case = format!("first cut {first_cut}");
        let mut fixture = Order::new(
            "hybrid-same-key-pending-flush",
            Layout {
                keys: 4,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            small_config(),
        );
        let (latch, release) = Latch::new();
        fixture
            .table
            .large_table()
            .fp
            .0
            .write()
            .fp_promote_dirty_pending = FailPoint::latch(latch);
        fixture.put(3, 0);
        // Two members, so staged in the pending table; the promotion thread is
        // parked before it can apply them.
        fixture.publish(2, &[(0, false), (1, false)]);
        let pending = fixture
            .table
            .metrics()
            .pending_table_len
            .with_label_values(&["root"])
            .get();
        assert_eq!(pending, 2, "{case}: the batch is not pending");
        fixture.applied(first_cut);
        fixture.flush();
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}");
        assert_eq!(fixture.live(1), Some((2, 1)), "{case}");
        fixture.applied(4);
        fixture.flush();
        fixture.reopen();
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}: reopened");
        assert_eq!(fixture.live(1), Some((2, 1)), "{case}: reopened");
        drop(release);
    }
}

/// A flush parks before its completion, flat promotion moves what it is writing
/// out of the overlay, and then the late older write lands: the completion
/// removes only what it wrote, from both halves.
#[test]
fn a_late_write_survives_a_flush_completion_over_a_promoted_overlay() {
    for older_is_delete in [false, true] {
        let case = format!("older is delete {older_is_delete}");
        let mut fixture = Order::new(
            "hybrid-same-key-flush-promote",
            Layout {
                keys: 4,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            small_config(),
        );
        fixture.publish(1, &[(0, false), (1, false)]);
        // Version 2 is held; the flush below captures the cut 2.
        fixture.put(3, 0);
        fixture.applied(2);
        let (latch, release) = Latch::new();
        let arrivals = Arc::new(AtomicUsize::new(0));
        fixture
            .table
            .large_table()
            .fp
            .0
            .write()
            .fp_flush_before_completion = FailPoint::latch_counting(latch, Arc::clone(&arrivals));
        std::thread::scope(|scope| {
            // Owned here so a failed assertion releases the flush.
            let release = release;
            let flush = scope.spawn(|| fixture.flush());
            wait_for_arrivals(&arrivals, 1);
            fixture
                .table
                .large_table()
                .promote_flat_job(&*fixture.table)
                .expect("promotion job");
            fixture.publish(2, &[(0, older_is_delete), (1, older_is_delete)]);
            drop(release);
            flush.join().expect("flush");
        });
        let unmerged = fixture
            .table
            .metrics()
            .flush_update
            .with_label_values(&["unmerge"])
            .get();
        let older = (!older_is_delete).then_some((2, 1));
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}");
        assert_eq!(fixture.live(1), older, "{case}");
        assert_eq!(
            unmerged, 1,
            "{case}: the flush did not complete over a change"
        );
        fixture.applied(3);
        let (cut, latch) = fixture.table.pin_checkpoint();
        assert_eq!(
            seen(&fixture.keys[0], fixture.get(0, cut)),
            (!older_is_delete).then_some((2, 0)),
            "{case}: between the two"
        );
        drop(latch);
        fixture.applied(4);
        fixture.flush();
        fixture.reopen();
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}: reopened");
        assert_eq!(fixture.live(1), older, "{case}: reopened");
    }
}
