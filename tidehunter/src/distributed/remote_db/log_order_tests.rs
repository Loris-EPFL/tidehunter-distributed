//! Cleanup copies in log order: groups written together stay neighbours, and
//! no index entry below a target is left behind when its file is retired.

use super::*;
use crate::distributed::codec::Mutation;
use crate::distributed::hybrid::read::MAX_PAGE_RECORDS;
use std::collections::BTreeMap;

const GROUPS: u64 = 16;
const MEMBERS: u64 = 4;
/// Padding records per owner and round: more than one WAL file.
const PAD_ROUND: u64 = 130;

/// Member `member` of `group`: in key order the groups interleave.
fn grouped(group: u64, member: u64) -> u64 {
    member * 100 + group
}

fn padding(owner: u32, at: u64) -> u64 {
    PAD_BASE + u64::from(owner) * 1000 + at
}

/// Writes one group as one batch on `owner`.
fn put_group(db: &Db, owner: u32, group: u64, value: u64) {
    let mutations: Vec<_> = (0..MEMBERS)
        .map(|member| Mutation::Put {
            keyspace: db.ks("a"),
            key: key(grouped(group, member)).into(),
            value: fill_value(value + member).into(),
        })
        .collect();
    on_owner(owner, || db.remote_for_test().write_batch(mutations)).expect("write a group");
}

/// The groups, spread over `owners`, then per owner a file of dead records and
/// their live versions, and the Stop.
fn fill_groups(db: &Arc<Db>, owners: u32) -> KeySpace {
    for group in 0..GROUPS {
        put_group(db, group as u32 % owners, group, group);
    }
    for _round in 0..2 {
        for owner in 0..owners {
            for at in 0..PAD_ROUND {
                put_on(db, owner, padding(owner, at), 7);
            }
        }
    }
    stop_marker(db);
    flush_durable(db);
    db.ks("a")
}

fn group_addresses(db: &Db, ks: KeySpace, group: u64) -> Vec<PhysicalValueAddress> {
    let mut members: Vec<_> = (0..MEMBERS)
        .map(|member| indexed_address(db, ks, &key(grouped(group, member))))
        .collect();
    members.sort_by_key(|at| (at.partition, at.segment_generation, at.offset));
    members
}

/// Groups whose records lie back to back in one owner stream.
fn whole_groups(db: &Db, ks: KeySpace) -> u64 {
    (0..GROUPS)
        .filter(|&group| {
            group_addresses(db, ks, group).windows(2).all(|pair| {
                pair[0].partition == pair[1].partition
                    && pair[0].segment_generation == pair[1].segment_generation
                    && pair[0].offset + u64::from(pair[0].len) == pair[1].offset
            })
        })
        .count() as u64
}

fn assert_values(db: &Db, ks: KeySpace, expected: &BTreeMap<u64, Option<u64>>, context: &str) {
    for (&sequence, value) in expected {
        let read = db.get(ks, &key(sequence)).expect("read");
        assert_eq!(
            read.as_deref(),
            value.map(fill_value).as_deref(),
            "{context}: key {sequence}"
        );
    }
}

fn grouped_values() -> BTreeMap<u64, Option<u64>> {
    (0..GROUPS)
        .flat_map(|group| {
            (0..MEMBERS).map(move |member| (grouped(group, member), Some(group + member)))
        })
        .collect()
}

fn unmet(db: &Db) -> u64 {
    db.remote_for_test()
        .write_core()
        .table
        .relocation_counters()
        .unmet_survivors
        .get()
}

fn key_order_stripes(db: &Db) -> u64 {
    db.remote_for_test()
        .write_core()
        .table
        .relocation_counters()
        .key_order_stripes
        .get()
}

fn list_limit(db: &Db, limit: usize) {
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .relocation_list_limit = Some(limit);
}

/// A pass copies in log order, so a written group lies back to back on one
/// owner again. A stripe with more survivors than the list holds is copied in
/// key order, which spreads the groups: what every stripe did before.
#[test]
fn groups_written_together_stay_neighbours_up_to_the_list_bound() {
    let run = |limit: Option<usize>| {
        let fixture = fixture_with_owners(2, shape(), 128 * KIB as usize, 256 * KIB as usize);
        let db = open(&fixture);
        let ks = fill_groups(&db, 2);
        assert_eq!(whole_groups(&db, ks), GROUPS, "premise: written together");
        let before: Vec<_> = (0..GROUPS).map(|g| group_addresses(&db, ks, g)).collect();
        if let Some(limit) = limit {
            list_limit(&db, limit);
        }
        let report = pass(&db);
        assert!(
            report.stored_target.is_some() && report.rejected_survivors == 0,
            "{report:?}"
        );
        for (group, before) in before.iter().enumerate() {
            let after = group_addresses(&db, ks, group as u64);
            assert!(
                after.iter().all(|at| !before.contains(at)),
                "group {group} moved, list limit {limit:?}"
            );
        }
        assert_eq!(unmet(&db), 0, "list limit {limit:?}");
        assert_values(&db, ks, &grouped_values(), "after the pass");
        let whole = whole_groups(&db, ks);
        let fallbacks = key_order_stripes(&db);
        db.wait_for_background_threads_to_finish().unwrap();
        (whole, report.copied_survivors as usize, fallbacks)
    };
    let (whole, survivors, fallbacks) = run(None);
    assert_eq!((whole, fallbacks), (GROUPS, 0));
    let (whole, _, fallbacks) = run(Some(survivors));
    assert_eq!((whole, fallbacks), (GROUPS, 0), "a list that just fits");
    let (split, copied, fallbacks) = run(Some(survivors - 1));
    assert!(split < GROUPS / 2, "{split} groups whole in key order");
    assert_eq!(copied, survivors, "key order copies the same survivors");
    assert_eq!(fallbacks, 1, "the fallback is counted");
}

/// [`shape`] whose filtered keyspace stops the scan at the marker keys from
/// `newest` on.
fn shape_stopping_at(newest: &Arc<AtomicU64>) -> KeyShape {
    let newest = Arc::clone(newest);
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config("a", 8, 1, KeyType::uniform(1), KeySpaceConfig::new());
    builder.add_key_space_config(
        "s",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_relocation_filter(move |marker: &[u8], _: &[u8]| {
            // Relaxed: stored before the pass that reads it started.
            let newest = key(newest.load(Ordering::Relaxed));
            if marker >= newest.as_slice() {
                Decision::StopRelocation
            } else {
                Decision::Keep
            }
        }),
    );
    builder.build()
}

/// A copy chunk is written once it holds 4 MiB, also when the configured
/// relocation batch and the admission budget allow far more: it is held in
/// memory and written at once.
#[test]
fn a_copy_chunk_stays_within_its_bound() {
    const RECORDS: u64 = 1600;
    let mut fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    fixture.config.max_pending_bytes = 64 * 1024 * 1024;
    fixture.config.index.relocation_batch_max_bytes = Some(64 * 1024 * 1024);
    let db = open(&fixture);
    for sequence in 0..RECORDS {
        put_on(&db, 0, sequence, 3);
    }
    for _ in 0..2 {
        for at in 0..PAD_ROUND {
            put_on(&db, 0, padding(0, at), 7);
        }
    }
    stop_marker(&db);
    flush_durable(&db);
    let report = pass(&db);
    // Over 10 MiB, but for what the last, partial file holds.
    assert!(report.copied_survivors > RECORDS * 4 / 5, "{report:?}");
    let largest = db
        .remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .relocation_largest_chunk;
    // The bound and the page that crossed it.
    let bound = (4 << 20) + MAX_PAGE_RECORDS * VALUE;
    assert!(largest <= bound, "a chunk of {largest} bytes");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Parks a pass after its first copies and before any re-point, runs `during`,
/// then lets it go on. Returns what the pass answered.
fn pass_parked_after_a_copy(
    db: &Arc<Db>,
    cancel: &AtomicBool,
    during: impl FnOnce(),
) -> Result<RelocationReport, LocalDbError> {
    let (copied, seen) = std::sync::mpsc::sync_channel(1);
    let (resume, parked) = std::sync::mpsc::sync_channel(1);
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .relocation_copy_pause = Some((copied, parked));
    std::thread::scope(|scope| {
        let resume = resume;
        let pass = scope.spawn(|| db.remote_for_test().relocation_pass(false, cancel));
        seen.recv_timeout(WAIT).expect("the pass parks");
        during();
        resume.send(()).expect("resume the pass");
        pass.join().expect("pass thread")
    })
}

/// Overwrites and deletes between a copy and its re-point win, before and after
/// a reopen.
#[test]
fn writes_during_the_copy_are_not_replaced() {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    let ks = fill_groups(&db, 1);
    let epoch = serving_epoch(&db);
    let mut expected = grouped_values();
    let report = pass_parked_after_a_copy(&db, &AtomicBool::new(false), || {
        for group in [0, GROUPS - 1] {
            put_group(&db, 0, group, 500 + group);
            for member in 0..MEMBERS {
                expected.insert(grouped(group, member), Some(500 + group + member));
            }
        }
        let mut batch = db.write_batch();
        batch.delete(ks, key(grouped(1, 0)));
        batch.commit().expect("delete");
        expected.insert(grouped(1, 0), None);
    })
    .expect("pass");
    assert!(report.stored_target.is_some(), "{report:?}");
    assert_eq!(unmet(&db), 0);
    assert!(!owner_wal_exists(&fixture, 0, epoch, 0), "{report:?}");
    assert_values(&db, ks, &expected, "after the pass");
    close(db)();
    let db = open(&fixture);
    assert_values(&db, db.ks("a"), &expected, "after a reopen");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The listed version of a key is superseded twice during the copy and so
/// dropped from memory. The older version on disk, which nothing reads, must
/// not count as unlisted.
#[test]
fn a_listed_version_dropped_during_the_copy_blocks_nothing() {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    for group in 0..GROUPS {
        put_group(&db, 0, group, 100 + group);
    }
    db.remote_for_test()
        .force_rebuild_index()
        .expect("flush the first versions");
    let ks = fill_groups(&db, 1);
    let epoch = serving_epoch(&db);
    let mut expected = grouped_values();
    let report = pass_parked_after_a_copy(&db, &AtomicBool::new(false), || {
        for round in [500, 600] {
            for group in 0..GROUPS {
                put_group(&db, 0, group, round + group);
                for member in 0..MEMBERS {
                    expected.insert(grouped(group, member), Some(round + group + member));
                }
            }
        }
    })
    .expect("pass");
    assert_eq!(unmet(&db), 0, "{report:?}");
    assert!(report.stored_target.is_some(), "{report:?}");
    assert!(!owner_wal_exists(&fixture, 0, epoch, 0), "{report:?}");
    assert_values(&db, ks, &expected, "after the pass");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Callers overwrite the listed keys all the time, over several stripes and
/// passes, with older versions in the saved index: nothing counts as unlisted
/// and every pass retires files.
#[test]
fn steady_overwrites_over_several_stripes_block_nothing() {
    let newest = Arc::new(AtomicU64::new(0));
    let mut fixture = fixture_with_batch_bytes(shape_stopping_at(&newest), 128 * KIB as usize);
    fixture.config.index.relocation_stripe_bytes = FILE;
    let db = open(&fixture);
    let ks = db.ks("a");
    let mut last = 0;
    let mut target = 0;
    for round in 0..6 {
        db.remote_for_test()
            .force_rebuild_index()
            .expect("save the index");
        for _ in 0..3 {
            for at in 0..PAD_ROUND {
                put_on(&db, 0, padding(0, at), 7);
            }
        }
        // Relaxed: the pass starts after this.
        newest.store(round + 1, Ordering::Relaxed);
        let mut batch = db.write_batch();
        batch.write(db.ks("s"), key(round + 1), fill_value(round));
        batch.commit().expect("write the marker");
        flush_durable(&db);
        let done = AtomicBool::new(false);
        let report = std::thread::scope(|scope| {
            scope.spawn(|| {
                // Bounded, so that a slow pass does not fill the disk.
                for _ in 0..12 {
                    // Relaxed: it only ends the overwrites early.
                    if done.load(Ordering::Relaxed) {
                        break;
                    }
                    last += 1;
                    for group in 0..GROUPS {
                        put_group(&db, 0, group, last * 100 + group);
                    }
                }
            });
            let report = pass(&db);
            done.store(true, Ordering::Relaxed);
            report
        });
        assert!(report.stored_target.is_some(), "round {round}: {report:?}");
        assert_eq!(unmet(&db), 0, "round {round}: {report:?}");
        let rounded = report.streams.last().expect("a stream").rounded_target;
        assert!(rounded > target, "round {round}: {report:?}");
        target = rounded;
    }
    let mut expected = grouped_values();
    for group in 0..GROUPS {
        for member in 0..MEMBERS {
            expected.insert(grouped(group, member), Some(last * 100 + group + member));
        }
    }
    let stripes = db
        .remote_for_test()
        .write_core()
        .table
        .metrics()
        .relocation_stripes
        .get();
    assert!(stripes >= 12, "{stripes} stripes over 6 passes");
    assert_values(&db, ks, &expected, "after the passes");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A held checkpoint keeps reading the values it saw after they moved in log
/// order and their old file went.
#[test]
fn a_held_checkpoint_reads_its_values_after_the_move() {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    let ks = fill_groups(&db, 1);
    let epoch = serving_epoch(&db);
    let checkpoint = db.checkpoint();
    for group in 0..GROUPS / 2 {
        put_group(&db, 0, group, 500 + group);
    }
    flush_durable(&db);
    let report = pass(&db);
    assert!(report.stored_target.is_some(), "{report:?}");
    assert_eq!(unmet(&db), 0);
    assert!(!owner_wal_exists(&fixture, 0, epoch, 0), "{report:?}");
    let held: BTreeMap<Vec<u8>, Vec<u8>> = checkpoint
        .iterator(ks)
        .map(|row| {
            let (key, value) = row.expect("checkpoint row");
            (key.to_vec(), value.to_vec())
        })
        .collect();
    for (sequence, value) in grouped_values() {
        assert_eq!(
            held.get(&key(sequence)),
            value.map(fill_value).as_ref(),
            "checkpoint of key {sequence}"
        );
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// An entry the walk did not list keeps its stream's start: nothing of the
/// stream is retired, also after a crash there, and a later pass takes it.
#[test]
fn an_unlisted_entry_blocks_retirement() {
    let mut fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    let ks = fill_groups(&db, 1);
    let epoch = serving_epoch(&db);
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .relocation_forget_survivor = true;
    let report = pass(&db);
    assert_eq!(unmet(&db), 1, "{report:?}");
    assert!(owner_wal_exists(&fixture, 0, epoch, 0), "{report:?}");
    assert_values(&db, ks, &grouped_values(), "after the blocked pass");
    let (db, _) = crash(&mut fixture, epoch, None, close(db));
    assert_values(&db, db.ks("a"), &grouped_values(), "after the crash");
    let report = pass(&db);
    assert!(report.stored_target.is_some(), "{report:?}");
    assert_eq!(unmet(&db), 0, "{report:?}");
    assert!(!owner_wal_exists(&fixture, 0, epoch, 0), "{report:?}");
    assert_values(&db, db.ks("a"), &grouped_values(), "after the next pass");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// How a pass is stopped after its first copies.
#[derive(Clone, Copy, Debug)]
enum Stopped {
    /// No owner takes the next copy.
    Refused,
    Cancelled,
    /// Cancelled with no time left for the re-points.
    CancelledAtOnce,
}

/// Every way out of the copy re-points what was copied, without retiring
/// anything, so the next pass does not copy it again.
#[test]
fn a_stopped_copy_is_not_made_twice() {
    for stopped in [
        Stopped::Refused,
        Stopped::Cancelled,
        Stopped::CancelledAtOnce,
    ] {
        let mut fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
        fixture.config.index.relocation_batch_max_bytes = Some(MEMBERS as usize * 2 * VALUE);
        let db = open(&fixture);
        let ks = fill_groups(&db, 1);
        let epoch = serving_epoch(&db);
        let keys: Vec<u64> = grouped_values()
            .into_keys()
            .chain((0..PAD_ROUND).map(|at| padding(0, at)))
            .collect();
        let addresses = |db: &Db| -> Vec<_> {
            keys.iter()
                .map(|&sequence| indexed_address(db, db.ks("a"), &key(sequence)))
                .collect()
        };
        let before = addresses(&db);
        let cancel = AtomicBool::new(false);
        let core = db.remote_for_test().write_core();
        let error = pass_parked_after_a_copy(&db, &cancel, || match stopped {
            Stopped::Refused => core.room.set_limits_for_test(1, u64::MAX / 8, 0),
            Stopped::Cancelled => cancel.store(true, Ordering::Relaxed),
            Stopped::CancelledAtOnce => {
                core.test_hooks.lock().stop_timeout = Some(Duration::ZERO);
                cancel.store(true, Ordering::Relaxed);
            }
        })
        .expect_err("a stopped pass");
        core.room.set_limits_for_test(u64::MAX / 8, u64::MAX / 8, 0);
        core.test_hooks.lock().stop_timeout = None;
        let first = addresses(&db);
        let moved = before.iter().zip(&first).filter(|(a, b)| a != b).count();
        match stopped {
            Stopped::CancelledAtOnce => assert_eq!(moved, 0, "{error}"),
            _ => assert!(moved > 0, "{stopped:?}: {error}"),
        }
        assert!(owner_wal_exists(&fixture, 0, epoch, 0), "{stopped:?}");
        assert_values(&db, ks, &grouped_values(), "after the stopped pass");
        let report = pass(&db);
        let all = before
            .iter()
            .zip(addresses(&db))
            .filter(|(a, b)| **a != *b)
            .count();
        assert_eq!(
            report.copied_survivors as usize,
            all - moved,
            "{stopped:?}: {report:?}"
        );
        assert_eq!(unmet(&db), 0, "{stopped:?}");
        assert!(!owner_wal_exists(&fixture, 0, epoch, 0), "{stopped:?}");
        assert_values(&db, ks, &grouped_values(), "after the next pass");
        db.wait_for_background_threads_to_finish().unwrap();
    }
}

/// Deletes and overwrites leave entries with nothing to copy and dead records;
/// pass after pass, the start still advances.
#[test]
fn the_start_advances_pass_after_pass_over_deletes() {
    // The scan stops at the newest marker only, so that each round's pass
    // reaches the data of that round.
    let newest = Arc::new(AtomicU64::new(0));
    let fixture = fixture_with_batch_bytes(shape_stopping_at(&newest), 128 * KIB as usize);
    let db = open(&fixture);
    let ks = db.ks("a");
    let mut target = 0;
    for round in 0..4 {
        for group in 0..GROUPS {
            put_group(&db, 0, group, group);
        }
        let mut batch = db.write_batch();
        batch.delete(ks, key(grouped(round, 0)));
        batch.delete(ks, key(grouped(round + 4, 1)));
        batch.commit().expect("delete");
        for _ in 0..2 {
            for at in 0..PAD_ROUND {
                put_on(&db, 0, padding(0, at), 7);
            }
        }
        // Relaxed: the pass starts after this.
        newest.store(round + 1, Ordering::Relaxed);
        let mut batch = db.write_batch();
        batch.write(db.ks("s"), key(round + 1), fill_value(round));
        batch.commit().expect("write the marker");
        flush_durable(&db);
        let report = pass(&db);
        assert!(report.stored_target.is_some(), "round {round}: {report:?}");
        assert_eq!(report.rejected_survivors, 0, "round {round}: {report:?}");
        assert_eq!(unmet(&db), 0, "round {round}: {report:?}");
        let rounded = report.streams.last().expect("a stream").rounded_target;
        assert!(rounded > target, "round {round}: {report:?}");
        target = rounded;
        let mut expected = grouped_values();
        expected.insert(grouped(round, 0), None);
        expected.insert(grouped(round + 4, 1), None);
        assert_values(&db, ks, &expected, "after the pass");
    }
    db.wait_for_background_threads_to_finish().unwrap();
}
