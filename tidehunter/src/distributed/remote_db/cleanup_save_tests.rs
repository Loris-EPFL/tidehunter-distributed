//! What a cleanup step writes: each cell's re-points during the copy, and at
//! its end native's threshold rule plus what the scan cut needs.

use super::*;

#[path = "cleanup_pacing_tests.rs"]
mod cleanup_pacing_tests;
#[path = "cleanup_sweep_tests.rs"]
mod cleanup_sweep_tests;

/// The one key of "s" that stops a pass once its other records no longer do.
const LAST_STOP: u64 = 3;

/// [`many_cell_shape_stopping`] at every record of "s".
fn many_cell_shape() -> KeyShape {
    many_cell_shape_stopping(Arc::new(AtomicBool::new(true)))
}

/// `shape` with sixteen cells in keyspace "a". "s" stops a pass at each of its
/// records while `every` is set; with it clear a pass keeps them and stops at
/// [`LAST_STOP`].
fn many_cell_shape_stopping(every: Arc<AtomicBool>) -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config("a", 8, 4, KeyType::uniform(4), KeySpaceConfig::new());
    // The stop marker's keyspace, as in `shape`.
    builder.add_key_space_config(
        "s",
        8,
        4,
        KeyType::uniform(4),
        KeySpaceConfig::new().with_relocation_filter(move |record: &[u8], _: &[u8]| {
            // Relaxed: set before the pass that reads it starts.
            if every.load(Ordering::Relaxed) || record == key(LAST_STOP) {
                Decision::StopRelocation
            } else {
                Decision::Keep
            }
        }),
    );
    builder.build()
}

/// The re-points of a cell are written during the copy, so none waits in memory
/// for the store that covers the stripe.
#[test]
fn a_pass_writes_its_re_points_before_the_covering_store() {
    writes_re_points_during_the_copy(shape());
}

/// An unloading-disabled cell is written under its row lock, as native writes
/// it, and serves the moved values from memory afterwards.
#[test]
fn a_pass_writes_the_re_points_of_an_unloading_disabled_cell() {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config(
        "a",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().disable_unload(),
    );
    builder.add_key_space_config(
        "s",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_relocation_filter(|_: &[u8], _: &[u8]| Decision::StopRelocation),
    );
    writes_re_points_during_the_copy(builder.build());
}

fn writes_re_points_during_the_copy(shape: KeyShape) {
    let mut fixture = fixture_with_batch_bytes(shape, 128 * KIB as usize);
    let db = open(&fixture);
    let ks = fill(&db);
    let core = db.remote_for_test().write_core();
    let (parked, resume) = core.table.pause_next_pass();
    let report = std::thread::scope(|scope| {
        let resume = resume;
        let relocation = scope.spawn(|| pass(&db));
        parked
            .recv_timeout(WAIT)
            .expect("the covering store chose its head");
        assert!(
            !core.table.large_table().has_unflushed_repoint(),
            "a re-point is only in memory when the store starts"
        );
        resume.send(()).expect("resume the store");
        relocation.join().expect("relocation thread")
    });
    assert!(
        report.copied_survivors > 0 && report.stored_target.is_some(),
        "premise: the pass moved values and stored them: {report:?}"
    );
    let epoch = serving_epoch(&db);
    let assert_survivors = |db: &Db, when: &str| {
        for sequence in 0..SURVIVORS {
            let value = db.get(ks, &key(sequence)).expect("read");
            assert_eq!(
                value.as_deref(),
                Some(fill_value(sequence).as_slice()),
                "survivor {sequence} {when}"
            );
        }
    };
    assert_survivors(&db, "after the pass");
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 0, close(db));
    assert_survivors(&db, "after a power cut");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The covering store takes native's threshold rule: a dirty cell that is
/// young, past the scan cut and without a re-point stays dirty, and recovery
/// replays it.
#[test]
fn a_relocation_store_leaves_a_young_cell_past_the_scan_cut_dirty() {
    let mut fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    write_durable(&db, "a", 0..2);
    write_durable(&db, "s", 0..1);
    db.remote_for_test()
        .force_rebuild_index()
        .expect("flush every cell");
    let core = db.remote_for_test().write_core();
    let q = core.table.last_processed();
    let new = repoint_key_0(&db);
    write_durable(&db, "s", 1..2);
    let flushes = |name| {
        core.table
            .metrics()
            .snapshot_force_unload
            .with_label_values(&[name])
            .get()
    };
    let (repointed, young) = (flushes("a"), flushes("s"));
    let stored = core
        .snapshot_table_for_relocation(q, &AtomicBool::new(false))
        .expect("relocation store");
    assert!(
        stored.stored && stored.cut >= q,
        "premise: a store a pass retires files on: {stored:?}, q {q:?}"
    );
    assert_eq!(
        flushes("a"),
        repointed + 1,
        "the re-pointed cell is written"
    );
    assert_eq!(flushes("s"), young, "the young cell past the cut is not");
    let epoch = serving_epoch(&db);
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 0, close(db));
    let reopened = indexed_first_keyspace(&db, 0);
    assert!(
        reopened.same_physical(&new),
        "the stored index lost the re-point: {reopened:?}, new {new:?}"
    );
    let value = db.get(db.ks("s"), &key(1)).expect("read");
    assert_eq!(
        value.as_deref(),
        Some(fill_value(1).as_slice()),
        "the write the store left in memory"
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A periodic store under a held checkpoint ends its cut below the copies of a
/// pass that was cancelled before its covering store. The blob it stores names
/// them, so it waits for their sync, which only the relocation floor asks for.
///
/// Negative control: leave the floor out of `named_through` and the store goes
/// on beside the owner's parked sync.
#[test]
fn a_periodic_store_under_a_held_checkpoint_waits_for_the_copies_it_names() {
    let mut fixture = fixture_with_owners(1, shape(), 128 * KIB as usize, 256 * KIB as usize);
    fixture.config.index.snapshot_unload_threshold = 0;
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    put_on(&db, 0, KEPT_KEY, 0x01);
    for sequence in 0..200 {
        put_on(&db, 0, PAD_BASE + sequence % 20, 1);
    }
    stop_marker(&db);
    flush_durable(&db);
    flush_index(&db);
    // Above the stored region, with a checkpoint on it: the periodic store
    // advances to the checkpoint and no further.
    put_on(&db, 0, CUT_KEY, 0xa1);
    flush_durable(&db);
    {
        let core = db.remote_for_test().write_core();
        let latch = core.table.pin_cut(core.table.last_processed());
        // From here the owner syncs nothing until released.
        let log = fixture.nodes[0].log_for_test(epoch);
        let synced = await_owner_synced(&log);
        let (parked, release) = log.pause_persist_covering(synced.saturating_add(1));
        drop(log);
        let (entered, copying) = std::sync::mpsc::sync_channel(1);
        let (go, resume) = std::sync::mpsc::sync_channel(1);
        core.test_hooks.lock().relocation_copy_pause = Some((entered, resume));
        let cancel = AtomicBool::new(false);
        let before = indexed_first_keyspace(&db, KEPT_KEY);
        std::thread::scope(|scope| {
            let go = go;
            let pass = scope.spawn(|| db.remote_for_test().relocation_pass(false, &cancel));
            copying.recv_timeout(WAIT).expect("the pass copies");
            // Relaxed: a hint the pass reads before its next cell.
            cancel.store(true, Ordering::Relaxed);
            go.send(()).expect("resume the pass");
            let ended = pass.join().expect("relocation thread");
            assert!(ended.is_err(), "the pass stored: {ended:?}");
        });
        let moved = indexed_first_keyspace(&db, KEPT_KEY);
        assert!(!moved.same_physical(&before), "premise: re-pointed");
        std::thread::scope(|scope| {
            let release = release;
            let (done, stored) = std::sync::mpsc::sync_channel(1);
            scope.spawn(move || done.send(core.flush_index()));
            let early = stored.recv_timeout(Duration::from_secs(2));
            assert!(
                early.is_err(),
                "the store named copies before their sync: {early:?}"
            );
            parked.recv_timeout(WAIT).expect("the store's wait syncs");
            release.send(()).expect("release the owner");
            let snapshot = stored
                .recv_timeout(WAIT)
                .expect("the store ends")
                .expect("periodic store");
            assert!(snapshot.stored, "premise: it stored: {snapshot:?}");
        });
        drop(latch);
    }
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 0, close(db));
    assert_eq!(value_of(&db, KEPT_KEY), Some(vec![0x01; VALUE]));
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A cell's flush during the copy writes its blob before the cell names it, so
/// a store that runs meanwhile waits before it collects index files.
#[test]
fn a_store_waits_for_a_re_point_flush_in_flight() {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    write_durable(&db, "a", 0..2);
    db.remote_for_test()
        .force_rebuild_index()
        .expect("flush every cell");
    let core = db.remote_for_test().write_core();
    repoint_key_0(&db);
    let cell = core.table.shape().ks(db.ks("a")).cell_id(&key(0));
    let (entered, parked) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel::<()>(1);
    let resume = parking_lot::Mutex::new(Some(resume));
    core.table
        .large_table()
        .fp
        .0
        .write()
        .fp_relocation_flush_before_completion = crate::failpoints::FailPoint::from_fn(move || {
        if let Some(resume) = resume.lock().take() {
            entered.send(()).expect("the test waits for the flush");
            let _ = resume.recv_timeout(WAIT);
        }
    });
    std::thread::scope(|scope| {
        let release = release;
        let flush = scope.spawn(|| core.table.flush_repointed_cell(db.ks("a"), &cell));
        parked.recv_timeout(WAIT).expect("the cell flushes");
        let (done, store) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || done.send(core.flush_index()));
        assert!(
            store.recv_timeout(Duration::from_millis(500)).is_err(),
            "the store went on beside a re-point flush"
        );
        release.send(()).expect("resume the flush");
        flush.join().expect("flush thread").expect("cell flush");
        store
            .recv_timeout(WAIT)
            .expect("the store ends after the flush")
            .expect("store");
    });
    assert!(
        !core.table.large_table().has_unflushed_repoint(),
        "the flush wrote the re-point"
    );
    db.wait_for_background_threads_to_finish().unwrap();
}
