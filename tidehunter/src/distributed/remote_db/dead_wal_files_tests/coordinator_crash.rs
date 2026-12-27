//! The coordinator dies while a running owner is inside a retirement, and the
//! next open meets the owner still busy with it.

use super::*;
use crate::distributed::storage::LivePausePoint;

/// `older`: the retirement runs in a sealed generation and parks while it
/// holds the log's persistence lock. Otherwise it runs in the serving one and
/// parks before its unlinks.
fn coordinator_killed_during_retirement(older: bool) {
    let mut fixture = Fixture::new();
    // The bound that ends the first coordinator's wait for its owner.
    fixture.config.timeout = Duration::from_secs(10);
    let mut db = fixture.open();
    let stream = db.epoch;
    churn(&db, 0, INITIAL_WRITES);
    let mut written = INITIAL_WRITES;
    if older {
        db.shutdown().unwrap();
        db = fixture.open();
    }
    let log = fixture.node().source_log_for_test(db.epoch, stream);
    let (entered, resume) = if older {
        log.pause_live(LivePausePoint::RetirementPersistenceLocked)
    } else {
        log.pause_before_unlink()
    };
    drop(log);
    let mut parked = false;
    for _ in 0..ROUNDS {
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        parked = thread::scope(|scope| {
            let pass = scope.spawn(|| retire(&db));
            let deadline = Instant::now() + Duration::from_secs(60);
            while !pass.is_finished() {
                if entered.recv_timeout(Duration::from_millis(10)).is_ok() {
                    let error = pass.join().unwrap().expect_err("a parked pass succeeded");
                    eprintln!("the killed coordinator saw: {error}");
                    return true;
                }
                assert!(Instant::now() < deadline, "the pass never finished");
            }
            pass.join().unwrap().unwrap();
            false
        });
        if parked {
            break;
        }
    }
    assert!(parked, "no retirement reached the pause");
    db.write_core().test_hooks.lock().skip_shutdown_checkpoint = true;
    drop(db);
    fixture.config.timeout = Duration::from_secs(60);
    // The owner is released while the next open waits for it: as soon as its
    // fence queues behind the retirement, or after a bound if the open waits
    // earlier.
    let node = Arc::clone(&fixture.owner.as_ref().unwrap().node);
    let release = thread::spawn(move || {
        let bound = Instant::now() + Duration::from_secs(3);
        while !node.queued_fence_for_test() && Instant::now() < bound {
            thread::sleep(Duration::from_millis(10));
        }
        resume.send(()).unwrap();
    });
    let db = fixture.open();
    release.join().unwrap();
    assert_eq!(logical_state(&db), model(written), "older {older}");
    db.shutdown().unwrap();
    let db = fixture.open();
    assert_eq!(logical_state(&db), model(written), "older {older}: again");
    // What the kill left half done is finished: file 0, the first victim, is
    // gone, with its whole generation or by a later pass.
    let directory = fixture.generation_directory(stream);
    let deadline = Instant::now() + Duration::from_secs(120);
    while directory.try_exists().unwrap() && fixture.wal_files(stream).contains(&0) {
        retire(&db).unwrap();
        assert!(Instant::now() < deadline, "file 0 was never retired");
    }
    assert!(
        fixture.node().status().unwrap().healthy,
        "older {older}: unhealthy"
    );
    let first_file = directory.join(format!("wal_{:016x}", 0));
    let held =
        crate::distributed::remote_db::retained_generation_tests::held_deleted_files(&first_file);
    assert!(held.is_empty(), "space not given back: {held:?}");
    assert_eq!(logical_state(&db), model(written), "older {older}: after");
    db.shutdown().unwrap();
}

#[test]
fn killed_during_serving_retirement() {
    coordinator_killed_during_retirement(false);
}

#[test]
fn killed_during_older_stream_retirement() {
    coordinator_killed_during_retirement(true);
}
