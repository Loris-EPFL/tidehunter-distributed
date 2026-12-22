//! An index save asks every owner to drain at once and does not wait for the
//! frames an owner has in flight: it needs only the reservations the worker
//! recorded when it submitted them.

use super::FramePacking;
use super::RemoteDatabase;
use super::pipeline_tests::Fixture;
use crate::distributed::codec::Mutation;
use crate::distributed::durability::DurableCutConfig;
use crate::distributed::tcp::HeldWrite;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use minibytes::Bytes;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const BOUND: Duration = Duration::from_secs(10);

fn two_owners() -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("save-drain").expect("scratch directory"),
        2,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            // A save flushes every dirty cell, so its cut covers every applied
            // write and its drain drops their reservations.
            config.index.snapshot_unload_threshold = 0;
            // One write command per frame, so a test can withhold one frame's
            // completion.
            config.frame_packing = Some(FramePacking::Off);
            // No lag poll during a test: only the flush makes the cut advance.
            config.durable_cut = DurableCutConfig {
                lag_ms: 60_000,
                ..DurableCutConfig::default()
            };
        },
        |_| {},
    )
}

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: Bytes::copy_from_slice(&key.to_be_bytes()),
        value: Bytes::copy_from_slice(&[value]),
    }
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<u8> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .expect("read")
        .map(|value| value[0])
}

fn write(db: &mut RemoteDatabase, fixture: &Fixture, owner: u32, key: u8) {
    db.write_batch(
        fixture.operation(owner, u64::from(key)),
        vec![put(u32::from(key), key)],
    )
    .expect("write");
}

/// The replay start the next region store would record for `partition`.
fn replay_from(db: &RemoteDatabase, partition: u32) -> u64 {
    db.core
        .table
        .stream_fronts()
        .iter()
        .find(|front| front.partition == partition)
        .expect("a front for every owner")
        .replay_from
}

fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + BOUND;
    while !ready() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        thread::yield_now();
    }
}

#[test]
fn a_save_does_not_wait_for_a_frame_in_flight_and_still_replays_it() {
    let fixture = two_owners();
    let mut db = fixture.open();
    write(&mut db, &fixture, 0, 1);
    write(&mut db, &fixture, 1, 2);
    db.core.flush_durable().expect("durable");

    // Owner 0's next frame reaches its WAL but its completion is withheld.
    let (_hold, reaped) = {
        let mut client = db.core.clients[0].client.lock();
        let hold = client.leased_test_hold(HeldWrite::Frame(0));
        (hold, client.leased_test_reaped_writes())
    };
    db.submit(fixture.operation(0, 3), vec![put(3, 3)])
        .expect("submit");
    wait_until("the held frame reaches owner 0", || {
        db.core.clients[0].client.lock().leased_test_reaped_writes() > reaped
    });

    let core = Arc::clone(&db.core);
    let (done_tx, done) = mpsc::channel();
    let saver = thread::spawn(move || {
        let _ = done_tx.send(core.snapshot_table());
    });
    let saved = done.recv_timeout(BOUND);
    let in_flight = db.core.clients[0].client.lock().leased_test_slots_len();
    // Release before asserting, so a failure cannot strand the save.
    db.core.clients[0].client.lock().leased_test_release_held();
    saver.join().expect("the save thread");
    let saved = saved
        .expect("the save must not wait for the held frame")
        .expect("save");
    assert!(
        saved.stored && saved.cut.sequence >= 2,
        "the save stored a region above the two published writes: {saved:?}",
    );
    assert_eq!(
        in_flight, 1,
        "the save returned while the held frame was still in flight",
    );

    wait_until("the released write is readable", || {
        value(&mut db, 3) == Some(3)
    });
    db.core.flush_durable().expect("durable");
    db.core.test_hooks.lock().skip_shutdown_checkpoint = true;
    db.shutdown().expect("crash-like shutdown");
    drop(db);
    let mut db = fixture.open();
    for key in [1u8, 2, 3] {
        assert_eq!(
            value(&mut db, u32::from(key)),
            Some(key),
            "key {key} is recovered from the stored region and the replay",
        );
    }
}

#[test]
fn a_save_asks_every_owner_at_once_and_waits_for_the_slow_one() {
    let fixture = two_owners();
    let mut db = fixture.open();
    write(&mut db, &fixture, 0, 1);
    write(&mut db, &fixture, 1, 2);
    db.core.flush_durable().expect("durable");
    let before = replay_from(&db, 1);

    // Owner 0's worker cannot answer while the test holds its connection.
    let connection = Arc::clone(&db.core.clients[0].client);
    let slow = connection.lock();
    let core = Arc::clone(&db.core);
    let (done_tx, done) = mpsc::channel();
    let saver = thread::spawn(move || {
        let _ = done_tx.send(core.snapshot_table());
    });
    let deadline = Instant::now() + BOUND;
    while replay_from(&db, 1) == before && Instant::now() < deadline {
        thread::yield_now();
    }
    let drained = replay_from(&db, 1) != before;
    let waiting = matches!(done.try_recv(), Err(mpsc::TryRecvError::Empty));
    if drained {
        write(&mut db, &fixture, 1, 3);
    }
    drop(slow);
    assert!(drained, "owner 1 drains while owner 0 has not answered");
    assert!(waiting, "the save waits for the slow owner");
    let saved = done
        .recv_timeout(BOUND)
        .expect("the save ends once the slow owner answers")
        .expect("save");
    assert!(
        saved.stored && saved.cut.sequence >= 2,
        "the save stored a region above the two published writes: {saved:?}",
    );
    saver.join().expect("the save thread");
    assert_eq!(value(&mut db, 3), Some(3), "the write during the save");
}
