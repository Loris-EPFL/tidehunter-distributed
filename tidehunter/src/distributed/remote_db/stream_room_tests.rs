//! Writes stop going to an owner whose WAL stream has no room left.

use super::RemoteDatabase;
use super::copy_durable_pass_tests as relocation;
use super::pipeline_tests::Fixture;
use super::write_core::stream_room::{Full, StreamRoom};
use super::write_core::write::owner_pin::on_owner;
use crate::distributed::codec::Mutation;
use crate::distributed::nvmeof::MAX_UNRETIRED_FILES_PER_OWNER;
use crate::distributed::nvmeof::live_pool::ControllerResourceBudget;
use crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use minibytes::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;

const BYTE_LIMIT: u64 = 1 << 30;

fn put(key: u32) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: Bytes::copy_from_slice(&key.to_be_bytes()),
        value: Bytes::copy_from_slice(&key.to_be_bytes()),
    }
}

fn present(db: &mut RemoteDatabase, key: u32) -> bool {
    db.get(KeySpace(0), &key.to_be_bytes())
        .expect("read")
        .is_some()
}

#[test]
fn small_wal_files_do_not_make_an_empty_stream_full() {
    // A reserve of 1 GiB is 262,144 files of 4 KiB, far above the file cap.
    let room = StreamRoom::new(1, 4096, 1 << 30, u64::MAX);
    assert_eq!(room.full(0, 0, false), None);
    assert_eq!(
        room.full(0, 4096 * MAX_UNRETIRED_FILES_PER_OWNER, false),
        Some(Full::Files)
    );
}

#[test]
fn a_refusal_names_the_limit_that_was_hit() {
    let subsystem = FILES_PER_SUBSYSTEM * 4096;
    // A controller share above the file limit, as with a single owner.
    let room = StreamRoom::new(1, 4096, 0, 24 * subsystem);
    let hit = room
        .full(0, 4096 * MAX_UNRETIRED_FILES_PER_OWNER + 1, false)
        .expect("past the file limit");
    assert!(room.full_error(hit).contains("relocation frees files"));
    let room = StreamRoom::new(1, 4096, 0, 2 * subsystem);
    let hit = room
        .full(0, 2 * subsystem + 1, false)
        .expect("past the controller limit");
    assert!(room.full_error(hit).contains("RDMA controller limit"));
    // Under a small limit the reserve shrinks, but not below the 1 MiB that
    // admitted writes may still add.
    let room = StreamRoom::new(1, 4096, 4 << 20, 2 << 20);
    assert_eq!(room.full(0, 0, false), None);
    assert_eq!(room.full(0, (1 << 20) + 1, false), Some(Full::Bytes));
}

/// The controller window counts from the oldest unretired file: retiring whole
/// subsystems behind the stream gives their controllers back.
#[test]
fn retired_subsystems_give_their_controllers_back() {
    let subsystem = FILES_PER_SUBSYSTEM * 4096;
    let room = StreamRoom::new(1, 4096, 0, 2 * subsystem);
    assert_eq!(room.full(0, 2 * subsystem + 1, false), Some(Full::Bytes));
    // One file of the first subsystem keeps its controller.
    let kept = FILES_PER_SUBSYSTEM - 1;
    room.retired(0, kept, kept);
    assert_eq!(room.full(0, 2 * subsystem + 1, false), Some(Full::Bytes));
    room.retired(0, FILES_PER_SUBSYSTEM, FILES_PER_SUBSYSTEM);
    assert_eq!(room.full(0, 3 * subsystem, false), None);
    assert_eq!(room.full(0, 3 * subsystem + 1, false), Some(Full::Bytes));
    assert_eq!(room.used_percent(0, 2 * subsystem), 50);
    // A pinned file holds the window, however many later ones are retired.
    room.retired(0, 2 * FILES_PER_SUBSYSTEM, FILES_PER_SUBSYSTEM + 1);
    assert_eq!(room.full(0, 3 * subsystem + 1, false), Some(Full::Bytes));
}

#[test]
fn a_full_owner_stream_gets_no_new_batch_and_a_full_database_refuses_without_stopping() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("stream-room").expect("scratch directory"),
        2,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
    );
    let mut db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(1)])).expect("write to owner 0");
    let granted = |db: &RemoteDatabase, owner: usize| {
        db.core.clients[owner].granted_end.load(Ordering::Relaxed)
    };
    assert!(granted(&db, 0) > 0, "the lease raised the gauge");
    db.core
        .room
        .set_limits_for_test(BYTE_LIMIT, u64::MAX / 8, 0);

    // Owner 0 is past its limit: a batch drawn for it goes to owner 1.
    db.core.clients[0]
        .granted_end
        .store(BYTE_LIMIT + 1, Ordering::Relaxed);
    assert_eq!(granted(&db, 1), 0, "owner 1 holds no extent yet");
    on_owner(0, || db.write_batch(vec![put(2)])).expect("write beside a full owner");
    assert!(granted(&db, 1) > 0, "the batch went to owner 1");

    // Every owner full: a typed refusal before any version, and the database
    // keeps serving.
    let owner_1 = granted(&db, 1);
    db.core.clients[1]
        .granted_end
        .store(BYTE_LIMIT + 1, Ordering::Relaxed);
    let refused = db.write_batch(vec![put(3)]).expect_err("no owner has room");
    assert_eq!(refused.kind(), std::io::ErrorKind::StorageFull, "{refused}");
    assert!(present(&mut db, 1));
    assert!(present(&mut db, 2));
    assert!(!present(&mut db, 3));
    db.core.clients[1]
        .granted_end
        .store(owner_1, Ordering::Relaxed);
    on_owner(1, || db.write_batch(vec![put(3)])).expect("write after room returns");
    assert!(present(&mut db, 3));
}

/// A writer chooses its owner before it waits for admission, and the owner can
/// fill while it waits: it looks again after the grant.
#[test]
fn a_writer_leaves_an_owner_that_filled_while_it_waited_for_admission() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("stream-room-wait").expect("scratch directory"),
        2,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
    );
    let mut db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(1)])).expect("write to owner 0");
    db.core
        .room
        .set_limits_for_test(BYTE_LIMIT, u64::MAX / 8, 0);
    let (entered, waiting) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    db.core.test_hooks.lock().after_grant = Some((entered, resumed));
    thread::scope(|scope| {
        let writer = scope.spawn(|| on_owner(0, || db.write_batch(vec![put(2)])));
        waiting.recv_timeout(PROGRESS_CAP).expect("granted");
        db.core.clients[0]
            .granted_end
            .store(BYTE_LIMIT + 1, Ordering::Relaxed);
        resume.send(()).expect("the writer waits");
        writer
            .join()
            .expect("the writer finishes")
            .expect("write beside the filled owner");
    });
    assert!(
        db.core.clients[1].granted_end.load(Ordering::Relaxed) > 0,
        "the batch went to owner 1"
    );
    assert!(present(&mut db, 2));

    // Every owner fills while the writer holds its grant: the same typed
    // refusal, with no version named and the grant returned.
    let (entered, waiting) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    db.core
        .room
        .set_limits_for_test(u64::MAX / 8, u64::MAX / 8, 0);
    db.core.clients[0]
        .granted_end
        .store(BYTE_LIMIT, Ordering::Relaxed);
    db.core.test_hooks.lock().after_grant = Some((entered, resumed));
    thread::scope(|scope| {
        let writer = scope.spawn(|| on_owner(0, || db.write_batch(vec![put(3)])));
        waiting.recv_timeout(PROGRESS_CAP).expect("granted");
        db.core.room.set_limits_for_test(1, u64::MAX / 8, 0);
        resume.send(()).expect("the writer waits");
        let refused = writer
            .join()
            .expect("the writer finishes")
            .expect_err("no owner has room");
        assert_eq!(refused.kind(), std::io::ErrorKind::StorageFull, "{refused}");
        assert!(refused.uncertain_version.is_none(), "{refused}");
    });
    // Admission slots return with the tracker, not with the grant.
    let charged = db.core.admission.charges();
    assert_eq!((charged.requests, charged.bytes), (0, 0));
    db.core
        .room
        .set_limits_for_test(u64::MAX / 8, u64::MAX / 8, 0);
    db.write_batch(vec![put(3)])
        .expect("write after room returns");
    assert!(present(&mut db, 3));
}

#[test]
fn a_stream_at_the_controller_limit_refuses_without_stopping_the_database() {
    let fixture = Fixture::new_with_budget(
        2,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
        ControllerResourceBudget {
            max_mr: 16383,
            max_qp: 2043,
        },
    );
    let mut db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(1)])).expect("write within the limit");

    // 640 MRs per controller: the reconnect reserve and each owner's current
    // one and spare leave 20, so an owner's writer can connect 12 subsystems.
    let limit = 12 * FILES_PER_SUBSYSTEM * 8192;
    let granted = |db: &RemoteDatabase| -> Vec<u64> {
        db.core
            .clients
            .iter()
            .map(|client| client.granted_end.load(Ordering::Relaxed))
            .collect()
    };
    let before = granted(&db);
    for client in &db.core.clients {
        client.granted_end.store(limit, Ordering::Relaxed);
    }
    let refused = db
        .write_batch(vec![put(2)])
        .expect_err("no subsystem controller is left");
    assert_eq!(refused.kind(), std::io::ErrorKind::StorageFull, "{refused}");
    assert!(
        refused.to_string().contains("RDMA controller limit"),
        "{refused}"
    );
    assert!(present(&mut db, 1));
    assert!(!present(&mut db, 2));
    for (client, end) in db.core.clients.iter().zip(before) {
        client.granted_end.store(end, Ordering::Relaxed);
    }
    db.write_batch(vec![put(2)])
        .expect("the database takes writes within the limit");
    assert!(present(&mut db, 2));
}

#[test]
fn a_relocation_pass_with_every_owner_full_ends_without_stopping_the_database() {
    let fixture = relocation::fixture_with_batch_bytes(relocation::shape(), 64 * 1024);
    let db = relocation::open(&fixture);
    let ks = relocation::fill(&db);
    let read_survivors = || -> Vec<_> {
        (0..relocation::SURVIVORS)
            .map(|sequence| db.get(ks, &relocation::key(sequence)).expect("read"))
            .collect()
    };
    let before = read_survivors();
    assert!(before.iter().all(Option::is_some));
    db.remote_for_test()
        .write_core()
        .room
        .set_limits_for_test(1, u64::MAX / 8, 0);

    let cancel = AtomicBool::new(false);
    let refused = db
        .remote_for_test()
        .relocation_pass(false, &cancel)
        .expect_err("the pass has live data to copy and no owner has room");
    assert!(refused.defers_relocation(), "{refused}");
    db.remote_for_test().background_relocation_pass(&cancel);
    assert_eq!(read_survivors(), before);

    // The database is healthy: it takes writes again once there is room.
    db.remote_for_test()
        .write_core()
        .room
        .set_limits_for_test(u64::MAX / 8, u64::MAX / 8, 0);
    let mut batch = db.write_batch();
    batch.write(ks, relocation::key(2000), vec![1; relocation::VALUE]);
    batch.commit().expect("write after a deferred pass");
}
