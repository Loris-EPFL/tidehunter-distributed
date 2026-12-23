//! Writes stop going to an owner whose WAL stream has no room left.

use super::RemoteDatabase;
use super::pipeline_tests::Fixture;
use super::write_core::write::owner_pin::on_owner;
use crate::distributed::codec::Mutation;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use minibytes::Bytes;
use std::sync::atomic::Ordering;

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
