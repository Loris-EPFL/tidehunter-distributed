//! The caps of one open: the write path refuses before a batch past them is
//! durable, and the database opens again. Helpers are the parent's.

use super::*;
use crate::distributed::hybrid::position::SEQUENCE_LIMIT;
use crate::distributed::remote_db::hooks::OpenHooks;
use crate::distributed::remote_db::tests::fail_stop_without_checkpoint;
use crate::metrics::Metrics;

/// An open whose first generation starts its sequences at `first`; recovery of
/// that generation expects the same start.
fn open_starting(fixture: &Fixture, first: u64) -> RemoteDatabase {
    let mut hooks = OpenHooks::local_fixture(false);
    hooks.first_sequence = Some((1, first));
    RemoteDatabase::open_inner_with(
        &fixture.temp.path().join("authority"),
        &fixture.shape,
        fixture.config.clone(),
        Metrics::new(),
        hooks,
    )
    .expect("open")
}

#[test]
fn an_open_refuses_writes_past_its_last_sequence_and_a_reopen_takes_them() {
    let fixture = Fixture::new();
    let first = SEQUENCE_LIMIT - 4;
    let db = open_starting(&fixture, first);
    assert_eq!(db.epoch(), 1);
    for key in 0..4 {
        db.core.write(vec![put(key, 1)]).unwrap();
    }
    let refused = db.core.write(vec![put(4, 1)]).unwrap_err();
    assert!(
        refused.to_string().contains("used all its batch sequences"),
        "{refused}"
    );
    assert_eq!(db.core.next_sequence(), SEQUENCE_LIMIT);
    // A crash: recovery replays the batches just below the limit.
    fail_stop_without_checkpoint(db);

    let mut db = open_starting(&fixture, first);
    for key in 0..4 {
        assert_eq!(value(&mut db, key), Some(vec![1; 32]), "key {key}");
    }
    assert_eq!(
        value(&mut db, 4),
        None,
        "the refused batch was never durable"
    );
    // The new generation starts its sequences at 0 again.
    db.core.write(vec![put(4, 2)]).unwrap();
    assert_eq!(value(&mut db, 4), Some(vec![2; 32]));
    db.shutdown().unwrap();
    drop(db);

    let mut db = open_starting(&fixture, first);
    for key in 0..4 {
        assert_eq!(value(&mut db, key), Some(vec![1; 32]), "key {key}");
    }
    assert_eq!(value(&mut db, 4), Some(vec![2; 32]));
    db.shutdown().unwrap();
}
