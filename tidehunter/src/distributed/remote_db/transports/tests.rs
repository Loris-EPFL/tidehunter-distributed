//! Reopen regressions over the leased live fixture. Every open connects fresh
//! owner sessions: the shared transport pool was removed with R3.

use super::super::pipeline_tests::Fixture;
use super::super::write_core::write::owner_pin::on_owner;
use super::*;

fn put(value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: 7u32.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

#[test]
fn a_write_after_a_clean_reopen_takes_the_new_epoch() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let first = on_owner(0, || db.write_batch(vec![put(9)])).unwrap();
    assert_eq!(
        db.get(KeySpace(0), &7u32.to_be_bytes()).unwrap(),
        Some(vec![9; 32].into())
    );
    db.shutdown().unwrap();
    drop(db);

    let mut db = fixture.open();
    assert_eq!(db.epoch(), 2);
    let written = on_owner(0, || db.write_batch(vec![put(10)])).unwrap();
    assert_eq!(written.epoch, 2, "{written:?} vs {first:?}");
    assert_ne!(written, first);
    assert_eq!(
        db.get(KeySpace(0), &7u32.to_be_bytes()).unwrap(),
        Some(vec![10; 32].into())
    );
    on_owner(4, || db.write_batch(vec![put(11)])).unwrap();
    assert_eq!(
        db.get(KeySpace(0), &7u32.to_be_bytes()).unwrap(),
        Some(vec![11; 32].into())
    );
    db.shutdown().unwrap();
    drop(db);

    let mut db = fixture.open();
    assert_eq!(db.epoch(), 3);
    assert_eq!(
        db.get(KeySpace(0), &7u32.to_be_bytes()).unwrap(),
        Some(vec![11; 32].into())
    );
    db.shutdown().unwrap();
}

#[test]
fn failed_checkpoint_shutdown_recovers_durable_tail() {
    let fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(9)])).unwrap();
    db.core.test_hooks.lock().checkpoint_interruption = Some(1);
    assert!(db.shutdown().is_err());
    drop(db);
    let mut db = fixture.open();
    assert_eq!(
        db.get(KeySpace(0), &7u32.to_be_bytes()).unwrap(),
        Some(vec![9; 32].into())
    );
    db.shutdown().unwrap();
}
