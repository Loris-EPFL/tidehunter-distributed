//! An open that would drop confirmed writes is refused until the configuration
//! names the loss; a crashed coordinator is not refused. Helpers are the
//! parent's.

use super::*;
use crate::distributed::remote_db::durable_cut::{
    CONFIRMED, REFUSED, mark_confirmed, mark_refused,
};
use crate::distributed::remote_db::fencing_generations::read_authority_manifest;
use crate::distributed::remote_db::manifest::MANIFEST;
use crate::distributed::storage::LostWrites;

/// Fail-stops `db` while owner 0 holds version 1 and cannot write it out, below
/// `confirmed` writes of the other owners.
fn stop_with_a_batch_unwritten(db: RemoteDatabase, confirmed: u32) {
    let core = Arc::clone(&db.core);
    on_owner(0, || core.write(vec![put(999, 1)])).unwrap();
    let mut stalled = core.clients[0].client.lock();
    let held = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the held version is allocated", || {
        core.next_sequence() == 2
    });
    for key in 2000..2000 + confirmed {
        on_owner(1 + key % 4, || core.write(vec![put(key, 1)])).unwrap();
    }
    // Its write at the stop fails, as to a target that was revoked.
    stalled.leased_test_crash();
    core.begin_failure(&LocalDbError::new("test: failure"));
    core.finish_failure();
    drop(stalled);
    assert!(held.recv_timeout(WAIT).unwrap().is_err());
    assert!(db.shutdown().is_err());
}

fn refusal(fixture: &Fixture, accept: Option<LostWrites>) -> Option<LostWrites> {
    let mut config = fixture.config.clone();
    config.accept_lost_writes = accept;
    let error = fixture.try_open_with(config).err().expect("a refused open");
    assert!(error.to_string().contains("open refused"), "{error}");
    error.lost_writes()
}

#[test]
fn an_open_that_would_drop_confirmed_writes_is_refused_until_named() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let lost = LostWrites {
        epoch: db.epoch(),
        first: 1,
        last: 21,
    };
    stop_with_a_batch_unwritten(db, 20);
    assert_eq!(refusal(&fixture, None), Some(lost));
    let manifest = fixture.temp.path().join("authority").join(MANIFEST);
    let next_generation = || read_authority_manifest(&manifest).unwrap().next_generation;
    let reserved = next_generation();
    // The refused open stored only its loss: the next one refuses with it
    // before it fences, and uses up no generation.
    assert_eq!(refusal(&fixture, None), Some(lost));
    assert_eq!(next_generation(), reserved);
    // Another loss than the named one is not accepted.
    let other = LostWrites {
        last: lost.last - 1,
        ..lost
    };
    assert_eq!(refusal(&fixture, Some(other)), Some(lost));

    let mut config = fixture.config.clone();
    config.accept_lost_writes = Some(lost);
    let mut accepted = fixture
        .try_open_with(config.clone())
        .expect("the named loss");
    assert_eq!(accepted.recovery_stats().cut_below_confirmed, 21);
    assert_eq!(value(&mut accepted, 999), Some(vec![1; 32]));
    assert_eq!(value(&mut accepted, 2000), None);
    accepted.shutdown().unwrap();
    drop(accepted);

    // The loss is behind: the database opens with the setting and without it.
    for config in [config, fixture.config.clone()] {
        let reopened = fixture.try_open_with(config).expect("an open after it");
        assert_eq!(reopened.recovery_stats().cut_below_confirmed, 0);
        reopened.shutdown().unwrap();
    }
}

/// A refusal from the record asks no server: with the writes all there, as
/// after a repair, deleting the record lets the next open look and serve.
#[test]
fn a_recorded_refusal_is_checked_again_once_its_record_is_deleted() {
    let fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.core.write(vec![put(1, 3)])).unwrap();
    db.shutdown().unwrap();
    drop(db);
    let root = fixture.temp.path().join("authority");
    let lost = LostWrites {
        epoch: 1,
        first: 1,
        last: 2,
    };
    mark_refused(&root, lost).unwrap();

    let error = fixture
        .try_open_with(fixture.config.clone())
        .err()
        .expect("refused from the record");
    assert_eq!(error.lost_writes(), Some(lost));
    let record = root.join(REFUSED);
    let text = error.to_string();
    assert!(
        text.starts_with("open refused without asking the servers")
            && text.contains(&format!("delete {}", record.display())),
        "{text}"
    );
    std::fs::remove_file(record).unwrap();
    let mut db = fixture.open();
    assert_eq!(value(&mut db, 1), Some(vec![3; 32]));
    db.shutdown().unwrap();
}

/// A record that cannot be read fails the open and stays.
#[test]
fn an_unreadable_record_of_confirmed_writes_fails_the_open() {
    let fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.core.write(vec![put(1, 3)])).unwrap();
    db.shutdown().unwrap();
    drop(db);
    let root = fixture.authority();
    mark_confirmed(
        &root,
        BatchVersion {
            epoch: 1,
            sequence: 0,
        },
    )
    .unwrap();
    let record = root.join(CONFIRMED);
    let mut bytes = std::fs::read(&record).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&record, &bytes).unwrap();

    let error = fixture
        .try_open_with(fixture.config.clone())
        .err()
        .expect("refused");
    let text = error.to_string();
    assert!(text.contains(&record.display().to_string()), "{text}");
    assert_eq!(std::fs::read(&record).unwrap(), bytes, "the record stays");
    std::fs::remove_file(record).unwrap();
    fixture.open().shutdown().unwrap();
}

/// A coordinator that crashed recorded no confirmed version, and its open drops
/// what was above the gap, as an open after a crash of a single process does.
#[test]
fn a_crashed_coordinator_is_not_refused() {
    let fixture = Fixture::new();
    let db = fixture.open();
    db.core.forget_confirmed_for_test();
    stop_with_a_batch_unwritten(db, 1);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 999), Some(vec![1; 32]));
    assert_eq!(value(&mut reopened, 2000), None, "above the gap");
    reopened.shutdown().unwrap();
}
