//! Waiting for the confirmed prefix: it returns only after every earlier write,
//! delays no later one and fails with the database.

use super::*;

/// How long a wait that must not return is watched.
const STILL: Duration = Duration::from_millis(200);

#[test]
fn the_wait_returns_only_after_every_earlier_write() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, handed, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let earlier = spawn_write(&core, 0, vec![put(1, 1)]);
    handed.recv_timeout(WAIT).unwrap();
    // Published beyond the unpublished write of the other owner.
    spawn_write(&core, 1, vec![put(2, 2)])
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    let waiting = spawn(&core, |core| core.wait_confirmed_prefix());
    assert!(
        waiting.recv_timeout(STILL).is_err(),
        "returned while an earlier write was unpublished"
    );
    // A later write completes while the wait goes on.
    spawn_write(&core, 1, vec![put(3, 3)])
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    resume.send(()).unwrap();
    waiting.recv_timeout(WAIT).unwrap().unwrap();
    earlier.recv_timeout(WAIT).unwrap().unwrap();
    drop(core);
    db.shutdown().unwrap();
}

#[cfg(feature = "test-utils")]
#[test]
fn a_held_write_blocks_the_wait_while_later_writes_complete() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let hold = core.hold_next_write();
    let held = spawn_write(&core, 0, vec![put(1, 1)]);
    assert!(hold.wait_held(WAIT));
    spawn_write(&core, 1, vec![put(2, 2)])
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    let waiting = spawn(&core, |core| core.wait_confirmed_prefix());
    assert!(waiting.recv_timeout(STILL).is_err());
    assert!(held.try_recv().is_err());
    drop(hold);
    held.recv_timeout(WAIT).unwrap().unwrap();
    waiting.recv_timeout(WAIT).unwrap().unwrap();
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn the_wait_fails_when_the_database_stops() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, handed, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let earlier = spawn_write(&core, 0, vec![put(1, 1)]);
    handed.recv_timeout(WAIT).unwrap();
    let waiting = spawn(&core, |core| core.wait_confirmed_prefix());
    assert!(waiting.recv_timeout(STILL).is_err());
    core.fail(LocalDbError::new("injected"));
    resume.send(()).unwrap();
    waiting.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(earlier.recv_timeout(WAIT).unwrap().is_err());
}
