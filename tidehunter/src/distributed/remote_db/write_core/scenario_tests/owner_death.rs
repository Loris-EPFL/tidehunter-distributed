//! Confirmed writes across a failure of the database while the application
//! lives: a batch that had its version but had not reached its owner must not
//! cost the confirmed writes above it. Helpers are the parent's.

use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;

fn fixture() -> Fixture {
    Fixture::new_with_config(128, shape(), 2, |config| {
        // Bounds how long dead owners are retried.
        config.live_nvme.io_timeout_ms = 5_000;
    })
}

/// Confirmed writes on the owners other than 0.
fn confirm_elsewhere(core: &Arc<WriteCore>) -> Vec<u32> {
    (2000..2020)
        .inspect(|&key| {
            on_owner(1 + key % 4, || core.write(vec![put(key, 1)])).unwrap();
        })
        .collect()
}

/// Reopens twice: every key of `present` has its value, both times.
fn assert_recovered(fixture: &Fixture, present: &[u32]) {
    for reopen in 0..2 {
        let mut reopened = fixture.open();
        let missing: Vec<u32> = present
            .iter()
            .copied()
            .filter(|&key| value(&mut reopened, key) != Some(vec![1; 32]))
            .collect();
        assert!(
            missing.is_empty(),
            "reopen {reopen}: {} of {} writes are gone: {missing:?}",
            missing.len(),
            present.len()
        );
        assert_eq!(reopened.recovery_stats().cut_below_confirmed, 0);
        reopened.shutdown().unwrap();
    }
}

/// Every owner process dies while one write waits for its owner's worker, and
/// comes back. The application never crashed: after it reopens, every write it
/// was told had succeeded is there.
#[test]
fn owners_killed_with_a_write_queued_lose_no_confirmed_write() {
    let mut fixture = fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    // Owner 0 has an extent: what follows needs no control exchange with it.
    on_owner(0, || core.write(vec![put(999, 1)])).unwrap();
    // Owner 0's worker cannot take its queue while its client is locked.
    let stalled = core.clients[0].client.lock();
    let queued = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the queued version is allocated", || {
        core.next_sequence() == 2
    });
    let mut confirmed = confirm_elsewhere(&core);
    fixture.stop_owners();
    // Writes go on until the database notices; those that return `Ok` are
    // confirmed like the ones before.
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut key = 3000;
    while on_owner(1, || core.write(vec![put(key, 1)])).is_ok() {
        confirmed.push(key);
        key += 1;
        assert!(
            Instant::now() < deadline,
            "the database never noticed the dead owners"
        );
    }
    assert!(queued.recv_timeout(WAIT).unwrap().is_err());
    drop(stalled);
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    fixture.restart_owners().unwrap();
    confirmed.push(999);
    // The queued write got no reply, and was written out all the same.
    confirmed.push(1000);
    assert_recovered(&fixture, &confirmed);
}

/// Frames a full history holds, which one extent takes.
const HISTORY: u32 = 1024;

/// Fills owner 0's prefix history with confirmed writes while its adoptions are
/// held, and queues one more write for it behind a locked client. Returns the
/// confirmed keys, the client's guard and the queued write's reply.
fn full_history<'a>(
    fixture: &Fixture,
    core: &'a Arc<WriteCore>,
) -> (
    Vec<u32>,
    impl std::ops::Deref<Target = crate::distributed::tcp::Client> + 'a,
    mpsc::Receiver<Result<BatchVersion, LocalDbError>>,
) {
    // Owner 0 holds its adoptions, so no proof shortens the history.
    let (release, held) = mpsc::channel::<()>();
    let held = std::sync::Mutex::new(held);
    fixture.nodes[0].set_adopt_pause_for_test(Some(Arc::new(move |kind| {
        if kind == 34 {
            let _ = held.lock().unwrap().recv_timeout(WAIT);
        }
    })));
    let confirmed: Vec<u32> = (10_000..10_000 + HISTORY).collect();
    for &key in &confirmed {
        on_owner(0, || core.write(vec![put(key, 1)])).unwrap();
    }
    let stalled = core.clients[0].client.lock();
    assert_eq!(stalled.leased_test_history(), HISTORY as usize);
    let queued = spawn_write(core, 0, vec![put(1000, 1)]);
    wait_for("the queued version is allocated", || {
        core.next_sequence() == u64::from(HISTORY) + 1
    });
    // The client stays locked, so no reply is taken before the failure.
    drop(release);
    fixture.nodes[0].set_adopt_pause_for_test(None);
    (confirmed, stalled, queued)
}

/// A live owner that is behind: its adoption of part of a full history is
/// still unread when the database stops, and the queued writes cross two extent
/// ends. The second switch checks that reply, so the history must still hold
/// the boundary it names.
#[test]
fn a_full_history_and_two_extent_switches_write_out_every_queued_batch() {
    const QUEUED: u32 = 20;
    const VALUE: usize = 60 * 1024;
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.storage.batch_limits.max_encoded_bytes = 64 * 1024;
        config.storage.group_limits.max_encoded_bytes = (1 << 19) - 8;
        config.storage.fragment_bytes = 1 << 19;
        config.storage.wal_file_bytes = 4 << 19;
        config.max_pending_bytes = 32 << 20;
        config.max_pending_batches = 256;
    });
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (mut confirmed, stalled, first) = full_history(&fixture, &core);
    let big = |key: u32| {
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: key.to_be_bytes().to_vec().into(),
            value: vec![2; VALUE].into(),
        }]
    };
    let queued: Vec<_> = (20_000..20_000 + QUEUED)
        .map(|key| spawn_write(&core, 0, big(key)))
        .collect();
    wait_for("the queued versions are allocated", || {
        core.next_sequence() == u64::from(HISTORY + 1 + QUEUED)
    });
    confirmed.extend(confirm_elsewhere(&core));
    core.begin_failure(&LocalDbError::new("test: failure"));
    core.finish_failure();
    drop(stalled);
    for reply in queued.into_iter().chain([first]) {
        assert!(reply.recv_timeout(WAIT).unwrap().is_err());
    }
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    confirmed.push(1000);
    assert_recovered(&fixture, &confirmed);
    let mut reopened = fixture.open();
    let missing: Vec<u32> = (20_000..20_000 + QUEUED)
        .filter(|&key| value(&mut reopened, key) != Some(vec![2; VALUE]))
        .collect();
    assert!(missing.is_empty(), "queued writes are gone: {missing:?}");
    reopened.shutdown().unwrap();
}

fn full_history_fixture() -> Fixture {
    Fixture::new_with_config(128, shape(), 2, |config| {
        config.live_nvme.io_timeout_ms = 5_000;
        config.storage.fragment_bytes = 1 << 20;
        config.storage.wal_file_bytes = 4 << 20;
    })
}

/// A full prefix history would need the owner's proof of the adopted frames,
/// over a session a dead owner no longer serves. The last writes need none:
/// the queued write is written out, and every confirmed write above it stays.
#[test]
fn owners_killed_with_a_full_history_lose_no_confirmed_write() {
    let mut fixture = full_history_fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (mut confirmed, stalled, queued) = full_history(&fixture, &core);
    confirmed.extend(confirm_elsewhere(&core));
    fixture.stop_owners();
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut key = 3000;
    while on_owner(1, || core.write(vec![put(key, 1)])).is_ok() {
        confirmed.push(key);
        key += 1;
        assert!(
            Instant::now() < deadline,
            "the database never noticed the dead owners"
        );
    }
    assert!(queued.recv_timeout(WAIT).unwrap().is_err());
    drop(stalled);
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    fixture.restart_owners().unwrap();
    confirmed.push(1000);
    assert_recovered(&fixture, &confirmed);
}

/// The same with every owner alive, as when another failure stops the
/// database: the queued write is written out and stays.
#[test]
fn a_failure_with_a_full_history_and_live_owners_loses_no_confirmed_write() {
    let fixture = full_history_fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (mut confirmed, stalled, queued) = full_history(&fixture, &core);
    confirmed.extend(confirm_elsewhere(&core));
    core.begin_failure(&LocalDbError::new("test: failure"));
    core.finish_failure();
    assert!(queued.recv_timeout(WAIT).unwrap().is_err());
    drop(stalled);
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    confirmed.push(1000);
    assert_recovered(&fixture, &confirmed);
}

/// Every owner process restarts while one write waits for its owner's worker,
/// and the holder check notices first: a restarted owner holds nobody's
/// generation, which is no takeover, so the queued write is still written out.
#[test]
fn owners_restarted_and_found_by_the_holder_check_lose_no_confirmed_write() {
    let mut fixture = fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    on_owner(0, || core.write(vec![put(999, 1)])).unwrap();
    let stalled = core.clients[0].client.lock();
    let queued = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the queued version is allocated", || {
        core.next_sequence() == 2
    });
    let mut confirmed = confirm_elsewhere(&core);
    fixture.stop_owners();
    fixture.restart_owners().unwrap();
    wait_for("the holder check to fail the database", || {
        core.ensure_healthy().is_err()
    });
    // Longer than the pause between checks: every watch has had its answer.
    std::thread::sleep(Duration::from_secs(3));
    drop(stalled);
    assert!(queued.recv_timeout(WAIT).unwrap().is_err());
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    confirmed.extend([999, 1000]);
    assert_recovered(&fixture, &confirmed);
}

/// Another open fences one owner only. The database fails, and only the writer
/// of that owner is stopped: the others keep the right to their last writes.
#[test]
fn a_takeover_of_one_owner_stops_only_that_owners_writer() {
    let fixture = fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    fixture.fence_owner(1, db.epoch() + 1);
    wait_for("the writer of the fenced owner to stop", || {
        core.clients[1].client.lock().ensure_held().is_err()
    });
    wait_for("the database to fail", || core.ensure_healthy().is_err());
    for owner in [0, 2, 3, 4] {
        core.clients[owner]
            .client
            .lock()
            .ensure_held()
            .expect("an owner nobody else fenced");
    }
    assert!(db.shutdown().is_err());
}

/// A caller that drew its version before the failure and hands its batch over
/// after every outcome was installed: the batch is still written.
#[test]
fn a_batch_handed_over_after_the_failure_is_written() {
    let fixture = fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    on_owner(0, || core.write(vec![put(999, 1)])).unwrap();
    let (hook, drawn, encode) = gate();
    core.test_hooks.lock().before_preparation = Some(hook);
    let late = spawn_write(&core, 0, vec![put(1000, 1)]);
    drawn.recv_timeout(WAIT).unwrap();
    let mut present = confirm_elsewhere(&core);
    core.begin_failure(&LocalDbError::new("test: failure"));
    core.finish_failure();
    encode.send(()).unwrap();
    assert!(late.recv_timeout(WAIT).unwrap().is_err());
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    present.extend([999, 1000]);
    assert_recovered(&fixture, &present);
}

/// The failure comes from the writer's own control step, with the batch in its
/// hand: the batch is written, not dropped.
#[test]
fn a_group_refused_by_a_control_step_is_written() {
    let fixture = fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let mut stalled = core.clients[0].client.lock();
    let refused = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the refused version is allocated", || {
        core.next_sequence() == 1
    });
    let mut present = confirm_elsewhere(&core);
    stalled.leased_test_resume(false);
    stalled.leased_test_fail_next_lease();
    drop(stalled);
    assert!(refused.recv_timeout(WAIT).unwrap().is_err());
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    present.push(1000);
    assert_recovered(&fixture, &present);
}

fn sized_put(key: u32, len: usize) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![1; len].into(),
    }
}

/// A frame that starts in a page still in flight is written from the next
/// page on, so a later confirmed frame can sit above bytes that were never
/// sent. The stop sends them.
#[test]
fn an_unsent_page_image_below_a_confirmed_frame_is_written() {
    const WIDE: usize = 6000;
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.storage.batch_limits.max_encoded_bytes = 8 * 1024;
        config.storage.group_limits.max_encoded_bytes = 16 * 1024;
        config.storage.fragment_bytes = 64 * 1024;
        config.storage.wal_file_bytes = 1024 * 1024;
    });
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    on_owner(0, || core.write(vec![put(999, 1)])).unwrap();
    let hold = core.clients[0]
        .client
        .lock()
        .leased_test_hold(HeldWrite::Frame(0));
    let held = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the held frame is in flight", || {
        core.clients[0].client.lock().leased_test_slots_len() == 1
    });
    let straddling = spawn_write(&core, 0, vec![sized_put(1001, WIDE)]);
    wait_for("the straddling frame is framed", || {
        core.clients[0].client.lock().leased_test_slots_len() == 2
    });
    on_owner(0, || core.write(vec![put(1002, 1)])).unwrap();
    assert!(
        straddling.try_recv().is_err(),
        "its first page was not sent"
    );
    let mut client = core.clients[0].client.lock();
    client.leased_test_release(hold);
    core.begin_failure(&LocalDbError::new("test: failure"));
    core.finish_failure();
    drop(client);
    assert!(held.recv_timeout(WAIT).unwrap().is_err());
    assert!(straddling.recv_timeout(WAIT).unwrap().is_err());
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    for key in [999, 1000, 1002] {
        assert_eq!(value(&mut reopened, key), Some(vec![1; 32]), "key {key}");
    }
    assert_eq!(value(&mut reopened, 1001), Some(vec![1; WIDE]));
    reopened.shutdown().unwrap();
}

/// A writer whose own data write failed may still owe an older page image to
/// the device, so it writes nothing more.
#[test]
fn a_writer_with_a_data_failure_writes_nothing_at_the_stop() {
    let fixture = hold_owner_fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let mut client = core.clients[0].client.lock();
    client.leased_test_single_batch_groups();
    client.leased_test_fail_write(-libc::EIO);
    let failed = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the failing version is allocated", || {
        core.next_sequence() == 1
    });
    let queued = spawn_write(&core, 0, vec![put(1001, 1)]);
    wait_for("the queued version is allocated", || {
        core.next_sequence() == 2
    });
    drop(client);
    assert!(failed.recv_timeout(WAIT).unwrap().is_err());
    assert!(queued.recv_timeout(WAIT).unwrap().is_err());
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1001), None);
    reopened.shutdown().unwrap();
}

/// Without the right to write, a fail-stop writes nothing.
#[test]
fn a_superseded_open_writes_nothing_at_the_stop() {
    let fixture = fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    on_owner(0, || core.write(vec![put(999, 1)])).unwrap();
    let stalled = core.clients[0].client.lock();
    let queued = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the queued version is allocated", || {
        core.next_sequence() == 2
    });
    stalled.leased_test_supersede();
    core.begin_failure(&LocalDbError::new("test: failure"));
    core.finish_failure();
    assert!(queued.recv_timeout(WAIT).unwrap().is_err());
    drop(stalled);
    assert!(db.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 999), Some(vec![1; 32]));
    assert_eq!(value(&mut reopened, 1000), None);
    reopened.shutdown().unwrap();
}
