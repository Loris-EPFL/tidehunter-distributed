//! Deterministic lifecycle cuts over real five-node authenticated WAL storage.
//! These are recovery/retention regressions, not performance measurements.
//! Every case opens the leased live fixture, so the module needs nvmeof.
//!
//! The Exact checkpoint lifecycle cases (start/progress/adopt a checkpoint,
//! index-byte pressure, resident identities) are gone with the Exact index;
//! their hybrid counterparts live in `hybrid/snapshot_tests.rs` (snapshot
//! stages and crash cuts) and `hybrid/replay_tests.rs`.

use super::pipeline_tests::Fixture;
use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::time::Instant;

fn put(value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: 1u32.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn put_key(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

#[test]
fn completed_writes_retain_no_slot_across_lifetime_capacity_and_reopens() {
    let fixture = Fixture::new_with_capacity(8);
    let mut next = 0u32;
    for _ in 0..3 {
        let db = fixture.open();
        for _ in 0..4 {
            for _ in 0..16 {
                on_owner(next % 5, || db.write_batch(vec![put(next as u8)])).unwrap();
                next += 1;
                // Finalization (slot return) follows the caller's outcome.
                db.core.wait_settled().unwrap();
                assert_eq!(db.core.retained_slots(), 0);
                assert_eq!(db.core.unresolved_slots(), 0);
            }
            db.flush_index().unwrap();
        }
        db.shutdown().unwrap();
    }
}

#[test]
fn skewed_submit_window_spills_one_partition_without_lifetime_rejection() {
    let mut fixture = Fixture::new_with_capacity(4);
    fixture.config.max_admitted_batches = 64;
    fixture.config.max_pending_batches = 64;
    let mut db = fixture.open();
    // One prevalidated window is larger than this node's four-batch metadata
    // window. Every identity deliberately maps to the same physical partition.
    let writes: Vec<_> = (0..19u64)
        .map(|sequence| vec![put(sequence as u8)])
        .collect();
    let versions = on_owner(0, || db.submit_many(&writes)).unwrap();
    db.drain().unwrap();
    assert_eq!(versions.len(), writes.len());
    for (sequence, version) in versions.iter().enumerate() {
        assert_eq!(version.sequence, sequence as u64);
    }
    assert_eq!(db.stats().admitted_batches, writes.len() as u64);
    db.core.wait_settled().unwrap();
    assert_eq!(db.core.retained_slots(), 0);
    assert_eq!(db.core.admission.charges().partition_batches, 0);
    assert_eq!(
        db.get(KeySpace(0), &1u32.to_be_bytes())
            .unwrap()
            .unwrap()
            .as_ref(),
        &[18; 32]
    );
    db.flush_index().unwrap();
    db.shutdown().unwrap();
    drop(db);
    let reopened = fixture.open();
    reopened.validate_cached_read().unwrap();
}

#[test]
fn publication_failure_fences_and_recovers_dispatched_successor_group() {
    let fixture = Fixture::new();
    let db = fixture.open();
    // The predecessor on owner 1 stays held and the first owner-0 generation
    // is held back, so both owner-0 groups become durable before the failing
    // publication runs. Publication runs on the owner-0 worker after its
    // receipt: without the hold, that worker can harvest the first group's
    // reply and fail-stop before it has sent the successor group at all.
    let predecessor_connection = std::sync::Arc::clone(&db.core.clients[1].client);
    let held_predecessor = predecessor_connection.lock();
    let mut versions = vec![on_owner(1, || db.submit(vec![put(100)])).unwrap()];
    let connection = std::sync::Arc::clone(&db.core.clients[0].client);
    let held = connection.lock();
    for key in 0..4u32 {
        versions.push(on_owner(0, || db.submit(vec![put(key as u8)])).unwrap());
    }
    // A native publication callback error for the first owner-0 generation:
    // its already dispatched, durable successor group outlives it. Recovery
    // must reconcile that storage outcome rather than discard it.
    let failing = versions[1].sequence;
    db.core.test_hooks.lock().hold_publication = Some(failing);
    drop(held);
    // Liveness guard only: both owner-0 groups are durable.
    let deadline = Instant::now() + Duration::from_secs(30);
    for version in &versions[1..] {
        while !db.core.publication_settled(version.sequence) {
            db.core.ensure_healthy().unwrap();
            assert!(Instant::now() < deadline, "owner-0 receipts not processed");
            thread::yield_now();
        }
    }
    drop(held_predecessor);
    // Sequence 0 must be in its owner's log before the fail-stop: recovery
    // keeps only a prefix of the version order.
    while db.core.published_next() == 0 {
        db.core.ensure_healthy().unwrap();
        assert!(Instant::now() < deadline, "the predecessor did not publish");
        thread::yield_now();
    }
    {
        let mut hooks = db.core.test_hooks.lock();
        hooks.fail_publication = Some(failing);
        hooks.hold_publication = None;
    }
    assert!(db.core.publisher.redispatch(&db.core, failing).is_err());
    assert!(db.drain().is_err());
    assert!(db.core.ensure_healthy().is_err());
    assert!(db.ensure_healthy().is_err());
    // Parallel publication may cross the predecessor that really published;
    // the failing sequence is never crossed.
    assert!(db.core.published_next() <= 1);
    assert!(db.core.admission.charges().slots > 0);
    drop(db);
    // Client clones keep the live connection registry (and its lock) alive.
    drop((connection, predecessor_connection));

    let mut reopened = fixture.open();
    assert_eq!(reopened.recovery_stats().tail_batches, 5);
    assert_eq!(
        reopened.get(KeySpace(0), &1u32.to_be_bytes()).unwrap(),
        Some(vec![3; 32].into())
    );
    reopened.shutdown().unwrap();
}

/// The documented loss of writing one key in any order: the newer write is
/// confirmed while the older one has not landed, then the coordinator is lost.
/// Recovery keeps exactly the prefix below the older write, so the newer one is
/// dropped with everything after the hole, and later writes of the key apply.
#[test]
fn a_crash_before_the_older_write_lands_drops_the_confirmed_newer_one() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    on_owner(1, || db.write_batch(vec![put_key(1, 9)])).unwrap();
    let connection = Arc::clone(&db.core.clients[0].client);
    let held = connection.lock();
    let older_version = on_owner(0, || db.submit(vec![put_key(1, 1)])).unwrap();
    let newer_version = on_owner(1, || db.write_batch(vec![put_key(1, 2)])).unwrap();
    on_owner(2, || db.write_batch(vec![put_key(3, 3)])).unwrap();
    let read = |db: &mut RemoteDatabase, key: u32| {
        db.get(KeySpace(0), &key.to_be_bytes())
            .unwrap()
            .map(|value| value.to_vec())
    };
    assert_eq!(
        read(&mut db, 1),
        Some(vec![2; 32]),
        "the newer write is confirmed"
    );
    assert_eq!(held.leased_flights_in_flight(), 0);
    db.core
        .begin_failure(&LocalDbError::new("injected coordinator loss"));
    drop(held);
    drop(db);
    // A client clone keeps the live connection registry (and its lock) alive.
    drop(connection);

    let mut reopened = fixture.open();
    assert_eq!(reopened.recovery_stats().cut_discarded_batches, 2);
    assert_eq!(
        read(&mut reopened, 1),
        Some(vec![9; 32]),
        "exactly the prefix"
    );
    assert_eq!(read(&mut reopened, 3), None, "above the hole");
    for (owner, marker, lost) in [(0, 1, older_version), (1, 2, newer_version)] {
        let written = on_owner(owner, || reopened.write_batch(vec![put_key(1, marker)])).unwrap();
        assert!(written.epoch > lost.epoch, "a lost version is not reused");
        assert_eq!(read(&mut reopened, 1), Some(vec![marker; 32]));
    }
    reopened.shutdown().unwrap();
}

/// A missing earlier batch stops recovery at that prefix even when later
/// disjoint batches on another owner were acknowledged: those later batches
/// are dropped, and writes after the reopen take a new epoch.
#[test]
fn missing_batch_drops_later_disjoint_acknowledged_batches() {
    let fixture = Fixture::new();
    let db = fixture.open();
    // Queueing is immediate now. Hold the actual owner before enqueue so the
    // missing batch still has no WAL effect at the simulated coordinator crash.
    let connection = Arc::clone(&db.core.clients[0].client);
    let held = connection.lock();
    let suffix_connection = Arc::clone(&db.core.clients[1].client);
    let suffix_held = suffix_connection.lock();
    let missing_version = on_owner(0, || db.submit(vec![put_key(1, 1)])).unwrap();
    let acknowledged_version = on_owner(1, || db.submit(vec![put_key(2, 2)])).unwrap();
    let other_version = on_owner(1, || db.submit(vec![put_key(3, 3)])).unwrap();
    drop(suffix_held);
    super::pipeline_tests::complete_owner(
        &db,
        1,
        &[acknowledged_version.sequence, other_version.sequence],
    );
    assert!(!db.core.is_published(missing_version));
    assert!(db.core.is_published(acknowledged_version));
    assert_eq!(
        db.core.clients[0].queue.snapshot(),
        (1, 2, vec![(1, missing_version.sequence, 1)]),
    );
    assert_eq!(held.leased_flights_in_flight(), 0);
    // Simulate abrupt authority loss with the accepted batch still in its
    // owner queue and no transport submission. begin_failure stores the
    // shared worker failure flag before the owner client is released.
    db.core
        .begin_failure(&LocalDbError::new("injected coordinator loss"));
    drop(held);
    drop(db);
    // Client clones keep the live connection registry (and its lock) alive.
    drop((connection, suffix_connection));

    let mut reopened = fixture.open();
    let recovery = reopened.recovery_stats();
    assert_eq!(recovery.cut_discarded_batches, 2);
    for key in [1u32, 2, 3] {
        assert!(
            reopened
                .get(KeySpace(0), &key.to_be_bytes())
                .unwrap()
                .is_none(),
            "key {key} is above the first missing batch"
        );
    }
    // A write of a dropped batch's key takes a version of the new epoch.
    let written = on_owner(1, || reopened.write_batch(vec![put_key(2, 2)])).unwrap();
    assert!(written.epoch > acknowledged_version.epoch);
    assert_eq!(
        reopened
            .get(KeySpace(0), &2u32.to_be_bytes())
            .unwrap()
            .unwrap()
            .as_ref(),
        &[2; 32]
    );
    // The dropped later batch on the other owner stays absent.
    assert!(
        reopened
            .get(KeySpace(0), &3u32.to_be_bytes())
            .unwrap()
            .is_none()
    );
    // The absent batch's version must not be reused as though the old write
    // succeeded.
    let written = on_owner(0, || reopened.write_batch(vec![put_key(1, 1)])).unwrap();
    assert!(written.epoch > missing_version.epoch);
    assert_eq!(
        reopened
            .get(KeySpace(0), &1u32.to_be_bytes())
            .unwrap()
            .unwrap()
            .as_ref(),
        &[1; 32]
    );
    reopened.shutdown().unwrap();
}

/// A diagnostic control cannot pass a control that is parked in its owner
/// worker: the worker dispatches controls in FIFO order. The parked control
/// signals that it is in flight and blocks on the test's gate, so "still
/// pending" is an observed state, not a timing bound.
#[test]
fn public_diagnostic_controls_wait_for_pending_control() {
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    let cases = 3;
    #[cfg(not(all(target_os = "linux", feature = "test-utils")))]
    let cases = 1;
    for case in 0..cases {
        let fixture = Fixture::new();
        // The benchmark controls take `&mut self` and exist in Linux
        // `test-utils` builds only.
        #[cfg_attr(
            not(all(target_os = "linux", feature = "test-utils")),
            allow(unused_mut)
        )]
        let mut db = fixture.open();
        on_owner(0, || db.write_batch(vec![put(1)])).unwrap();
        // Park owner 0's worker: the control runs at dispatch, signals that it
        // is in flight, then waits for the gate.
        let (entered, in_flight) = mpsc::sync_channel(1);
        let (gate, release) = mpsc::sync_channel(1);
        db.core.clients[0]
            .send(Command::Control(Box::new(move |_client| {
                let _ = entered.send(());
                let _ = release.recv();
            })))
            .unwrap();
        in_flight.recv_timeout(PROGRESS_CAP).unwrap();
        let (started, starting) = mpsc::sync_channel(1);
        let (finished, result) = mpsc::sync_channel(1);
        let owner = thread::spawn(move || {
            let _ = started.send(());
            let outcome = match case {
                0 => db.storage_stats().map(|_| ()),
                #[cfg(all(target_os = "linux", feature = "test-utils"))]
                1 => db.read_evidence_for_benchmark(false).map(|_| ()),
                #[cfg(all(target_os = "linux", feature = "test-utils"))]
                2 => db.process_resources_for_benchmark().map(|_| ()),
                _ => unreachable!(),
            };
            let _ = finished.send((db, outcome));
        });
        starting.recv_timeout(PROGRESS_CAP).unwrap();
        // The parked control is in flight and the gate is closed, so the
        // worker cannot have dispatched the diagnostic control.
        assert!(
            result.try_recv().is_err(),
            "a later diagnostic control passed the parked control (case {case})"
        );
        gate.send(()).unwrap();
        let (db, outcome) = result
            .recv_timeout(PROGRESS_CAP)
            .expect("the diagnostic control completes once the parked control returns");
        owner.join().unwrap();
        outcome.unwrap();
        db.shutdown().unwrap();
    }
}

/// Mapped-WAL eviction is a control on every owner worker, so it waits behind
/// a control already parked there; the gate makes the wait an observed state.
#[cfg(all(target_os = "linux", feature = "test-utils"))]
#[test]
fn concurrent_eviction_waits_for_pending_control() {
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(1)])).unwrap();
    let (entered, in_flight) = mpsc::sync_channel(1);
    let (gate, release) = mpsc::sync_channel(1);
    db.core.clients[0]
        .send(Command::Control(Box::new(move |_client| {
            let _ = entered.send(());
            let _ = release.recv();
        })))
        .unwrap();
    in_flight.recv_timeout(PROGRESS_CAP).unwrap();
    let db = ConcurrentRemoteDatabase::new(db).unwrap();
    let (started, starting) = mpsc::sync_channel(1);
    let (finished, result) = mpsc::sync_channel(1);
    let owner = thread::spawn(move || {
        let _ = started.send(());
        let outcome = db.evict_mapped_wal_for_benchmark();
        let _ = finished.send((db, outcome));
    });
    starting.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(
        result.try_recv().is_err(),
        "mapped-WAL eviction passed the parked owner control"
    );
    gate.send(()).unwrap();
    let (db, outcome) = result
        .recv_timeout(PROGRESS_CAP)
        .expect("eviction completes once the parked control returns");
    owner.join().unwrap();
    assert_eq!(outcome.unwrap().len(), 5);
    db.shutdown().unwrap();
}

#[test]
fn cancelled_control_reply_drains_before_worker_shutdown() {
    let fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(1)])).unwrap();
    let (reply, cancelled) = mpsc::sync_channel(1);
    db.core.clients[0]
        .send(Command::FinishProfile(reply))
        .unwrap();
    drop(cancelled);
    on_owner(0, || db.write_batch(vec![put(2)])).unwrap();
    db.shutdown().unwrap();
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(
        reopened.get(KeySpace(0), &1u32.to_be_bytes()).unwrap(),
        Some(vec![2; 32].into())
    );
    reopened.shutdown().unwrap();
}
