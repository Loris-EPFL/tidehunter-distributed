//! Caller-run sealer turn tests (design §7 of
//! `local://InlineSubmit-design.md`): single sealer under concurrent callers,
//! no lost wake across the token handoff, the control fence, the stranded-group
//! handoff and poison. Driven through the real caller, owner-worker and
//! publication paths of the five-owner fixture. Ordering comes from hooks,
//! counters and condition predicates, never from elapsed time; `WAIT` is a
//! liveness guard, not a latency bound.

use super::core::WriteCore;
use crate::distributed::codec::Mutation;
use crate::distributed::remote_db::RemoteDatabase;
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::SubmitMode;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(30);

fn spawn<T: Send + 'static>(
    core: &Arc<WriteCore>,
    run: impl FnOnce(&Arc<WriteCore>) -> T + Send + 'static,
) -> mpsc::Receiver<T> {
    let core = Arc::clone(core);
    let (sender, receiver) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let result = run(&core);
        drop(core);
        let _ = sender.send(result);
    });
    receiver
}

fn spawn_write(
    core: &Arc<WriteCore>,
    operation: [u8; 16],
    mutations: Vec<Mutation>,
) -> mpsc::Receiver<Result<BatchVersion, LocalDbError>> {
    spawn(core, move |core| core.write(operation, mutations, None))
}

/// Bounded wait for a state another thread reaches without a hook.
fn wait_for(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !condition() {
        assert!(Instant::now() < deadline, "{what}");
        thread::yield_now();
    }
}

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<Vec<u8>> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .unwrap()
        .map(|value| value.to_vec())
}

fn version(core: &WriteCore, sequence: u64) -> BatchVersion {
    BatchVersion {
        epoch: core.epoch,
        sequence,
    }
}

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}

/// A caller-mode fixture whose writes all route to owner 0.
fn caller_fixture(group_max_batches: u32) -> Fixture {
    Fixture::new_with_config(128, shape(), group_max_batches, |config| {
        config.live_nvme.submit_mode = SubmitMode::Caller;
    })
}

/// Takes owner 0's sealer token once the worker has released it at its idle
/// park. The retry loop is bounded by `WAIT`: the worker parks when idle.
fn hold_owner_token(core: &Arc<WriteCore>) -> parking_lot::MutexGuard<'_, ()> {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(token) = core.clients[0].inline_submit.try_seal() {
            return token;
        }
        assert!(
            Instant::now() < deadline,
            "owner 0 worker never released the sealer token"
        );
        thread::yield_now();
    }
}

/// Eight callers write through owner 0 in caller mode. Exactly one sealer
/// exists at a time: a second sealer would trip the lease-cursor CAS
/// ("leased reservation moved under a single sealer") and fail the stream, so
/// every write resolving `Ok` with a unique version and a readable value is
/// the single-sealer proof. The inline path must have run at least once.
#[test]
fn concurrent_callers_in_caller_mode_resolve_every_write_under_one_sealer() {
    let fixture = caller_fixture(2);
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("owner 0 worker is idle-parked", || {
        core.clients[0].inline_submit.worker_parked()
    });
    let writers: Vec<_> = (1..=8u32)
        .map(|key| {
            spawn_write(
                &core,
                fixture.operation(0, u64::from(key)),
                vec![put(key, 1)],
            )
        })
        .collect();
    let mut sequences = Vec::new();
    for (index, writer) in writers.iter().enumerate() {
        let version = writer
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap_or_else(|error| panic!("write {index} failed: {error}"));
        assert!(
            version.sequence < 8,
            "write {index} resolved outside the fresh sequence range: {version:?}"
        );
        sequences.push(version.sequence);
    }
    sequences.sort_unstable();
    sequences.dedup();
    assert_eq!(sequences.len(), 8, "every write holds a unique version");
    core.wait_settled().unwrap();
    for key in 1..=8u32 {
        assert_eq!(
            value(&mut db, key),
            Some(vec![1; 32]),
            "key {key} published"
        );
    }
    let (turns, submitted, _fallbacks) = core.clients[0].inline_submit.inline_counters();
    assert!(
        turns >= 1,
        "at least one caller-run turn executed, got {turns}"
    );
    assert!(
        submitted >= 1,
        "at least one frame went out inline, got {submitted}"
    );
    drop(core);
    db.flush_index().unwrap();
    db.shutdown().unwrap();
}

/// A push site that finds the token busy with the worker parked must wake the
/// worker, so an entry pushed while a caller holds the token is never
/// stranded: a lost wake leaves the write unresolved and this test times out.
/// Four writers push while the test thread holds the token; the worker is
/// already awake and blocked on the token re-acquire, so releasing it lets it
/// drain everything.
#[test]
fn a_write_pushed_while_a_caller_holds_the_token_reaches_the_worker_after_release() {
    let fixture = caller_fixture(2);
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let token = hold_owner_token(&core);
    let writers: Vec<_> = (1..=4u32)
        .map(|key| {
            spawn_write(
                &core,
                fixture.operation(0, u64::from(key) + 100),
                vec![put(key, 1)],
            )
        })
        .collect();
    // All four entries are READY while the token is held: their push sites
    // saw it busy and woke the parked worker.
    wait_for("four entries are READY in the owner queue", || {
        core.clients[0].queue.snapshot().2.len() >= 4
    });
    drop(token);
    for (index, writer) in writers.iter().enumerate() {
        let version = writer
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap_or_else(|error| panic!("write {index} failed: {error}"));
        assert!(version.sequence < 4, "write {index} resolved: {version:?}");
    }
    core.wait_settled().unwrap();
    drop(core);
    db.shutdown().unwrap();
}

/// A control admitted while the sealer token is held is counted under
/// `owner.order` and processed by the worker after the release; it is never
/// bypassed by a caller-run turn, and the write queued behind it still
/// resolves.
#[test]
fn a_control_pending_while_the_token_is_held_is_processed_before_later_writes() {
    let fixture = caller_fixture(2);
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let token = hold_owner_token(&core);
    // The Stats control enters the channel: the counter increments under
    // owner.order and the worker wakes, then blocks on the token.
    let _stats = core.clients[0].stats().unwrap();
    assert!(
        core.clients[0].queue.controls_pending(),
        "the admitted control is counted before the worker can run it"
    );
    let writer = spawn_write(&core, fixture.operation(0, 7), vec![put(1, 1)]);
    wait_for("the write entry is READY", || {
        !core.clients[0].queue.snapshot().2.is_empty()
    });
    drop(token);
    // The worker re-acquires: it pops and runs the control, then the write.
    wait_for("the control was processed", || {
        !core.clients[0].queue.controls_pending()
    });
    let resolved = writer
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap_or_else(|error| panic!("write failed: {error}"));
    assert_eq!(
        resolved,
        version(&core, 0),
        "the write resolved after the control"
    );
    core.wait_settled().unwrap();
    drop(core);
    db.shutdown().unwrap();
}

/// A one-batch frame budget makes an inline drain of four groups seal one
/// group and hand the other three to the worker. A stranded handoff leaves
/// those callers unresolved and this test times out.
#[test]
fn groups_beyond_the_frame_member_cap_reach_the_worker_through_the_handoff() {
    let fixture = caller_fixture(1);
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("owner 0 worker is idle-parked", || {
        core.clients[0].inline_submit.worker_parked()
    });
    // The gate pauses the first inline drain before its first group: the
    // other writers push while the drain is held.
    let (entered_tx, entered_rx) = mpsc::sync_channel::<()>(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel::<()>(1);
    core.clients[0]
        .inline_submit
        .arm_drain_gate((entered_tx, resume_rx));
    let first = spawn_write(&core, fixture.operation(0, 11), vec![put(1, 1)]);
    entered_rx
        .recv_timeout(WAIT)
        .unwrap_or_else(|_| panic!("the inline drain never reached its gate"));
    let rest: Vec<_> = (2..=4u32)
        .map(|key| {
            spawn_write(
                &core,
                fixture.operation(0, u64::from(key) + 10),
                vec![put(key, 1)],
            )
        })
        .collect();
    wait_for("four entries are READY in the owner queue", || {
        core.clients[0].queue.snapshot().2.len() >= 4
    });
    resume_tx.send(()).unwrap();
    let mut versions = Vec::new();
    for writer in std::iter::once(&first).chain(rest.iter()) {
        let version = writer
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap_or_else(|error| panic!("write failed: {error}"));
        versions.push(version.sequence);
    }
    versions.sort_unstable();
    versions.dedup();
    assert_eq!(versions.len(), 4, "every write holds a unique version");
    core.wait_settled().unwrap();
    let (_turns, submitted, _fallbacks) = core.clients[0].inline_submit.inline_counters();
    assert!(submitted >= 1, "the inline frame went out, got {submitted}");
    drop(core);
    db.shutdown().unwrap();
}

/// A poisoned stream answers a later write with an error instead of hanging:
/// the failure flag is observed before the push site admits the write.
#[test]
fn a_poisoned_stream_answers_a_later_write_with_an_error_and_no_hang() {
    let fixture = caller_fixture(2);
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.clients[0].inline_submit.poison_stream_for_test();
    let error = core
        .write(fixture.operation(0, 3), vec![put(1, 1)], None)
        .expect_err("a poisoned stream must refuse the write");
    assert!(
        !error.message().is_empty(),
        "the refusal names the failure: {error}"
    );
    drop(core);
    let _ = db.shutdown();
}
