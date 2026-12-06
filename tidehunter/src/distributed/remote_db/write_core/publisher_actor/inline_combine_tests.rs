//! The combined inline publication pass: a worker that takes the publication
//! lock drains the queued receipts of the other owners, appends its own
//! frame's message last, and publishes the burst in one pass — the result the
//! actor's service turn would produce, run now on the worker.
//!
//! Ordering comes from one-shot hooks, a directly held publication lock and
//! counter predicates, never from elapsed time; every deadline is a liveness
//! guard, never a latency bound. Each test opens its own fixture, so the
//! parallel test run stays isolated.

use super::*;
use crate::distributed::codec::Mutation;
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::key_shape::KeySpace;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Liveness bound for hook handshakes and replies; never a latency bound.
const WAIT: Duration = Duration::from_secs(30);

type Pause = (mpsc::SyncSender<()>, mpsc::Receiver<()>);

/// A one-shot pause: the hook sends on the returned receiver's channel, then
/// waits for the next one. Dropping `resume` releases it.
fn gate() -> (Pause, mpsc::Receiver<()>, mpsc::SyncSender<()>) {
    let (entered, entering) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    ((entered, resumed), entering, resume)
}

/// Bounded wait for a state another thread reaches without a hook.
fn wait_for(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !condition() {
        assert!(Instant::now() < deadline, "{what}");
        thread::yield_now();
    }
}

/// Runs `run` on a thread and returns its result channel. The thread drops
/// its database reference before it sends, as the fixture tests do, so a
/// later reopen cannot race the last reference.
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

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn version(core: &WriteCore, sequence: u64) -> BatchVersion {
    BatchVersion {
        epoch: core.epoch,
        sequence,
    }
}

/// True when every owner's receipt room is back at the full inbox capacity:
/// each reserved slot was returned exactly once.
fn every_receipt_room_full(core: &WriteCore) -> bool {
    let capacity = crate::distributed::tcp::APPEND_COMMAND_WINDOW + 1;
    core.partition_indexes
        .keys()
        .all(|owner| core.publisher.receipt_room(*owner) == capacity)
}

/// A frame whose worker finds queued receipts of the other owners publishes
/// all of them and itself in sequence order: the combined inline pass is the
/// actor's service turn run now, the index state matches it, and the counters
/// show the drain.
#[test]
fn an_inline_pass_publishes_queued_receipts_of_other_owners_in_sequence_order() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    // Park the actor before its guard: queued receipts then stay queued while
    // the lock stays free for the next frame's inline pass.
    let (drain_hook, drain_entered, drain_resume) = gate();
    core.test_hooks.lock().before_drain = Some(drain_hook);
    // Hold the publication lock so the first two frames fall back and queue.
    let hold = core
        .publisher
        .shared
        .state
        .try_lock()
        .expect("the publication lock is free");
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    wait_for("the first frame queued behind the held lock", || {
        core.publisher.shared.actor_offers() == 1
    });
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(2, 1)]);
    wait_for("the second frame queued behind the held lock", || {
        core.publisher.shared.actor_offers() == 2
    });
    drop(hold);
    // The actor wakes on the queue but parks before its guard (hook): the
    // queued receipts stay queued and the lock stays free.
    drain_entered
        .recv_timeout(WAIT)
        .expect("the actor parked before its guard");
    // The third frame's worker takes the free lock and drains both queued
    // receipts plus its own message in one combined pass.
    let third = spawn_write(&core, fixture.operation(2, 3), vec![put(3, 1)]);
    assert_eq!(
        third.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 2),
        "the combining frame is acknowledged by the inline pass"
    );
    assert_eq!(
        first.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0),
        "the first queued frame published in the combined pass"
    );
    assert_eq!(
        second.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 1),
        "the second queued frame published in the combined pass"
    );
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0, 1, 2],
        "the combined pass published the queued receipts and the frame in sequence order"
    );
    wait_for("the combined pass counted its drain", || {
        core.publisher.shared.inline_installs() == 1 && core.publisher.shared.inline_drained() == 2
    });
    assert_eq!(
        core.publisher.shared.queue_depth(),
        0,
        "the inline pass consumed every queued message and queued nothing"
    );
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    assert_eq!(
        core.published_floor(),
        3,
        "the floor crossed the combined pass"
    );
    // The index state equals the actor path's: every published value reads
    // back after the pass settled.
    drain_resume.send(()).expect("the actor park releases");
    core.wait_settled().expect("the publication settles");
    for key in 1..=3u32 {
        let value = db
            .get(KeySpace(0), &key.to_be_bytes())
            .unwrap_or_else(|error| panic!("key {key} read failed: {error}"));
        assert_eq!(
            value.map(|value| value.to_vec()),
            Some(vec![1u8; 32]),
            "key {key} reads back its published value"
        );
    }
    db.shutdown().expect("the database shuts down");
}

/// A non-frontier frame above a hole stays unpublished while the hole is
/// unresolved; the hole frame's combined inline pass then publishes both in
/// sequence order, and the frontier crosses them together.
#[test]
fn a_non_frontier_frame_above_a_hole_publishes_with_the_hole_frame_in_order() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    // Pause the first frame's worker inside `on_durable`: its frame is
    // durable but unpublished, so sequence 0 is the hole.
    let (publish_hook, publish_entered, publish_resume) = gate();
    core.test_hooks.lock().before_publish = Some(publish_hook);
    let hole = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    publish_entered
        .recv_timeout(WAIT)
        .expect("the hole frame paused before publication");
    // Park the actor before its guard so it cannot drain the queue.
    let (drain_hook, drain_entered, drain_resume) = gate();
    core.test_hooks.lock().before_drain = Some(drain_hook);
    // Hold the lock: the second frame's worker falls back and queues above
    // the hole.
    let hold = core
        .publisher
        .shared
        .state
        .try_lock()
        .expect("the publication lock is free");
    let above = spawn_write(&core, fixture.operation(1, 2), vec![put(2, 1)]);
    wait_for("the frame above the hole queued", || {
        core.publisher.shared.actor_offers() == 1
    });
    // The frame above the hole is unpublished: the frontier has not crossed
    // the hole and no pass has inserted it.
    assert_eq!(
        core.published_floor(),
        0,
        "the frontier must not cross the unresolved hole"
    );
    assert!(
        core.publisher.shared.publication_order().is_empty(),
        "the frame above the hole must stay unpublished until the hole frame publishes it"
    );
    drop(hold);
    drain_entered
        .recv_timeout(WAIT)
        .expect("the actor parked before its guard");
    // The hole frame resumes: its inline pass drains the queued frame above
    // the hole and publishes both in sequence order.
    publish_resume.send(()).expect("the hole frame resumes");
    assert_eq!(
        hole.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0),
        "the hole frame is acknowledged by the combined pass"
    );
    assert_eq!(
        above.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 1),
        "the frame above the hole published in the same pass"
    );
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0, 1],
        "the combined pass published the hole and the frame above it in sequence order"
    );
    wait_for("the combined pass counted its drain", || {
        core.publisher.shared.inline_installs() == 1 && core.publisher.shared.inline_drained() == 1
    });
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    assert_eq!(core.published_floor(), 2, "the floor crossed both frames");
    drain_resume.send(()).expect("the actor park releases");
    core.wait_settled().expect("the publication settles");
    db.shutdown().expect("the database shuts down");
}

/// The publication lock held by the actor's service turn (parked under it
/// after its drain): a worker's frame falls back to an enqueue, its combining
/// attempt defers without waking the actor, and the actor's post-release
/// re-check — not a wake — publishes the frame.
#[test]
fn a_frame_queued_behind_the_actor_is_published_by_the_post_release_recheck() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    // Park the actor under the lock, after its drain: the lock stays held and
    // the actor's own drain is already done, so only the post-release re-check
    // can publish a frame queued from here on.
    let (hook, parked, resume) = gate();
    core.publisher.shared.after_drain.lock().replace(hook);
    // Wake the actor so it takes a service turn and parks at the hook. The
    // queue is empty, so the turn's drain is empty.
    core.publisher.wake();
    parked
        .recv_timeout(WAIT)
        .expect("the actor parked under the lock after its drain");
    // The frame falls back behind the parked actor: its receipt is enqueued and
    // its combining attempt defers (the actor holds the lock). No wake is sent.
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    wait_for("the frame queued behind the parked actor", || {
        core.publisher.shared.actor_offers() == 1
    });
    assert_eq!(
        core.publisher.shared.inline_installs(),
        0,
        "no frame published inline while the actor held the lock"
    );
    assert_eq!(
        core.publisher.shared.combining_passes(),
        0,
        "the fallback worker deferred at the busy lock: it ran no combining pass"
    );
    // Resume the actor: its parked turn drained nothing, so it releases the
    // lock; the post-release re-check sees the queued frame and publishes it.
    resume.send(()).expect("the actor resumes");
    assert_eq!(
        writer.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0),
        "the actor's post-release re-check publishes the queued frame"
    );
    wait_for("the inbox drained", || {
        core.publisher.shared.queue_depth() == 0
    });
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0],
        "the queued frame published exactly once"
    );
    core.wait_settled().expect("the publication settles");
    db.shutdown().expect("the database shuts down");
}

/// The actor's bounded control wait is the backstop for a stranded message:
/// the test thread holds the publication lock, so the worker's `try_lock`
/// fails, the frame falls back to an enqueue, and its combining attempt
/// defers. The test thread is not a publication holder and never re-checks
/// the queue, so when it releases the lock the actor's bounded wait — not a
/// wake — finds the stranded frame and publishes it. `backstop_drains` shows
/// the backstop fired; in production this stays near zero because the holder
/// a fallback defers behind re-checks after it releases.
#[test]
fn a_stranded_fallback_receipt_is_drained_by_the_actor_backstop() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    let hold = core
        .publisher
        .shared
        .state
        .try_lock()
        .expect("the publication lock is free");
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    // The worker's `try_lock` fails behind the held lock: the frame is
    // enqueued, not published, and its combining attempt defers.
    wait_for("the frame fell back behind the held lock", || {
        core.publisher.shared.actor_offers() == 1
    });
    assert_eq!(
        core.publisher.shared.inline_installs(),
        0,
        "no frame published inline while the lock was busy"
    );
    assert_eq!(
        core.publisher.shared.combining_passes(),
        0,
        "the fallback worker deferred at the busy lock: it ran no combining pass"
    );
    drop(hold);
    // The test thread never re-checked the queue, so the actor's bounded
    // control wait is what finds the stranded frame: it takes the free lock,
    // drains the message and publishes it.
    assert_eq!(
        writer.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0),
        "the actor's backstop publishes the stranded fallback receipt"
    );
    wait_for("the inbox drained", || {
        core.publisher.shared.queue_depth() == 0
    });
    wait_for("the backstop counter recorded the drain", || {
        core.publisher.shared.backstop_drains() >= 1
    });
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0],
        "the fallback receipt published exactly once"
    );
    core.wait_settled().expect("the publication settles");
    db.shutdown().expect("the database shuts down");
}

/// A fail-stop inside a combined inline pass installs every caller outcome as
/// unknown, exactly as the actor's pass would, and returns every inbox slot
/// on the failure path.
#[test]
fn a_fail_stop_in_a_combined_pass_installs_every_outcome_and_returns_every_slot() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    let (drain_hook, drain_entered, drain_resume) = gate();
    core.test_hooks.lock().before_drain = Some(drain_hook);
    let hold = core
        .publisher
        .shared
        .state
        .try_lock()
        .expect("the publication lock is free");
    let queued = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    wait_for("the frame queued behind the held lock", || {
        core.publisher.shared.actor_offers() == 1
    });
    drop(hold);
    drain_entered
        .recv_timeout(WAIT)
        .expect("the actor parked before its guard");
    // Fail the pass at the queued frame's sequence: the next frame's combined
    // pass carries both receipts and fail-stops.
    core.test_hooks.lock().fail_publication = Some(0);
    let writer = spawn_write(&core, fixture.operation(1, 2), vec![put(2, 1)]);
    let writer_error = writer
        .recv_timeout(WAIT)
        .expect("the combined pass answers")
        .unwrap_err();
    assert_eq!(
        writer_error.uncertain_version,
        Some(version(&core, 1)),
        "the combining frame's outcome is the failure path's unknown: {writer_error}"
    );
    let queued_error = queued
        .recv_timeout(WAIT)
        .expect("the queued frame answers")
        .unwrap_err();
    assert_eq!(
        queued_error.uncertain_version,
        Some(version(&core, 0)),
        "the queued frame's outcome is the failure path's unknown: {queued_error}"
    );
    assert!(
        core.first_failure
            .get()
            .is_some_and(|failure| failure.contains("injected publication callback failure")),
        "the combined pass's failure record names the injected cause"
    );
    assert!(core.ensure_healthy().is_err(), "the authority is failed");
    for sequence in 0..2u64 {
        assert!(
            matches!(
                &core.sequencer.slot(sequence).data.lock().outcome,
                Some(Err(outcome)) if outcome.uncertain_version == Some(version(&core, sequence))
            ),
            "slot {sequence} must carry the failure path's unknown outcome"
        );
    }
    assert_eq!(
        core.publisher.shared.publication_order(),
        Vec::<u64>::new(),
        "the failed combined pass published nothing"
    );
    // Every inbox slot is returned exactly once on the failure path: the
    // drained message's slot by the drain, the frame's own slot by the inline
    // release.
    wait_for("every permit slot returned on the failure path", || {
        every_receipt_room_full(&core)
    });
    assert_eq!(
        core.publisher.shared.queue_depth(),
        0,
        "the failed pass consumed every queued message"
    );
    assert_eq!(
        core.publisher.shared.inline_installs(),
        0,
        "a failed pass is not an install"
    );
    wait_for("the failed pass counted its drain", || {
        core.publisher.shared.inline_drained() == 1
    });
    drain_resume.send(()).expect("the actor park releases");
    assert!(
        db.shutdown().is_err(),
        "a failed authority does not shut down clean"
    );
}

/// The publication lock held by another inline worker (parked under it after
/// its drain): a second worker's frame falls back to an enqueue and its
/// combining attempt defers without waking the actor, and the holding worker's
/// post-release re-check drains and publishes it — the combining hand-off
/// between two workers. The actor is parked before its guard so it cannot
/// drain the queued frame first: the holder's re-check is the publisher.
#[test]
fn a_frame_queued_behind_an_inline_worker_is_drained_by_that_workers_recheck() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    // Park the actor before its guard: it holds no lock and never drains, so
    // the two workers below own the whole hand-off.
    let (actor_hook, actor_parked, actor_resume) = gate();
    core.test_hooks.lock().before_drain = Some(actor_hook);
    core.publisher.wake();
    actor_parked
        .recv_timeout(WAIT)
        .expect("the actor parked before its guard");
    // Park the first worker under the lock, after its drain: it holds the lock
    // and its own frame sits in the burst, unpublished.
    let (hook, holder_parked, holder_resume) = gate();
    core.publisher.shared.after_drain.lock().replace(hook);
    let holder = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    holder_parked
        .recv_timeout(WAIT)
        .expect("the first worker parked under the lock after its drain");
    // The second worker's `try_lock` fails behind the holder: its frame is
    // enqueued and its combining attempt defers. No wake is sent.
    let other = spawn_write(&core, fixture.operation(1, 2), vec![put(2, 1)]);
    wait_for("the second frame queued behind the holder", || {
        core.publisher.shared.actor_offers() == 1
    });
    assert_eq!(
        core.publisher.shared.inline_installs(),
        0,
        "neither frame published inline while the holder parked under the lock"
    );
    // Release the holder: its inline pass publishes its own frame, then its
    // post-release re-check drains the queued frame in a combining pass.
    holder_resume.send(()).expect("the holder resumes");
    assert_eq!(
        holder.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0),
        "the holder's inline pass publishes its own frame"
    );
    assert_eq!(
        other.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 1),
        "the holder's post-release re-check publishes the queued frame"
    );
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0, 1],
        "the holder published its frame then the queued frame, in sequence order"
    );
    wait_for(
        "the holder ran a combining pass to drain the queued frame",
        || core.publisher.shared.combining_passes() >= 1,
    );
    wait_for("the inbox drained", || {
        core.publisher.shared.queue_depth() == 0
    });
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    actor_resume.send(()).expect("the actor park releases");
    core.wait_settled().expect("the publication settles");
    db.shutdown().expect("the database shuts down");
}

/// A multi-chunk combined pass — more than [`RECEIPT_BURST`] queued messages —
/// with a failure injected in the first chunk: the sequences of the chunks
/// that never ran are installed as unknown by the fail-stop, every inbox slot
/// is returned, and the queue is empty. The actor is parked before its guard
/// and the test thread holds the lock while the frames queue, so the tenth
/// frame's inline pass is the one that drains the whole multi-chunk burst.
#[test]
fn a_multi_chunk_combined_pass_failure_unknowns_the_unrun_chunks() {
    let fixture = Fixture::new_with_owners(10);
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    // Park the actor before its guard so it cannot drain the queued frames:
    // the tenth frame's inline pass must be the multi-chunk combined pass.
    let (actor_hook, actor_parked, actor_resume) = gate();
    core.test_hooks.lock().before_drain = Some(actor_hook);
    core.publisher.wake();
    actor_parked
        .recv_timeout(WAIT)
        .expect("the actor parked before its guard");
    // Hold the lock: the next nine frames fall back and queue. They sit on nine
    // distinct owners — one owner merges its frames into fewer inbox messages,
    // so distinct owners are what carry ten messages (nine queued plus the
    // drainer's own) into a two-chunk burst. The first frame (owner 0, sequence
    // 0) is spawned alone and drained first, which puts the injected failure at
    // the head of the first chunk.
    let hold = core
        .publisher
        .shared
        .state
        .try_lock()
        .expect("the publication lock is free");
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    wait_for("the first frame queued", || {
        core.publisher.shared.actor_offers() == 1
    });
    let mut queued = vec![first];
    for owner in 1..9u32 {
        queued.push(spawn_write(
            &core,
            fixture.operation(owner, u64::from(owner) + 1),
            vec![put(owner + 1, 1)],
        ));
    }
    wait_for("nine frames queued", || {
        core.publisher.shared.actor_offers() == 9
    });
    // Fail the pass at sequence 0: it is the first sequence the work heap
    // pops, so the first chunk fail-stops before publishing anything and the
    // later chunks never run.
    core.test_hooks.lock().fail_publication = Some(0);
    drop(hold);
    // The tenth frame's inline pass drains the nine queued messages plus its
    // own: ten messages in two chunks.
    let drainer = spawn_write(&core, fixture.operation(9, 10), vec![put(10, 1)]);
    let drainer_error = drainer
        .recv_timeout(WAIT)
        .expect("the draining frame answers")
        .unwrap_err();
    assert_eq!(
        drainer_error.uncertain_version,
        Some(version(&core, 9)),
        "the draining frame's outcome is the failure path's unknown: {drainer_error}"
    );
    // Every sequence in the window — the run chunk's and the unrun chunks' —
    // carries the failure path's unknown outcome.
    wait_for("every sequence carries the unknown outcome", || {
        (0..10u64).all(|sequence| {
            matches!(
                &core.sequencer.slot(sequence).data.lock().outcome,
                Some(Err(outcome)) if outcome.uncertain_version == Some(version(&core, sequence))
            )
        })
    });
    assert_eq!(
        core.publisher.shared.publication_order(),
        Vec::<u64>::new(),
        "the failed multi-chunk pass published nothing"
    );
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    assert_eq!(
        core.publisher.shared.queue_depth(),
        0,
        "the failed pass consumed every queued message"
    );
    assert!(core.ensure_healthy().is_err(), "the authority is failed");
    // The nine queued frames answered through their slots; let their writers
    // finish, then release the actor and confirm the failed authority.
    for writer in queued {
        let _ = writer.recv_timeout(WAIT);
    }
    actor_resume.send(()).expect("the actor park releases");
    assert!(
        db.shutdown().is_err(),
        "a failed authority does not shut down clean"
    );
}
