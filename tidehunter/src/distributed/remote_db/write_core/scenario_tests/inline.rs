//! The publication inline fast path, driven through the real caller, owner
//! worker and actor of the five-owner fixture.
//!
//! Ordering comes from hooks and predicates, never from elapsed time. The
//! `actor_pause` hook parks the actor under the publication lock, so it also
//! forbids the inline path; the tests then observe which path each frame took
//! through `inline_installs` / `actor_offers` and the order the passes
//! inserted sequences.

use super::*;
use crate::distributed::remote_db::pipeline_tests::test_parallel_publication;

#[test]
fn a_single_caller_installs_its_outcome_inline_and_the_actor_finds_no_work() {
    // Single-writer inline fast-path mechanism: parallel publication bypasses inline install and the actor inbox; default mode only.
    if test_parallel_publication() {
        return;
    }
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    // The actor may still hold the publication guard for the turn that
    // answered a cold request during open; wait until it is blocked again.
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    assert_eq!(
        writer.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0),
        "the write is acknowledged by the inline pass"
    );
    wait_for("the inline frame counted", || {
        core.publisher.shared.inline_installs() == 1
    });
    assert_eq!(
        core.publisher.shared.actor_offers(),
        0,
        "a single caller must hand no receipt to the actor"
    );
    assert_eq!(
        core.publisher.shared.queue_depth(),
        0,
        "the inline pass consumed its frame and queued nothing"
    );
    // The reserved inbox slot is back exactly once, on every owner.
    wait_for("the inline frame returned its permit slot", || {
        every_receipt_room_full(&core)
    });
    // Waking the actor after the inline pass is a round trip through the
    // control channel; it must find no receipt to publish.
    let published = core.publisher.shared.published();
    assert_eq!(
        core.published_next(),
        1,
        "the actor's state crossed the batch"
    );
    assert_eq!(
        core.publisher.shared.published(),
        published,
        "the actor re-published an inline batch"
    );
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0],
        "the batch was inserted exactly once"
    );
    assert_eq!(core.published_floor(), 1);
    core.wait_settled().unwrap();
    db.shutdown().unwrap();
}

/// With the actor parked, every receipt is queued before anything publishes.
/// The inline path must refuse all of them, and the actor's one pass then
/// publishes them in version order, not arrival order.
#[test]
fn queued_receipts_publish_through_the_actor_in_version_order() {
    // Single-writer inline fast-path mechanism: parallel publication bypasses inline install and the actor inbox; default mode only.
    if test_parallel_publication() {
        return;
    }
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, parked, resume) = gate();
    core.test_hooks.lock().actor_pause = Some(hook);
    // Four owners, so four messages reach the inbox; no owner merges them.
    let writers: Vec<_> = (0..4u64)
        .map(|seed| {
            spawn_write(
                &core,
                fixture.operation(seed as u32, 10 + seed),
                vec![put(100 + seed as u32, 1)],
            )
        })
        .collect();
    parked.recv_timeout(WAIT).expect("the actor parked");
    wait_for("every receipt queued behind the parked actor", || {
        core.publisher.shared.actor_offers() == 4
    });
    assert_eq!(
        core.publisher.shared.inline_installs(),
        0,
        "a queued receipt must force the later frames through the actor"
    );
    assert!(
        core.publisher.shared.queue_depth() >= 1,
        "the parked actor still holds queued receipts"
    );
    assert_eq!(
        core.publisher.shared.published(),
        0,
        "nothing published while the actor was parked"
    );
    resume.send(()).unwrap();
    for (index, writer) in writers.into_iter().enumerate() {
        writer
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap_or_else(|error| panic!("write {index} failed: {error}"));
    }
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0, 1, 2, 3],
        "one actor pass inserts the batch sequence in version order"
    );
    assert_eq!(
        core.publisher.shared.inline_installs(),
        0,
        "no frame took the inline path while receipts were queued"
    );
    wait_for("the actor returned every permit slot", || {
        every_receipt_room_full(&core)
    });
    core.wait_settled().unwrap();
    db.shutdown().unwrap();
}

/// Mixed path: while an earlier receipt is still queued in the actor, a later
/// frame may not install inline ahead of it. After the actor drained and the
/// lock is free again, the next frame takes the inline path, and the observed
/// publication order stays the version order.
#[test]
fn an_inline_install_never_overtakes_a_queued_receipt() {
    // Single-writer inline fast-path mechanism: parallel publication bypasses inline install and the actor inbox; default mode only.
    if test_parallel_publication() {
        return;
    }
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, parked, resume) = gate();
    core.test_hooks.lock().actor_pause = Some(hook);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    parked.recv_timeout(WAIT).expect("the actor parked");
    wait_for("the head receipt queued", || {
        core.publisher.shared.queue_depth() >= 1
    });
    let offers = core.publisher.shared.actor_offers();
    // The later frame is offered while the head is still queued: its inline
    // attempt must fall back behind the head.
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(2, 2)]);
    wait_for("the later frame queued behind the head", || {
        core.publisher.shared.actor_offers() == offers + 1
    });
    assert_eq!(
        core.publisher.shared.inline_installs(),
        0,
        "the later frame overtook the queued head"
    );
    resume.send(()).unwrap();
    assert_eq!(
        first.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0)
    );
    assert_eq!(
        second.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 1)
    );
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0, 1],
        "the later frame published after the earlier receipt"
    );
    // The actor is idle again (its lock is free and its inbox empty): the next
    // frame now takes the fast path.
    wait_for("the actor released the publication lock", || {
        core.publisher.shared.publication_lock_free()
    });
    let third = spawn_write(&core, fixture.operation(2, 3), vec![put(3, 3)]);
    assert_eq!(
        third.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 2)
    );
    wait_for("the third frame installed inline", || {
        core.publisher.shared.inline_installs() == 1
    });
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0, 1, 2],
        "the inline frame did not reorder publication"
    );
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    core.wait_settled().unwrap();
    db.shutdown().unwrap();
}

/// An inline pass that fails runs the same fail-stop sequence as the actor:
/// the failure record names the cause, the slot outcome is the failure path's
/// unknown outcome for its own version, and later callers fail.
#[test]
fn an_inline_failure_is_the_actor_fail_stop() {
    // Single-writer inline fast-path mechanism: parallel publication bypasses inline install and the actor inbox; default mode only.
    if test_parallel_publication() {
        return;
    }
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    core.test_hooks.lock().fail_publication = Some(0);
    let expected = version(&core, 0);
    let error = core
        .write(fixture.operation(0, 1), vec![put(1, 1)], None)
        .unwrap_err();
    assert_eq!(
        error.uncertain_version,
        Some(expected),
        "the failing write must name its own version: {error}"
    );
    // The failing pass ran on the inline path, not on the actor. The exported
    // `inline_installs` counts successful installs only, so the failed pass is
    // observed through the absent hand-off instead.
    assert_eq!(
        core.publisher.shared.actor_offers(),
        0,
        "a failed inline pass must not fall back to the actor"
    );
    assert!(
        core.first_failure
            .get()
            .is_some_and(|failure| failure.contains("injected publication callback failure")),
        "the inline failure record differs from the actor's"
    );
    assert!(core.ensure_healthy().is_err());
    assert!(
        matches!(
            &core.sequencer.slot(0).data.lock().outcome,
            Some(Err(outcome)) if outcome.uncertain_version == Some(expected)
        ),
        "the fail-stop outcome must be installed for the inline frame"
    );
    assert_eq!(
        core.publisher.shared.publication_order(),
        Vec::<u64>::new(),
        "a failed inline pass publishes nothing"
    );
    // The failed inline pass still returned the slot its frame reserved.
    wait_for("the inline failure returned its permit slot", || {
        every_receipt_room_full(&core)
    });
    assert!(db.shutdown().is_err());
}

/// A receipt enqueued before the inline lock is drained by the inline pass,
/// not fallen back behind: the worker takes the free lock, runs the actor's
/// drain (the dummy message carries no receipts), appends its own message
/// last, and publishes its frame inline.
#[test]
fn a_receipt_enqueued_before_the_inline_lock_is_drained_by_the_inline_pass() {
    // Single-writer inline fast-path mechanism: parallel publication bypasses inline install and the actor inbox; default mode only.
    if test_parallel_publication() {
        return;
    }
    use crate::distributed::remote_db::write_core::publisher_actor::Offered;
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    let (inline_hook, inline_entered, inline_resume) = gate();
    core.test_hooks.lock().before_inline_lock = Some(inline_hook);
    let (drain_hook, drain_entered, drain_resume) = gate();
    core.test_hooks.lock().before_drain = Some(drain_hook);
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    inline_entered
        .recv_timeout(WAIT)
        .expect("the worker paused before its inline lock");
    let offers = core.publisher.shared.actor_offers();
    // Enqueue one receipt message in the window. Its reserved slot is spent so
    // the message is metered exactly like a real hand-off; the actor is parked
    // before the guard, so the queue stays non-empty across the worker's lock.
    let mut permit = core
        .publisher
        .try_reserve(0, 1)
        .expect("the owner inbox has room");
    assert!(permit.consume(), "the dummy message spends its slot");
    assert!(
        matches!(core.publisher.offer(0, Vec::new()), Offered::Accepted),
        "the dummy receipt is queued"
    );
    drain_entered
        .recv_timeout(WAIT)
        .expect("the actor paused before taking the publication guard");
    assert!(
        core.publisher.shared.queue_depth() >= 1,
        "the queued receipt must survive the actor's pause"
    );
    inline_resume.send(()).unwrap();
    // The worker takes the free lock and drains the dummy message together
    // with its own frame: no fallback, and the dummy's slot is returned by
    // the drain.
    wait_for(
        "the worker published inline behind the queued receipt",
        || core.publisher.shared.inline_installs() == 1,
    );
    assert_eq!(
        core.publisher.shared.actor_offers(),
        offers + 1,
        "only the dummy receipt was handed to the actor"
    );
    wait_for("the inline drain counted", || {
        core.publisher.shared.inline_drained() == 1
    });
    assert_eq!(
        writer.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0),
        "the inline pass publishes the frame"
    );
    assert_eq!(
        core.publisher.shared.publication_order(),
        vec![0],
        "the frame published once; the dummy carried no receipts"
    );
    assert_eq!(
        core.publisher.shared.queue_depth(),
        0,
        "the inline drain consumed the dummy message"
    );
    drain_resume.send(()).unwrap();
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    core.wait_settled().unwrap();
    db.shutdown().unwrap();
}

fn every_receipt_room_full(core: &WriteCore) -> bool {
    let capacity = crate::distributed::tcp::APPEND_COMMAND_WINDOW + 1;
    core.partition_indexes
        .keys()
        .all(|owner| core.publisher.receipt_room(*owner) == capacity)
}

/// Seeded mixed workload: concurrent frames take either path, and each
/// admitted sequence is published exactly once — no inline frame skips or
/// duplicates a receipt, and the floor crosses every batch.
#[test]
fn seeded_concurrent_frames_publish_each_sequence_exactly_once() {
    // Single-writer inline fast-path mechanism: parallel publication bypasses inline install and the actor inbox; default mode only.
    if test_parallel_publication() {
        return;
    }
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    let mut rng = StdRng::seed_from_u64(54);
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let writers: Vec<_> = (0..16u64)
        .map(|seed| {
            let owner = rng.gen_range(0..5u32);
            spawn_write(
                &core,
                fixture.operation(owner, 100 + seed),
                vec![put(200 + seed as u32, 1)],
            )
        })
        .collect();
    for (index, writer) in writers.into_iter().enumerate() {
        writer
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap_or_else(|error| panic!("concurrent write {index} failed: {error}"));
    }
    let mut order = core.publisher.shared.publication_order();
    assert_eq!(
        order.len(),
        16,
        "a frame was published more than once or not at all: {order:?}"
    );
    order.sort_unstable();
    assert_eq!(
        order,
        (0..16u64).collect::<Vec<_>>(),
        "publication must cover every admitted sequence exactly once"
    );
    wait_for("every permit slot returned", || {
        every_receipt_room_full(&core)
    });
    wait_for("the floor crossed every batch", || {
        core.published_floor() == 16
    });
    core.wait_settled().unwrap();
    db.shutdown().unwrap();
}
