//! Publication-actor waits: the bounded pre-park spin, its fallback to the
//! blocking receive, and its shutdown exit. The order in these tests comes
//! from a one-shot hook and counter predicates, never from elapsed time.

use super::*;
use crate::distributed::codec::Mutation;
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounts;
use crate::distributed::remote_db::pipeline_tests::{Fixture, test_parallel_publication};
use crate::key_shape::KeySpace;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Liveness bound for hook handshakes and replies; never a latency bound.
const WAIT: Duration = Duration::from_secs(30);

type Pause = (mpsc::SyncSender<()>, mpsc::Receiver<()>);

/// One-shot pause: the actor sends on the returned receiver's channel, then
/// waits for the next one. Dropping `resume` releases it.
fn pause() -> (Pause, mpsc::Receiver<()>, mpsc::SyncSender<()>) {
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

/// Spawns one put through the real write path and returns its result. The
/// thread drops its database reference before it sends, as the fixture tests
/// do, so a later reopen cannot race the last reference.
fn spawn_put(core: &Arc<WriteCore>, operation: [u8; 16]) -> mpsc::Receiver<Result<(), String>> {
    let core = Arc::clone(core);
    let (sender, receiver) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let result = core
            .write(operation, vec![put()], None)
            .map(|_| ())
            .map_err(|error| error.message().to_owned());
        drop(core);
        let _ = sender.send(result);
    });
    receiver
}

fn put() -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: 1u32.to_be_bytes().to_vec().into(),
        value: vec![1u8; 32].into(),
    }
}

fn counts(shared: &PublisherShared) -> LiveNvmeCounts {
    shared
        .counters
        .as_ref()
        .expect("the open registers the publication counters")
        .counts()
}

/// A receipt handed over while the actor spins is published by that turn: the
/// spin takes the wake, the frame publishes and the actor does not park first.
#[test]
fn a_receipt_offered_during_the_spin_publishes_without_a_park() {
    // Single-writer inbox-receipt mechanism: the actor spin serves inbox hand-offs parallel publication never makes; default mode only.
    if test_parallel_publication() {
        return;
    }
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let shared = Arc::clone(&core.publisher.shared);
    let (hook, entered, resume) = pause();
    shared.spin_pause.lock().replace(hook);
    // One empty turn ends the current park; the next turn spins, takes the
    // hook and stops inside the spin.
    core.publisher.wake();
    entered
        .recv_timeout(WAIT)
        .expect("the actor entered the pre-park spin");
    // The turn above clears the paused flag, so set it after the turn: the
    // owner worker must hand the frame over, not publish it inline.
    shared.paused.store(true, Ordering::Release);
    let before = counts(&shared);
    let offers = shared.actor_offers();
    // A second pause holds the turn after the receipt, so the park count is
    // read before the actor can fall back again.
    let (next_hook, next_entered, next_resume) = pause();
    shared.spin_pause.lock().replace(next_hook);
    let writer = spawn_put(&core, fixture.operation(0, 1));
    wait_for("the receipt is in the actor's inbox", || {
        shared.actor_offers() == offers + 1
    });
    // One control message is queued too, so the spin is certain to find a
    // token even if the producer has not reached its own wake yet.
    let (reply, pending) = mpsc::sync_channel(1);
    assert!(
        core.publisher
            .send_control(ControlMsg::Frontier { reply })
            .is_ok(),
        "the control inbox admits one message"
    );
    resume.send(()).expect("the spin resumes");
    writer
        .recv_timeout(WAIT)
        .expect("the write answers")
        .expect("the receipt publishes");
    pending
        .recv_timeout(WAIT)
        .expect("the actor answers the queued control message");
    next_entered
        .recv_timeout(WAIT)
        .expect("the actor entered its next spin");
    let after = counts(&shared);
    assert_eq!(
        after.actor_spin_hits,
        before.actor_spin_hits + 1,
        "the spin took the turn's message: {} -> {}",
        before.actor_spin_hits,
        after.actor_spin_hits
    );
    assert_eq!(
        after.actor_parks, before.actor_parks,
        "the actor did not park before it took the receipt: {} -> {}",
        before.actor_parks, after.actor_parks
    );
    next_resume.send(()).expect("the next spin resumes");
    // Let the actor return to its blocking receive so shutdown's Stop is
    // consumed by a turn rather than raced by the shutdown flag.
    wait_for("the actor parks after the spin", || {
        counts(&shared).actor_parks > before.actor_parks
    });
    db.shutdown().expect("the actor joins");
}

/// A message that lands after the spin budget expires still wakes the parked
/// actor: the coalescing wake is not lost when the spin finds nothing.
#[test]
fn a_message_after_the_spin_budget_wakes_the_parked_actor() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let shared = Arc::clone(&db.core.publisher.shared);
    // Pin the actor inside one spin, so the park that follows is the only
    // exit from it and the baseline below names a state before that park.
    let (hook, entered, resume) = pause();
    shared.spin_pause.lock().replace(hook);
    db.core.publisher.wake();
    entered
        .recv_timeout(WAIT)
        .expect("the actor entered the pre-park spin");
    let before = counts(&shared);
    resume.send(()).expect("the spin resumes");
    wait_for("the empty spin parks the actor", || {
        counts(&shared).actor_parks > before.actor_parks
    });
    // The actor is now in its blocking receive: one park, no queued message.
    let parked = counts(&shared);
    let (reply, pending) = mpsc::sync_channel(1);
    assert!(
        db.core
            .publisher
            .send_control(ControlMsg::Frontier { reply })
            .is_ok(),
        "the control inbox admits one message"
    );
    let latest = pending
        .recv_timeout(WAIT)
        .expect("the parked actor wakes for the message");
    assert!(
        latest.is_none(),
        "the fixture has no mutation before the test writes"
    );
    let after = counts(&shared);
    assert_eq!(
        after.actor_spin_hits, parked.actor_spin_hits,
        "the message arrived after the spin, so no spin hit is counted: {} -> {}",
        parked.actor_spin_hits, after.actor_spin_hits
    );
    db.shutdown().expect("the actor joins");
}

/// A shutdown seen during the spin ends it at once: the actor exits without
/// waiting for the budget or another wake.
#[test]
fn a_shutdown_during_the_spin_exits_the_actor() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let shared = Arc::clone(&db.core.publisher.shared);
    let (hook, entered, resume) = pause();
    shared.spin_pause.lock().replace(hook);
    db.core.publisher.wake();
    entered
        .recv_timeout(WAIT)
        .expect("the actor entered the pre-park spin");
    // The same flag `stop_and_join` raises first, set while the actor is in
    // the spin; dropping the resume sender releases the hook.
    shared.shut.store(true, Ordering::Release);
    drop(resume);
    wait_for("the actor exits after a shutdown seen in the spin", || {
        db.core.publisher.exited()
    });
    // Confirm the control channel closed before shutdown: a Stop that lands
    // after the actor exited would make the join wait out its deadline.
    wait_for("the actor's control channel closes", || {
        db.core
            .publisher
            .control
            .try_send(ControlMsg::Wake)
            .is_err()
    });
    // The shutdown checkpoint captures its frontier through the actor, which
    // is gone: skip it, as the crash-cut shutdown tests do.
    db.core.test_hooks.lock().skip_shutdown_checkpoint = true;
    db.shutdown().expect("the stopped actor joins");
}

/// Interleaved pushes above the current pop, as dependents arrive while
/// their predecessor publishes, always pop in strictly increasing order.
#[test]
fn publication_work_pops_in_increasing_sequence_order() {
    let mut rng = StdRng::seed_from_u64(62);
    for _ in 0..256 {
        let mut work = PublicationWork::default();
        let mut expected: Vec<u64> = Vec::new();
        let mut next = 0u64;
        for _ in 0..rng.gen_range(1..32) {
            next += rng.gen_range(1..4);
            expected.push(next);
        }
        let (initial, mut later) = expected.split_at(rng.gen_range(1..=expected.len()));
        let mut shuffled = initial.to_vec();
        shuffled.shuffle(&mut rng);
        for &sequence in &shuffled {
            work.push(sequence);
        }
        let mut popped = Vec::with_capacity(expected.len());
        while let Some(sequence) = work.pop() {
            popped.push(sequence);
            let take = rng.gen_range(0..=later.len().min(3));
            let (dependents, rest) = later.split_at(take);
            for &dependent in dependents.iter().rev() {
                work.push(dependent);
            }
            later = rest;
        }
        // The heap drained before every later sequence was pushed.
        for &sequence in later {
            work.push(sequence);
        }
        while let Some(sequence) = work.pop() {
            popped.push(sequence);
        }
        assert_eq!(popped, expected);
    }
}

/// `publication_defer_finalize`: five sequential writes at admission capacity
/// four. Each completion returns its admission credits through the tail
/// after the lock release; a tail that lost credits would stall the fifth
/// write. The warm queue ends drained and the authority stays healthy.
#[test]
fn deferred_finalize_returns_credits_for_every_write_and_drains_the_warm_queue() {
    let mut fixture = Fixture::new_with_capacity(4);
    fixture.config.publication_defer_finalize = true;
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    for seed in 0..5u64 {
        let writer = spawn_put(&core, fixture.operation(0, seed));
        writer
            .recv_timeout(WAIT)
            .expect("the write answers")
            .expect("the deferred pass publishes");
    }
    wait_for("the warm queue drained", || {
        core.publisher.shared.warm.lock().is_empty()
    });
    assert!(
        core.ensure_healthy().is_ok(),
        "the authority stays healthy after the deferred tails"
    );
    core.wait_settled().expect("the publication settles");
    db.shutdown().expect("the database shuts down");
}

/// A failed pass finalizes inline even in defer mode: the failure path
/// installs every outcome as unknown under the lock and runs the fail-stop
/// sequence exactly as today.
#[test]
fn a_failed_pass_in_defer_mode_installs_outcomes_inline() {
    let mut fixture = Fixture::new();
    fixture.config.publication_defer_finalize = true;
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    wait_for("the actor is idle", || {
        core.publisher.shared.publication_lock_free()
    });
    core.test_hooks.lock().fail_publication = Some(0);
    let writer = spawn_put(&core, fixture.operation(0, 1));
    writer
        .recv_timeout(WAIT)
        .expect("the write answers")
        .expect_err("the failed pass installs an unknown outcome");
    assert!(
        matches!(
            &core.sequencer.slot(0).data.lock().outcome,
            Some(Err(outcome))
                if outcome.uncertain_version
                    == Some(BatchVersion { epoch: core.epoch, sequence: 0 })
        ),
        "slot 0 carries the failure path's unknown outcome"
    );
    assert!(
        core.first_failure
            .get()
            .is_some_and(|failure| failure.contains("injected publication callback failure")),
        "the failure record names the injected cause"
    );
    assert!(
        core.publisher.shared.publication_order().is_empty(),
        "the failed pass published nothing"
    );
    assert!(
        core.publisher.shared.warm.lock().is_empty(),
        "the failed pass deferred no warm entry"
    );
    assert!(core.ensure_healthy().is_err(), "the authority is failed");
    assert!(
        db.shutdown().is_err(),
        "a failed authority does not shut down clean"
    );
}

/// Composition: the combine budget and defer mode together. The retry
/// publishes the burst under the lock; the deferred tail completes the write
/// after the release and drains the warm queue.
#[test]
fn combine_and_defer_modes_compose() {
    // Single-writer combine mechanism: parallel publication has no inline-combine path; default mode only.
    if test_parallel_publication() {
        return;
    }
    let mut fixture = Fixture::new();
    fixture.config.publication_combine_budget_us = 10_000_000;
    fixture.config.publication_defer_finalize = true;
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let shared = Arc::clone(&core.publisher.shared);
    wait_for("the actor is idle", || shared.publication_lock_free());
    let hold = shared
        .state
        .try_lock()
        .expect("the publication lock is free");
    let writer = spawn_put(&core, fixture.operation(0, 1));
    wait_for("the frame fell back behind the held lock", || {
        shared.actor_offers() == 1
    });
    drop(hold);
    wait_for("the combine retry hit", || shared.combine_hits() >= 1);
    writer
        .recv_timeout(WAIT)
        .expect("the write answers")
        .expect("the deferred pass publishes");
    wait_for("the warm queue drained", || shared.warm.lock().is_empty());
    assert_eq!(
        shared.publication_order(),
        vec![0],
        "the receipt published exactly once"
    );
    core.wait_settled().expect("the publication settles");
    db.shutdown().expect("the database shuts down");
}
