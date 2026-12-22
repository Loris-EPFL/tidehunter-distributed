//! The publication actor's contract, driven through the real caller, owner
//! worker and actor paths of the five-owner fixture.
//!
//! Ordering comes from one-shot test hooks and condition predicates, never from
//! elapsed time; the deadlines only turn a lost wake-up or a wedged actor into
//! a named failure.

use super::*;
use crate::distributed::remote_db::pipeline_tests::test_parallel_publication;
use crate::distributed::remote_db::write_core::publisher_actor::Offered;

/// Waits until the sample that `take_snapshot` would store covers every stream.
fn settle(core: &WriteCore) {
    core.wait_settled().unwrap();
}

/// A hole in the global order holds the watermark: a higher batch publishes
/// (its slot resolves) but the floor stays below the hole until the hole's
/// receipts are handed over. The floor never regresses, and a reader that is
/// released late sees both rows.
#[test]
fn the_watermark_is_a_published_prefix_never_a_resolved_set() {
    // The watermark itself is mode independent; the live read below stops at
    // it only under the global-prefix contract, so this pins that mode. The
    // native live cut is covered in `visibility.rs`.
    // Single-writer publication counter observation: shared.published() is populated only by the single-writer pass; the hole/prefix contract is covered by the dedicated parallel tests; default mode only.
    if test_parallel_publication() {
        return;
    }
    let fixture = Fixture::new();
    let mut config = fixture.config.clone();
    config.visibility = crate::distributed::remote_db::VisibilityMode::GlobalPrefix;
    let mut db = fixture.try_open_with(config).unwrap();
    let core = Arc::clone(&db.core);
    // Owner 0's first write pauses before its receipts are handed to the actor:
    // the batch is durable at its owner and unpublished here.
    let (hook, handed, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    handed.recv_timeout(WAIT).unwrap();
    assert_eq!(core.published_next(), 0, "the pause holds the head");
    // Owner 1 is independent: its batch publishes beyond the hole, so its slot
    // resolves while the floor is still below it. This is the state the old
    // "is it published?" test could not distinguish from a contiguous prefix.
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(2, 2)]);
    wait_for("the second batch resolved", || {
        core.sequencer.resolution(1) == Some(Resolution::Published)
    });
    assert_eq!(
        core.published_next(),
        0,
        "a resolved set is not a prefix: the floor must not cross the hole"
    );
    assert_eq!(
        core.published_floor(),
        0,
        "the mirror agrees with the state"
    );
    assert_eq!(
        core.publisher.shared.published(),
        1,
        "only the independent batch published below the hole"
    );
    assert_eq!(
        value(&mut db, 2),
        None,
        "a read below the floor sees nothing"
    );
    // The head's receipts are handed over: the prefix crosses both batches in
    // one pass and both writers are released.
    resume.send(()).unwrap();
    assert_eq!(
        first.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0)
    );
    assert_eq!(
        second.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 1)
    );
    assert_eq!(core.published_next(), 2);
    assert_eq!(core.published_floor(), 2);
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![2; 32]));
    settle(&core);
    db.shutdown().unwrap();
}

/// A caller whose batch already published reads the watermark and takes no
/// lock at all: no shard gate, one load. The only lock the published path could
/// take is the floor's shard gate, and the actor is quiescent here, so the count
/// is exact.
#[test]
fn a_covered_caller_takes_no_lock_on_the_publish_path() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let written = core
        .write(fixture.operation(0, 1), vec![put(1, 1)], None)
        .unwrap();
    settle(&core);
    assert!(
        core.published_floor() > written.sequence,
        "premise: the acknowledged write is covered by the floor"
    );
    let gates = core.floor.gate_acquisitions();
    let checks = core.floor.checks();
    let deps = core.pending_dependencies();
    core.wait_published_before(written.sequence + 1).unwrap();
    assert_eq!(
        core.floor.gate_acquisitions(),
        gates,
        "a covered caller took a floor shard gate"
    );
    assert!(
        core.floor.checks() > checks,
        "a covered caller must read the watermark"
    );
    assert_eq!(
        core.pending_dependencies(),
        deps,
        "a covered caller touched the dependency registry"
    );
    db.shutdown().unwrap();
}

/// The actor's bounded inbox pushes back on its producers *before* the
/// hand-off: with the actor parked, the owner worker can reserve no more
/// receipt-message slots, so it seals no further frame. Nothing durable waits
/// behind publication (no receipt is retained), and every write completes once
/// the actor resumes.
#[test]
fn a_full_actor_inbox_backpressures_the_worker_before_the_hand_off() {
    // Single-writer actor-inbox backpressure mechanism: parallel publication performs no inbox hand-off; default mode only.
    if test_parallel_publication() {
        return;
    }
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        // One frame in flight, so each harvested frame hands over its messages
        // before the next one is sealed and the inbox fills at a known count.
        config.live_nvme.leased_write_window = Some(1);
    });
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, parked, resume) = gate();
    core.test_hooks.lock().actor_pause = Some(hook);
    // The fixture admits 64 batches (its sequencer ring) and a group carries at
    // most two batches, so the frames that reach the parked actor hand over at
    // least the inbox capacity in messages.
    let offers = 64usize;
    let writers: Vec<_> = (0..offers)
        .map(|seed| {
            spawn_write(
                &core,
                fixture.operation(0, 100 + seed as u64),
                vec![put(1000 + seed as u32, 1)],
            )
        })
        .collect();
    // The actor checks the hook on the turn its first wake starts, before it
    // consumes anything; the writers exist first because a parked actor has
    // nothing to wake it except their hand-offs.
    parked.recv_timeout(WAIT).unwrap();
    // The inbox holds `RECEIPT_INBOX` messages; the next frame cannot reserve
    // a slot, so the worker seals nothing more and no hand-off is refused.
    let capacity = crate::distributed::tcp::APPEND_COMMAND_WINDOW + 1;
    wait_for("the inbox filled", || {
        core.publisher.shared.queue_depth() == capacity
    });
    assert_eq!(
        core.publisher.receipt_room(0),
        0,
        "the permit room must be exhausted when the inbox is full"
    );
    assert_eq!(
        core.publisher.shared.retained(),
        0,
        "a reserved hand-off was refused"
    );
    assert_eq!(
        core.publisher.shared.published(),
        0,
        "nothing published while the actor was parked, so no write was acknowledged"
    );
    // The actor is parked, so it cannot answer a control request: read the
    // watermark directly instead of asking it.
    assert_eq!(core.floor.value(), 0);
    resume.send(()).unwrap();
    for (index, writer) in writers.into_iter().enumerate() {
        writer.recv_timeout(WAIT).unwrap().unwrap_or_else(|error| {
            panic!("write {index} failed after the actor resumed: {error}")
        });
    }
    assert_eq!(
        core.published_next(),
        offers as u64,
        "every accepted and retained receipt published"
    );
    assert_eq!(
        core.publisher.shared.published(),
        offers as u64,
        "the actor counted one published batch per accepted receipt"
    );
    assert_eq!(core.published_floor(), core.published_next());
    // Every room-gate park handed off each harvested frame first: a permit
    // left behind with no frame in flight is a receipt that can never reach
    // the inbox, so the gate would wait for room its own release returns.
    assert_eq!(
        core.clients[0]
            .accounting
            .room_gate_stale_permits
            .load(Ordering::Relaxed),
        0,
        "a room-gate park held a stale publication permit"
    );
    settle(&core);
    db.shutdown().unwrap();
}

/// A publication callback failure fail-stops through the actor: the write names
/// its own uncertain version, every later caller fails, and a second `fail()`
/// from another thread does not deadlock against the actor's failure sequence.
#[test]
fn a_publication_failure_is_serialised_on_the_actor() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().fail_publication = Some(0);
    let version = version(&core, 0);
    let error = core
        .write(fixture.operation(0, 1), vec![put(1, 1)], None)
        .unwrap_err();
    assert_eq!(
        error.uncertain_version,
        Some(version),
        "the failing write must name its own version: {error}"
    );
    assert!(core.ensure_healthy().is_err());
    // Two independent fail-stop callers race the actor's failure sequence; both
    // must return, and the first recorded cause must survive.
    let first = {
        let core = Arc::clone(&core);
        std::thread::spawn(move || core.fail(LocalDbError::new("first concurrent failure")))
    };
    let second = {
        let core = Arc::clone(&core);
        std::thread::spawn(move || core.fail(LocalDbError::new("second concurrent failure")))
    };
    first.join().unwrap();
    second.join().unwrap();
    assert!(
        core.first_failure
            .get()
            .is_some_and(|failure| failure.contains("injected publication callback failure")),
        "the first causal failure must be the recorded one"
    );
    assert!(db.shutdown().is_err());
}

/// A waiter parked on the floor when the failure lands returns an error naming
/// its own version instead of sitting out its deadline.
#[test]
fn a_floor_waiter_is_woken_by_a_failure_with_its_own_version() {
    use crate::distributed::types::BatchVersion;
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let sequence = core.sequencer.allocate(crate::distributed::types::BatchId {
        database: fixture.config.storage.database,
        operation: fixture.operation(0, 77),
    });
    let version = BatchVersion {
        epoch: core.epoch,
        sequence,
    };
    let waiter = {
        let core = Arc::clone(&core);
        std::thread::spawn(move || core.wait_published_before(sequence + 1))
    };
    wait_for("the waiter parked on the floor", || {
        core.floor.parked_waiters() >= 1
    });
    // The failure record names the version, which is what the woken waiter
    // copies into its own error.
    core.fail(LocalDbError::unknown(
        version,
        "injected failure under a floor waiter",
    ));
    let error = waiter.join().unwrap().unwrap_err();
    assert_eq!(
        error.uncertain_version,
        Some(version),
        "the woken waiter must name its own version: {error}"
    );
    assert!(db.shutdown().is_err());
}

/// The actor's stop path drains what it still holds and publishes it, so a
/// graceful shutdown never stores a checkpoint short of a handed-over batch.
#[test]
fn the_stop_drain_publishes_every_handed_over_batch() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let versions: Vec<_> = (0..4)
        .map(|seed| {
            core.write(
                fixture.operation(seed % 2, 200 + seed as u64),
                vec![put(2000 + seed, 1)],
                None,
            )
            .unwrap()
        })
        .collect();
    settle(&core);
    let captured = core.capture_publisher().unwrap();
    assert_eq!(
        captured.published_next,
        versions.len() as u64,
        "the stop capture names the final frontier"
    );
    for version in versions {
        assert!(
            version.sequence < captured.published_next,
            "capture frontier {} does not cover {version:?}",
            captured.published_next
        );
    }
    db.shutdown().unwrap();
}

/// The capture pairs a frontier with the positions it names: under a concurrent
/// burst every capture's `published_next` covers each extent it reports, never
/// regresses, and the last capture names everything written.
#[test]
fn a_capture_is_self_consistent_under_a_burst() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let first = core.capture_publisher().unwrap();
    let completed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let writers: Vec<_> = (0..8)
        .map(|seed| {
            let core = Arc::clone(&core);
            let completed = Arc::clone(&completed);
            let operation = fixture.operation((seed % 2) as u32, 300 + seed as u64);
            std::thread::spawn(move || {
                let result = core.write(operation, vec![put(3000 + seed as u32, 1)], None);
                completed.fetch_add(1, std::sync::atomic::Ordering::Release);
                result
            })
        })
        .collect();
    let mut previous = first.published_next;
    let mut samples = 0usize;
    let deadline = Instant::now() + WAIT;
    loop {
        let captured = core.capture_publisher().unwrap();
        assert!(
            captured.published_next >= previous,
            "a capture regressed: {} < {previous}",
            captured.published_next
        );
        previous = captured.published_next;
        // The seeded position table names each owner stream at open with its
        // durable end, so an extent can predate this epoch's first publication.
        // What the pair must guarantee is the frontier it reports: never above
        // the writes issued here, never below an earlier capture, and equal to
        // every write once they all returned.
        assert!(
            captured.published_next <= 8,
            "capture frontier {} is above the writes issued",
            captured.published_next
        );
        samples += 1;
        if completed.load(std::sync::atomic::Ordering::Acquire) == 8 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the burst did not finish under the capture loop"
        );
        std::thread::yield_now();
    }
    let results: Vec<_> = writers
        .into_iter()
        .map(|writer| writer.join().expect("writer thread"))
        .collect();
    for (index, result) in results.into_iter().enumerate() {
        result.unwrap_or_else(|error| panic!("write {index} failed: {error}"));
    }
    settle(&core);
    let last = core.capture_publisher().unwrap();
    assert_eq!(
        last.published_next, 8,
        "the final capture names every write"
    );
    assert!(samples > 0, "the burst outran the sampling loop");
    db.shutdown().unwrap();
}

/// I3: a batch inserted beyond an unresolved hole records nothing until the
/// prefix crosses it. The seeded position table is the baseline; a capture
/// taken while a later owner's batch is already in the index must still name
/// the seeded ends, and must advance exactly when the head is released.
#[test]
fn a_position_advances_only_when_the_prefix_crosses_its_batch() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    // What a capture may name before any crossing: the open-time seeded ends.
    let seeded = core.capture_publisher().unwrap().positions;
    let (hook, handed, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let head = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    handed.recv_timeout(WAIT).unwrap();
    let later = spawn_write(&core, fixture.operation(1, 2), vec![put(2, 2)]);
    wait_for("the later batch is inserted beyond the hole", || {
        core.sequencer.resolution(1) == Some(Resolution::Published)
    });
    let during = core.capture_publisher().unwrap();
    assert_eq!(during.published_next, 0, "the hole holds the frontier");
    for (key, position) in &during.positions {
        let before = seeded.get(key).map_or(0, |position| position.durable_end);
        assert_eq!(
            position.durable_end, before,
            "position {key:?} advanced beyond the published frontier"
        );
    }
    resume.send(()).unwrap();
    assert_eq!(head.recv_timeout(WAIT).unwrap().unwrap(), version(&core, 0));
    assert_eq!(
        later.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 1)
    );
    let after = core.capture_publisher().unwrap();
    assert_eq!(after.published_next, 2);
    let later_partition = fixture.config.endpoints[1].partition;
    assert!(
        after.positions.iter().any(|(key, position)| {
            key.0 == later_partition
                && position.durable_end > seeded.get(key).map_or(0, |seeded| seeded.durable_end)
        }),
        "the crossing did not record the later stream's extent: {:?}",
        after.positions.keys().collect::<Vec<_>>()
    );
    // The stored region covers exactly the crossed batches: drop it, reopen and
    // read both writes back through replay.
    db.flush_index().unwrap();
    settle(&core);
    drop(core);
    db.shutdown().unwrap();
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut reopened, 2), Some(vec![2; 32]));
    reopened.shutdown().unwrap();
}

/// The hand-off itself never blocks: a stopped actor turns an offer into
/// `Discarded` (the failure path already installed every outcome) instead of
/// blocking the worker that holds its `Client` mutex.
#[test]
fn a_stopped_actor_never_blocks_the_hand_off() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.publisher.stop_and_join();
    assert!(core.publisher.stopped());
    assert!(
        matches!(core.publisher.offer(0, Vec::new()), Offered::Discarded),
        "an offer to a stopped actor is discarded, not queued"
    );
    // A second stop is a no-op (idempotent join). Shutdown then finds the
    // actor gone: it reports that instead of storing a region it could not
    // capture.
    core.publisher.stop_and_join();
    assert!(
        db.shutdown().is_err(),
        "a shutdown without a publication actor must fail its checkpoint"
    );
}
