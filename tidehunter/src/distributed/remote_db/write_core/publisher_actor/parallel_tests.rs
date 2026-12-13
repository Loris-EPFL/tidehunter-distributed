//! Parallel publication (`config.parallel_publication`): the thread that
//! harvests a frame publishes its own batches, and the actor is an off-path
//! tracker that scans resolved slot states and advances the global prefix,
//! floor, durable cut and retry window. These tests drive the real write path
//! through the pipeline fixture in parallel mode; the ordering claims come
//! from hook handshakes and counter predicates, never from elapsed time.

use super::*;
use crate::distributed::codec::Mutation;
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::distributed::remote_db::RemoteDatabase;
use crate::distributed::types::BatchId;
use crate::key_shape::KeySpace;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Liveness bound for hook handshakes and replies; never a latency bound.
const WAIT: Duration = Duration::from_secs(30);

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<Vec<u8>> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .expect("the read answers")
        .map(|v| v.to_vec())
}

/// Eight writes through the harvesters: every write acknowledges without the
/// tracker, the database settles (slot credits and partition charges all
/// returned), every value reads back, and the tracker's evidence sampled.
#[test]
fn parallel_writes_publish_settle_and_drain() {
    let fixture = Fixture::new().parallel();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let writes = 8usize;
    for seed in 0..writes {
        db.write_batch(
            fixture.operation((seed % 2) as u32, (seed + 1) as u64),
            vec![put(seed as u32, (seed + 1) as u8)],
        )
        .expect("the write acknowledges");
    }
    core.wait_settled()
        .expect("every slot credit and partition charge returned");
    for seed in 0..writes {
        assert_eq!(
            value(&mut db, seed as u32),
            Some(vec![(seed + 1) as u8; 32]),
            "key {seed} reads back its value"
        );
    }
    let counts = core
        .publication_counters
        .as_ref()
        .expect("the open registers the publication counters")
        .counts();
    assert!(
        counts.parallel_publish_one_samples >= writes as u64,
        "every frame sampled its publish time: {}",
        counts.parallel_publish_one_samples
    );
    assert!(
        counts.parallel_tracker_lag_samples > 0,
        "the tracker sampled its lag: {}",
        counts.parallel_tracker_lag_samples
    );
    db.shutdown().expect("the database shuts down");
}

/// The Disruptor-style reuse gate: FINALIZED is set only by the tracker's
/// crossing, so while the tracker is pinned the ring holds every live
/// generation and no slot credit returns — a slot cannot be reused before the
/// cursor crossed it. Resuming the tracker crosses all of them, the database
/// settles, and every value survived the crossing.
#[test]
fn parallel_pinned_tracker_gates_slot_reuse() {
    let capacity = 8usize;
    let fixture = Fixture::new_with_capacity(capacity).parallel();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    // Pin the tracker at the top of its next service turn, under the
    // publication lock.
    let (entered, entering) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    core.test_hooks.lock().actor_pause = Some((entered, resumed));
    core.publisher.wake();
    entering
        .recv_timeout(WAIT)
        .expect("the tracker parked at its service turn");
    // Every write acks through its own frame's harvester: the acknowledgement
    // is the slot outcome, which never waits for the tracker.
    for seed in 0..capacity {
        db.write_batch(
            fixture.operation((seed % 2) as u32, (seed + 1) as u64),
            vec![put(seed as u32, (seed + 1) as u8)],
        )
        .expect("the write acknowledges without the tracker");
    }
    // The gate holds: all `capacity` generations are live (FINALIZED unset),
    // so no slot was reclaimed. With the race this replaces, the harvesters
    // finalized each generation themselves and `reuse_next` would have run
    // past the pinned cursor.
    assert_eq!(
        core.sequencer.reuse_next(),
        0,
        "no slot reclaimed while the tracker is pinned: reuse_next moved"
    );
    assert_eq!(
        core.retained_slots(),
        capacity as u64,
        "every live generation holds its slot: {}",
        core.retained_slots()
    );
    resume.send(()).expect("the tracker resumes");
    core.wait_settled()
        .expect("the resumed tracker crosses, finalizes and settles");
    for seed in 0..capacity {
        assert_eq!(
            value(&mut db, seed as u32),
            Some(vec![(seed + 1) as u8; 32]),
            "key {seed} survived the crossing"
        );
    }
    db.shutdown().expect("the database shuts down");
}

/// Concurrent harvesters across owners: frames publish out of order on their
/// own threads; every write acks, the database settles and every value reads
/// back. The claim CAS gives each sequence exactly one publisher.
#[test]
fn parallel_concurrent_harvesters_across_owners() {
    let fixture = Fixture::new().parallel();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let owners = 5usize;
    let total = 20usize;
    thread::scope(|scope| {
        let mut receivers: Vec<(usize, mpsc::Receiver<Result<(), String>>)> = Vec::new();
        for seed in 0..total {
            let partition = (seed % owners) as u32;
            let operation = fixture.operation(partition, (seed + 1) as u64);
            let writer = Arc::clone(&core);
            let (sender, receiver) = mpsc::sync_channel(1);
            receivers.push((seed, receiver));
            scope.spawn(move || {
                let result = writer
                    .write(operation, vec![put(seed as u32, (seed + 1) as u8)], None)
                    .map(|_| ())
                    .map_err(|error| error.message().to_owned());
                let _ = sender.send(result);
            });
        }
        for (seed, receiver) in receivers {
            receiver
                .recv_timeout(WAIT)
                .expect("every write answers")
                .unwrap_or_else(|error| panic!("write {seed} failed: {error}"));
        }
    });
    core.wait_settled().expect("the database settles");
    for seed in 0..total {
        assert_eq!(
            value(&mut db, seed as u32),
            Some(vec![(seed + 1) as u8; 32]),
            "key {seed} reads back"
        );
    }
    db.shutdown().expect("the database shuts down");
}

/// Same-key order: a deterministic chain, then two concurrent writers of one
/// key. The gate serializes them by sequence; the higher sequence's value is
/// the visible one, and both writes acknowledge.
#[test]
fn parallel_same_key_chain_orders_writes() {
    let fixture = Fixture::new().parallel();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    db.write_batch(fixture.operation(0, 1), vec![put(11, 1)])
        .expect("the first write acknowledges");
    db.write_batch(fixture.operation(0, 2), vec![put(11, 2)])
        .expect("the second write acknowledges");
    assert_eq!(value(&mut db, 11), Some(vec![2; 32]), "the later write wins");
    // Two concurrent writers of one key: both must ack, hold distinct
    // sequences, and settle.
    let (first_sender, first) = mpsc::sync_channel(1);
    let (second_sender, second) = mpsc::sync_channel(1);
    thread::scope(|scope| {
        let operation_a = fixture.operation(0, 3);
        let operation_b = fixture.operation(0, 4);
        let writer_a = Arc::clone(&core);
        let writer_b = Arc::clone(&core);
        scope.spawn(move || {
            let _ = first_sender.send(
                writer_a
                    .write(operation_a, vec![put(12, 1)], None)
                    .map(|version| (1u8, version.sequence))
                    .map_err(|error| error.message().to_owned()),
            );
        });
        scope.spawn(move || {
            let _ = second_sender.send(
                writer_b
                    .write(operation_b, vec![put(12, 2)], None)
                    .map(|version| (2u8, version.sequence))
                    .map_err(|error| error.message().to_owned()),
            );
        });
    });
    let mut pairs = Vec::new();
    for receiver in [first, second] {
        let result = receiver
            .recv_timeout(WAIT)
            .expect("the same-key write answers");
        pairs.push(result.expect("the same-key write succeeds"));
    }
    pairs.sort_unstable_by_key(|(_, sequence)| *sequence);
    assert_ne!(
        pairs[0].1, pairs[1].1,
        "the two same-key writes hold distinct sequences: {:?}",
        pairs
    );
    core.wait_settled().expect("the database settles");
    assert_eq!(
        value(&mut db, 12),
        Some(vec![pairs[1].0; 32]),
        "the higher sequence's value is visible: {:?}",
        pairs
    );
}

/// Fail-stop mid-insert: a generation that won its claim and failed inside
/// the insert is swept by the failure path; the write answers with an error
/// and the database is unhealthy. No caller hangs.
#[test]
fn parallel_fail_stop_mid_insert_answers_the_write() {
    let fixture = Fixture::new().parallel();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let next = core.next_sequence();
    core.test_hooks.lock().fail_publication = Some(next);
    let error = db
        .write_batch(fixture.operation(0, 1), vec![put(21, 1)])
        .expect_err("the injected publication failure fails the write");
    assert!(
        core.ensure_healthy().is_err(),
        "the database is unhealthy after the injected failure: {error}"
    );
}

/// The abort path: `abort_allocation_parallel` installs the outcome and takes
/// the released dependents; a waiting caller reads the definite abort; the
/// cursor crosses the aborted generation and advances the prefix (the
/// crossing is also where parallel mode finalizes it).
#[test]
fn parallel_abort_crossing_advances_the_prefix() {
    let fixture = Fixture::new().parallel();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = [9; 16];
    let sequence = core.sequencer.allocate(BatchId {
        database: core.config.storage.database,
        operation,
    });
    let request = AbortRequest {
        allocation: AbortedAllocation {
            sequence,
            owner_sequence: 0,
            owner: 0,
            operation,
            records: 0,
        },
        error: LocalDbError::new("injected abort"),
        reply: mpsc::sync_channel(1).0,
    };
    let mut charges: SmallVec<[(usize, usize); 4]> = SmallVec::new();
    charges.resize(core.partition_indexes.len(), (0, 0));
    let mut work: SmallVec<[u64; 16]> = SmallVec::new();
    abort_allocation_parallel(
        &core.publisher.shared,
        &core,
        &request,
        &mut work,
        &mut charges,
    )
    .expect("the abort applies");
    assert_eq!(
        core.sequencer.resolution(sequence),
        Some(Resolution::Aborted),
        "the generation is aborted"
    );
    assert!(
        work.is_empty(),
        "the aborted generation has no dependents: {work:?}"
    );
    // The waiting caller reads the definite abort outcome.
    let version = BatchVersion {
        epoch: db.epoch(),
        sequence,
    };
    assert!(
        core.sequencer.wait(version, Instant::now() + WAIT).is_err(),
        "the abort answers the waiting caller with an error"
    );
    // The cursor crosses the abort: the prefix advances past it.
    let mut state = core.publisher.shared.state.lock();
    let mut credits = 0usize;
    advance_cursor(
        &core,
        &mut state,
        &mut credits,
        &core.publisher.shared.cursor_backlog,
    )
    .expect("the cursor crosses");
    assert_eq!(
        state.published_next,
        sequence + 1,
        "the prefix advanced past the aborted generation"
    );
    drop(state);
}

/// Shutdown drain in parallel mode: acknowledged writes, then the stop path
/// waits bounded quiescence, crosses the resolved prefix once and fails the
/// floor — the database shuts down without hanging.
#[test]
fn parallel_shutdown_drains_after_acked_writes() {
    let fixture = Fixture::new().parallel();
    let db = fixture.open();
    for seed in 0..4usize {
        db.write_batch(
            fixture.operation((seed % 2) as u32, (seed + 1) as u64),
            vec![put((30 + seed) as u32, (seed + 1) as u8)],
        )
        .expect("the write acknowledges");
    }
    db.shutdown().expect("the shutdown drains");
}

/// A batch carrying two keys of two separately written keys has two
/// predecessors: each predecessor's resolution re-runs it through the
/// worklist, and the claim CAS gives the publish exactly one winner — a
/// double-pushed dependent loses the second claim quietly. Whichever
/// interleaving the harvesters produce, every write acks, the database
/// settles and every key reads back.
#[test]
fn parallel_mixed_batch_dependents_publish_once() {
    let fixture = Fixture::new().parallel();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let (a_sender, a) = mpsc::sync_channel(1);
    let (b_sender, b) = mpsc::sync_channel(1);
    let (m_sender, m) = mpsc::sync_channel(1);
    thread::scope(|scope| {
        let operation_a = fixture.operation(0, 1);
        let operation_b = fixture.operation(0, 2);
        let operation_mixed = fixture.operation(0, 3);
        let writer_a = Arc::clone(&core);
        let writer_b = Arc::clone(&core);
        let writer_m = Arc::clone(&core);
        scope.spawn(move || {
            let _ = a_sender.send(
                writer_a
                    .write(operation_a, vec![put(51, 1)], None)
                    .map(|_| ())
                    .map_err(|error| error.message().to_owned()),
            );
        });
        scope.spawn(move || {
            let _ = b_sender.send(
                writer_b
                    .write(operation_b, vec![put(52, 2)], None)
                    .map(|_| ())
                    .map_err(|error| error.message().to_owned()),
            );
        });
        scope.spawn(move || {
            let _ = m_sender.send(
                writer_m
                    .write(operation_mixed, vec![put(51, 3), put(52, 4)], None)
                    .map(|_| ())
                    .map_err(|error| error.message().to_owned()),
            );
        });
    });
    for (name, receiver) in [("a", a), ("b", b), ("mixed", m)] {
        receiver
            .recv_timeout(WAIT)
            .expect("every write answers")
            .unwrap_or_else(|error| panic!("the {name} write failed: {error}"));
    }
    core.wait_settled().expect("the database settles");
    for key in [51u32, 52] {
        assert!(
            value(&mut db, key).is_some(),
            "key {key} reads back after the mixed batch"
        );
    }
    db.shutdown().expect("the database shuts down");
}

/// `global_prefix` visibility with parallel publication: the acknowledgement
/// waits for the tracker's floor advance, so an acked write is readable —
/// the earlier contract, unchanged by where the prefix advances.
#[test]
fn parallel_global_prefix_ack_waits_the_floor() {
    let fixture = Fixture::new().parallel().global_prefix();
    let mut db = fixture.open();
    db.write_batch(fixture.operation(0, 1), vec![put(41, 1)])
        .expect("the write acknowledges");
    assert_eq!(
        value(&mut db, 41),
        Some(vec![1; 32]),
        "the acknowledged write reads back"
    );
    let core = Arc::clone(&db.core);
    core.wait_settled().expect("the database settles");
    db.shutdown().expect("the database shuts down");
}

/// The gating wake (design condition iii): with the backlog wakes suppressed
/// the tracker sleeps and the capacity-8 ring fills; the write path's
/// ring-occupancy pre-wake still forces tracker passes, so all twelve writes
/// acknowledge and the database settles. Without the pre-wake the ninth
/// write would block on the admission slot budget forever — the tracker
/// never wakes, the cursor never crosses, and no slot credit returns.
#[test]
fn parallel_gating_wake_prevents_slot_reuse_deadlock() {
    // Zero the linger window: the timed park would otherwise also drive tracker
    // passes and mask the ring-occupancy pre-wake this test isolates.
    let fixture = Fixture::new_with_capacity(8).parallel().no_linger();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().suppress_backlog_wakes = true;
    let operations: Vec<[u8; 16]> = (0..12usize)
        .map(|seed| fixture.operation((seed % 2) as u32, (seed + 1) as u64))
        .collect();
    let (sender, receiver) = mpsc::sync_channel(1);
    let writer = Arc::clone(&core);
    std::thread::spawn(move || {
        let mut outcome: Result<(), String> = Ok(());
        for (seed, operation) in operations.iter().enumerate() {
            if let Err(error) =
                writer.write(*operation, vec![put((50 + seed) as u32, (seed + 1) as u8)], None)
            {
                outcome = Err(error.message().to_owned());
                break;
            }
        }
        let _ = sender.send(outcome);
    });
    let result = receiver.recv_timeout(WAIT).expect(
        "the writes acknowledge: without the gating wake the ninth write blocks forever on the admission budget",
    );
    assert!(result.is_ok(), "the writes failed: {result:?}");
    core.wait_settled()
        .expect("the database settles after the gated writes");
    for seed in 0..12usize {
        assert_eq!(
            value(&mut db, (50 + seed) as u32),
            Some(vec![(seed + 1) as u8; 32]),
            "key {} reads back its value",
            50 + seed
        );
    }
    db.shutdown().expect("the shutdown drains");
}

/// M4 bounded staleness: a lone write on an idle parallel database advances
/// the published floor within a bounded time with no cold waiter registered.
/// Capacity 8 puts the backlog wake threshold at 2, so the single write never
/// reaches it: the floor advances through the tracker's linger park (or, once
/// parked, the harvester's CAS wake), not the batch wake.
#[test]
fn parallel_lone_write_advances_floor_without_waiter() {
    let fixture = Fixture::new_with_capacity(8).parallel();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.write(fixture.operation(0, 1), vec![put(1, 1)], None)
        .expect("the lone write acknowledges");
    let deadline = Instant::now() + Duration::from_millis(500);
    while core.published_next() < 1 {
        assert!(
            Instant::now() < deadline,
            "the lone write did not advance the floor within the bound"
        );
        thread::yield_now();
    }
    core.wait_settled().expect("the database settles");
    db.shutdown().expect("the database shuts down");
}

/// M4: an idle database with a hole does no periodic wakes. A held predecessor
/// keeps its batch Allocated (a hole the cursor cannot cross) while a batch
/// above it publishes, so the backlog stays nonzero. The linger park must still
/// commit to an indefinite park once the backlog stops growing: comparing
/// against the backlog the last pass ended with (not `> 0`) stops the
/// pass-every-linger-window busy loop. The pass count stays flat after the
/// tracker parks.
#[test]
fn parallel_idle_db_with_hole_does_no_periodic_wakes() {
    let fixture = Fixture::new_with_capacity(8).parallel();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    // Hold owner 0 so its batch stays Allocated: the hole.
    let held_client = Arc::clone(&db.core.clients[0].client);
    let held = held_client.lock();
    let hole_core = Arc::clone(&core);
    let hole_op = fixture.operation(0, 1);
    let hole = std::thread::spawn(move || {
        let _ = hole_core.write(hole_op, vec![put(1, 1)], None);
    });
    // Wait for the hole to exist (the held batch is allocated, sequence 0).
    let deadline = Instant::now() + WAIT;
    while core.sequencer.resolution(0) != Some(Resolution::Allocated) {
        assert!(Instant::now() < deadline, "the held batch never allocated");
        thread::yield_now();
    }
    // A batch above the hole publishes (owner 1 is free): acknowledged under
    // native visibility, but the cursor cannot cross it past the Allocated hole.
    core.write(fixture.operation(1, 2), vec![put(2, 2)], None)
        .expect("the write above the hole acknowledges");
    // Wait for the tracker to park indefinitely: the linger elapsed with the
    // backlog stable, so no new work arrived to justify another pass.
    let deadline = Instant::now() + WAIT;
    while core.publisher.shared.park_state.load(Ordering::SeqCst) != PARK_STATE_INDEFINITELY {
        assert!(Instant::now() < deadline, "the tracker never parked");
        thread::yield_now();
    }
    // The pass count must stay flat across several linger windows: a busy loop
    // would synthesize a wake and run a pass every ~200us behind the hole.
    let before = db
        .live_nvmeof_stats()
        .expect("the live counters")
        .counts
        .parallel_tracker_lag_samples;
    thread::sleep(Duration::from_millis(50));
    let after = db
        .live_nvmeof_stats()
        .expect("the live counters")
        .counts
        .parallel_tracker_lag_samples;
    assert_eq!(
        after, before,
        "the idle database with a hole woke periodically"
    );
    // Release the hole and clean up.
    drop(held);
    let _ = hole.join();
    db.shutdown().expect("the database shuts down");
}

/// Two publishers may attempt one durable generation before either claims it:
/// the owner thread publishes a frame inline and the tracker re-publishes the
/// same sequence, and both run the dependency gate first. The gate must record
/// one edge, because the publication worklist bounds a pass by the admitted
/// window assuming one edge per generation; a duplicate edge makes a fully
/// dependent window pop more sequences than the window holds and fail-stops/// The publication gate re-checks its predecessor under that predecessor's
/// guard. The re-check must be generation aware: a resolved sequence whose slot
/// was recycled reads `None` from `resolution` (the slot now names another
/// generation) but `resolved` must report it resolved, because a newer
/// generation proves the sequence returned its credit. This pins the predicate
/// the gate depends on.
#[test]
fn a_recycled_slot_proves_its_previous_generation_resolved() {
    let sequencer = crate::distributed::remote_db::write_core::sequencer::Sequencer::new(1);
    let first = sequencer.allocate(BatchId {
        database: [1; 16],
        operation: 1,
    });
    sequencer
        .transition(first, Resolution::Allocated, Resolution::Durable)
        .expect("durable");
    sequencer
        .transition(first, Resolution::Durable, Resolution::Published)
        .expect("published");
    assert!(sequencer.resolved(first), "the published generation resolved");
    // Recycle the only slot with a newer generation.
    let second = sequencer.allocate(BatchId {
        database: [1; 16],
        operation: 2,
    });
    assert_eq!(second, first + 1);
    assert_eq!(
        sequencer.resolution(first),
        None,
        "a recycled slot names no state for the previous generation"
    );
    assert!(
        sequencer.resolved(first),
        "the newer generation proves the previous one resolved"
    );
}

/// A wide, fully dependent window. Four generations each hold one of four keys
/// and are queued without waiting for publication, then one batch writes all
/// four keys: its predecessors are four distinct unresolved generations, so the
/// publication worklist pops it once per predecessor (each pop re-parks it on
/// the next unresolved one) before it publishes. The work bound is expressed in
/// those dependency edges, so the window must publish without a fail-stop and
/// the pop high-water mark must stay inside `capacity * max_operations`.
///
/// The test does not force every re-park into one pass (the workers publish as
/// they harvest); it checks the invariant the bound promises on a window that
/// carries the maximum number of dependency edges the configuration allows.
#[test]
fn a_wide_dependent_window_publishes_within_the_edge_bound() {
    let fixture = Fixture::new_with_capacity(8).parallel();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let mut queued = Vec::new();
    for key in 1..=4u32 {
        queued.push(
            core.submit(fixture.operation(0, u64::from(key)), vec![put(key, 1)])
                .expect("the generation is queued"),
        );
    }
    queued.push(
        core.submit(
            fixture.operation(0, 9),
            (1..=4u32).map(|key| put(key, 2)).collect(),
        )
        .expect("the dependent batch is queued"),
    );
    core.wait_settled().expect("every generation settles");
    for sequence in 0..queued.len() as u64 {
        assert_eq!(
            core.sequencer.resolution(sequence),
            Some(super::super::sequencer::Resolution::Published),
            "generation {sequence} published"
        );
    }
    let capacity = core.sequencer.capacity();
    let members = usize::try_from(core.config.storage.batch_limits.max_operations).unwrap();
    let (pops, published, stalled) = core.publication_pops();
    // A pass may publish generations that other callers admit while it runs,
    // so neither its pops nor its publications are bounded by the window. The
    // invariant is the stall: a run of pops that publish nothing can only walk
    // dependency edges, and a generation has at most one edge per member key.
    let bound = capacity.saturating_mul(members.max(1));
    assert!(
        stalled <= bound,
        "pops {pops} published {published} stalled {stalled} inside the edge bound {bound}"
    );
    for key in 1..=4u32 {
        assert_eq!(value(&mut db, key), Some(vec![2; 32]), "key {key} is visible");
    }
    db.shutdown().expect("the database shuts down");
}
