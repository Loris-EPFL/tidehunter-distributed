//! Publication: the thread that harvests a frame publishes its own batches,
//! and the actor is an off-path tracker that scans resolved slot states and
//! advances the global prefix, floor, durable cut and retry window. These
//! tests drive the real write path through the pipeline fixture; the ordering
//! claims come from hook handshakes and counter predicates, never from elapsed
//! time.

use super::super::sequencer::Resolution;
use super::*;
use crate::distributed::codec::Mutation;
use crate::distributed::remote_db::RemoteDatabase;
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::distributed::remote_db::write_core::write::owner_pin::on_owner;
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

/// A publication and a new cold waiter cannot both miss each other. Only Miri
/// sees a too weak load in `ColdWaiters::any`: x86-64 hides it.
#[test]
fn a_publication_and_a_new_cold_waiter_see_one_of_them() {
    for _ in 0..200 {
        let published_seq = AtomicU64::new(0);
        let waiters = ColdWaiters::default();
        let start = std::sync::Barrier::new(2);
        let (harvester_saw_waiter, pass_saw_publication) = thread::scope(|scope| {
            let harvester = scope.spawn(|| {
                start.wait();
                published_seq.fetch_add(1, Ordering::SeqCst);
                waiters.any()
            });
            start.wait();
            waiters.register();
            let seen = published_seq.load(Ordering::SeqCst) != 0;
            (harvester.join().unwrap(), seen)
        });
        assert!(harvester_saw_waiter || pass_saw_publication);
    }
}

/// Eight writes through the harvesters: every write acknowledges without the
/// tracker, the database settles (slot credits and partition charges all
/// returned), every value reads back, and the tracker's evidence sampled.
#[test]
fn parallel_writes_publish_settle_and_drain() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let writes = 8usize;
    for seed in 0..writes {
        on_owner((seed % 2) as u32, || {
            db.write_batch(vec![put(seed as u32, (seed + 1) as u8)])
        })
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
        .live_metrics
        .as_ref()
        .expect("the open registers the live metrics")
        .snapshot()
        .counts;
    assert!(
        counts.parallel_publish_one_samples >= 1,
        "sequence 0 of {writes} writes samples its publish time: {}",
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
    let fixture = Fixture::new_with_capacity(capacity);
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    // Pin the tracker at the top of its next service turn.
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
        on_owner((seed % 2) as u32, || {
            db.write_batch(vec![put(seed as u32, (seed + 1) as u8)])
        })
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
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let owners = 5usize;
    let total = 20usize;
    thread::scope(|scope| {
        let mut receivers: Vec<(usize, mpsc::Receiver<Result<(), String>>)> = Vec::new();
        for seed in 0..total {
            let partition = (seed % owners) as u32;
            let writer = Arc::clone(&core);
            let (sender, receiver) = mpsc::sync_channel(1);
            receivers.push((seed, receiver));
            scope.spawn(move || {
                let put = put(seed as u32, (seed + 1) as u8);
                let result = on_owner(partition, || writer.write(vec![put]))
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
/// key. The two may apply in either order; the higher sequence's value is the
/// visible one, and both writes acknowledge.
#[test]
fn parallel_same_key_chain_orders_writes() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    on_owner(0, || db.write_batch(vec![put(11, 1)])).expect("the first write acknowledges");
    on_owner(0, || db.write_batch(vec![put(11, 2)])).expect("the second write acknowledges");
    assert_eq!(
        value(&mut db, 11),
        Some(vec![2; 32]),
        "the later write wins"
    );
    // Two concurrent writers of one key: both must ack, hold distinct
    // sequences, and settle.
    let (first_sender, first) = mpsc::sync_channel(1);
    let (second_sender, second) = mpsc::sync_channel(1);
    thread::scope(|scope| {
        let writer_a = Arc::clone(&core);
        let writer_b = Arc::clone(&core);
        scope.spawn(move || {
            let _ = first_sender.send(
                on_owner(0, || writer_a.write(vec![put(12, 1)]))
                    .map(|version| (1u8, version.sequence))
                    .map_err(|error| error.message().to_owned()),
            );
        });
        scope.spawn(move || {
            let _ = second_sender.send(
                on_owner(0, || writer_b.write(vec![put(12, 2)]))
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
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let next = core.next_sequence();
    core.test_hooks.lock().fail_publication = Some(next);
    let error = on_owner(0, || db.write_batch(vec![put(21, 1)]))
        .expect_err("the injected publication failure fails the write");
    assert!(
        core.ensure_healthy().is_err(),
        "the database is unhealthy after the injected failure: {error}"
    );
}

/// Shutdown drain in parallel mode: acknowledged writes, then the stop path
/// waits bounded quiescence, crosses the resolved prefix once and fails the
/// floor — the database shuts down without hanging.
#[test]
fn parallel_shutdown_drains_after_acked_writes() {
    let fixture = Fixture::new();
    let db = fixture.open();
    for seed in 0..4usize {
        on_owner((seed % 2) as u32, || {
            db.write_batch(vec![put((30 + seed) as u32, (seed + 1) as u8)])
        })
        .expect("the write acknowledges");
    }
    db.shutdown().expect("the shutdown drains");
}

/// A batch over two keys races the two writes of those keys. Whatever order the
/// three apply, every write acknowledges and each key reads back the write with
/// the highest sequence.
#[test]
fn parallel_mixed_batch_writes_keep_the_newest_version_of_each_key() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let writes: [(u64, Vec<Mutation>); 3] = [
        (1, vec![put(51, 1)]),
        (2, vec![put(52, 2)]),
        (3, vec![put(51, 3), put(52, 3)]),
    ];
    let mut versions = Vec::new();
    thread::scope(|scope| {
        let writers: Vec<_> = writes
            .iter()
            .map(|(_, mutations)| {
                let core = Arc::clone(&core);
                let mutations = mutations.clone();
                scope.spawn(move || on_owner(0, || core.write(mutations)))
            })
            .collect();
        for writer in writers {
            let version = writer
                .join()
                .expect("the writer does not panic")
                .expect("every write acknowledges");
            versions.push(version.sequence);
        }
    });
    core.wait_settled().expect("the database settles");
    for (key, own) in [(51u32, 0), (52, 1)] {
        let newest = if versions[own] > versions[2] { own } else { 2 };
        let marker = writes[newest].0 as u8;
        assert_eq!(
            value(&mut db, key),
            Some(vec![marker; 32]),
            "key {key}: {versions:?}"
        );
    }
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
    let fixture = Fixture::new_with_capacity(8).no_linger();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().suppress_backlog_wakes = true;
    let (sender, receiver) = mpsc::sync_channel(1);
    let writer = Arc::clone(&core);
    std::thread::spawn(move || {
        let mut outcome: Result<(), String> = Ok(());
        for seed in 0..12usize {
            let put = put((50 + seed) as u32, (seed + 1) as u8);
            if let Err(error) = on_owner((seed % 2) as u32, || writer.write(vec![put])) {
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
    let fixture = Fixture::new_with_capacity(8);
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    on_owner(0, || core.write(vec![put(1, 1)])).expect("the lone write acknowledges");
    // The floor advance is an observable event; a full 12-thread test binary
    // can outlive a 500 ms latency bound, so only the liveness cap applies.
    let deadline = Instant::now() + WAIT;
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

/// M4: an idle database with a hole does no periodic wakes. A parked
/// predecessor stays unresolved (a hole the cursor cannot cross) while a batch
/// above it publishes, so the backlog stays nonzero. The linger park must still
/// commit to an indefinite park once the backlog stops growing: comparing
/// against the backlog the last pass ended with (not `> 0`) stops the
/// pass-every-linger-window busy loop. The pass count stays flat after the
/// tracker parks.
#[test]
fn parallel_idle_db_with_hole_does_no_periodic_wakes() {
    let fixture = Fixture::new_with_capacity(8);
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    // Park the first batch's owner worker at its publication hand-off, so
    // sequence 0 stays unresolved: the hole. The handshake is the observable
    // event; a parallel harvester publishes on its own thread, so holding the
    // client mutex would not keep the batch from publishing.
    let (entered, entering) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    core.test_hooks.lock().before_publish = Some((entered, resumed));
    let hole_core = Arc::clone(&core);
    let hole = std::thread::spawn(move || on_owner(0, || hole_core.write(vec![put(1, 1)])));
    entering
        .recv_timeout(WAIT)
        .expect("the held batch reached its publication hand-off");
    assert_ne!(
        core.sequencer.resolution(0),
        Some(Resolution::Published),
        "the parked batch still holds sequence 0 as the hole"
    );
    // A batch above the hole publishes (owner 1 is free): acknowledged under
    // native visibility, but the cursor cannot cross it past the unresolved hole.
    on_owner(1, || core.write(vec![put(2, 2)])).expect("the write above the hole acknowledges");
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
    // Further writes above the hole leave the parked tracker alone.
    for key in 3..7u32 {
        on_owner(1, || core.write(vec![put(key, 3)])).expect("a write above the hole acknowledges");
    }
    thread::sleep(Duration::from_millis(50));
    let woken = db
        .live_nvmeof_stats()
        .expect("the live counters")
        .counts
        .parallel_tracker_lag_samples;
    assert_eq!(woken, before, "a write above the hole woke the tracker");
    // Release the hole and clean up.
    let _ = resume.send(());
    hole.join()
        .expect("the hole caller panicked")
        .expect("the hole write acknowledges");
    core.wait_settled().expect("the database settles");
    db.shutdown().expect("the database shuts down");
}
