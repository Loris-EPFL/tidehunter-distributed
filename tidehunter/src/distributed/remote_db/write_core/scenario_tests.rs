//! Option-D scenarios driven through the real caller, owner-worker and
//! publication paths of a five-owner mTLS fixture. Ordering comes from
//! one-shot test hooks and condition predicates, never from elapsed time. The
//! caller-timeout case arms a one-shot expired deadline: resolution is held by
//! a hook until after the caller returned, so the caller observes the timeout
//! without waiting for a clock.

mod actor;
mod crash_cut;
mod fast_path;
mod visibility;

use super::core::WriteCore;
use super::sequencer::Resolution;
use super::write::Retried;
use super::write::second_owner;
use crate::cell::CellId;
use crate::distributed::codec::Mutation;
use crate::distributed::remote_db::RemoteDatabase;
use crate::distributed::remote_db::concurrent::AdmissionCharges;
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::distributed::remote_db::pipeline_tests::wait_publication_tails;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::{BatchId, BatchVersion};
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::{Duration, Instant};

/// Liveness guard for hook handshakes and results; never a latency bound.
const WAIT: Duration = Duration::from_secs(30);

type Hook = (mpsc::SyncSender<()>, mpsc::Receiver<()>);

/// A one-shot pause: install `hook`, receive on `entered`, send on `resume`.
/// Dropping `resume` (for example on a failed assertion) unblocks the hook.
fn gate() -> (Hook, mpsc::Receiver<()>, mpsc::SyncSender<()>) {
    let (entered, entering) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    ((entered, resumed), entering, resume)
}

/// Runs `run` on a thread and returns its result channel. The thread drops its
/// `Arc` before it sends the result: a test that has received the result and
/// drops its own handle then holds the last reference, so the native database
/// lock is released before the test reopens the fixture (a clone dropped after
/// the send would race that reopen with `EAGAIN` on the lock).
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

/// Terminal charges returned so far; every allocated version owes one batch,
/// returned once.
fn returned(core: &WriteCore) -> usize {
    let hooks = core.test_hooks.lock();
    let returns = &hooks.terminal_returns;
    assert!(
        returns.iter().all(|&(_, batches)| batches == 1),
        "{returns:?}"
    );
    returns.len()
}

/// A single in-flight frame per owner, so a held completion holds the owner.
fn hold_owner_fixture() -> Fixture {
    Fixture::new_with_config(128, shape(), 2, |config| {
        config.live_nvme.leased_write_window = Some(1);
        config.frame_packing = Some(crate::distributed::remote_db::FramePacking::Off);
    })
}

/// No charge of a terminal generation is left.
fn assert_partition_charges_returned(core: &WriteCore) {
    let charges = core.admission.charges();
    assert_eq!(
        (
            charges.partition_batches,
            charges.partition_records,
            charges.partition_bytes
        ),
        (0, 0, 0),
        "{charges:?}"
    );
}

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}

/// A rejected non-blocking submit must leave every dimension unchanged.
/// Publication returns index/partition charges after waking its caller, so
/// first wait until only unpublished generations still hold a partition batch.
/// The caller must also quiesce publications that can still return charges:
/// a generation that resolves during the check would change the dimensions
/// under the comparison.
fn assert_capacity_rejected(core: &Arc<WriteCore>, operation: [u8; 16], key: u32) {
    wait_for("publication releases settled", || {
        core.admission.charges().partition_batches == core.unresolved_slots()
    });
    let next = core.next_sequence();
    let charges = core.admission.charges();
    let error = core.submit(operation, vec![put(key, 0)]).unwrap_err();
    assert!(
        error.message().contains("admission capacity reached"),
        "{error}"
    );
    assert_eq!(core.next_sequence(), next);
    assert_eq!(core.admission.charges(), charges);
    core.ensure_healthy().unwrap();
}

#[test]
fn ring_wrap_under_full_slot_credits_waits_for_release_and_resolution() {
    const CAPACITY: u64 = 4;
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.max_pending_batches = CAPACITY as usize;
        config.fixed_window = true;
    });
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    // Sequence 0: published, caller paused before its release.
    let (hook, releasing, resume_release) = gate();
    core.test_hooks.lock().before_release = Some(hook);
    let unreleased = spawn_write(&core, fixture.operation(0, 0), vec![put(0, 0)]);
    releasing.recv_timeout(WAIT).unwrap();
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Published));
    // Sequence 1: caller released at return, owner 1 publication paused.
    let (hook, publishing, resume_publish) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    assert_eq!(
        core.submit(fixture.operation(1, 1), vec![put(1, 1)])
            .unwrap(),
        version(&core, 1)
    );
    publishing.recv_timeout(WAIT).unwrap();
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Ready));
    // Sequences 2 and 3 publish and release; every slot grant is now held.
    for seed in 2..CAPACITY {
        assert_eq!(
            core.submit(fixture.operation(0, seed), vec![put(seed as u32, 1)])
                .unwrap(),
            version(&core, seed)
        );
        // `submit`: an acknowledged write would wait for the held floor below.
        wait_for("batch published beyond the held floor", || {
            core.publication_settled(seed)
        });
    }
    let stale_receipt = core.durable_receipt(2).unwrap();
    assert_eq!(core.sequencer.reuse_next(), 0);
    // Sequences 0, 2 and 3 return their requests after their publication.
    wait_for("only sequence 1 is unfinished", || {
        core.admission.charges().partition_batches == 1
    });
    let charges = core.admission.charges();
    assert_eq!((charges.slots, charges.requests), (CAPACITY as usize, 1));
    // Only sequence 1 holds a request and bytes; the slot dimension alone
    // rejects.
    let overflow = fixture.operation(0, 100);
    assert_capacity_rejected(&core, overflow, 100);
    assert_eq!(core.sequencer.generation(0), Some(0));
    assert_eq!(core.sequencer.generation(1), Some(1));

    let blocked = spawn_write(&core, overflow, vec![put(100, 100)]);
    wait_for("full-credit writer parked in admission", || {
        core.admission.queued_waiters() == 1
    });
    resume_release.send(()).unwrap();
    assert_eq!(
        unreleased.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0)
    );
    // Only sequence 0's slot returned; the parked writer reuses it. Its
    // acknowledgement waits for the held prefix (sequence 1), so the reuse is
    // observed from the sequencer; the result follows the publication below.
    wait_for("parked writer reused sequence 0's slot", || {
        core.sequencer.generation(0) == Some(CAPACITY)
    });
    assert_eq!(core.sequencer.reuse_next(), 1);
    assert_eq!(core.sequencer.generation(0), Some(CAPACITY));
    assert_eq!(core.sequencer.generation(1), Some(1));
    assert!(core.is_published(version(&core, 0)));
    assert_eq!(core.admission.charges().slots, CAPACITY as usize);
    // The reused generation publishes on its own worker and briefly still
    // holds its charges. Wait for that release, after which only sequence 1's
    // remain:
    // the rejection check compares every admission dimension, so a publication
    // still in flight would change them under it.
    wait_for(
        "the reused generation publishes and returns its charges",
        || {
            let charges = core.admission.charges();
            charges.requests == 1 && charges.partition_batches == 1
        },
    );
    // The released-but-unresolved generation still pins its slot.
    assert_capacity_rejected(&core, fixture.operation(0, 101), 101);

    resume_publish.send(()).unwrap();
    core.wait_settled().unwrap();
    // The parked writer's acknowledgement waited for sequence 1's publication.
    assert_eq!(
        blocked.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, CAPACITY)
    );
    assert_eq!(core.published_next(), CAPACITY + 1);
    assert_eq!(core.sequencer.reuse_next(), CAPACITY + 1);

    // Several wraps with every slot contended, alternating owners and a
    // same-key chain in each round.
    let mut seen: HashSet<u64> = (0..=CAPACITY).collect();
    for round in 0..4u64 {
        let barrier = Arc::new(Barrier::new(CAPACITY as usize));
        let results: Vec<_> = (0..CAPACITY)
            .map(|index| {
                let seed = 200 + round * 16 + index;
                let operation = fixture.operation((index % 2) as u32, seed);
                let key = if index < 2 { 300 } else { seed as u32 };
                let barrier = Arc::clone(&barrier);
                spawn(&core, move |core| {
                    barrier.wait();
                    core.write(operation, vec![put(key, index as u8)], None)
                })
            })
            .collect();
        for result in results {
            let version = result.recv_timeout(WAIT).unwrap().unwrap();
            assert_eq!(version.epoch, core.epoch);
            assert!(
                seen.insert(version.sequence),
                "duplicate sequence {}",
                version.sequence
            );
        }
        core.wait_settled().unwrap();
    }
    let next = core.next_sequence();
    assert_eq!(next, CAPACITY + 1 + 4 * CAPACITY);
    assert_eq!(seen, (0..next).collect());
    // Each owner formed its generations in strictly increasing global order,
    // and every allocated sequence was formed exactly once.
    let mut formed = Vec::new();
    for worker in &core.clients {
        let sequences: Vec<u64> = worker
            .accounting
            .formed_groups
            .lock()
            .iter()
            .flatten()
            .copied()
            .collect();
        assert!(
            sequences.windows(2).all(|pair| pair[0] < pair[1]),
            "owner order {sequences:?}"
        );
        formed.extend(sequences);
    }
    formed.sort_unstable();
    assert_eq!(formed, (0..next).collect::<Vec<_>>());
    // Every slot credit returned exactly once; an over-return would have
    // failed the core with a release-exceeds-charge error.
    let charges = core.admission.charges();
    assert_eq!((charges.requests, charges.bytes, charges.slots), (0, 0, 0));
    core.ensure_healthy().unwrap();

    // Generation checks: a retired sequence has no outcome or receipt.
    let stale = version(&core, 0);
    let error = core.sequencer.wait(stale, Instant::now()).unwrap_err();
    assert_eq!(error.uncertain_version, Some(stale));
    assert!(error.message().contains("generation changed"), "{error}");
    assert!(core.durable_receipt(2).is_none());
    assert!(core.pending_encoded_len(2).is_none());
    // A stale receipt for a retired generation fail-stops; it never becomes
    // the outcome of the generation now occupying that slot.
    let current = (0..next)
        .rev()
        .find(|sequence| sequence % CAPACITY == 2)
        .unwrap();
    core.on_durable(
        fixture.config.endpoints[0].partition,
        vec![(2, stale_receipt)],
    );
    // The hand-off is asynchronous: the actor validates the receipt and
    // fail-stops on its own thread.
    wait_for("the stale receipt fail-stops the authority", || {
        core.ensure_healthy().is_err()
    });
    assert!(
        core.first_failure
            .get()
            .unwrap()
            .contains("receipt outside active admission window")
    );
    assert_eq!(
        core.sequencer.resolution(current),
        Some(Resolution::Published)
    );
    let expected = version(&core, current);
    assert!(matches!(
        &core.sequencer.slot(current).data.lock().outcome,
        Some(Ok(outcome)) if *outcome == expected
    ));
    drop(core);
    assert!(db.shutdown().is_err());
}

#[test]
fn caller_timeout_then_late_resolution_reuses_only_after_both() {
    const CAPACITY: u64 = 4;
    // The caller deadline is the configured timeout in production. Here the
    // next caller's deadline is armed already expired and resolution is held by
    // a hook until after the caller returned, so the caller observes the
    // timeout without a wall-clock delay; the rest of the test keeps the
    // fixture's progress bound, which is a hang guard for real publication.
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("write-core-caller-timeout").unwrap(),
        2,
        128,
        shape(),
        2,
        |config| {
            config.max_pending_batches = CAPACITY as usize;
            config.fixed_window = true;
        },
        |_| {},
    );
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(0, 1);
    let (hook, publishing, resume) = gate();
    {
        let mut hooks = core.test_hooks.lock();
        hooks.before_publish = Some(hook);
        hooks.expire_next_write_deadline = true;
    }
    let caller = spawn_write(&core, operation, vec![put(1, 1)]);
    publishing.recv_timeout(WAIT).unwrap();
    let original = version(&core, 0);
    let error = caller.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(original));
    assert!(
        error.message().contains("not resolved before deadline"),
        "{error}"
    );
    // A caller timeout is not fail-stop. The unresolved generation keeps its
    // request, bytes, slot and in-flight ownership until its terminal state.
    core.ensure_healthy().unwrap();
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Ready));
    let charges = core.admission.charges();
    assert_eq!((charges.requests, charges.slots), (1, 1));
    assert!(charges.bytes > 0, "{charges:?}");
    assert_eq!(core.in_flight.len(), 1);
    for seed in 1..CAPACITY {
        assert_eq!(
            core.submit(
                fixture.operation(1, 10 + seed),
                vec![put(10 + seed as u32, 1)]
            )
            .unwrap(),
            version(&core, seed)
        );
    }
    wait_for("later batches published beyond the unresolved head", || {
        (1..CAPACITY).all(|seed| core.publication_settled(seed))
    });
    assert_eq!(core.published_next(), 0);
    assert_eq!(core.sequencer.reuse_next(), 0);
    assert_capacity_rejected(&core, fixture.operation(1, 20), 20);
    assert_eq!(core.sequencer.generation(0), Some(0));

    resume.send(()).unwrap();
    core.wait_settled().unwrap();
    assert!(core.is_published(original));
    assert_eq!(core.published_next(), CAPACITY);
    assert_eq!(core.sequencer.reuse_next(), CAPACITY);
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    // The same id and payload obtain the original version; a changed payload
    // conflicts. Neither allocates.
    assert_eq!(
        core.write(operation, vec![put(1, 1)], None).unwrap(),
        original
    );
    let error = core.write(operation, vec![put(1, 9)], None).unwrap_err();
    assert!(
        error.message().contains("retry changed original batch"),
        "{error}"
    );
    assert_eq!(core.next_sequence(), CAPACITY);
    // Release and resolution both hold: the slot is reused by a new generation.
    assert_eq!(
        core.write(fixture.operation(1, 21), vec![put(21, 1)], None)
            .unwrap(),
        version(&core, CAPACITY)
    );
    assert_eq!(core.sequencer.generation(0), Some(CAPACITY));
    assert!(core.is_published(original));
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    core.ensure_healthy().unwrap();
    drop(core);
    db.flush_index().unwrap();
    db.shutdown().unwrap();
}

#[test]
fn concurrent_first_writes_of_one_id_allocate_once() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(0, 1);
    let batch = vec![put(1, 1), put(2, 1)];
    // The late writer missed both owners and holds a first-write grant.
    let (hook, granted, resume_granted) = gate();
    core.test_hooks.lock().after_grant = Some(hook);
    let late = spawn_write(&core, operation, batch.clone());
    granted.recv_timeout(WAIT).unwrap();
    let charges = core.admission.charges();
    assert_eq!(charges.slots, 1);
    assert_eq!(core.in_flight.len(), 0);
    // The winner allocates sequence 0 and is held before publication.
    let (hook, publishing, resume_publish) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let winner = spawn_write(&core, operation, batch.clone());
    publishing.recv_timeout(WAIT).unwrap();
    let original = version(&core, 0);
    assert_eq!(core.next_sequence(), 1);
    let error = core.write(operation, vec![put(1, 9)], None).unwrap_err();
    assert!(
        error.message().contains("retry changed original batch"),
        "{error}"
    );

    resume_granted.send(()).unwrap();
    // The late writer replans as a retry: it returns its slot, keeps only its
    // request credit, and observes the winner's in-flight generation.
    wait_for("late first writer replanned as a retry", || {
        let charges = core.admission.charges();
        charges.requests == 2 && charges.slots == 1 && core.in_flight.len() == 1
    });
    assert_eq!(core.next_sequence(), 1);
    resume_publish.send(()).unwrap();
    assert_eq!(winner.recv_timeout(WAIT).unwrap().unwrap(), original);
    assert_eq!(late.recv_timeout(WAIT).unwrap().unwrap(), original);
    core.wait_settled().unwrap();
    assert_eq!(core.next_sequence(), 1);
    // One published generation: its in-flight entry is retired and the retry
    // window answers the id from now on.
    assert_eq!(core.in_flight.len(), 0);
    assert_eq!(
        core.lookup_receipt(operation).unwrap().unwrap().version,
        original
    );
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![1; 32]));
    drop(core);
    db.flush_index().unwrap();
    db.shutdown().unwrap();
}

/// A retry of an admitted but unpublished id answers with its recorded
/// version through `submit` and `submit_many`, allocates nothing and charges
/// no slot, and a changed payload is still refused (the tip contract,
/// `plan.identity.is_some()` at c97de76b). A retry that allocated a second
/// generation would apply a stale value over a later write of the same key.
#[test]
fn retry_of_an_unpublished_id_returns_its_version_without_allocating() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(0, 1);
    let batch = vec![put(1, 1)];
    // The publisher is held before it publishes, so the id stays in flight.
    let (hook, publishing, resume_publish) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let original = core.submit(operation, batch.clone()).unwrap();
    publishing.recv_timeout(WAIT).unwrap();
    assert_eq!(core.in_flight.len(), 1, "the id is admitted, not published");
    let slots = core.admission.charges().slots;
    let admitted = db.stats().admitted_batches;
    assert_eq!(core.submit(operation, batch.clone()).unwrap(), original);
    assert_eq!(
        core.submit_many(&[(operation, batch.clone())]).unwrap(),
        vec![original]
    );
    assert_eq!(core.next_sequence(), 1, "a retry allocates no sequence");
    assert_eq!(core.in_flight.len(), 1);
    assert_eq!(
        core.admission.charges().slots,
        slots,
        "a retry charges no slot"
    );
    assert_eq!(db.stats().admitted_batches, admitted);
    let error = core.submit(operation, vec![put(1, 9)]).unwrap_err();
    assert!(
        error.message().contains("retry changed original batch"),
        "{error}"
    );
    assert_eq!(core.next_sequence(), 1, "a refused retry allocates nothing");
    resume_publish.send(()).unwrap();
    core.wait_settled().unwrap();
    wait_publication_tails(&core, 1);
    assert_eq!(core.next_sequence(), 1);
    assert_eq!(core.in_flight.len(), 0);
    assert_eq!(
        core.lookup_receipt(operation).unwrap().unwrap().version,
        original
    );
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    drop(core);
    db.flush_index().unwrap();
    db.shutdown().unwrap();
}

/// PR #63 P1, re-expressed for retry-window plus in-flight ownership: caller A
/// misses both owners and is held after its first-write grant. Caller B then
/// allocates the same operation and publishes it, and a snapshot stores the
/// window. A's stale miss must not allocate a second version: the
/// authoritative probe inside A's allocation section sees B's receipt,
/// replans as a retry, and returns B's outcome — or the conflict error when its
/// batch differs. Without that probe A allocates sequence 1 and overwrites a
/// newer value with an older payload.
#[test]
fn stale_miss_revalidates_against_the_retry_window() {
    for same_batch in [true, false] {
        let fixture = Fixture::new();
        let mut db = fixture.open();
        let core = Arc::clone(&db.core);
        let operation = fixture.operation(0, 1);
        let original = vec![put(1, 1), put(2, 1)];
        let late_batch = if same_batch {
            original.clone()
        } else {
            vec![put(1, 9)]
        };
        let (hook, granted, resume) = gate();
        core.test_hooks.lock().after_grant = Some(hook);
        let late = spawn_write(&core, operation, late_batch);
        granted.recv_timeout(WAIT).unwrap();
        let winner = core.write(operation, original, None).unwrap();
        assert_eq!(winner, version(&core, 0));
        core.flush_index().unwrap();
        // The winner is published: no in-flight owner remains and the retry
        // window is the only owner of its id, before and after the snapshot.
        assert_eq!(core.in_flight.len(), 0);
        assert_eq!(
            core.lookup_receipt(operation).unwrap().unwrap().version,
            winner
        );
        assert_eq!(core.next_sequence(), 1);

        resume.send(()).unwrap();
        let result = late.recv_timeout(WAIT).unwrap();
        if same_batch {
            assert_eq!(result.unwrap(), winner);
        } else {
            let error = result.unwrap_err();
            assert!(
                error.message().contains("retry changed original batch"),
                "{error}"
            );
            assert_eq!(error.uncertain_version, None);
        }
        // A stale miss never allocates: the winner's version stays unique.
        assert_eq!(core.next_sequence(), 1);
        core.ensure_healthy().unwrap();
        core.wait_settled().unwrap();
        assert_eq!(core.admission.charges(), AdmissionCharges::default());
        assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
        assert_eq!(value(&mut db, 2), Some(vec![1; 32]));
        drop(core);
        db.shutdown().unwrap();
    }
}

/// A retry for a version of another epoch is already authoritative: the epoch
/// that produced it is closed, so its outcome is not re-derived here.
#[test]
fn a_retry_for_another_epoch_is_answered_as_published() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let other = BatchVersion {
        epoch: core.epoch + 1,
        sequence: 3,
    };
    assert_eq!(
        core.wait_retry([7; 16], other, Instant::now() + WAIT)
            .unwrap(),
        Retried::Published(other)
    );
    drop(core);
    db.shutdown().unwrap();
}

/// The two answers a reused slot can give, asserted where the code lives:
/// a published id is answered from the retry window without a second write, and
/// an id the window no longer holds **re-applies** — the only answer in this
/// design that makes the engine write another batch for one operation id, so a
/// future window-size change cannot silently turn it into `Published`.
#[test]
fn a_reused_slot_answers_from_the_window_or_reapplies() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.max_pending_batches = 2;
        config.fixed_window = true;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let published = fixture.operation(0, 1);
    assert_eq!(
        core.write(published, vec![put(1, 1)], None).unwrap(),
        version(&core, 0)
    );
    assert_eq!(
        core.write(fixture.operation(1, 2), vec![put(2, 1)], None)
            .unwrap(),
        version(&core, 1)
    );
    // Both slots released and resolved, so sequence 2 reuses slot 0.
    core.wait_settled().unwrap();
    assert_eq!(
        core.write(fixture.operation(0, 3), vec![put(3, 1)], None)
            .unwrap(),
        version(&core, 2)
    );
    assert_eq!(core.sequencer.generation(0), Some(2));
    let deadline = Instant::now() + WAIT;
    assert_eq!(
        core.wait_retry(published, version(&core, 0), deadline)
            .unwrap(),
        Retried::Published(version(&core, 0))
    );
    assert_eq!(
        core.wait_retry([9; 16], version(&core, 0), deadline)
            .unwrap(),
        Retried::Reapply
    );
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    drop(core);
    db.shutdown().unwrap();
}

/// A retry waiting on an original whose encoding fails after allocation sees
/// an uncertain outcome and fail-stops with it; no fresh version is allocated
/// and no retry path re-applies a generation that may own a version.
#[test]
fn an_encoding_failure_after_allocation_fail_stops_the_waiting_retry() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(1, 1);
    let (hook, encoding, resume) = gate();
    {
        let mut hooks = core.test_hooks.lock();
        hooks.fail_prepared_operation = Some(operation);
        hooks.before_preparation = Some(hook);
    }
    let first = spawn_write(&core, operation, vec![put(4, 1)]);
    encoding.recv_timeout(WAIT).unwrap();
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Allocated));
    // The retry observes the in-flight owner and waits on that generation.
    let retry = spawn_write(&core, operation, vec![put(4, 1)]);
    wait_for("retry admitted against the in-flight generation", || {
        core.admission.charges().requests == 2
    });
    resume.send(()).unwrap();
    let first_error = first.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(
        first_error
            .message()
            .contains("injected caller encoding failure"),
        "{first_error}"
    );
    assert_eq!(first_error.uncertain_version, Some(version(&core, 0)));
    let retry_error = retry.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(
        retry_error
            .message()
            .contains("injected caller encoding failure"),
        "the retry sees the failed authority instead of re-applying: {retry_error}"
    );
    assert_eq!(
        retry_error.uncertain_version,
        Some(version(&core, 0)),
        "the retry reports the uncertain generation, not a fresh version: {retry_error}"
    );
    assert_eq!(core.next_sequence(), 1);
    assert!(core.ensure_healthy().is_err());
    assert!(
        db.get(KeySpace(0), &4u32.to_be_bytes()).is_err(),
        "reads stay poisoned after fail-stop"
    );
    drop(core);
    assert!(db.shutdown().is_err());
}

#[test]
fn sequence_zero_flush_checkpoint_and_publication_wait() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    assert_eq!(
        (
            core.next_sequence(),
            core.published_next(),
            core.sequencer.reuse_next()
        ),
        (0, 0, 0)
    );
    // Exclusive bounds: every control operation sees the empty prefix.
    core.wait_published_before(0).unwrap();
    core.drain().unwrap();
    core.flush_durable().unwrap();
    core.flush_index().unwrap();
    core.flush_index().unwrap();
    assert_eq!(
        (
            core.next_sequence(),
            core.published_next(),
            core.sequencer.reuse_next()
        ),
        (0, 0, 0)
    );
    assert_eq!(core.admission.charges(), AdmissionCharges::default());

    let operation = fixture.operation(0, 1);
    let (hook, publishing, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let first = spawn_write(&core, operation, vec![put(1, 1)]);
    publishing.recv_timeout(WAIT).unwrap();
    assert_eq!((core.next_sequence(), core.published_next()), (1, 0));
    // Sequence 0 is unpublished; a wait before it is still the empty prefix.
    core.wait_published_before(0).unwrap();
    let (entered, draining) = mpsc::sync_channel(1);
    core.test_hooks.lock().drain_wait_entered = Some(entered);
    let drain = spawn(&core, |core| core.drain());
    draining.recv_timeout(WAIT).unwrap();
    let flush = spawn(&core, |core| core.flush_durable());
    let index = spawn(&core, |core| core.flush_index());
    resume.send(()).unwrap();
    let original = first.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(original, version(&core, 0));
    drain.recv_timeout(WAIT).unwrap().unwrap();
    flush.recv_timeout(WAIT).unwrap().unwrap();
    index.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(core.published_next(), 1);
    core.wait_settled().unwrap();
    {
        // The live window holds the published batch (the in-epoch dedupe of its
        // id); it is not persisted, so a reopen starts with an empty window.
        let (recent, first) = core
            .with_publisher(|state| {
                (
                    state.recent.len(),
                    state.recent.iter().next().map(|receipt| receipt.version),
                )
            })
            .unwrap();
        assert_eq!(recent, 1);
        assert_eq!(first, Some(original));
    }
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    core.flush_index().unwrap();
    drop(core);
    db.shutdown().unwrap();
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    // OWNER decision (BOARD 2026-11-20, decision 2): the retry window is empty
    // after a restart, so a retry after the reopen is a new write. The
    // published receipt is not restored: the retry takes a version in the new
    // epoch, starting again at sequence 0. It carries another value, so the
    // read proves it was applied; a repeat inside this epoch adds nothing.
    let retried = reopened.write_batch(operation, vec![put(1, 9)]).unwrap();
    assert_eq!(
        retried,
        BatchVersion {
            epoch: original.epoch + 1,
            sequence: 0,
        }
    );
    assert_eq!(
        reopened.write_batch(operation, vec![put(1, 9)]).unwrap(),
        retried,
        "an in-epoch retry returns the first retry's version"
    );
    assert_eq!(reopened.stats().admitted_batches, 1);
    assert_eq!(value(&mut reopened, 1), Some(vec![9; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn caller_granted_before_shutdown_gets_closed_error_and_returns_its_grant() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.write(fixture.operation(0, 1), vec![put(1, 1)], None)
        .unwrap();
    core.wait_settled().unwrap();
    let before = core.admission.charges();
    let (hook, granted, resume_grant) = gate();
    core.test_hooks.lock().after_grant = Some(hook);
    let operation = fixture.operation(1, 2);
    let paused = spawn_write(&core, operation, vec![put(2, 2)]);
    granted.recv_timeout(WAIT).unwrap();
    let held = core.admission.charges();
    assert_eq!((held.requests, held.slots), (1, 1));
    // Byte credit is held for the paused batch, and no generation exists yet.
    assert!(held.bytes > before.bytes);
    assert_eq!(core.in_flight.len(), 0);
    // Shutdown closes allocations, drains and pauses in its final checkpoint.
    let (hook, checkpointing, resume_checkpoint) = gate();
    core.test_hooks.lock().checkpoint_pause = Some(hook);
    let shutdown = spawn(&core, |core| core.shutdown());
    checkpointing.recv_timeout(WAIT).unwrap();
    assert!(core.closing.load(Ordering::Acquire));
    assert_eq!(core.next_sequence(), 1);

    resume_grant.send(()).unwrap();
    let error = paused.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(
        error.message().contains("write authority closed"),
        "{error}"
    );
    assert_eq!(error.uncertain_version, None);
    // The whole grant returned and the shutdown snapshot is unchanged.
    assert_eq!(core.admission.charges(), before);
    assert_eq!(core.next_sequence(), 1);
    resume_checkpoint.send(()).unwrap();
    shutdown.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!((core.next_sequence(), core.sequencer.reuse_next()), (1, 1));
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut reopened, 2), None);
    reopened.write_batch(operation, vec![put(2, 2)]).unwrap();
    assert_eq!(value(&mut reopened, 2), Some(vec![2; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn uncertain_append_fail_stops_with_unknown_everywhere() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.write(fixture.operation(1, 1), vec![put(1, 1)], None)
        .unwrap();
    core.wait_settled().unwrap();
    // Sequence 1 on owner 2 is durable at its owner but held before publication.
    let held_operation = fixture.operation(2, 2);
    let held_version = version(&core, 1);
    let (hook, publishing, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let held = spawn_write(&core, held_operation, vec![put(2, 2)]);
    publishing.recv_timeout(WAIT).unwrap();
    // Sequence 2 on owner 0 loses its append reply: an uncertain append.
    // The frame reaches the owner WAL file but its completion reports EIO.
    core.clients[0]
        .client
        .lock()
        .leased_test_fail_write(-libc::EIO);
    let uncertain_operation = fixture.operation(0, 3);
    let uncertain = version(&core, 2);
    let error = core
        .write(uncertain_operation, vec![put(3, 3)], None)
        .unwrap_err();
    assert_eq!(error.uncertain_version, Some(uncertain));
    // Fail-stop resolves every unresolved generation as unknown, never abort.
    let held_error = held.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(held_error.uncertain_version, Some(held_version));
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Unknown));
    assert_eq!(core.sequencer.resolution(2), Some(Resolution::Unknown));
    resume.send(()).unwrap();
    assert!(core.ensure_healthy().is_err());
    assert!(core.reads.failed());
    assert!(
        core.write(fixture.operation(1, 4), vec![put(4, 4)], None)
            .is_err()
    );
    assert!(
        core.write(uncertain_operation, vec![put(3, 3)], None)
            .is_err()
    );
    assert!(core.write(held_operation, vec![put(2, 2)], None).is_err());
    assert!(db.get(KeySpace(0), &1u32.to_be_bytes()).is_err());
    assert!(core.drain().is_err());
    assert!(core.flush_durable().is_err());
    assert!(core.flush_index().is_err());
    assert!(core.wait_published_before(core.next_sequence()).is_err());
    assert_eq!(core.next_sequence(), 3);
    assert_eq!(core.published_next(), 1);
    // UNKNOWN generations never pass the reuse floor or return their slot.
    assert_eq!(core.sequencer.reuse_next(), 1);
    assert_eq!(core.unresolved_slots(), 2);
    assert_eq!(core.admission.charges().slots, 2);
    assert!(core.shutdown().is_err());
    // Workers are joined: the held worker's late receipt changed nothing.
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Unknown));
    assert_eq!(core.sequencer.resolution(2), Some(Resolution::Unknown));
    assert_eq!(core.published_next(), 1);
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    // Replay recovers the durable frames of both unknown outcomes.
    for key in 1..=3u32 {
        assert_eq!(value(&mut reopened, key), Some(vec![key as u8; 32]));
    }
    // OWNER decision (BOARD 2026-11-20, decision 2): the retry window is empty
    // after a restart, so a retry after the reopen is a new write. Neither
    // old-epoch version comes back; both retries take fresh sequences in the
    // next epoch, in call order, and each is admitted once.
    let next_epoch = uncertain.epoch + 1;
    // The retries carry other values, so the reads prove they were applied.
    assert_eq!(
        reopened
            .write_batch(uncertain_operation, vec![put(3, 13)])
            .unwrap(),
        BatchVersion {
            epoch: next_epoch,
            sequence: 0,
        }
    );
    assert_eq!(
        reopened
            .write_batch(uncertain_operation, vec![put(3, 13)])
            .unwrap(),
        BatchVersion {
            epoch: next_epoch,
            sequence: 0,
        },
        "an in-epoch retry returns the first retry's version"
    );
    assert_eq!(
        reopened
            .write_batch(held_operation, vec![put(2, 12)])
            .unwrap(),
        BatchVersion {
            epoch: next_epoch,
            sequence: 1,
        }
    );
    assert_eq!(reopened.stats().admitted_batches, 2);
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut reopened, 2), Some(vec![12; 32]));
    assert_eq!(value(&mut reopened, 3), Some(vec![13; 32]));
    reopened.shutdown().unwrap();
}

/// Owner 0's worker fail-stops on group A's publication while its successor
/// group B is appended at the owner. The leased queue holds the CQEs of both
/// frames (A = flight 1, B = flight 2: owner 0 has written nothing before)
/// until both writes are reaped, so B is in the owner WAL before A can
/// publish. B's completion is then either delivered first (its receipt still
/// waits behind A: leased receipts release in frame order) or withheld, so
/// the worker stops with B's flight outstanding and tears its completion down
/// after the fail-stop. Recovery replays B exactly once.
#[test]
fn publication_failure_with_appended_successor_group_recovers_it_once() {
    for successor_first in [false, true] {
        // Two frames must share one leased extent to be in flight together:
        // the default 4 KiB fragment holds a single frame.
        let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 128 * 1024;
            // This holds frame completion ids and counts reaped frame writes;
            // packed pages add their own page-write ids.
            config.frame_packing = Some(crate::distributed::remote_db::FramePacking::Off);
        });
        let db = fixture.open();
        let core = Arc::clone(&db.core);
        let id = |operation| BatchId {
            database: fixture.config.storage.database,
            operation,
        };
        // Acknowledged before the failure; it must survive it.
        let acknowledged = fixture.operation(1, 50);
        assert_eq!(
            core.write(acknowledged, vec![put(2, 50)], None).unwrap(),
            version(&core, 0)
        );
        // Sequences 1-4 all write key 1 on owner 0, so each depends on the
        // previous one. Holding the worker until all four are READY makes
        // the two-batch group limit form A = [1, 2] and B = [3, 4].
        let connection = Arc::clone(&core.clients[0].client);
        let mut held = connection.lock();
        held.leased_test_hold_completions(&[1, 2]);
        let reaped = held.leased_test_reaped_writes();
        let mut callers = Vec::new();
        for value in 1..=4u8 {
            let operation = fixture.operation(0, u64::from(value));
            let caller = spawn_write(&core, operation, vec![put(1, value)]);
            // The owner entry turns READY after the slot does; the worker
            // forms groups from owner entries.
            wait_for("caller batch READY in the owner queue", || {
                core.clients[0].queue.snapshot().2.len() == usize::from(value)
            });
            callers.push((operation, value, caller));
        }
        let (head, next, ready) = core.clients[0].queue.snapshot();
        assert_eq!(next - head, 4);
        assert_eq!(
            ready
                .iter()
                .map(|&(_, sequence, _)| sequence)
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        core.test_hooks.lock().fail_publication = Some(1);
        drop(held);
        // Both frames are in the owner WAL file: their writes completed (CQEs
        // reaped, held or not). The owner indexes a leased frame only at
        // adoption, so its lookup cannot show an unadopted B; recovery below
        // proves B is replayed exactly once.
        wait_for("both group frames reaped", || {
            connection.lock().leased_test_reaped_writes() >= reaped + 2
        });
        if successor_first {
            // Deliver B's completion while A stays held. Leased receipts
            // release in frame order, so B is not accepted before A.
            connection.lock().leased_test_hold_completions(&[1]);
            assert!(core.durable_receipt(4).is_none());
            connection.lock().leased_test_release_held();
        } else {
            // Deliver A; B stays held through the fail-stop.
            connection.lock().leased_test_hold_completions(&[2]);
        }

        // Fail-stop: every caller gets an unknown outcome, never an abort.
        for (_, value, caller) in &callers {
            let error = caller.recv_timeout(WAIT).unwrap().unwrap_err();
            assert_eq!(
                error.uncertain_version,
                Some(version(&core, u64::from(*value))),
                "{error}"
            );
        }
        assert_eq!(
            *core.clients[0].accounting.formed_groups.lock(),
            vec![vec![1, 2], vec![3, 4]]
        );
        for sequence in 1..=4 {
            assert_eq!(
                core.sequencer.resolution(sequence),
                Some(Resolution::Unknown)
            );
        }
        // Fail-stop guarantees B never publishes (unknown resolution above,
        // `published_next == 1` below) and its frame is in the owner WAL. Seq 1's
        // receipt is installed by `validate_one` before its publish fails. Seq 2's
        // is not guaranteed: burst validation is a single-writer detail and
        // parallel publication validates per slot, so the fail-stop can land
        // before seq 2 is validated; its Unknown outcome is asserted above.
        let seq1_receipt = core.durable_receipt(1);
        assert!(
            seq1_receipt.is_some(),
            "seq 1's receipt is installed before its publish fails"
        );
        // B is in the owner WAL whether or not its receipt was released. A
        // leased owner learns frames at adoption, so adopt the extent first,
        // as the owner's flush and nudge paths do.
        fixture.nodes[0]
            .log_for_test(core.epoch)
            .self_adopt_live_extent()
            .unwrap();
        for (operation, _, _) in &callers {
            assert!(
                fixture.nodes[0]
                    .contains_batch(core.epoch, id(*operation))
                    .unwrap()
            );
        }
        assert!(core.ensure_healthy().is_err());
        assert!(core.drain().is_err());
        assert_eq!(core.published_next(), 1);
        assert!(core.shutdown().is_err());
        // Workers are joined: B's torn-down completion changed nothing.
        for sequence in 1..=4 {
            assert_eq!(
                core.sequencer.resolution(sequence),
                Some(Resolution::Unknown)
            );
        }
        assert_eq!(core.published_next(), 1);
        let epoch = core.epoch;
        drop(core);
        drop(db);
        // A client clone keeps the live connection registry (and its lock) alive.
        drop(connection);

        let mut reopened = fixture.open();
        // The acknowledged batch and both owner-0 groups are replayed, each
        // exactly once: a frame replayed twice or skipped changes this count.
        assert_eq!(reopened.recovery_stats().tail_batches, 5);
        assert_eq!(value(&mut reopened, 1), Some(vec![4; 32]));
        assert_eq!(value(&mut reopened, 2), Some(vec![50; 32]));
        // OWNER decision (BOARD 2026-11-20, decision 2): the retry window is
        // empty after a restart, so a retry after the reopen is a new write.
        // Replay restores no receipt, and every retry takes a fresh sequence in
        // the next epoch, in call order.
        let next = |sequence| BatchVersion {
            epoch: epoch + 1,
            sequence,
        };
        for (operation, _, _) in &callers {
            assert!(reopened.core.lookup_receipt(*operation).unwrap().is_none());
        }
        // The retry carries another value, so the read proves it was applied.
        assert_eq!(
            reopened
                .write_batch(acknowledged, vec![put(2, 51)])
                .unwrap(),
            next(0)
        );
        assert_eq!(
            reopened
                .write_batch(acknowledged, vec![put(2, 51)])
                .unwrap(),
            next(0),
            "an in-epoch retry returns the first retry's version"
        );
        for (operation, written, _) in callers {
            assert_eq!(
                reopened
                    .write_batch(operation, vec![put(1, written)])
                    .unwrap(),
                next(u64::from(written))
            );
            // The retry is applied again: it overwrites the later value.
            assert_eq!(
                value(&mut reopened, 1),
                Some(vec![written; 32]),
                "retry {written} must be applied as a new write"
            );
        }
        assert_eq!(reopened.stats().admitted_batches, 5);
        assert_eq!(value(&mut reopened, 2), Some(vec![51; 32]));
        reopened.shutdown().unwrap();
    }
}

#[test]
fn identical_retry_during_flight_and_after_publication_returns_original() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(0, 1);
    let batch = vec![put(1, 1), put(2, 1)];
    let (hook, publishing, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let first = spawn_write(&core, operation, batch.clone());
    publishing.recv_timeout(WAIT).unwrap();
    let original = version(&core, 0);
    let retry = spawn_write(&core, operation, batch.clone());
    wait_for("retry admitted during flight", || {
        core.admission.charges().requests == 2
    });
    // The retry charged no slot and allocated nothing.
    let charges = core.admission.charges();
    assert_eq!(charges.slots, 1);
    assert_eq!(core.next_sequence(), 1);
    resume.send(()).unwrap();
    assert_eq!(first.recv_timeout(WAIT).unwrap().unwrap(), original);
    assert_eq!(retry.recv_timeout(WAIT).unwrap().unwrap(), original);
    core.wait_settled().unwrap();

    assert_eq!(
        core.write(operation, batch.clone(), None).unwrap(),
        original
    );
    assert_eq!(core.next_sequence(), 1);
    // A published retry neither allocates nor overwrites a newer value.
    assert_eq!(
        core.write(fixture.operation(1, 2), vec![put(1, 2)], None)
            .unwrap(),
        version(&core, 1)
    );
    assert_eq!(
        core.write(operation, batch.clone(), None).unwrap(),
        original
    );
    assert_eq!(value(&mut db, 1), Some(vec![2; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![1; 32]));
    let error = core.write(operation, vec![put(1, 9)], None).unwrap_err();
    assert!(
        error.message().contains("retry changed original batch"),
        "{error}"
    );
    // After publication the retry is answered from the retained receipt
    // window, still without allocation.
    core.wait_settled().unwrap();
    db.flush_index().unwrap();
    assert_eq!(core.in_flight.len(), 0);
    assert_eq!(
        core.lookup_receipt(operation).unwrap().unwrap().version,
        original
    );
    assert_eq!(core.write(operation, batch, None).unwrap(), original);
    assert_eq!(core.next_sequence(), 2);
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    assert_eq!(value(&mut db, 1), Some(vec![2; 32]));
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn flush_waits_only_for_writes_allocated_before_it() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    // Sequence 0 on owner 0 is held before publication.
    let (hook, first_publishing, resume_first) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    first_publishing.recv_timeout(WAIT).unwrap();
    // Sequence 1 on owner 1 publishes beyond the held floor.
    assert_eq!(
        // `submit`: an acknowledged write would wait for the held floor below.
        core.submit(fixture.operation(1, 2), vec![put(2, 2)])
            .unwrap(),
        version(&core, 1)
    );
    wait_for("sequence 1 published beyond the held floor", || {
        core.publication_settled(1)
    });
    assert_eq!(core.published_next(), 0);
    // The drain snapshots next = 2 and waits.
    let (entered, draining) = mpsc::sync_channel(1);
    core.test_hooks.lock().drain_wait_entered = Some(entered);
    let drain = spawn(&core, |core| core.drain());
    draining.recv_timeout(WAIT).unwrap();
    // Sequence 2 on owner 2, allocated after that snapshot, is also held.
    let (hook, later_publishing, resume_later) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    let later = spawn_write(&core, fixture.operation(2, 3), vec![put(3, 3)]);
    later_publishing.recv_timeout(WAIT).unwrap();
    // This durable flush snapshots next = 3, so it must wait for sequence 2.
    let flush = spawn(&core, |core| core.flush_durable());

    resume_first.send(()).unwrap();
    assert_eq!(
        first.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0)
    );
    drain.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(core.published_next(), 2);
    assert_eq!(core.sequencer.resolution(2), Some(Resolution::Ready));
    assert!(matches!(flush.try_recv(), Err(mpsc::TryRecvError::Empty)));
    resume_later.send(()).unwrap();
    assert_eq!(
        later.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 2)
    );
    flush.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(core.published_next(), 3);
    for key in 1..=3u32 {
        assert_eq!(value(&mut db, key), Some(vec![key as u8; 32]));
    }
    drop(core);
    db.flush_index().unwrap();
    db.shutdown().unwrap();
}

/// PR #62 P1, exact schedule. Window 3; keys A = 1, B = 2. Sequence 0 (owner
/// 0) writes A/B, 1 (owner 1) writes A, 2 (owner 2) writes B/A, so 2 depends
/// on 0 and 1 and parks behind 0 first. With owner 0 held, 1 and then 2 become
/// durable and park. Owner 0's receipt then wakes both in one publication
/// call: 2 must not move to 1 and back, so the three-slot work bound holds.
#[test]
fn fan_in_dependent_publishes_once_within_three_slot_window() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.max_pending_batches = 3;
        config.fixed_window = true;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let held_client = Arc::clone(&core.clients[0].client);
    let held = held_client.lock();
    let first = core
        .submit(fixture.operation(0, 1), vec![put(1, 1), put(2, 1)])
        .unwrap();
    assert_eq!(first, version(&core, 0));
    let second = core
        .submit(fixture.operation(1, 2), vec![put(1, 2)])
        .unwrap();
    assert_eq!(second, version(&core, 1));
    wait_for("sequence 1 durable behind 0", || {
        core.publication_settled(1)
    });
    let third = core
        .submit(fixture.operation(2, 3), vec![put(2, 3), put(1, 3)])
        .unwrap();
    assert_eq!(third, version(&core, 2));
    wait_for("sequence 2 durable behind 0", || {
        core.publication_settled(2)
    });
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Ready));
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Durable));
    assert_eq!(core.sequencer.resolution(2), Some(Resolution::Durable));
    assert_eq!(core.dependents_of(0), Some(vec![1u64, 2]));

    drop(held);
    db.drain().unwrap();
    core.ensure_healthy().unwrap();
    for sequence in 0..3 {
        assert_eq!(
            core.sequencer.resolution(sequence),
            Some(Resolution::Published)
        );
    }
    assert_eq!(core.published_next(), 3);
    for sequence in 0..3 {
        assert!(
            core.dependents_of(sequence).is_none(),
            "sequence {sequence} kept its released dependents"
        );
    }
    assert_eq!(value(&mut db, 1), Some(vec![3; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![3; 32]));
    core.wait_settled().unwrap();
    drop(core);
    db.flush_index().unwrap();
    db.shutdown().unwrap();
}

/// Seeded fan-in/fan-out over small windows: each round holds a random owner
/// subset, admits a full window of random multi-key batches on random owners,
/// then releases the held owners in random order. Every batch publishes, the
/// database stays healthy, and each key holds its highest-sequence write.
#[test]
fn random_fan_in_fan_out_windows_publish_every_batch() {
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;
    use rand::{Rng, SeedableRng};

    const WINDOW: usize = 4;
    const OWNERS: usize = 5;
    const KEYS: u32 = 3;
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.max_pending_batches = WINDOW;
        config.fixed_window = true;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let mut rng = StdRng::seed_from_u64(0x62_fa_9f);
    let mut latest = [None::<u8>; KEYS as usize];
    let mut seed = 0u64;
    for round in 0..16u8 {
        let window = rng.gen_range(2..=WINDOW);
        let clients: Vec<_> = (0..OWNERS)
            .map(|owner| Arc::clone(&core.clients[owner].client))
            .collect();
        let mut held: Vec<_> = (0..OWNERS)
            .filter(|_| rng.gen_bool(0.5))
            .map(|owner| (owner, clients[owner].lock()))
            .collect();
        let mut batches = Vec::with_capacity(window);
        for slot in 0..window {
            let owner = rng.gen_range(0..OWNERS);
            let mut keys: Vec<u32> = (0..KEYS).collect();
            keys.shuffle(&mut rng);
            keys.truncate(rng.gen_range(1..=KEYS as usize));
            let marker = round * WINDOW as u8 + slot as u8 + 1;
            seed += 1;
            let version = core
                .submit(
                    fixture.operation(owner as u32, seed),
                    keys.iter().map(|&key| put(key, marker)).collect(),
                )
                .unwrap();
            batches.push((owner, version.sequence));
            for key in keys {
                latest[key as usize] = Some(marker);
            }
        }
        for &(owner, sequence) in &batches {
            if held.iter().all(|(held, _)| *held != owner) {
                wait_for("unheld owner batch settled", || {
                    core.publication_settled(sequence)
                });
            }
        }
        held.shuffle(&mut rng);
        while let Some((owner, guard)) = held.pop() {
            drop(guard);
            for &(_, sequence) in batches.iter().filter(|batch| batch.0 == owner) {
                wait_for("released owner batch settled", || {
                    core.publication_settled(sequence)
                });
            }
        }
        db.drain().unwrap();
        core.ensure_healthy().unwrap();
        for &(_, sequence) in &batches {
            assert_eq!(
                core.sequencer.resolution(sequence),
                Some(Resolution::Published),
                "round {round}"
            );
        }
        for &(_, sequence) in &batches {
            assert!(
                core.dependents_of(sequence).is_none(),
                "round {round} sequence {sequence} kept its released dependents"
            );
        }
        core.wait_settled().unwrap();
        for key in 0..KEYS {
            assert_eq!(
                value(&mut db, key),
                latest[key as usize].map(|marker| vec![marker; 32]),
                "round {round} key {key}"
            );
        }
    }
    drop(core);
    db.flush_index().unwrap();
    db.shutdown().unwrap();
}

/// A direct read does not stop the write core; the write core keeps accepting
/// writes after the read. The lost-controller short-read recovery is covered
/// by `direct_short_read_on_a_lost_controller_recovers`.
#[test]
fn a_direct_read_does_not_stop_the_write_core() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.write(fixture.operation(0, 1), vec![put(1, 1)], None)
        .unwrap();
    core.wait_settled().unwrap();
    db.clear_read_cache();
    assert_eq!(
        value(&mut db, 1),
        Some(vec![1; 32]),
        "the direct read returns the value"
    );
    assert!(
        !core.reads.failed(),
        "a direct read must not poison the read authority"
    );
    core.write(fixture.operation(0, 2), vec![put(2, 2)], None)
        .expect("the write after the healed read must be accepted");
    core.wait_settled().unwrap();
    db.clear_read_cache();
    assert_eq!(
        value(&mut db, 2),
        Some(vec![2; 32]),
        "the write after the healed read is applied"
    );
    db.shutdown().unwrap();
}

/// An insert paused after staging its group must not hold the generation's
/// slot guard: a same-key dependent on another owner registers behind it and
/// that owner's worker still publishes an unrelated write.
#[test]
fn paused_insert_does_not_block_same_key_gate_or_worker_turn() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let (entered, resume) = core.table.pause_after_member(0);
    // Sequence 0 on owner 0: two mutations so `insert_published` stages and
    // reaches the pause before its commit.
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1), put(2, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    // Sequence 1 on owner 1 touches key 1. It must pass the dependency gate
    // and register behind sequence 0 while sequence 0 is still paused.
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(1, 2)]);
    wait_for("sequence 1 durable behind sequence 0", || {
        core.sequencer.resolution(1) == Some(Resolution::Durable)
    });
    wait_for("sequence 1 registered as dependent of sequence 0", || {
        core.dependents_of(0) == Some(vec![1u64])
    });
    // Owner 1's worker is free: it publishes an unrelated key while sequence
    // 0's insert is still paused, and the caller reads the result back.
    let third = spawn_write(&core, fixture.operation(1, 3), vec![put(3, 3)]);
    assert_eq!(
        third.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 2)
    );
    assert_eq!(value(&mut db, 3), Some(vec![3; 32]));
    // A second unrelated put on the same owner completes while the large
    // batch is paused in its insert.
    let same_owner = spawn_write(&core, fixture.operation(0, 4), vec![put(4, 4)]);
    assert_eq!(
        same_owner.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 3)
    );
    assert_eq!(value(&mut db, 4), Some(vec![4; 32]));
    assert!(
        matches!(second.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "the same-key dependent waits for its predecessor"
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
    assert_eq!(value(&mut db, 1), Some(vec![2; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![1; 32]));
    core.wait_settled().unwrap();
    drop(core);
    db.shutdown().unwrap();
}

/// A held lower write blocks its `DropCells` and every higher write through
/// the range barrier; the drop publishes only after the lower prefix and the
/// higher writes publish only after the drop, with no abort escape.
#[test]
fn held_lower_write_orders_drop_cells_and_later_writers() {
    for no_linger in [false, true] {
        let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
            config.max_pending_batches = 3;
            config.fixed_window = true;
            if no_linger {
                config.tracker_linger_us = 0;
            }
        });
        let mut db = fixture.open();
        let core = Arc::clone(&db.core);
        let (entered, resume) = core.table.pause_after_member(0);
        let lower = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1), put(11, 1)]);
        entered.recv_timeout(WAIT).unwrap();
        let drop_mutation = Mutation::DropCells {
            keyspace: KeySpace(0),
            first_cell: CellId::Integer(0),
            last_cell: CellId::Integer(0),
        };
        let dropping = spawn(&core, move |core| {
            core.write_drop_cells([0xd0; 16], drop_mutation)
        });
        wait_for(
            "the drop is allocated and durable behind the lower write",
            || core.sequencer.resolution(1) == Some(Resolution::Durable),
        );
        let later = spawn_write(&core, fixture.operation(2, 2), vec![put(2, 2)]);
        wait_for(
            "the later write is durable behind the range barrier",
            || core.sequencer.resolution(2) == Some(Resolution::Durable),
        );
        assert_eq!(
            core.retained_slots(),
            3,
            "the held prefix fills three slots"
        );
        let blocked = spawn_write(&core, fixture.operation(3, 3), vec![put(3, 3)]);
        wait_for("a fourth write parks in admission on the full ring", || {
            core.admission.queued_waiters() == 1
        });
        assert!(
            matches!(lower.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "no_linger={no_linger}: the lower write stays held at its insert"
        );
        assert!(
            matches!(dropping.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "no_linger={no_linger}: the drop waits for the lower prefix"
        );
        assert!(
            matches!(later.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "no_linger={no_linger}: the higher write waits for the drop"
        );
        resume.send(()).unwrap();
        assert_eq!(
            lower.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 0)
        );
        assert_eq!(
            dropping.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 1)
        );
        assert_eq!(
            later.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 2)
        );
        assert_eq!(
            blocked.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 3),
            "the full-ring writer retires through the range barrier"
        );
        assert_eq!(value(&mut db, 1), None, "the drop cleared the lower put");
        assert_eq!(value(&mut db, 11), None, "the drop cleared both cells");
        assert_eq!(
            value(&mut db, 2),
            Some(vec![2; 32]),
            "the higher write survives the drop"
        );
        core.wait_settled().unwrap();
        drop(core);
        db.shutdown().unwrap();
    }
}

#[test]
fn publication_panic_fail_stops_and_reopen_recovers() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(0, 1);
    let published = version(&core, 0);
    core.test_hooks.lock().panic_publication = Some(0);
    assert_eq!(core.submit(operation, vec![put(1, 1)]).unwrap(), published);
    wait_for("the worker publication panic settles Unknown", || {
        core.sequencer.resolution(0) == Some(Resolution::Unknown)
    });
    assert!(core.ensure_healthy().is_err());
    assert!(core.concurrent_failure.load(Ordering::Acquire));
    assert!(core.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn handoff_failure_sweep_consumes_once_and_clears_count() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(0, 1);
    let expected = version(&core, 0);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().before_handoff_claim = Some(hook);
    let writer = spawn_write(&core, operation, vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    assert_eq!(
        core.publisher.handoffs_in_flight(),
        1,
        "the handoff is counted before the caller claims"
    );
    let error = LocalDbError::unknown(expected, "injected failure under handoff");
    core.begin_failure(&error);
    core.finish_failure();
    assert_eq!(
        core.publisher.handoffs_in_flight(),
        1,
        "the failure sweep must not clear the caller's handoff bit"
    );
    resume.send(()).unwrap();
    let result = writer.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(result.uncertain_version, Some(expected), "{result}");
    assert_eq!(
        core.publisher.handoffs_in_flight(),
        0,
        "the owning caller consumes the handoff once"
    );
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Unknown));
    assert!(core.shutdown().is_err());
    drop(core);
    drop(db);
}

#[test]
fn caller_publication_panic_fail_stops_and_reopen_recovers() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(0, 1);
    core.test_hooks.lock().panic_publication = Some(0);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        core.write(operation, vec![put(1, 1)], None)
    }));
    assert!(panic.is_err(), "a caller publication panic must unwind");
    assert!(core.concurrent_failure.load(Ordering::Acquire));
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Unknown));
    assert!(core.ensure_healthy().is_err());
    assert!(core.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn caller_wait_panic_after_handoff_applies_on_drop() {
    let fixture = hold_owner_fixture();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.clients[0]
        .client
        .lock()
        .leased_test_hold_next_completion();
    core.test_hooks.lock().panic_before_handoff_claim = true;
    let operation = fixture.operation(0, 1);
    let first = spawn(&core, move |core| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            core.write(operation, vec![put(1, 1)], None)
        }))
    });
    wait_for("the first frame is in flight", || {
        core.clients[0].client.lock().leased_flights_in_flight() == 1
    });
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(1, 2)]);
    wait_for("dependent registered behind first", || {
        core.dependents_of(0) == Some(vec![1u64])
    });
    let (hook, claimed, resume) = gate();
    core.test_hooks.lock().pause_after_claim = Some(hook);
    core.clients[0].client.lock().leased_test_release_held();
    claimed.recv_timeout(WAIT).unwrap();
    wait_for("the worker turn ends", || {
        core.publisher.harvesters_in_flight() == 0
    });
    assert_eq!(
        core.publisher.handoffs_in_flight(),
        1,
        "the abandoned handoff stays counted until its insert ends"
    );
    resume.send(()).unwrap();
    assert!(
        first.recv_timeout(WAIT).unwrap().is_err(),
        "the injected wait panic must unwind"
    );
    assert_eq!(
        second.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 1)
    );
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Published));
    assert_eq!(value(&mut db, 1), Some(vec![2; 32]));
    core.wait_settled().unwrap();
    assert!(core.ensure_healthy().is_ok());
    assert_eq!(core.publisher.handoffs_in_flight(), 0);
    assert_eq!(returned(&core), 2);
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn deadline_expired_after_handoff_still_applies() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, entered, resume) = gate();
    {
        let mut hooks = core.test_hooks.lock();
        hooks.expire_next_write_deadline = true;
        hooks.before_wait = Some(hook);
    }
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    wait_for("handoff visible before the expired wait", || {
        core.sequencer.slot(0).data.lock().handoff
    });
    resume.send(()).unwrap();
    assert_eq!(
        writer.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0)
    );
    core.wait_settled().unwrap();
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn post_published_panic_fails_database_and_unknowns_dependents() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (entered, resume) = core.table.pause_after_member(0);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1), put(2, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(1, 2)]);
    wait_for("dependent registered behind first", || {
        core.dependents_of(0) == Some(vec![1u64])
    });
    core.test_hooks.lock().panic_after_published = Some(0);
    resume.send(()).unwrap();
    assert!(
        first.recv_timeout(WAIT).is_err(),
        "the applying caller must unwind"
    );
    let error = second.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(version(&core, 1)), "{error}");
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Unknown));
    assert!(core.ensure_healthy().is_err());
    assert!(core.shutdown().is_err());
    drop(core);
    drop(db);
}

#[test]
fn failure_race_post_insert_guard_refuses_publish() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let expected = version(&core, 0);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().pause_before_published_check = Some(hook);
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    core.begin_failure(&LocalDbError::unknown(expected, "injected publish race"));
    assert_eq!(
        core.sequencer.resolution(0),
        Some(Resolution::Inserting),
        "the failure begins while the caller holds the post-insert guard"
    );
    resume.send(()).unwrap();
    let error = writer.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(expected), "{error}");
    wait_for("caller failure settles Unknown", || {
        core.sequencer.resolution(0) == Some(Resolution::Unknown)
    });
    assert!(core.pending_encoded_len(0).is_none());
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    assert!(core.ensure_healthy().is_err());
    assert!(core.shutdown().is_err());
    drop(core);
    drop(db);
}

#[test]
fn captured_terminal_charge_survives_slot_reuse() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.max_pending_batches = 2;
        config.fixed_window = true;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().before_terminal_drop = Some(hook);
    assert_eq!(
        core.submit(fixture.operation(0, 1), vec![put(1, 1)])
            .unwrap(),
        version(&core, 0)
    );
    entered.recv_timeout(WAIT).unwrap();
    let held = core.admission.charges();
    assert_eq!(
        (held.partition_batches, held.partition_records),
        (1, 1),
        "the terminal token still holds the old partition charge"
    );
    core.wait_published_before(1).unwrap();
    wait_for("sequence 0 retires", || core.sequencer.reuse_next() >= 1);
    let one = core
        .submit(fixture.operation(1, 2), vec![put(2, 2)])
        .unwrap();
    // The held token is one of the two unfinished batches of this window.
    wait_publication_tails(&core, 1);
    let two = core
        .submit(fixture.operation(2, 3), vec![put(3, 3)])
        .unwrap();
    assert_eq!((one.sequence, two.sequence), (1, 2));
    wait_for("slot 0 is reused by sequence 2", || {
        core.sequencer.generation(0) == Some(2)
    });
    resume.send(()).unwrap();
    wait_for("later sequences publish", || {
        core.sequencer.resolution(1) == Some(Resolution::Published)
            && core.sequencer.resolution(2) == Some(Resolution::Published)
    });
    core.wait_settled().unwrap();
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    assert_eq!(returned(&core), 3);
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![2; 32]));
    assert_eq!(value(&mut db, 3), Some(vec![3; 32]));
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn claim_panic_fail_stops_without_deadlock() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let operation = fixture.operation(0, 1);
    core.test_hooks.lock().panic_after_claim = Some(0);
    let writer = spawn(&core, move |core| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            core.write(operation, vec![put(1, 1)], None)
        }))
    });
    let panic = writer
        .recv_timeout(WAIT)
        .expect("the claim-scope panic must unwind without deadlock");
    assert!(panic.is_err(), "the injected claim panic must unwind");
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Unknown));
    assert!(core.ensure_healthy().is_err());
    assert_eq!(core.publisher.handoffs_in_flight(), 0);
    assert_eq!(core.publisher.harvesters_in_flight(), 0);
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    assert_eq!((charges.requests, charges.bytes), (0, 0));
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 1), Some(vec![1; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn stop_bound_counts_handoff_until_the_caller_consumes_it() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().stop_timeout = Some(Duration::from_millis(200));
    let expected = version(&core, 0);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().before_handoff_claim = Some(hook);
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    assert_eq!(core.publisher.handoffs_in_flight(), 1);
    let stopper = spawn(&core, |core| {
        core.publisher.stop_and_join();
    });
    stopper.recv_timeout(WAIT).unwrap();
    assert!(core.ensure_healthy().is_err());
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Unknown));
    resume.send(()).unwrap();
    let error = writer.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(expected), "{error}");
    assert_eq!(core.publisher.handoffs_in_flight(), 0);
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    drop(core);
    drop(db);
}

#[test]
fn stop_bound_counts_caller_through_claim_and_apply() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().stop_timeout = Some(Duration::from_millis(200));
    let expected = version(&core, 0);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().pause_after_claim = Some(hook);
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Inserting));
    wait_for("the worker turn ends", || {
        core.publisher.harvesters_in_flight() == 0
    });
    assert_eq!(
        core.publisher.handoffs_in_flight(),
        1,
        "the claimed insert stays counted until its outcome"
    );
    let stopper = spawn(&core, |core| {
        core.publisher.stop_and_join();
    });
    stopper.recv_timeout(WAIT).unwrap();
    assert!(core.ensure_healthy().is_err());
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Unknown));
    resume.send(()).unwrap();
    let error = writer.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(expected), "{error}");
    assert_eq!(core.publisher.handoffs_in_flight(), 0);
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    drop(core);
    drop(db);
}

#[test]
fn dependent_dispatch_failure_keeps_callers_published_outcome() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (entered, resume) = core.table.pause_after_member(0);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1), put(2, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(1, 2)]);
    wait_for("dependent registered behind first", || {
        core.dependents_of(0) == Some(vec![1u64])
    });
    core.test_hooks.lock().fail_dependent_dispatch = Some(1);
    resume.send(()).unwrap();
    assert_eq!(
        first.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0),
        "the caller's installed Published outcome must win"
    );
    let error = second.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(version(&core, 1)), "{error}");
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Published));
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Unknown));
    assert!(core.ensure_healthy().is_err());
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 2), Some(vec![1; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn dependent_dispatch_panic_fail_stops_with_own_published_outcome() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (entered, resume) = core.table.pause_after_member(0);
    let first_operation = fixture.operation(0, 1);
    let first = spawn(&core, move |core| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            core.write(first_operation, vec![put(1, 1), put(2, 1)], None)
        }))
    });
    entered.recv_timeout(WAIT).unwrap();
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(1, 2)]);
    wait_for("dependent registered behind first", || {
        core.dependents_of(0) == Some(vec![1u64])
    });
    core.test_hooks.lock().panic_dependent_dispatch = Some(1);
    resume.send(()).unwrap();
    assert!(
        first.recv_timeout(WAIT).unwrap().is_err(),
        "the dispatch panic must unwind"
    );
    let error = second.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(version(&core, 1)), "{error}");
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Published));
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Unknown));
    assert!(core.ensure_healthy().is_err());
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    drop(core);
    drop(db);
}

#[test]
fn warm_failure_after_published_keeps_installed_outcome() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (entered, resume) = core.table.pause_after_member(0);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1), put(2, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(1, 2)]);
    wait_for("dependent registered behind first", || {
        core.dependents_of(0) == Some(vec![1u64])
    });
    core.test_hooks.lock().fail_warm_published = Some(0);
    resume.send(()).unwrap();
    assert_eq!(
        first.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0)
    );
    let error = second.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(version(&core, 1)), "{error}");
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Published));
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Unknown));
    assert!(core.ensure_healthy().is_err());
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    drop(core);
    drop(db);
}

#[test]
fn staging_failure_fail_stops_returns_charges_and_replays() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.table.fail_insert_at_member(0);
    let error = core
        .write(fixture.operation(0, 1), vec![put(1, 1), put(2, 1)], None)
        .unwrap_err();
    assert_eq!(error.uncertain_version, Some(version(&core, 0)), "{error}");
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Unknown));
    assert!(core.ensure_healthy().is_err());
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    assert_eq!(returned(&core), 1);
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 2), Some(vec![1; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn panic_after_published_transition_fails_stop_and_returns_charges() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (entered, resume) = core.table.pause_after_member(0);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1), put(2, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(1, 2)]);
    wait_for("dependent registered behind first", || {
        core.dependents_of(0) == Some(vec![1u64])
    });
    core.test_hooks.lock().panic_after_published_transition = Some(0);
    resume.send(()).unwrap();
    assert!(
        first.recv_timeout(WAIT).is_err(),
        "the post-transition panic must unwind"
    );
    let error = second.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(version(&core, 1)), "{error}");
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Published));
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Unknown));
    assert!(core.ensure_healthy().is_err());
    let charges = core.admission.charges();
    assert_eq!(
        (charges.partition_batches, charges.partition_records),
        (0, 0)
    );
    assert_eq!(returned(&core), 2);
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 2), Some(vec![1; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn sixty_four_callers_with_one_slow_owner() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.max_pending_batches = 128;
        config.live_nvme.leased_write_window = Some(1);
        config.frame_packing = Some(crate::distributed::remote_db::FramePacking::Off);
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.clients[0]
        .client
        .lock()
        .leased_test_hold_next_completion();
    let slow = spawn_write(&core, fixture.operation(0, 1), vec![put(1000, 1)]);
    wait_for("the slow owner frame is in flight", || {
        core.clients[0].client.lock().leased_flights_in_flight() == 1
    });
    let mut callers = Vec::new();
    for index in 0..63u32 {
        let owner = 1 + index % 4;
        callers.push(spawn_write(
            &core,
            fixture.operation(owner, 100 + u64::from(index)),
            vec![put(2000 + index, 0x80)],
        ));
    }
    let mut versions = HashSet::new();
    for (index, caller) in callers.into_iter().enumerate() {
        let written = caller
            .recv_timeout(WAIT)
            .expect("a healthy owner caller finishes while owner 0 is held")
            .unwrap();
        assert!(versions.insert(written.sequence), "unique version");
        assert_eq!(value(&mut db, 2000 + index as u32), Some(vec![0x80; 32]));
    }
    assert_eq!(versions.len(), 63);
    core.clients[0].client.lock().leased_test_release_held();
    let slow_version = slow.recv_timeout(WAIT).unwrap().unwrap();
    assert!(versions.insert(slow_version.sequence));
    assert_eq!(versions.len(), 64);
    core.wait_settled().unwrap();
    assert_eq!(value(&mut db, 1000), Some(vec![1; 32]));
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

/// One stuck owner does not stop the others: far more writes than
/// `max_pending_batches` publish on the other owners while the oldest version
/// stays unresolved.
#[test]
fn a_held_owner_does_not_stop_writes_to_other_owners() {
    let fixture = hold_owner_fixture();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.clients[0]
        .client
        .lock()
        .leased_test_hold_next_completion();
    let slow = spawn_write(&core, fixture.operation(0, 1), vec![put(1000, 1)]);
    wait_for("the slow owner frame is in flight", || {
        core.clients[0].client.lock().leased_flights_in_flight() == 1
    });
    for index in 0..100u32 {
        let owner = 1 + index % 4;
        core.write(
            fixture.operation(owner, 100 + u64::from(index)),
            vec![put(2000 + index, 0x80)],
            None,
        )
        .unwrap();
    }
    assert_eq!(value(&mut db, 2099), Some(vec![0x80; 32]));
    assert_eq!(
        core.sequencer.reuse_next(),
        0,
        "the held version is uncrossed"
    );
    core.clients[0].client.lock().leased_test_release_held();
    slow.recv_timeout(WAIT).unwrap().unwrap();
    core.wait_settled().unwrap();
    assert_eq!(value(&mut db, 1000), Some(vec![1; 32]));
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

/// A window over several owners runs as one segment per owner change, with
/// versions in input order.
#[test]
fn a_window_over_several_owners_keeps_input_order() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let inputs: Vec<_> = (0..12u32)
        .map(|key| {
            (
                fixture.operation(key % 3, u64::from(key)),
                vec![put(key, 1)],
            )
        })
        .collect();
    let versions = core.submit_many(&inputs).unwrap();
    assert_eq!(
        versions,
        (0..12).map(|n| version(&core, n)).collect::<Vec<_>>()
    );
    core.wait_settled().unwrap();
    assert_eq!(value(&mut db, 11), Some(vec![1; 32]));
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

/// A window above one owner's share runs as consecutive segments.
#[test]
fn a_window_above_one_owners_share_is_admitted_in_segments() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.max_pending_batches = 128;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    assert!(core.admission.bounds().share < 128);
    let inputs: Vec<_> = (0..128u32)
        .map(|key| (fixture.operation(0, u64::from(key)), vec![put(key, 1)]))
        .collect();
    assert_eq!(core.submit_many(&inputs).unwrap().len(), 128);
    core.wait_settled().unwrap();
    assert_eq!(value(&mut db, 127), Some(vec![1; 32]));
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

/// Holds owner 0's next completion and starts one write on it.
fn hold_a_write(
    core: &Arc<WriteCore>,
    fixture: &Fixture,
) -> mpsc::Receiver<Result<BatchVersion, LocalDbError>> {
    core.clients[0]
        .client
        .lock()
        .leased_test_hold_next_completion();
    let held = spawn_write(core, fixture.operation(0, 1), vec![put(1000, 1)]);
    wait_for("the held owner frame is in flight", || {
        core.clients[0].client.lock().leased_flights_in_flight() == 1
    });
    held
}

fn release_held(core: &WriteCore) {
    core.clients[0].client.lock().leased_test_release_held();
}

/// Retries of a stalled write count against its owner's share, so they leave
/// the request budget to the other owners.
#[test]
fn retries_of_a_stalled_write_do_not_block_the_other_owners() {
    let fixture = hold_owner_fixture();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let held = hold_a_write(&core, &fixture);
    let bounds = core.admission.bounds();
    let retries: Vec<_> = (0..bounds.unfinished + 8)
        .map(|_| spawn_write(&core, fixture.operation(0, 1), vec![put(1000, 1)]))
        .collect();
    wait_for("the retries fill the share and queue behind it", || {
        core.admission.queued_waiters() == retries.len() - (bounds.share - 1)
    });
    core.write(fixture.operation(1, 2), vec![put(2, 2)], None)
        .unwrap();
    release_held(&core);
    let written = held.recv_timeout(WAIT).unwrap().unwrap();
    for retry in retries {
        assert_eq!(retry.recv_timeout(WAIT).unwrap().unwrap(), written);
    }
    core.wait_settled().unwrap();
    assert_eq!(value(&mut db, 2), Some(vec![2; 32]));
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

/// Callers parked on a full owner share are woken as its versions reach their
/// terminal state.
#[test]
fn callers_parked_on_a_full_owner_wake_at_terminal_releases() {
    let fixture = hold_owner_fixture();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let held = hold_a_write(&core, &fixture);
    let share = core.admission.bounds().share;
    let writers: Vec<_> = (0..share + 7)
        .map(|index| {
            let operation = fixture.operation(0, 10 + index as u64);
            spawn_write(&core, operation, vec![put(index as u32, 1)])
        })
        .collect();
    wait_for("the writes above the share are parked", || {
        core.admission.queued_waiters() == writers.len() - (share - 1)
    });
    release_held(&core);
    held.recv_timeout(WAIT).unwrap().unwrap();
    for writer in writers {
        writer.recv_timeout(WAIT).unwrap().unwrap();
    }
    core.wait_settled().unwrap();
    assert_eq!(value(&mut db, share as u32 + 6), Some(vec![1; 32]));
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

/// One owner takes all of `max_pending_batches`: there is no other owner to
/// keep room for.
#[test]
fn one_owner_admits_every_pending_batch() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("one-owner-share").unwrap(),
        1,
        128,
        shape(),
        2,
        |config| {
            config.max_pending_batches = 128;
            config.live_nvme.leased_write_window = Some(1);
            config.frame_packing = Some(crate::distributed::remote_db::FramePacking::Off);
        },
        |_| {},
    );
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.clients[0]
        .client
        .lock()
        .leased_test_hold_next_completion();
    let writers: Vec<_> = (0..128u32)
        .map(|key| {
            spawn_write(
                &core,
                fixture.operation(0, u64::from(key)),
                vec![put(key, 1)],
            )
        })
        .collect();
    wait_for("every write is allocated", || core.next_sequence() == 128);
    release_held(&core);
    for writer in writers {
        writer.recv_timeout(WAIT).unwrap().unwrap();
    }
    core.wait_settled().unwrap();
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

/// A panic between a version's allocation and its slot metadata fail-stops;
/// close still returns.
#[test]
fn a_panic_inside_allocation_does_not_hang_close() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().panic_in_allocation = true;
    assert!(
        core.write(fixture.operation(0, 1), vec![put(1, 1)], None)
            .is_err()
    );
    assert!(core.ensure_healthy().is_err());
    let started = Instant::now();
    assert!(db.shutdown().is_err());
    assert!(started.elapsed() < WAIT, "{:?}", started.elapsed());
    drop(core);
    drop(db);
}

/// A write whose hash owner holds more unfinished batches goes to the second
/// owner its operation id picks; a tie keeps the hash owner, and a retry stays
/// with its original.
#[test]
fn a_busy_hash_owner_sends_the_write_to_its_second_owner() {
    let mut fixture = hold_owner_fixture();
    fixture.config.pin_hash_owner = false;
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let partition_of = |endpoint: usize| fixture.config.endpoints[endpoint].partition;
    let owner_of = |sequence: u64| {
        core.durable_receipt(sequence)
            .unwrap()
            .appended()
            .address()
            .partition
    };
    core.write(fixture.operation(0, 5), vec![put(1, 1)], None)
        .unwrap();
    assert_eq!(
        owner_of(0),
        partition_of(0),
        "an idle tie keeps the hash owner"
    );
    wait_for("the first write returns its charge", || {
        core.admission.charges().partition_batches == 0
    });
    let held = hold_a_write(&core, &fixture);
    let operation = fixture.operation(0, 3);
    let second = second_owner(&operation, 0, fixture.config.endpoints.len());
    assert_ne!(second, 0);
    let written = core.write(operation, vec![put(3, 3)], None).unwrap();
    assert_eq!(owner_of(written.sequence), partition_of(second));
    assert_eq!(value(&mut db, 3), Some(vec![3; 32]));
    // The retry of the routed write is answered, not written again.
    assert_eq!(
        core.write(operation, vec![put(3, 3)], None).unwrap(),
        written
    );
    release_held(&core);
    held.recv_timeout(WAIT).unwrap().unwrap();
    core.wait_settled().unwrap();
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
    drop(db);
    // Recovery pages the routed batch from an owner its id does not hash to.
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 3), Some(vec![3; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn the_second_owner_differs_from_the_first_and_spreads() {
    let mut picked = [0usize; 5];
    for number in 0..1000u64 {
        let mut operation = [0u8; 16];
        operation[..8].copy_from_slice(&number.to_le_bytes());
        picked[second_owner(&operation, 2, 5)] += 1;
    }
    assert_eq!(picked[2], 0, "{picked:?}");
    assert!(
        [0, 1, 3, 4].iter().all(|&owner| picked[owner] > 150),
        "{picked:?}"
    );
}

#[test]
fn submit_dependent_without_waiting_caller_goes_to_tracker() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    // Pin the tracker at its next service turn under the publication lock.
    let (entered, entering) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    core.test_hooks.lock().actor_pause = Some((entered, resumed));
    core.publisher.wake();
    entering.recv_timeout(WAIT).unwrap();
    let (member_entered, member_resume) = core.table.pause_after_member(0);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1), put(2, 1)]);
    member_entered.recv_timeout(WAIT).unwrap();
    let submitted = core
        .submit(fixture.operation(1, 2), vec![put(1, 2)])
        .unwrap();
    assert_eq!(submitted, version(&core, 1));
    wait_for("submit dependent durable behind first", || {
        core.sequencer.resolution(1) == Some(Resolution::Durable)
            && core.dependents_of(0) == Some(vec![1u64])
    });
    member_resume.send(()).unwrap();
    assert_eq!(
        first.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0)
    );
    assert_eq!(
        core.sequencer.resolution(1),
        Some(Resolution::Durable),
        "the caller must hand a no-waiting dependent to the tracker"
    );
    resume.send(()).unwrap();
    wait_for("tracker publishes the submit dependent", || {
        core.sequencer.resolution(1) == Some(Resolution::Published)
    });
    core.wait_settled().unwrap();
    assert_eq!(value(&mut db, 1), Some(vec![2; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![1; 32]));
    assert_eq!(returned(&core), 2);
    assert_partition_charges_returned(&core);
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn sixty_four_callers_finish_while_one_large_insert_is_paused() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.max_pending_batches = 128;
        config.storage.batch_limits.max_operations = 8;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let (entered, resume) = core.table.pause_after_member(0);
    let large: Vec<Mutation> = (0..8).map(|index| put(1000 + index, index as u8)).collect();
    let slow = spawn_write(&core, fixture.operation(0, 1), large);
    entered.recv_timeout(WAIT).unwrap();
    let mut callers = Vec::new();
    for index in 0..63u32 {
        callers.push(spawn_write(
            &core,
            fixture.operation(index % 5, 100 + u64::from(index)),
            vec![put(2000 + index, 0x80)],
        ));
    }
    let mut versions = HashSet::new();
    for (index, caller) in callers.into_iter().enumerate() {
        let written = caller
            .recv_timeout(WAIT)
            .expect("a small put finishes while the large insert is paused")
            .unwrap();
        assert!(versions.insert(written.sequence), "unique version");
        assert_eq!(value(&mut db, 2000 + index as u32), Some(vec![0x80; 32]));
    }
    resume.send(()).unwrap();
    let slow_version = slow.recv_timeout(WAIT).unwrap().unwrap();
    assert!(
        versions.insert(slow_version.sequence),
        "unique slow version"
    );
    assert_eq!(versions.len(), 64);
    for index in 0..8u32 {
        assert_eq!(value(&mut db, 1000 + index), Some(vec![index as u8; 32]));
    }
    core.wait_settled().unwrap();
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn a_failure_sweep_returns_each_terminal_charge_once() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().pause_after_claim = Some(hook);
    let first = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    let second = spawn_write(&core, fixture.operation(1, 2), vec![put(1, 2)]);
    wait_for("dependent durable behind the claimed insert", || {
        core.dependents_of(0) == Some(vec![1u64])
            && core.sequencer.resolution(1) == Some(Resolution::Durable)
    });
    core.begin_failure(&LocalDbError::unknown(version(&core, 0), "injected sweep"));
    core.finish_failure();
    assert_eq!(returned(&core), 2);
    assert_partition_charges_returned(&core);
    resume.send(()).unwrap();
    assert!(first.recv_timeout(WAIT).unwrap().is_err());
    assert!(second.recv_timeout(WAIT).unwrap().is_err());
    assert_eq!(returned(&core), 2, "no charge returns twice");
    drop(core);
    drop(db);
}

#[test]
fn a_panic_before_the_charge_drop_still_returns_it() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().panic_before_terminal_drop = Some(0);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        core.write(fixture.operation(0, 1), vec![put(1, 1)], None)
    }));
    assert!(panic.is_err(), "the injected panic must unwind");
    assert!(core.ensure_healthy().is_err());
    assert_eq!(returned(&core), 1);
    assert_partition_charges_returned(&core);
    drop(core);
    drop(db);
}

#[test]
fn abandoning_a_claimed_slot_fail_stops() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().pause_after_claim = Some(hook);
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    core.publisher.abandon_window_sequence(&core, 0);
    assert!(core.ensure_healthy().is_err());
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Unknown));
    resume.send(()).unwrap();
    let error = writer.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(version(&core, 0)), "{error}");
    drop(core);
    drop(db);
}

#[test]
fn a_duplicate_dispatch_hands_off_once() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().before_handoff_claim = Some(hook);
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    assert!(!core.publisher.redispatch(&core, 0).unwrap());
    assert_eq!(core.publisher.handoffs_in_flight(), 1);
    resume.send(()).unwrap();
    assert_eq!(
        writer.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, 0)
    );
    assert!(!core.publisher.redispatch(&core, 0).unwrap());
    core.wait_settled().unwrap();
    assert_eq!(core.publisher.handoffs_in_flight(), 0);
    assert_eq!(returned(&core), 1);
    assert!(core.ensure_healthy().is_ok());
    drop(core);
    drop(db);
}

#[test]
fn a_retry_waiter_wakes_twice_and_the_owner_once() {
    let fixture = hold_owner_fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.clients[0]
        .client
        .lock()
        .leased_test_hold_next_completion();
    let (hook, claimed, resume) = gate();
    core.test_hooks.lock().pause_after_claim = Some(hook);
    let operation = fixture.operation(0, 1);
    let owner = spawn_write(&core, operation, vec![put(1, 1)]);
    wait_for("the owning caller parks", || {
        core.test_hooks.lock().caller_parks == 1
    });
    let retry = spawn_write(&core, operation, vec![put(1, 1)]);
    wait_for("the retry parks", || {
        core.test_hooks.lock().retry_parks == 1
    });
    // Taking the slot lock after a park count proves that waiter released it.
    drop(core.sequencer.slot(0).data.lock());
    core.clients[0].client.lock().leased_test_release_held();
    claimed.recv_timeout(WAIT).unwrap();
    wait_for("the retry parks again after the hand-off", || {
        core.test_hooks.lock().retry_parks == 2
    });
    drop(core.sequencer.slot(0).data.lock());
    resume.send(()).unwrap();
    for caller in [owner, retry] {
        assert_eq!(
            caller.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 0)
        );
    }
    {
        let hooks = core.test_hooks.lock();
        assert_eq!(
            (hooks.caller_wakes, hooks.retry_wakes),
            (1, 2),
            "(owner wakes, retry wakes)"
        );
    }
    drop(core);
    drop(db);
}

#[test]
fn only_a_worker_apply_counts_as_an_inline_install() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let installs = || {
        db.live_nvmeof_stats()
            .expect("live metrics")
            .counts
            .inline_installs
    };
    let worker_idle = || {
        wait_for("the worker turn ends", || {
            core.publisher.harvesters_in_flight() == 0
        });
    };
    core.write(fixture.operation(0, 1), vec![put(1, 1)], None)
        .unwrap();
    worker_idle();
    assert_eq!(installs(), 0, "the caller applied, the worker did not");
    core.submit(fixture.operation(0, 2), vec![put(2, 2)])
        .unwrap();
    core.wait_published_before(2).unwrap();
    worker_idle();
    assert_eq!(installs(), 1, "no caller waits, so the worker applied");
    core.wait_settled().unwrap();
    drop(core);
    drop(db);
}

#[test]
fn a_worker_claim_panic_fail_stops_without_deadlock() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().panic_after_claim = Some(0);
    core.submit(fixture.operation(0, 1), vec![put(1, 1)])
        .unwrap();
    wait_for("the worker claim panic settles Unknown", || {
        core.sequencer.resolution(0) == Some(Resolution::Unknown)
    });
    assert!(core.ensure_healthy().is_err());
    drop(core);
    drop(db);
}

/// Every batch of one chain waits on its predecessor and no caller waits, so
/// the thread that publishes the head publishes the whole chain. It must walk
/// the chain iteratively: one stack level per link overflows a small stack.
#[test]
fn a_long_same_key_chain_publishes_without_recursion() {
    const LINKS: u64 = 4000;
    let fixture = Fixture::new_with_config(8192, shape(), 64, |config| {
        config.max_pending_batches = 4096;
        config.fixed_window = true;
        config.max_pending_bytes = 64 * 1024 * 1024;
        config.storage.wal_file_bytes = 1 << 20;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().hold_publication = Some(0);
    // Five owners: one partition holds at most 1024 unpublished batches.
    for link in 0..LINKS {
        let owner = (link % 5) as u32;
        core.submit(fixture.operation(owner, 1 + link), vec![put(1, link as u8)])
            .unwrap();
    }
    let last = LINKS - 1;
    // A registration stays while the head is held, so each link is checked
    // until it first shows.
    let checked = std::cell::Cell::new(1);
    wait_for("every link waits on its predecessor", || {
        while checked.get() < LINKS
            && core.dependents_of(checked.get() - 1) == Some(vec![checked.get()])
        {
            checked.set(checked.get() + 1);
        }
        checked.get() == LINKS
    });
    core.test_hooks.lock().hold_publication = None;
    let publisher = Arc::clone(&core);
    let applied = thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(move || publisher.publisher.redispatch(&publisher, 0))
        .unwrap()
        .join()
        .expect("the chain walk must not overflow")
        .unwrap();
    assert!(applied, "the head publishes on this thread");
    assert_eq!(core.sequencer.resolution(last), Some(Resolution::Published));
    core.wait_settled().unwrap();
    assert!(core.ensure_healthy().is_ok());
    assert_eq!(value(&mut db, 1), Some(vec![last as u8; 32]));
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn oversized_batch_is_refused_before_allocation_and_leaves_no_hole() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.storage.batch_limits.max_encoded_bytes = 1024;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let oversized = Mutation::Put {
        keyspace: KeySpace(0),
        key: 1u32.to_be_bytes().to_vec().into(),
        value: vec![7; 4096].into(),
    };
    let error = core
        .write(fixture.operation(0, 1), vec![oversized], None)
        .unwrap_err();
    assert!(error.message().contains("TooLarge"), "{error}");
    assert_eq!(core.next_sequence(), 0);
    assert_eq!(core.sequencer.reuse_next(), 0);
    assert!(core.ensure_healthy().is_ok());
    let written = core
        .write(fixture.operation(0, 2), vec![put(2, 2)], None)
        .unwrap();
    assert_eq!(written, version(&core, 0));
    core.wait_settled().unwrap();
    assert_eq!(value(&mut db, 2), Some(vec![2; 32]));
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 2), Some(vec![2; 32]));
    assert!(reopened.core.ensure_healthy().is_ok());
    reopened.shutdown().unwrap();
}

#[test]
fn submit_many_split_segments_all_apply_without_timeout() {
    let fixture = Fixture::new_with_config(128, shape(), 2, |config| {
        config.storage.max_batches_per_partition = 1;
    });
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let inputs = vec![
        (fixture.operation(0, 1), vec![put(1, 1)]),
        (fixture.operation(0, 2), vec![put(2, 2)]),
    ];
    let versions = core.submit_many(&inputs).unwrap();
    assert_eq!(versions, vec![version(&core, 0), version(&core, 1)]);
    core.drain().unwrap();
    for sequence in [0, 1] {
        assert!(
            !core.sequencer.slot(sequence).data.lock().caller_applies,
            "no caller waits for sequence {sequence}"
        );
    }
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![2; 32]));
    core.wait_settled().unwrap();
    assert_eq!(core.admission.charges(), AdmissionCharges::default());
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn write_relocated_caller_applies_and_returns_address() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    let (written, address) = core
        .write_relocated(fixture.operation(0, 1), vec![put(1, 1)])
        .unwrap();
    assert_eq!(written, version(&core, 0));
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Published));
    assert!(address.len > 0, "relocation returned its owner address");
    assert_eq!(
        value(&mut db, 1),
        None,
        "a relocated copy inserts no index entry"
    );
    core.wait_settled().unwrap();
    drop(core);
    db.shutdown().unwrap();
}

#[test]
fn stop_bound_fails_database_and_wakes_paused_handoff() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.test_hooks.lock().stop_timeout = Some(Duration::from_millis(200));
    let expected = version(&core, 0);
    let (hook, entered, resume) = gate();
    core.test_hooks.lock().before_handoff_claim = Some(hook);
    let writer = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
    entered.recv_timeout(WAIT).unwrap();
    let shutdown = spawn(&core, |core| core.shutdown());
    assert!(
        shutdown.recv_timeout(WAIT).unwrap().is_err(),
        "the stop bound must fail the database"
    );
    assert_eq!(core.publisher.handoffs_in_flight(), 1);
    resume.send(()).unwrap();
    let error = writer.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(error.uncertain_version, Some(expected), "{error}");
    assert_eq!(core.publisher.handoffs_in_flight(), 0);
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Unknown));
    drop(core);
    drop(db);
}
