use super::*;
use crate::distributed::remote_db::pipeline_tests::{Fixture, test_parallel_publication};

/// Observable-progress guard. No test waits on a clock premise: the condition
/// is a counter or flag another thread sets, and this bound only turns a hang
/// into a named failure.
const WAIT: std::time::Duration = std::time::Duration::from_secs(30);

fn wait_for(what: &str, condition: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + WAIT;
    while !condition() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        std::thread::yield_now();
    }
}

#[test]
fn begin_failure_fences_cached_and_completed_values_before_notifications() {
    use crate::distributed::codec::Mutation;
    use crate::key_shape::KeySpace;

    let fixture = Fixture::new();
    let mut database = fixture.open();
    let key = 17u32.to_be_bytes();
    database
        .write_batch(
            fixture.operation(0, 17),
            vec![Mutation::Put {
                keyspace: KeySpace(0),
                key: key.to_vec().into(),
                value: vec![7; 32].into(),
            }],
        )
        .unwrap();
    // The first read fills the read cache from the owner; the second is a
    // cache hit that no owner round trip would gate.
    assert_eq!(
        database.get(KeySpace(0), &key).unwrap().as_deref(),
        Some(&[7u8; 32][..])
    );
    let hits = database.read_cache_stats().hits;
    assert!(database.get(KeySpace(0), &key).unwrap().is_some());
    assert_eq!(
        database.read_cache_stats().hits,
        hits + 1,
        "the value is served from the cache before the failure"
    );
    let core = Arc::clone(&database.core);
    // A transport read that finished before the failure: the owner read is
    // submitted for the member the index names, with the cache emptied so
    // the bytes come from the owner, and waited until its flight is ready.
    // Live cut, not the published floor: a parallel tracker advances the floor
    // in batches, so it can lag an acknowledged write that is already inserted.
    let cut = core.table.live_cut();
    let position = core
        .table
        .get(KeySpace(0), &key, cut)
        .unwrap()
        .expect("the written key is indexed");
    let partition = core
        .table
        .locations()
        .resolve(position.location_id())
        .expect("the position names a location")
        .partition;
    let node = core
        .config
        .endpoints
        .iter()
        .position(|endpoint| endpoint.partition == partition)
        .expect("the position names a served partition");
    database.clear_read_cache();
    let address = position
        .resolve_address(core.table.locations())
        .expect("the position resolves");
    let completed = core.reads.submit_member(node, address).unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    while completed.try_result().unwrap().is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "the owner read did not complete"
        );
        std::thread::yield_now();
    }
    {
        // No index-writer lock exists in the hybrid: the coordinator's index
        // lives in `table`, whose flusher threads the read gates never touch.
        // `begin_failure` is atomic-only: it publishes the failure without the
        // actor, so it is safe while a pass may still be in flight.
        core.begin_failure(&LocalDbError::new("injected publication failure"));
        // A transport value that completed before the failure must fail its
        // final serving gate (the `try_result`/`finish` Acquire on `failed`),
        // and every later read fails at its entry gate. None of these gates
        // takes the index writer or the publication actor.
        assert!(completed.try_result().is_err());
        assert!(completed.finish_member().is_err());
        assert!(core.ensure_healthy().is_err());
        assert!(core.reads.failed());
        assert!(database.validate_cached_read().is_err());
        assert!(database.get(KeySpace(0), &key).is_err());
        assert!(database.exists(KeySpace(0), &key).is_err());
        assert!(database.get_many(KeySpace(0), &[key.to_vec()]).is_err());
        assert!(database.checkpoint().is_err());
    }
    core.finish_failure();
    core.finish_failure();
    assert!(core.shutdown().is_err());
    assert!(
        core.first_failure
            .get()
            .unwrap()
            .contains("injected publication failure")
    );
}

#[test]
fn finish_failure_releases_every_waiter_without_reusing_unknowns() {
    use crate::distributed::types::BatchVersion;
    use std::time::Instant;

    let fixture = Fixture::new();
    let database = fixture.open();
    let core = Arc::clone(&database.core);
    let sequence = core.sequencer.allocate(crate::distributed::types::BatchId {
        database: fixture.config.storage.database,
        operation: fixture.operation(0, 18),
    });
    let version = BatchVersion {
        epoch: core.epoch,
        sequence,
    };
    let credit = core
        .admission
        .reserve(core.config.max_pending_bytes, || core.ensure_healthy())
        .unwrap();
    let read_generation = core.reads.admission_generation();
    let (started, starting) = mpsc::sync_channel(4);
    let (finished, finishing) = mpsc::sync_channel(4);
    std::thread::scope(|scope| {
        let slot_started = started.clone();
        let slot_finished = finished.clone();
        let core = &core;
        scope.spawn(move || {
            slot_started.send(()).unwrap();
            let result = core.sequencer.wait(version, Instant::now() + WAIT);
            slot_finished.send(result.map(|_| ())).unwrap();
        });
        let prefix_started = started.clone();
        let prefix_finished = finished.clone();
        scope.spawn(move || {
            prefix_started.send(()).unwrap();
            prefix_finished
                .send(core.wait_published_before(sequence + 1))
                .unwrap();
        });
        let read_started = started.clone();
        let read_finished = finished.clone();
        scope.spawn(move || {
            read_started.send(()).unwrap();
            read_finished
                .send(
                    core.reads
                        .wait_admission(read_generation, Some(Instant::now() + WAIT)),
                )
                .unwrap();
        });
        scope.spawn(move || {
            started.send(()).unwrap();
            finished
                .send(
                    core.admission
                        .reserve(1, || core.ensure_healthy())
                        .map(drop),
                )
                .unwrap();
        });
        for _ in 0..4 {
            starting.recv_timeout(WAIT).unwrap();
        }
        wait_for("admission waiter queued", || {
            core.admission.queued_waiters() == 1
        });
        core.begin_failure(&LocalDbError::new("injected waiter failure"));
        core.finish_failure();
        for _ in 0..4 {
            let result = finishing.recv_timeout(WAIT).unwrap();
            assert!(
                result.is_err(),
                "a waiter outlived the injected failure: {result:?}"
            );
        }
    });
    assert_eq!(
        core.sequencer.resolution(sequence),
        Some(Resolution::Unknown)
    );
    core.release_sequence(sequence).unwrap();
    assert_eq!(core.sequencer.reuse_next(), sequence);
    assert_eq!(
        core.sequencer
            .slot(sequence)
            .data
            .lock()
            .outcome
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap_err()
            .uncertain_version,
        Some(version)
    );
    drop(credit);
    assert!(core.shutdown().is_err());
}

/// Replaces the deleted PublicationTracker sparse test on the live
/// publisher: an independent later batch publishes past an unresolved
/// floor, the same-key chain waits as dependents, the installed view
/// excludes exactly the unpublished generations in [floor, upper] (an
/// ABORTED generation included), and no slot returns to the ring until the
/// floor passes every PUBLISHED and ABORTED generation.
#[test]
fn sparse_view_excludes_exactly_unpublished_and_floor_passes_resolved() {
    use crate::distributed::codec::Mutation;
    use crate::distributed::types::BatchVersion;
    use crate::key_shape::KeySpace;
    use std::time::Instant;

    let put = |key: u32, value: u8| Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    };
    // The published-prefix view: this pins the sparse-cut exclusion. The native
    // live cut admits the independent batch past the unresolved floor and is
    // covered in `scenario_tests/visibility.rs`.
    let fixture = Fixture::new().global_prefix();
    let mut database = fixture.open();
    let core = Arc::clone(&database.core);
    let version = |sequence| BatchVersion {
        epoch: core.epoch,
        sequence,
    };
    let held_client = Arc::clone(&core.clients[0].client);
    let held = held_client.lock();
    let gap = database
        .submit(fixture.operation(0, 1), vec![put(0, 1)])
        .unwrap();
    let chained = database
        .submit(fixture.operation(1, 2), vec![put(0, 2), put(1, 2)])
        .unwrap();
    let successor = database
        .submit(fixture.operation(1, 3), vec![put(1, 3)])
        .unwrap();
    let failed = fixture.operation(3, 4);
    core.test_hooks.lock().fail_prepared_operation = Some(failed);
    assert!(database.submit(failed, vec![put(4, 4)]).is_err());
    let independent = database
        .submit(fixture.operation(2, 5), vec![put(3, 5)])
        .unwrap();
    assert_eq!(
        [gap, chained, successor, independent].map(|version| version.sequence),
        [0, 1, 2, 4]
    );
    let deadline = Instant::now() + WAIT;
    for sequence in [1, 2, 4] {
        while !core.publication_settled(sequence) {
            core.ensure_healthy().unwrap();
            assert!(
                Instant::now() < deadline,
                "owner receipts were not processed"
            );
            std::thread::yield_now();
        }
    }
    // Owner 0 is held: the gap is READY in its queue, never durable.
    assert_eq!(core.sequencer.resolution(0), Some(Resolution::Ready));
    assert_eq!(core.sequencer.resolution(1), Some(Resolution::Durable));
    assert_eq!(core.sequencer.resolution(2), Some(Resolution::Durable));
    assert_eq!(core.sequencer.resolution(3), Some(Resolution::Aborted));
    assert_eq!(core.sequencer.resolution(4), Some(Resolution::Published));
    {
        // Parallel publication parks dependents on their predecessor's slot,
        // so the state map stays empty; the helper reads the store the mode
        // fills.
        let next = core.with_publisher(|state| state.published_next).unwrap();
        assert_eq!(next, 0);
        assert_eq!(core.dependents_of(0), Some(vec![1]));
        assert_eq!(core.dependents_of(1), Some(vec![2]));
    }
    assert_eq!(
        core.sequencer.reuse_next(),
        0,
        "no slot passes the unresolved floor"
    );
    assert_eq!(core.retained_slots(), 5);
    // Deviation (M) from native (PARITY.md, "Read visibility past an unresolved
    // prefix"): reads resolve at the publication cut, which stops at the floor,
    // so key 3 (sequence 4, published beyond it) is invisible until the floor
    // passes. The loop after `drain` below is the counter-control.
    assert!(
        database
            .get(KeySpace(0), &3u32.to_be_bytes())
            .unwrap()
            .is_none()
    );
    assert!(
        database
            .get(KeySpace(0), &0u32.to_be_bytes())
            .unwrap()
            .is_none()
    );
    assert!(
        database
            .get(KeySpace(0), &1u32.to_be_bytes())
            .unwrap()
            .is_none()
    );

    drop(held);
    database.drain().unwrap();
    assert_eq!(core.published_next(), 5);
    for sequence in [0, 1, 2, 4] {
        assert!(core.is_published(version(sequence)));
    }
    core.wait_settled().unwrap();
    assert_eq!(core.sequencer.reuse_next(), 5);
    for (key, expected) in [(0u32, Some(2u8)), (1, Some(3)), (3, Some(5)), (4, None)] {
        assert_eq!(
            database
                .get(KeySpace(0), &key.to_be_bytes())
                .unwrap()
                .map(|value| value[0]),
            expected
        );
    }
    drop(core);
    database.shutdown().unwrap();
}

/// The publication actor's evidence is recorded on the pass that publishes,
/// and the caller's park is charged to the floor counters. The write path waits
/// for its own slot outcome before it asks the floor, so holding *this* write's
/// handoff would block it in `sequencer.wait`, never at the floor: the park is
/// exercised by a later, independent write behind a held lower sequence. That
/// later write is held behind the parked actor, so its receipt is handed over
/// and the actor's pass — not an inline pass — publishes it beyond the hole.
#[test]
fn publication_actor_evidence_is_recorded_on_the_publishing_pass() {
    use crate::distributed::codec::Mutation;
    use crate::key_shape::KeySpace;
    // Single-writer actor-pass evidence: record_actor_busy counts only
    // PassRunner::Actor turns; parallel harvesters run PassRunner::Worker.
    if test_parallel_publication() {
        return;
    }

    // The floor-wait evidence exists only in `global_prefix` visibility: the
    // native acknowledgement skips the floor and records
    // `native_ack_waits_avoided` instead (see `scenario_tests/visibility.rs`).
    let fixture = Fixture::new().global_prefix();
    let database = fixture.open();
    let core = Arc::clone(&database.core);
    let before = database
        .live_nvmeof_stats()
        .expect("the fixture opens live metric counters")
        .counts;
    // Owner 0's head is held before its hand-off: nothing below sequence 1 can
    // publish, so the later batch's slot resolves but its caller waits at the
    // floor.
    let (paused, publishing) = mpsc::sync_channel(1);
    let (resume, resuming) = mpsc::sync_channel(1);
    core.test_hooks.lock().before_publish = Some((paused, resuming));
    // Park the actor under the publication lock: the later frame's inline
    // attempt falls back and its receipt is queued, so the actor's pass — not
    // an inline pass — publishes it and records the actor evidence.
    let (actor_entering, actor_parked) = mpsc::sync_channel(1);
    let (actor_resuming, actor_paused) = mpsc::sync_channel(1);
    core.test_hooks.lock().actor_pause = Some((actor_entering, actor_paused));
    // A plain item, not a closure: both threads move it.
    fn put_one(key: u32) -> Mutation {
        Mutation::Put {
            keyspace: KeySpace(0),
            key: key.to_be_bytes().to_vec().into(),
            value: vec![7; 32].into(),
        }
    }
    let head = {
        let core = Arc::clone(&core);
        let operation = fixture.operation(0, 31);
        std::thread::spawn(move || core.write(operation, vec![put_one(31)], None))
    };
    publishing
        .recv_timeout(WAIT)
        .expect("the worker reached its hand-off pause");
    let later = {
        let core = Arc::clone(&core);
        let operation = fixture.operation(1, 32);
        std::thread::spawn(move || core.write(operation, vec![put_one(32)], None))
    };
    // The later frame falls back behind the parked actor: its receipt is
    // queued and the actor holds it under the lock.
    actor_parked
        .recv_timeout(WAIT)
        .expect("the actor parked under its lock");
    actor_resuming.send(()).expect("the actor resumes");
    // The actor publishes the later batch beyond the hole: its own outcome is
    // installed but the hole holds the watermark, so its caller parks on a
    // floor shard.
    wait_for("the later caller parked on the held floor", || {
        core.floor.parked_waiters() >= 1
    });
    assert_eq!(core.published_next(), 0, "the hole holds the frontier");
    resume.send(()).expect("the worker pause is armed");
    head.join().unwrap().expect("the held write completes");
    later.join().unwrap().expect("the later write completes");
    let after = database.live_nvmeof_stats().unwrap().counts;
    assert!(
        after.actor_passes > before.actor_passes,
        "the publishing passes are counted: {} -> {}",
        before.actor_passes,
        after.actor_passes
    );
    assert!(
        after.actor_busy_ns > before.actor_busy_ns,
        "the pass time is charged: {} -> {}",
        before.actor_busy_ns,
        after.actor_busy_ns
    );
    assert_eq!(
        after.actor_busy_samples, after.actor_passes,
        "every counted pass is also timed"
    );
    assert!(
        after.publication_lag_samples > before.publication_lag_samples,
        "the hand-off is sampled for lag: {} -> {}",
        before.publication_lag_samples,
        after.publication_lag_samples
    );
    assert!(
        after.max_publication_queue_depth >= 1,
        "the inbox depth peaks at the hand-off: {}",
        after.max_publication_queue_depth
    );
    assert!(
        after.floor_wait_parks > before.floor_wait_parks,
        "the parked wait is charged as a park: {} -> {}",
        before.floor_wait_parks,
        after.floor_wait_parks
    );
    assert!(
        after.floor_wait_samples > before.floor_wait_samples,
        "the floor wait is sampled: {} -> {}",
        before.floor_wait_samples,
        after.floor_wait_samples
    );
    database.shutdown().unwrap();
}

/// The readable wait split separates the caller's own publication from the
/// earlier unresolved prefix. A write that published beyond a held head spends
/// its whole wait on the prefix; its own interval is the wait entry itself.
#[test]
fn readable_wait_split_charges_the_earlier_prefix() {
    use crate::distributed::codec::Mutation;
    use crate::key_shape::{KeyShape, KeySpace, KeyType};

    // Only the writes below are eligible for the readable split: the stage
    // budget is armed at open.
    // The split times the acknowledgment's prefix wait, which exists only in
    // `global_prefix` visibility: `native` acknowledges on the batch's own
    // outcome and records `native_ack_waits_avoided` instead.
    let fixture = Fixture::new_with_config(
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.write_profile_limit = 4;
            config.visibility = crate::distributed::remote_db::VisibilityMode::GlobalPrefix;
        },
    );
    let database = fixture.open();
    let core = Arc::clone(&database.core);
    let before = database
        .live_nvmeof_stats()
        .expect("the fixture opens live metric counters")
        .counts;
    // Sequence 0 is allocated, then held before encoding. Its injected
    // encoding failure aborts it, so nothing below it publishes until the test
    // releases the hold: the head is the earlier unresolved prefix.
    let aborted = fixture.operation(0, 1);
    let (encoding_entered, encoding) = mpsc::sync_channel(1);
    let (encoding_resume, resume) = mpsc::sync_channel(1);
    let (wait_entered, waiting) = mpsc::sync_channel(1);
    {
        let mut hooks = core.test_hooks.lock();
        hooks.fail_prepared_operation = Some(aborted);
        hooks.before_preparation = Some((encoding_entered, resume));
        hooks.drain_wait_entered = Some(wait_entered);
    }
    let head = {
        let core = Arc::clone(&core);
        std::thread::spawn(move || {
            core.write(
                aborted,
                vec![
                    Mutation::Put {
                        keyspace: KeySpace(0),
                        key: 1u32.to_be_bytes().to_vec().into(),
                        value: vec![1; 32].into(),
                    },
                    Mutation::Put {
                        keyspace: KeySpace(0),
                        key: 2u32.to_be_bytes().to_vec().into(),
                        value: vec![1; 32].into(),
                    },
                ],
                None,
            )
        })
    };
    encoding
        .recv_timeout(WAIT)
        .expect("the head is held before encoding");
    // An independent write publishes beyond the held head and parks in the
    // readable wait: its own batch is published, the prefix is not.
    let independent = {
        let core = Arc::clone(&core);
        let operation = fixture.operation(2, 3);
        std::thread::spawn(move || {
            core.write(
                operation,
                vec![Mutation::Put {
                    keyspace: KeySpace(0),
                    key: 9u32.to_be_bytes().to_vec().into(),
                    value: vec![9; 32].into(),
                }],
                None,
            )
        })
    };
    waiting
        .recv_timeout(WAIT)
        .expect("the independent write reaches the readable wait");
    // Floor after the progress signal, so the prefix interval is unambiguous.
    std::thread::sleep(std::time::Duration::from_millis(2));
    encoding_resume
        .send(())
        .expect("the head's encoding hold is released");
    let head = head.join().expect("the head thread joins");
    assert!(
        head.is_err(),
        "the injected encoding failure aborted the head"
    );
    independent
        .join()
        .expect("the independent thread joins")
        .expect("the independent write is acknowledged once the floor crosses");
    let after = database
        .live_nvmeof_stats()
        .expect("the fixture keeps its live metric counters")
        .counts;
    assert_eq!(
        after.leased_put_readable_own_samples,
        before.leased_put_readable_own_samples + 1,
        "one sampled write records one own-publication sample"
    );
    assert_eq!(
        after.leased_put_readable_prefix_samples,
        before.leased_put_readable_prefix_samples + 1,
        "one sampled write records one prefix sample"
    );
    let own_ns = after.leased_put_readable_own_ns - before.leased_put_readable_own_ns;
    let prefix_ns = after.leased_put_readable_prefix_ns - before.leased_put_readable_prefix_ns;
    assert!(
        prefix_ns >= 1_000_000,
        "the held head charges at least the 2 ms hold to the prefix: own {own_ns} ns, prefix {prefix_ns} ns"
    );
    assert!(
        own_ns < prefix_ns,
        "the wait is the earlier prefix, not the own publication: own {own_ns} ns, prefix {prefix_ns} ns"
    );
    database.shutdown().unwrap();
}
