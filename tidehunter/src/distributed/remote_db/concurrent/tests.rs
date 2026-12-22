//! Real five-node mTLS/Value-WAL regressions. Holding the existing authenticated
//! control stream mutex pauses append actors, not a mock storage implementation.
use super::super::pipeline_tests::Fixture;
use super::*;
use crate::distributed::hybrid::{SnapshotConfig, spawn_snapshot_thread};
use crate::distributed::tcp::HeldWrite;
use crate::metrics::get_histogram_sum_count;
use std::time::{Duration, Instant};

/// Liveness guard for hook handshakes; never a latency bound.
const WAIT: Duration = Duration::from_secs(30);
/// Bounds a wait that only a hang can exhaust.
const HANG_GUARD: Duration = Duration::from_secs(120);

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}
fn get(db: &ConcurrentRemoteDatabase, key: u32) -> Option<Vec<u8>> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .unwrap()
        .map(|value| value.to_vec())
}

/// Native parity for read admission: load alone never fails an ordinary read
/// (it passes no deadline), and only an explicit deadline can expire.
#[test]
fn ordinary_reads_never_fail_on_load_and_explicit_deadlines_expire() {
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    fixture.config.max_pending_reads = 1;
    let original = fixture.open();
    let db = Arc::new(ConcurrentRemoteDatabase::new(original).unwrap());
    let held = db
        .reads
        .hold_admission_for_test(1, 0)
        .expect("the test holds the only read credit");
    let observed = db.read_admission_generation();
    let (entered, resume) = db.reads.pause_admission_wait();
    let waiter_db = Arc::clone(&db);
    let (finished, result) = mpsc::sync_channel(1);
    let waiter = thread::spawn(move || {
        let _ = finished.send(waiter_db.wait_read_admission(observed, None));
    });
    let (credits, generation) = entered
        .recv_timeout(WAIT)
        .expect("the waiter must reach the admission wait");
    assert_eq!(credits, 1, "the request holds the only read credit");
    assert_eq!(
        generation, observed,
        "the waiter must observe no credit change"
    );
    resume.send(()).expect("the paused waiter resumes");
    drop(held);
    result
        .recv_timeout(WAIT)
        .expect("a retired credit must wake the waiter")
        .expect("a wait with no deadline must not fail on load");
    waiter.join().unwrap();
    let error = db
        .wait_read_admission(
            db.read_admission_generation(),
            Some(Instant::now() - Duration::from_millis(1)),
        )
        .unwrap_err();
    assert!(error.to_string().contains("deadline"), "{error}");
    Arc::try_unwrap(db).ok().unwrap().shutdown().unwrap();
}

/// A terminal read failure is one fail-stop state: it fences reads, cached-read
/// validation, writes and shutdown. The poison is injected at the read
/// authority, so this proves the sharing; the trigger is covered by
/// `live_lane`'s own failure cases.
#[test]
fn a_read_failure_fences_reads_writes_and_shutdown() {
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    let original = fixture.open();
    original
        .write_batch(fixture.operation(0, 40), vec![put(0, 3)])
        .unwrap();
    let db = ConcurrentRemoteDatabase::new(original).unwrap();
    db.reads.poison();
    assert!(db.validate_cached_read().is_err());
    assert!(db.get(KeySpace(0), &0u32.to_be_bytes()).is_err());
    assert!(db.get(KeySpace(0), &99u32.to_be_bytes()).is_err());
    assert!(
        db.write_batch(fixture.operation(1, 41), vec![put(1, 4)])
            .is_err(),
        "a poisoned read authority fences the writer"
    );
    assert!(db.shutdown().is_err(), "shutdown reports the read failure");
}

#[test]
fn first_failure_is_utf8_bounded_and_not_overwritten() {
    let slot = std::sync::OnceLock::new();
    let message = "é".repeat(4096);
    record_first_failure(&slot, Some(5), None, "failure", &message);
    record_first_failure(&slot, None, None, "later", &"other");
    let captured = slot.get().unwrap();
    assert!(captured.len() <= 4096);
    assert!(captured.contains("owner=Some(5)"));
    assert!(!captured.contains("other"));
}

#[test]
fn blocked_appends_allow_committed_reads_and_overlap_distinct_nodes() {
    let fixture = Fixture::new();
    let mut original = fixture.open();
    original
        .write_batch(fixture.operation(4, 0), vec![put(0, 9)])
        .unwrap();
    assert!(
        original
            .get(KeySpace(0), &0u32.to_be_bytes())
            .unwrap()
            .is_some()
    );
    // The cut sample below is the published floor, which a parallel tracker
    // advances after the acknowledgement: settle so the baseline batch is
    // covered before capturing it. The held appends stay unpublished, so the
    // reader equality below still tests that the cut does not advance.
    original.core.wait_settled().unwrap();
    let old_cut = original.core.table.current();
    let connections: Vec<_> = original
        .core
        .clients
        .iter()
        .take(2)
        .map(|worker| worker.client.clone())
        .collect();
    let held: Vec<_> = connections.iter().map(|client| client.lock()).collect();
    let db = Arc::new(ConcurrentRemoteDatabase::new(original).unwrap());
    let (replies, received) = mpsc::channel();
    let mut writers = Vec::new();
    for node in 0..2 {
        let db = db.clone();
        let replies = replies.clone();
        let operation = fixture.operation(node, u64::from(node) + 10);
        writers.push(thread::spawn(move || {
            replies
                .send(db.write_batch(
                    operation,
                    vec![
                        put(1 + node * 2, 10 + node as u8),
                        put(2 + node * 2, 10 + node as u8),
                    ],
                ))
                .unwrap();
        }));
    }
    // Both blocked writes are READY in their own owner queues; capture the
    // pipeline counters at that instant (the owners are still held).
    let dispatched = {
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            if (0..2).all(|owner| db.database.core.clients[owner].queue.snapshot().2.len() == 1) {
                break Some(db.pipeline_stats());
            }
            if Instant::now() >= deadline {
                break None;
            }
            thread::yield_now();
        }
    };
    let (read_reply, read_result) = mpsc::sync_channel(1);
    let reader_db = db.clone();
    let reader = thread::spawn(move || {
        let cached = reader_db.get(KeySpace(0), &0u32.to_be_bytes());
        let absent = reader_db.get(KeySpace(0), &99u32.to_be_bytes());
        let cut = reader_db.published_cut();
        read_reply.send((cached, absent, cut)).unwrap();
    });
    let completed_read = read_result.recv_timeout(HANG_GUARD);
    let early_reply = received.try_recv();
    // Release even when the bounded observation failed, so assertion unwinding
    // cannot strand the real append workers behind a test-owned stream guard.
    drop(held);
    let first = received.recv_timeout(HANG_GUARD).unwrap().unwrap();
    let second = received.recv_timeout(HANG_GUARD).unwrap().unwrap();
    for writer in writers {
        writer.join().unwrap();
    }
    reader.join().unwrap();
    // The per-node reads below sample the published floor, which a parallel
    // tracker advances after the acknowledgements: settle so every completed
    // write is covered before the loop reads.
    db.database.core.wait_settled().unwrap();
    let stats = dispatched.unwrap();
    assert_eq!(stats.concurrent_pending_peak, 2);
    // Exactly the baseline worker group exists: both new owners are held, so
    // their READY entries cannot form another group yet.
    assert_eq!(stats.append_requests, 1);
    assert!(matches!(early_reply, Err(mpsc::TryRecvError::Empty)));
    let (cached, absent, cut) = completed_read.unwrap();
    assert_eq!(cached.unwrap().unwrap().as_ref(), &[9; 32]);
    assert!(absent.unwrap().is_none());
    assert_eq!(cut.unwrap(), old_cut);
    assert_ne!(first, second);
    for node in 0..2 {
        let cut = db.published_cut().unwrap();
        let table = db.hybrid_table();
        let a = table
            .get(KeySpace(0), &(1 + node * 2u32).to_be_bytes(), cut)
            .unwrap()
            .unwrap();
        let b = table
            .get(KeySpace(0), &(2 + node * 2u32).to_be_bytes(), cut)
            .unwrap()
            .unwrap();
        // Both members of one batch carry the same batch version.
        assert_eq!(a.batch(), b.batch());
        assert!(
            table
                .get(KeySpace(0), &(1 + node * 2u32).to_be_bytes(), old_cut)
                .unwrap()
                .is_none()
        );
        assert_eq!(get(&db, 1 + node * 2), Some(vec![10 + node as u8; 32]));
        assert_eq!(get(&db, 2 + node * 2), Some(vec![10 + node as u8; 32]));
    }
    db.write_core().flush_index().unwrap();
    Arc::try_unwrap(db).ok().unwrap().shutdown().unwrap();
    // A client clone keeps the live connection registry (and its lock) alive.
    drop(connections);
    let reopened = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    assert_eq!(get(&reopened, 0), Some(vec![9; 32]));
    for node in 0..2 {
        assert_eq!(
            get(&reopened, 1 + node * 2),
            Some(vec![10 + node as u8; 32])
        );
        assert_eq!(
            get(&reopened, 2 + node * 2),
            Some(vec![10 + node as u8; 32])
        );
    }
    reopened.shutdown().unwrap();
}

#[test]
fn unknown_append_fences_cached_absent_reads_until_reopen() {
    let fixture = Fixture::new();
    let mut original = fixture.open();
    original
        .write_batch(fixture.operation(0, 20), vec![put(0, 7)])
        .unwrap();
    original.get(KeySpace(0), &0u32.to_be_bytes()).unwrap();
    let db = ConcurrentRemoteDatabase::new(original).unwrap();
    assert!(get(&db, 0).is_some());
    let cache_inserts_before_unknown = db.read_cache_stats().inserts;
    // The owner-1 frame reaches its WAL file but its completion reports EIO:
    // the outcome is unknown to the authority, as for a lost reply.
    db.database.core.clients[1]
        .client
        .lock()
        .leased_test_fail_write(-libc::EIO);
    let operation = fixture.operation(1, 21);
    let error = db
        .write_batch(operation, vec![put(1, 8), put(2, 8)])
        .unwrap_err();
    assert_eq!(db.read_cache_stats().inserts, cache_inserts_before_unknown);
    let uncertain = error
        .uncertain_version
        .expect("admitted unknown append keeps its version");
    let cause = db
        .database
        .core
        .first_failure
        .get()
        .expect("worker failure is retained");
    assert!(cause.contains("owner=Some(1)"));
    assert!(cause.contains("stage="));
    assert!(db.get(KeySpace(0), &0u32.to_be_bytes()).is_err());
    assert!(db.get(KeySpace(0), &99u32.to_be_bytes()).is_err());
    let admission_error = db
        .write_batch(fixture.operation(2, 22), vec![put(3, 9)])
        .unwrap_err();
    assert!(admission_error.to_string().contains(&**cause));
    assert!(admission_error.uncertain_version.is_none());
    assert!(db.shutdown().is_err());
    let reopened = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    assert_eq!(get(&reopened, 0), Some(vec![7; 32]));
    assert_eq!(get(&reopened, 1), Some(vec![8; 32]));
    assert_eq!(get(&reopened, 2), Some(vec![8; 32]));
    // Accepted weakening: an unknown write whose receipt falls outside the
    // recovered retry window is re-applied under the new epoch instead of
    // being answered with the recorded version.
    let retried = reopened
        .write_batch(operation, vec![put(1, 8), put(2, 8)])
        .unwrap();
    assert!(retried.epoch > uncertain.epoch);
    assert_eq!(get(&reopened, 1), Some(vec![8; 32]));
    reopened.shutdown().unwrap();
}
#[test]
fn writer_panic_resolves_all_admitted_acknowledgements_and_fences_reads() {
    let fixture = Fixture::new();
    let original = fixture.open();
    let connections: Vec<_> = original
        .core
        .clients
        .iter()
        .take(2)
        .map(|worker| worker.client.clone())
        .collect();
    let held: Vec<_> = connections.iter().map(|client| client.lock()).collect();
    original
        .core
        .test_hooks
        .lock()
        .panic_after_concurrent_admissions = Some(2);
    let db = Arc::new(ConcurrentRemoteDatabase::new(original).unwrap());
    let (sender, receiver) = mpsc::channel();
    let mut writers = Vec::new();
    for node in 0..2 {
        let db = db.clone();
        let sender = sender.clone();
        let operation = fixture.operation(node, 60 + u64::from(node));
        writers.push(thread::spawn(move || {
            sender
                .send(db.write_batch(operation, vec![put(node, 9)]))
                .unwrap();
        }));
    }
    let first = receiver.recv_timeout(HANG_GUARD);
    let second = receiver.recv_timeout(HANG_GUARD);
    drop(held);
    for writer in writers {
        writer.join().unwrap();
    }
    assert!(first.unwrap().unwrap_err().uncertain_version.is_some());
    assert!(second.unwrap().unwrap_err().uncertain_version.is_some());
    assert!(db.validate_cached_read().is_err());
    assert!(Arc::try_unwrap(db).ok().unwrap().shutdown().is_err());
    // Client clones keep the live connection registry (and its lock) alive.
    drop(connections);
    let reopened = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    // Recovery owns any completely appended unknown work; no caller got success.
    reopened.validate_cached_read().unwrap();
    reopened.shutdown().unwrap();
}

#[test]
fn sui_bulk_reads_group_shards_preserve_absent_keys_and_cache_cuts() {
    use crate::distributed::sui::Db;
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 64 * 1024;
    fixture.config.max_pending_reads = 1;
    fixture.config.max_pending_read_bytes = 16 * 1024;
    let original = fixture.open();
    original
        .write_batch(fixture.operation(0, 70), vec![put(0, 1), put(1, 2)])
        .unwrap();
    original
        .write_batch(fixture.operation(1, 71), vec![put(2, 3), put(3, 4)])
        .unwrap();
    original.shutdown().unwrap();
    drop(original);
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    let ks = db.ks("root");
    let (cut, _pin) = db.remote_for_test().hybrid_table().pin_checkpoint();
    let mut keys: Vec<_> = [0u32, 3, 1, 2, 0, 99]
        .into_iter()
        .map(|key| key.to_be_bytes().to_vec())
        .collect();
    keys.push(Vec::new()); // malformed key must not discard other results
    let before = db.remote_for_test().live_read_submission_count();
    let values = db.multi_get(ks, &keys);
    for (slot, expected) in [1u8, 4, 2, 3, 1].into_iter().enumerate() {
        assert_eq!(
            values[slot].as_ref().unwrap().as_deref(),
            Some([expected; 32].as_slice())
        );
    }
    assert!(values[5].as_ref().unwrap().is_none());
    // Native reads a zero-length key as an absent row: `Db::get` has no
    // read-side length rule (db.rs:685-711). The length rule is write-side
    // (key_shape.rs:1227-1240) and in the distributed write codec
    // (codec.rs:955-967); native's suite states the read contract at
    // db_tests/db_tests.rs:2977-2978. The hybrid read path has no check.
    assert!(values[6].as_ref().unwrap().is_none());
    assert_eq!(
        db.remote_for_test().live_read_submission_count() - before,
        2
    );
    db.validate_cached_read().unwrap();
    let before = db.remote_for_test().live_read_submission_count();
    assert!(db.multi_get(ks, &keys)[6].as_ref().unwrap().is_none());
    assert_eq!(db.remote_for_test().live_read_submission_count(), before);
    db.insert(ks, 0u32.to_be_bytes().to_vec(), vec![9; 32])
        .unwrap();
    let retained = db
        .remote_for_test()
        .database
        .get_many_at_cut(ks, &keys, cut, None, false)
        .unwrap();
    assert_eq!(
        retained[0].as_ref().unwrap().as_deref(),
        Some([1; 32].as_slice())
    );
    let latest = db.multi_get(ks, &keys);
    for slot in [0, 4] {
        assert_eq!(
            latest[slot].as_ref().unwrap().as_deref(),
            Some([9; 32].as_slice())
        );
    }
    assert!(latest[6].as_ref().unwrap().is_none());
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn bulk_read_windows_preserve_mixed_duplicate_results_across_cache_chunks_and_cuts() {
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 64 * 1024;
    let original = fixture.open();
    original
        .write_batch(fixture.operation(0, 72), vec![put(0, 1), put(1, 2)])
        .unwrap();
    original.shutdown().unwrap();
    drop(original);

    let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    // Leave key 1 cold while key 0 is resident, then retain the old cut.
    assert_eq!(get(&db, 0), Some(vec![1; 32]));
    let (old_cut, _pin) = db.hybrid_table().pin_checkpoint();
    db.write_batch(
        fixture.operation(1, 73),
        vec![
            put(0, 9),
            Mutation::Delete {
                keyspace: KeySpace(0),
                key: 1u32.to_be_bytes().to_vec().into(),
            },
        ],
    )
    .unwrap();
    // `latest` samples the published floor, which a parallel tracker advances
    // after the acknowledgement: settle so the second write is covered.
    db.database.core.wait_settled().unwrap();
    let latest = db.published_cut().unwrap();
    let keys: Vec<Vec<u8>> = (0..70)
        .map(|slot| match slot % 4 {
            0 => 0u32.to_be_bytes().to_vec(),
            1 => 1u32.to_be_bytes().to_vec(),
            2 => 99u32.to_be_bytes().to_vec(),
            _ => Vec::new(),
        })
        .collect();
    for (cut, first, second) in [(old_cut, Some(1), Some(2)), (latest, Some(9), None)] {
        let values = db
            .database
            .get_many_at_cut(KeySpace(0), &keys, cut, None, false)
            .unwrap();
        assert_eq!(values.len(), keys.len());
        for (slot, value) in values.iter().enumerate() {
            match slot % 4 {
                0 | 1 => {
                    let expected = if slot % 4 == 0 { first } else { second };
                    let expected = expected.map(|byte| [byte; 32]);
                    assert_eq!(
                        value.as_ref().unwrap().as_deref(),
                        expected.as_ref().map(<[u8; 32]>::as_slice)
                    );
                }
                // A zero-length key reads as absent, as native `Db::get` does
                // (db.rs:685-711; db_tests/db_tests.rs:2977-2978).
                _ => assert!(value.as_ref().unwrap().is_none()),
            }
        }
    }
    db.shutdown().unwrap();
}

#[test]
fn competing_grouped_readers_share_one_credit_without_losing_members() {
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 0;
    fixture.config.max_pending_reads = 1;
    fixture.config.max_pending_read_bytes = 16 * 1024;
    let original = fixture.open();
    original
        .write_batch(fixture.operation(0, 80), vec![put(0, 1), put(1, 2)])
        .unwrap();
    original
        .write_batch(fixture.operation(1, 81), vec![put(2, 3), put(3, 4)])
        .unwrap();
    let db = ConcurrentRemoteDatabase::new(original).unwrap();
    let cut = db.published_cut().unwrap();
    let keys: Vec<_> = [0u32, 3, 1, 2, 0, 99]
        .into_iter()
        .map(|key| key.to_be_bytes().to_vec())
        .collect();
    let ready = std::sync::Barrier::new(2);
    thread::scope(|scope| {
        for _ in 0..2 {
            let (db, keys, ready, cut) = (&db, &keys, &ready, cut);
            scope.spawn(move || {
                ready.wait();
                for _ in 0..8 {
                    let values = db
                        .database
                        .get_many_at_cut(KeySpace(0), keys, cut, None, false)
                        .unwrap();
                    assert_eq!(values.len(), keys.len());
                    for (slot, expected) in [1u8, 4, 2, 3, 1].into_iter().enumerate() {
                        assert_eq!(
                            values[slot].as_ref().unwrap().as_deref(),
                            Some([expected; 32].as_slice())
                        );
                    }
                    assert!(values[5].as_ref().unwrap().is_none());
                }
            });
        }
    });
    db.shutdown().unwrap();
}

#[test]
fn acknowledged_writes_prime_bounded_cache_for_immutable_cuts() {
    let mut fixture = Fixture::new();
    fixture.config.read_cache_bytes = 64 * 1024;
    let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();

    db.write_batch(fixture.operation(0, 90), vec![put(7, 1)])
        .unwrap();
    // Settle first: a parallel tracker advances the published floor in batches,
    // so the acknowledged write below may not be covered by the floor yet. The
    // pinned checkpoint must see it, exactly as in the single-writer mode where
    // the actor has already crossed.
    db.database.core.wait_settled().unwrap();
    let (old_cut, old_pin) = db.hybrid_table().pin_checkpoint();
    let old_position = db
        .hybrid_table()
        .get(KeySpace(0), &7u32.to_be_bytes(), old_cut)
        .unwrap()
        .unwrap();
    let keys = [7u32.to_be_bytes().to_vec()];
    let rpc_count = db.live_read_submission_count();
    assert_eq!(
        db.database
            .get_many_at_cut(KeySpace(0), &keys, old_cut, None, false)
            .unwrap()[0]
            .as_ref()
            .unwrap()
            .as_deref(),
        Some([1; 32].as_slice())
    );
    assert_eq!(
        db.live_read_submission_count(),
        rpc_count,
        "publication primes the cache, so an acknowledged immutable cut needs no owner read"
    );

    db.write_batch(fixture.operation(1, 91), vec![put(7, 2)])
        .unwrap();
    // The pinned cut below must cover the acknowledged write: a parallel
    // tracker advances the floor in batches, so settle before pinning.
    db.database.core.wait_settled().unwrap();
    let (updated_cut, updated_pin) = db.hybrid_table().pin_checkpoint();
    let updated_position = db
        .hybrid_table()
        .get(KeySpace(0), &7u32.to_be_bytes(), updated_cut)
        .unwrap()
        .unwrap();
    assert_ne!(old_position, updated_position);
    db.write_batch(
        fixture.operation(2, 92),
        vec![Mutation::Delete {
            keyspace: KeySpace(0),
            key: 7u32.to_be_bytes().to_vec().into(),
        }],
    )
    .unwrap();
    // Same for the delete: settle so the sampled cut covers it.
    db.database.core.wait_settled().unwrap();
    let deleted_cut = db.published_cut().unwrap();
    let before_reads = db.live_read_submission_count();
    let old = db
        .database
        .get_many_at_cut(KeySpace(0), &keys, old_cut, None, false)
        .unwrap();
    let updated = db
        .database
        .get_many_at_cut(KeySpace(0), &keys, updated_cut, None, false)
        .unwrap();
    let deleted = db
        .database
        .get_many_at_cut(KeySpace(0), &keys, deleted_cut, None, false)
        .unwrap();
    assert_eq!(
        old[0].as_ref().unwrap().as_deref(),
        Some([1; 32].as_slice())
    );
    assert_eq!(
        updated[0].as_ref().unwrap().as_deref(),
        Some([2; 32].as_slice())
    );
    assert!(deleted[0].as_ref().unwrap().is_none());
    assert_eq!(
        db.live_read_submission_count(),
        before_reads,
        "every acknowledged cut stays cache-resident"
    );
    let cache = db.read_cache_stats();
    // One prime per acknowledged put; the reads above inserted nothing because
    // every read was a hit.
    assert!(cache.inserts >= 2);
    assert!(cache.retained_bytes <= cache.budget_bytes);
    // The older cuts were held by their pins for every read above.
    drop((old_pin, updated_pin));
    db.shutdown().unwrap();
}

#[test]
fn write_profile_is_sampled_only_on_owning_append_connections() {
    let mut fixture = Fixture::new();
    fixture.config.write_profile_limit = 0;
    let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    db.write_batch(fixture.operation(1, 92), vec![put(8, 3)])
        .unwrap();
    db.arm_write_profile(1).unwrap();
    db.write_batch(fixture.operation(1, 93), vec![put(9, 4)])
        .unwrap();
    db.finish_write_profile().unwrap();
    db.arm_write_profile(1).unwrap();
    let mut before = None;
    db.visit_write_metrics(|metrics| before = Some(metrics));
    let before = before.unwrap();
    let leased_frames = || {
        db.live_metrics
            .as_ref()
            .unwrap()
            .snapshot()
            .counts
            .leased_frames
    };
    let frames_before = leased_frames();
    db.write_batch(fixture.operation(1, 94), vec![put(10, 5)])
        .unwrap();
    let mut after = None;
    db.visit_write_metrics(|metrics| after = Some(metrics));
    let after = after.unwrap();
    assert_eq!(
        after.pipeline.append_requests - before.pipeline.append_requests,
        1
    );
    assert_eq!(
        after.pipeline.concurrent_admitted - before.pipeline.concurrent_admitted,
        1
    );
    // The sampled write is one coordinator-written leased frame.
    assert_eq!(leased_frames() - frames_before, 1);
    db.finish_write_profile().unwrap();
    let mut snapshot = None;
    db.visit_write_metrics(|metrics| snapshot = Some(metrics));
    let profile = snapshot.unwrap().write_profile;
    assert_eq!(profile.limit_per_connection, 1);
    assert_eq!(profile.expected_connections, 5);
    assert_eq!(profile.sampled_requests, 1);
    assert_eq!(profile.captured_connections, profile.expected_connections);
    assert_eq!(profile.profile_activation_errors, 0);
    assert_eq!(profile.profile_capture_errors, 0);
    // Owners only adopt leased frames: their append path records no call.
    assert_eq!(profile.profile.storage_write.append_calls, 0);
    db.shutdown().unwrap();
}

#[test]
fn wait_metrics_reconcile_concurrent_tcp_puts_beyond_timeline_limit() {
    let fixture = Fixture::new();
    let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    db.arm_write_timeline(1, 1).unwrap();
    let gate = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let db = &db;
            let fixture = &fixture;
            let gate = &gate;
            scope.spawn(move || {
                gate.wait();
                for offset in 0..8 {
                    let key = 10_000 + worker * 8 + offset;
                    db.write_batch(fixture.operation(worker, u64::from(key)), vec![put(key, 7)])
                        .unwrap();
                }
            });
        }
    });
    let export = db
        .finish_write_timeline_until(Instant::now() + HANG_GUARD)
        .unwrap();
    let metrics = &export.write_wait_metrics;
    assert!(metrics.enabled);
    assert!(metrics.complete);
    assert!(!metrics.saturated);
    assert!(export.records.is_empty());
    for (index, row) in metrics.windows.iter().enumerate() {
        assert_eq!(row.observations, 32);
        assert!(row.depth_sum >= row.observations);
        assert!((1..=4).contains(&row.depth_max));
        assert!(row.wake_coalesced <= row.wake_attempts);
        match index {
            0 => assert_eq!(row.wake_attempts, 32),
            1 => assert_eq!(row.wake_attempts, 0),
            2 => assert!((1..=32).contains(&row.wake_attempts)),
            _ => unreachable!(),
        }
    }
    let json = serde_json::to_value(&export).unwrap();
    assert_eq!(json["write_wait_metrics"]["windows"][0]["observations"], 32);
    for key in 10_000..10_032 {
        assert_eq!(get(&db, key), Some(vec![7; 32]));
    }
    db.shutdown().unwrap();
}

#[test]
fn confirmed_frame_behind_held_frame_reads_through_public_api_in_both_extents() {
    for (fragment_bytes, rolls_over) in [(64 * 1024u64, false), (4096, true)] {
        let shape = KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1));
        let fixture = Fixture::new_with_config(128, shape, 2, |config| {
            config.storage.fragment_bytes = fragment_bytes;
            config.storage.wal_file_bytes = fragment_bytes * 2;
            config.read_cache_bytes = 0;
            config.frame_packing = Some(crate::distributed::remote_db::FramePacking::Off);
        });
        let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
        let (_hold, before) = {
            let mut client = db.core_for_test().clients[0].client.lock();
            let hold = client.leased_test_hold(HeldWrite::Frame(0));
            let reaped = client.leased_test_reaped_writes();
            let initial_start = client.leased_test_extent_ends().expect("a leased extent").0;
            (hold, (reaped, initial_start))
        };
        db.database
            .submit(fixture.operation(0, 1), vec![put(10, 1)])
            .unwrap();
        let deadline = Instant::now() + WAIT;
        while db.core_for_test().clients[0]
            .client
            .lock()
            .leased_test_reaped_writes()
            < before.0 + 1
        {
            assert!(
                Instant::now() < deadline,
                "the held frame did not reach the owner WAL"
            );
            std::thread::yield_now();
        }
        // B may be in the same extent or, with the 4 KiB extent, in the
        // preleased successor. Both are confirmed while A stays held.
        db.write_batch(fixture.operation(0, 2), vec![put(11, 2)])
            .unwrap();
        let (current_start, _cursor, written, adopted) = db.core_for_test().clients[0]
            .client
            .lock()
            .leased_test_extent_ends()
            .expect("a leased extent");
        assert_eq!(
            adopted, current_start,
            "the owner must not have adopted the confirmed extent yet"
        );
        assert_eq!(
            written, current_start,
            "the held front keeps the client written frontier at the extent start"
        );
        assert_eq!(
            current_start > before.1,
            rolls_over,
            "fragment={fragment_bytes}: the second write must roll over exactly when the extent is full"
        );
        let read = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    db.get(KeySpace(0), &11u32.to_be_bytes())
                        .unwrap()
                        .map(|value| value.to_vec())
                })
                .join()
                .expect("the public reader thread does not panic")
        });
        assert_eq!(
            read,
            Some(vec![2; 32]),
            "fragment={fragment_bytes}: a confirmed frame behind the held frame must read at once"
        );
        assert_eq!(
            db.get(KeySpace(0), &10u32.to_be_bytes()).unwrap(),
            None,
            "the held frame is not confirmed and stays unreadable"
        );
        db.core_for_test().clients[0]
            .client
            .lock()
            .leased_test_release_held();
        let deadline = Instant::now() + WAIT;
        while db.get(KeySpace(0), &10u32.to_be_bytes()).unwrap().is_none() {
            assert!(
                Instant::now() < deadline,
                "the released frame did not become readable"
            );
            std::thread::yield_now();
        }
        db.shutdown().unwrap();
    }
}

#[test]
fn armed_write_timeline_exports_the_leased_tail_histogram() {
    let fixture = Fixture::new();
    let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    db.arm_write_timeline(64, 1).unwrap();
    db.write_batch(fixture.operation(0, 1), vec![put(1, 1)])
        .unwrap();
    let export = db.finish_write_timeline().unwrap();
    let tail = export
        .leased_tail
        .expect("an armed timeline exports its tail histogram");
    assert!(tail.count >= 1, "the released frame is recorded");
    assert_eq!(tail.buckets.iter().sum::<u64>(), tail.count);
    assert_eq!(tail.pre_arm_frames_skipped, 0);
    assert_eq!(tail.collected_before_front_pass, 0);
    db.shutdown().unwrap();
}

#[test]
fn timeline_preserves_validation_error_without_inventing_batch() {
    let fixture = Fixture::new();
    let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    let trace = &db.write_timeline;
    db.arm_write_timeline(1, 1).unwrap();
    let operation = fixture.operation(1, 903);
    let sample = trace.begin(19).unwrap();
    trace.operation(sample, operation);
    let invalid = Mutation::Put {
        keyspace: KeySpace(0),
        key: vec![0u8; 3].into(),
        value: vec![0u8; 4].into(),
    };
    let result = db.write_batch_traced(operation, vec![invalid], Some(sample));
    assert!(result.is_err());
    trace.complete(sample, result.err().map(|e| e.to_string()));
    let export = db.finish_write_timeline().unwrap();
    assert!(export.records[0].error.is_some());
    assert!(export.records[0].batch.is_none());
    db.shutdown().unwrap();
}

#[test]
fn empty_write_batch_is_ok_without_a_write() {
    let fixture = Fixture::new();
    let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    let _empty = db
        .write_batch(fixture.operation(0, 900), Vec::new())
        .expect("an empty batch is a successful no-op");
    assert!(
        db.published_frontier()
            .expect("frontier observation")
            .is_none(),
        "an empty batch publishes nothing"
    );
    let written = db
        .write_batch(fixture.operation(0, 901), vec![put(0, 1)])
        .expect("the next write succeeds");
    assert_eq!(
        written.sequence, 0,
        "an empty batch allocated no version before the next write"
    );
    db.shutdown().unwrap();
}

#[test]
fn sui_timeline_finish_deadline_does_not_wait_for_shared_gate() {
    use crate::distributed::sui::Db;
    let fixture = Fixture::new();
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    db.arm_write_timeline(1, 1).unwrap();
    let guard = db.shared_write_gate_for_test();
    assert!(
        db.finish_write_timeline_until(Instant::now() + Duration::from_millis(20))
            .is_err()
    );
    drop(guard);
    db.arm_write_timeline(1, 1).unwrap();
    db.finish_write_timeline_until(Instant::now() + HANG_GUARD)
        .unwrap();
    db.wait_for_background_threads_to_finish().unwrap();
}

fn scalar_window_fixture() -> Fixture {
    Fixture::new_with_config(
        128,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        16,
        |config| {
            config.storage.batch_limits.max_encoded_bytes = 128 * 1024;
            config.storage.group_limits.max_encoded_bytes = 2 * 1024 * 1024 - 8;
            config.storage.fragment_bytes = 2 * 1024 * 1024;
            config.storage.wal_file_bytes = 4 * 1024 * 1024;
            config.max_pending_bytes = 16 * 1024 * 1024;
        },
    )
}

fn large_put(key: u32) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![key as u8; 64 * 1024].into(),
    }
}

#[test]
fn hybrid_snapshot_thread_does_not_walk_the_memory_gauges() {
    let mut fixture = Fixture::new();
    fixture.config.index.memory_gauge_interval_secs = 30;
    let db = Arc::new(fixture.open());
    let metrics = db.core.table.metrics();
    let before = get_histogram_sum_count(&metrics.rebuild_control_region_time_mcs)
        .map_or(0, |(_, count)| count);
    let handle = spawn_snapshot_thread(
        Arc::downgrade(&db),
        SnapshotConfig {
            written_bytes: 0,
            interval: Duration::ZERO,
            poll: Duration::from_millis(1),
            polls_per_check: 1,
        },
    )
    .expect("spawn the hybrid snapshot thread");
    let deadline = Instant::now() + WAIT;
    loop {
        let samples = get_histogram_sum_count(&metrics.rebuild_control_region_time_mcs)
            .map_or(0, |(_, count)| count);
        if samples > before {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the snapshot thread never ran a snapshot pass: before={before}, samples={samples}"
        );
        std::thread::yield_now();
    }
    let samples = get_histogram_sum_count(&metrics.rebuild_control_region_time_mcs)
        .map_or(0, |(_, count)| count);
    let walks = db.core.table.large_table().memory_stats_walk_count();
    drop(db);
    handle.join().expect("join the hybrid snapshot thread");
    assert!(
        samples > before,
        "the observed histogram sample proves a snapshot pass ran: before={before}, samples={samples}"
    );
    assert_eq!(
        walks, 0,
        "the hybrid snapshot thread must not walk the memory gauges: walks={walks}"
    );
}

/// The stored replay rows must come from the allocation view after the
/// snapshot's owner drain, not a copy read before it: the drain is what
/// advances each owner front past the extents the region now covers.
#[test]
fn snapshot_stores_the_post_drain_owner_fronts() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("snapshot-post-drain").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        2,
        |config| config.index.snapshot_unload_threshold = 0,
        |_| {},
    );
    let db = fixture.open();
    for seed in 1..=3u64 {
        db.write_batch(fixture.operation(0, seed), vec![put(seed as u32, 1)])
            .unwrap();
    }
    db.core.flush_durable().expect("certify the writes");
    let pre_drain = db.core.table.stream_fronts()[0].replay_from;
    let tail = db.owner_stream_tail_bytes();
    assert!(
        pre_drain < tail,
        "premise: the owner queue holds extents for the drain: front={pre_drain} tail={tail}"
    );
    let pass = db.core.snapshot_table().expect("snapshot pass");
    assert!(pass.stored, "the pass stores a region");
    let serving = db.core.table.allocation().streams();
    let stored: u64 = db
        .core
        .table
        .stored_fronts()
        .iter()
        .take(serving)
        .map(|row| row.replay_from)
        .sum();
    assert_eq!(
        pass.replay_from, stored,
        "the reported replay_from is the stored rows' sum"
    );
    assert_eq!(
        pass.replay_from, tail,
        "the stored row is the post-drain front (the tail once every extent is drained), not {pre_drain}"
    );
    db.shutdown().unwrap();
}

/// A lagging cell keeps the stored region's replay_from below the pass start.
/// Native sets the cadence baseline to the returned replay_from, so a small
/// write below the byte window can still trigger the next pass; measuring from
/// the pass start leaves the replay tail to grow past `snapshot_written_bytes`.
#[test]
fn snapshot_cadence_baseline_is_the_stored_replay_from_when_a_cell_lags() {
    let written_bytes = 64 * 1024;
    let batch_value = 16 * 1024;
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("snapshot-cadence-lagging-cell").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        2,
        |config| {
            config.index.snapshot_written_bytes = written_bytes;
            config.index.snapshot_unload_threshold = 1 << 30;
            config.index.unload_jitter_pct = 0;
            config.storage.batch_limits.max_encoded_bytes = 64 * 1024;
            config.storage.group_limits.max_encoded_bytes = 128 * 1024;
            config.storage.fragment_bytes = 2 * 1024 * 1024;
            config.storage.wal_file_bytes = 4 * 1024 * 1024;
            config.max_pending_bytes = 16 * 1024 * 1024;
        },
        |_| {},
    );
    let db = Arc::new(fixture.open());
    let metrics = db.core.table.metrics();
    let samples = || {
        get_histogram_sum_count(&metrics.rebuild_control_region_time_mcs)
            .map_or(0, |(_, count)| count)
    };
    let large_put = |seed: u64| Mutation::Put {
        keyspace: KeySpace(0),
        key: (seed as u32).to_be_bytes().to_vec().into(),
        value: vec![7u8; batch_value].into(),
    };
    // Establish the lagging cell and a large tail before the thread starts, so
    // the thread's initial baseline is that tail position (native's initial
    // `wal_writer.position()`).
    let mut seed = 1u64;
    for _ in 0..64 {
        db.write_batch(fixture.operation(0, seed), vec![large_put(seed)])
            .unwrap();
        seed += 1;
    }
    let before = samples();
    let handle = spawn_snapshot_thread(
        Arc::downgrade(&db),
        SnapshotConfig {
            written_bytes,
            interval: Duration::from_secs(3600),
            poll: Duration::from_millis(1),
            polls_per_check: 1,
        },
    )
    .expect("spawn the hybrid snapshot thread");
    // Five 16 KiB batches cross the 64 KiB window once, then stop, so the
    // pass-start baseline leaves less than one window of distance.
    for _ in 0..5 {
        db.write_batch(fixture.operation(0, seed), vec![large_put(seed)])
            .unwrap();
        seed += 1;
    }
    let deadline = Instant::now() + WAIT;
    while samples() == before {
        assert!(
            Instant::now() < deadline,
            "the first snapshot pass did not run"
        );
        std::thread::yield_now();
    }
    let deadline = Instant::now() + WAIT;
    while samples() < before + 2 {
        assert!(
            Instant::now() < deadline,
            "the cadence did not run again after the baseline moved to the \
             stored region's replay_from (window={written_bytes})"
        );
        std::thread::yield_now();
    }
    drop(db);
    handle.join().expect("join the hybrid snapshot thread");
}

#[test]
fn sui_timing_visitors_export_authority_split_counters() {
    use crate::distributed::sui::Db;
    let fixture = Fixture::new();
    let db = Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .unwrap();
    for key in [1u32, 2] {
        let mut batch = db.write_batch();
        batch.write(db.ks("root"), key.to_be_bytes().to_vec(), vec![3u8; 32]);
        batch.commit_traced(u64::from(key)).unwrap();
    }
    let mut counters = HashMap::new();
    db.visit_timing_metrics(|name, value| {
        counters.insert(name, value);
    });
    assert_eq!(counters["write_authority_windows"], 2);
    assert_eq!(counters["write_authority_batches"], 2);
    assert!(counters["write_authority_prepare_ns"] > 0);
    assert!(counters["write_authority_admit_ns"] > 0);
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        counters.clear();
        if db
            .try_visit_timing_metrics(|name, value| {
                counters.insert(name, value);
            })
            .is_some()
        {
            break;
        }
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    assert_eq!(counters["write_authority_windows"], 2);
    assert_eq!(counters["write_authority_batches"], 2);
    assert!(counters["write_authority_prepare_ns"] > 0);
    assert!(counters["write_authority_admit_ns"] > 0);
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn authority_split_counters_cover_single_and_multiple_batch_windows() {
    for batches in [1, 4] {
        let fixture = scalar_window_fixture();
        let original = fixture.open();
        let window: Vec<_> = (0..batches)
            .map(|index| {
                (
                    fixture.operation(0, u64::from(index)),
                    vec![large_put(index)],
                )
            })
            .collect();
        original.submit_many(&window).unwrap();
        let db = ConcurrentRemoteDatabase::new(original).unwrap();
        db.write_core().flush_index().unwrap();
        db.visit_write_metrics(|snapshot| {
            assert_eq!(snapshot.authority.authority_windows, 1);
            assert_eq!(snapshot.authority.authority_batches, u64::from(batches));
            assert!(snapshot.authority.authority_prepare_ns > 0);
            assert!(snapshot.authority.authority_admit_ns > 0);
        });
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            if db
                .try_visit_write_metrics(|snapshot| {
                    assert_eq!(snapshot.authority.authority_windows, 1);
                    assert_eq!(snapshot.authority.authority_batches, u64::from(batches));
                    assert!(snapshot.authority.authority_prepare_ns > 0);
                    assert!(snapshot.authority.authority_admit_ns > 0);
                })
                .is_some()
            {
                break;
            }
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        db.shutdown().unwrap();
    }
}

#[test]
fn submit_many_window_keeps_admission_order() {
    let mut fixture = scalar_window_fixture();
    // One owner's share holds the whole window of one owner.
    fixture.config.max_pending_batches = 80;
    let original = fixture.open();
    let window: Vec<_> = (0..16)
        .map(|index| {
            (
                fixture.operation(0, u64::from(index)),
                vec![large_put(index)],
            )
        })
        .collect();
    let versions = original.submit_many(&window).unwrap();
    let db = ConcurrentRemoteDatabase::new(original).unwrap();
    for (index, version) in versions.iter().enumerate() {
        assert_eq!(version.epoch, versions[0].epoch);
        assert_eq!(version.sequence, versions[0].sequence + index as u64);
        assert_eq!(get(&db, index as u32), Some(vec![index as u8; 64 * 1024]));
    }
    db.write_core().flush_index().unwrap();
    let stats = db.pipeline_stats();
    assert_eq!(stats.concurrent_admitted, 16);
    assert_eq!(stats.prepare_calls, 1);
    assert!(stats.prepare_task_ns > 0);
    db.shutdown().unwrap();
}

#[test]
fn failed_later_segment_fail_stops_with_uncertain_prefix() {
    let mut fixture = Fixture::new_with_capacity(4);
    fixture.config.max_admitted_batches = 64;
    fixture.config.max_pending_batches = 64;
    let db = fixture.open();
    // Every identity maps to one partition with a four-batch fresh directory,
    // so the window splits into segments 0..4 and 4..8.
    let writes: Vec<_> = (0..8u32)
        .map(|key| {
            (
                fixture.operation(0, 2000 + u64::from(key)),
                vec![put(key, key as u8 + 1)],
            )
        })
        .collect();
    let next = db.core.next_sequence();
    // Encoding of the second segment fails after its allocation (one-shot).
    db.core.test_hooks.lock().fail_prepared_operation = Some(writes[5].0);
    let error = db.submit_many(&writes).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("injected caller encoding failure")
    );
    // The first segment allocated an uncertain prefix; the second segment's
    // post-allocation encoding failure fail-stops instead of aborting a hole.
    assert_eq!(
        error.uncertain_version.map(|version| version.sequence),
        Some(next)
    );
    assert!(db.core.ensure_healthy().is_err());
    assert!(db.shutdown().is_err());
}

#[test]
fn caller_middle_failure_allocates_nothing_or_fail_stops_after_allocation() {
    for injected in [false, true] {
        let fixture = scalar_window_fixture();
        let original = fixture.open();
        let failed = fixture.operation(0, 2);
        if injected {
            original.core.test_hooks.lock().fail_prepared_operation = Some(failed);
        }
        let db = ConcurrentRemoteDatabase::new(original).unwrap();
        let first = db
            .write_batch(fixture.operation(0, 1), vec![large_put(1)])
            .unwrap();
        let bad = if injected {
            large_put(2)
        } else {
            Mutation::Put {
                keyspace: KeySpace(0),
                key: vec![0; 3].into(),
                value: vec![2; 64 * 1024].into(),
            }
        };
        let error = db.write_batch(failed, vec![bad]).unwrap_err();
        if injected {
            assert!(
                error.message().contains("injected caller encoding failure"),
                "{error}"
            );
            assert!(db.ensure_healthy().is_err());
            assert!(db.shutdown().is_err());
            continue;
        }
        let last = db
            .write_batch(fixture.operation(0, 3), vec![large_put(3)])
            .unwrap();
        // Validation rejects before allocation: no version hole.
        assert_eq!(last.epoch, first.epoch);
        assert_eq!(last.sequence, first.sequence + 1);
        assert_eq!(get(&db, 1), Some(vec![1; 64 * 1024]));
        assert_eq!(get(&db, 3), Some(vec![3; 64 * 1024]));
        db.ensure_healthy().unwrap();
        db.shutdown().unwrap();
    }
}

#[test]
fn duplicate_identity_admits_once() {
    let fixture = scalar_window_fixture();
    let original = fixture.open();
    let operation = fixture.operation(0, 1);
    let original_version = original.write_batch(operation, vec![large_put(1)]).unwrap();
    let db = ConcurrentRemoteDatabase::new(original).unwrap();
    let admitted = db.stats().admitted_batches;
    assert_eq!(
        db.write_batch(operation, vec![large_put(1)]).unwrap(),
        original_version
    );
    let new_operation = fixture.operation(0, 2);
    let version = db.write_batch(new_operation, vec![large_put(2)]).unwrap();
    assert_eq!(
        db.write_batch(new_operation, vec![large_put(2)]).unwrap(),
        version
    );
    assert!(db.write_batch(new_operation, vec![large_put(9)]).is_err());
    let last = db
        .write_batch(fixture.operation(0, 3), vec![large_put(3)])
        .unwrap();
    assert_eq!(version.sequence, original_version.sequence + 1);
    assert_eq!(last.sequence, version.sequence + 1);
    assert_eq!(get(&db, 2), Some(vec![2; 64 * 1024]));
    db.write_core().flush_index().unwrap();
    // Retries are acknowledged, but only the two new identities allocated.
    assert_eq!(db.stats().admitted_batches, admitted + 2);
    db.shutdown().unwrap();
}

fn fifo_admission(requests: usize, bytes: usize) -> Arc<Admission> {
    Arc::new(Admission {
        budget: crate::lock_metrics::ProbedMutex::new(
            WriteBudget::default(),
            crate::lock_metrics::LockClass::AdmissionBudget,
        ),
        drained: parking_lot::Condvar::new(),
        bounds: WriteBounds {
            share: requests,
            unfinished: requests,
            ring: requests,
            owner_bytes: bytes,
        },
        max_bytes: bytes,
        partition_batches: 1024,
        reference_bytes: 1024 * 1024,
        // The ledger of this fixture has no partitions, exactly as before:
        // the cached width equals `partition_batches.len()`.
        partitions: 0,
        loads: Arc::default(),
        timeout: Duration::from_secs(30),
        first_failure: Arc::new(std::sync::OnceLock::new()),
    })
}

fn await_waiters(admission: &Admission, expected: usize) {
    let deadline = Instant::now() + HANG_GUARD;
    while admission.budget.lock().queued() != expected {
        assert!(Instant::now() < deadline, "admission waiters did not queue");
        thread::yield_now();
    }
}

/// Three owners, each with `share` unfinished batches of `unfinished` overall.
fn owner_admission(share: usize, unfinished: usize) -> Arc<Admission> {
    let mut admission = fifo_admission(unfinished, 4096);
    let fields = Arc::get_mut(&mut admission).expect("a fresh ledger has one owner");
    fields.bounds.share = share;
    fields.partitions = 3;
    let mut budget = fields.budget.lock();
    budget.checkpoint.partition_batches = vec![0; 3];
    budget.checkpoint.partition_records = vec![0; 3];
    budget.checkpoint.partition_bytes = vec![0; 3];
    budget.owner_waiters = vec![VecDeque::new(); 3];
    drop(budget);
    admission
}

fn owner_grant(owner: usize, batches: usize) -> WriteGrant {
    WriteGrant {
        requests: batches,
        slots: batches,
        owner: Some(OwnerCharge {
            owner,
            batches,
            records: batches,
            bytes: 1,
        }),
        ..WriteGrant::request(1)
    }
}

fn reserve_now(admission: &Arc<Admission>, grant: WriteGrant) -> Option<WriteCredit> {
    admission.reserve_grant(grant, false, || Ok(())).ok()
}

fn queue<'a>(admission: &'a Admission, grant: WriteGrant) -> WaitingReservation<'a> {
    admission.enqueue_grant(&mut admission.budget.lock(), grant)
}

fn state(waiting: &WaitingReservation<'_>) -> u8 {
    waiting.waiter.state.load(Ordering::Acquire)
}

#[test]
fn a_full_owner_share_does_not_stop_the_other_owners() {
    let admission = owner_admission(2, 8);
    let held = reserve_now(&admission, owner_grant(0, 2)).unwrap();
    let cancelled = queue(&admission, owner_grant(0, 1));
    let waiting = queue(&admission, owner_grant(0, 1));
    assert!(
        reserve_now(&admission, owner_grant(1, 1)).is_some(),
        "another owner is admitted beside the queued waiters"
    );
    assert!(reserve_now(&admission, owner_grant(0, 1)).is_none());
    drop(cancelled);
    assert_eq!(state(&waiting), WAITER_QUEUED);
    drop(held);
    assert_eq!(state(&waiting), WAITER_GRANTED);
    let blocked = queue(&admission, owner_grant(0, 2));
    admission.close();
    assert_eq!(state(&blocked), WAITER_CLOSED);
}

#[test]
fn a_waiter_stopped_by_its_share_leaves_the_queue_of_all_owners() {
    let admission = owner_admission(2, 3);
    let released = reserve_now(&admission, owner_grant(2, 2)).unwrap();
    let held = reserve_now(&admission, owner_grant(1, 1)).unwrap();
    let first = queue(&admission, owner_grant(0, 1));
    let over_share = queue(&admission, owner_grant(0, 2));
    let behind = queue(&admission, owner_grant(1, 1));
    drop(released);
    assert_eq!(state(&first), WAITER_GRANTED);
    assert_eq!(state(&over_share), WAITER_QUEUED);
    assert_eq!(
        state(&behind),
        WAITER_GRANTED,
        "a share-blocked head does not hold back the next owner"
    );
    drop(first);
    drop(held);
    drop(behind);
    assert_eq!(state(&over_share), WAITER_GRANTED);
}

#[test]
fn a_full_ring_parks_a_write_until_the_prefix_frees_a_slot() {
    let mut admission = owner_admission(8, 32);
    Arc::get_mut(&mut admission).unwrap().bounds.ring = 3;
    let mut versions = reserve_now(&admission, owner_grant(1, 3)).unwrap();
    versions.hand_to_slot(&owner_grant(1, 3));
    assert!(reserve_now(&admission, owner_grant(2, 1)).is_none());
    let waiting = queue(&admission, owner_grant(2, 1));
    // Their terminal states return the owner charge, not their ring slots.
    let mut terminal = owner_grant(1, 3);
    terminal.slots = 0;
    admission.release(&terminal).unwrap();
    assert_eq!(state(&waiting), WAITER_QUEUED);
    admission.return_slots(1).unwrap();
    assert_eq!(state(&waiting), WAITER_GRANTED);
}

#[test]
fn a_waiter_moved_to_its_owner_queue_keeps_its_arrival_order() {
    let admission = owner_admission(2, 3);
    let freed = reserve_now(&admission, owner_grant(1, 2)).unwrap();
    let held = reserve_now(&admission, owner_grant(0, 1)).unwrap();
    let first = queue(&admission, owner_grant(0, 1));
    let older = queue(&admission, owner_grant(0, 1));
    let younger = queue(&admission, owner_grant(0, 2));
    drop(freed);
    assert_eq!(state(&first), WAITER_GRANTED);
    assert_eq!(state(&older), WAITER_QUEUED);
    drop(held);
    assert_eq!(state(&older), WAITER_GRANTED);
    assert_eq!(state(&younger), WAITER_QUEUED);
}

#[test]
fn an_owner_leaves_bytes_for_the_others_but_takes_one_grant_when_it_holds_none() {
    let mut admission = owner_admission(8, 32);
    Arc::get_mut(&mut admission).unwrap().bounds.owner_bytes = 3;
    let grant = |owner, bytes| {
        let mut grant = owner_grant(owner, 1);
        grant.bytes = bytes;
        grant.owner.as_mut().unwrap().bytes = bytes;
        grant
    };
    let large = reserve_now(&admission, grant(0, 10)).expect("an owner holding none");
    assert!(reserve_now(&admission, grant(0, 1)).is_none());
    assert!(reserve_now(&admission, grant(1, 3)).is_some());
    drop(large);
    let _held = reserve_now(&admission, grant(0, 2)).unwrap();
    assert!(reserve_now(&admission, grant(0, 2)).is_none());
    assert!(reserve_now(&admission, grant(0, 1)).is_some());
}

#[test]
fn release_validates_all_dimensions_before_returning_any_credit() {
    let admission = owner_admission(4, 4);
    let mut held = reserve_now(&admission, owner_grant(0, 2)).unwrap();
    let charges = admission.charges();
    let excess: [fn(&mut WriteGrant); 6] = [
        |part| part.requests = 3,
        |part| part.bytes = 2,
        |part| part.slots = 3,
        |part| part.owner.as_mut().unwrap().batches = 3,
        |part| part.owner.as_mut().unwrap().records = 3,
        |part| part.owner.as_mut().unwrap().owner = 1,
    ];
    for change in excess {
        let mut part = owner_grant(0, 2);
        change(&mut part);
        assert!(admission.release(&part).is_err(), "{part:?}");
        assert_eq!(admission.charges(), charges);
    }
    // The version returns everything at its terminal state.
    held.hand_to_slot(&owner_grant(0, 2));
    admission.release(&owner_grant(0, 2)).unwrap();
    assert_eq!(admission.charges(), AdmissionCharges::default());
}

#[test]
fn fifo_admission_heterogeneous_head_blocks_smaller_reservations() {
    let admission = fifo_admission(4, 10);
    let mut budget = admission.budget.lock();
    Admission::charge(&mut budget, 8);
    let first = admission.enqueue(&mut budget, 5);
    let second = admission.enqueue(&mut budget, 2);
    let third = admission.enqueue(&mut budget, 1);
    assert!(admission.grant_waiters(&mut budget).is_empty());
    assert_eq!(budget.bytes, 8);
    assert_eq!(budget.waiters.len(), 3);
    // Make the existing credit available, then inspect actual grant order. The
    // caller guards below cancel the unclaimed grants and return their credits.
    budget.requests -= 1;
    budget.bytes -= 8;
    let granted = admission.grant_waiters(&mut budget);
    assert_eq!(granted.len(), 3);
    assert!(Arc::ptr_eq(&granted[0], &first.waiter));
    assert!(Arc::ptr_eq(&granted[1], &second.waiter));
    assert!(Arc::ptr_eq(&granted[2], &third.waiter));
    assert_eq!((budget.requests, budget.bytes), (3, 8));
    drop(budget);
    wake_granted(granted);
    drop((first, second, third));
    let budget = admission.budget.lock();
    assert_eq!(
        (budget.requests, budget.bytes, budget.live_waiters),
        (0, 0, 0)
    );
}

#[test]
fn fifo_admission_cancelled_head_does_not_strand_eligible_waiter() {
    let admission = fifo_admission(4, 10);
    let credit = admission.reserve(8, || Ok(())).unwrap();
    let mut budget = admission.budget.lock();
    let first = admission.enqueue(&mut budget, 5);
    let second = admission.enqueue(&mut budget, 2);
    drop(budget);
    drop(first);
    assert_eq!(second.waiter.state.load(Ordering::Acquire), WAITER_GRANTED);
    assert_eq!(admission.budget.lock().bytes, 10);
    drop(second);
    drop(credit);
    assert_eq!(admission.budget.lock().bytes, 0);
}

#[test]
fn fifo_admission_cancelled_grant_hands_exact_credit_to_successor() {
    let admission = fifo_admission(1, 8);
    let credit = admission.reserve(8, || Ok(())).unwrap();
    let mut budget = admission.budget.lock();
    let first = admission.enqueue(&mut budget, 7);
    let second = admission.enqueue(&mut budget, 3);
    drop(budget);
    drop(credit);
    assert_eq!(first.waiter.state.load(Ordering::Acquire), WAITER_GRANTED);
    assert_eq!(second.waiter.state.load(Ordering::Acquire), WAITER_QUEUED);
    // Cancellation between grant and claim (including unwinding) must transfer
    // the reserved bytes, not merely remove the caller's queue node.
    drop(first);
    assert_eq!(second.waiter.state.load(Ordering::Acquire), WAITER_GRANTED);
    assert_eq!(admission.budget.lock().bytes, 3);
    drop(second);
    let budget = admission.budget.lock();
    assert_eq!(
        (budget.requests, budget.bytes, budget.live_waiters),
        (0, 0, 0)
    );
}

#[test]
fn fifo_admission_close_wakes_every_blocked_caller() {
    let admission = fifo_admission(1, 8);
    let credit = admission.reserve(8, || Ok(())).unwrap();
    let (finished, received) = mpsc::sync_channel(8);
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let admission = admission.clone();
            let finished = finished.clone();
            thread::spawn(move || {
                finished
                    .send(admission.reserve(1, || Ok(())).is_err())
                    .unwrap();
            })
        })
        .collect();
    await_waiters(&admission, 8);
    admission.close();
    for _ in 0..8 {
        assert!(received.recv_timeout(HANG_GUARD).unwrap());
    }
    for thread in threads {
        thread.join().unwrap();
    }
    drop(credit);
    let budget = admission.budget.lock();
    assert!(budget.waiters.is_empty());
    assert_eq!(
        (budget.requests, budget.bytes, budget.live_waiters),
        (0, 0, 0)
    );
}

#[test]
fn fifo_admission_concurrent_reserve_release_has_no_lost_wakeup() {
    let admission = fifo_admission(2, 7);
    let start = Arc::new(std::sync::Barrier::new(9));
    let (finished, received) = mpsc::sync_channel(8);
    let threads: Vec<_> = (0..8)
        .map(|writer| {
            let admission = admission.clone();
            let start = start.clone();
            let finished = finished.clone();
            thread::spawn(move || {
                start.wait();
                for index in 0..256 {
                    let bytes = (writer + index) % 7 + 1;
                    let credit = admission.reserve(bytes, || Ok(())).unwrap();
                    {
                        let budget = admission.budget.lock();
                        assert!(budget.requests <= 2 && budget.bytes <= 7);
                        assert!(budget.waiters.len() <= budget.live_waiters);
                    }
                    thread::yield_now();
                    drop(credit);
                }
                finished.send(()).unwrap();
            })
        })
        .collect();
    start.wait();
    for _ in 0..8 {
        if received.recv_timeout(HANG_GUARD).is_err() {
            admission.close();
            panic!("bounded admission stress lost a wakeup");
        }
    }
    for thread in threads {
        thread.join().unwrap();
    }
    let budget = admission.budget.lock();
    assert!(budget.waiters.is_empty());
    assert_eq!(
        (budget.requests, budget.bytes, budget.live_waiters),
        (0, 0, 0)
    );
}

#[test]
fn fifo_admission_serves_blocked_callers_in_order() {
    let admission = fifo_admission(1, 8);
    let credit = admission.reserve(8, || Ok(())).unwrap();
    let (finished, received) = mpsc::sync_channel(3);
    let mut releases = Vec::new();
    let mut threads = Vec::new();
    for (index, bytes) in [7, 3, 1].into_iter().enumerate() {
        let thread_admission = admission.clone();
        let finished = finished.clone();
        let (release, released) = mpsc::sync_channel(1);
        releases.push(release);
        threads.push(thread::spawn(move || {
            let credit = thread_admission.reserve(bytes, || Ok(())).unwrap();
            finished.send(index).unwrap();
            released.recv_timeout(HANG_GUARD).unwrap();
            drop(credit);
        }));
        await_waiters(&admission, index + 1);
    }
    drop(credit);
    for (index, release) in releases.into_iter().enumerate() {
        assert_eq!(received.recv_timeout(HANG_GUARD).unwrap(), index);
        release.send(()).unwrap();
    }
    for thread in threads {
        thread.join().unwrap();
    }
    let budget = admission.budget.lock();
    assert_eq!(
        (budget.requests, budget.bytes, budget.live_waiters),
        (0, 0, 0)
    );
}

#[test]
fn fifo_admission_failed_claim_returns_grant_and_wakes_successor() {
    let admission = fifo_admission(1, 8);
    let credit = admission.reserve(8, || Ok(())).unwrap();
    let (finished, received) = mpsc::sync_channel(2);
    let first_admission = admission.clone();
    let first_finished = finished.clone();
    let first = thread::spawn(move || {
        let checks = AtomicU64::new(0);
        let result = first_admission.reserve(7, || {
            if checks.fetch_add(1, Ordering::Relaxed) == 0 {
                Ok(())
            } else {
                Err(LocalDbError::new("cancelled before claiming credit"))
            }
        });
        first_finished.send(result.is_err()).unwrap();
    });
    await_waiters(&admission, 1);
    let second_admission = admission.clone();
    let second = thread::spawn(move || {
        let credit = second_admission.reserve(3, || Ok(())).unwrap();
        drop(credit);
        finished.send(true).unwrap();
    });
    await_waiters(&admission, 2);
    drop(credit);
    for _ in 0..2 {
        assert!(received.recv_timeout(HANG_GUARD).unwrap());
    }
    first.join().unwrap();
    second.join().unwrap();
    let budget = admission.budget.lock();
    assert_eq!(
        (budget.requests, budget.bytes, budget.live_waiters),
        (0, 0, 0)
    );
}
#[test]
fn all_invalid_writes_release_budget_and_keep_owner_healthy() {
    let mut fixture = scalar_window_fixture();
    fixture.config.max_pending_batches = 4;
    fixture.config.fixed_window = true;
    let original = fixture.open();
    let next = original.core.next_sequence();
    let invalid = |index| {
        (
            fixture.operation(0, index),
            vec![Mutation::Put {
                keyspace: KeySpace(0),
                key: vec![0; 3].into(),
                value: vec![1; 32].into(),
            }],
        )
    };
    // One whole invalid window, then four invalid scalar callers.
    assert!(
        original
            .submit_many(&(0..4).map(invalid).collect::<Vec<_>>())
            .is_err()
    );
    let db = ConcurrentRemoteDatabase::new(original).unwrap();
    for index in 0..4 {
        let (operation, mutations) = invalid(index);
        assert!(db.write_batch(operation, mutations).is_err());
    }
    let charges = db.admission.charges();
    assert_eq!((charges.requests, charges.bytes, charges.slots), (0, 0, 0));
    let version = db
        .write_batch(fixture.operation(0, 5), vec![large_put(5)])
        .unwrap();
    assert_eq!(version.sequence, next);
    assert_eq!(get(&db, 5), Some(vec![5; 64 * 1024]));
    db.ensure_healthy().unwrap();
    db.shutdown().unwrap();
}
