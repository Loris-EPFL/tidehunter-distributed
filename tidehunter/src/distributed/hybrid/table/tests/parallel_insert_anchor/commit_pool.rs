//! Staging one batch's shard groups on the commit pool.

use super::*;

#[test]
fn commit_pool_concurrent_batches_over_many_shards_survive_reopen() {
    const WRITERS: usize = 4;
    const MUTEXES: usize = 4;
    const KEYS_PER_BATCH: usize = 2;
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("first", 4, MUTEXES, KeyType::uniform(1));
    builder.add_key_space("second", 4, MUTEXES, KeyType::uniform(1));
    let shape = Arc::new(builder.build());
    let config = || HybridIndexConfig {
        commit_pool_size: 8,
        num_pending_promotion_threads: 2,
        ..HybridIndexConfig::for_tests()
    };
    let (dir, table, _) = open("hybrid-commit-pool-concurrent", shape.clone(), config());
    let ks_ids: Vec<KeySpace> = shape.iter_ks().map(|ks| ks.id()).collect();
    let shared_keys: Vec<[u8; 4]> = ks_ids
        .iter()
        .map(|&ks| {
            keys_for_mutex(&table, ks, 0, WRITERS * KEYS_PER_BATCH + 1)
                .last()
                .copied()
                .expect("shared key")
        })
        .collect();
    let mut unique_keys: Vec<Vec<Vec<[u8; 4]>>> = Vec::with_capacity(WRITERS);
    for writer in 0..WRITERS {
        let mut per_writer = Vec::new();
        for ks in &ks_ids {
            let mut per_ks = Vec::new();
            for mutex in 0..MUTEXES {
                let keys = keys_for_mutex(&table, *ks, mutex, WRITERS * KEYS_PER_BATCH);
                per_ks.extend_from_slice(
                    &keys[writer * KEYS_PER_BATCH..(writer + 1) * KEYS_PER_BATCH],
                );
            }
            per_writer.push(per_ks);
        }
        unique_keys.push(per_writer);
    }

    let barrier = Arc::new(std::sync::Barrier::new(WRITERS));
    let writers: Vec<JoinHandle<Result<(), LocalDbError>>> = (0..WRITERS)
        .map(|writer| {
            let table = table.clone();
            let ks_ids = ks_ids.clone();
            let unique_keys = unique_keys[writer].clone();
            let shared_keys = shared_keys.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                let value = Bytes::from(vec![writer as u8; 8]);
                let mut mutations = Vec::new();
                for (ks_idx, &ks) in ks_ids.iter().enumerate() {
                    for (slot, key) in unique_keys[ks_idx].iter().enumerate() {
                        mutations.push((
                            ks,
                            key,
                            position(
                                100 + writer as u64,
                                (ks_idx * 10_000 + writer * 1000 + slot * 10) as u64,
                            ),
                        ));
                    }
                    mutations.push((
                        ks,
                        &shared_keys[ks_idx],
                        position(100 + writer as u64, 90_000 + writer as u64 * 10),
                    ));
                }
                let borrowed: Vec<PublishedMutation<'_>> = mutations
                    .iter()
                    .map(|(ks, key, pos)| PublishedMutation {
                        keyspace: *ks,
                        key: *key,
                        kind: RecordKind::Put,
                        position: *pos,
                        value: Some(&value),
                    })
                    .collect();
                barrier.wait();
                table.insert_published(&borrowed, 64)
            })
        })
        .collect();

    let done = Arc::new(AtomicBool::new(false));
    let reader = {
        let table = table.clone();
        let ks_ids = ks_ids.clone();
        let unique_keys = unique_keys.clone();
        let shared_keys = shared_keys.clone();
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !done.load(Ordering::Relaxed) {
                assert!(
                    Instant::now() < deadline,
                    "the concurrent whole-batch reader must finish within its deadline",
                );
                for (writer, writer_keys) in unique_keys.iter().enumerate() {
                    let cut = version(100 + writer as u64 + 1);
                    let mut observed_any = false;
                    for (ks_idx, &ks) in ks_ids.iter().enumerate() {
                        for key in &writer_keys[ks_idx] {
                            let found = table
                                .get_value(ks, key, cut)
                                .expect("reader lookup succeeds");
                            if let Some(ResolvedValue::Position(pos)) = found {
                                assert_eq!(
                                    pos.batch().sequence,
                                    100 + writer as u64,
                                    "a batch key must carry its batch version",
                                );
                                observed_any = true;
                            }
                        }
                    }
                    if observed_any {
                        let mut rechecked = 0usize;
                        for (ks_idx, &ks) in ks_ids.iter().enumerate() {
                            for key in &writer_keys[ks_idx] {
                                let found = table
                                    .get_value(ks, key, cut)
                                    .expect("reader recheck succeeds");
                                let Some(ResolvedValue::Position(pos)) = found else {
                                    panic!(
                                        "a whole batch must be visible after one key is visible"
                                    );
                                };
                                assert_eq!(
                                    pos.batch().sequence,
                                    100 + writer as u64,
                                    "a rechecked batch key must keep its batch version",
                                );
                                rechecked += 1;
                            }
                            let found = table
                                .get_value(ks, &shared_keys[ks_idx], cut)
                                .expect("reader shared recheck succeeds");
                            let Some(ResolvedValue::Position(pos)) = found else {
                                panic!("the shared key of a visible batch must already be visible");
                            };
                            assert_eq!(
                                pos.batch().sequence,
                                100 + writer as u64,
                                "the shared key must carry its batch version at this cut",
                            );
                            rechecked += 1;
                        }
                        assert_eq!(
                            rechecked,
                            ks_ids.len() * (MUTEXES * KEYS_PER_BATCH + 1),
                            "one observed key means the whole batch is present",
                        );
                    }
                }
                std::thread::yield_now();
            }
        })
    };
    for writer in writers {
        writer
            .join()
            .expect("writer joins")
            .expect("pooled batch publishes");
    }
    done.store(true, Ordering::Relaxed);
    reader.join().expect("reader joins");
    assert!(
        table.commit_pool_task_count() >= WRITERS * ks_ids.len() * MUTEXES,
        "the size-8 commit pool must run every shard-group task",
    );

    let max_sequence = 100 + WRITERS as u64 - 1;
    let cut = version(max_sequence + 1);
    for (writer, per_writer) in unique_keys.iter().enumerate() {
        for (ks_idx, &ks) in ks_ids.iter().enumerate() {
            for key in &per_writer[ks_idx] {
                let found = table
                    .get_value(ks, key, cut)
                    .expect("final lookup")
                    .map(|found| match found {
                        ResolvedValue::Position(pos) => pos,
                        ResolvedValue::Resident { .. } => panic!("no value cache"),
                    });
                let found = found.expect("every unique batch key is visible");
                assert_eq!(
                    found.batch().sequence,
                    100 + writer as u64,
                    "unique key {key:?} carries its writer version",
                );
            }
        }
    }
    for (ks_idx, &ks) in ks_ids.iter().enumerate() {
        let found = table
            .get_value(ks, &shared_keys[ks_idx], cut)
            .expect("shared key final lookup")
            .map(|found| match found {
                ResolvedValue::Position(pos) => pos,
                ResolvedValue::Resident { .. } => panic!("no value cache"),
            });
        let found = found.expect("shared key is visible");
        assert_eq!(
            found.batch().sequence,
            max_sequence,
            "same-key versions stay in version order after concurrent commits",
        );
    }

    table.advance_applied(cut);
    let stored = table
        .snapshot_for_relocation(cut)
        .expect("forced snapshot flushes every sampled cell");
    assert!(stored.stored, "the pooled batch snapshot stores the region");
    assert!(
        stored.cut <= cut,
        "the stored control region covers the pooled batches: {stored:?}",
    );
    drop(table);

    let reopened_cuts = CutSources::new(2);
    let reopened = HybridTable::open(
        dir.path(),
        shape,
        &config(),
        reopened_cuts,
        Metrics::new(),
        &[0, 1],
    )
    .expect("reopen table");
    for (writer, per_writer) in unique_keys.iter().enumerate() {
        for (ks_idx, &ks) in ks_ids.iter().enumerate() {
            for key in &per_writer[ks_idx] {
                let found = reopened
                    .get(ks, key, cut)
                    .expect("reopened lookup")
                    .expect("a pooled unique key survives reopen");
                assert_eq!(
                    found.batch().sequence,
                    100 + writer as u64,
                    "reopened key {key:?} keeps its writer version",
                );
            }
        }
    }
    for (ks_idx, &ks) in ks_ids.iter().enumerate() {
        let found = reopened
            .get(ks, &shared_keys[ks_idx], cut)
            .expect("reopened shared lookup")
            .expect("the shared key survives reopen");
        assert_eq!(
            found.batch().sequence,
            max_sequence,
            "reopened shared key keeps the highest version",
        );
    }
}

#[test]
fn commit_pool_batch_is_invisible_until_transaction_commit() {
    let shape = Arc::new(KeyShape::new_single(4, 2, KeyType::uniform(1)));
    let config = HybridIndexConfig {
        commit_pool_size: 8,
        ..HybridIndexConfig::for_tests()
    };
    let (_dir, table, _cuts) = open("hybrid-pool-whole-batch", shape, config);
    let ks = single_ks(&table);
    let first = keys_for_mutex(&table, ks, 0, 2);
    let second = keys_for_mutex(&table, ks, 1, 2);
    let keys: Vec<[u8; 4]> = first.iter().chain(second.iter()).copied().collect();
    let (entered, resume) = table.pause_after_member(0);
    let writer = {
        let table = table.clone();
        let keys = keys.clone();
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"v");
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .map(|key| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(14, 300),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("a pooled shard-group task pauses after staging");
    assert!(
        table.commit_pool_task_count() >= 1,
        "the size-8 commit pool must run the paused group task",
    );
    for key in &keys {
        assert_eq!(
            point_batch(&table, ks, key),
            None,
            "no member of a pooled batch is visible before Transaction::commit for key {key:?}",
        );
    }
    resume.send(()).expect("resume the pooled batch");
    writer
        .join()
        .expect("pooled writer joins")
        .expect("pooled batch commits");
    assert!(
        table.commit_pool_task_count() >= 2,
        "the size-8 commit pool must run both shard-group tasks",
    );
    for key in &keys {
        assert_eq!(
            point_batch(&table, ks, key),
            Some(14),
            "every member becomes visible after the pooled Transaction::commit for key {key:?}",
        );
    }
}

#[test]
fn commit_pool_failure_in_a_later_group_exposes_nothing() {
    let shape = Arc::new(KeyShape::new_single(4, 2, KeyType::uniform(1)));
    let config = HybridIndexConfig {
        commit_pool_size: 8,
        ..HybridIndexConfig::for_tests()
    };
    let (_dir, table, _cuts) = open("hybrid-commit-pool-failure", shape, config);
    let ks = single_ks(&table);
    let gauge = table.contexts().ks_context(ks).pending_table_len.clone();
    let first = keys_for_mutex(&table, ks, 0, 2);
    let second = keys_for_mutex(&table, ks, 1, 2);
    let keys: Vec<[u8; 4]> = first.iter().chain(second.iter()).copied().collect();
    let value = Bytes::from_static(b"v");
    let mutations: Vec<PublishedMutation<'_>> = keys
        .iter()
        .map(|key| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(12, 100),
            value: Some(&value),
        })
        .collect();
    table.fail_insert_after_staged_groups(2);
    table.fail_insert_at_member(2);
    let error = table
        .insert_published(&mutations, 64)
        .expect_err("a pooled group failure returns an error");
    assert!(
        error.message().contains("injected insert member failure"),
        "unexpected error: {error:?}",
    );
    assert_eq!(
        gauge.get(),
        keys.len() as i64,
        "the pool stages both shard groups before the later group fails",
    );
    assert!(
        table.commit_pool_task_count() >= 2,
        "the size-8 commit pool must run both failing and sibling group tasks",
    );
    assert_eq!(
        table.current().sequence,
        0,
        "no publication watermark advances for a failed pooled batch",
    );
    for key in &keys {
        assert_eq!(
            point_batch(&table, ks, key),
            None,
            "a failed pooled batch exposes no member for key {key:?}",
        );
    }
    assert_eq!(gauge.get(), 0, "reads discard every reverted staged entry",);
}

#[test]
fn commit_pool_panic_stops_the_publisher_without_a_committed_part() {
    let shape = Arc::new(KeyShape::new_single(4, 2, KeyType::uniform(1)));
    let config = HybridIndexConfig {
        commit_pool_size: 8,
        ..HybridIndexConfig::for_tests()
    };
    let (_dir, table, _cuts) = open("hybrid-commit-pool-panic", shape, config);
    let ks = single_ks(&table);
    let gauge = table.contexts().ks_context(ks).pending_table_len.clone();
    let first = keys_for_mutex(&table, ks, 0, 2);
    let second = keys_for_mutex(&table, ks, 1, 2);
    let keys: Vec<[u8; 4]> = first.iter().chain(second.iter()).copied().collect();
    let value = Bytes::from_static(b"v");
    table.panic_insert_at_member(2);
    let writer = {
        let table = table.clone();
        let keys = keys.clone();
        std::thread::spawn(move || {
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .map(|key| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(13, 200),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    assert!(
        writer.join().is_err(),
        "a pool task panic propagates and stops the publishing thread",
    );
    assert!(
        table.commit_pool_task_count() >= 1,
        "the panicking batch must have run through the size-8 commit pool",
    );
    assert_eq!(
        table.current().sequence,
        0,
        "a panicking pooled batch commits no publication watermark",
    );
    for key in &keys {
        assert_eq!(
            point_batch(&table, ks, key),
            None,
            "a panicking pooled batch leaves no committed member for key {key:?}",
        );
    }
    assert_eq!(
        gauge.get(),
        0,
        "reads discard every reverted staged entry after the panic",
    );
}
