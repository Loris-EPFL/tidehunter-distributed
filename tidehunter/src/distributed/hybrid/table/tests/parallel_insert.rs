//! Parallel batch publication: independent shards overlap, one batch is
//! visible whole or not at all, and single-mutation batches take the direct
//! native insert path.

use super::{HybridTable, PublishedMutation, ResolvedValue, member_offset, position, version};
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
use crate::failpoints::FailPoint;
use crate::index::index_format::IndexIterCaches;
use crate::key_shape::{KeyShape, KeyShapeBuilder, KeySpace, KeyType};
use crate::latch::Latch;
use crate::metrics::Metrics;
use minibytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempdir::TempDir;

const WAIT: Duration = Duration::from_secs(5);

pub(super) fn single_cell_shape() -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single(4, 1, KeyType::uniform(1)))
}

fn sharded_shape(mutexes: usize) -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single(4, mutexes, KeyType::uniform(1)))
}

pub(super) fn open(
    name: &str,
    shape: Arc<KeyShape>,
    config: HybridIndexConfig,
) -> (TempDir, HybridTable, CutSources) {
    let dir = TempDir::new(name).expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = HybridTable::open(
        dir.path(),
        shape,
        &config,
        cuts.clone(),
        Metrics::new(),
        &[0, 1],
    )
    .expect("open table");
    (dir, table, cuts)
}

pub(super) fn keys_for_mutex(
    table: &HybridTable,
    ks: KeySpace,
    mutex: usize,
    count: usize,
) -> Vec<[u8; 4]> {
    let ksd = table.shape().ks(ks);
    let (first, _) = ksd.cell_range(&crate::cell::CellId::Integer(mutex));
    let base = u32::from_be_bytes([first[0], first[1], first[2], first[3]]);
    (0..count as u32)
        .map(|slot| base.wrapping_add(slot).to_be_bytes())
        .collect()
}

fn assert_absent(table: &HybridTable, ks: KeySpace, key: &[u8; 4]) {
    let value = table
        .get_value(ks, key, table.live_cut())
        .expect("lookup succeeds");
    assert!(
        value.is_none(),
        "an uncommitted batch member must not be visible for key {key:?}",
    );
}

#[test]
fn two_batches_on_disjoint_shards_are_both_staged_before_commit() {
    let (_dir, table, _cuts) = open(
        "hybrid-parallel-disjoint-shards",
        sharded_shape(2),
        HybridIndexConfig::default(),
    );
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let a_keys = keys_for_mutex(&table, ks, 0, 2);
    let b_keys = keys_for_mutex(&table, ks, 1, 2);

    // The overlap gauge counts only while a write profile is armed.
    let metrics = LiveNvmeMetrics::new();
    table.attach_publication_counters(metrics.register().expect("register counters"));
    let peak = || metrics.snapshot().counts.max_native_commits_in_flight;
    let value = Bytes::from_static(b"v");
    table
        .insert_published(
            &[PublishedMutation {
                keyspace: ks,
                key: &keys_for_mutex(&table, ks, 0, 8)[7],
                kind: RecordKind::Put,
                position: position(1, 1),
                value: Some(&value),
            }],
            64,
        )
        .expect("unarmed put publishes");
    assert_eq!(peak(), 0, "no profile is armed");
    metrics.arm_write_stages(1);

    let (entered_a, resume_a) = table.pause_after_member(0);
    let writer_a = {
        let table = table.clone();
        let keys = a_keys.clone();
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"v");
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .enumerate()
                .map(|(i, key)| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(10, 100 + i as u64),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered_a
        .recv_timeout(WAIT)
        .expect("the first shard batch pauses after staging its group");

    let (entered_b, resume_b) = table.pause_after_member(0);
    let writer_b = {
        let table = table.clone();
        let keys = b_keys.clone();
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"v");
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .enumerate()
                .map(|(i, key)| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(20, 200 + i as u64),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered_b
        .recv_timeout(WAIT)
        .expect("the second batch enters the index apply while the first is paused");
    assert!(
        peak() >= 2,
        "both batches must be inside insert_published at once, peak={}",
        peak(),
    );
    for key in a_keys.iter().chain(b_keys.iter()) {
        assert_absent(&table, ks, key);
    }

    resume_a.send(()).expect("resume first batch");
    writer_a
        .join()
        .expect("writer A joins")
        .expect("batch A publishes");
    for key in &a_keys {
        assert!(
            table
                .get_value(ks, key, table.live_cut())
                .unwrap()
                .is_some(),
            "batch A is visible after its commit",
        );
    }
    for key in &b_keys {
        assert_absent(&table, ks, key);
    }
    resume_b.send(()).expect("resume second batch");
    writer_b
        .join()
        .expect("writer B joins")
        .expect("batch B publishes");
    for key in &b_keys {
        assert!(
            table
                .get_value(ks, key, table.live_cut())
                .unwrap()
                .is_some(),
            "batch B is visible after its commit",
        );
    }
}

#[test]
fn single_put_and_two_key_batch_race_on_one_shard() {
    let (_dir, table, _cuts) = open(
        "hybrid-single-put-batch-race",
        single_cell_shape(),
        HybridIndexConfig::default(),
    );
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let key1 = [1u8; 4];
    let key2 = [2u8; 4];
    let (entered, resume) = table.pause_after_member(0);
    let batch = {
        let table = table.clone();
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"v");
            let mutations = [
                PublishedMutation {
                    keyspace: ks,
                    key: &key1,
                    kind: RecordKind::Put,
                    position: position(10, 100),
                    value: Some(&value),
                },
                PublishedMutation {
                    keyspace: ks,
                    key: &key2,
                    kind: RecordKind::Put,
                    position: position(10, 200),
                    value: Some(&value),
                },
            ];
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("the two-key batch pauses after staging");

    let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
    let single = {
        let table = table.clone();
        std::thread::spawn(move || {
            let result = table.insert_published(
                &[PublishedMutation {
                    keyspace: ks,
                    key: &key1,
                    kind: RecordKind::Put,
                    position: position(20, 300),
                    value: Some(&Bytes::from_static(b"new")),
                }],
                64,
            );
            let _ = result_tx.send(result);
        })
    };
    result_rx
        .recv_timeout(WAIT)
        .expect("the single put completes while the batch is uncommitted")
        .expect("the single put publishes");
    single.join().expect("single writer joins");
    assert_absent(&table, ks, &key2);
    let found = match table.get_value(ks, &key1, table.live_cut()).unwrap() {
        Some(ResolvedValue::Position(found)) => found,
        other => panic!("the single put is visible immediately, got {other:?}"),
    };
    assert_eq!(
        found.batch(),
        version(20),
        "the single put's version is visible while the batch is pending"
    );

    resume.send(()).expect("resume the two-key batch");
    batch
        .join()
        .expect("batch writer joins")
        .expect("the batch publishes");
    assert!(
        table
            .get_value(ks, &key2, table.live_cut())
            .unwrap()
            .is_some(),
        "the batch's second key becomes visible at commit",
    );
    let kept = match table.get_value(ks, &key1, table.live_cut()).unwrap() {
        Some(ResolvedValue::Position(found)) => found,
        other => panic!("the newer single put must win, got {other:?}"),
    };
    assert_eq!(
        kept.batch(),
        version(20),
        "a lower-version pending batch must not overwrite the single put"
    );
}

#[test]
fn twenty_thousand_keys_in_one_cell_with_concurrent_readers() {
    const KEYS: usize = 20_000;
    let (_dir, table, _cuts) = open(
        "hybrid-20k-one-cell",
        single_cell_shape(),
        HybridIndexConfig::default(),
    );
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let keys: Vec<[u8; 4]> = (0..KEYS as u32).map(|n| n.to_be_bytes()).collect();
    let value = Bytes::from_static(b"v");
    let mutations: Vec<PublishedMutation<'_>> = keys
        .iter()
        .map(|key| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(5, 10_000),
            value: Some(&value),
        })
        .collect();
    let readers: Vec<_> = (0..2)
        .map(|worker| {
            let table = table.clone();
            std::thread::spawn(move || {
                for i in 0..200usize {
                    let key = &(i as u32 % KEYS as u32 * 97).to_be_bytes();
                    let value = table
                        .get_value(ks, key, table.live_cut())
                        .expect("reader lookup succeeds");
                    if let Some(ResolvedValue::Position(found)) = value {
                        assert_eq!(
                            found.batch(),
                            version(5),
                            "reader {worker} observed a position from another batch"
                        );
                    }
                }
            })
        })
        .collect();
    table
        .insert_published(&mutations, 64 * KEYS as u64)
        .expect("the 20k-key batch publishes");
    for reader in readers {
        reader.join().expect("reader joins");
    }
    for key in &keys {
        assert!(
            table
                .get_value(ks, key, table.live_cut())
                .unwrap()
                .is_some(),
            "a 20k-key batch must expose every key after its commit",
        );
    }
}

#[test]
fn a_batch_over_several_keyspaces_commits_whole() {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("first", 4, 2, KeyType::uniform(1));
    builder.add_key_space("second", 4, 2, KeyType::uniform(1));
    let shape = Arc::new(builder.build());
    let (_dir, table, _cuts) = open(
        "hybrid-batch-multi-keyspace",
        shape.clone(),
        HybridIndexConfig::default(),
    );
    let ks: Vec<KeySpace> = shape.iter_ks().map(|ks| ks.id()).collect();
    let ks0 = ks[0];
    let ks1 = ks[1];
    let k1 = keys_for_mutex(&table, ks0, 0, 2);
    let k2 = keys_for_mutex(&table, ks1, 1, 2);
    let (entered, resume) = table.pause_after_member(0);
    let writer = {
        let table = table.clone();
        let k1 = k1.clone();
        let k2 = k2.clone();
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"v");
            let mutations = [
                PublishedMutation {
                    keyspace: ks0,
                    key: &k1[0],
                    kind: RecordKind::Put,
                    position: position(7, 100),
                    value: Some(&value),
                },
                PublishedMutation {
                    keyspace: ks1,
                    key: &k2[0],
                    kind: RecordKind::Put,
                    position: position(7, 200),
                    value: Some(&value),
                },
                PublishedMutation {
                    keyspace: ks0,
                    key: &k1[1],
                    kind: RecordKind::Put,
                    position: position(7, 300),
                    value: Some(&value),
                },
                PublishedMutation {
                    keyspace: ks1,
                    key: &k2[1],
                    kind: RecordKind::Put,
                    position: position(7, 400),
                    value: Some(&value),
                },
            ];
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("the multi-keyspace batch pauses after its first shard group");
    for key in &k1 {
        // The first group is staged, the rest not; none is committed yet.
        assert!(
            table
                .get_value(ks0, key, table.live_cut())
                .unwrap()
                .is_none()
        );
    }
    for key in &k2 {
        assert!(
            table
                .get_value(ks1, key, table.live_cut())
                .unwrap()
                .is_none()
        );
    }
    resume.send(()).expect("resume multi-keyspace batch");
    writer
        .join()
        .expect("writer joins")
        .expect("multi-keyspace batch publishes");
    for key in &k1 {
        assert!(
            table
                .get_value(ks0, key, table.live_cut())
                .unwrap()
                .is_some()
        );
    }
    for key in &k2 {
        assert!(
            table
                .get_value(ks1, key, table.live_cut())
                .unwrap()
                .is_some()
        );
    }
}

#[test]
fn snapshot_promotes_committed_batches_while_promotion_lags() {
    let config = HybridIndexConfig {
        num_pending_promotion_threads: 1,
        ..HybridIndexConfig::default()
    };
    let (_dir, table, cuts) = open("hybrid-snapshot-promotion-lag", single_cell_shape(), config);
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let (latch, guard) = Latch::new();
    let arrivals = Arc::new(AtomicUsize::new(0));
    table.large_table().fp.0.write().fp_promote_dirty_pending =
        FailPoint::latch_counting(latch, arrivals.clone());
    let value = Bytes::from_static(b"v");
    let keys: Vec<[u8; 4]> = (0..6u8).map(|slot| [0, 0, 0, slot]).collect();
    for (batch, pair) in keys.chunks(2).enumerate() {
        let sequence = 10 + batch as u64;
        let mutations: Vec<PublishedMutation<'_>> = pair
            .iter()
            .enumerate()
            .map(|(i, key)| PublishedMutation {
                keyspace: ks,
                key,
                kind: RecordKind::Put,
                position: position(sequence, 100 + i as u64),
                value: Some(&value),
            })
            .collect();
        table.insert_published(&mutations, 64).expect("publish");
    }
    let deadline = Instant::now() + WAIT;
    while arrivals.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "a promotion thread reached its failpoint"
        );
        std::thread::yield_now();
    }
    table.advance_applied(version(13));
    cuts.set_durable(version(13));
    let snapshot = table
        .snapshot_for_relocation(version(13))
        .expect("snapshot stores while promotion is parked");
    assert!(
        snapshot.stored,
        "the forced snapshot must store the committed batches"
    );
    assert_eq!(
        snapshot.cut,
        version(13),
        "the stored control region covers every committed batch"
    );
    for key in &keys {
        assert!(
            table.get_value(ks, key, version(13)).unwrap().is_some(),
            "the snapshot pass promoted the committed batch for key {key:?}"
        );
    }
    drop(guard);
}

fn collect_cell_keys(
    table: &HybridTable,
    ks: KeySpace,
    cell: &crate::cell::CellId,
    reverse: bool,
) -> Vec<Vec<u8>> {
    let mut cache = IndexIterCaches::new();
    let mut prev: Option<Bytes> = None;
    let mut keys = Vec::new();
    while let Some(entry) = table
        .next_entry(
            ks,
            cell.clone(),
            prev.clone(),
            &None,
            reverse,
            &mut cache,
            None,
        )
        .expect("live iterator step")
    {
        if entry.cell.as_ref() != Some(cell) {
            break;
        }
        keys.push(entry.key.to_vec());
        prev = Some(entry.key);
    }
    keys
}

#[test]
fn a_live_iterator_does_not_see_an_uncommitted_batch() {
    let (_dir, table, _cuts) = open(
        "hybrid-live-iterator-pending",
        sharded_shape(2),
        HybridIndexConfig::default(),
    );
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let cell0_keys = keys_for_mutex(&table, ks, 0, 2);
    let cell1_keys = keys_for_mutex(&table, ks, 1, 2);
    let cell0 = table.shape().ks(ks).cell_id(&cell0_keys[0]);
    let cell1 = table.shape().ks(ks).cell_id(&cell1_keys[0]);
    let (entered, resume) = table.pause_after_member(0);
    let writer = {
        let table = table.clone();
        let mut keys = cell0_keys.clone();
        keys.extend(cell1_keys.iter().copied());
        std::thread::spawn(move || {
            let value = Bytes::from_static(b"v");
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .enumerate()
                .map(|(i, key)| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(11, 100 + i as u64),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("the batch pauses before commit");
    for reverse in [false, true] {
        assert!(
            collect_cell_keys(&table, ks, &cell0, reverse).is_empty(),
            "an uncommitted batch's keys must not appear in a one-cell live iterator (reverse={reverse})"
        );
        assert!(
            collect_cell_keys(&table, ks, &cell1, reverse).is_empty(),
            "an uncommitted batch's keys must not appear in a multi-cell live iterator (reverse={reverse})"
        );
    }
    resume.send(()).expect("resume batch");
    writer
        .join()
        .expect("writer joins")
        .expect("the batch publishes");
    let mut seen = collect_cell_keys(&table, ks, &cell0, false);
    seen.extend(collect_cell_keys(&table, ks, &cell1, false));
    let mut reverse_seen = collect_cell_keys(&table, ks, &cell0, true);
    reverse_seen.extend(collect_cell_keys(&table, ks, &cell1, true));
    seen.sort_unstable();
    reverse_seen.sort_unstable();
    assert_eq!(
        reverse_seen, seen,
        "forward and backward live iterators see the same committed batch keys"
    );
    let mut expected: Vec<Vec<u8>> = cell0_keys
        .iter()
        .chain(cell1_keys.iter())
        .map(|key| key.to_vec())
        .collect();
    expected.sort_unstable();
    assert_eq!(
        seen, expected,
        "the live iterator sees the whole committed batch"
    );
}

#[test]
fn a_lower_uncommitted_batch_survives_a_higher_promoted_batch_snapshot_and_reopen() {
    let (dir, table, cuts) = open(
        "hybrid-anchor-pending-v4-v5",
        single_cell_shape(),
        HybridIndexConfig::default(),
    );
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let value = Bytes::from_static(b"fixture value");
    let lower_keys = [[0u8, 0, 0, 1], [0u8, 0, 0, 2]];
    let upper_keys = [[0u8, 0, 0, 3], [0u8, 0, 0, 4]];
    let (entered, resume) = table.pause_after_member(0);
    let lower = {
        let table = table.clone();
        let value = value.clone();
        std::thread::spawn(move || {
            let mutations: Vec<PublishedMutation<'_>> = lower_keys
                .iter()
                .enumerate()
                .map(|(slot, key)| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(4, 1000 + slot as u64),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("the lower batch pauses after staging before commit");
    table.advance_applied(version(4));
    cuts.set_durable(version(4));
    let upper_mutations: Vec<PublishedMutation<'_>> = upper_keys
        .iter()
        .enumerate()
        .map(|(slot, key)| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(5, 2000 + slot as u64),
            value: Some(&value),
        })
        .collect();
    table
        .insert_published(&upper_mutations, 64)
        .expect("the higher batch publishes");
    assert!(
        table
            .get(ks, &upper_keys[0], version(6))
            .expect("upper lookup")
            .is_some(),
        "the upper batch promotes into the empty cell while the lower batch stays pending"
    );
    // Snapshot while the lower batch is still uncommitted; its owner batch is
    // durable but the index has not installed it yet. A wrong anchor puts the
    // cell frontier above the lower batch, so replay later discards that batch.
    let stored = table.snapshot().expect("cadence snapshot");
    assert!(stored.stored, "the snapshot must store the dirty cell");
    assert!(
        stored.cut <= version(4),
        "the region cut must cover the lower batch: {stored:?}"
    );
    resume.send(()).expect("resume the lower batch");
    lower
        .join()
        .expect("lower writer joins")
        .expect("the lower batch publishes");
    drop(table);

    let reopened_cuts = CutSources::new(2);
    let reopened = HybridTable::open(
        dir.path(),
        single_cell_shape(),
        &HybridIndexConfig::default(),
        reopened_cuts.clone(),
        Metrics::new(),
        &[0, 1],
    )
    .expect("reopen table");
    let replay_from = reopened.stored_cut();
    assert!(
        replay_from <= version(4),
        "recovery replay must include the lower batch: {replay_from:?}"
    );
    let mut replay = crate::replay_buffer::ReplayBuffer::new(reopened.shape());
    for (sequence, keys, base_offset) in [(4u64, lower_keys, 1000u64), (5u64, upper_keys, 2000u64)]
    {
        if version(sequence) >= replay_from {
            for (slot, key) in keys.iter().enumerate() {
                let cell = reopened.shape().ks(ks).cell_id(key);
                replay.insert::<true>(
                    ks,
                    cell,
                    Bytes::copy_from_slice(key),
                    position(sequence, base_offset + slot as u64),
                );
            }
        }
    }
    reopened
        .large_table()
        .apply_replay_buffer(replay, None, &*reopened);
    reopened.advance_applied(version(6));
    reopened_cuts.set_durable(version(6));
    for (key, offset) in lower_keys
        .iter()
        .enumerate()
        .map(|(slot, key)| (key, 1000 + slot as u64))
        .chain(
            upper_keys
                .iter()
                .enumerate()
                .map(|(slot, key)| (key, 2000 + slot as u64)),
        )
    {
        let found = reopened
            .get(ks, key, version(6))
            .expect("reopened lookup")
            .map(|position| position.offset());
        assert_eq!(
            found,
            Some(member_offset(offset)),
            "replayed key {key:?} survives the crash"
        );
    }
}

#[test]
fn a_member_failure_before_commit_exposes_nothing_and_does_not_block_promotion() {
    let (_dir, table, cuts) = open(
        "hybrid-insert-member-failure",
        sharded_shape(2),
        HybridIndexConfig::default(),
    );
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let gauge = table.contexts().ks_context(ks).pending_table_len.clone();
    let value = Bytes::from_static(b"v");
    let first_keys = keys_for_mutex(&table, ks, 0, 2);
    let second_keys = keys_for_mutex(&table, ks, 1, 2);
    let keys: Vec<[u8; 4]> = first_keys
        .iter()
        .chain(second_keys.iter())
        .copied()
        .collect();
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
    table.fail_insert_at_member(2);
    let error = table
        .insert_published(&mutations, 64)
        .expect_err("injected member failure must return an error");
    assert!(
        error.message().contains("injected insert member failure"),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        gauge.get(),
        keys.len() as i64,
        "both shard groups staged entries before the second group failed"
    );
    for key in &keys {
        assert!(
            table
                .get_value(ks, key, table.live_cut())
                .unwrap()
                .is_none(),
            "a failed batch must expose no member to point reads"
        );
    }
    assert_eq!(
        gauge.get(),
        0,
        "point reads discard every reverted staged entry"
    );
    for cell_keys in [&first_keys, &second_keys] {
        let cell = table.shape().ks(ks).cell_id(&cell_keys[0]);
        for reverse in [false, true] {
            assert!(
                collect_cell_keys(&table, ks, &cell, reverse).is_empty(),
                "a failed batch must expose no member to the live iterator"
            );
        }
    }
    // A second injected failure checked through the snapshot/flush path: the
    // reverted pending entries must be discarded, never block the pass.
    table.fail_insert_at_member(2);
    table
        .insert_published(&mutations, 64)
        .expect_err("second injected member failure");
    assert_eq!(
        gauge.get(),
        keys.len() as i64,
        "the second failed batch staged both groups before failing"
    );
    table.advance_applied(version(14));
    cuts.set_durable(version(14));
    table
        .snapshot_for_relocation(version(14))
        .expect("a reverted pending batch must not block snapshot or flush");
    assert_eq!(
        gauge.get(),
        0,
        "snapshot promotion discards every reverted staged entry"
    );
    for key in &keys {
        assert!(
            table
                .get_value(ks, key, table.live_cut())
                .unwrap()
                .is_none(),
            "a reverted pending batch must stay invisible after snapshot"
        );
    }
}
