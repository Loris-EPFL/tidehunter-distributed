//! Post-commit promotion wake for grouped pending batches.

use super::parallel_insert::{open, single_cell_shape};
use super::{PublishedMutation, position};
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::failpoints::FailPoint;
use crate::latch::Latch;
use minibytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(5);

#[test]
fn a_post_commit_mark_promotes_after_an_earlier_wake_cleared_the_flag() {
    let config = HybridIndexConfig {
        num_pending_promotion_threads: 1,
        ..HybridIndexConfig::for_tests()
    };
    let (_dir, table, _cuts) = open("hybrid-lost-wake", single_cell_shape(), config);
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let gauge = table.contexts().ks_context(ks).pending_table_len.clone();
    let (latch, guard) = Latch::new();
    let latch = Arc::new(latch);
    let first = Arc::new(AtomicBool::new(true));
    let arrivals = Arc::new(AtomicUsize::new(0));
    {
        let latch = Arc::clone(&latch);
        let first = Arc::clone(&first);
        let arrivals = Arc::clone(&arrivals);
        table.large_table().fp.0.write().fp_promote_dirty_pending = FailPoint::from_fn(move || {
            if first.swap(false, Ordering::SeqCst) {
                arrivals.fetch_add(1, Ordering::SeqCst);
                latch.latch();
            }
        });
    }
    let value = Bytes::from_static(b"v");
    let a_keys = [[0u8, 0, 0, 1], [0u8, 0, 0, 2]];
    let a_mutations: Vec<PublishedMutation<'_>> = a_keys
        .iter()
        .enumerate()
        .map(|(slot, key)| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(2, 100 + slot as u64),
            value: Some(&value),
        })
        .collect();
    table
        .insert_published(&a_mutations, 64)
        .expect("first batch publishes");
    let deadline = Instant::now() + WAIT;
    while arrivals.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the promotion thread must reach the first wake"
        );
        std::thread::yield_now();
    }

    let b_keys = [[0u8, 0, 0, 3], [0u8, 0, 0, 4]];
    let (entered, resume) = table.pause_after_member(0);
    let writer = {
        let table = table.clone();
        let value = value.clone();
        std::thread::spawn(move || {
            let mutations: Vec<PublishedMutation<'_>> = b_keys
                .iter()
                .enumerate()
                .map(|(slot, key)| PublishedMutation {
                    keyspace: ks,
                    key,
                    kind: RecordKind::Put,
                    position: position(3, 200 + slot as u64),
                    value: Some(&value),
                })
                .collect();
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(WAIT)
        .expect("the second batch stages and pauses before commit");
    drop(guard);
    let deadline = Instant::now() + WAIT;
    while gauge.get() != b_keys.len() as i64 {
        assert!(
            Instant::now() < deadline,
            "the first wake promotes only the first batch: gauge={}",
            gauge.get()
        );
        std::thread::yield_now();
    }
    resume.send(()).expect("resume the second batch");
    writer
        .join()
        .expect("second writer joins")
        .expect("second batch publishes");
    let deadline = Instant::now() + WAIT;
    while gauge.get() != 0 {
        assert!(
            Instant::now() < deadline,
            "the post-commit mark must promote the batch without another write: gauge={}",
            gauge.get()
        );
        std::thread::yield_now();
    }
    for key in b_keys {
        assert!(
            table
                .get_value(ks, &key, table.live_cut())
                .unwrap()
                .is_some(),
            "the promoted second batch is visible"
        );
    }
}
