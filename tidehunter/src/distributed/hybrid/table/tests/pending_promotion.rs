//! Event-driven pending-promotion threads on the hybrid table (D41).
//!
//! Native `Db::open` starts one promotion thread per mutex shard and a batch
//! commit unparks the shards it touched; the hybrid had neither, so a cell that
//! crossed the flush threshold while a flush was in flight waited for the next
//! write or snapshot. These tests pin the two halves of the wiring: the opener
//! registers a named thread per shard, and a publication unparks the shard that
//! owns its cell.
//!
//! Negative control: remove the `unpark` loop in `insert_published` and the
//! arrival assertion times out, because nothing else wakes the thread.

use super::{HybridTable, PublishedMutation, position, version};
use crate::distributed::codec::RecordKind;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::failpoints::FailPoint;
use crate::key_shape::{KeyShape, KeyType};
use crate::latch::Latch;
use crate::metrics::Metrics;
use minibytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempdir::TempDir;

/// A promotion thread must run within this bound. It is far below any timer a
/// fallback could use (native's flat-promotion job sleeps 10 s), so a wakeup is
/// the only explanation for the arrival.
const DEADLINE: Duration = Duration::from_secs(5);

fn shape() -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single(4, 1, KeyType::uniform(1)))
}

fn config(num_threads: usize) -> HybridIndexConfig {
    HybridIndexConfig {
        frag_size: 4096,
        wal_file_size: 16 * 1024,
        max_dirty_keys: 4,
        num_flusher_threads: 1,
        num_pending_promotion_threads: num_threads,
        ..HybridIndexConfig::default()
    }
}

fn open(name: &str, num_threads: usize) -> (TempDir, HybridTable, CutSources, Arc<Metrics>) {
    let dir = TempDir::new(name).expect("scratch directory");
    let cuts = CutSources::new(1, DurabilityTier::Native);
    let metrics = Metrics::new();
    let table = HybridTable::open(
        dir.path(),
        shape(),
        &config(num_threads),
        cuts.clone(),
        metrics.clone(),
        &[0],
    )
    .expect("open table");
    (dir, table, cuts, metrics)
}

fn publish(table: &HybridTable, cut_prefix: u64, keys: u8) {
    let keyspace = table.shape().iter_ks().next().expect("one keyspace").id();
    // One cell: every key reduces to the same cell.
    let keys: Vec<[u8; 4]> = (0..keys).map(|slot| [0, 0, 0, slot]).collect();
    let value = Bytes::from_static(b"v");
    let mutations: Vec<PublishedMutation<'_>> = keys
        .iter()
        .enumerate()
        .map(|(slot, key)| PublishedMutation {
            keyspace,
            key,
            kind: RecordKind::Put,
            position: position(cut_prefix, 100 + slot as u64),
            value: Some(&value),
        })
        .collect();
    table.insert_published(&mutations, 64).expect("publish");
    table.advance_applied(version(cut_prefix + 1));
}

#[test]
fn the_opener_registers_one_named_promotion_thread_per_shard() {
    for num_threads in [0, 1, 4] {
        let (_dir, table, _cuts, _metrics) = open("hybrid-pending-promotion-register", num_threads);
        assert_eq!(
            table.pending_promotion_threads.len(),
            num_threads.max(1),
            "the shard count is the configured thread count, at least one",
        );
        for (shard, slot) in table.pending_promotion_threads.iter().enumerate() {
            let worker = slot
                .get()
                .expect("the opener registers every thread before it returns");
            assert_eq!(
                worker.name(),
                Some(format!("pending-promotion-{shard}").as_str()),
                "shard {shard} must run the named promotion thread",
            );
        }
    }
}

/// `TableInner` must delegate the combined cut/stamp read to `HybridLoader`.
/// The pending-promotion worker passes `TableInner` as the loader; without the
/// override, `unload_if_ks_enabled` uses the default two-read
/// `last_processed()` + `flushed_at_bytes(cut)` path and a latch dropping
/// between those reads falls back to the live byte counter.
#[cfg(feature = "experimental-distributed")]
#[test]
fn promote_dirty_pending_stamps_the_composed_cut_with_its_pin_bytes() {
    let (_dir, table, cuts, _metrics) = open("hybrid-pending-promotion-combined-stamp", 1);
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let context = table.contexts().ks_context(ks);
    let cell = table.shape().ks(ks).cell_id(&[0, 0, 0, 0]);

    // Install both failpoints under one write lock before publishing: a parked
    // worker holds the failpoint RwLock read guard until released, so the test
    // must never take the write lock again. The completion hook is armed only
    // after the batch is promoted and its flush is requested.
    let (park_latch, park_guard) = Latch::new();
    let (completion_latch, completion_guard) = Latch::new();
    let completions = Arc::new(AtomicUsize::new(0));
    let parked = Arc::new(AtomicUsize::new(0));
    let completion_armed = Arc::new(AtomicBool::new(false));
    {
        let mut fp = table.large_table().fp.0.write();
        let parked = Arc::clone(&parked);
        fp.fp_promote_dirty_pending = FailPoint::from_fn(move || {
            if std::thread::current()
                .name()
                .is_some_and(|name| name.starts_with("pending-promotion-"))
            {
                let _: usize = parked.fetch_add(1, Ordering::SeqCst);
                park_latch.latch();
            }
        });
        let completions = Arc::clone(&completions);
        let completion_armed = Arc::clone(&completion_armed);
        fp.fp_flush_before_completion = FailPoint::from_fn(move || {
            if completion_armed.load(Ordering::Acquire) {
                let _: usize = completions.fetch_add(1, Ordering::SeqCst);
                completion_latch.latch();
            }
        });
    }

    // The held latch clamps the composed cut at version(2) with 1,000 pin
    // bytes; the live counter advances to 1,884 before the second request.
    cuts.set_applied(version(2));
    cuts.set_durable(version(2));
    cuts.add_bytes(1_000);
    let latch = cuts.pin_cut(version(2));
    cuts.add_bytes(500);

    // Seed the cell so promotion does not read its cadence on the Empty edge;
    // the latch-drop hook must only observe a default two-read frontier/stamp
    // query during the flush request.
    let value = Bytes::from_static(b"v");
    let seed_key = [0u8, 0, 0, 99];
    table
        .insert_published(
            &[PublishedMutation {
                keyspace: ks,
                key: &seed_key,
                kind: RecordKind::Put,
                position: position(2, 50),
                value: Some(&value),
            }],
            64,
        )
        .expect("seed the cell");

    // Six keys cross max_dirty_keys = 4. The grouped batch stages them as
    // pending entries; promoting the touched shard requests the flush.
    let keys: Vec<[u8; 4]> = (0..6u8).map(|slot| [0, 0, 0, slot]).collect();
    let mutations: Vec<PublishedMutation<'_>> = keys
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
    table.insert_published(&mutations, 6 * 64).expect("publish");
    table.advance_applied(version(3));
    assert_ne!(
        cuts.bytes(),
        1_000,
        "the live byte counter must differ from the pin bytes for the race to show",
    );
    let deadline = Instant::now() + DEADLINE;
    while parked.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the promotion thread must park at its failpoint before the manual promotion",
        );
        std::thread::yield_now();
    }

    // Promote through `TableInner` as the loader. Arm the pre-installed
    // completion hook so the flusher parks before completion and the
    // request-time pending stamp is observable, and drop the latch inside the
    // default two-read fallback.
    completion_armed.store(true, Ordering::Release);
    crate::distributed::hybrid::table::set_before_flushed_at_bytes_hook(move || drop(latch));
    let promoted = table
        .large_table()
        .promote_pending_shard(&*table, ks.as_usize(), 0);
    crate::distributed::hybrid::table::clear_before_flushed_at_bytes_hook();
    assert!(promoted.is_ok(), "promotion failed: {promoted:?}");

    let deadline = Instant::now() + DEADLINE;
    while completions.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the promote-triggered flush did not reach completion",
        );
        std::thread::yield_now();
    }
    let pending = table.large_table().pending_flush_for_test(context, &cell);
    assert_eq!(
        pending,
        Some((version(2), 1_000)),
        "promote_dirty_pending must stamp the latch's pin bytes in one read, not the live counter",
    );

    drop(completion_guard);
    let deadline = Instant::now() + DEADLINE;
    while table
        .large_table()
        .pending_flush_for_test(context, &cell)
        .is_some()
    {
        assert!(
            Instant::now() < deadline,
            "the promote-triggered flush did not clear its pending stamp",
        );
        std::thread::yield_now();
    }
    drop(park_guard);
}

#[test]
fn a_publication_wakes_the_promotion_thread_of_its_shard() {
    let (_dir, table, cuts, metrics) = open("hybrid-pending-promotion-wake", 2);
    // Park whichever promotion thread runs first, and count the arrivals.
    let (latch, guard) = Latch::new();
    let arrivals = Arc::new(AtomicUsize::new(0));
    table.large_table().fp.0.write().fp_promote_dirty_pending =
        FailPoint::latch_counting(latch, arrivals.clone());

    // Six keys in one cell cross `max_dirty_keys` (4). Every insert after the
    // crossing finds a flush in flight and skips its own flush request, so only
    // the event-driven job can complete the promotion.
    publish(&table, 2, 6);
    cuts.set_durable(version(3));

    let deadline = Instant::now() + DEADLINE;
    while arrivals.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the publication did not wake a promotion thread",
        );
        std::thread::yield_now();
    }

    // Release the parked job and let it check the threshold. The run itself is
    // observable in the native per-job timer.
    drop(guard);
    let deadline = Instant::now() + DEADLINE;
    while metrics.pending_promotion_job_time_mcs.get() == 0 {
        assert!(
            Instant::now() < deadline,
            "the promotion thread did not finish a job",
        );
        std::thread::yield_now();
    }
}
