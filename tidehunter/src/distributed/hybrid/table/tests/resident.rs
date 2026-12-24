//! Resident index memory stays bounded by the snapshot unload threshold.

use super::{Fixture, version};
use crate::config::Config;
use crate::db::Db;
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::table::{HybridTable, PublishedMutation};
use crate::distributed::types::{PhysicalValueAddress, RecordDescriptor};
use crate::failpoints::FailPoint;
use crate::key_shape::{KeyShape, KeySpaceConfig, KeyType};
use crate::large_table::{LargeTable, Loader};
use crate::metrics::Metrics;
use crate::wal::position::IndexPosition;
use minibytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

/// A flush cut clamped by a held latch is stamped with the value-byte position
/// captured at the latch pin, not with the live counter read later. A snapshot
/// pass pins its head for the whole pass; stamping the live counter would make
/// every cell it flushes look freshly flushed even when its flush cut did not
/// advance, keeping the cell resident for an extra full unload window.
#[test]
fn a_latched_cut_stamps_the_value_bytes_captured_at_the_pin() {
    let fixture = Fixture::new("hybrid-resident-pinned-bytes");
    let slots = &fixture.cuts;
    let loader = fixture.table.loader();

    slots.set_applied(version(7));
    slots.add_bytes(1_000);
    let latch = slots.pin_cut(version(7));
    slots.add_bytes(500);
    assert_eq!(
        loader.flushed_at_bytes(version(7)),
        1_000,
        "a cut clamped by a held latch must carry its pin-time byte position",
    );
    assert_eq!(
        loader.last_processed_with_bytes(),
        (version(7), 1_000),
        "the composed frontier and its pin bytes are one consistent snapshot",
    );

    drop(latch);
    assert_eq!(
        loader.flushed_at_bytes(version(7)),
        1_500,
        "with no latch holding the cut, the live byte counter is used",
    );
    assert_eq!(
        loader.last_processed_with_bytes(),
        (version(7), 1_500),
        "without a latch the composed frontier carries the live counter",
    );
}

fn key_for(cell: usize, cells: usize, slot: u32) -> [u8; 32] {
    let per_cell = (u64::from(u32::MAX) + 1) / cells as u64;
    let prefix = (cell as u64 * per_cell + u64::from(slot)) as u32;
    let mut key = [0x5au8; 32];
    key[..4].copy_from_slice(&prefix.to_be_bytes());
    key[4..12].copy_from_slice(&u64::from(slot).to_be_bytes());
    key
}

fn position_for(sequence: u64, slot: u32) -> VersionPosition {
    VersionPosition::member(
        version(sequence),
        0,
        PhysicalValueAddress {
            partition: 0,
            segment_generation: 1,
            offset: sequence * 4096,
            len: 512,
        },
        slot,
        RecordDescriptor {
            operation_index: slot,
            offset: 8 + slot * 16,
            len: 16,
            keyspace: 0,
            kind: RecordKind::Put,
            key_len: 32,
            value_offset: 12,
            value_len: 2,
        },
    )
    .expect("valid test position")
}

/// Publish `cells * keys_per_cell` keys in ascending cell bursts, with
/// snapshots triggered by the configured value-byte cadence. The reservoir of dirty keys must stay bounded well
/// below the total written, and forced unloads must actually move cells to
/// `Unloaded`.
#[test]
fn resident_index_keys_and_bytes_stay_bounded_above_the_unload_threshold() {
    let cells = 8usize;
    let keys_per_cell = 2_000u32;
    let total_keys = cells * keys_per_cell as usize;
    let shape = Arc::new(KeyShape::new_single_config(
        32,
        cells,
        KeyType::uniform(1),
        KeySpaceConfig::new()
            .with_max_dirty_keys(64)
            .with_value_cache_size(0),
    ));
    let config = HybridIndexConfig {
        frag_size: 4 * 1024 * 1024,
        wal_file_size: 64 * 1024 * 1024,
        max_dirty_keys: 64,
        unload_jitter_pct: 0,
        snapshot_written_bytes: 256 * 1024,
        snapshot_unload_threshold: 192 * 1024,
        num_flusher_threads: 1,
        num_pending_promotion_threads: 1,
        ..HybridIndexConfig::default()
    };
    let dir = tempdir::TempDir::new("hybrid-resident-bounded").expect("scratch directory");
    let cuts = CutSources::new(1);
    let metrics = Metrics::new();
    let table = HybridTable::open(
        dir.path(),
        Arc::clone(&shape),
        &config,
        cuts.clone(),
        Arc::clone(&metrics),
        &[0],
    )
    .expect("open table");
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let ks_name = shape.iter_ks().next().expect("one keyspace").name();
    let batch_keys = 32u32;
    let value_per_key = 300u64;
    let value = Bytes::from(vec![7u8; 250]);

    let mut sequence = 0u64;
    let mut snapshots = 0u64;
    let mut max_dirty = 0i64;
    let mut max_loaded_bytes = 0i64;
    let mut stored_bytes = 0u64;
    // Bound: the unload window (192 KiB / 300 B = 640 keys), the active burst
    // tail, and a snapshot interval of slack. Four thousand of sixteen
    // thousand keys is generous
    // while still ruling out growth with the total written.
    let bound_keys = 4_096i64;

    for cell in 0..cells {
        let mut slot = 0u32;
        while slot < keys_per_cell {
            let take = batch_keys.min(keys_per_cell - slot);
            let keys: Vec<[u8; 32]> = (0..take)
                .map(|offset| key_for(cell, cells, slot + offset))
                .collect();
            let positions: Vec<VersionPosition> = (0..take)
                .map(|offset| position_for(sequence + 1, offset))
                .collect();
            let mutations: Vec<PublishedMutation<'_>> = keys
                .iter()
                .zip(&positions)
                .map(|(key, position)| PublishedMutation {
                    keyspace,
                    key,
                    kind: RecordKind::Put,
                    position: *position,
                    value: Some(&value),
                })
                .collect();
            table
                .insert_published(&mutations, u64::from(take) * value_per_key)
                .expect("publish");
            sequence += 1;
            table.advance_applied(version(sequence));
            slot += take;

            let dirty = metrics.dirty_keys.with_label_values(&[ks_name]).get();
            let loaded = metrics.loaded_key_bytes.with_label_values(&[ks_name]).get();
            max_dirty = max_dirty.max(dirty);
            max_loaded_bytes = max_loaded_bytes.max(loaded);

            let current = table.value_bytes();
            if current.saturating_sub(stored_bytes) > config.snapshot_written_bytes {
                let pass_start = current;
                let pass = table.snapshot().expect("cadence snapshot");
                snapshots += 1;
                if pass.stored {
                    stored_bytes = pass_start;
                }
            }
        }
    }

    let dirty = metrics.dirty_keys.with_label_values(&[ks_name]).get();
    let loaded = metrics.loaded_key_bytes.with_label_values(&[ks_name]).get();
    let flushes = metrics.flush_count.with_label_values(&[ks_name]).get();
    let forced = metrics
        .snapshot_force_unload
        .with_label_values(&[ks_name])
        .get();
    table.large_table().report_entries_state();
    let unloaded = metrics
        .entry_state
        .with_label_values(&[ks_name, "unloaded"])
        .get();

    assert!(
        max_dirty <= bound_keys,
        "dirty keys grew with the {total_keys} keys written: max={max_dirty} bound={bound_keys} final={dirty}",
    );
    assert!(
        dirty <= bound_keys,
        "final dirty keys {dirty} exceeded bound {bound_keys} after {total_keys} keys",
    );
    assert!(
        max_loaded_bytes <= bound_keys * 32,
        "resident index key bytes grew with the workload: max={max_loaded_bytes} bound={} final={loaded}",
        bound_keys * 32,
    );
    assert!(snapshots > 0, "the cadence snapshot never fired");
    assert!(flushes > 0, "max_dirty_keys never triggered a flush");
    assert!(
        forced > 0,
        "the snapshot never force-flushed a stale dirty cell",
    );
    assert!(
        unloaded > 0,
        "no cell reached Unloaded after {snapshots} snapshots and {flushes} flushes",
    );
}

const PASS_CELLS: usize = 4;
const PASS_DIRTY_LIMIT: usize = 64;
/// Keys written before the pass starts and while it is held open.
const BEFORE_PASS: u32 = 128;
const DURING_PASS: u32 = 4_096;

fn pass_shape() -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single_config(
        32,
        PASS_CELLS,
        KeyType::uniform(1),
        KeySpaceConfig::new()
            .with_max_dirty_keys(PASS_DIRTY_LIMIT)
            .with_value_cache_size(0),
    ))
}

/// Key `index`, the cells taken in turn.
fn pass_key(index: u32) -> [u8; 32] {
    let cell = index as usize % PASS_CELLS;
    key_for(cell, PASS_CELLS, index / PASS_CELLS as u32)
}

#[derive(Debug)]
struct PassCost {
    /// Keys in the dirty overlay after the last write.
    overlay: i64,
    /// Flushes requested by the writes made while the pass was (or was not) held.
    flushes: u64,
    /// Index bytes those flushes wrote.
    index_bytes: u64,
    /// The overlay after the pass finished, with no further write.
    overlay_after_pass: i64,
    /// The overlay after one more write to every cell.
    overlay_after_touch: i64,
}

/// Writes `BEFORE_PASS` keys, then `DURING_PASS` keys while `pass` is parked in
/// its snapshot walk (`hold`) or not running at all. Every write is followed by
/// a flusher barrier, so the counts do not depend on the flusher's speed.
fn pass_cost<P: IndexPosition>(
    large_table: &LargeTable<P>,
    metrics: &Metrics,
    ks_name: &str,
    write: impl Fn(u32),
    pass: impl FnOnce() + Send,
    hold: bool,
) -> PassCost {
    let overlay = || metrics.dirty_keys.with_label_values(&[ks_name]).get();
    let flushes = || metrics.flush_count.with_label_values(&[ks_name]).get();
    let index_bytes = || metrics.l0_bytes_written.with_label_values(&[ks_name]).get();
    let write = |index| {
        write(index);
        large_table.flusher.barrier();
    };
    (0..BEFORE_PASS).for_each(&write);

    let arrivals = Arc::new(AtomicUsize::new(0));
    let mut measured = std::thread::scope(|scope| {
        // Owned by the closure: a failed assertion drops the sender before the
        // scope joins, which releases the parked pass.
        let (release, parked) = mpsc::channel::<()>();
        let running = hold.then(|| {
            let parked = parking_lot::Mutex::new(parked);
            let counted = Arc::clone(&arrivals);
            large_table.fp.0.write().fp_snapshot_after_row = FailPoint::from_fn(move || {
                counted.fetch_add(1, Ordering::SeqCst);
                // Returns at once after the sender is gone.
                let _ = parked.lock().recv_timeout(Duration::from_secs(120));
            });
            let running = scope.spawn(pass);
            let deadline = Instant::now() + Duration::from_secs(60);
            while arrivals.load(Ordering::SeqCst) == 0 {
                assert!(Instant::now() < deadline, "the pass did not park");
                std::thread::sleep(Duration::from_millis(1));
            }
            running
        });
        let (flushes_before, bytes_before) = (flushes(), index_bytes());
        (BEFORE_PASS..BEFORE_PASS + DURING_PASS).for_each(&write);
        let measured = PassCost {
            overlay: overlay(),
            flushes: flushes() - flushes_before,
            index_bytes: index_bytes() - bytes_before,
            overlay_after_pass: 0,
            overlay_after_touch: 0,
        };
        drop(release);
        if let Some(running) = running {
            running.join().expect("snapshot pass");
        }
        measured
    });
    large_table.flusher.barrier();
    measured.overlay_after_pass = overlay();
    let end = BEFORE_PASS + DURING_PASS;
    (end..end + PASS_CELLS as u32).for_each(&write);
    measured.overlay_after_touch = overlay();
    measured
}

fn hybrid_pass_cost(hold: bool) -> PassCost {
    let shape = pass_shape();
    let config = HybridIndexConfig {
        unload_jitter_pct: 0,
        num_flusher_threads: 1,
        ..HybridIndexConfig::default()
    };
    let dir = tempdir::TempDir::new("hybrid-pass-retention").expect("scratch directory");
    let metrics = Metrics::new();
    let table = HybridTable::open(
        dir.path(),
        Arc::clone(&shape),
        &config,
        CutSources::new(1),
        Arc::clone(&metrics),
        &[0],
    )
    .expect("open table");
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let ks_name = shape.iter_ks().next().expect("one keyspace").name();
    let value = Bytes::from(vec![7u8; 250]);
    let write = |index: u32| {
        let key = pass_key(index);
        let sequence = u64::from(index) + 1;
        table
            .insert_published(
                &[PublishedMutation {
                    keyspace,
                    key: &key,
                    kind: RecordKind::Put,
                    position: position_for(sequence, 0),
                    value: Some(&value),
                }],
                300,
            )
            .expect("publish");
        table.advance_applied(version(sequence));
    };
    let pass = || {
        table.snapshot().expect("snapshot");
    };
    pass_cost(table.large_table(), &metrics, ks_name, write, pass, hold)
}

fn native_pass_cost(hold: bool) -> PassCost {
    let shape = pass_shape();
    let mut config = Config::small();
    config.unload_jitter_pct = 0;
    config.num_flusher_threads = 1;
    let dir = tempdir::TempDir::new("native-pass-retention").expect("scratch directory");
    let metrics = Metrics::new();
    let db = Db::open(
        dir.path(),
        shape.as_ref().clone(),
        Arc::new(config),
        Arc::clone(&metrics),
    )
    .expect("open database");
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let ks_name = shape.iter_ks().next().expect("one keyspace").name();
    let write = |index: u32| {
        db.insert(keyspace, pass_key(index).to_vec(), vec![7u8; 250])
            .expect("insert");
    };
    let pass = || {
        db.rebuild_control_region().expect("snapshot");
    };
    pass_cost(&db.large_table, &metrics, ks_name, write, pass, hold)
}

/// A running snapshot pass pins the hybrid flush cut at its head, so a flush
/// keeps every write above the head in the dirty overlay: the overlay holds
/// everything written during the pass and every write past the dirty limit
/// requests another flush that cannot shrink it. Native flushes read the live
/// frontier and stay bounded under the same held pass. Without a further write
/// the hybrid cells keep those keys after the pass has finished.
#[test]
fn a_held_snapshot_pass_keeps_the_writes_made_during_it_in_the_overlay() {
    let bound = (PASS_CELLS * (PASS_DIRTY_LIMIT + 1)) as i64;
    let hybrid_free = hybrid_pass_cost(false);
    let hybrid_held = hybrid_pass_cost(true);
    let native_free = native_pass_cost(false);
    let native_held = native_pass_cost(true);
    eprintln!("hybrid, no pass:   {hybrid_free:?}");
    eprintln!("hybrid, held pass: {hybrid_held:?}");
    eprintln!("native, no pass:   {native_free:?}");
    eprintln!("native, held pass: {native_held:?}");

    assert!(hybrid_free.overlay <= bound, "{hybrid_free:?}");
    assert!(native_free.overlay <= bound, "{native_free:?}");
    assert!(native_held.overlay <= bound, "{native_held:?}");
    assert!(
        hybrid_held.overlay >= i64::from(DURING_PASS),
        "{hybrid_held:?}"
    );
    assert!(
        hybrid_held.flushes >= u64::from(DURING_PASS) - bound as u64,
        "{hybrid_held:?}"
    );
    // Each of them rewrites the cell's L0 blob.
    assert!(
        hybrid_held.index_bytes > 4 * hybrid_free.index_bytes,
        "{hybrid_held:?} {hybrid_free:?}"
    );
    assert_eq!(hybrid_held.overlay_after_pass, hybrid_held.overlay);
    assert!(hybrid_held.overlay_after_touch <= bound, "{hybrid_held:?}");
}
