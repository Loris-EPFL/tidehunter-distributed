//! Resident index memory stays bounded by the snapshot unload threshold.

use super::{Fixture, version};
use crate::distributed::codec::RecordKind;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::table::{HybridTable, PublishedMutation};
use crate::distributed::types::{MemberChecksum, PhysicalValueAddress, RecordDescriptor};
use crate::key_shape::{KeyShape, KeySpaceConfig, KeyType};
use crate::large_table::Loader;
use crate::metrics::Metrics;
use minibytes::Bytes;
use std::sync::Arc;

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
    slots.set_durable(version(7));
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
            checksum: MemberChecksum(0),
        },
        crc32fast::hash(b"value"),
    )
    .expect("valid test position")
}

/// Publish `cells * keys_per_cell` keys in ascending cell bursts, with the
/// durable cut lagging publication and snapshots triggered by the configured
/// value-byte cadence. The reservoir of dirty keys must stay bounded well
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
    let cuts = CutSources::new(1, DurabilityTier::Native);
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
    let durable_lag_batches = 20u64;
    let value = Bytes::from(vec![7u8; 250]);

    let mut sequence = 0u64;
    let mut snapshots = 0u64;
    let mut max_dirty = 0i64;
    let mut max_loaded_bytes = 0i64;
    let mut stored_bytes = 0u64;
    // Bound: the unload window (192 KiB / 300 B = 640 keys) plus the durable
    // cut lag (20 batches = 640 keys), the active burst tail, and a snapshot
    // interval of slack. Four thousand of sixteen thousand keys is generous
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
            if let Some(durable) = sequence.checked_sub(durable_lag_batches)
                && durable > 0
            {
                cuts.set_durable(version(durable));
            }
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
