//! `LargeTable::report_memory_stats` accounting and gauge publication.

use super::*;
use crate::container::LargeTableContainer;
use crate::flusher::IndexFlusher;
use crate::index::levels::{IndexLevels, IndexShard};
use crate::key_shape::{KeySpaceConfig, KeyType};
use crate::wal::test_position::CadenceLoader;
use crate::wal::tracker::SharedLastProcessed;
use std::collections::BTreeMap;

fn shape_with_config(bloom: Option<(f32, u32)>, mut config: KeySpaceConfig) -> KeyShape {
    if let Some((rate, count)) = bloom {
        config = config.with_bloom_filter(rate, count);
    }
    KeyShape::new_single_config(8, 1, KeyType::uniform(1), config)
}

fn shape(bloom: Option<(f32, u32)>) -> KeyShape {
    shape_with_config(bloom, KeySpaceConfig::new())
}

fn key(n: u64) -> Bytes {
    Bytes::from(n.to_be_bytes().to_vec())
}

fn loader() -> CadenceLoader<WalPosition> {
    CadenceLoader::<WalPosition>::new(|cut| cut.byte_position())
        .with_last_processed(LastProcessed::new(1_000))
}

fn table_with_writes_metrics(
    shape: &KeyShape,
    writes: &[(u64, u64)],
    metrics: Arc<Metrics>,
) -> (LargeTable, Arc<Metrics>) {
    table_with_writes_config_metrics(shape, writes, Config::small(), metrics)
}

fn table_with_writes_config_metrics(
    shape: &KeyShape,
    writes: &[(u64, u64)],
    config: Config,
    metrics: Arc<Metrics>,
) -> (LargeTable, Arc<Metrics>) {
    let loader = loader();
    let table = LargeTable::<WalPosition>::from_unloaded(
        shape,
        &LargeTableContainer::new_from_key_shape(shape, SnapshotEntryData::empty()),
        Arc::new(config),
        IndexFlusher::new_unstarted_for_test(),
        metrics.clone(),
        SharedLastProcessed::default(),
        &loader,
    );
    let context = table.ks_context(KeySpace::first());
    for &(n, offset) in writes {
        let k = key(n);
        table
            .insert(
                context,
                k.clone(),
                k,
                WalPosition::test_value(offset),
                &Bytes::from_static(b"v"),
                &loader,
            )
            .expect("the test loader cannot fail");
    }
    (table, metrics)
}

fn table_with_writes(shape: &KeyShape, writes: &[(u64, u64)]) -> (LargeTable, Arc<Metrics>) {
    table_with_writes_metrics(shape, writes, Metrics::new())
}

fn table_from_snapshot_levels(
    shape: &KeyShape,
    levels: IndexLevels,
    cut: LastProcessed,
) -> (LargeTable, Arc<Metrics>) {
    let loader = loader();
    let metrics = Metrics::new();
    let table = LargeTable::<WalPosition>::from_unloaded(
        shape,
        &LargeTableContainer::new_from_key_shape(
            shape,
            SnapshotEntryData::from_levels(levels, cut),
        ),
        Arc::new(Config::small()),
        IndexFlusher::new_unstarted_for_test(),
        metrics.clone(),
        SharedLastProcessed::default(),
        &loader,
    );
    (table, metrics)
}

fn data_map_bytes_for_entries(entries: u64, key_bytes: u64) -> u64 {
    key_bytes
        + entries
            * u64::try_from(
                std::mem::size_of::<Bytes>()
                    + std::mem::size_of::<
                        crate::index::versioned_overlay::Versions<
                            crate::index::index_table::TaggedWalPosition,
                        >,
                    >(),
            )
            .unwrap()
}

#[test]
fn memory_stats_counts_the_data_overlay_and_publishes_gauges() {
    let shape = shape(None);
    let (table, metrics) = table_with_writes(&shape, &[(1, 10), (2, 20), (3, 30)]);
    let stats = table.report_memory_stats();
    let key_bytes: u64 = 3 * 8;
    let map_bytes = data_map_bytes_for_entries(3, key_bytes);
    assert_eq!(stats.flat_bytes, 0, "no flat buffer exists after inserts");
    assert_eq!(stats.flat_entries, 0, "no flat entries exist after inserts");
    assert_eq!(stats.blob_bytes, 0, "no index blob was flushed");
    assert_eq!(stats.data_entries, 3, "three unique dirty keys");
    assert_eq!(stats.data_key_bytes, key_bytes, "three eight-byte keys");
    assert_eq!(
        stats.data_map_bytes, map_bytes,
        "overlay bytes are key bytes plus one inline entry per key: {map_bytes}"
    );
    assert_eq!(
        stats.resident_bytes, map_bytes,
        "resident bytes are the overlay before any flush: {map_bytes}"
    );
    assert_eq!(
        stats.loaded_cells, 1,
        "the single uniform cell is dirty-loaded: {}",
        stats.loaded_cells
    );
    assert_eq!(
        stats.dirty_cells, 1,
        "the single uniform cell is dirty: {}",
        stats.dirty_cells
    );
    assert_eq!(
        stats.loaded_bytes, map_bytes,
        "loaded bytes cover the cell: {} vs {map_bytes}",
        stats.loaded_bytes
    );
    assert_eq!(
        stats.dirty_bytes, map_bytes,
        "dirty bytes cover the cell: {} vs {map_bytes}",
        stats.dirty_bytes
    );
    assert_eq!(
        stats.empty_cells, 0,
        "the cell is no longer empty: {}",
        stats.empty_cells
    );
    assert_eq!(
        stats.unloaded_cells, 0,
        "the cell was never unloaded: {}",
        stats.unloaded_cells
    );
    assert_eq!(
        stats.bloom_bytes, 0,
        "the keyspace has no bloom filter: {}",
        stats.bloom_bytes
    );
    assert_eq!(
        stats.value_cache_bytes, 0,
        "the keyspace has no value cache: {}",
        stats.value_cache_bytes
    );
    assert_eq!(
        stats.state_counts,
        [0, 0, 0, 0, 1],
        "one dirty-loaded cell: {:?}",
        stats.state_counts
    );
    assert_eq!(
        stats.state_bytes,
        [0, 0, 0, 0, map_bytes],
        "dirty-loaded bytes equal the overlay: {:?}",
        stats.state_bytes
    );
    assert_eq!(
        metrics
            .memory_gauges()
            .data_map_entries
            .with_label_values(&["root"])
            .get(),
        3,
        "the data-map entry gauge carries the snapshot"
    );
    assert_eq!(
        metrics
            .memory_gauges()
            .index_resident_bytes
            .with_label_values(&["root"])
            .get(),
        i64::try_from(map_bytes).unwrap(),
        "the resident-bytes gauge carries the snapshot"
    );
    assert_eq!(
        metrics
            .memory_gauges()
            .entry_state_bytes
            .with_label_values(&["root", "dirty_loaded"])
            .get(),
        i64::try_from(map_bytes).unwrap(),
        "the disjoint state-byte gauge carries the dirty-loaded cell"
    );
}

#[test]
fn memory_stats_counts_unloaded_sharded_blobs() {
    let shape = shape(None);
    let shards = BTreeMap::from([
        (
            vec![0_u8],
            IndexShard::new(WalPosition::new(11, 108), vec![7_u8]),
        ),
        (
            vec![8_u8],
            IndexShard::new(WalPosition::new(12, 208), vec![9_u8]),
        ),
    ]);
    // L0 frame 58 (50 payload bytes) plus two shard frames 108 and 208
    // (100 and 200 payload bytes).
    let levels = IndexLevels::sharded_with_l0(WalPosition::new(10, 58), shards);
    let (table, metrics) = table_from_snapshot_levels(&shape, levels, LastProcessed::new(0));
    let stats = table.report_memory_stats();
    assert_eq!(
        stats.blob_bytes, 350,
        "blob bytes sum L0 and every shard payload: {}",
        stats.blob_bytes
    );
    assert_eq!(
        stats.unloaded_cells, 1,
        "a restored blob-only cell is unloaded: {}",
        stats.unloaded_cells
    );
    assert_eq!(
        stats.loaded_clean_cells, 0,
        "an unloaded cell is not loaded: {}",
        stats.loaded_clean_cells
    );
    assert_eq!(
        stats.flat_bytes, 0,
        "an unloaded cell has no flat buffer: {}",
        stats.flat_bytes
    );
    assert_eq!(
        stats.state_counts,
        [0, 1, 0, 0, 0],
        "the restored cell is unloaded: {:?}",
        stats.state_counts
    );
    assert_eq!(
        stats.state_bytes,
        [0, 0, 0, 0, 0],
        "unloaded cells hold no resident bytes: {:?}",
        stats.state_bytes
    );
    assert_eq!(
        metrics
            .memory_gauges()
            .index_blob_bytes
            .with_label_values(&["root"])
            .get(),
        350,
        "the blob gauge includes L0 and all shard blobs"
    );
    assert_eq!(
        metrics
            .entry_state
            .with_label_values(&["root", "unloaded"])
            .get(),
        1,
        "the unloaded state gauge carries the cell"
    );
}

#[test]
fn memory_stats_counts_clean_loaded_cell_from_l0() {
    let shape = shape(None);
    let levels = IndexLevels::single(WalPosition::new(1, 58));
    let (table, _) = table_from_snapshot_levels(&shape, levels, LastProcessed::new(0));
    let context = table.ks_context(KeySpace::first());
    let cell = context.ks_config.cell_id(&key(1));
    table.with_entry_for_test(context, &cell, |entry| {
        entry
            .maybe_load(&loader())
            .expect("the test loader cannot fail");
    });
    let stats = table.report_memory_stats();
    assert_eq!(
        stats.loaded_clean_cells, 1,
        "maybe_load turns the unloaded cell into a clean loaded cell: {}",
        stats.loaded_clean_cells
    );
    assert_eq!(
        stats.dirty_cells, 0,
        "a clean loaded cell is not dirty: {}",
        stats.dirty_cells
    );
    assert_eq!(
        stats.blob_bytes, 50,
        "the loaded cell still reports its L0 blob payload: {}",
        stats.blob_bytes
    );
    assert_eq!(
        stats.flat_bytes, 0,
        "the empty L0 table has no flat buffer: {}",
        stats.flat_bytes
    );
    assert_eq!(
        stats.state_counts,
        [0, 0, 1, 0, 0],
        "the cell is loaded clean: {:?}",
        stats.state_counts
    );
}

#[test]
fn memory_stats_counts_dirty_unloaded_overlay_and_blob() {
    let shape = shape(None);
    let levels = IndexLevels::single(WalPosition::new(1, 108));
    let (table, _) = table_from_snapshot_levels(&shape, levels, LastProcessed::new(0));
    let context = table.ks_context(KeySpace::first());
    let k = key(7);
    table
        .insert(
            context,
            k.clone(),
            k,
            WalPosition::test_value(10),
            &Bytes::from_static(b"v"),
            &loader(),
        )
        .expect("the test loader cannot fail");
    let stats = table.report_memory_stats();
    let map_bytes = data_map_bytes_for_entries(1, 8);
    assert_eq!(
        stats.blob_bytes, 100,
        "the existing L0 blob payload remains accounted: {}",
        stats.blob_bytes
    );
    assert_eq!(
        stats.data_entries, 1,
        "the unflushed write sits in the overlay: {}",
        stats.data_entries
    );
    assert_eq!(
        stats.data_map_bytes, map_bytes,
        "the overlay bytes cover the dirty key: {} vs {map_bytes}",
        stats.data_map_bytes
    );
    assert_eq!(
        stats.dirty_unloaded_cells, 1,
        "writing to an unloaded cell makes it dirty-unloaded: {}",
        stats.dirty_unloaded_cells
    );
    assert_eq!(
        stats.loaded_cells, 0,
        "dirty-unloaded is not counted as loaded: {}",
        stats.loaded_cells
    );
    assert_eq!(
        stats.dirty_bytes, map_bytes,
        "dirty bytes cover the overlay: {} vs {map_bytes}",
        stats.dirty_bytes
    );
    assert_eq!(
        stats.state_counts,
        [0, 0, 0, 1, 0],
        "the cell is dirty-unloaded: {:?}",
        stats.state_counts
    );
    assert_eq!(
        stats.state_bytes,
        [0, 0, 0, map_bytes, 0],
        "dirty-unloaded bytes are its overlay: {:?}",
        stats.state_bytes
    );
}

#[test]
fn memory_stats_counts_flat_buffer_and_visits_aggregate() {
    let shape = shape(None);
    let (table, metrics) = table_with_writes(&shape, &[(1, 10), (2, 20), (3, 30)]);
    let context = table.ks_context(KeySpace::first());
    let cell = context.ks_config.cell_id(&key(1));
    table.with_entry_for_test(context, &cell, |entry| {
        entry
            .data
            .make_mut()
            .promote_to_flat_force(LastProcessed::new(1_000));
    });
    let stats = table.report_memory_stats();
    assert_eq!(
        stats.flat_entries, 3,
        "promotion moves all three processed keys to flat: {}",
        stats.flat_entries
    );
    assert!(
        stats.flat_bytes > 0,
        "the flat buffer must have bytes: {}",
        stats.flat_bytes
    );
    assert_eq!(
        stats.data_entries, 0,
        "the overlay is empty after promotion: {}",
        stats.data_entries
    );
    assert_eq!(
        stats.data_map_bytes, 0,
        "the empty overlay has no map bytes: {}",
        stats.data_map_bytes
    );
    assert_eq!(
        stats.resident_bytes, stats.flat_bytes,
        "resident bytes equal the flat buffer after promotion: {} vs {}",
        stats.resident_bytes, stats.flat_bytes
    );
    assert_eq!(
        stats.state_bytes,
        [0, 0, 0, 0, stats.flat_bytes],
        "the dirty-loaded cell's bytes are its flat buffer: {:?}",
        stats.state_bytes
    );
    assert_eq!(
        metrics
            .memory_gauges()
            .index_flat_bytes
            .with_label_values(&["root"])
            .get(),
        i64::try_from(stats.flat_bytes).unwrap(),
        "the flat-bytes gauge carries the promoted buffer"
    );
    #[cfg(feature = "experimental-distributed")]
    {
        let mut visited = BTreeMap::new();
        stats.visit(&mut |name, value| {
            visited.insert(name, value);
        });
        assert_eq!(
            visited.get("index_flat_bytes"),
            Some(&stats.flat_bytes),
            "visit exports index_flat_bytes: {visited:?}"
        );
        assert_eq!(
            visited.get("entry_state_loaded"),
            Some(&0),
            "visit exports the disjoint loaded count: {visited:?}"
        );
        assert_eq!(
            visited.get("entry_state_dirty_loaded"),
            Some(&1),
            "visit exports the disjoint dirty-loaded count: {visited:?}"
        );
        assert_eq!(
            visited.get("entry_state_bytes_dirty_loaded"),
            Some(&stats.flat_bytes),
            "visit exports the disjoint dirty-loaded bytes: {visited:?}"
        );
        assert_eq!(
            visited.get("value_cache_bytes"),
            Some(&0),
            "visit exports value_cache_bytes: {visited:?}"
        );
    }
}

#[test]
fn memory_stats_counts_bloom_words_per_cell_independently() {
    let shape = shape(Some((0.01, 128)));
    let filter = BloomFilter::with_false_pos(0.01).expected_items(128);
    let words = filter.as_slice().len();
    assert_eq!(
        words, 20,
        "fastbloom allocates 20 u64 words for 0.01/128: {words}"
    );
    let expected_bytes = u64::try_from(words * 8).unwrap();
    let (table, _) = table_with_writes(&shape, &[]);
    let stats = table.report_memory_stats();
    assert_eq!(
        stats.empty_cells, 1,
        "the single cell is empty: {}",
        stats.empty_cells
    );
    assert_eq!(
        stats.bloom_bytes, expected_bytes,
        "a cell's bloom filter is its allocated u64 words: {} vs {expected_bytes}",
        stats.bloom_bytes
    );
}

#[test]
fn memory_stats_reads_value_cache_bytes_with_metrics_disabled() {
    let shape = shape_with_config(None, KeySpaceConfig::new().with_value_cache_size(2));
    let metrics = Metrics::new_in_enabled(&prometheus::Registry::new(), false);
    assert!(
        !metrics.memory_stats_enabled(),
        "a disabled Metrics must report disabled memory stats"
    );
    let (table, metrics) = table_with_writes_metrics(&shape, &[(1, 10), (2, 20), (3, 30)], metrics);
    let expected = 2 * (8 + 8 + 1);
    let stats = table.report_memory_stats();
    assert_eq!(
        stats.value_cache_bytes, expected,
        "the two cached entries carry their key, full key and value bytes: {} vs {expected}",
        stats.value_cache_bytes
    );
    assert_eq!(
        metrics.value_cache_size.with_label_values(&["root"]).get(),
        0,
        "the disabled gauge itself stays zero"
    );
    assert!(
        table.report_memory_stats_if_due().is_none(),
        "disabled metrics must skip the periodic memory walk"
    );

    let context = table.ks_context(KeySpace::first());
    let cell = context.ks_config.cell_id(&key(1));
    table.with_entry_for_test(context, &cell, |entry| entry.clear());
    let cleared = table.report_memory_stats();
    assert_eq!(
        cleared.value_cache_bytes, 0,
        "clearing the cell drops its cached bytes: {}",
        cleared.value_cache_bytes
    );
}

#[test]
fn memory_stats_enabled_reports_and_gates_the_walk() {
    let shape = shape(None);
    let mut config = Config::small();
    config.memory_gauge_interval_secs = 30;
    let (table, _) = table_with_writes_config_metrics(&shape, &[(1, 10)], config, Metrics::new());
    let snapshot = table
        .report_memory_stats_if_due()
        .expect("enabled metrics must run the memory walk");
    assert_eq!(
        snapshot.stats.data_entries, 1,
        "the enabled walk reports the dirty key: {}",
        snapshot.stats.data_entries
    );
}

#[test]
fn memory_stats_walk_runs_once_per_interval_and_returns_cached_values() {
    let shape = shape(None);
    let mut config = Config::small();
    config.memory_gauge_interval_secs = 30;
    let (table, metrics) =
        table_with_writes_config_metrics(&shape, &[(1, 10), (2, 20)], config, Metrics::new());
    let first = table
        .report_memory_stats_if_due()
        .expect("the first due call walks");
    assert_eq!(
        table.memory_stats_walk_count(),
        1,
        "the first due call walks once"
    );
    for _ in 0..5 {
        let cached = table
            .report_memory_stats_if_due()
            .expect("a call inside the interval returns the cached snapshot");
        assert_eq!(
            cached, first,
            "a call inside the interval returns the cached snapshot"
        );
    }
    assert_eq!(
        table.memory_stats_walk_count(),
        1,
        "calls inside the interval do not walk again"
    );

    let context = table.ks_context(KeySpace::first());
    let k = key(3);
    table
        .insert(
            context,
            k.clone(),
            k,
            WalPosition::test_value(30),
            &Bytes::from_static(b"v"),
            &loader(),
        )
        .expect("the test loader cannot fail");
    assert_eq!(
        table
            .report_memory_stats_if_due()
            .expect("a call inside the interval returns the cached snapshot"),
        first,
        "a mutation inside the interval does not refresh the cached snapshot"
    );
    assert_eq!(
        table.memory_stats_walk_count(),
        1,
        "a mutation inside the interval does not walk"
    );

    table.mark_memory_stats_due_for_test();
    let fresh = table
        .report_memory_stats_if_due()
        .expect("an expired interval walks again");
    assert_eq!(
        table.memory_stats_walk_count(),
        2,
        "the expired interval walks a second time"
    );
    assert_eq!(
        fresh.stats.data_entries, 3,
        "the fresh walk sees the inserted key: {}",
        fresh.stats.data_entries
    );
    assert_ne!(fresh, first, "the fresh snapshot reflects the mutation");
    assert_eq!(
        metrics
            .memory_gauges()
            .data_map_entries
            .with_label_values(&["root"])
            .get(),
        3,
        "the gauge carries the fresh walk"
    );
}

#[test]
fn zero_memory_gauge_interval_disables_the_walk_without_disabling_metrics() {
    let shape = shape(None);
    let mut config = Config::small();
    config.memory_gauge_interval_secs = 0;
    let (table, metrics) =
        table_with_writes_config_metrics(&shape, &[(1, 10)], config, Metrics::new());
    assert!(
        metrics.memory_stats_enabled(),
        "the general metrics handles stay enabled"
    );
    assert!(
        !table.memory_stats_enabled(),
        "a zero interval disables the memory reporter"
    );
    assert!(
        table.report_memory_stats_if_due().is_none(),
        "a disabled memory reporter returns no snapshot"
    );
    assert_eq!(
        table.memory_stats_walk_count(),
        0,
        "a disabled memory reporter never walks"
    );
    assert_eq!(
        metrics
            .memory_gauges()
            .index_resident_bytes
            .with_label_values(&["root"])
            .get(),
        0,
        "a disabled memory reporter leaves the gauge untouched"
    );
}
