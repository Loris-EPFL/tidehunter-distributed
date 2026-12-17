//! `LargeTable::report_memory_stats` accounting and gauge publication.

use super::*;
use crate::container::LargeTableContainer;
use crate::flusher::IndexFlusher;
use crate::key_shape::KeySpaceConfig;
use crate::wal::test_position::CadenceLoader;
use crate::wal::tracker::SharedLastProcessed;

fn shape(bloom: Option<(f32, u32)>) -> KeyShape {
    let config = bloom.map_or_else(KeySpaceConfig::new, |(rate, count)| {
        KeySpaceConfig::new().with_bloom_filter(rate, count)
    });
    KeyShape::new_single_config(8, 1, KeyType::uniform(1), config)
}

fn key(n: u64) -> Bytes {
    Bytes::from(n.to_be_bytes().to_vec())
}

fn table_with_writes(shape: &KeyShape, writes: &[(u64, u64)]) -> (LargeTable, Arc<Metrics>) {
    let loader = CadenceLoader::<WalPosition>::new(|cut| cut.byte_position())
        .with_last_processed(LastProcessed::new(1_000));
    let metrics = Metrics::new();
    let table = LargeTable::<WalPosition>::from_unloaded(
        shape,
        &LargeTableContainer::new_from_key_shape(shape, SnapshotEntryData::empty()),
        Arc::new(Config::small()),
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

#[test]
fn memory_stats_counts_the_data_overlay_and_publishes_gauges() {
    let shape = shape(None);
    let (table, metrics) = table_with_writes(&shape, &[(1, 10), (2, 20), (3, 30)]);
    let stats = table.report_memory_stats();
    let key_bytes: u64 = 3 * 8;
    let map_bytes = key_bytes
        + 3 * u64::try_from(
            std::mem::size_of::<Bytes>()
                + std::mem::size_of::<
                    crate::index::versioned_overlay::Versions<
                        crate::index::index_table::TaggedWalPosition,
                    >,
                >(),
        )
        .unwrap();
    assert_eq!(stats.flat_bytes, 0, "no flat buffer exists after inserts");
    assert_eq!(stats.flat_entries, 0, "no flat entries exist after inserts");
    assert_eq!(stats.blob_bytes, 0, "no index blob was flushed");
    assert_eq!(stats.data_entries, 3, "three unique dirty keys");
    assert_eq!(stats.data_key_bytes, key_bytes, "three eight-byte keys");
    assert_eq!(
        stats.data_map_bytes, map_bytes,
        "overlay bytes are key bytes plus one inline entry per key"
    );
    assert_eq!(
        stats.resident_bytes, map_bytes,
        "resident bytes are the overlay before any flush"
    );
    assert_eq!(
        stats.loaded_cells, 1,
        "the single uniform cell is dirty-loaded"
    );
    assert_eq!(stats.dirty_cells, 1, "the single uniform cell is dirty");
    assert_eq!(stats.loaded_bytes, map_bytes, "loaded bytes cover the cell");
    assert_eq!(stats.dirty_bytes, map_bytes, "dirty bytes cover the cell");
    assert_eq!(stats.empty_cells, 0, "the cell is no longer empty");
    assert_eq!(stats.unloaded_cells, 0, "the cell was never unloaded");
    assert_eq!(stats.bloom_bytes, 0, "the keyspace has no bloom filter");
    assert_eq!(
        stats.value_cache_bytes, 0,
        "the keyspace has no value cache"
    );
    assert_eq!(
        metrics.data_map_entries.with_label_values(&["root"]).get(),
        3,
        "the data-map entry gauge carries the snapshot"
    );
    assert_eq!(
        metrics
            .index_resident_bytes
            .with_label_values(&["root"])
            .get(),
        i64::try_from(map_bytes).unwrap(),
        "the resident-bytes gauge carries the snapshot"
    );
}

#[test]
fn memory_stats_counts_bloom_words_per_cell() {
    let shape = shape(Some((0.01, 128)));
    let expected = BloomFilter::with_false_pos(0.01)
        .expected_items(128)
        .num_bits();
    let expected_bytes = u64::try_from(expected.div_ceil(64) * 8).unwrap();
    let (table, _) = table_with_writes(&shape, &[]);
    let stats = table.report_memory_stats();
    assert_eq!(stats.empty_cells, 1, "the single cell is empty");
    assert_eq!(
        stats.bloom_bytes, expected_bytes,
        "a cell's bloom filter is its bit-vector words, allocated eagerly"
    );
}
