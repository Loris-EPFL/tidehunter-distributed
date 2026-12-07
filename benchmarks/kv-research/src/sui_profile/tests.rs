//! The profile pins the former engine defaults, field by field.

use super::sui_profile;
use std::time::Duration;
use tidehunter::RelocationStrategy;
use tidehunter::distributed::remote_db::HybridIndexConfig;

/// The former `HybridIndexConfig::default()` rows, copied verbatim from the
/// engine before its defaults became the neutral native rows. Each field is
/// compared separately so a drift names the row that moved.
#[test]
fn sui_profile_pins_the_former_engine_default_rows() {
    let profile = sui_profile();
    let former = HybridIndexConfig {
        frag_size: 1024 * 1024 * 1024,
        max_maps: 8,
        max_index_maps: Some(3),
        max_dirty_keys: 1024,
        l0_max_entries: None,
        snapshot_written_bytes: 8 * 1024 * 1024 * 1024,
        snapshot_unload_threshold: 15 * 1024 * 1024 * 1024 / 2,
        unload_jitter_pct: 30,
        num_flusher_threads: 4,
        num_pending_promotion_threads: 4,
        direct_io: false,
        sync_flush: false,
        wal_file_size: 10 * 1024 * 1024 * 1024,
        relocation_strategy: RelocationStrategy::WalBased,
        relocation_max_reclaim_pct: 100,
        relocation_batch_max_bytes: None,
        index_min_occupancy_pct: 15,
        metrics_enabled: true,
        open_lock_retry_timeout: Duration::from_secs(5),
        index_auto_shard_threshold: None,
        batch_codec: None,
        compressed_batch_cache_bytes: None,
        index_blob_cache_bytes: None,
        index_blob_cache_min_bytes: 64 * 1024 * 1024,
    };
    assert_eq!(profile.frag_size, former.frag_size, "frag_size row");
    assert_eq!(profile.max_maps, former.max_maps, "max_maps row");
    assert_eq!(
        profile.max_index_maps, former.max_index_maps,
        "max_index_maps row"
    );
    assert_eq!(
        profile.max_dirty_keys, former.max_dirty_keys,
        "max_dirty_keys row"
    );
    assert_eq!(
        profile.l0_max_entries, former.l0_max_entries,
        "l0_max_entries row"
    );
    assert_eq!(
        profile.snapshot_written_bytes, former.snapshot_written_bytes,
        "snapshot_written_bytes row"
    );
    assert_eq!(
        profile.snapshot_unload_threshold, former.snapshot_unload_threshold,
        "snapshot_unload_threshold row"
    );
    assert_eq!(
        profile.unload_jitter_pct, former.unload_jitter_pct,
        "unload_jitter_pct row"
    );
    assert_eq!(
        profile.num_flusher_threads, former.num_flusher_threads,
        "num_flusher_threads row"
    );
    assert_eq!(
        profile.num_pending_promotion_threads, former.num_pending_promotion_threads,
        "num_pending_promotion_threads row"
    );
    assert_eq!(profile.direct_io, former.direct_io, "direct_io row");
    assert_eq!(profile.sync_flush, former.sync_flush, "sync_flush row");
    assert_eq!(
        profile.wal_file_size, former.wal_file_size,
        "wal_file_size row"
    );
    assert_eq!(
        profile.relocation_strategy, former.relocation_strategy,
        "relocation_strategy row"
    );
    assert_eq!(
        profile.relocation_max_reclaim_pct, former.relocation_max_reclaim_pct,
        "relocation_max_reclaim_pct row"
    );
    assert_eq!(
        profile.relocation_batch_max_bytes, former.relocation_batch_max_bytes,
        "relocation_batch_max_bytes row"
    );
    assert_eq!(
        profile.index_min_occupancy_pct, former.index_min_occupancy_pct,
        "index_min_occupancy_pct row"
    );
    assert_eq!(
        profile.metrics_enabled, former.metrics_enabled,
        "metrics_enabled row"
    );
    assert_eq!(
        profile.open_lock_retry_timeout, former.open_lock_retry_timeout,
        "open_lock_retry_timeout row"
    );
    assert_eq!(
        profile.index_auto_shard_threshold, former.index_auto_shard_threshold,
        "index_auto_shard_threshold row"
    );
    assert_eq!(profile.batch_codec, former.batch_codec, "batch_codec row");
    assert_eq!(
        profile.compressed_batch_cache_bytes, former.compressed_batch_cache_bytes,
        "compressed_batch_cache_bytes row"
    );
    assert_eq!(
        profile.index_blob_cache_bytes, former.index_blob_cache_bytes,
        "index_blob_cache_bytes row"
    );
    assert_eq!(
        profile.index_blob_cache_min_bytes, former.index_blob_cache_min_bytes,
        "index_blob_cache_min_bytes row"
    );
}

/// The engine default is neutral now; the profile must stay distinct from it,
/// or a default change would silently move every measured cell.
#[test]
fn sui_profile_is_not_the_neutral_engine_default() {
    assert_ne!(
        sui_profile().frag_size,
        HybridIndexConfig::default().frag_size,
        "the Sui profile must not collapse into the engine's neutral default",
    );
    assert_ne!(
        sui_profile().relocation_max_reclaim_pct,
        HybridIndexConfig::default().relocation_max_reclaim_pct,
        "the Sui reclaim ceiling must not collapse into the engine default",
    );
}
