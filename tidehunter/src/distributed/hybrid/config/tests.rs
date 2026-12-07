//! Native configuration mapping (plan S4 acceptance, plan §5).

use super::HybridIndexConfig;
use crate::compressed_batch::BatchCodec;
use crate::config::Config;

#[test]
fn defaults_are_the_native_config_default_rows() {
    let native = Config::default();
    let config = HybridIndexConfig::default();
    assert_eq!(config.frag_size, native.frag_size, "frag_size row");
    assert_eq!(config.max_maps, native.max_maps, "max_maps row");
    assert_eq!(
        config.max_index_maps, native.max_index_maps,
        "max_index_maps row"
    );
    assert_eq!(
        config.max_dirty_keys, native.max_dirty_keys,
        "max_dirty_keys row"
    );
    assert_eq!(
        config.l0_max_entries, native.l0_max_entries,
        "l0_max_entries row"
    );
    assert_eq!(
        config.snapshot_written_bytes, native.snapshot_written_bytes,
        "snapshot_written_bytes row"
    );
    assert_eq!(
        config.snapshot_unload_threshold, native.snapshot_unload_threshold,
        "snapshot_unload_threshold row"
    );
    assert_eq!(
        config.unload_jitter_pct, native.unload_jitter_pct,
        "unload_jitter_pct row"
    );
    assert_eq!(
        config.num_flusher_threads, native.num_flusher_threads,
        "num_flusher_threads row"
    );
    assert_eq!(
        config.num_pending_promotion_threads, native.num_pending_promotion_threads,
        "num_pending_promotion_threads row"
    );
    assert_eq!(config.direct_io, native.direct_io, "direct_io row");
    assert_eq!(config.sync_flush, native.sync_flush, "sync_flush row");
    assert_eq!(
        config.wal_file_size, native.wal_file_size,
        "wal_file_size row"
    );
    assert_eq!(
        config.relocation_strategy, native.relocation_strategy,
        "relocation_strategy row"
    );
    assert_eq!(
        config.relocation_max_reclaim_pct, native.relocation_max_reclaim_pct,
        "relocation_max_reclaim_pct row"
    );
    assert_eq!(
        config.relocation_batch_max_bytes, native.relocation_batch_max_bytes,
        "relocation_batch_max_bytes row"
    );
    assert_eq!(
        config.index_min_occupancy_pct, native.index_min_occupancy_pct,
        "index_min_occupancy_pct row"
    );
    assert_eq!(
        config.metrics_enabled, native.metrics_enabled,
        "metrics_enabled row"
    );
    assert_eq!(
        config.open_lock_retry_timeout, native.open_lock_retry_timeout,
        "open_lock_retry_timeout row"
    );
    assert_eq!(
        config.index_auto_shard_threshold, native.index_auto_shard_threshold,
        "index_auto_shard_threshold row"
    );
    assert_eq!(config.batch_codec, native.batch_codec, "batch_codec row");
    assert_eq!(
        config.compressed_batch_cache_bytes, native.compressed_batch_cache_bytes,
        "compressed_batch_cache_bytes row"
    );
    assert_eq!(
        config.index_blob_cache_bytes, native.index_blob_cache_bytes,
        "index_blob_cache_bytes row"
    );
    assert_eq!(
        config.index_blob_cache_min_bytes, native.index_blob_cache_min_bytes,
        "index_blob_cache_min_bytes row"
    );
    config
        .validate()
        .expect("the neutral default configuration is valid");
}

#[test]
fn to_native_config_carries_every_index_field() {
    let hybrid = HybridIndexConfig {
        frag_size: 32 * 1024 * 1024,
        max_dirty_keys: 64,
        num_flusher_threads: 2,
        index_auto_shard_threshold: Some(1024),
        snapshot_unload_threshold: 42,
        ..HybridIndexConfig::default()
    };

    let native = hybrid.to_native_config();
    assert_eq!(native.frag_size, 32 * 1024 * 1024);
    assert_eq!(native.max_dirty_keys, 64);
    assert_eq!(native.num_flusher_threads, 2);
    assert_eq!(native.index_auto_shard_threshold, Some(1024));
    assert_eq!(native.snapshot_unload_threshold, 42);
    assert_eq!(
        native.commit_pool_size, 0,
        "value-batch pool is not the index"
    );
    assert!(native.batch_codec.is_none());
    assert!(native.compressed_batch_cache_bytes.is_none());
}

#[test]
fn from_native_preserves_index_fields_and_reports_compression() {
    let mut native = Config::small();
    native.batch_codec = Some(BatchCodec::Lz4);
    native.compressed_batch_cache_bytes = Some(1024);
    native.num_flusher_threads = 3;

    let hybrid = HybridIndexConfig::from_native(&native);
    assert_eq!(hybrid.frag_size, native.frag_size);
    assert_eq!(hybrid.max_dirty_keys, native.max_dirty_keys);
    assert_eq!(hybrid.num_flusher_threads, 3);
    assert_eq!(hybrid.wal_file_size, native.wal_file_size);
    assert!(hybrid.batch_compression_requested());
    assert!(
        hybrid
            .unsupported_report("objects")
            .expect("reported")
            .contains("objects")
    );
    // The leased value route does not carry native compressed batches, so the
    // request is never applied to the index config.
    assert!(hybrid.to_native_config().batch_codec.is_none());
}

#[test]
fn serde_round_trips_and_rejects_unknown_fields() {
    let config = HybridIndexConfig {
        frag_size: 4096,
        relocation_max_reclaim_pct: 25,
        ..HybridIndexConfig::default()
    };

    let yaml = serde_yaml::to_string(&config).expect("serialize");
    let decoded: HybridIndexConfig = serde_yaml::from_str(&yaml).expect("deserialize");
    assert_eq!(decoded.frag_size, 4096);
    assert_eq!(decoded.relocation_max_reclaim_pct, 25);
    assert_eq!(decoded.max_dirty_keys, config.max_dirty_keys);

    assert!(serde_yaml::from_str::<HybridIndexConfig>("unknown_field: 1").is_err());
}

#[test]
fn an_empty_section_uses_the_defaults() {
    let decoded: HybridIndexConfig = serde_yaml::from_str("{}").expect("deserialize");
    let defaults = HybridIndexConfig::default();
    assert_eq!(decoded.frag_size, defaults.frag_size);
    assert_eq!(decoded.max_dirty_keys, defaults.max_dirty_keys);
}

#[test]
fn validate_rejects_zero_sized_fields() {
    for (name, mutate) in [
        (
            "frag_size",
            (|c: &mut HybridIndexConfig| c.frag_size = 0) as fn(&mut HybridIndexConfig),
        ),
        ("wal_file_size", |c: &mut HybridIndexConfig| {
            c.wal_file_size = 0
        }),
        ("max_maps", |c: &mut HybridIndexConfig| c.max_maps = 0),
        ("max_index_maps", |c: &mut HybridIndexConfig| {
            c.max_index_maps = Some(0)
        }),
        ("max_dirty_keys", |c: &mut HybridIndexConfig| {
            c.max_dirty_keys = 0
        }),
        ("num_flusher_threads", |c: &mut HybridIndexConfig| {
            c.num_flusher_threads = 0
        }),
    ] {
        let mut config = HybridIndexConfig::default();
        mutate(&mut config);
        let error = config.validate().expect_err(name);
        assert!(error.to_string().contains(name), "{name}: {error}");
    }
}

#[test]
fn validate_checks_the_auto_shard_fragment_ceiling() {
    let too_large = HybridIndexConfig {
        frag_size: 1024 * 1024,
        index_auto_shard_threshold: Some(1024 * 1024),
        ..HybridIndexConfig::default()
    };
    assert!(too_large.validate().is_err());

    let fits = HybridIndexConfig {
        index_auto_shard_threshold: Some(512 * 1024),
        ..too_large
    };
    fits.validate().expect("half a fragment fits");
}

#[test]
fn validate_accepts_native_small_geometry() {
    let config = HybridIndexConfig::from_native(&Config::small());
    config.validate().expect("Config::small is valid");
}

#[test]
fn native_auto_sharding_option_passes_through_unchanged() {
    for threshold in [None, Some(4096)] {
        let native = Config {
            index_auto_shard_threshold: threshold,
            ..Config::default()
        };
        let hybrid = HybridIndexConfig::from_native(&native);
        assert_eq!(hybrid.index_auto_shard_threshold, threshold);
        assert_eq!(
            hybrid.to_native_config().index_auto_shard_threshold,
            threshold
        );
        hybrid.validate().expect("native threshold is valid");
    }
}

#[test]
fn a_default_shard_threshold_must_fit_the_fragment_it_is_derived_from() {
    // `None` means native's half-fragment default, so it is subject to the
    // same fragment ceiling: a 32-byte fragment leaves no room for a 16-byte
    // half-fragment blob once framing and alignment are added.
    let config = HybridIndexConfig {
        frag_size: 32,
        direct_io: false,
        ..HybridIndexConfig::default()
    };
    let error = config
        .validate()
        .expect_err("a half-fragment threshold exceeds a tiny fragment's ceiling");
    let message = format!("{error:?}");
    assert!(
        message.contains("index_auto_shard_threshold 16 exceeds the WAL fragment ceiling"),
        "the error must name the resolved threshold and the ceiling: {message}"
    );
    // The explicit "disabled" spelling stays exempt.
    let disabled = HybridIndexConfig {
        frag_size: 32,
        direct_io: false,
        index_auto_shard_threshold: Some(usize::MAX),
        ..HybridIndexConfig::default()
    };
    disabled
        .validate()
        .expect("disabling auto-sharding has no ceiling");
}

/// The hybrid runs one WAL-based pass, so a configuration that asks for
/// native's index-based cell walk is refused at open rather than silently
/// running the other strategy. The default and an explicit `WalBased` open.
#[test]
fn index_based_relocation_is_refused_at_open() {
    use crate::relocation::RelocationStrategy;
    use std::io;

    for target in [None, Some(4096)] {
        let config = HybridIndexConfig {
            relocation_strategy: RelocationStrategy::IndexBased(target),
            ..HybridIndexConfig::default()
        };
        let error = config
            .validate()
            .expect_err("IndexBased must be refused, not substituted by WalBased");
        assert_eq!(
            error.kind(),
            io::ErrorKind::InvalidInput,
            "the refusal is a configuration error: {error:?}"
        );
        assert!(
            error
                .message()
                .contains("index relocation_strategy IndexBased is not supported"),
            "the error names the refused field: {error:?}"
        );
    }
    HybridIndexConfig {
        relocation_strategy: RelocationStrategy::WalBased,
        ..HybridIndexConfig::default()
    }
    .validate()
    .expect("WalBased is the only supported strategy");
}

#[test]
fn index_blob_cache_rows_pass_through_both_bridges() {
    let mut native = Config::small();
    native.index_blob_cache_bytes = Some(8 * 1024 * 1024);
    native.index_blob_cache_min_bytes = 2 * 1024 * 1024;
    let hybrid = HybridIndexConfig::from_native(&native);
    assert_eq!(hybrid.index_blob_cache_bytes, Some(8 * 1024 * 1024));
    assert_eq!(hybrid.index_blob_cache_min_bytes, 2 * 1024 * 1024);
    let back = hybrid.to_native_config();
    assert_eq!(back.index_blob_cache_bytes, Some(8 * 1024 * 1024));
    assert_eq!(back.index_blob_cache_min_bytes, 2 * 1024 * 1024);
    hybrid.validate().expect("native invariants hold");

    // The default is native's: disabled, with a 64 MiB admission floor.
    let default = HybridIndexConfig::default();
    assert_eq!(default.index_blob_cache_bytes, None);
    assert_eq!(default.index_blob_cache_min_bytes, 64 * 1024 * 1024);
    assert_eq!(
        default.to_native_config().index_blob_cache_min_bytes,
        Config::default().index_blob_cache_min_bytes,
    );
}

#[test]
fn validate_checks_the_index_blob_cache_budget() {
    let zero = HybridIndexConfig {
        index_blob_cache_bytes: Some(0),
        ..HybridIndexConfig::default()
    };
    let error = zero
        .validate()
        .expect_err("a zero budget is native's disabled spelling");
    assert_eq!(
        error.to_string(),
        "index_blob_cache_bytes must be non-zero; use None to disable the cache",
    );

    let floor_above_budget = HybridIndexConfig {
        index_blob_cache_bytes: Some(1024),
        index_blob_cache_min_bytes: 2048,
        ..HybridIndexConfig::default()
    };
    let error = floor_above_budget
        .validate()
        .expect_err("every blob would be rejected as oversized");
    assert_eq!(
        error.to_string(),
        "index_blob_cache_min_bytes 2048 exceeds index_blob_cache_bytes 1024: every blob \
         that qualified for admission would be rejected as oversized",
    );

    let fits = HybridIndexConfig {
        index_blob_cache_bytes: Some(2048),
        index_blob_cache_min_bytes: 2048,
        ..HybridIndexConfig::default()
    };
    fits.validate().expect("a floor equal to the budget admits");
}
