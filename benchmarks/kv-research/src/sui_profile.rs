//! The Sui production index geometry the research route measures with.
//!
//! The engine's `HybridIndexConfig::default()` is neutral: it carries the
//! native `Config::default()` index rows. Every benchmark configuration that
//! historically ran with Sui's production geometry states those rows
//! explicitly through [`sui_profile`], so a change in engine defaults cannot
//! silently move a measured cell. The values are frozen; the sibling test
//! pins them field by field against the former engine defaults.
//!
//! The core distributed test fixtures pin the same rows inline
//! (`distributed/remote_db/pipeline_tests.rs`); the duplication is known
//! debt kept because the contracts differ: this profile tracks the fork's
//! production rows, the fixture pin is the geometry the core retirement and
//! relocation assertions were written against.

use std::time::Duration;
use tidehunter::RelocationStrategy;
use tidehunter::distributed::remote_db::HybridIndexConfig;

#[cfg(test)]
mod tests;

/// The index rows Sui's production deployment runs with (its
/// `tidehunter_util::thdb_config` release defaults): 1 GiB fragments, 8
/// index maps, 1,024 dirty keys, 8 GiB root cadence, 7.5 GiB unload
/// threshold, 4 flusher threads, 10 GiB index WAL files.
#[must_use]
pub fn sui_profile() -> HybridIndexConfig {
    HybridIndexConfig {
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
    }
}
