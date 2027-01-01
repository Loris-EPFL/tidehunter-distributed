//! The limits of a database whose values are LLM KV cache objects (64 KiB to
//! about 80 MiB). The engine's defaults and the campaign's settings are made
//! for small values; every limit below is a caller's configuration.

use std::time::Duration;
use tidehunter::distributed::codec::BatchLimits;
use tidehunter::distributed::group::GroupLimits;
use tidehunter::distributed::remote_db::RemoteDatabaseConfig;
use tidehunter::distributed::storage::LocalInventoryConfig;

const MIB: usize = 1024 * 1024;

/// Encoded bytes of one batch. A value plus its key and record headers must
/// fit, so the largest value is a little below this. The engine's hard limit is
/// below 1 GiB (`distributed/codec.rs`).
pub const MAX_BATCH_BYTES: usize = 96 * MIB;
/// Operations of one batch.
pub const MAX_BATCH_OPERATIONS: u32 = 1024;
/// A value of at most this size always fits one batch with its key: the rest
/// of [`MAX_BATCH_BYTES`] is far more than the key, the stored LMCache key and
/// the record headers take.
pub const MAX_VALUE_BYTES: usize = 80 * MIB;

/// One log frame (a group of batches) never crosses a fragment. Two and a half
/// batches fit, so a large batch wastes at most that much of a fragment's end.
const FRAGMENT_BYTES: u64 = 256 * MIB as u64;
/// Space comes back in whole files.
const WAL_FILE_BYTES: u64 = 1024 * MIB as u64;

/// Owner WAL geometry and batch limits for `partitions` storage processes.
#[must_use]
pub fn storage(partitions: u32) -> LocalInventoryConfig {
    LocalInventoryConfig {
        // Provisioned at the first open and kept in the authority directory.
        database: [0; 16],
        partitions: (0..partitions).collect(),
        batch_limits: BatchLimits {
            max_operations: MAX_BATCH_OPERATIONS,
            max_encoded_bytes: MAX_BATCH_BYTES,
        },
        group_limits: GroupLimits {
            max_batches: 32,
            max_encoded_bytes: MAX_BATCH_BYTES + 64 * 1024,
        },
        fragment_bytes: FRAGMENT_BYTES,
        wal_file_bytes: WAL_FILE_BYTES,
        max_batches_per_partition: 8192,
        max_reference_metadata_bytes: 64 * MIB,
    }
}

/// Coordinator limits that depend on the value size. The other fields keep what
/// the caller's configuration has.
pub fn apply(config: &mut RemoteDatabaseConfig) {
    // A pending write is charged about twice its encoded bytes
    // (`RemoteDatabaseConfig::MAX_PENDING_BYTES`): this admits two batches of
    // the largest size and many small ones.
    config.max_pending_bytes = 512 * MIB;
    // One recovery read takes twice the largest batch
    // (`RemoteDatabaseConfig::validate`).
    config.live_nvme.max_inflight_bytes = 256 * MIB;
    config.live_nvme.connect_timeout_ms = 30_000;
    config.live_nvme.io_timeout_ms = 30_000;
    config.timeout = Duration::from_secs(30);
    // Values of this size do not belong in the coordinator's value cache:
    // LMCache holds its own copy in host memory.
    config.read_cache_bytes = 0;
    // The most the engine accepts. A value above the free part is read alone.
    config.max_pending_read_bytes = 256 * MIB;
    config.read_memory_allowance_bytes = 1024 * MIB;
    // The index of LLM cache values is tiny (10 TB of 8 MiB values is about
    // 1.3 million keys). The default index WAL (1 GiB fragments, 10 GiB files,
    // Sui's values) made every open take 10 to 19 seconds and 2 GB of memory.
    config.index.frag_size = 128 * MIB as u64;
    config.index.wal_file_size = 1024 * MIB as u64;
}
