//! A database whose values live in the value WALs of remote owners: one copy of
//! each value, an authenticated TCP control plane and NVMe-oF for the values.
//!
//! One coordinator host holds the native directory lock and durable authority
//! manifest. Every restart durably reserves a new epoch, fences ALL registered nodes,
//! then validates a committed checkpoint and replays its complete sealed tails.
//! Copying the authority directory to another live host is unsupported; failover
//! requires a separately established lease/consensus protocol.
//!
//! Logical allocation, complete WAL authority and publication are separate. An
//! RPC timeout never authorizes skipping a batch or reusing its ID.
//! Values remain on the selected node's native WAL. The coordinator retains only
//! native-routed index references and bounded in-flight complete batches.

use super::codec::{CompleteBatch, Mutation};
use super::group::FrameBatches;
pub use super::hybrid::HybridIndexConfig;
use super::hybrid::StoredSnapshot;
use super::hybrid::loader::{CutSources, allocation_capacity};
use super::hybrid::position::VersionPosition;
use super::hybrid::read::{ValueReader, is_empty_value_position};
use super::hybrid::region::{HybridRegionStore, StreamFront};
use super::hybrid::replay::{ReplayTransport, replay_into};
use super::hybrid::table::{HybridTable, ResolvedValue};
use super::nvmeof::MAX_ARCHIVE_IO_QUEUES;
use super::storage::{
    DurableBatch, PartitionConfig, PartitionStats, ScanStart, StaticInventory,
    WAL_REPLAY_WINDOW_BATCHES, check_frame_capacity, decode_metadata, encode_metadata,
    install_metadata, read_metadata_payload,
};
use super::storage::{LocalDbError, LocalDbStats, LocalInventoryConfig};
use super::tcp::{
    Client, DEFAULT_ARCHIVE_QUEUE_SIZE, MAX_ARCHIVE_QUEUE_SIZE, NodeStatus, OwnerGenerationState,
    Receipts, TlsFiles,
};
use super::types::{BatchVersion, MutationVersion};
use crate::db::CONTROL_REGION_FILE;
use crate::key_shape::{KeyShape, KeySpace};
use crate::large_table::LevelStamp;
use crate::lock::DbLock;
use crate::metrics::Metrics;
use minibytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod hooks;
use hooks::*;
mod client_worker;
mod config;
mod manifest;
mod open;
mod read;
mod stats;
pub(crate) use client_worker::StreamControls;
use client_worker::*;
pub use config::{LeasedSealMode, RemoteDatabaseConfig, RemoteEndpoint};
pub(crate) use config::{LeasedSealPolicy, PACKED_PAGE_INFLIGHT_DEFAULT};
use manifest::*;
pub use stats::{AuthorityWriteStats, PipelineStats, RecoveryStats, WriteMetricsSnapshot};
mod callback_starts;
#[cfg(any(test, feature = "test-utils"))]
mod fixtures;
mod stream_positions;
use stream_positions::{OwnerTail, check_stream_bound, seed_positions};
mod coordinator_io;
pub(crate) mod coordinator_lease;
mod failure;
use coordinator_io::CoordinatorIoCategory;
pub(in crate::distributed::remote_db) use failure::{
    FirstFailure, failure_context, record_first_failure,
};
mod authority_lifecycle;
pub(crate) use authority_lifecycle::drop_db;
pub use authority_lifecycle::{AuthorityLifecycle, OwnerControlConfig};
mod concurrent;
mod dead_wal_files;
mod owner_sessions;
mod relocation;
pub(crate) use concurrent::ConcurrentRemoteDatabase;
pub use concurrent::LiveFinalShutdownEvidence;
pub(crate) use relocation::RelocationReport;
#[cfg(feature = "test_methods")]
pub(crate) use relocation::{CallbackDecision, RelocationGate};
mod durable_cut;
pub use coordinator_io::{CoordinatorIoSnapshot, FileIo, coordinator_io_snapshot};
pub use durable_cut::{DurableCutStats, RecoveredCut, RecoveryReason};
mod archive_retirement;
mod fencing_generations;
pub(crate) mod file_inventory;
use fencing_generations::AuthorityGeneration;
#[cfg(test)]
#[path = "remote_db/test_access/checkpoint_read.rs"]
mod checkpoint_read;
pub(crate) mod pending_read;
pub(crate) mod write_core;
use write_core::completion::{AppendCompletion, GroupCompletion, WorkerAccounting};
use write_core::owner_queue::OwnerQueue;
use write_core::owner_sender::{OrderedCommand, OwnerSender};
use write_core::transport_budget::{
    AppendByteBudget, DEFAULT_OWNER_APPEND_OCCUPANCY, validate_owner_occupancy,
};
use write_core::worker_group::{GroupDrain, WorkerPolicy, take_ready_group};
pub(crate) mod read_cache;
mod transports;
use pending_read::{PositionHashBuilder, ReadService};
pub use read_cache::{KEYSPACE_COUNTER_COUNT, PerKeyspaceReadCacheStats, ReadCacheStats};
use read_cache::{ReadCache, ReadCachePolicy};

pub(crate) struct RemoteDatabase {
    core: Arc<write_core::core::WriteCore>,
    /// Handles exposed by the declared shape after canonical reconciliation.
    keyspaces: HashMap<String, KeySpace>,
    /// The value path over the owners' read lanes; shared with the concurrent
    /// facade so a read is one fetch, one CRC check and one native decode.
    reader: Arc<ValueReader>,
    /// Coordinator lease renewers, one per owner. Dropped after
    /// `Drop::drop` stopped and joined them.
    lease: coordinator_lease::CoordinatorLease,
    /// The one DMA reaper of detached live write queues, joined by
    /// `Drop::drop`.
    resume_reaper: super::tcp::ResumeReaper,
    /// The sessions of the owner counter reads, opened at the first read and
    /// dropped by the engine close.
    stats_sessions: Mutex<Option<owner_sessions::OwnerSessions<Arc<write_core::core::WriteCore>>>>,
    // The shared core joins every worker before this directory lock is dropped.
    _lock: DbLock,
}

impl RemoteDatabase {
    pub(crate) fn key_shape(&self) -> &KeyShape {
        &self.core.shape
    }

    pub(crate) fn exposed_keyspaces(&self) -> &HashMap<String, KeySpace> {
        &self.keyspaces
    }

    /// Summed byte tail of the serving owner streams, the snapshot cadence
    /// current position.
    pub(crate) fn owner_stream_tail_bytes(&self) -> u64 {
        self.core.table.owner_stream_tail_bytes()
    }

    /// Whether a relocation pass is running, which turns off the snapshot
    /// thread's byte trigger (native `Db::relocation_running`). `Acquire`
    /// pairs with the pass's `Release` store; the flag orders no data.
    pub(crate) fn relocation_running(&self) -> bool {
        self.core
            .relocation_running
            .load(std::sync::atomic::Ordering::Acquire)
    }
    /// One native snapshot pass (the cadence thread's call).
    pub(crate) fn snapshot_index(&self) -> Result<StoredSnapshot, LocalDbError> {
        self.ensure_healthy()?;
        self.core.snapshot_table()
    }

    /// Retries the files a retirement left (the cadence thread's call). A
    /// closed or failed database retires nothing.
    pub(crate) fn retire_left_files(&self) {
        if self.ensure_healthy().is_ok() {
            self.core.retire_left_files();
        }
    }

    /// A failed snapshot pass is fail-stop, as native's `expect` on its pass
    /// is: the exact cause becomes the engine's first recorded failure.
    ///
    /// A close is the exception: it stops the publisher and the write workers
    /// under a running pass, which then fails. The close's own pass reports a
    /// real failure to store.
    pub(crate) fn record_snapshot_failure(&self, error: &LocalDbError) {
        // Acquire pairs with the close's AcqRel swap. The close sets the flag
        // before it stops anything, so a pass that saw a stop sees it here.
        if self.core.closing.load(std::sync::atomic::Ordering::Acquire) {
            eprintln!("warning: snapshot pass failed during close: {error}");
            return;
        }
        self.poison(error);
    }

    /// The database identity provisioned at this path's first open.
    pub fn database_id(&self) -> [u8; 16] {
        self.core.config.storage.database
    }

    fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        self.core.ensure_healthy()
    }

    /// A failed or mismatched verified read is fail-stop for the whole engine.
    /// The read's exact error becomes the first recorded cause.
    pub(super) fn poison(&self, cause: &LocalDbError) {
        self.core.fail(write_core::write::copy_error(cause));
    }

    pub fn drain(&self) -> Result<(), LocalDbError> {
        self.core.drain()
    }

    pub fn recovery_stats(&self) -> RecoveryStats {
        self.core.stats.recovery()
    }
    /// Enable the adapter's cache policy, chosen by keyspace name.
    pub(super) fn configure_sui_read_cache(&mut self) {
        let policy = ReadCachePolicy::for_sui_shape(&self.core.shape);
        self.core.read_cache.configure_policy(policy);
    }

    pub fn storage_stats(&self) -> Result<PartitionStats, LocalDbError> {
        let mut total = PartitionStats::default();
        for (_, stats) in self.storage_stats_by_partition()? {
            total.appended_groups += stats.appended_groups;
            total.persistence_barriers += stats.persistence_barriers;
            total.namespace_syncs += stats.namespace_syncs;
            total.wal_file_syncs += stats.wal_file_syncs;
            total.deferred_retirements += stats.deferred_retirements;
            total.registered_records += stats.registered_records;
            total.reference_metadata_bytes += stats.reference_metadata_bytes;
        }
        Ok(total)
    }

    /// Owner persistence counters of each owner, in endpoint order.
    fn storage_stats_by_partition(&self) -> Result<Vec<(u32, PartitionStats)>, LocalDbError> {
        // Sessions of their own: a counter read never waits for the frames and
        // adoptions in flight on the write workers. The set is taken out, so no
        // lock is held during the requests; a concurrent read opens its own.
        let kept = self.stats_sessions.lock().take();
        let mut sessions =
            kept.unwrap_or_else(|| owner_sessions::OwnerSessions::new(Arc::clone(&self.core)));
        let read = self
            .core
            .config
            .endpoints
            .iter()
            .enumerate()
            .map(|(node, endpoint)| {
                let stats = sessions.get(node)?.stats();
                match stats {
                    Ok(stats) => Ok((endpoint.partition, stats)),
                    Err(error) => {
                        sessions.close(node);
                        Err(LocalDbError::component(error))
                    }
                }
            })
            .collect();
        let _replaced = self.stats_sessions.lock().replace(sessions);
        read
    }
    pub fn shutdown(&self) -> Result<(), LocalDbError> {
        // Renewals run through the Seal; see `close_engine`.
        self.close_engine(|core| core.shutdown())
    }
}

impl Drop for RemoteDatabase {
    fn drop(&mut self) {
        let _ = self.shutdown();
        // The clients that hand queues over live in `core`, which drops after
        // this function, so the reaper stops on its stop message rather than on
        // a closed channel. Queues already sent are drained first.
        self.resume_reaper.finish();
    }
}

/// An I/O failure of the coordinator, with its kind kept.
fn io_error(error: std::io::Error) -> LocalDbError {
    LocalDbError::with_kind(error.kind(), error.to_string())
}

fn elapsed(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// Bound independent endpoint operations by the available CPU parallelism.
/// Scoped ownership joins every started operation on errors/panics.
fn endpoint_map<T: Send, R: Send>(
    items: &mut [T],
    operation: impl Fn(usize, &mut T) -> Result<R, LocalDbError> + Sync,
) -> Result<Vec<R>, LocalDbError> {
    let mut output = Vec::with_capacity(items.len());
    let parallelism = crate::parallelism::available();
    for (wave, chunk) in items.chunks_mut(parallelism).enumerate() {
        let results = thread::scope(|scope| {
            let operation = &operation;
            let mut handles = Vec::with_capacity(chunk.len());
            let mut results = Vec::with_capacity(chunk.len());
            for (slot, item) in chunk.iter_mut().enumerate() {
                match thread::Builder::new()
                    .spawn_scoped(scope, move || operation(wave * parallelism + slot, item))
                {
                    Ok(handle) => {
                        handles.push(handle);
                        results.push(None);
                    }
                    Err(error) => {
                        results.push(Some(Err(io_error(error))));
                        break;
                    }
                }
            }
            for (slot, handle) in handles.into_iter().enumerate() {
                results[slot] = Some(
                    handle
                        .join()
                        .unwrap_or_else(|_| Err(LocalDbError::new("endpoint worker panicked"))),
                );
            }
            results
        });
        // Consume errors only after all threads in this wave have joined.
        for result in results.into_iter().flatten() {
            output.push(result?);
        }
    }
    Ok(output)
}

#[cfg(test)]
mod sui_adapter_tests;
#[cfg(test)]
mod sui_write_gate_tests;
#[cfg(test)]
mod test_access;
#[cfg(test)]
use test_access::prelude::*;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod dead_wal_files_tests;
#[cfg(test)]
mod large_value_tests;
#[cfg(test)]
mod leased_tests;
#[cfg(test)]
mod live_bench_tests;

#[cfg(test)]
mod copy_durable_pass_tests;
#[cfg(test)]
mod crash_image;

#[cfg(test)]
mod relocation_copy_cas_tests;

#[cfg(test)]
mod relocation_tests;

#[cfg(test)]
mod pipeline_tests;
#[cfg(test)]
mod sui_timing_metrics_tests;

#[cfg(test)]
mod drop_cells_tests;
#[cfg(test)]
mod durable_cut_tests;
#[cfg(test)]
mod format_gate_tests;
#[cfg(test)]
mod packing_bytes_tests;

#[cfg(test)]
mod admission_timeout_tests;
#[cfg(test)]
mod seal_mode_config_tests;

#[cfg(test)]
mod retained_generation_counter_tests;

#[cfg(test)]
mod retained_generation_tests;

#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod model_check_tests;
#[cfg(test)]
mod wal_replay_tests;

#[cfg(test)]
mod open_tests;

#[cfg(test)]
mod metrics_tests;

#[cfg(test)]
mod stream_bound_tests;

#[cfg(test)]
mod value_cache_tests;

#[cfg(test)]
mod empty_value_tests;

#[cfg(test)]
mod save_drain_tests;

#[cfg(test)]
mod stream_room_tests;

#[cfg(test)]
mod reduced_key_batch_tests;

#[cfg(test)]
mod sealed_read_pin_tests;
#[cfg(test)]
mod shutdown_drain_tests;

#[cfg(test)]
mod pending_limit_tests;

#[cfg(test)]
mod archive_tests;
