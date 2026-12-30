//! Opening the index: the index WAL, the loaded control region, the cells built
//! from it and the threads that serve them.

use super::workers::{start_flat_promotion_job, start_pending_promotion_job};
use super::{HybridTable, TableInner};
use crate::background_health::BackgroundHealth;
use crate::cell::CellId;
use crate::container::LargeTableContainer;
use crate::db::{CONTROL_REGION_FILE, WalEntry};
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::{
    AllocationView, BLOB_TAG_LEN, CutFront, CutSources, HybridLoader, KsContextVec,
    validate_blob_tag,
};
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::region::{
    HybridControlRegion, HybridRegionStore, MAX_REGION_STREAMS, max_region_cells,
};
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::flusher::IndexFlusher;
use crate::index::position::{IndexCut, IndexPosition};
use crate::index_blob_cache::IndexBlobCache;
use crate::key_shape::{KeyShape, KeySpace};
use crate::large_table::{LargeTable, SnapshotEntryData};
use crate::metrics::Metrics;
use crate::wal::tracker::SharedLastProcessed;
use crate::wal::{Wal, WalError};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock, mpsc};
use tidehunter_sync_core::pending::{DirtyFlag, DirtyQueue};

/// An all-empty snapshot container for a directory without a control region.
fn empty_snapshot(shape: &KeyShape) -> LargeTableContainer<SnapshotEntryData<BatchVersion>> {
    LargeTableContainer {
        data: shape
            .iter_ks()
            .map(|ks| LargeTableContainer::new_keyspace(ks, SnapshotEntryData::empty()))
            .collect(),
    }
}

/// Native's index blob cache over the index WAL, built as `Db::open` builds it:
/// reachability and whole-frame reads from the same `Wal`.
fn index_blob_cache(
    config: &HybridIndexConfig,
    index_wal: &Arc<Wal>,
    metrics: &Metrics,
) -> Option<Arc<IndexBlobCache>> {
    let max_bytes = config.index_blob_cache_bytes?;
    let reachable_indexes = index_wal.clone();
    let frame_indexes = index_wal.clone();
    Some(Arc::new(IndexBlobCache::new(
        max_bytes,
        config.index_blob_cache_min_bytes,
        Box::new(move |position| reachable_indexes.is_reachable(position)),
        Box::new(move |position| {
            let (_, payload) = frame_indexes.read(position)?;
            let Some(payload) = payload else {
                return Ok(None);
            };
            let tag_start = WalEntry::INDEX_PREFIX_SIZE;
            let tag_end = tag_start + BLOB_TAG_LEN;
            if payload.len() < tag_end {
                return Err(WalError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "index blob is shorter than its format tag",
                )));
            }
            validate_blob_tag(
                &payload[tag_start..tag_end],
                <VersionPosition as IndexPosition>::LENGTH,
            )
            .map_err(|error| {
                WalError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    error.to_string(),
                ))
            })?;
            // The cache strips the 2-byte WAL entry prefix from this slice, so
            // returning bytes from `BLOB_TAG_LEN` leaves the last 2 tag bytes
            // as that prefix and lands on the body.
            Ok(Some(payload.slice(BLOB_TAG_LEN..)))
        }),
        metrics,
    )))
}

/// Native `commit_pool_size`: the pool that stages one batch's shard groups, or
/// `None` to stage them on the publishing thread.
fn commit_pool(threads: usize) -> Result<Option<rayon::ThreadPool>, LocalDbError> {
    if threads == 0 {
        return Ok(None);
    }
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .thread_name(|idx| format!("commit-pool-{idx}"))
        .build()
        .map(Some)
        .map_err(|error| LocalDbError::new(format!("build hybrid commit pool: {error}")))
}

impl HybridTable {
    /// Opens the index stack for a database whose owner streams are
    /// `partitions`, over the control region the caller read from `dir`.
    ///
    /// Order matters: the index WAL is mapped before the control region is
    /// trusted (the region names blobs by index-WAL position), the cells are
    /// built unloaded from that region, and the flusher threads start last,
    /// holding a `Weak` to the finished table.
    ///
    /// A reopen needs nothing seeded for the cut fronts: every open is a new
    /// fencing generation whose owner streams start empty, and
    /// `CutSources::new(epoch, ..)` starts all fronts at `{epoch, 0}`, which is
    /// above every earlier-generation batch. The first snapshot therefore
    /// advances once to cover the replayed suffix, or is a no-op when nothing
    /// was replayed.
    // The open parameters are independent configuration and recovery bindings;
    // bundling them into a one-use struct would not make the call clearer.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_with_region(
        dir: &Path,
        shape: Arc<KeyShape>,
        config: &HybridIndexConfig,
        cuts: CutSources,
        metrics: Arc<Metrics>,
        partitions: &[u32],
        retained_streams: &[(u32, u64)],
        region: Option<HybridControlRegion>,
    ) -> Result<Self, LocalDbError> {
        config.validate()?;
        for ks in shape.iter_ks() {
            if ks.promote_during_relocation() {
                return Err(LocalDbError::with_kind(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "distributed index refuses promotion for key space {}: \
                         promotion and side WALs are off",
                        ks.name()
                    ),
                ));
            }
        }
        let native_config = Arc::new(config.to_native_config());
        let health = Arc::new(BackgroundHealth::default());
        let index_wal = Wal::open_coordinator_index(
            dir,
            config.index_wal_layout(),
            metrics.clone(),
            health.clone(),
        )
        .map_err(|error| LocalDbError::new(format!("open index WAL: {error}")))?;
        let region_load_started = std::time::Instant::now();
        let (mut region_store, region) =
            HybridRegionStore::loaded(dir.join(CONTROL_REGION_FILE), &shape, region);
        if let Some(region) = &region {
            region.validate_bounds(MAX_REGION_STREAMS, max_region_cells(&shape))?;
        }
        let locations =
            region_store.allocate_locations(retained_streams, cuts.epoch(), partitions)?;
        let region_load_ns =
            u64::try_from(region_load_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let empty;
        let snapshot = match &region {
            Some(region) => region.region.snapshot(),
            None => {
                empty = empty_snapshot(&shape);
                &empty
            }
        };
        let index_writer = Arc::new(
            index_wal
                .writer_after_premapped(
                    snapshot.iter_valid_val_positions().max(),
                    snapshot.iter_valid_val_positions(),
                )
                .map_err(|error| LocalDbError::new(format!("open index WAL writer: {error:?}")))?,
        );
        let contexts = Arc::new(KsContextVec::new(
            &shape,
            native_config.clone(),
            metrics.clone(),
            SharedLastProcessed::default(),
        ));
        let index_blob_cache = index_blob_cache(config, &index_wal, &metrics);
        let loader = Arc::new(HybridLoader::new(
            index_wal,
            index_writer,
            contexts.clone(),
            cuts.clone(),
            index_blob_cache,
        ));
        let mut pending_flag_offsets = Vec::with_capacity(shape.num_ks());
        let mut pending_flag_count = 0usize;
        for ks in shape.iter_ks() {
            pending_flag_offsets.push(pending_flag_count);
            pending_flag_count += ks.num_mutexes();
        }
        let pending_flags = (0..pending_flag_count)
            .map(|_| DirtyFlag::new())
            .collect::<Box<[_]>>();
        let num_promotion_shards = config.num_pending_promotion_threads.max(1);
        let pending_queues = (0..num_promotion_shards)
            .map(|_| DirtyQueue::new(pending_flag_count))
            .collect::<Box<[_]>>();
        let commit_pool = commit_pool(config.commit_pool_size)?;
        // Unbounded as native: a cell has at most one flush in flight, and a
        // sender holds the row lock the flusher needs to complete it, so a
        // bounded queue could deadlock.
        let (senders, receivers): (Vec<_>, Vec<_>) = (0..config.num_flusher_threads)
            .map(|_| mpsc::channel())
            .unzip();
        let mut table = LargeTable::from_unloaded(
            &shape,
            snapshot,
            native_config,
            IndexFlusher::new(senders, metrics.clone()),
            metrics.clone(),
            SharedLastProcessed::default(),
            loader.as_ref(),
        );
        table.attach_background_health(health.clone());
        let region_loaded = region.is_some();
        let opened_cut = region
            .as_ref()
            .map_or(<BatchVersion as IndexCut>::NONE, |region| {
                region.last_position()
            });
        let opened_published_floor = region
            .as_ref()
            .map_or(<BatchVersion as IndexCut>::NONE, |region| {
                region.published_floor
            });
        let opened_stored_head = region
            .as_ref()
            .map_or(<BatchVersion as IndexCut>::NONE, |region| {
                region.stored_head
            });
        let stored_byte_counter = region.as_ref().map_or(0, |region| region.byte_counter);
        // Moved out last: `snapshot` borrows the region until the table is built.
        let (opened_fronts, stored_cell_bytes) = region
            .map(|region| (region.streams, region.cell_bytes))
            .unwrap_or_default();
        let allocation = Arc::new(AllocationView::new(partitions.len()));
        for (stream, partition) in partitions.iter().enumerate() {
            let stream = u32::try_from(stream)
                .map_err(|_| LocalDbError::new("more owner streams than a u32 can index"))?;
            allocation.publish_partition(stream, *partition);
        }
        let inner = Arc::new(TableInner {
            shape,
            config: config.clone(),
            metrics: metrics.clone(),
            relocation_counters: super::RelocationCounters::new(),
            contexts,
            loader,
            table,
            region: Mutex::new(region_store),
            locations,
            opened_fronts,
            opened_cut,
            opened_published_floor,
            opened_stored_head,
            region_loaded,
            region_load_ns,
            pass: Mutex::new(false),
            cuts,
            allocation,
            health,
            streams: OnceLock::new(),
            latch_deferrals: AtomicU64::new(0),
            drop_cells_floor: CutFront::new(<BatchVersion as IndexCut>::NONE),
            relocation_floor: CutFront::new(<BatchVersion as IndexCut>::NONE),
            older_rows_without_end: AtomicU64::new(0),
            pending_promotion_threads: (0..config.num_pending_promotion_threads.max(1))
                .map(|_| OnceLock::new())
                .collect(),
            flat_promotion_thread: OnceLock::new(),
            pending_flag_offsets: pending_flag_offsets.into_boxed_slice(),
            pending_flags,
            pending_queues,
            commit_pool,
            hooks: Default::default(),
        });
        inner.seed_cell_bytes(&stored_cell_bytes, stored_byte_counter);
        // The threads hold only a `Weak`; dropping the handles detaches them and
        // they exit when the last table handle drops, as in native `Db`.
        drop(IndexFlusher::start_threads(
            receivers,
            Arc::downgrade(&inner),
            metrics,
        ));
        // Register the promotion threads before the open returns, as native
        // `Db::open` does: the first publication must never miss a wakeup
        // because a worker had not registered yet.
        for (shard_idx, registered) in inner.pending_promotion_threads.iter().enumerate() {
            let handle = start_pending_promotion_job(&inner, shard_idx)?;
            registered
                .set(handle.thread().clone())
                .map_err(|_| LocalDbError::new("pending-promotion thread registered twice"))?;
        }
        Ok(Self { inner })
    }

    /// Starts the flat-promotion thread. The opener calls it after recovery, as
    /// native `Db::open` does: a pass can request an async flush of a cell, and
    /// the replay spill flushes that cell itself and asserts that none runs.
    pub(crate) fn start_flat_promotion(&self) -> Result<(), LocalDbError> {
        let handle = start_flat_promotion_job(&self.inner)?;
        self.inner
            .flat_promotion_thread
            .set(handle.thread().clone())
            .map_err(|_| LocalDbError::new("flat-promotion thread registered twice"))
    }
}

impl TableInner {
    /// Seeds the per-cell byte positions and the byte counter from the region
    /// this open loaded.
    ///
    /// A reopened cell starts with `flushed_at = 0`, which the cadence reads as
    /// "as old as the counter": with the counter also starting at 0 every dirty
    /// cell would be force-flushed on the first pass (a storm, not one stale
    /// flush). The saved byte counter restores the counter position and the
    /// saved per-cell positions restore each cell; a missing entry leaves the
    /// cell at 0, which the cadence treats as stale (the documented one-time
    /// flush). Replay then adds the value bytes of batches at or above the
    /// saved published floor.
    fn seed_cell_bytes(&self, stored: &BTreeMap<(u8, CellId), u64>, byte_counter: u64) {
        if byte_counter != 0 {
            self.cuts.add_bytes(byte_counter);
        }
        for ((ks, cell), bytes) in stored {
            let context = self.contexts.ks_context(KeySpace(*ks));
            self.table.set_flushed_at(context, cell, *bytes);
        }
    }
}
