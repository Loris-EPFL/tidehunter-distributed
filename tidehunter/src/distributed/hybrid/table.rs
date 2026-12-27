//! The hybrid table: the coordinator's native index over remote value positions.
//!
//! Convention (A13): cuts are exclusive (`below(cut)` is `version < cut`),
//! starts are inclusive and ends are exclusive.
//!
//! Native `Db` owns one `LargeTable`, its `IndexFlusher` threads and the local
//! value WAL that gives every position a meaning. The hybrid keeps the first
//! two unchanged and replaces the third with the remote value WAL: a
//! [`VersionPosition`] names its member frame on its owner, so the index can be
//! read, flushed, relocated and snapshotted by exactly the native code while
//! the values are stored on the owners. A keyspace that sets `value_cache_size`
//! also keeps the native per-cell LRU here: it is a bounded copy, filled at
//! publication and by a live read, never the store of record.
//!
//! Four substitutions, and nothing else:
//!
//! * **The flush frontier.** Native reads it from `WalTracker`; here it is
//!   `min(applied cut, lowest held latch)` ([`HybridLoader`]).
//! * **The byte cadence.** `set_last_processed` writes `cut.byte_position()`
//!   natively, which is 0 for a [`BatchVersion`]; the loader supplies the
//!   value-byte counter instead (A26/A27).
//! * **Recovery.** Native replays the value WAL below its control region; here
//!   the suffix of every owner stream is replayed into this same table by
//!   [`super::replay::replay_into`], before any index work is served.
//! * **The drain.** A snapshot pass must know that no owner extent is still
//!   unindexed; it sends one `DrainTo` per owner worker before it stores.
//!
//! # Shape
//!
//! [`HybridTable`] is a cheap handle over an `Arc<TableInner>`. The flusher
//! threads hold a `Weak<TableInner>` and exit when the last handle drops, as the
//! native flushers do with `Weak<Db>`; the host cannot be the handle itself
//! because the handle is created after the threads must already exist.
//!
//! # Locks
//!
//! `region` is taken alone and only by the snapshot pass, after both flush
//! passes completed; a cell row lock is taken inside `LargeTable` and never
//! with the region held. `insert_published` (publication only) touches
//! `LargeTable` row locks one `(keyspace, mutex)` group at a time and the
//! lock-free cut cells; there is no table-wide insert gate or fence. A
//! multi-mutation batch stages pending entries under the row locks and commits
//! one `Transaction`; a single-mutation batch calls `LargeTable::insert` /
//! `remove` directly. Lock order is row locks only (plus the promotion queue
//! lock, which is never nested with a row lock); flush, promotion, relocation
//! and replay take row locks without any insert gate.

use super::config::HybridIndexConfig;
use super::loader::{
    AllocationView, BLOB_TAG_LEN, CutFront, CutLatch, CutSources, HybridLoader, next_stored_target,
    validate_blob_tag,
};
use super::location::LocationTable;
#[cfg(test)]
use super::pacing::SavePaceTest;
use super::pacing::{PaceSignals, WriterLoad};
use super::position::VersionPosition;
use super::region::{
    HybridControlRegion, HybridRegionStore, MAX_REGION_STREAMS, OlderStream, StreamFront,
    max_region_cells,
};
use super::snapshot::{self, StoredSnapshot};
use crate::background_health::{BackgroundHealth, BackgroundThread};
use crate::cell::CellId;
use crate::container::LargeTableContainer;
use crate::context::KsContext;
use crate::db::{CONTROL_REGION_FILE, DbError};
use crate::distributed::codec::Mutation;
use crate::distributed::hybrid::loader::KsContextVec;
use crate::distributed::remote_db::StreamControls;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::{BatchVersion, RecordKind};
use crate::flusher::{FlusherHost, IndexFlusher};
use crate::index::index_format::IndexIterCaches;
use crate::index::index_table::IndexTable;
use crate::index::levels::IndexLevels;
use crate::index::pending_table::Transaction;
use crate::index_blob_cache::IndexBlobCache;
use crate::iterators::IteratorResult;
use crate::key_shape::{KeyShape, KeySpace, KeySpaceDesc};
use crate::large_table::{
    CellUpdateError, GetResult, LargeTable, LevelStamp, Loader, PendingBatchOp, SnapshotEntryData,
};
use crate::metrics::{Metrics, TimerExt};
use crate::wal::layout::WalKind;
use crate::wal::position::{IndexCut, IndexEntryKind, IndexPosition, WalPosition};
use crate::wal::tracker::SharedLastProcessed;
use crate::wal::{Wal, WalRandomRead};
use minibytes::Bytes;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::collections::{BTreeMap, HashSet};
use std::ops::Deref;
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use tidehunter_sync_core::pending::{DirtyFlag, DirtyQueue};

/// The live-read cut of `native` visibility: above every real version, in
/// every epoch. A position's epoch is its fencing generation, and the sequencer
/// refuses a sequence at or above `u64::MAX >> 5`, so no batch can name this
/// cut. It admits every inserted entry, which is what a live read resolves
/// against; an uncommitted pending batch stays invisible until its single
/// `Transaction::commit`.
const LIVE_CUT: BatchVersion = BatchVersion {
    epoch: u64::MAX,
    sequence: u64::MAX,
};

/// One-shot test pause after staging a published batch's shard group: the
/// group ordinal, the entered signal and the resume channel.
#[cfg(test)]
type InsertMemberPause = (usize, mpsc::SyncSender<()>, mpsc::Receiver<()>);

/// One staged member of a multi-mutation batch, after key reduction and shard
/// routing. Owned so it can be sorted by `(keyspace, mutex)` before staging.
struct StagedMutation {
    keyspace: KeySpace,
    mutex: usize,
    cell: CellId,
    op: PendingBatchOp,
    position: VersionPosition,
}

/// One published member: what the write path inserts, and where its value is.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PublishedMutation<'a> {
    pub(crate) keyspace: KeySpace,
    /// The full key, unreduced; the index stores the keyspace's own reduction.
    pub(crate) key: &'a [u8],
    /// `Put` inserts at `position`; `Delete` inserts a tombstone there, which is
    /// how the native index makes a later cut read as not-found.
    pub(crate) kind: RecordKind,
    /// The member frame, including its own 8-byte CRC header (plan §3.1).
    pub(crate) position: VersionPosition,
    /// The value this put wrote. It fills the native per-cell LRU exactly as
    /// native `Db::insert` does, so a later read of the key needs no owner round
    /// trip. `None` for a `Delete`; a `Put` without it is refused, because an
    /// empty resident value would be served as data.
    pub(crate) value: Option<&'a Bytes>,
}

/// The `Bytes` the index and the value cache keep for `member`: the writer's own
/// key when its mutation is at hand, as native keeps its caller's, and otherwise
/// a copy, so that neither holds the batch encoding. The writer's key is copied
/// too when its buffer is much larger (`Bytes::into_owned`, as the index does).
fn index_key(member: &PublishedMutation<'_>, source: Option<&Mutation>) -> Bytes {
    match source.and_then(Mutation::point_key) {
        Some(key) => {
            debug_assert_eq!(key.as_ref(), member.key, "source out of member order");
            key.clone().into_owned()
        }
        None => Bytes::copy_from_slice(member.key),
    }
}

/// What the index answers for a key: a member position to fetch, or a value the
/// native per-cell LRU already holds.
#[derive(Clone, Debug)]
pub(crate) enum ResolvedValue {
    /// The member frame, which the value path fetches from its owner.
    Position(VersionPosition),
    /// A resident value with the full key it was stored under. A `Reduction`
    /// keyspace compares that key before serving it (native
    /// `need_check_index_key`); every other indexing stored the key it was asked
    /// for.
    Resident { full_key: Bytes, value: Bytes },
}

/// The coordinator's index: native `LargeTable` + `IndexFlusher` + index WAL.
#[derive(Clone)]
pub(crate) struct HybridTable {
    inner: Arc<TableInner>,
}

impl Deref for HybridTable {
    type Target = TableInner;

    fn deref(&self) -> &TableInner {
        &self.inner
    }
}

/// The table state; also the flusher threads' host.
pub(crate) struct TableInner {
    shape: Arc<KeyShape>,
    config: HybridIndexConfig,
    metrics: Arc<Metrics>,
    contexts: Arc<KsContextVec>,
    loader: Arc<HybridLoader>,
    table: LargeTable<VersionPosition>,
    /// Cold: the snapshot pass is its only writer.
    region: Mutex<HybridRegionStore>,
    /// Frozen location table: ID `i` names the owner stream of every V5 row.
    locations: Arc<LocationTable>,
    /// The per-stream replay table the region loaded at open named.
    opened_fronts: Vec<StreamFront>,
    /// The cut of the region loaded at open ([`IndexCut::NONE`] without one).
    /// Fixed at open: recovery replays from it, never from a later store.
    opened_cut: BatchVersion,
    /// The exclusive published floor stored with the region. Replay adds value
    /// bytes only for batches at or above it; `NONE` without a region.
    opened_published_floor: BatchVersion,
    /// The `stored_head` of the loaded region (`{0, 0}` without one), retained
    /// for the open-time stored-index check after recovery.
    opened_stored_head: BatchVersion,
    /// Whether the open found a stored control region (native: a snapshot to
    /// load), and how long reading and validating it took. Recovery
    /// diagnostics only (`RecoveryStats::checkpoint_loaded/_load_ns`).
    region_loaded: bool,
    region_load_ns: u64,
    /// Single-flight of the snapshot pass. Every caller (the cadence thread,
    /// `flush`, a relocation pass, the named force rebuild, the shutdown
    /// snapshot) runs `rebuild_control_region`, which reads the stored cut, picks
    /// its head and later stores; two interleaved passes would race a stale head
    /// against the other's store (the store refuses a regression, which would
    /// fail the database). The pass takes this lock first and holds it to the
    /// end, so a concurrent caller waits and then runs its own pass on the
    /// fresh stored cut. Lock order: `pass` -> cut latch -> `region`. Cold path.
    pass: Mutex<()>,
    /// Test hook: park a pass after it chose its head, to prove single-flight.
    #[cfg(test)]
    pass_pause: Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
    cuts: CutSources,
    allocation: Arc<AllocationView>,
    health: Arc<BackgroundHealth>,
    /// Owner drain lanes, attached once the coordinator's worker control
    /// handles exist. Unset for an index-only table (unit tests), which has no
    /// owner stream to drain.
    streams: OnceLock<StreamControls>,
    /// Snapshot passes that were a no-op only because a reader latch held the
    /// flush frontier below the stored head (S5c2). Diagnostic; a relaxed
    /// counter is enough, nothing orders against it.
    latch_deferrals: AtomicU64,
    /// Monotone `DropCells` floor: one above the highest dropped version, a
    /// whole `BatchVersion` published through the cut cell. Raised before the
    /// first cell clear and read after all cells are captured, so a stored
    /// region cannot omit a clear; the store gate covers it.
    ///
    /// Recovery replay does not raise this floor: the owner fence seals and
    /// syncs replayed DropCells bytes before the coordinator replays them, so
    /// a replayed clear is already device-durable and cannot be lost.
    drop_cells_floor: CutFront,
    /// One above the highest version of a relocation copy an index entry was
    /// re-pointed at. Raised before the re-point and read after all cells are
    /// captured, so a store that names a copy waits for its sync.
    relocation_floor: CutFront,
    /// Older-generation rows written without a known durable end (carried, not
    /// advanced). The coordinator seeds a position for every retained
    /// generation, so a non-zero value is a broken invariant that stays
    /// visible instead of silently dropping the row. Relaxed: diagnostic only.
    older_rows_without_end: AtomicU64,
    /// The writer signal of paced cleanup saves, set by the snapshot thread's
    /// samples. A hint that publishes no data: `Relaxed`.
    writers_busy: AtomicBool,
    /// See [`SavePaceTest`].
    #[cfg(test)]
    save_pace_test: Mutex<Option<SavePaceTest>>,
    /// Event-driven promotion threads, one per mutex shard, registered by the
    /// opener (native `Db::pending_promotion_threads`). `len()` is the shard
    /// count publication hashes against.
    pending_promotion_threads: Box<[OnceLock<thread::Thread>]>,
    /// The flat-promotion thread, registered by the opener.
    flat_promotion_thread: OnceLock<thread::Thread>,
    /// Per-keyspace offset of its first mutex in `pending_flags`.
    pending_flag_offsets: Box<[usize]>,
    /// Hybrid-owned dirty flags, one per `(keyspace, mutex)`.
    pending_flags: Box<[DirtyFlag]>,
    /// Hybrid-owned bounded queues of dirty `(keyspace, mutex)` pairs, one per
    /// promotion shard. Producers push after commit and after releasing the
    /// row lock; the promotion thread drains before taking a row lock.
    pending_queues: Box<[DirtyQueue<(usize, usize)>]>,
    /// Native `commit_pool_size` pool: parallel shard-group staging for one
    /// multi-mutation batch; `None` means sequential on the publishing thread.
    commit_pool: Option<rayon::ThreadPool>,
    /// See [`HybridTable::set_after_pin_sample`].
    #[cfg(test)]
    after_pin_sample: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    /// See [`HybridTable::set_naive_pin`].
    #[cfg(test)]
    naive_pin: AtomicBool,
    /// See [`HybridTable::pause_after_member`].
    #[cfg(test)]
    insert_member_pause: Mutex<Option<InsertMemberPause>>,
    /// Test-only: fail `insert_published` after staging the group containing
    /// this staged member index (0-based), before `Transaction::commit`.
    #[cfg(test)]
    fail_insert_member: AtomicU64,
    /// Test-only: wait until this many shard groups have staged before failing.
    #[cfg(test)]
    fail_after_staged_groups: AtomicUsize,
    /// Test-only: number of shard groups staged in the current failure run.
    #[cfg(test)]
    staged_insert_groups: AtomicUsize,
    /// Test-only: panic `insert_published` after staging the group containing
    /// this staged member index (0-based), before `Transaction::commit`.
    #[cfg(test)]
    panic_insert_member: AtomicU64,
    /// Test-only: number of shard-group tasks executed through `commit_pool`.
    #[cfg(test)]
    commit_pool_tasks: AtomicUsize,
}

impl HybridTable {
    /// [`Self::open_with_region`] over the control region stored in `dir`.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_with_partitions(
        dir: &Path,
        shape: Arc<KeyShape>,
        config: &HybridIndexConfig,
        cuts: CutSources,
        metrics: Arc<Metrics>,
        partitions: &[u32],
        retained_streams: &[(u32, u64)],
    ) -> Result<Self, LocalDbError> {
        let region = HybridRegionStore::read(&dir.join(CONTROL_REGION_FILE))?;
        Self::open_with_region(
            dir,
            shape,
            config,
            cuts,
            metrics,
            partitions,
            retained_streams,
            region,
        )
    }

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
    /// above every earlier-generation batch (A17). The first snapshot therefore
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
        let index_wal = Wal::open_with_background_health(
            dir,
            native_config.wal_layout(WalKind::Index),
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
        // Built exactly as native `Db::open` builds it: one cache over the
        // index WAL, reachability and whole-frame reads from the same `Wal`.
        let index_blob_cache = config.index_blob_cache_bytes.map(|max_bytes| {
            let reachable_indexes = index_wal.clone();
            let frame_indexes = index_wal.clone();
            Arc::new(IndexBlobCache::new(
                max_bytes,
                config.index_blob_cache_min_bytes,
                Box::new(move |position| reachable_indexes.is_reachable(position)),
                Box::new(move |position| {
                    let (_, payload) = frame_indexes.read(position)?;
                    let Some(payload) = payload else {
                        return Ok(None);
                    };
                    let tag_start = crate::db::WalEntry::INDEX_PREFIX_SIZE;
                    let tag_end = tag_start + BLOB_TAG_LEN;
                    if payload.len() < tag_end {
                        return Err(crate::wal::WalError::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "index blob is shorter than its V5 format tag",
                        )));
                    }
                    validate_blob_tag(
                        &payload[tag_start..tag_end],
                        <VersionPosition as crate::wal::position::IndexPosition>::LENGTH,
                    )
                    .map_err(|error| {
                        crate::wal::WalError::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            error.to_string(),
                        ))
                    })?;
                    // The cache strips the 2-byte WAL entry prefix from this
                    // slice, so returning bytes from `BLOB_TAG_LEN` leaves the
                    // last 2 tag bytes as that prefix and lands on the body.
                    Ok(Some(payload.slice(BLOB_TAG_LEN..)))
                }),
                &metrics,
            ))
        });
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
        let commit_pool = if config.commit_pool_size > 0 {
            Some(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(config.commit_pool_size)
                    .thread_name(|idx| format!("commit-pool-{}", idx))
                    .build()
                    .map_err(|error| {
                        LocalDbError::new(format!("build hybrid commit pool: {error}"))
                    })?,
            )
        } else {
            None
        };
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
        let opened_fronts = region
            .as_ref()
            .map(|region| region.streams.clone())
            .unwrap_or_default();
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
        let stored_cell_bytes = region
            .as_ref()
            .map(|region| region.cell_bytes.clone())
            .unwrap_or_default();
        let stored_byte_counter = region.as_ref().map_or(0, |region| region.byte_counter);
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
            contexts,
            loader,
            table,
            region: Mutex::new(region_store),
            locations,
            opened_fronts,
            opened_cut,
            opened_published_floor,
            opened_stored_head,
            region_loaded: region.is_some(),
            region_load_ns,
            pass: Mutex::new(()),
            #[cfg(test)]
            pass_pause: Mutex::new(None),
            cuts,
            allocation,
            health,
            streams: OnceLock::new(),
            latch_deferrals: AtomicU64::new(0),
            drop_cells_floor: CutFront::new(<BatchVersion as IndexCut>::NONE),
            relocation_floor: CutFront::new(<BatchVersion as IndexCut>::NONE),
            older_rows_without_end: AtomicU64::new(0),
            writers_busy: AtomicBool::new(false),
            #[cfg(test)]
            save_pace_test: Mutex::new(None),
            pending_promotion_threads: (0..config.num_pending_promotion_threads.max(1))
                .map(|_| OnceLock::new())
                .collect(),
            flat_promotion_thread: OnceLock::new(),
            pending_flag_offsets: pending_flag_offsets.into_boxed_slice(),
            pending_flags,
            pending_queues,
            commit_pool,
            #[cfg(test)]
            after_pin_sample: Mutex::new(None),
            #[cfg(test)]
            naive_pin: AtomicBool::new(false),
            #[cfg(test)]
            insert_member_pause: Mutex::new(None),
            #[cfg(test)]
            fail_insert_member: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            fail_after_staged_groups: AtomicUsize::new(0),
            #[cfg(test)]
            staged_insert_groups: AtomicUsize::new(0),
            #[cfg(test)]
            panic_insert_member: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            commit_pool_tasks: AtomicUsize::new(0),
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
        let num_shards = inner.pending_promotion_threads.len();
        for shard_idx in 0..num_shards {
            let handle =
                start_pending_promotion_job(Arc::downgrade(&inner), shard_idx, num_shards)?;
            inner.pending_promotion_threads[shard_idx]
                .set(handle.thread().clone())
                .map_err(|_| LocalDbError::new("pending-promotion thread registered twice"))?;
        }
        Ok(Self { inner })
    }

    /// Starts the flat-promotion thread. The opener calls it after recovery, as
    /// native `Db::open` does: a pass can request an async flush of a cell, and
    /// the replay spill flushes that cell itself and asserts that none runs.
    pub(crate) fn start_flat_promotion(&self) -> Result<(), LocalDbError> {
        let handle = start_flat_promotion_job(Arc::downgrade(&self.inner))?;
        self.inner
            .flat_promotion_thread
            .set(handle.thread().clone())
            .map_err(|_| LocalDbError::new("flat-promotion thread registered twice"))
    }

    /// Opens an index-only table (no owner streams), for unit tests.
    #[cfg(test)]
    pub(crate) fn open(
        dir: &Path,
        shape: Arc<KeyShape>,
        config: &HybridIndexConfig,
        cuts: CutSources,
        metrics: Arc<Metrics>,
        partitions: &[u32],
    ) -> Result<Self, LocalDbError> {
        Self::open_with_partitions(dir, shape, config, cuts, metrics, partitions, &[])
    }

    /// One native snapshot pass (the cadence thread's call). `older` names every
    /// retained older generation; the stored region keeps a row for each.
    /// `durable_ends` bounds the replay front of each owner's serving stream.
    pub(crate) fn snapshot_with(
        &self,
        older: &[OlderStream],
        durable_ends: &[(u32, &AtomicU64)],
        durable: impl FnOnce(BatchVersion) -> Result<bool, LocalDbError>,
    ) -> Result<StoredSnapshot, LocalDbError> {
        self.check_background_health()?;
        snapshot::rebuild_control_region(self, false, None, older, durable_ends, durable)
    }

    /// [`Self::snapshot_with`] for an index-only table, which has no older
    /// generation.
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Result<StoredSnapshot, LocalDbError> {
        self.snapshot_with(&[], &[], |_| Ok(true))
    }

    /// A snapshot that must cover the relocation pass's scan cut `q` (A22/A23).
    ///
    /// Relocation re-points *old* versions, so the head does not move and the
    /// ordinary pass is a no-op on an idle database or under a held checkpoint,
    /// forever. The forced pass re-writes the region at the stored head after
    /// flushing the dirty cells behind `q`, those holding an unwritten re-point
    /// and those past the unload threshold: native
    /// `rebuild_control_region_from(stripe_end.max(..))`, where the cut stays
    /// and the blob content changes. It stores nothing when
    /// its cut is below the stored cut or a re-point is in no blob. The flush
    /// clamp is `last_processed_at_capture`; a `q` above it cannot be covered
    /// (promotion would pass a held cut), so the caller defers.
    pub(crate) fn snapshot_for_relocation_with(
        &self,
        q: BatchVersion,
        pace: Option<&PaceSignals<'_>>,
        older: &[OlderStream],
        durable_ends: &[(u32, &AtomicU64)],
        durable: impl FnOnce(BatchVersion) -> Result<bool, LocalDbError>,
    ) -> Result<StoredSnapshot, LocalDbError> {
        self.check_background_health()?;
        let promotion_cut = self.last_processed();
        if q > promotion_cut {
            return Ok(StoredSnapshot {
                cut: self.stored_cut(),
                stored: false,
                forced: false,
                promotion_cut,
                replay_from: snapshot::stored_serving_replay_from(self),
            });
        }
        snapshot::rebuild_control_region_for_scan(
            self,
            q,
            pace,
            promotion_cut,
            older,
            durable_ends,
            durable,
        )
    }

    /// [`Self::snapshot_for_relocation_with`] for an index-only table.
    #[cfg(test)]
    pub(crate) fn snapshot_for_relocation(
        &self,
        q: BatchVersion,
    ) -> Result<StoredSnapshot, LocalDbError> {
        self.snapshot_for_relocation_with(q, None, &[], &[], |_| Ok(true))
    }
}

/// The byte targets of a relocation chunk as `(location ID, exclusive end)`,
/// sorted, so each index entry is judged against its own stream by a binary
/// search: offsets of different owner WALs have no shared order.
pub(crate) struct RelocationTargets(Vec<(u32, u64)>);

impl RelocationTargets {
    /// Resolves `(partition, generation, exclusive byte end)` targets. A target
    /// stream with no location row cannot hold any indexed position, so it
    /// matches nothing and is skipped.
    pub(crate) fn resolve(locations: &LocationTable, targets: &[(u32, u64, u64)]) -> Self {
        Self::new(
            targets
                .iter()
                .filter_map(|&(partition, generation, end)| {
                    locations
                        .location_id(partition, generation)
                        .map(|id| (id, end))
                })
                .collect(),
        )
    }

    pub(crate) fn new(mut targets: Vec<(u32, u64)>) -> Self {
        targets.sort_unstable();
        Self(targets)
    }

    /// Whether `position` lies below the exclusive target of its own stream.
    pub(crate) fn below(&self, position: &VersionPosition) -> bool {
        let entry = (position.location_id(), position.offset());
        // The first target past the entry: of its stream, the entry is below.
        let at = self.0.partition_point(|&target| target <= entry);
        self.0.get(at).is_some_and(|&(id, _)| id == entry.0)
    }
}

/// One relocation operation on a cell: native's two filter-driven flush kinds
/// (`RelocationFlush::Updates` for a copied survivor, `RelocationFlush::Cutoff`
/// for a filtered keyspace).
pub(crate) enum RelocationApply<'a> {
    /// Compare-and-set re-point of the entries a pass copied, on their exact
    /// scanned positions.
    Repoint(&'a [(Bytes, VersionPosition, VersionPosition)]),
    /// Drop every live entry of this cell below `targets`, the cutoff a
    /// filtered keyspace takes.
    ///
    /// Only entries the cell holds in memory are dropped: native's cutoff
    /// prunes the L0 it rebuilds (`flusher.rs` `handle_command`,
    /// `RelocationFlush::Cutoff`) and never a deeper level. A key that lives
    /// only in a promoted L1 blob keeps its entry, which reads absent once its
    /// file is deleted and leaves at the next promotion, as natively.
    Drop,
}

impl TableInner {
    /// Seeds the per-cell byte positions and the byte counter from the region
    /// this open loaded (A26).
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

    /// Attaches the coordinator's owner drain lanes; once per open, before the
    /// database is handed to a caller, so the first snapshot can drain.
    pub(crate) fn attach_stream_controls(&self, streams: StreamControls) {
        // A second attach is a programming error, not a state to merge.
        // The `set` must run in release builds too, so it is not inside the assert.
        let attached = self.streams.set(streams).is_ok();
        debug_assert!(attached, "owner lanes attached twice");
    }

    /// The single-flight lock of the snapshot pass.
    pub(crate) fn pass_lock(&self) -> &Mutex<()> {
        &self.pass
    }

    /// Test hook: park the next pass after it chose its head. Returns
    /// (entered, resume).
    #[cfg(test)]
    pub(crate) fn pause_next_pass(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, started) = std::sync::mpsc::sync_channel(1);
        let (resume, released) = std::sync::mpsc::sync_channel(1);
        *self.pass_pause.lock() = Some((entered, released));
        (started, resume)
    }

    /// Test-only: park the batch insert after staging shard group
    /// `group_ordinal`, before `Transaction::commit`. Returns the entered and
    /// resume channels; dropping `resume` unblocks the insert.
    #[cfg(test)]
    pub(crate) fn pause_after_member(
        &self,
        member: usize,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, started) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.insert_member_pause.lock() = Some((member, entered, released));
        (started, resume)
    }

    #[cfg(test)]
    pub(crate) fn fail_insert_at_member(&self, member: usize) {
        self.fail_insert_member
            .store(member as u64, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn fail_insert_after_staged_groups(&self, groups: usize) {
        self.staged_insert_groups.store(0, Ordering::SeqCst);
        self.fail_after_staged_groups
            .store(groups, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn panic_insert_at_member(&self, member: usize) {
        self.panic_insert_member
            .store(member as u64, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn commit_pool_task_count(&self) -> usize {
        self.commit_pool_tasks.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn run_insert_member_pause(&self, member: usize) {
        let pause = {
            let mut slot = self.insert_member_pause.lock();
            if slot.as_ref().is_some_and(|(at, _, _)| *at == member) {
                slot.take()
            } else {
                None
            }
        };
        if let Some((_, entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.recv_timeout(std::time::Duration::from_secs(120));
        }
    }

    #[cfg(test)]
    pub(crate) fn run_pass_pause(&self) {
        let pause = self.pass_pause.lock().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.recv_timeout(std::time::Duration::from_secs(120));
        }
    }

    /// The cut the stored region names.
    pub(crate) fn stored_cut(&self) -> BatchVersion {
        self.region.lock().last_position()
    }

    /// The cut the next store may name: `max(previous, min(applied,
    /// lowest held latch))` (A9), where `previous` is `self.stored_cut()`, the
    /// cut the stored control region names. Never moves back, so a checkpoint
    /// held below the region cut only makes the store a no-op.
    pub(crate) fn stored_target(&self) -> BatchVersion {
        next_stored_target(
            self.stored_cut(),
            self.cuts.applied(),
            self.cuts.lowest_held(),
        )
    }

    /// The native flush frontier: `min(applied, held latch)` (I2/I6).
    pub(crate) fn last_processed(&self) -> BatchVersion {
        self.loader.last_processed()
    }

    /// The publication watermark, native `current`.
    pub(crate) fn current(&self) -> BatchVersion {
        self.loader.current()
    }

    /// The cut a live point or batch read resolves at: [`LIVE_CUT`], which
    /// admits every inserted entry of every epoch (a position's epoch is its
    /// fencing generation, far below the maximum). A committed pending batch
    /// becomes visible at `Transaction` commit, never member by member.
    pub(crate) fn live_cut(&self) -> BatchVersion {
        LIVE_CUT
    }

    /// The index lookup behind [`Self::get_value`], for a caller that has
    /// reduced the key, so that a read hashes a hashed key once.
    pub(crate) fn resolve_value(
        &self,
        ks: KeySpace,
        reduced: &[u8],
        cut: BatchVersion,
    ) -> Result<Option<ResolvedValue>, LocalDbError> {
        self.resolve_value_stamped(ks, reduced, cut, None)
    }

    /// [`Self::resolve_value`] that also puts into `stamp` what a refill of
    /// the answered position needs, when the keyspace has a value cache and a
    /// live read walks the on-disk index for it.
    ///
    /// A `cut` other than [`LIVE_CUT`] must be held by a latch
    /// ([`Self::pin_checkpoint`]): an overwrite drops the versions no held or
    /// later cut reads.
    pub(crate) fn resolve_value_stamped(
        &self,
        ks: KeySpace,
        reduced: &[u8],
        cut: BatchVersion,
        stamp: Option<&mut LevelStamp>,
    ) -> Result<Option<ResolvedValue>, LocalDbError> {
        let context = self.contexts.ks_context(ks);
        // A live read takes native's order: the value cache first, then the
        // index. Every applied entry is below `LIVE_CUT`, so the cut-checked
        // lookup would name the same value and only probe the index first.
        let found = if cut == LIVE_CUT {
            let stamp = stamp.filter(|_| context.ks_config.value_cache_size().is_some());
            self.table
                .get_stamped(context, reduced, self.loader.as_ref(), stamp)?
        } else {
            self.table
                .get_checkpoint_cached(context, reduced, cut, self.loader.as_ref())?
        };
        match found {
            GetResult::WalPosition(position) => Ok(position
                .is_valid()
                .then_some(ResolvedValue::Position(position))),
            GetResult::NotFound => Ok(None),
            GetResult::Value(full_key, value) => {
                Ok(Some(ResolvedValue::Resident { full_key, value }))
            }
        }
    }

    /// Pins the current publication cut as a read view (native `DbCheckpoint`).
    ///
    /// The cut is the publication watermark, which is monotone and advances only
    /// after every member of every batch below it is inserted: a committed
    /// prefix, so no wait is needed. A latch must be in the flush frontier's
    /// minimum for the whole interval in which a flusher could promote past the
    /// cut, so the pin latches low first:
    ///
    /// 1. latch `NONE`: from here every frontier a flusher computes is `<= NONE`
    ///    (it can only no-op, A11);
    /// 2. sample the publication watermark: it is `>=` every frontier computed
    ///    before step 1, because those are `<= applied <= published` at their
    ///    instant and `published` is monotone;
    /// 3. install the real latch at the sample **before** releasing the low
    ///    one, so there is never an instant with no latch in the minimum.
    ///
    /// Latching the sample after taking it would leave a window in which a
    /// flusher saw `applied > cut` and no latch, promoted past `cut`, and folded
    /// the version this view must still read. Sampling `last_processed()`
    /// instead is wrong for the same reason.
    pub(crate) fn pin_checkpoint(&self) -> (BatchVersion, CutLatch) {
        // Test-only mutation: skip the low latch, i.e. the naive
        // sample-then-latch order, so a negative control can run production code.
        #[cfg(test)]
        let low = (!self.naive_pin.load(std::sync::atomic::Ordering::Relaxed))
            .then(|| self.cuts.pin_cut(<BatchVersion as IndexCut>::NONE));
        #[cfg(not(test))]
        let low = self.cuts.pin_cut(<BatchVersion as IndexCut>::NONE);
        // `pin_cut` ends with a SeqCst fence after storing the latch, so this
        // sample cannot be satisfied from before the latch became visible; the
        // flusher's `last_processed` fences the same way before it reads the
        // latch (`CutLatches::publish_min`).
        let cut = self.current();
        #[cfg(test)]
        self.run_after_pin_sample();
        let latch = self.cuts.pin_cut(cut);
        drop(low);
        (cut, latch)
    }

    /// Test hook run between the publication sample and the real latch of
    /// [`Self::pin_checkpoint`], where a concurrent flusher would act.
    #[cfg(test)]
    pub(crate) fn set_after_pin_sample(&self, hook: Box<dyn Fn() + Send + Sync>) {
        *self.after_pin_sample.lock() = Some(hook);
    }

    /// Test-only: make [`Self::pin_checkpoint`] use the naive order (no low
    /// latch), the mutation the interleaving tests must catch.
    #[cfg(test)]
    pub(crate) fn set_naive_pin(&self) {
        self.naive_pin
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    fn run_after_pin_sample(&self) {
        if let Some(hook) = &*self.after_pin_sample.lock() {
            hook();
        }
    }

    /// Pins `cut`, clamping promotion for as long as the latch lives (I6).
    #[cfg(test)]
    pub(crate) fn pin_cut(&self, cut: BatchVersion) -> CutLatch {
        self.cuts.pin_cut(cut)
    }

    /// The monotone value-byte counter, native's `wal_writer.position()` in the
    /// byte cadence (A26/A27).
    pub(crate) fn value_bytes(&self) -> u64 {
        self.cuts.bytes()
    }

    /// Takes one sample of the writer signal for paced cleanup saves.
    pub(crate) fn sample_writer_load(&self, load: &mut WriterLoad) {
        let busy = load.sample(Instant::now(), self.value_bytes());
        self.writers_busy.store(busy, Ordering::Relaxed);
    }

    pub(crate) fn writers_busy(&self) -> bool {
        self.writers_busy.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn save_pace_test(&self) -> parking_lot::MutexGuard<'_, Option<SavePaceTest>> {
        self.save_pace_test.lock()
    }

    #[cfg(test)]
    pub(crate) fn index_value_bytes(&self) -> u64 {
        self.cuts.bytes()
    }

    /// Summed byte tail over the serving owner streams, in the same unit as
    /// each stored stream row's `replay_from`.
    pub(crate) fn owner_stream_tail_bytes(&self) -> u64 {
        self.allocation.tail_bytes()
    }

    pub(crate) fn loader(&self) -> &HybridLoader {
        &self.loader
    }

    pub(crate) fn large_table(&self) -> &LargeTable<VersionPosition> {
        &self.table
    }

    /// Cold snapshot of the coordinator index's logical memory gauges,
    /// refreshed only when its interval elapsed and the reporter is enabled.
    pub(crate) fn report_memory_stats_if_due(&self) -> Option<crate::large_table::MemorySnapshot> {
        self.table.report_memory_stats_if_due()
    }

    pub(crate) fn config(&self) -> &HybridIndexConfig {
        &self.config
    }

    pub(crate) fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    pub(crate) fn shape(&self) -> &KeyShape {
        &self.shape
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn contexts(&self) -> &KsContextVec {
        &self.contexts
    }

    pub(crate) fn ks_desc(&self, ks: KeySpace) -> &KeySpaceDesc {
        &self.contexts.ks_context(ks).ks_config
    }

    fn mark_hybrid_dirty(&self, keyspace: KeySpace, mutex: usize) -> Option<usize> {
        let offset = *self.pending_flag_offsets.get(keyspace.as_usize())?;
        let flag = self.pending_flags.get(offset + mutex)?;
        if !flag.mark() {
            return None;
        }
        let shard = mutex % self.pending_queues.len();
        self.pending_queues[shard]
            .push((keyspace.as_usize(), mutex))
            .then_some(shard)
    }

    /// Whether [`HybridTable::start_flat_promotion`] ran.
    pub(super) fn flat_promotion_started(&self) -> bool {
        self.flat_promotion_thread.get().is_some()
    }

    /// Drains this promotion shard's hybrid queue and promotes every
    /// `(keyspace, mutex)` whose flag is still set. The queue lock is released
    /// before any row lock is taken.
    ///
    /// A promotion error is fatal: the worker calls `BackgroundHealth::record_error`,
    /// so `check_background_health` refuses every later mutation and snapshot. The
    /// database has stopped and a requeue is not needed.
    fn promote_dirty_queue(&self, shard_idx: usize, num_shards: usize) -> Result<(), LocalDbError> {
        self.table.fp.fp_promote_dirty_pending();
        debug_assert_eq!(num_shards, self.pending_queues.len());
        let Some(queue) = self.pending_queues.get(shard_idx) else {
            return Ok(());
        };
        let mut entries = Vec::new();
        queue.drain_into(&mut entries);
        for (ks_idx, mutex) in entries {
            let Some(offset) = self.pending_flag_offsets.get(ks_idx) else {
                continue;
            };
            let Some(flag) = self.pending_flags.get(offset + mutex) else {
                continue;
            };
            if flag.take() {
                self.table.promote_pending_shard(self, ks_idx, mutex)?;
            }
        }
        Ok(())
    }

    /// Cold: the snapshot pass is the only writer.
    pub(crate) fn region(&self) -> &Mutex<HybridRegionStore> {
        &self.region
    }

    /// The frozen location table shared by the index, the read path and
    /// relocation.
    pub(crate) fn locations(&self) -> &Arc<LocationTable> {
        &self.locations
    }

    /// The replay table the last store (or the region loaded at open) named.
    pub(crate) fn stored_fronts(&self) -> Vec<StreamFront> {
        self.region.lock().stream_fronts().to_vec()
    }

    /// The replay table the region loaded at open named, for recovery.
    pub(crate) fn opened_fronts(&self) -> &[StreamFront] {
        &self.opened_fronts
    }

    /// The cut of the region loaded at open: every batch below it is in the
    /// stored blobs, so recovery replay applies none (`replay::replay_into`).
    pub(crate) fn opened_cut(&self) -> BatchVersion {
        self.opened_cut
    }

    /// The exclusive published floor stored with the opened region.
    pub(crate) fn opened_published_floor(&self) -> BatchVersion {
        self.opened_published_floor
    }

    /// The `stored_head` of the region loaded at open (`{0, 0}` without one).
    pub(crate) fn opened_stored_head(&self) -> BatchVersion {
        self.opened_stored_head
    }

    /// A stored control region was loaded at open.
    pub(crate) fn region_loaded(&self) -> bool {
        self.region_loaded
    }

    /// Time to read and validate the control region at open, in nanoseconds.
    pub(crate) fn region_load_ns(&self) -> u64 {
        self.region_load_ns
    }

    /// The per-stream allocation view shared with the owner workers.
    pub(crate) fn allocation(&self) -> &Arc<AllocationView> {
        &self.allocation
    }

    pub(crate) fn cuts(&self) -> &CutSources {
        &self.cuts
    }

    /// The serving generation's rows of the replay table the next store writes
    /// (I3/I4); the snapshot pass adds one row per retained older generation
    /// (`snapshot::region_rows`).
    ///
    /// Each stream's front is the minimum of its oldest unapplied offset and its
    /// published tail, so every allocated extent is covered; a stream nothing was
    /// allocated on reports its tail.
    pub(crate) fn stream_fronts(&self) -> Vec<StreamFront> {
        self.allocation.fronts()
    }

    /// Drains every owner stream up to `target` and waits for each ack.
    ///
    /// One cold request per real store. A worker that already failed drops its
    /// acknowledgement, which surfaces as an error instead of covering a queue
    /// that never drained. An index-only table has no owner stream.
    pub(crate) fn drain_owner_streams(&self, target: BatchVersion) -> Result<(), LocalDbError> {
        match self.streams.get() {
            Some(streams) => streams.drain_to(target),
            None => Ok(()),
        }
    }

    /// Rejects a control region naming a partition this database does not have.
    pub(crate) fn validate_partitions(&self, configured: &[u32]) -> Result<(), LocalDbError> {
        match self
            .opened_fronts
            .iter()
            .find(|front| !configured.contains(&front.partition))
        {
            Some(front) => Err(LocalDbError::new(format!(
                "control region names owner partition {} which this database does not configure",
                front.partition
            ))),
            None => Ok(()),
        }
    }

    /// The index position of `key` as of `cut`, or `None`.
    ///
    /// A cut is exclusive: it must be above the version being read. A delete is
    /// answered by the index itself, which collapses a removed entry to
    /// `INVALID`, so a returned position is always a live put.
    ///
    /// A keyspace with a value cache (`value_cache_size`) can answer from the
    /// native per-cell LRU instead of a position; callers that read values use
    /// [`Self::get_value`], which carries both answers. This method is for the
    /// index-position callers of the test suites, and reports the LRU answer as
    /// an error rather than a wrong position.
    #[cfg(test)]
    pub(crate) fn get(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
    ) -> Result<Option<VersionPosition>, LocalDbError> {
        match self.get_value(ks, key, cut)? {
            Some(ResolvedValue::Position(position)) => Ok(Some(position)),
            Some(ResolvedValue::Resident { .. }) => Err(LocalDbError::new(format!(
                "hybrid index answered from the value cache; {} needs the member position",
                self.ks_desc(ks).name()
            ))),
            None => Ok(None),
        }
    }

    /// What the index answers for `key` as of `cut`: a position to fetch, or
    /// the value already resident in the native per-cell LRU.
    ///
    /// The LRU is the native [`LargeTable`] cache, unchanged: it is filled at
    /// publication and by the read refill, bounded per cell by the keyspace's
    /// `value_cache_size`, and consulted by `LargeTable::get_checkpoint` only
    /// when the key's as-of position is also its latest. `value_cache_size = 0`
    /// allocates no LRU, so a position is always returned.
    ///
    /// A live read (the cut [`Self::live_cut`] returns) is native
    /// `LargeTable::get`: it applies committed pending entries, then answers
    /// from the LRU before it reads the index. The LRU holds only the value of
    /// a key's newest applied write: publication skips a stale insert, a
    /// remove, a relocation-filter drop and a range drop evict, and a refill
    /// installs only the latest position. A committed batch becomes visible at
    /// one `Transaction::commit`, so the read sees the batch whole or not at
    /// all. A cut read (a held checkpoint, a snapshot walk, a relocation view)
    /// also applies committed pending entries, filters by its cut and serves
    /// the LRU only when the key is unchanged below it.
    #[cfg(test)]
    pub(crate) fn get_value(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
    ) -> Result<Option<ResolvedValue>, LocalDbError> {
        let reduced = self.contexts.ks_context(ks).ks_config.reduce_key(key);
        self.resolve_value(ks, &reduced, cut)
    }

    /// Installs a value the coordinator just fetched from its owner into the
    /// native per-cell LRU, exactly as native `Db::get` does after a WAL record
    /// read.
    ///
    /// `reduced` is the index key the LRU is keyed by; `position` is the member
    /// position the fetch resolved; `full_key` is the key the member carries,
    /// which a reducing keyspace compares before serving it. A keyspace without
    /// a value cache has no LRU and this is a no-op.
    ///
    /// Only a position that is still the key's latest fills the LRU
    /// ([`LargeTable::refill_lru`]): a remote fetch can outlive a publication
    /// that supersedes it, and the cut check serves a resident value on the
    /// premise that it is the key's latest.
    pub(crate) fn refill_value(
        &self,
        ks: KeySpace,
        reduced: Bytes,
        position: VersionPosition,
        full_key: Bytes,
        value: Bytes,
    ) {
        self.refill_resolved(ks, reduced, position, &LevelStamp::new(), full_key, value);
    }

    /// [`Self::refill_value`] with the stamp [`Self::resolve_value_stamped`]
    /// took, which also lets a key that only the on-disk index holds fill the
    /// cache, as native's read does.
    pub(crate) fn refill_resolved(
        &self,
        ks: KeySpace,
        reduced: Bytes,
        position: VersionPosition,
        stamp: &LevelStamp,
        full_key: Bytes,
        value: Bytes,
    ) {
        let context = self.contexts.ks_context(ks);
        self.table.refill_lru(
            context,
            reduced,
            (position, stamp),
            full_key,
            value,
            self.loader.as_ref(),
        );
    }

    /// The next index entry of a cell, as of `cut` when one is given.
    ///
    /// Index level only: the caller resolves a position through the value path
    /// and advances past an entry its owner no longer holds, exactly as native
    /// `Db::next_entry` does after a failed record read. An unlatched live walk
    /// (`cut: None`) also consults the native per-cell value LRU, as native
    /// `Db::next_entry` does, and yields the resident value instead of a
    /// position; a latched walk (`cut: Some`) never consults it, as native
    /// `DbCheckpoint::next_entry` never does.
    #[allow(
        clippy::too_many_arguments,
        reason = "mirrors native `LargeTable::next_entry`, which takes the same list plus the loader"
    )]
    pub(crate) fn next_entry(
        &self,
        ks: KeySpace,
        cell: CellId,
        prev_key: Option<Bytes>,
        end_cell_exclusive: &Option<CellId>,
        reverse: bool,
        cache: &mut IndexIterCaches,
        cut: Option<BatchVersion>,
    ) -> Result<Option<IteratorResult<ResolvedValue>>, LocalDbError> {
        let context = self.contexts.ks_context(ks);
        let Some(result) = self.table.next_entry(
            context,
            cell,
            prev_key,
            self.loader.as_ref(),
            end_cell_exclusive,
            reverse,
            cache,
            cut,
        )?
        else {
            return Ok(None);
        };
        let value = match result.value {
            GetResult::WalPosition(position) => ResolvedValue::Position(position),
            GetResult::Value(full_key, value) => ResolvedValue::Resident { full_key, value },
            GetResult::NotFound => {
                return Err(LocalDbError::new(
                    "native index walk returned an entry without a position",
                ));
            }
        };
        Ok(Some(IteratorResult {
            cell: result.cell,
            key: result.key,
            value,
        }))
    }

    /// The next cell of a keyspace, in walk order.
    pub(crate) fn next_cell(
        &self,
        ks: &KeySpaceDesc,
        cell: &CellId,
        reverse: bool,
    ) -> Option<CellId> {
        let context = self.contexts.ks_context(ks.id());
        self.table.next_cell(context, cell, reverse)
    }

    /// The view of one cell at the relocation scan cut `q` (A22/A23).
    ///
    /// **Guarantee: the view shows every entry at or above `q`, not the prefix
    /// `q`.** An earlier flush may already have promoted entries newer than `q`
    /// into a flat or on-disk level. A latch at `q`, held for this read, keeps
    /// the overlay filter (`retain_processed(q)`) and the on-disk levels on the
    /// same prefix for every version below `q`.
    ///
    /// Nothing is held after the read, as native holds nothing between its read
    /// and its re-point (paper 4.4). `relocation_apply` re-points only by a
    /// `same_physical` compare-and-set against the position read here, on that
    /// version of the key, in whatever level a flush moved it to; a newer write
    /// is left alone. A flush in between drops only superseded versions no held
    /// cut reads, which the compare misses.
    pub(crate) fn relocation_view(
        &self,
        ks: KeySpace,
        cell: &CellId,
        q: BatchVersion,
    ) -> Result<IndexTable<VersionPosition>, LocalDbError> {
        self.check_background_health()?;
        let _latch = self.cuts.pin_cut(q);
        let context = self.contexts.ks_context(ks);
        Ok(self
            .table
            .get_index_for_cell(context, cell, self.loader.as_ref(), q)?
            .map(|view| view.into_table(context))
            .unwrap_or_default())
    }

    /// Writes the re-points of `cell` to the index, as native relocation does
    /// during its copy (`relocation/mod.rs` `relocate_stripe`). A failed index
    /// write panics, as on a flusher thread, and stops the database.
    pub(crate) fn flush_repointed_cell(
        &self,
        ks: KeySpace,
        cell: &CellId,
    ) -> Result<(), LocalDbError> {
        self.check_background_health()?;
        let context = self.contexts.ks_context(ks);
        // `self` as the loader, as a flusher thread has it: it knows which
        // entries were reclaimed.
        let dropped = self
            .health
            .run(BackgroundThread::Relocator, || {
                self.table.flush_repointed_cell(context, cell, self)
            })
            .map_err(|error| match error {
                CellUpdateError::Background(error) => {
                    LocalDbError::new(format!("relocation flush: {error:?}"))
                }
                CellUpdateError::Loader(error) => error,
            })?;
        self.loader.retire_index_blobs(&dropped);
        Ok(())
    }

    /// Applies one chunk of a relocation pass to a cell's in-memory index.
    ///
    /// `targets` are `(partition, generation, exclusive byte end)`: an entry is
    /// *below its target* iff its address is in that stream and before the end,
    /// so each entry is judged by its own stream (a single cut would drop live
    /// entries of a higher-target stream and keep dead ones of a lower one).
    ///
    /// * Re-point: the version of a listed key that is `same_physical` with the
    ///   expected one and below its target takes the new address, also under
    ///   newer writes (a held cut still reads it). The logical version never
    ///   changes and the kind is preserved.
    /// * Drop ([`RelocationApply::Drop`]): every live in-memory entry below
    ///   its target leaves the index at every read cut, as native's cutoff
    ///   `retain_above_position` does. The key's other versions below its
    ///   target go with it, and one tombstone at the dropped live position
    ///   keeps a deeper level from resurfacing the key.
    ///
    /// A stale expectation is skipped, never forced: a newer overwrite keeps
    /// its own position. The cell is only marked for flush when something
    /// changed; the next covering store persists it.
    ///
    /// Before the compare-and-set, on-disk L1 data is consulted only for
    /// below-target keys absent from the in-memory table and the L0 blob. All
    /// blobs are read without the row lock:
    ///
    /// * Unsharded cell: loads `levels.l1()` once and merges the fresher live
    ///   table on top, so a post-promote `[INVALID, L1]` cell is re-pointed
    ///   instead of skipped.
    /// * Sharded cell: uses [`IndexLevels::shard_for`] to load only the shards
    ///   owning missing keys (at most once per shard, one shard in memory at a
    ///   time) and lifts only re-pointed entries into `index`, matching native
    ///   `flusher.rs` `lift_shard_entries`. Untouched shards are never read and
    ///   never copied into live `index`; `RelocationApply::Drop` scans `index`
    ///   (L0 plus overlay) alone.
    pub(crate) fn relocation_apply(
        &self,
        ks: KeySpace,
        cell: &CellId,
        mode: RelocationApply<'_>,
        targets: &[(u32, u64, u64)],
    ) -> Result<(), LocalDbError> {
        self.check_background_health()?;
        let (updates, drop_entries) = match mode {
            RelocationApply::Repoint(updates) => (updates, false),
            RelocationApply::Drop => (&[][..], true),
        };
        // Resolved once per chunk: the per-entry comparison needs no table
        // lookup.
        let resolved_targets = RelocationTargets::resolve(&self.locations, targets);
        let below_target = |position: VersionPosition| resolved_targets.below(&position);
        let context = self.contexts.ks_context(ks);
        let loader = self.loader.as_ref();
        // Whether an entry is the value the pass copied for `expected`.
        let is_expected = |tagged, expected: &VersionPosition| {
            let (current, kind) = VersionPosition::untag(tagged);
            kind != IndexEntryKind::Removed
                && current.same_physical(expected)
                && below_target(current)
        };
        // Re-points the version the pass copied wherever memory holds it. It is
        // the value as of the scan cut, so it need not be the latest: a held
        // checkpoint resolves it under a newer write, as native's flush
        // re-points its as-of entry. `moved` is the highest version re-pointed
        // or dropped.
        let apply_in_index = |index: &mut IndexTable<VersionPosition>,
                              key: &[u8],
                              expected: &VersionPosition,
                              new: &VersionPosition,
                              moved: &mut Option<BatchVersion>| {
            index.update_version(
                key,
                |tagged| is_expected(tagged, expected),
                |tagged| {
                    let kind = VersionPosition::untag(*tagged).1;
                    *tagged = new.tag(kind);
                    *moved = (*moved).max(Some(expected.batch()));
                },
            )
        };
        self.table
            .update_cell_index_with_cleanup(
                context,
                cell,
                loader,
                // Under the row lock: the re-points whose key a level below L0
                // may hold, and the read of those levels.
                |index, levels| {
                    if !levels.is_sharded() && levels.l1().is_none() {
                        return None;
                    }
                    // A version below the flush frontier shadows the levels
                    // below L0 for every read cut; one above it does not, and
                    // a held cut reads the copied version from them. Native's
                    // flush draws the same line: it re-points the table without
                    // the writes above its frontier.
                    let frontier = Loader::last_processed(loader);
                    let mut missing: Vec<usize> = (0..updates.len())
                        .filter(|&at| {
                            let (key, expected, _) = &updates[at];
                            below_target(*expected)
                                && !index.holds_version(key, |tagged| is_expected(tagged, expected))
                                && index.get_at(key, frontier).is_none()
                        })
                        .collect();
                    if missing.is_empty() {
                        return None;
                    }
                    Some(
                        move |l0: Option<&IndexTable<VersionPosition>>, levels: &IndexLevels| {
                            // The L0 blob of an unloaded cell is fresher than
                            // the levels below it.
                            if let Some(l0) = l0 {
                                missing
                                    .retain(|&at| l0.get_update_position(&updates[at].0).is_none());
                            }
                            read_below_l0(loader, &context.ks_config, levels, updates, missing)
                        },
                    )
                },
                |index, _levels, below| {
                    let mut moved = None;
                    let rows = match below {
                        Some(BelowL0::L1(mut merged)) => {
                            // The live table is the fresher side: its L0 rows
                            // and its overlay win over an L1 entry for the key.
                            merged.merge_dirty_no_clean(index);
                            *index = merged;
                            Vec::new()
                        }
                        Some(BelowL0::Rows(rows)) => rows,
                        None => Vec::new(),
                    };
                    for (key, expected, new) in updates {
                        apply_in_index(index, key, expected, new, &mut moved);
                    }
                    for (at, current) in rows {
                        let (key, expected, new) = &updates[at];
                        // A write during the read, or an earlier re-point of
                        // the same key, may have put the version in the table.
                        if !apply_in_index(index, key, expected, new, &mut moved)
                            && current.same_physical(expected)
                            && below_target(current)
                            && !index.holds_flat(key)
                        {
                            // Shard blobs are deepest-level L1 (no tombstones):
                            // lift only the re-pointed entry so untouched shard
                            // rows stay out of live `index` and untouched shards
                            // are not rewritten on the next promote. Under a
                            // newer write it is ordered behind it, as the
                            // key's older version. A flat entry of another
                            // version is newer than the shard's and at or
                            // below every held cut, so nothing reads this one.
                            index.insert(key.clone(), *new);
                            moved = moved.max(Some(current.batch()));
                        }
                    }
                    let dropped = if drop_entries {
                        drop_index_rows_and_cached_values(index, &below_target, &mut moved)
                    } else {
                        Vec::new()
                    };
                    Ok(((dropped, moved), moved.is_some()))
                },
                |entry, (dropped, moved)| {
                    if let Some(version) = *moved {
                        entry.note_repoint(version);
                    }
                    for key in dropped {
                        entry.drop_cached_value(key);
                    }
                },
            )
            .map_err(|error| match error {
                CellUpdateError::Background(error) => {
                    LocalDbError::new(format!("relocation apply: {error:?}"))
                }
                CellUpdateError::Loader(error) => error,
            })?;
        Ok(())
    }

    /// Counts a cadence pass that stored nothing because a reader latch held the
    /// flush frontier below the stored head (never for an unmoved cut).
    pub(crate) fn record_snapshot_latch_deferral(&self) {
        // Relaxed: a diagnostic counter; no other memory is published by it.
        self.latch_deferrals.fetch_add(1, Ordering::Relaxed);
    }

    /// Total of [`Self::record_snapshot_latch_deferral`].
    pub(crate) fn snapshot_latch_deferrals(&self) -> u64 {
        self.latch_deferrals.load(Ordering::Relaxed)
    }

    /// Counts an older-generation row written without a known durable end.
    pub(crate) fn record_older_row_without_end(&self) {
        // Relaxed: a diagnostic counter; no other memory is published by it.
        self.older_rows_without_end.fetch_add(1, Ordering::Relaxed);
    }

    /// Total of [`Self::record_older_row_without_end`].
    pub(crate) fn older_rows_without_end(&self) -> u64 {
        self.older_rows_without_end.load(Ordering::Relaxed)
    }

    /// Whether a member of `mutations` lands in a cell of `first..=last` in
    /// `keyspace`, by the cell mapping of [`Self::insert_published`]. A range
    /// drop removes exactly those cells.
    pub(crate) fn touches_cells(
        &self,
        mutations: &[Mutation],
        keyspace: KeySpace,
        first: &CellId,
        last: &CellId,
    ) -> bool {
        mutations.iter().any(|mutation| {
            mutation.keyspace() == keyspace
                && mutation.point_key().is_some_and(|key| {
                    let config = &self.contexts.ks_context(keyspace).ks_config;
                    let cell = config.cell_id(&config.reduced_key_bytes(key.clone()));
                    *first <= cell && cell <= *last
                })
        })
    }

    /// Inserts one published batch's members and charges its bytes.
    ///
    /// A single-mutation batch follows native `Db::insert`: it calls
    /// `LargeTable::insert` / `remove` directly under the row lock, with no
    /// `Transaction`, pending entry or promotion wake. One key is atomic by
    /// itself, and `LargeTable::insert` already checks the flush threshold.
    ///
    /// A batch with two or more mutations stages every member in its cell's
    /// `PendingTable` under one row lock per `(keyspace, mutex)` group, then
    /// makes the whole batch visible with one `Transaction::commit`, exactly
    /// as native `Db::do_write_batch`. A live read promotes committed entries
    /// under its row lock, so it sees each batch whole or not at all; an
    /// uncommitted pending entry is invisible.
    ///
    /// A `Put` carries the value the batch wrote, so the native per-cell LRU is
    /// filled at the visibility point and only there: a batch that never
    /// published (an uncertain write) never reaches this call and
    /// leaves no resident value behind.
    pub(crate) fn insert_published(
        &self,
        mutations: &[PublishedMutation<'_>],
        value_bytes: u64,
    ) -> Result<(), LocalDbError> {
        self.insert_published_from(mutations, &[], value_bytes)
    }

    /// [`Self::insert_published`] with the writer's own mutation list, in the
    /// order of `mutations`, or empty. See [`index_key`].
    pub(crate) fn insert_published_from(
        &self,
        mutations: &[PublishedMutation<'_>],
        source: &[Mutation],
        value_bytes: u64,
    ) -> Result<(), LocalDbError> {
        self.check_background_health()?;
        // Refuse a construction bug before the first member lands: a half
        // inserted batch would be visible at the applied cut.
        if let Some(missing) = mutations
            .iter()
            .find(|mutation| mutation.kind == RecordKind::Put && mutation.value.is_none())
        {
            return Err(LocalDbError::new(format!(
                "published put of keyspace {} carries no resident value",
                self.contexts.ks_context(missing.keyspace).name()
            )));
        }
        self.cuts.add_bytes(value_bytes);
        if mutations.is_empty() {
            return Ok(());
        }
        if mutations.len() == 1 {
            return self.insert_one(&mutations[0], source.first());
        }

        let mut staged = Vec::with_capacity(mutations.len());
        for (index, mutation) in mutations.iter().enumerate() {
            let context = self.contexts.ks_context(mutation.keyspace);
            let key = index_key(mutation, source.get(index));
            let reduced = context.ks_config.reduced_key_bytes(key.clone());
            let cell = context.ks_config.cell_id(&reduced);
            let mutex = context.ks_config.mutex_for_cell(&cell);
            let op = match (mutation.kind, mutation.value) {
                (RecordKind::Put, Some(value)) => PendingBatchOp::Insert {
                    reduced_key: reduced,
                    lru_update: context
                        .ks_config
                        .value_cache_size()
                        .is_some()
                        .then(|| (key, resident_value(value, source.get(index)))),
                },
                (RecordKind::Put, None) => {
                    return Err(LocalDbError::new("published put carries no resident value"));
                }
                (RecordKind::Delete, _) => PendingBatchOp::Remove {
                    reduced_key: reduced,
                },
            };
            staged.push(StagedMutation {
                keyspace: mutation.keyspace,
                mutex,
                cell,
                op,
                position: mutation.position,
            });
        }
        // Stable sort keeps batch order within one shard (same-key order).
        staged.sort_by_key(|mutation| (mutation.keyspace.0, mutation.mutex));
        let transaction = Transaction::default();
        let mut ranges = Vec::new();
        let mut touched: SmallVec<[(KeySpace, usize); 16]> = SmallVec::new();
        let mut start = 0usize;
        while start < staged.len() {
            let keyspace = staged[start].keyspace;
            let mutex = staged[start].mutex;
            let mut end = start + 1;
            while end < staged.len()
                && staged[end].keyspace.0 == keyspace.0
                && staged[end].mutex == mutex
            {
                end += 1;
            }
            ranges.push((start, end));
            touched.push((keyspace, mutex));
            start = end;
        }
        let apply_range = |(start, end): (usize, usize)| -> Result<(), LocalDbError> {
            let keyspace = staged[start].keyspace;
            let mutex = staged[start].mutex;
            let ops: SmallVec<[(CellId, &PendingBatchOp, VersionPosition); 16]> = staged
                [start..end]
                .iter()
                .map(|mutation| (mutation.cell.clone(), &mutation.op, mutation.position))
                .collect();
            let context = self.contexts.ks_context(keyspace);
            self.table
                .apply_pending_batch(context, mutex, &ops, &transaction);
            #[cfg(test)]
            {
                let _: usize = self.staged_insert_groups.fetch_add(1, Ordering::SeqCst);
                let fail_at = self.fail_insert_member.load(Ordering::Relaxed);
                if fail_at >= start as u64 && fail_at < end as u64 {
                    let wait_for = self.fail_after_staged_groups.load(Ordering::SeqCst);
                    for _ in 0..10_000_000 {
                        if self.staged_insert_groups.load(Ordering::SeqCst) >= wait_for {
                            break;
                        }
                        std::thread::yield_now();
                    }
                    self.fail_insert_member.store(u64::MAX, Ordering::Relaxed);
                    return Err(LocalDbError::new("injected insert member failure"));
                }
                let panic_at = self.panic_insert_member.load(Ordering::Relaxed);
                if panic_at >= start as u64 && panic_at < end as u64 {
                    self.panic_insert_member.store(u64::MAX, Ordering::Relaxed);
                    panic!("injected insert member panic");
                }
            }
            Ok(())
        };
        if let Some(pool) = &self.commit_pool {
            use rayon::prelude::*;
            pool.install(|| {
                ranges
                    .par_iter()
                    .enumerate()
                    .with_min_len(1)
                    .try_for_each(|(group, &range)| {
                        #[cfg(test)]
                        {
                            let _: usize = self.commit_pool_tasks.fetch_add(1, Ordering::Relaxed);
                        }
                        apply_range(range)?;
                        #[cfg(test)]
                        self.run_insert_member_pause(group);
                        #[cfg(not(test))]
                        let _ = group;
                        Ok::<(), LocalDbError>(())
                    })
            })?;
        } else {
            #[cfg(not(test))]
            for &range in &ranges {
                apply_range(range)?;
            }
            #[cfg(test)]
            for (group, &range) in ranges.iter().enumerate() {
                apply_range(range)?;
                self.run_insert_member_pause(group);
            }
        }
        transaction.commit();
        // Mark the hybrid dirty queue after commit (the row locks were
        // already released), and wake only a shard whose queue went from
        // empty to non-empty.
        let mut wake: SmallVec<[usize; 8]> = SmallVec::new();
        for (keyspace, mutex) in touched {
            if let Some(shard) = self.mark_hybrid_dirty(keyspace, mutex)
                && !wake.contains(&shard)
            {
                wake.push(shard);
            }
        }
        for shard in wake {
            if let Some(worker) = self.pending_promotion_threads[shard].get() {
                worker.unpark();
            }
        }
        Ok(())
    }

    fn insert_one(
        &self,
        mutation: &PublishedMutation<'_>,
        source: Option<&Mutation>,
    ) -> Result<(), LocalDbError> {
        let context = self.contexts.ks_context(mutation.keyspace);
        let key = index_key(mutation, source);
        let reduced = context.ks_config.reduced_key_bytes(key.clone());
        match (mutation.kind, mutation.value) {
            (RecordKind::Put, Some(value)) => {
                let cached = context
                    .ks_config
                    .value_cache_size()
                    .map(|_| resident_value(value, source));
                self.table.insert(
                    context,
                    reduced,
                    key,
                    mutation.position,
                    cached.as_ref().unwrap_or(value),
                    self.loader.as_ref(),
                )
            }
            (RecordKind::Put, None) => {
                Err(LocalDbError::new("published put carries no resident value"))
            }
            (RecordKind::Delete, _) => {
                self.table
                    .remove(context, reduced, mutation.position, self.loader.as_ref())
            }
        }
    }

    /// Advances the contiguous applied prefix, which is also the visible one.
    ///
    /// `next` is the exclusive cut below which every published batch is fully
    /// inserted; `published_next` is the only value that satisfies it (I2), and
    /// the publisher is the only component that knows it. Publication inserts
    /// before it advances, so the applied cut and the publication watermark are
    /// the same prefix and are advanced together.
    pub(crate) fn advance_applied(&self, next: BatchVersion) {
        // Published first: an `applied` value is only ever visible after the
        // `published` value that covers it (a flusher that read `applied` is
        // ordered after `published`, which the pin's sample relies on).
        self.cuts.set_published(next);
        self.cuts.set_applied(next);
    }

    /// Clears an index cell range (native `DropCells`). Index-only: the values
    /// stay on their owners until retirement.
    pub(crate) fn drop_cells(
        &self,
        ks: KeySpace,
        from: CellId,
        to: CellId,
        version: BatchVersion,
    ) -> Result<(), LocalDbError> {
        self.check_background_health()?;
        // Publish the whole floor version before the first cell clear. A
        // snapshot captures every cell under the same row locks and reads the
        // floor after the capture, so a clear it sees always has its floor in
        // view; the cut cell publishes epoch and sequence as one value.
        self.drop_cells_floor.advance(BatchVersion {
            epoch: version.epoch,
            sequence: version.sequence.saturating_add(1),
        });
        let context = self.contexts.ks_context(ks);
        self.table
            .drop_cells_in_range_hybrid(context, &from, &to)
            .map_err(|error| LocalDbError::new(format!("drop cells in range: {error:?}")))
    }

    /// The exclusive version through which a stored region must be durable
    /// after any `DropCells` clear already applied to the index. Recovery
    /// replay does not raise it: the owner fence and seal sync replayed
    /// DropCells bytes before the coordinator reads them.
    pub(crate) fn drop_cells_floor(&self) -> BatchVersion {
        self.drop_cells_floor.get()
    }

    /// Records copies up to (excluding) `through` before a re-point names them.
    pub(crate) fn raise_relocation_floor(&self, through: BatchVersion) {
        self.relocation_floor.advance(through);
    }

    /// The exclusive version through which the copies a re-point may name must
    /// be synced before a store names them.
    pub(crate) fn relocation_floor(&self) -> BatchVersion {
        self.relocation_floor.get()
    }

    /// Native `Db::check_background_health`: once a flusher (or any worker the
    /// shared health tracks) failed, every later mutation and snapshot is
    /// refused instead of acknowledging writes into cells that can never flush.
    fn check_background_health(&self) -> Result<(), LocalDbError> {
        self.health.check().map_err(|error| {
            LocalDbError::new(format!("hybrid index background worker failed: {error:?}"))
        })
    }
}

/// What the levels below L0 hold for the re-points of a relocation chunk.
#[cfg(feature = "experimental-distributed")]
enum BelowL0 {
    /// The L1 blob of an unsharded cell.
    L1(IndexTable<VersionPosition>),
    /// The shard rows of the missing keys: index in the updates and position.
    Rows(Vec<(usize, VersionPosition)>),
}

/// Reads the levels below L0 for the `missing` re-points. A sharded cell reads
/// only the shards that own such a key, one in memory at a time, as native
/// `flusher.rs` `lift_shard_entries`.
#[cfg(feature = "experimental-distributed")]
fn read_below_l0(
    loader: &HybridLoader,
    ks: &KeySpaceDesc,
    levels: &IndexLevels,
    updates: &[(Bytes, VersionPosition, VersionPosition)],
    missing: Vec<usize>,
) -> Result<BelowL0, LocalDbError> {
    if !levels.is_sharded() {
        return Ok(match levels.l1() {
            Some(position) if !missing.is_empty() => BelowL0::L1(loader.load(ks, position)?),
            _ => BelowL0::Rows(Vec::new()),
        });
    }
    let mut by_shard: Vec<(WalPosition, usize)> = missing
        .into_iter()
        .filter_map(|at| Some((levels.shard_for(&updates[at].0)?.position, at)))
        .collect();
    // Each needed shard is read once regardless of input order.
    by_shard.sort_unstable();
    let mut rows = Vec::new();
    let mut cached: Option<(WalPosition, IndexTable<VersionPosition>)> = None;
    for (position, at) in by_shard {
        let shard = match &mut cached {
            Some((cached_position, shard)) if *cached_position == position => shard,
            slot => &mut slot.insert((position, loader.load(ks, position)?)).1,
        };
        if let Some(current) = shard.get(&updates[at].0) {
            rows.push((at, current));
        }
    }
    // Duplicate keys apply in the order of the updates.
    rows.sort_unstable_by_key(|&(at, _)| at);
    Ok(BelowL0::Rows(rows))
}

/// Drops every version of each key a relocation filter pruned below its target,
/// leaving one `Removed` tombstone per dropped key.
///
/// Native's relocation cutoff retains only entries at or above it
/// (`IndexTable::retain_above_position`), so a key whose live positions all sit
/// below the cutoff leaves no entry behind at any read cut. The hybrid keeps one
/// tombstone per dropped key so a deeper level cannot resurface it, and drops
/// the key's older versions: leaving them would let a read cut below the latest
/// version still resolve one, a property native does not have. They cannot be
/// removed one at a time (`apply_update` sees only the latest), so the key is
/// removed and its tombstone re-inserted at the dropped live position.
///
/// The dropped keys leave the resident value cache too: an unloaded cell can
/// answer its live read from the LRU, so a removed key must not remain
/// resident. [`TableInner::drop_cells`] clears the whole cell together with
/// its LRU, and this helper returns the dropped keys for
/// [`TableInner::relocation_apply`] to remove from the LRU.
fn drop_index_rows_and_cached_values(
    index: &mut IndexTable<VersionPosition>,
    below_target: &impl Fn(VersionPosition) -> bool,
    moved: &mut Option<BatchVersion>,
) -> Vec<Bytes> {
    let doomed: Vec<(Bytes, VersionPosition)> = index
        .iter()
        .filter(|(_, position)| below_target(*position))
        .collect();
    if doomed.is_empty() {
        return Vec::new();
    }
    let dropped: HashSet<&[u8]> = doomed.iter().map(|(key, _)| key.as_ref()).collect();
    index.compact_with(|keys| {
        keys.filter(|key| !dropped.contains(key.as_ref()))
            .cloned()
            .collect()
    });
    let keys: Vec<Bytes> = doomed.iter().map(|(key, _)| key.clone()).collect();
    for (key, position) in doomed {
        *moved = (*moved).max(Some(position.batch()));
        index.remove(key, position);
    }
    keys
}

/// The `Bytes` a value cache keeps for a published put whose batch holds
/// `value`. The batch's value is a slice of its encoding, so caching it would
/// keep the whole batch resident while the cache charges the value alone; the
/// writer's own, when its mutation is at hand, usually owns just the value.
/// `Bytes::into_owned` copies only when the buffer is more than 128 bytes larger
/// than the value, so the cache retains at most its charge plus 128 bytes.
/// Callers copy before they take a row lock.
fn resident_value(value: &Bytes, source: Option<&Mutation>) -> Bytes {
    let held = match source {
        Some(Mutation::Put { value: own, .. }) => {
            debug_assert_eq!(own, value, "source out of member order");
            own
        }
        _ => value,
    };
    held.clone().into_owned()
}

/// An all-empty snapshot container for a directory without a control region.
fn empty_snapshot(shape: &KeyShape) -> LargeTableContainer<SnapshotEntryData<BatchVersion>> {
    LargeTableContainer {
        data: shape
            .iter_ks()
            .map(|ks| LargeTableContainer::new_keyspace(ks, SnapshotEntryData::empty()))
            .collect(),
    }
}

#[cfg(all(test, feature = "experimental-distributed"))]
std::thread_local! {
    /// Test-only hook run inside `TableInner::flushed_at_bytes`, i.e. between
    /// the two reads of the default `Loader::last_processed_with_bytes`.
    static BEFORE_FLUSHED_AT_BYTES: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, feature = "experimental-distributed"))]
pub(crate) fn set_before_flushed_at_bytes_hook(hook: impl FnOnce() + 'static) {
    BEFORE_FLUSHED_AT_BYTES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(all(test, feature = "experimental-distributed"))]
pub(crate) fn clear_before_flushed_at_bytes_hook() {
    BEFORE_FLUSHED_AT_BYTES.with(|slot| *slot.borrow_mut() = None);
}

#[cfg(all(test, feature = "experimental-distributed"))]
fn run_before_flushed_at_bytes_hook() {
    if let Some(hook) = BEFORE_FLUSHED_AT_BYTES.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

impl Loader for TableInner {
    type Position = VersionPosition;
    type Error = LocalDbError;

    fn load(
        &self,
        ks: &KeySpaceDesc,
        position: WalPosition,
    ) -> Result<IndexTable<VersionPosition>, LocalDbError> {
        self.loader.load(ks, position)
    }

    fn index_reader(&self, position: WalPosition) -> Result<WalRandomRead, LocalDbError> {
        self.loader.index_reader(position)
    }

    fn index_scan_reader(&self, position: WalPosition) -> Result<WalRandomRead, LocalDbError> {
        self.loader.index_scan_reader(position)
    }

    fn flush_supported(&self) -> bool {
        self.loader.flush_supported()
    }

    fn flush(
        &self,
        ks: KeySpace,
        data: &IndexTable<VersionPosition>,
    ) -> Result<WalPosition, LocalDbError> {
        self.loader.flush(ks, data)
    }

    fn last_processed(&self) -> BatchVersion {
        self.loader.last_processed()
    }

    fn last_processed_with_bytes(&self) -> (BatchVersion, u64) {
        self.loader.last_processed_with_bytes()
    }

    fn current(&self) -> BatchVersion {
        self.loader.current()
    }

    fn min_position(&self) -> BatchVersion {
        self.loader.min_position()
    }

    fn reclaimed(&self, position: VersionPosition) -> bool {
        self.locations
            .below_retired_start(position.location_id(), position.offset())
    }

    fn current_position(&self) -> VersionPosition {
        self.loader.current_position()
    }

    fn flushed_at_bytes(&self, cut: BatchVersion) -> u64 {
        #[cfg(all(test, feature = "experimental-distributed"))]
        run_before_flushed_at_bytes_hook();
        self.loader.flushed_at_bytes(cut)
    }

    fn insert_anchor_bound(&self) -> BatchVersion {
        self.loader.insert_anchor_bound()
    }
}

impl FlusherHost<VersionPosition> for TableInner {
    fn update_flushed_index(
        &self,
        ks: KeySpace,
        cell: CellId,
        original: Arc<IndexTable<VersionPosition>>,
        new_levels: IndexLevels,
    ) {
        let context = self.contexts.ks_context(ks);
        let dropped = self
            .table
            .update_flushed_index_with_loader(context, &cell, self, original, new_levels);
        self.loader.retire_index_blobs(&dropped);
    }

    fn update_relocated_index(&self, ks: KeySpace, cell: CellId, new_levels: IndexLevels) {
        let context = self.contexts.ks_context(ks);
        let dropped = self
            .table
            .update_relocated_index_with_loader(context, &cell, self, new_levels);
        self.loader.retire_index_blobs(&dropped);
    }

    fn ks_context(&self, ks: KeySpace) -> &KsContext {
        self.contexts.ks_context(ks)
    }

    fn before_flush_completion(&self) {
        self.table.fp.fp_flush_before_completion();
    }

    fn background_health(&self) -> Arc<BackgroundHealth> {
        self.health.clone()
    }
}

impl Drop for TableInner {
    fn drop(&mut self) {
        // The parked promotion threads hold only a `Weak`; wake each so it can
        // observe the dead table and exit, as native `Db::drop` does.
        for slot in self.pending_promotion_threads.iter() {
            if let Some(thread) = slot.get() {
                thread.unpark();
            }
        }
        if let Some(thread) = self.flat_promotion_thread.get() {
            thread.unpark();
        }
    }
}

/// Cadence of the flat promotion, as native `Db::start_flat_promotion_job`.
const FLAT_PROMOTION_INTERVAL: Duration = Duration::from_secs(10);

/// Starts the thread that compacts the BTree overlays of loaded cells into
/// their flat arrays every [`FLAT_PROMOTION_INTERVAL`], running native
/// `LargeTable::promote_flat_job`. It is also native's catch-all for a pending
/// entry no promotion wake applied.
///
/// The job moves only positions below `last_processed`, at most the applied
/// prefix, so no older write can reach a cell after a newer one went flat. A
/// latch can lower `last_processed` below an earlier pass; entries already flat
/// stay: a flush writes them, its completion keeps the ones at or above its own
/// frontier, a checkpoint samples the published floor, which is above every
/// earlier pass, and a relocation re-points only the entry it read.
fn start_flat_promotion_job(
    table: std::sync::Weak<TableInner>,
) -> Result<thread::JoinHandle<()>, LocalDbError> {
    let health = Arc::clone(
        &table
            .upgrade()
            .ok_or_else(|| LocalDbError::new("table dropped before its workers started"))?
            .health,
    );
    thread::Builder::new()
        .name("flat-promotion".to_owned())
        .spawn(move || {
            health.run(BackgroundThread::FlatPromotion, || {
                loop {
                    thread::park_timeout(FLAT_PROMOTION_INTERVAL);
                    let Some(table) = table.upgrade() else { break };
                    let _timer = table
                        .metrics
                        .flat_promotion_job_time_mcs
                        .clone()
                        .mcs_timer();
                    if let Err(error) = table.table.promote_flat_job(&*table) {
                        let failure = DbError::Io(std::io::Error::new(
                            error.kind(),
                            error.message().to_owned(),
                        ));
                        table
                            .health
                            .record_error(BackgroundThread::FlatPromotion, &failure);
                        eprintln!("Error in hybrid flat promotion job: {error:?}");
                    }
                }
            });
        })
        .map_err(|error| LocalDbError::new(format!("start flat-promotion thread: {error}")))
}

/// Starts the event-driven promotion thread of one mutex shard (native
/// `Db::start_pending_promotion_job`). It parks until a publication that
/// touched the shard unparks it, then promotes and checks the flush threshold
/// of every cell in the shard.
///
/// The thread holds the table only for one pass, so a dropped table lets it
/// exit; the opener registered the handle before returning so the first
/// publication cannot miss the wakeup.
fn start_pending_promotion_job(
    table: std::sync::Weak<TableInner>,
    shard_idx: usize,
    num_shards: usize,
) -> Result<thread::JoinHandle<()>, LocalDbError> {
    let health = Arc::clone(
        &table
            .upgrade()
            .ok_or_else(|| LocalDbError::new("table dropped before its workers started"))?
            .health,
    );
    thread::Builder::new()
        .name(format!("pending-promotion-{shard_idx}"))
        .spawn(move || {
            health.run(BackgroundThread::PendingPromotion, || {
                loop {
                    thread::park();
                    let Some(table) = table.upgrade() else { break };
                    let _timer = table
                        .metrics
                        .pending_promotion_job_time_mcs
                        .clone()
                        .mcs_timer();
                    if let Err(error) = table.promote_dirty_queue(shard_idx, num_shards) {
                        // `BackgroundHealth::record_error` speaks native `DbError`;
                        // the hybrid error carries the same kind and text.
                        let failure = DbError::Io(std::io::Error::new(
                            error.kind(),
                            error.message().to_owned(),
                        ));
                        table
                            .health
                            .record_error(BackgroundThread::PendingPromotion, &failure);
                        eprintln!("Error in hybrid pending promotion job: {error:?}");
                    }
                }
            });
        })
        .map_err(|error| {
            LocalDbError::new(format!(
                "start pending-promotion thread {shard_idx}: {error}"
            ))
        })
}

#[cfg(test)]
mod tests;
