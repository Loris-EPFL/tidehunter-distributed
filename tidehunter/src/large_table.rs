#[cfg(feature = "experimental-distributed")]
use crate::background_health::BackgroundHealth;
use crate::cell::{CellId, CellIdBytesContainer};
use crate::config::Config;
use crate::container::LargeTableContainer;
use crate::context::{KsContext, LookupResult, LookupSource, ReadType, WalEntryKind};
use crate::control::RelocateFiles;
#[cfg(feature = "experimental-distributed")]
use crate::db::{DbError, DbResult};
use crate::flusher::{FlushKind, IndexFlushCommand, IndexFlusher, RelocationFlush, handle_command};
use crate::index::index_format::{Direction, IndexFormat, IndexIterCaches};
use crate::index::index_table::{IndexTable, IndexWalPosition, WriteOrder};
use crate::index::levels::{INLINE_LEVELS, IndexLevels};
use crate::index::pending_table::{CommittedChange, PendingTable, Transaction};
use crate::index::utils::{NextEntryResult, merge_levels_next_entry};
use crate::iterators::IteratorResult;
use crate::key_shape::{KeyShape, KeySpace, KeySpaceDesc, KeyType};
use crate::lookup::RandomRead;
use crate::metrics::Metrics;
use crate::primitives::arc_cow::ArcCow;
use crate::primitives::range_from_excluding::next_key_in_tree;
use crate::replay_buffer::{CellReplayBuffer, ReplayBuffer};
use crate::runtime;
use crate::wal::WalRandomRead;
use crate::wal::layout::WalLayout;
use crate::wal::position::{
    EntryExtra, IndexCut, IndexPosition, LastProcessed, ReplayCoveredFilter, RowMutex, WalFileId,
    WalPosition,
};
use crate::wal::tracker::{SharedLastProcessed, WalGuard};
use fastbloom::BloomFilter;
use lru::LruCache;
use minibytes::Bytes;
use parking_lot::{RwLock, RwLockReadGuard};
use rand::rngs::ThreadRng;
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::cell::LazyCell;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use std::{cmp, thread};

/// What a write hands the index once the value is in the log: the position
/// to index, and (by dropping it) the release of whatever holds the durable
/// frontier back until the index insert is done.
///
/// Native writes pass the [`WalGuard`] itself, exactly as before. A
/// version-carrying engine passes its position, which holds nothing back, so
/// the guard costs it no `Option`: each caller monomorphizes its own type.
#[doc(hidden)]
pub trait WriteReceipt {
    type Position: IndexPosition;
    fn position(&self) -> Self::Position;
}

impl WriteReceipt for WalGuard {
    type Position = WalPosition;

    #[inline]
    fn position(&self) -> WalPosition {
        *self.wal_position()
    }
}

impl<P: IndexPosition> WriteReceipt for P {
    type Position = P;

    #[inline]
    fn position(&self) -> P {
        *self
    }
}

/// Replayed cells grouped by row mutex index.
type ShardReplayCells<P> = Vec<(usize, Vec<(CellId, CellReplayBuffer<P>)>)>;

/// One keyspace's snapshot: per-cell data plus the oldest cell frontier.
type KsSnapshot<P> = (
    BTreeMap<CellId, SnapshotEntryData<<P as IndexPosition>::Cut>>,
    Option<<P as IndexPosition>::Cut>,
);

// The items below are used only by the distributed hybrid. Without the feature
// they would be dead code in this crate, so they are gated rather than allowed.

/// Why [`LargeTable::update_cell_index`] could not run its update.
#[cfg(feature = "experimental-distributed")]
#[derive(Debug)]
pub(crate) enum CellUpdateError<E> {
    /// A background worker failed, so the cell cannot be waited on.
    Background(DbError),
    /// The loader could not read the cell's on-disk index.
    Loader(E),
}

pub struct LargeTable<P: IndexPosition = WalPosition> {
    table: Vec<KsTable<P>>,
    pub(crate) flusher: IndexFlusher<P>,
    metrics: Arc<Metrics>,
    #[cfg(any(test, feature = "experimental-distributed"))]
    config: Arc<Config>,
    pub(crate) fp: LargeTableFailPoints,
    /// Tracks the (ks, state) label pairs reported in the previous call to
    /// [`report_entries_state`]. Used to zero out stale combinations that no
    /// longer have any entries, without resetting the entire gauge vec.
    reported_entry_state_keys: parking_lot::Mutex<HashSet<(String, &'static str)>>,
    /// Last walk time, cached total and walk count of the cold memory-gauge
    /// reporter. Only the gated reporter takes this lock; no data path does.
    #[cfg(any(test, feature = "experimental-distributed"))]
    memory_stats_state: parking_lot::Mutex<MemoryStatsState>,
    /// Held shared by a relocation flush from its start to its completion,
    /// while blobs it already wrote are not yet referenced by the cell's
    /// levels; see [`Self::wait_for_relocation_flushes`].
    relocation_flushes: RwLock<()>,
    /// The distributed coordinator's background-worker latch. `None` on a
    /// native database, which keeps upstream's waits without a latch.
    #[cfg(feature = "experimental-distributed")]
    background_health: Option<Arc<BackgroundHealth>>,
}

#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Default)]
struct MemoryStatsState {
    last_walk: Option<Instant>,
    snapshot: Option<MemorySnapshot>,
    walks: u64,
}

/// One cold memory-gauge snapshot: the logical index-memory totals and the
/// process allocator state sampled in the same walk. The allocator state is
/// `None` when `mallinfo2` is unavailable.
#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MemorySnapshot {
    pub(crate) stats: MemoryStats,
    pub(crate) allocator: Option<crate::metrics::AllocatorStats>,
}

#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Clone, Copy)]
struct MemoryCellSample {
    flat_bytes: usize,
    flat_entries: usize,
    data_entries: usize,
    data_key_bytes: usize,
    blob_frame_start: usize,
    blob_frame_count: usize,
    bloom_bits: Option<usize>,
    value_cache_bytes: usize,
    state: LargeTableEntryState,
}

pub struct LargeTableEntry<P: IndexPosition = WalPosition> {
    cell: CellId,
    pub(crate) data: ArcCow<IndexTable<P>>,
    pending_data: PendingTable<P>,
    state: LargeTableEntryState,
    /// On-disk index-blob positions for this cell. These are **index-WAL**
    /// positions (the coordinator's local index log), not value positions `P`.
    ///
    /// Invariant: empty iff `state == Empty`. Held as an `IndexLevels` so
    /// state-transition code is level-generic.
    levels: IndexLevels,
    context: KsContext,
    bloom_filter: Option<BloomFilter>,
    unload_jitter: usize,
    last_processed: <P as IndexPosition>::Cut,
    /// Tracks the cut captured when an async flush was initiated.
    /// - `None`: No flush is pending
    /// - `Some(pos)`: Async flush is in progress, will update `last_processed` to `pos` when complete
    pending_last_processed: Option<<P as IndexPosition>::Cut>,
    /// Cadence and memory fields that only a version-carrying position needs.
    /// Native uses a zero-sized extra and reads the cadence from the cut.
    extra: <P as IndexPosition>::Extra,
    // (full_key, value). full_key is the original (non-reduced) WAL key; for
    // non-key-reduction keyspaces it equals the index key.
    value_lru: Option<LruCache<Bytes, (Bytes, Bytes)>>,
    /// Last value added to the shared `loaded_key_bytes` gauge.
    /// Used to compute the delta on the next report so multiple cells
    /// can safely share one gauge via `.add()` instead of `.set()`.
    last_reported_key_bytes: i64,
    /// Last value added to the shared `flat_index_bytes` gauge.
    last_reported_flat_bytes: i64,
    /// Last value added to the shared `dirty_keys` gauge.
    last_reported_dirty_count: i64,
}

/// In-memory status of a `LargeTableEntry`.
///
/// The on-disk position(s) for the cell are stored separately on
/// [`LargeTableEntry::levels`].
///
/// Invariant: `Empty` ⇔ `levels.is_empty()`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LargeTableEntryState {
    Empty,
    Unloaded,
    Loaded,
    DirtyUnloaded,
    DirtyLoaded,
}

struct KsTable<P: IndexPosition = WalPosition> {
    context: KsContext,
    rows: <P as IndexPosition>::Rows<Row<P>>,
    /// For PrefixedUniform keyspaces, tracks all cells to enable O(log n) iteration.
    /// For other keyspace types, this is empty.
    /// This might contain cell that was already deleted from the large table.
    /// Drop cells currently does not delete from this index.
    ///
    /// The write lock on this lock is acquire within scope of row lock.
    /// No new locks are acquired withing the scope of cell_index lock(read or write).
    cell_index: RwLock<BTreeSet<CellIdBytesContainer>>,
    /// One flag per mutex shard. Set by the commit path when a batch is applied to that shard;
    /// cleared and consumed by the pending-promotion thread.
    pending_dirty: Box<[AtomicBool]>,
}

struct Row<P: IndexPosition = WalPosition> {
    context: KsContext,
    entries: Entries<P>,
}

type RowGuard<'a, P> = <<P as IndexPosition>::Rows<Row<P>> as RowMutex<Row<P>>>::Guard<'a>;

/// The index positions of the on-disk level blobs that hold a key. A flush
/// writes its blobs at new positions, so equal stamps mean that no flush
/// changed the key's disk entry between the two.
pub(crate) type LevelStamp = SmallVec<[WalPosition; INLINE_LEVELS]>;

/// Captured under the row mutex by `LargeTable::prepare_walk` so the
/// merge loop in `execute_walk` can run without holding the lock. The
/// `Arc<IndexTable>` snapshot of the in-memory overlay is stable for
/// the duration of the walk: any concurrent writer triggers `ArcCow`
/// copy-on-write rather than mutating this `Arc`'s contents.
struct WalkPlan<P: IndexPosition = WalPosition> {
    data: Arc<IndexTable<P>>,
    level_positions: SmallVec<[WalPosition; INLINE_LEVELS]>,
    readers: SmallVec<[WalRandomRead; INLINE_LEVELS]>,
    /// `true` iff the cell was sharded when this plan was built. Sharded
    /// cells have to bubble `SkipDeleted` out so `prepare_walk` can re-pick
    /// the shard for the advanced `prev_key`; unsharded cells can absorb
    /// the tombstone skip inside `execute_walk` (the plan stays valid).
    is_sharded: bool,
}

/// Outcome of one `execute_walk` step. `SkipDeleted` is only returned for
/// sharded cells, where advancing past the tombstone may cross a shard
/// boundary; the caller must re-run `prepare_walk` with the advanced key.
/// Unsharded cells resolve tombstones inline and never surface this variant.
enum WalkOutcome<P> {
    Found(Bytes, P),
    Exhausted,
    SkipDeleted(Bytes),
}

enum Entries<P: IndexPosition = WalPosition> {
    Array(usize /*num_mutexes*/, Box<[LargeTableEntry<P>]>),
    Tree(BTreeMap<CellIdBytesContainer, LargeTableEntry<P>>),
}

/// Snapshot data for a single entry: the list of on-disk index blobs
/// (`levels`) plus the durable frontier (`last_processed`).
///
/// `levels` is an `IndexLevels` — see `index::levels` for slot semantics
/// (L0 freshest, L1 cold, `WalPosition::INVALID` sentinels for empty
/// interior slots). Backward compatibility with the legacy
/// `{ position, last_processed }` on-disk format is handled by the
/// control-region reader, not by this struct.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(bound = "C: IndexCut")]
#[doc(hidden)] // Used by tools/tideconsole for control region inspection
pub struct SnapshotEntryData<C: IndexCut = LastProcessed> {
    pub levels: IndexLevels,
    pub last_processed: C,
}

impl<C: IndexCut> SnapshotEntryData<C> {
    /// Creates an empty/invalid snapshot entry data
    pub fn empty() -> Self {
        Self {
            levels: IndexLevels::new(),
            last_processed: C::NONE,
        }
    }

    /// Returns the on-disk index blobs for this cell as an `IndexLevels`.
    pub fn levels(&self) -> &IndexLevels {
        &self.levels
    }

    /// Constructs from an `IndexLevels` + frontier. The flusher may emit
    /// sparse/multi-level lists (e.g. `[INVALID, L1]` after a promote) —
    /// they round-trip through the on-disk control region as-is.
    pub fn from_levels(levels: IndexLevels, last_processed: C) -> Self {
        Self {
            levels,
            last_processed,
        }
    }
}

pub(crate) struct LargeTableSnapshot<C: IndexCut = LastProcessed> {
    pub data: LargeTableContainer<SnapshotEntryData<C>>,
    pub replay_from: C,
    /// Every cell's byte cadence (`flushed_at`) keyed by `(keyspace id, cell)`,
    /// for a versioned instantiation to persist beside its control region (the
    /// frontier alone cannot carry it). Empty without a separate cadence.
    #[cfg(feature = "experimental-distributed")]
    pub flushed_at: BTreeMap<(u8, CellId), u64>,
}

/// A single pending operation to apply within a batch, used by [`LargeTable::apply_pending_batch`].
pub(crate) enum PendingBatchOp {
    Insert {
        reduced_key: Bytes,
        lru_update: Option<(Bytes, Bytes)>,
    },
    Remove {
        reduced_key: Bytes,
    },
}

/// The as-of view of one cell for relocation: every key with the position a
/// checkpoint pinned at the view's frontier would read. Built under the row
/// lock, iterated without it. The overlay, filtered to processed positions,
/// and the L0 blob of an unloaded cell are held in memory; the levels below
/// L0 — the L1 blob, or every shard — are held as readers, each read, decoded
/// and released in turn during iteration, so one level at a time is resident.
pub(crate) struct CellAsOfView<P: IndexPosition = WalPosition> {
    /// The overlay merged over L0; shadows every level below.
    top: IndexTable<P>,
    /// Readers over the levels below L0, in key order; the iteration drains
    /// them.
    below_l0: Vec<WalRandomRead>,
}

impl<P: IndexPosition> CellAsOfView<P> {
    /// The whole view as one table: every level below L0 decoded and merged
    /// under `top`, positions and tombstones preserved.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn into_table(mut self, context: &KsContext) -> IndexTable<P> {
        let mut merged = IndexTable::<P>::default();
        for reader in self.below_l0.drain(..) {
            let ks = &context.ks_config;
            let bytes = reader.read(0..reader.len());
            let read_type = reader.read_type();
            context.inc_read(WalEntryKind::Index, read_type);
            context.inc_read_bytes(WalEntryKind::Index, read_type, bytes.len() as u64);
            let table = ks.index_format().deserialize_index::<P>(ks, bytes);
            merged.merge_dirty_and_clean(&table);
        }
        merged.merge_dirty_and_clean(&self.top);
        merged
    }

    /// Every key the view holds with its as-of position, tombstones left
    /// out: `top` first, then each level below L0 in turn minus the keys
    /// `top` shadows. Keys are not sorted across levels. The level reads are
    /// counted against `context`'s key space.
    pub(crate) fn iter<'a>(
        &'a mut self,
        context: &'a KsContext,
    ) -> impl Iterator<Item = (Bytes, P)> + 'a {
        let top = &self.top;
        let below_l0 = self.below_l0.drain(..).flat_map(move |reader| {
            let ks = &context.ks_config;
            let bytes = reader.read(0..reader.len());
            let read_type = reader.read_type();
            context.inc_read(WalEntryKind::Index, read_type);
            context.inc_read_bytes(WalEntryKind::Index, read_type, bytes.len() as u64);
            ks.index_format()
                .deserialize_index::<P>(ks, bytes)
                .into_entries()
                .filter(move |(key, _)| !top.contains_key(key))
        });
        top.iter().chain(below_l0)
    }
}

/// Logical index-memory accounting for one database or keyspace.
///
/// These are cold snapshot numbers: the periodic reporter walks the cell
/// rows under their locks and sets the gauges. No data-path operation
/// updates them.
#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MemoryStats {
    pub(crate) flat_bytes: u64,
    pub(crate) flat_entries: u64,
    pub(crate) blob_bytes: u64,
    pub(crate) data_entries: u64,
    pub(crate) data_key_bytes: u64,
    /// Logical bytes of the dirty/in-flight overlay: its unique key bytes plus
    /// one inline key header and one inline position vector per key. Excludes
    /// the BTreeMap node storage, the key backing allocations, and any spilled
    /// position vectors; those are counted by the process allocator gauge and
    /// are not maintained on the insert path.
    pub(crate) data_map_bytes: u64,
    pub(crate) resident_bytes: u64,
    pub(crate) bloom_bytes: u64,
    pub(crate) value_cache_bytes: u64,
    pub(crate) loaded_cells: u64,
    pub(crate) dirty_cells: u64,
    pub(crate) loaded_clean_cells: u64,
    pub(crate) dirty_loaded_cells: u64,
    pub(crate) dirty_unloaded_cells: u64,
    pub(crate) empty_cells: u64,
    pub(crate) unloaded_cells: u64,
    pub(crate) loaded_bytes: u64,
    pub(crate) dirty_bytes: u64,
    /// Disjoint per-state cell counts in the order empty, unloaded, loaded,
    /// dirty_unloaded, dirty_loaded.
    pub(crate) state_counts: [u64; 5],
    /// Disjoint per-state resident bytes in the same state order.
    pub(crate) state_bytes: [u64; 5],
}

#[cfg(any(test, feature = "experimental-distributed"))]
impl MemoryStats {
    fn add(&mut self, other: &Self) {
        self.flat_bytes = self.flat_bytes.saturating_add(other.flat_bytes);
        self.flat_entries = self.flat_entries.saturating_add(other.flat_entries);
        self.blob_bytes = self.blob_bytes.saturating_add(other.blob_bytes);
        self.data_entries = self.data_entries.saturating_add(other.data_entries);
        self.data_key_bytes = self.data_key_bytes.saturating_add(other.data_key_bytes);
        self.data_map_bytes = self.data_map_bytes.saturating_add(other.data_map_bytes);
        self.resident_bytes = self.resident_bytes.saturating_add(other.resident_bytes);
        self.bloom_bytes = self.bloom_bytes.saturating_add(other.bloom_bytes);
        self.value_cache_bytes = self
            .value_cache_bytes
            .saturating_add(other.value_cache_bytes);
        self.loaded_cells = self.loaded_cells.saturating_add(other.loaded_cells);
        self.dirty_cells = self.dirty_cells.saturating_add(other.dirty_cells);
        self.loaded_clean_cells = self
            .loaded_clean_cells
            .saturating_add(other.loaded_clean_cells);
        self.dirty_loaded_cells = self
            .dirty_loaded_cells
            .saturating_add(other.dirty_loaded_cells);
        self.dirty_unloaded_cells = self
            .dirty_unloaded_cells
            .saturating_add(other.dirty_unloaded_cells);
        self.empty_cells = self.empty_cells.saturating_add(other.empty_cells);
        self.unloaded_cells = self.unloaded_cells.saturating_add(other.unloaded_cells);
        self.loaded_bytes = self.loaded_bytes.saturating_add(other.loaded_bytes);
        self.dirty_bytes = self.dirty_bytes.saturating_add(other.dirty_bytes);
        for index in 0..self.state_counts.len() {
            self.state_counts[index] =
                self.state_counts[index].saturating_add(other.state_counts[index]);
            self.state_bytes[index] =
                self.state_bytes[index].saturating_add(other.state_bytes[index]);
        }
    }

    /// Publish the aggregate under the names the Sui adapter visitor uses.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
        set("index_flat_bytes", self.flat_bytes);
        set("index_blob_bytes", self.blob_bytes);
        set("index_flat_entries", self.flat_entries);
        set("data_map_entries", self.data_entries);
        set("data_map_key_bytes", self.data_key_bytes);
        set("data_map_bytes", self.data_map_bytes);
        set("index_resident_bytes", self.resident_bytes);
        set("bloom_bytes", self.bloom_bytes);
        set("value_cache_bytes", self.value_cache_bytes);
        set("index_loaded_cells", self.loaded_cells);
        set("index_dirty_cells", self.dirty_cells);
        set("index_loaded_clean_cells", self.loaded_clean_cells);
        set("index_dirty_loaded_cells", self.dirty_loaded_cells);
        set("index_dirty_unloaded_cells", self.dirty_unloaded_cells);
        set("index_empty_cells", self.empty_cells);
        set("index_unloaded_cells", self.unloaded_cells);
        set("index_loaded_bytes", self.loaded_bytes);
        set("index_dirty_bytes", self.dirty_bytes);
        const STATE_COUNT_STATS: [&str; 5] = [
            "entry_state_empty",
            "entry_state_unloaded",
            "entry_state_loaded",
            "entry_state_dirty_unloaded",
            "entry_state_dirty_loaded",
        ];
        const STATE_BYTE_STATS: [&str; 5] = [
            "entry_state_bytes_empty",
            "entry_state_bytes_unloaded",
            "entry_state_bytes_loaded",
            "entry_state_bytes_dirty_unloaded",
            "entry_state_bytes_dirty_loaded",
        ];
        for index in 0..STATE_COUNT_STATS.len() {
            set(STATE_COUNT_STATS[index], self.state_counts[index]);
            set(STATE_BYTE_STATS[index], self.state_bytes[index]);
        }
    }
}

#[cfg(any(test, feature = "experimental-distributed"))]
fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(any(test, feature = "experimental-distributed"))]
fn memory_cell_sample<P: IndexPosition>(
    entry: &LargeTableEntry<P>,
    frames: &mut Vec<u32>,
    frames_capacity: usize,
) -> Option<MemoryCellSample> {
    let blob_frame_start = frames.len();
    for position in entry.levels.iter() {
        if frames.len() == frames_capacity {
            return None;
        }
        frames.push(position.frame_len_u32());
    }
    let blob_frame_count = frames.len() - blob_frame_start;
    Some(MemoryCellSample {
        flat_bytes: entry.data.flat_key_bytes(),
        flat_entries: entry.data.flat_entry_count(),
        data_entries: entry.data.data_map_entries(),
        data_key_bytes: entry.data.data_map_key_bytes(),
        blob_frame_start,
        blob_frame_count,
        bloom_bits: entry.bloom_filter.as_ref().map(|filter| filter.num_bits()),
        value_cache_bytes: entry.value_cache_bytes(),
        state: entry.state,
    })
}

/// Copy the raw per-cell counters and raw level frame lengths out of one row
/// under its lock. Returns `false` when a reusable buffer is full, without
/// allocating under the lock.
#[cfg(any(test, feature = "experimental-distributed"))]
fn copy_memory_samples<P: IndexPosition>(
    entries: &Entries<P>,
    out: &mut Vec<MemoryCellSample>,
    frames: &mut Vec<u32>,
    samples_capacity: usize,
    frames_capacity: usize,
) -> bool {
    let mut copy = |entry: &LargeTableEntry<P>| {
        if out.len() == samples_capacity {
            return false;
        }
        let Some(sample) = memory_cell_sample(entry, frames, frames_capacity) else {
            return false;
        };
        out.push(sample);
        true
    };
    match entries {
        Entries::Array(_, arr) => arr.iter().all(&mut copy),
        Entries::Tree(tree) => tree.values().all(&mut copy),
    }
}

#[cfg(any(test, feature = "experimental-distributed"))]
fn sample_blob_bytes(frames: &[u32], sample: &MemoryCellSample) -> u64 {
    let start = sample.blob_frame_start;
    let end = start + sample.blob_frame_count;
    frames[start..end]
        .iter()
        .map(|&frame_len| {
            u64::from(frame_len.saturating_sub(crate::crc::CrcFrame::CRC_HEADER_LENGTH as u32))
        })
        .fold(0u64, u64::saturating_add)
}

#[cfg(any(test, feature = "experimental-distributed"))]
fn accumulate_memory_sample(
    stats: &mut MemoryStats,
    state_bytes: &mut [u64; 5],
    state_counts: &mut [u64; 5],
    sample: MemoryCellSample,
    blob_bytes: u64,
    data_map_entry_bytes: u64,
) {
    let flat_bytes = u64::try_from(sample.flat_bytes).unwrap_or(u64::MAX);
    let flat_entries = u64::try_from(sample.flat_entries).unwrap_or(u64::MAX);
    let data_entries = u64::try_from(sample.data_entries).unwrap_or(u64::MAX);
    let data_key_bytes = u64::try_from(sample.data_key_bytes).unwrap_or(u64::MAX);
    // Unique overlay key bytes plus one inline key header and one inline
    // position vector per key; BTreeMap nodes and spilled vectors are excluded
    // (the process allocator gauge covers them).
    let data_map_bytes =
        data_key_bytes.saturating_add(data_entries.saturating_mul(data_map_entry_bytes));
    let resident_bytes = flat_bytes.saturating_add(data_map_bytes);
    let bloom_bytes = sample.bloom_bits.map_or(0, |bits| {
        u64::try_from(bits.div_ceil(64).saturating_mul(8)).unwrap_or(u64::MAX)
    });
    let value_cache_bytes = u64::try_from(sample.value_cache_bytes).unwrap_or(u64::MAX);
    stats.flat_bytes = stats.flat_bytes.saturating_add(flat_bytes);
    stats.flat_entries = stats.flat_entries.saturating_add(flat_entries);
    stats.blob_bytes = stats.blob_bytes.saturating_add(blob_bytes);
    stats.data_entries = stats.data_entries.saturating_add(data_entries);
    stats.data_key_bytes = stats.data_key_bytes.saturating_add(data_key_bytes);
    stats.data_map_bytes = stats.data_map_bytes.saturating_add(data_map_bytes);
    stats.resident_bytes = stats.resident_bytes.saturating_add(resident_bytes);
    stats.bloom_bytes = stats.bloom_bytes.saturating_add(bloom_bytes);
    stats.value_cache_bytes = stats.value_cache_bytes.saturating_add(value_cache_bytes);
    let state_index = match sample.state {
        LargeTableEntryState::Empty => 0,
        LargeTableEntryState::Unloaded => 1,
        LargeTableEntryState::Loaded => 2,
        LargeTableEntryState::DirtyUnloaded => 3,
        LargeTableEntryState::DirtyLoaded => 4,
    };
    state_bytes[state_index] = state_bytes[state_index].saturating_add(resident_bytes);
    state_counts[state_index] = state_counts[state_index].saturating_add(1);
    match sample.state {
        LargeTableEntryState::Empty => {
            stats.empty_cells = stats.empty_cells.saturating_add(1);
        }
        LargeTableEntryState::Unloaded => {
            stats.unloaded_cells = stats.unloaded_cells.saturating_add(1);
        }
        LargeTableEntryState::Loaded => {
            stats.loaded_cells = stats.loaded_cells.saturating_add(1);
            stats.loaded_clean_cells = stats.loaded_clean_cells.saturating_add(1);
            stats.loaded_bytes = stats.loaded_bytes.saturating_add(resident_bytes);
        }
        LargeTableEntryState::DirtyUnloaded => {
            stats.dirty_cells = stats.dirty_cells.saturating_add(1);
            stats.dirty_unloaded_cells = stats.dirty_unloaded_cells.saturating_add(1);
            stats.dirty_bytes = stats.dirty_bytes.saturating_add(resident_bytes);
        }
        LargeTableEntryState::DirtyLoaded => {
            stats.loaded_cells = stats.loaded_cells.saturating_add(1);
            stats.dirty_cells = stats.dirty_cells.saturating_add(1);
            stats.dirty_loaded_cells = stats.dirty_loaded_cells.saturating_add(1);
            stats.loaded_bytes = stats.loaded_bytes.saturating_add(resident_bytes);
            stats.dirty_bytes = stats.dirty_bytes.saturating_add(resident_bytes);
        }
    }
}

impl<P: IndexPosition> LargeTable<P> {
    pub(crate) fn from_unloaded<L: Loader<Position = P> + Sync>(
        key_shape: &KeyShape,
        snapshot: &LargeTableContainer<SnapshotEntryData<P::Cut>>,
        config: Arc<Config>,
        flusher: IndexFlusher<P>,
        metrics: Arc<Metrics>,
        last_processed: SharedLastProcessed,
        loader: &L,
    ) -> Self {
        assert_eq!(
            snapshot.data.len(),
            key_shape.num_ks(),
            "Snapshot has different number of key spaces"
        );
        let table = key_shape
            .iter_ks()
            .zip(&snapshot.data) // Each data[i] = BTreeMap for keyspace i
            .collect::<Vec<_>>()
            .into_par_iter()
            .map(
                |(ks, ks_cells): (_, &BTreeMap<CellId, SnapshotEntryData<P::Cut>>)| {
                    // A destroyed keyspace ignores its snapshot slot: it
                    // initializes as an empty stub (no cells, no bloom
                    // filters loaded), so stale control-region data left by
                    // a destroy that crashed before the next snapshot is
                    // never loaded. Nothing routes keys into a destroyed
                    // keyspace, so its uniform cell array staying empty is
                    // fine (any access would panic loudly).
                    let empty_cells = BTreeMap::new();
                    let ks_cells = if ks.destroyed() {
                        &empty_cells
                    } else {
                        ks_cells
                    };
                    let context = KsContext::new(
                        config.clone(),
                        ks.clone(),
                        metrics.clone(),
                        last_processed.clone(),
                    );
                    let bloom_filter_start = Instant::now();
                    let num_mutexes = ks.num_mutexes();

                    // Distribute cells to rows based on current mutex_for_cell()
                    let mut row_cells: Vec<Vec<(CellId, SnapshotEntryData<P::Cut>)>> =
                        (0..num_mutexes).map(|_| Vec::new()).collect();

                    for (cell, entry_data) in ks_cells {
                        let mutex_idx = ks.mutex_for_cell(cell);
                        row_cells[mutex_idx].push((cell.clone(), entry_data.clone()));
                    }

                    // Create Row structures
                    let rows = row_cells.into_par_iter().map(|cells| {
                        let entries = cells.into_iter().map(|(cell, entry_data)| {
                            let bloom_filter = context.ks_config.bloom_filter().map(|opts| {
                                let mut filter = BloomFilter::with_false_pos(opts.rate as f64)
                                    .expected_items(opts.count as usize);
                                // Rebuild the cell-wide bloom by walking every on-disk
                                // level. With a single level this loads one blob; with
                                // multiple levels it unions keys across all blobs, which
                                // matches the read-path union semantics.
                                //
                                // TODO: a key that was flushed to L1 as a real entry and
                                // later tombstoned in L0 still shows up in L1's `keys()`
                                // (tombstones are filtered per-level, not across levels),
                                // so it ends up in the bloom even though it's logically
                                // deleted. Harmless false positive — read-path still
                                // returns None via the L0-wins rule — but wastes bloom
                                // capacity on dead keys. A future pass could merge levels
                                // (L0 tombstones shadow deeper entries) before feeding
                                // the bloom, trading init CPU for a tighter filter.
                                for position in entry_data.levels().iter() {
                                    let data = loader.load(&context.ks_config, position).expect(
                                        "Failed to load an index entry to reconstruct bloom filter",
                                    );
                                    for key in data.keys() {
                                        filter.insert(&key);
                                    }
                                }
                                filter
                            });
                            let unload_jitter =
                                config.gen_dirty_keys_jitter(&mut ThreadRng::default());
                            LargeTableEntry::from_snapshot_data(
                                context.clone(),
                                cell,
                                &entry_data,
                                unload_jitter,
                                bloom_filter,
                            )
                        });
                        let entries = match ks.key_type() {
                            KeyType::Uniform(_) => {
                                Entries::Array(ks.num_mutexes(), entries.collect())
                            }
                            KeyType::PrefixedUniform(_) => Entries::Tree(
                                entries
                                    .map(|e| (e.cell.assume_bytes_id().clone(), e))
                                    .collect(),
                            ),
                        };
                        Row {
                            entries,
                            context: context.clone(),
                        }
                    });

                    let rows = <P::Rows<Row<P>> as RowMutex<Row<P>>>::from_parallel_iterator(rows);
                    metrics
                        .large_table_init_mcs
                        .with_label_values(&[ks.name()])
                        .inc_by(bloom_filter_start.elapsed().as_micros() as u64);

                    // For PrefixedUniform keyspaces, build cell index for fast iteration
                    let cell_index = match ks.key_type() {
                        KeyType::PrefixedUniform(_) => {
                            let cells = ks_cells
                                .keys()
                                .map(|cell| cell.assume_bytes_id().clone())
                                .collect();
                            RwLock::new(cells)
                        }
                        KeyType::Uniform(_) => Default::default(),
                    };

                    let pending_dirty = (0..num_mutexes)
                        .map(|_| AtomicBool::new(false))
                        .collect::<Box<[_]>>();
                    KsTable {
                        context,
                        rows,
                        cell_index,
                        pending_dirty,
                    }
                },
            )
            .collect();
        Self {
            table,
            flusher,
            metrics,
            #[cfg(any(test, feature = "experimental-distributed"))]
            config,
            fp: Default::default(),
            reported_entry_state_keys: parking_lot::Mutex::new(HashSet::new()),
            #[cfg(any(test, feature = "experimental-distributed"))]
            memory_stats_state: parking_lot::Mutex::new(MemoryStatsState::default()),
            relocation_flushes: RwLock::new(()),
            #[cfg(feature = "experimental-distributed")]
            background_health: None,
        }
    }

    /// Attaches the distributed coordinator's background-worker latch so its
    /// intermittent waits end with the recorded failure instead of waiting
    /// forever for a flush that can never complete.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn attach_background_health(&mut self, health: Arc<BackgroundHealth>) {
        self.background_health = Some(health);
    }

    #[cfg(feature = "experimental-distributed")]
    fn check_background_health(&self) -> DbResult<()> {
        match &self.background_health {
            Some(health) => health.check(),
            None => Ok(()),
        }
    }

    pub(crate) fn ks_context(&self, ks: KeySpace) -> &KsContext {
        &self.table[ks.as_usize()].context
    }

    pub fn insert<L: Loader<Position = P>, W: WriteReceipt<Position = P>>(
        &self,
        context: &KsContext,
        reduced_key: Bytes,
        full_key: Bytes,
        guard: W,
        value: &Bytes,
        loader: &L,
    ) -> Result<(), L::Error> {
        self.fp.fp_insert_before_lock();
        let v = guard.position();
        let (mut row, cell) = self.row(context, &reduced_key);
        let entry = self.entry_mut(&mut row, &cell);

        entry.promote_pending_for(&reduced_key, loader);
        // The anchor bound (`insert_anchor_bound`, read only on the `Empty`
        // edge inside `entry.insert`) is read under this row lock, before the
        // write is in the index. It is sound with parallel publishers because
        // `insert_anchor_bound()` is the contiguous index-applied prefix
        // (`cuts.applied()` for the hybrid): no unpublished lower batch can be
        // below it, and any published lower pending write in this cell is
        // applied by the same `promote_pending` that reads the frontier before
        // a snapshot or flush observes it (`mark_dirty` then lowers
        // `last_processed` with `min(last_processed, v.frontier())`).
        if P::SEPARATE_CADENCE {
            entry.insert(
                reduced_key,
                v,
                full_key,
                Some(value),
                |cut| loader.flushed_at_bytes(cut),
                || loader.insert_anchor_bound(),
                || loader.last_processed(),
            );
        } else {
            entry.insert_native(reduced_key, v, full_key, Some(value), || {
                loader.last_processed()
            });
        }

        let index_size = entry.data.len();
        if loader.flush_supported() && self.too_many_dirty(entry) {
            // Drop the guard before flushing to ensure last_processed is updated
            drop(guard);
            entry.unload_if_ks_enabled(&self.flusher, loader)?;
        }
        self.metrics
            .max_index_size
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                if index_size > old {
                    Some(index_size)
                } else {
                    None
                }
            })
            .ok();

        let max_index_size = self.metrics.max_index_size.load(Ordering::Relaxed);
        self.metrics
            .max_index_size_metric
            .set(max_index_size as i64);
        self.metrics.index_size.observe(index_size as f64);
        Ok(())
    }

    pub fn remove<L: Loader<Position = P>, W: WriteReceipt<Position = P>>(
        &self,
        context: &KsContext,
        k: Bytes,
        guard: W,
        loader: &L,
    ) -> Result<(), L::Error> {
        self.fp.fp_remove_before_lock();
        let v = guard.position();
        let (mut row, cell) = self.row(context, &k);
        let entry = self.entry_mut(&mut row, &cell);

        entry.promote_pending_for(&k, loader);

        if P::SEPARATE_CADENCE {
            entry.remove(
                k.clone(),
                v,
                |cut| loader.flushed_at_bytes(cut),
                || loader.insert_anchor_bound(),
                || loader.last_processed(),
            );
        } else {
            entry.remove_native(k.clone(), v, || loader.last_processed());
        }
        Ok(())
    }

    /// Drain a [`ReplayBuffer`] accumulated by `Db::replay_wal` and apply
    /// each cell's writes in bulk.
    ///
    /// `cutoff` is the WAL offset above which buffered entries are silently
    /// discarded — used to drop a partial `BatchStart` group whose record
    /// count was never reached. The replay loop passes `u64::MAX` when no
    /// partial batch is in flight (the common case). Because per-cell
    /// entries are pushed in WAL order, the cutoff translates to a single
    /// `partition_point` + `truncate` inside each cell.
    ///
    /// The replay loop accumulates per-cell vectors in a local buffer (no
    /// locks at all). This method walks the buffer once per keyspace,
    /// groups cells by mutex shard, and acquires each row lock at most
    /// once — instead of the row-lock-per-record cost of the live path.
    ///
    /// Per-cell apply also skips the BTreeMap insert path entirely: entries
    /// land directly in the cell's flat buffer via
    /// `IndexTable::from_sorted_entries`.
    ///
    /// Live-write checks intentionally skipped (replay is sequential, no
    /// in-flight transactions, no concurrent writers):
    ///   - `promote_pending_for` / `pending_data` (always empty)
    ///   - stale-write ordering in `IndexTable::checked_insert` (WAL is
    ///     monotonic; the key-ASC/offset-DESC
    ///     sort plus dedup below keeps the later position per key)
    ///   - Value LRU (churns + evicts during replay, ends up holding a
    ///     random tail; not worth the cost)
    ///   - `too_many_dirty` / flush trigger (replay loader has
    ///     `flush_supported() = false`)
    ///   - `max_index_size` / `index_size` per-record metric updates
    pub(crate) fn apply_replay_buffer<L: Loader<Position = P> + Sync>(
        &self,
        mut buffer: ReplayBuffer<P>,
        cutoff: Option<P>,
        loader: &L,
    ) {
        for ks_idx in 0..buffer.num_keyspaces() {
            let by_cell = buffer.take_ks::<false>(ks_idx);
            if by_cell.is_empty() {
                continue;
            }
            let ks_table = &self.table[ks_idx];
            // Group cells by mutex shard so we take each row lock exactly once.
            let mut by_shard: HashMap<usize, Vec<(CellId, CellReplayBuffer<P>)>> = HashMap::new();
            for (cell, buf) in by_cell {
                let mutex_idx = ks_table.context.ks_config.mutex_for_cell(&cell);
                by_shard.entry(mutex_idx).or_default().push((cell, buf));
            }
            // Shards are independent — apply them in parallel. Each rayon
            // worker takes a single row lock and drains every cell on it.
            let by_shard_vec: ShardReplayCells<P> = by_shard.into_iter().collect();
            by_shard_vec.into_par_iter().for_each(|(mutex_idx, cells)| {
                let mut row = ks_table
                    .rows
                    .lock(mutex_idx, &ks_table.context.large_table_contention);
                for (cell, buf) in cells {
                    let entry = self.entry_mut(&mut row, &cell);
                    entry.apply_replay_buffer(buf, cutoff, loader);
                }
            });
        }
    }

    /// The number of entries WAL replay may hold before it spills them into
    /// the cells: the dirty bound the live write path already allows itself,
    /// one `max_dirty_keys` per cell. A prefix-addressed keyspace has a
    /// data-dependent cell set, so it contributes the cells it holds (at
    /// least one) and grows with the cells replay creates.
    ///
    /// Read at every spill point, not stored: the cell count of a
    /// prefix-addressed keyspace changes as replay creates cells.
    pub(crate) fn replay_buffer_budget(&self) -> usize {
        self.table.iter().fold(0usize, |total, ks_table| {
            let context = &ks_table.context;
            let cells = match context.ks_config.key_type() {
                KeyType::Uniform(config) => config.num_cells(&context.ks_config),
                KeyType::PrefixedUniform(_) => ks_table.cell_index.read().len(),
            };
            total.saturating_add(cells.max(1).saturating_mul(context.max_dirty_keys()))
        })
    }

    /// Apply the entries replay buffered so far and flush every cell that
    /// crossed its dirty bound, so the next batch of records starts from an
    /// empty buffer.
    ///
    /// Runs on the replay thread: replay has no readers and no flusher
    /// threads yet, so each cell's merge and its flush happen under that
    /// cell's row lock, one cell at a time. Cells below their bound keep
    /// their entries in memory, exactly as they would on the live path.
    ///
    /// See [`Self::apply_replay_buffer`] for why the entries are merged
    /// rather than replaced, and `wal_replay` for the budget and the
    /// batch-boundary rule that makes a spill safe.
    pub(crate) fn spill_replay_buffer<L: Loader<Position = P>>(
        &self,
        buffer: &mut ReplayBuffer<P>,
        loader: &L,
    ) -> Result<(), L::Error> {
        for ks_idx in 0..buffer.num_keyspaces() {
            let by_cell = buffer.take_ks::<true>(ks_idx);
            if by_cell.is_empty() {
                continue;
            }
            let ks_table = &self.table[ks_idx];
            for (cell, entries) in by_cell {
                let mutex_idx = ks_table.context.ks_config.mutex_for_cell(&cell);
                let mut row = self.row_by_mutex(&ks_table.context, mutex_idx);
                let entry = self.entry_mut(&mut row, &cell);
                entry.merge_replay_buffer(entries, loader);
                if self.too_many_dirty(entry) {
                    entry.sync_flush(loader, RelocationFlush::None)?;
                }
            }
        }
        Ok(())
    }

    /// Apply a batch of pending operations that all share the same mutex shard,
    /// acquiring the mutex only once.
    pub(crate) fn apply_pending_batch(
        &self,
        context: &KsContext,
        mutex_idx: usize,
        ops: &[(CellId, &PendingBatchOp, P)],
        transaction: &Transaction,
    ) {
        let mut row = self.row_by_mutex(context, mutex_idx);
        for (cell_id, op, position) in ops {
            let entry = self.entry_mut(&mut row, cell_id);
            match op {
                PendingBatchOp::Insert {
                    reduced_key,
                    lru_update,
                } => {
                    entry.pending_data.insert(
                        reduced_key.clone(),
                        *position,
                        lru_update.clone(),
                        transaction,
                    );
                }
                PendingBatchOp::Remove { reduced_key } => {
                    entry
                        .pending_data
                        .remove(reduced_key.clone(), *position, transaction);
                }
            }
        }
        // One update of the shared gauge per group, under the row lock: every
        // decrement of these entries takes that lock too.
        context.pending_table_len.add(ops.len() as i64);
        self.ks_table(&context.ks_config).pending_dirty[mutex_idx].store(true, Ordering::Release);
    }

    pub fn update_lru(
        &self,
        context: &KsContext,
        reduced_key: Bytes,
        full_key: Bytes,
        value: Bytes,
    ) {
        if context.ks_config.value_cache_size().is_none() {
            return;
        }
        let (mut row, cell) = self.row(context, &reduced_key);
        let entry = self.entry_mut(&mut row, &cell);
        let reduced_key = reduced_key.into_owned();
        let full_key = full_key.into_owned();
        let value = value.into_owned();
        let delta: i64 = (reduced_key.len() + full_key.len() + value.len()) as i64;
        let previous = {
            let Some(value_lru) = &mut entry.value_lru else {
                unreachable!()
            };
            value_lru.push(reduced_key, (full_key, value))
        };
        entry.apply_lru_change(previous, delta);
    }

    /// Install a value the read path fetched from its owner, but only while
    /// `position` is still the key's latest index position. `resolved` is that
    /// position and what [`Self::get_stamped`] put into its stamp when it
    /// answered it, or an empty stamp.
    ///
    /// [`Self::update_lru`] installs unconditionally, which the native
    /// in-process read path gets away with: its resolve and its fill are two
    /// steps of one call, so a stale fill is normally overwritten by the newer
    /// write's own publication fill. A remote read resolves a position at a cut,
    /// fetches the member over the network and only then fills, so a newer
    /// publication can land in between. Installing the older value would leave
    /// the LRU serving it to every read whose cut covers the newer write,
    /// because [`Self::get_checkpoint`] trusts that a resident entry holds the
    /// key's latest value. This keeps that invariant: a superseded position
    /// fills nothing.
    ///
    /// The position is still the latest when memory holds the key at it, or
    /// when memory holds nothing for the key and its level blobs are the ones
    /// the resolve saw: a write applied after the resolve stays in memory until
    /// a flush, and a flush writes new blobs at new index positions. So the
    /// order resolve, newer write, flush, unload, refill changes the stamp and
    /// fills nothing; without the flush, memory still holds the newer write or
    /// its tombstone.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn refill_lru<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        reduced_key: Bytes,
        resolved: (P, &LevelStamp),
        full_key: Bytes,
        value: Bytes,
        loader: &L,
    ) {
        if context.ks_config.value_cache_size().is_none() {
            return;
        }
        let (mut row, cell) = self.row(context, &reduced_key);
        let entry = self.entry_mut(&mut row, &cell);
        if entry.value_lru.is_none() {
            return;
        }
        // Apply a committed batch that is still pending, exactly as the lookup
        // that produced `position` does (see `get_checkpoint`).
        entry.promote_pending(loader);
        let (position, stamp) = resolved;
        let in_memory = match entry.state {
            // Unloaded holds no data, and `get` refuses it.
            LargeTableEntryState::Unloaded => None,
            _ => entry.get(reduced_key.as_ref()),
        };
        let latest = match in_memory {
            // A tombstone reads as an invalid position.
            Some(found) => found == position,
            None => !stamp.is_empty() && *stamp == entry.level_stamp(reduced_key.as_ref()),
        };
        if !latest {
            return;
        }
        let reduced_key = reduced_key.into_owned();
        let full_key = full_key.into_owned();
        let value = value.into_owned();
        let delta: i64 = (reduced_key.len() + full_key.len() + value.len()) as i64;
        let previous = {
            let Some(value_lru) = &mut entry.value_lru else {
                return;
            };
            value_lru.push(reduced_key, (full_key, value))
        };
        entry.apply_lru_change(previous, delta);
    }

    pub fn get<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        k: &[u8],
        loader: &L,
    ) -> Result<GetResult<P>, L::Error> {
        self.get_stamped(context, k, loader, None)
    }

    /// [`Self::get`] that, when it walks the on-disk levels, puts the stamp of
    /// those levels into `stamp`, taken under the same row lock hold as the
    /// walk's level list. A refill of a key that memory does not hold needs it.
    pub(crate) fn get_stamped<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        k: &[u8],
        loader: &L,
        stamp: Option<&mut LevelStamp>,
    ) -> Result<GetResult<P>, L::Error> {
        let (mut row, cell) = self.row(context, k);
        let entry = row.try_entry_mut(&cell);
        let Some(entry) = entry else {
            return Ok(context.report_lookup_result(None, LookupSource::Prefix));
        };

        // Important: promote_pending must be called before checking LRU cache
        // to ensure pending deletes are processed and LRU is updated correctly
        entry.promote_pending(loader);

        if let Some(value_lru) = &mut entry.value_lru
            && let Some((full_key, value)) = value_lru.get(k)
        {
            context.inc_lookup_result(LookupResult::Found, LookupSource::Lru);
            return Ok(GetResult::<P>::Value(full_key.clone(), value.clone()));
        }

        if entry.bloom_filter_not_found(k) {
            return Ok(context.report_lookup_result(None, LookupSource::Bloom));
        }
        if entry.state == LargeTableEntryState::Empty {
            return Ok(context.report_lookup_result(None, LookupSource::Cache));
        }
        // Probe the in-memory overlay first. For Loaded/DirtyLoaded, `entry.data`
        // holds L0 + overlay and a hit wins (valid position = Found; INVALID =
        // tombstone shadowing deeper levels). For DirtyUnloaded it holds just
        // the overlay. Unloaded has empty data by invariant but `entry.get`
        // panics there, so skip it.
        if entry.state != LargeTableEntryState::Unloaded
            && let Some(found) = entry.get(k)
        {
            return Ok(context
                .report_lookup_result(found.is_valid().then_some(found), LookupSource::Cache));
        }
        // Build the reader list while holding the mutex — otherwise a concurrent
        // relocation could delete the backing blob before we open it. The
        // key-aware form keeps a sharded cell to a single shard reader.
        let level_positions = entry.disk_levels_to_walk_for_key(k);
        if let Some(stamp) = stamp {
            *stamp = entry.level_stamp(k);
        }
        if level_positions.is_empty() {
            // No on-disk levels left to consult (e.g., Loaded cell with just
            // `[L0]` — entry.data is authoritative and already missed).
            return Ok(context.report_lookup_result(None, LookupSource::Cache));
        }
        // Allocate index readers **before** dropping the mutex — this ensures
        // that we can read from the index even if a relocation is concurrently
        // deleting the underlying blobs. See also test_concurrent_index_reclaim.
        let mut index_readers: SmallVec<[_; INLINE_LEVELS]> = SmallVec::new();
        for pos in &level_positions {
            index_readers.push(loader.index_reader(*pos)?);
        }
        // drop row to avoid holding mutex during IO
        drop(row);

        Ok(self.lookup_disk_levels(context, index_readers, k))
    }

    /// Walk the on-disk index levels (readers already opened under the row
    /// lock) for `k`, returning the first hit. Shared by the value [`Self::get`]
    /// and checkpoint [`Self::get_checkpoint`] read paths — both consult disk
    /// identically once the in-memory overlay misses.
    ///
    /// `readers` must be ordered shallowest level first and be non-empty
    /// (callers short-circuit when there are no on-disk levels). The row lock
    /// must already be dropped.
    fn lookup_disk_levels(
        &self,
        context: &KsContext,
        readers: SmallVec<[WalRandomRead; INLINE_LEVELS]>,
        k: &[u8],
    ) -> GetResult<P> {
        let ks = &context.ks_config;
        self.fp.fp_lookup_after_lock_drop();
        let now = Instant::now();
        // todo - consider only doing block_in_place for the syscall random reader
        // TODO: handle entries that may be removed by relocation but are still referenced in the index
        let (result, read_type, terminal_level) = runtime::block_in_place(|| {
            // `readers` is non-empty (guarded by callers' `level_positions.is_empty()`
            // check), and the loop reassigns `last_read_type` on every iteration
            // before the early-return branches can fire — so the init is just a seed.
            // The read type is taken *after* the level is read: a `CachedFill`
            // reader only knows whether it led the fill once it has resolved.
            let mut last_read_type = ReadType::Cached;
            let mut last_level = 0usize;
            for (level, reader) in readers.iter().enumerate() {
                let found = ks
                    .index_format()
                    .lookup_unloaded::<P>(ks, reader, k, &self.metrics);
                last_read_type = reader.read_type();
                last_level = level;
                match found {
                    // Valid hit — return it.
                    Some(pos) if pos.is_valid() => return (Some(pos), last_read_type, level),
                    // On-disk tombstone shadows any key in deeper levels.
                    Some(_) => return (None, last_read_type, level),
                    // Miss on this level — continue to the next one.
                    None => {}
                }
            }
            (None::<P>, last_read_type, last_level)
        });
        context
            .lookup_mcs_histogram(read_type)
            .observe(now.elapsed().as_micros() as f64);
        context.report_lookup_result(result, LookupSource::for_level(terminal_level))
    }

    /// Checkpoint read: a point-in-time view of `k` as of the WAL frontier
    /// `last_processed`, captured by a
    /// [`crate::wal::tracker::WalTrackerLatch`].
    ///
    /// Differs from [`Self::get`] in how the in-memory overlay is read: it is
    /// probed with [`LargeTableEntry::get_at`], which ignores index positions
    /// at or above `last_processed` (writes that landed after the checkpoint
    /// frontier). On-disk levels are walked identically to `get` — every
    /// on-disk entry is below the latched frontier by the `promote_to_flat`
    /// invariant (see [`IndexTable::get_at`]), so no extra filtering is needed.
    ///
    /// The bloom filter and value LRU are both reused, soundly:
    ///   - The bloom only ever yields true negatives ("key not in this cell").
    ///     Its key set is a superset of every key with any index entry, so a
    ///     negative means the key is absent from the index entirely — and the
    ///     checkpoint reads that same index, so it would also miss.
    ///   - The LRU holds the *latest* value, which may postdate the frontier,
    ///     so it is consulted only when the key has not been written since the
    ///     checkpoint — i.e. its as-of-frontier position equals its latest
    ///     position (`entry.get(k) == as_of`). Then the cached value matches.
    pub fn get_checkpoint<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        k: &[u8],
        last_processed: P::Cut,
        loader: &L,
    ) -> Result<GetResult<P>, L::Error> {
        self.get_checkpoint_impl::<L, false>(context, k, last_processed, loader)
    }

    /// Cut-checked lookup that also serves the native per-cell value LRU for a
    /// clean `Unloaded` cell when the requested cut covers the cell's whole
    /// flushed prefix (`cut >= entry.last_processed`). Native `Db::get` checks
    /// the LRU before the index state, so an unloaded cell's live read is
    /// answered without an owner round trip; a checkpoint below the flush
    /// frontier still resolves the index position so the per-key as-of rule is
    /// unchanged. Only the hybrid coordinator calls this.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn get_checkpoint_cached<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        k: &[u8],
        last_processed: P::Cut,
        loader: &L,
    ) -> Result<GetResult<P>, L::Error> {
        self.get_checkpoint_impl::<L, true>(context, k, last_processed, loader)
    }

    fn get_checkpoint_impl<L: Loader<Position = P>, const UNLOADED_LRU: bool>(
        &self,
        context: &KsContext,
        k: &[u8],
        last_processed: P::Cut,
        loader: &L,
    ) -> Result<GetResult<P>, L::Error> {
        let (mut row, cell) = self.row(context, k);
        let entry = row.try_entry_mut(&cell);
        let Some(entry) = entry else {
            return Ok(context.report_lookup_result(None, LookupSource::Prefix));
        };

        // Apply pending committed ops to the overlay before reading; the offset
        // filter in `get_at` discards any that postdate the checkpoint. Mirrors
        // the ordering in `get`.
        entry.promote_pending(loader);

        if UNLOADED_LRU
            && last_processed >= entry.last_processed
            && match entry.state {
                LargeTableEntryState::Unloaded => true,
                LargeTableEntryState::DirtyUnloaded => entry.data.get(k).is_none(),
                _ => false,
            }
            && let Some(value_lru) = &mut entry.value_lru
            && let Some((full_key, value)) = value_lru.get(k)
        {
            context.inc_lookup_result(LookupResult::Found, LookupSource::Lru);
            return Ok(GetResult::<P>::Value(full_key.clone(), value.clone()));
        }
        if entry.bloom_filter_not_found(k) {
            return Ok(context.report_lookup_result(None, LookupSource::Bloom));
        }
        if entry.state == LargeTableEntryState::Empty {
            return Ok(context.report_lookup_result(None, LookupSource::Cache));
        }
        if entry.state != LargeTableEntryState::Unloaded
            && let Some(found) = entry.get_at(k, last_processed)
        {
            let Some(as_of) = found.is_valid().then_some(found) else {
                // Deleted as of the frontier — shadows deeper levels.
                return Ok(context.report_lookup_result(None, LookupSource::Cache));
            };
            // Serve from the value LRU only when the key is unchanged since the
            // checkpoint (its as-of-frontier position is also its latest one);
            // otherwise the cache holds a newer value. The `is_some` gate comes
            // first so keyspaces without a value cache skip the extra
            // `entry.get(k)` index lookup entirely (a leading `let Some(..) =
            // &mut entry.value_lru` would instead hold a borrow across it).
            if entry.value_lru.is_some()
                && entry.get(k) == Some(as_of)
                && let Some(value_lru) = &mut entry.value_lru
                && let Some((full_key, value)) = value_lru.get(k)
            {
                context.inc_lookup_result(LookupResult::Found, LookupSource::Lru);
                return Ok(GetResult::<P>::Value(full_key.clone(), value.clone()));
            }
            return Ok(context.report_lookup_result(Some(as_of), LookupSource::Cache));
        }
        let level_positions = entry.disk_levels_to_walk_for_key(k);
        if level_positions.is_empty() {
            return Ok(context.report_lookup_result(None, LookupSource::Cache));
        }
        let mut index_readers: SmallVec<[_; INLINE_LEVELS]> = SmallVec::new();
        for pos in &level_positions {
            index_readers.push(loader.index_reader(*pos)?);
        }
        // drop row to avoid holding mutex during IO
        drop(row);

        Ok(self.lookup_disk_levels(context, index_readers, k))
    }

    fn entry_mut<'a>(&self, row: &'a mut Row<P>, cell: &CellId) -> &'a mut LargeTableEntry<P> {
        let ks_table = if row.context.ks_config.needs_large_table_cell_index() {
            Some(self.ks_table(&row.context.ks_config))
        } else {
            None
        };
        let (entry, created) = row.entry_mut(cell);
        if created && let Some(ks_table) = ks_table {
            ks_table
                .cell_index
                .write()
                .insert(cell.assume_bytes_id().clone());
        }
        entry
    }

    pub fn is_empty(&self) -> bool {
        self.table
            .iter()
            .all(|m| m.rows.mutexes().iter().all(|m| m.lock().entries.is_empty()))
    }

    /// Promotes pending entries for cells whose dirty flag was set by the commit path.
    /// Called by the event-driven pending-promotion thread immediately after batches commit.
    ///
    /// Only processes mutex shards assigned to this shard: `mutex_idx % num_shards == shard_idx`.
    /// Commits that arrive after the flag is swapped to false will set it again and be
    /// processed on the next wakeup, or caught by the flat-promotion fallback.
    pub(crate) fn promote_dirty_pending<L: Loader<Position = P>>(
        &self,
        loader: &L,
        shard_idx: usize,
        num_shards: usize,
    ) -> Result<(), L::Error> {
        self.fp.fp_promote_dirty_pending();
        for ks_table in &self.table {
            for (mutex_idx, flag) in ks_table.pending_dirty.iter().enumerate() {
                if mutex_idx % num_shards == shard_idx && flag.swap(false, Ordering::Acquire) {
                    let mut row = ks_table
                        .rows
                        .lock(mutex_idx, &ks_table.context.large_table_contention);
                    for entry in row.entries.iter_mut() {
                        entry.promote_pending_and_check_flush(loader, &self.flusher)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Promotes one `(keyspace, mutex)` shard for the hybrid's dirty queue.
    /// The hybrid owns the queue and its wakeups; native promotion continues
    /// to use [`Self::promote_dirty_pending`] unchanged.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn promote_pending_shard<L: Loader<Position = P>>(
        &self,
        loader: &L,
        ks_idx: usize,
        mutex_idx: usize,
    ) -> Result<(), L::Error> {
        let Some(ks_table) = self.table.get(ks_idx) else {
            return Ok(());
        };
        let mut row = ks_table
            .rows
            .lock(mutex_idx, &ks_table.context.large_table_contention);
        for entry in row.entries.iter_mut() {
            entry.promote_pending_and_check_flush(loader, &self.flusher)?;
        }
        Ok(())
    }

    /// Compacts BTreeMap index entries into flat sorted arrays for all cells in all keyspaces.
    /// Also reports remaining pending entry counts per keyspace to metrics.
    /// Runs on a 10-second polling cadence, independently of the pending-promotion thread.
    pub(crate) fn promote_flat_job<L: Loader<Position = P>>(
        &self,
        loader: &L,
    ) -> Result<(), L::Error> {
        for ks_table in &self.table {
            let mut total_remaining = 0;
            for mutex in ks_table.rows.mutexes() {
                // Phase 1: under lock — promote any remaining pending entries and check flush.
                // promote_pending must run before flush to ensure pending entries are applied
                // before the flusher snapshots the index. The event-driven thread handles
                // the common case; this is a 1-second catch-all for anything it missed.
                //
                // Capture each entry's promote threshold under the lock: if a flush is in
                // flight (`pending_last_processed = Some(P)`) we must not promote past P,
                // because `clear_after_flush` will run with that P and assume all flat
                // entries are processed by it. Otherwise the current loader position is
                // fine — it only ever advances, so a later observer sees the invariant
                // "flat offset < observed last_processed" preserved.
                let snapshots: Vec<(CellId, Arc<IndexTable<P>>, P::Cut)> = {
                    let mut row = mutex.lock();
                    let loader_lp = loader.last_processed();
                    let mut snapshots = Vec::with_capacity(row.entries.iter().count());
                    for entry in row.entries.iter_mut() {
                        let remaining =
                            entry.promote_pending_and_check_flush(loader, &self.flusher)?;
                        total_remaining += remaining;
                        let threshold = entry.pending_last_processed.unwrap_or(loader_lp);
                        let arc = entry.data.clone_shared();
                        snapshots.push((entry.cell.clone(), arc, threshold));
                    }
                    snapshots
                    // lock released here
                };

                // Phase 2: outside the lock — clone each snapshot and compact BTreeMap into flat.
                // If a writer modifies an entry concurrently it will clone on make_mut
                // (ArcCow semantics); the same_shared check below detects this and discards stale work.
                let promoted: Vec<(CellId, Arc<IndexTable<P>>, IndexTable<P>)> = snapshots
                    .iter()
                    .filter_map(|(cell, arc, threshold)| {
                        // Single decision point: failing cells skip the deep
                        // clone; passing cells drain without re-checking.
                        if !arc.should_promote_to_flat(*threshold) {
                            return None;
                        }
                        let mut table = (**arc).clone();
                        table.promote_to_flat_unconditionally(*threshold);
                        Some((cell.clone(), arc.clone(), table))
                    })
                    .collect();

                // Phase 3: re-acquire lock — write back promoted table only if the entry was
                // not modified while we were outside the lock, then update metrics.
                if !promoted.is_empty() {
                    self.fp.fp_promote_flat_before_write_back();
                    let mut row = mutex.lock();
                    for (cell, arc, promoted_table) in promoted {
                        let Some(entry) = row.try_entry_mut(&cell) else {
                            continue;
                        };
                        if entry.data.same_shared(&arc) {
                            entry.data = ArcCow::new_owned(promoted_table);
                        } else {
                            self.metrics.promote_flat_arc_miss.inc();
                        }
                        entry.report_loaded_keys_count();
                    }
                }
            }
            self.metrics
                .pending_promotion_job_remaining
                .with_label_values(&[ks_table.context.name()])
                .set(total_remaining as i64);
        }
        Ok(())
    }

    /// Test-only: drains every cell's BTreeMap into its flat buffer under the
    /// row lock, bypassing `PROMOTE_THRESHOLD`. Unlike `promote_flat_job`,
    /// this does not call `promote_pending_and_check_flush` or trigger
    /// flushes — it just performs the compaction step. Skips cells whose
    /// BTreeMap is empty to avoid spurious `make_mut` (Arc clone) that would
    /// break `same_shared` on the flusher's snapshot. Lets concurrent tests
    /// reliably open the `insert → promote → remove → FlushLoaded` window
    /// that triggered the `clean_self` stale-record bug without needing
    /// 128+ keys per cell.
    ///
    /// The promote threshold is captured the same way `promote_flat_job`
    /// does: `last_processed` is read before `promote_pending` under the row
    /// lock, then `entry.pending_last_processed.unwrap_or(loader_lp)`. The
    /// `promote_pending` matters: a committed batch op still in
    /// `pending_data` must land in `data` before anything newer is promoted
    /// out of it, which is what lets `IndexTable::checked_insert` order a
    /// write against `data` alone. Passing `u64::MAX` instead would promote
    /// unprocessed entries too and falsify the test against the real
    /// production invariant.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_promote_flat_force<L: Loader<Position = P>>(&self, loader: &L) {
        for ks_table in &self.table {
            for mutex in ks_table.rows.mutexes() {
                let mut row = mutex.lock();
                let loader_lp = loader.last_processed();
                for entry in row.entries.iter_mut() {
                    entry.promote_pending(loader);
                    if entry.data.data_btree_is_empty() {
                        continue;
                    }
                    let threshold = entry.pending_last_processed.unwrap_or(loader_lp);
                    let table = entry.data.make_mut();
                    table.promote_to_flat_force(threshold);
                }
            }
        }
    }

    fn too_many_dirty(&self, entry: &mut LargeTableEntry<P>) -> bool {
        if entry.state.is_dirty() {
            let dirty_count = entry.data.dirty_count();
            entry
                .context
                .excess_dirty_keys(dirty_count.saturating_sub(entry.unload_jitter))
        } else {
            false
        }
    }

    fn row(&self, context: &KsContext, k: &[u8]) -> (RowGuard<'_, P>, CellId) {
        let cell = context.ks_config.cell_id(k);
        let mutex = context.ks_config.mutex_for_cell(&cell);
        let row = self.row_by_mutex(context, mutex);
        (row, cell)
    }

    fn row_by_mutex(&self, context: &KsContext, mutex: usize) -> RowGuard<'_, P> {
        let ks_table = self.ks_rows(&context.ks_config);
        ks_table.lock(mutex, &context.large_table_contention)
    }

    /// Locks the row for a cell, waiting for any pending async flush to complete.
    ///
    /// On success, the returned cell has pending_last_processed = None.
    ///
    /// This is not suitable for frequent user-facing operations as it blocks current thread
    /// via sleep while it waits for pending flush to finish.
    fn lock_cell_waiting_for_flush(&self, context: &KsContext, cell: &CellId) -> RowGuard<'_, P> {
        self.lock_cell_waiting_for_flush_with(context, cell, || ())
            .1
    }

    /// Like `lock_cell_waiting_for_flush`, but also holds `relocation_flushes`
    /// shared, taken before the row lock: a rebuild waiting for the write
    /// lock blocks new readers, and a relocation flush in flight re-locks its
    /// row to complete while it holds its read lock. Neither is held while it
    /// waits for a pending flush, so a control-region rebuild never waits on
    /// that wait.
    fn lock_cell_for_relocation_flush(
        &self,
        context: &KsContext,
        cell: &CellId,
    ) -> (RwLockReadGuard<'_, ()>, RowGuard<'_, P>) {
        self.lock_cell_waiting_for_flush_with(context, cell, || self.relocation_flushes.read())
    }

    /// Like `lock_cell_waiting_for_flush`, but returns the recorded background
    /// error when a distributed index save failed. Native callers keep the
    /// upstream wait unchanged.
    #[cfg(feature = "experimental-distributed")]
    fn lock_cell_waiting_for_flush_checked(
        &self,
        context: &KsContext,
        cell: &CellId,
    ) -> DbResult<RowGuard<'_, P>> {
        self.lock_cell_waiting_for_flush_checked_with(context, cell, || ())
            .map(|((), row)| row)
    }

    /// [`Self::lock_cell_waiting_for_flush_with`] that returns the recorded
    /// background error instead of waiting for a flush that cannot complete.
    #[cfg(feature = "experimental-distributed")]
    fn lock_cell_waiting_for_flush_checked_with<G>(
        &self,
        context: &KsContext,
        cell: &CellId,
        before_lock: impl Fn() -> G,
    ) -> DbResult<(G, RowGuard<'_, P>)> {
        let mutex = context.ks_config.mutex_for_cell(cell);
        let ks_table = self.ks_rows(&context.ks_config);

        loop {
            self.check_background_health()?;
            let guard = before_lock();
            let mut row = ks_table.lock(mutex, &context.large_table_contention);

            if let Some(entry) = row.try_entry_mut(cell)
                && entry.pending_last_processed.is_some()
            {
                drop(row);
                drop(guard);
                self.fp.fp_waiting_for_flush();
                thread::sleep(Duration::from_millis(50));
                continue;
            }

            return Ok((guard, row));
        }
    }

    /// Writes the re-points of one cell that no blob holds, on the calling
    /// thread, as native relocation writes them during its copy
    /// ([`Self::sync_flush_for_relocation`]). The re-points are already in
    /// the cell's table, so this is an ordinary flush, with the byte stamp a
    /// distributed flush commits. A cell without an unwritten re-point is left
    /// alone. A checkpoint latch at or below a re-point keeps it in memory;
    /// the store that covers the stripe then finds it. Returns the blob
    /// positions the flush removed.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn flush_repointed_cell<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        cell_id: &CellId,
        loader: &L,
    ) -> Result<LevelPositions, CellUpdateError<L::Error>> {
        // Only the calling relocation thread marks a re-point, so an unmarked
        // cell stays so: no wait for it, and not the flush gate.
        let unmarked = self
            .ks_rows(&context.ks_config)
            .lock(
                context.ks_config.mutex_for_cell(cell_id),
                &context.large_table_contention,
            )
            .try_entry_mut(cell_id)
            .is_none_or(|entry| entry.extra.unflushed_repoint() == P::Cut::NONE);
        if unmarked {
            return Ok(LevelPositions::new());
        }
        // `in_flight` as in `sync_flush_for_relocation`: the sparse index GC of
        // a concurrent store waits for this flush, whose blob the cell does
        // not name yet.
        let (in_flight, mut row) = self
            .lock_cell_waiting_for_flush_checked_with(context, cell_id, || {
                self.relocation_flushes.read()
            })
            .map_err(CellUpdateError::Background)?;
        let Some(entry) = row.try_entry_mut(cell_id) else {
            return Ok(LevelPositions::new());
        };
        // Read before `promote_pending`, as a flush does.
        let (last_processed, flushed_at) = loader.last_processed_with_bytes();
        entry.promote_pending(loader);
        if entry.extra.unflushed_repoint() == P::Cut::NONE {
            return Ok(LevelPositions::new());
        }
        if context.ks_config.unloading_disabled() {
            let before = entry.level_positions();
            entry
                .sync_flush(loader, RelocationFlush::None)
                .map_err(CellUpdateError::Loader)?;
            return Ok(entry.dropped_positions(before));
        }
        // A marked cell is dirty: a flush that leaves it clean clears the mark.
        let Some(flush_kind) = entry.flush_kind(HashSet::new(), last_processed) else {
            return Ok(LevelPositions::new());
        };
        entry.pending_last_processed = Some(last_processed);
        entry.set_pending_flushed_at(flushed_at);
        drop(row);

        let pending = PendingRelocationFlush {
            table: self,
            context,
            cell_id,
            marker_taken: false,
            _in_flight: Some(in_flight),
        };
        let flushed = handle_command(
            loader,
            &IndexFlushCommand::new(context.id(), cell_id.clone(), flush_kind),
            context,
            RelocationFlush::None,
        );
        let Some((original_index, new_levels)) = flushed else {
            return Ok(LevelPositions::new());
        };
        self.fp.fp_relocation_flush_before_completion();
        Ok(pending.complete_with_loader(loader, original_index, new_levels))
    }

    /// Takes `before_lock()` and then the cell's row lock, until the cell has
    /// no pending flush; both are released before each wait.
    fn lock_cell_waiting_for_flush_with<G>(
        &self,
        context: &KsContext,
        cell: &CellId,
        before_lock: impl Fn() -> G,
    ) -> (G, RowGuard<'_, P>) {
        let mutex = context.ks_config.mutex_for_cell(cell);
        let ks_table = self.ks_rows(&context.ks_config);

        loop {
            let guard = before_lock();
            let mut row = ks_table.lock(mutex, &context.large_table_contention);

            if let Some(entry) = row.try_entry_mut(cell)
                && entry.pending_last_processed.is_some()
            {
                // A flush is in progress, wait for it to complete
                drop(row);
                drop(guard);
                self.fp.fp_waiting_for_flush();
                thread::sleep(Duration::from_millis(50));
                continue;
            }

            return (guard, row);
        }
    }

    /// Returns the **as-of-`last_processed`** index view for a cell: the on-disk
    /// levels merged under the in-memory overlay, with the overlay reduced to its
    /// below-`last_processed` positions. Returns `None` if the cell doesn't exist.
    ///
    /// Used by relocation, which must relocate the as-of-frontier value of every
    /// key (not the live latest) so a held checkpoint can still read it after GC
    /// reclaims the original WAL file.
    ///
    /// Correctness hinge: the overlay is filtered (`retain_processed`) on its
    /// full position lists BEFORE any latest-per-key collapse downstream (the
    /// relocation consumer serializes latest-per-key). A key with a
    /// below-frontier write shadowed by a post-frontier overwrite holds both
    /// positions in the overlay; filtering first leaves the below-frontier
    /// position as the key's latest, so the collapse yields the as-of value.
    /// The view is built on a clone, without `maybe_load`, so the live cell
    /// stays unloaded and its overlay untouched. `retain_processed`
    /// touches only `data`; disk-derived levels are merged unfiltered (they are
    /// as-of-safe by the unprocessed-write retention invariant — see `crate::checkpoint`).
    pub(crate) fn get_index_for_cell<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        cell_id: &CellId,
        loader: &L,
        last_processed: P::Cut,
    ) -> Result<Option<CellAsOfView<P>>, L::Error> {
        let mutex_index = context.ks_config.mutex_for_cell(cell_id);
        let mut row = self.row_by_mutex(context, mutex_index);

        let entry = match row.try_entry_mut(cell_id) {
            Some(entry) => entry,
            None => return Ok(None), // Cell doesn't exist
        };

        entry.promote_pending(loader);

        // As-of overlay: clone the (uncollapsed) in-memory overlay and drop its
        // post-frontier positions before any merge collapses to latest-per-key.
        let mut overlay = IndexTable::clone(&entry.data);
        overlay.retain_processed(last_processed);

        // Top = the overlay over L0. For an unloaded cell L0 is still on disk
        // (not folded into `entry.data`), so load it and merge the overlay
        // over it. For a loaded cell L0 already lives in `entry.data` (and
        // thus `overlay`).
        let mut top = match entry.levels().l0() {
            Some(l0_pos) if entry.as_unloaded_state().is_some() => {
                loader.load(&entry.context.ks_config, l0_pos)?
            }
            _ => IndexTable::<P>::default(),
        };
        top.merge_dirty_and_clean(&overlay);

        // The levels below L0 — the L1 blob, or every shard — are decoded one
        // at a time while the view is iterated. Their readers are opened
        // here, under the row lock, for the same reason `get` and the
        // iterator open theirs: a concurrent flush may replace these blobs
        // and a later snapshot unlink their file, but an open reader keeps
        // its blob readable. Like every reader-based path, the reads skip
        // the frame CRC.
        let below_l0: Vec<WalRandomRead> = entry
            .levels()
            .iter_below_l0()
            .map(|pos| loader.index_scan_reader(pos))
            .collect::<Result<_, _>>()?;
        // The view shadows each level only with `top`, which is right because
        // the levels below L0 are key-disjoint: one L1 blob, or the shards.
        assert!(
            below_l0.len() <= 1 || entry.levels().is_sharded(),
            "levels below L0 must be one L1 blob or the shards"
        );
        Ok(Some(CellAsOfView { top, below_l0 }))
    }

    /// Flushes a cell for relocation and returns once the cell's levels
    /// reference the result. Returns the blob positions the flush removed
    /// from the cell's levels so the caller can retire them (empty if the
    /// cell does not exist).
    ///
    /// On an unloading-enabled cell the row lock is held only to start the
    /// flush and to apply its result. The flush itself (loading the cell's
    /// levels, re-pointing or cutting entries, writing the new blobs) runs
    /// on the calling thread between the two, as on a flusher thread, so it
    /// does not stall writes to the cell or to the other cells of its row.
    /// It costs I/O in the size of the cell (or of the shards it touches),
    /// not of the relocated batch. The cell is marked with a pending flush
    /// meanwhile, which keeps every other flush and load off it, and writes
    /// that land meanwhile stay in the overlay and are reconciled at
    /// completion exactly like writes that race an async flush.
    ///
    /// An unloading-disabled cell is still flushed under the row lock: its
    /// completion rebuilds the loaded table from the new blob
    /// (`rebase_on_as_of`) instead of reconciling against the flushed
    /// snapshot, and has not been made safe for writes that race the flush.
    pub fn sync_flush_for_relocation<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        cell_id: &CellId,
        loader: &L,
        relocation: RelocationFlush<P>,
    ) -> Result<LevelPositions, L::Error> {
        // `in_flight` is held from before the flush starts, so a
        // control-region rebuild either waits for the flush or reads the
        // index writer's position before it, below every blob the flush
        // writes.
        let (in_flight, mut row) = self.lock_cell_for_relocation_flush(context, cell_id);

        let entry = match row.try_entry_mut(cell_id) {
            Some(entry) => entry,
            None => return Ok(LevelPositions::new()), // Cell doesn't exist
        };

        entry.promote_pending(loader);

        if context.ks_config.unloading_disabled() {
            // Flushed and applied under the row lock: no rebuild needs to
            // wait for it.
            drop(in_flight);
            let before = entry.level_positions();
            entry.sync_flush(loader, relocation)?;
            return Ok(entry.dropped_positions(before));
        }

        let flush_clean = !matches!(relocation, RelocationFlush::None);
        let Some(flush_kind) = entry.start_relocation_flush(loader, flush_clean) else {
            return Ok(LevelPositions::new());
        };
        drop(row);

        let pending = PendingRelocationFlush {
            table: self,
            context,
            cell_id,
            marker_taken: false,
            _in_flight: Some(in_flight),
        };
        let flushed = handle_command(
            loader,
            &IndexFlushCommand::new(context.id(), cell_id.clone(), flush_kind),
            context,
            relocation,
        );
        let Some((original_index, new_levels)) = flushed else {
            // Nothing to write; dropping `pending` clears the marker.
            return Ok(LevelPositions::new());
        };
        self.fp.fp_relocation_flush_before_completion();
        Ok(pending.complete(original_index, new_levels))
    }

    /// Returns once every relocation flush in flight at the call has
    /// completed or aborted. Such a flush writes its blobs before the cell's
    /// levels reference them, so until then a snapshot walk sees nothing
    /// live in their index file. A flush that starts after the call writes
    /// its blobs above the index writer's position at the call.
    pub(crate) fn wait_for_relocation_flushes(&self) {
        drop(self.relocation_flushes.write());
    }

    /// Runs `f` on a cell's merged index table and, when `f` reports a change,
    /// marks the cell dirty so the flusher persists it.
    ///
    /// For updates that rewrite positions of keys the cell already holds
    /// (a relocation or compaction pass of a versioned engine); not for new
    /// writes, which must go through [`Self::insert`] / [`Self::remove`] so the
    /// cell's frontier is anchored. The cell is locked waiting out any async
    /// flush, its pending table is promoted, and the L0 blob of an unloaded
    /// cell is merged first, so `f` sees the full current index of the cell. An
    /// unchanged unloaded cell stays unloaded.
    ///
    /// The wait for an in-flight flush is load-bearing, not a convenience:
    /// [`IndexTable::unmerge_flushed`] matches flushed entries to live ones by
    /// logical identity, so a re-point (same identity, new address) applied
    /// between a flush snapshot and its completion would be unmerged away as
    /// "already flushed" and lost. [`LargeTableEntry::update_index`] asserts
    /// that no flush is pending when the mutation applies.
    ///
    /// `last_processed` and `flushed_at` are left alone: the update changes no
    /// write order, so the cell's durable frontier and byte cadence stay valid.
    ///
    /// `f` returns `(result, changed)`. `Ok(None)` means there is nothing to
    /// update and `f` did not run: the cell does not exist, or it has never held
    /// an entry (an empty cell). The cell is never created.
    ///
    /// `f` also receives the entry's current [`IndexLevels`], read under the
    /// same cell lock. Index blobs are read without the row lock, as a native
    /// relocation flush reads them (see [`Self::sync_flush_for_relocation`]):
    /// the cell is marked with a pending flush meanwhile, so its levels do not
    /// change, a drop of the cell waits, and writes stay in the overlay.
    #[cfg(feature = "experimental-distributed")]
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "test-facing wrapper; production uses the cleanup variant"
        )
    )]
    pub(crate) fn update_cell_index<L: Loader<Position = P>, R>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        f: impl FnOnce(&mut IndexTable<P>, &IndexLevels) -> Result<(R, bool), L::Error>,
    ) -> Result<Option<R>, CellUpdateError<L::Error>> {
        type NoRead<P, E> = fn(Option<&IndexTable<P>>, &IndexLevels) -> Result<(), E>;
        self.update_cell_index_with_cleanup(
            context,
            cell,
            loader,
            |_, _| None::<NoRead<P, L::Error>>,
            |index, levels, _| f(index, levels),
            |_, _| {},
        )
    }

    /// [`Self::update_cell_index`] with reads of the levels below L0 and a
    /// cleanup step.
    ///
    /// `below` sees the in-memory table under the row lock and returns the read
    /// that `f` needs, if any. That read runs without the row lock and gets the
    /// L0 blob of an unloaded cell; `f` gets its result. `cleanup` runs under
    /// the same row lock as `f`, so a derived cache (the value LRU) is
    /// invalidated without releasing and reacquiring the row.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn update_cell_index_with_cleanup<L, B, D, R>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        below: impl FnOnce(&IndexTable<P>, &IndexLevels) -> Option<B>,
        f: impl FnOnce(&mut IndexTable<P>, &IndexLevels, Option<D>) -> Result<(R, bool), L::Error>,
        cleanup: impl FnOnce(&mut LargeTableEntry<P>, &R),
    ) -> Result<Option<R>, CellUpdateError<L::Error>>
    where
        L: Loader<Position = P>,
        B: FnOnce(Option<&IndexTable<P>>, &IndexLevels) -> Result<D, L::Error>,
    {
        let mut row = self
            .lock_cell_waiting_for_flush_checked(context, cell)
            .map_err(CellUpdateError::Background)?;
        let Some(entry) = row.try_entry_mut(cell) else {
            return Ok(None);
        };
        // Read before `promote_pending`, as a flush does (see
        // `unload_if_ks_enabled`).
        let last_processed = loader.last_processed();
        entry.promote_pending(loader);
        if entry.state.is_empty() {
            return Ok(None);
        }
        let below = below(&entry.data, &entry.levels);
        let l0 = entry.as_unloaded_state().and_then(|_| entry.levels.l0());
        let (mut row, l0, read) = if below.is_none() && l0.is_none() {
            (row, None, None)
        } else {
            entry.pending_last_processed = Some(last_processed);
            let levels = entry.levels.clone();
            drop(row);
            let mark = PendingRelocationFlush {
                table: self,
                context,
                cell_id: cell,
                marker_taken: false,
                _in_flight: None,
            };
            let l0 = l0
                .map(|position| loader.load(&context.ks_config, position))
                .transpose()
                .map_err(CellUpdateError::Loader)?;
            let read = below
                .map(|read| read(l0.as_ref(), &levels))
                .transpose()
                .map_err(CellUpdateError::Loader)?;
            (mark.unmark(), l0, read)
        };
        let Some(entry) = row.try_entry_mut(cell) else {
            return Ok(None);
        };
        entry.promote_pending(loader);
        let result = entry
            .update_index(l0, |index, levels| f(index, levels, read))
            .map_err(CellUpdateError::Loader)?;
        cleanup(entry, &result);
        Ok(Some(result))
    }

    fn ks_rows(&self, ks: &KeySpaceDesc) -> &<P as IndexPosition>::Rows<Row<P>> {
        &self
            .table
            .get(ks.id().as_usize())
            .expect("Table not found for ks")
            .rows
    }

    fn ks_table(&self, ks: &KeySpaceDesc) -> &KsTable<P> {
        self.table
            .get(ks.id().as_usize())
            .expect("Table not found for ks")
    }

    /// Provides a snapshot of this large table along with replay position in the wal for the snapshot.
    ///
    /// `replay_from` is the minimum of the non-empty cells' `last_processed`
    /// (see [`Self::ks_snapshot`]) and the WAL frontier read before the walk.
    /// The frontier bounds the writes the walk cannot see: a write landing in
    /// a cell after the walk visited it empty, or in a cell the walk never
    /// visits because that write creates it, was either in flight at the
    /// read, pinning the frontier at or below its position, or allocated
    /// later, at or above the WAL tail of that time. Replaying from the
    /// frontier covers both.
    pub(crate) fn snapshot<L: Loader<Position = P>>(
        &self,
        loader: &L,
    ) -> LargeTableSnapshot<P::Cut> {
        // Capture the frontier before iterating entries. It bounds the
        // minimum below; the empty-database case replays from it too.
        let mut replay_from = loader.snapshot_replay_bound();
        let mut data = Vec::with_capacity(self.table.len());
        #[cfg(feature = "experimental-distributed")]
        let mut flushed_at = BTreeMap::new();
        for ks_table in self.table.iter() {
            let (ks_data, ks_replay_from) = self.ks_snapshot(
                ks_table,
                loader,
                #[cfg(feature = "experimental-distributed")]
                &mut flushed_at,
            );
            data.push(ks_data);
            if let Some(ks_replay_from) = ks_replay_from {
                replay_from = cmp::min(replay_from, ks_replay_from);
            }
        }
        let data = LargeTableContainer { data };
        LargeTableSnapshot {
            data,
            replay_from,
            #[cfg(feature = "experimental-distributed")]
            flushed_at,
        }
    }

    /// Takes snapshot of a given key space.
    /// Returns (Snapshot, ReplayFrom).
    ///
    /// ReplayFrom is the minimum `last_processed` across all non-empty entries, or None if
    /// the keyspace has no non-empty entries. See docs/snapshot_mechanism.md for details.
    fn ks_snapshot<L: Loader<Position = P>>(
        &self,
        ks_table: &KsTable<P>,
        loader: &L,
        #[cfg(feature = "experimental-distributed")] flushed_at: &mut BTreeMap<(u8, CellId), u64>,
    ) -> KsSnapshot<P> {
        let mut replay_from: Option<P::Cut> = None;
        // Collect all cells from all rows into one BTreeMap
        let mut ks_data = BTreeMap::new();
        for mutex in ks_table.rows.mutexes() {
            let mut row = mutex.lock();
            for entry in row.entries.iter_mut() {
                // Important - read last_processed_wal_position before promote_pending.
                // See also comments in unload_if_ks_enabled.
                let (loader_last_processed, loader_flushed_at) = if P::SEPARATE_CADENCE {
                    loader.last_processed_with_bytes()
                } else {
                    (loader.last_processed(), 0)
                };
                entry.promote_pending(loader);
                entry.advance_clean_frontier(loader_last_processed, loader_flushed_at);
                #[cfg(feature = "experimental-distributed")]
                if P::SEPARATE_CADENCE {
                    let cell = (ks_table.context.id().0, entry.cell.clone());
                    flushed_at.insert(cell, entry.flushed_at());
                }
                // `entry.levels()` is the full on-disk level list for this
                // cell. Today it's always len 0 or 1; persisting it verbatim
                // means the snapshot shape will grow with no extra work once
                // the flusher emits L0 + L1.
                let snapshot_data =
                    SnapshotEntryData::from_levels(entry.levels().clone(), entry.last_processed);
                ks_data.insert(entry.cell.clone(), snapshot_data);
                // An empty entry's last_processed is meaningless; its first
                // write is covered by the frontier bound in `snapshot`.
                if !entry.state.is_empty() {
                    replay_from = Some(replay_from.map_or(entry.last_processed, |p: P::Cut| {
                        cmp::min(p, entry.last_processed)
                    }));
                }
            }
            drop(row);
            self.fp.fp_snapshot_after_row();
        }
        let metric = self
            .metrics
            .index_distance_from_tail
            .with_label_values(&[ks_table.context.name()]);
        match replay_from {
            None => metric.set(0),
            Some(position) => {
                if position == P::Cut::NONE {
                    metric.set(-1); // 0 indicates replay from beginning
                } else {
                    // This can go below 0 because tail_position is not synchronized
                    // and index position can be higher than the tail_position in rare cases
                    let tail_position = loader.current();
                    metric.set(position.saturating_lag(tail_position) as i64);
                }
            }
        }
        (ks_data, replay_from)
    }

    /// Takes a next entry in the large table.
    ///
    /// See Db::next_entry for documentation.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn next_entry<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        mut cell: CellId,
        mut prev_key: Option<Bytes>,
        loader: &L,
        end_cell_exclusive: &Option<CellId>,
        reverse: bool,
        caches: &mut IndexIterCaches,
        last_processed: Option<P::Cut>,
    ) -> Result<Option<IteratorResult<GetResult<P>>>, L::Error> {
        let ks_table = self.ks_rows(&context.ks_config);
        loop {
            // Phase 1 (under row lock): advance the per-cell state machine and
            // capture an `Arc<IndexTable>` snapshot of the in-memory overlay
            // along with the open readers we need for the on-disk levels.
            // For sharded cells, the shard-pickers in `IndexLevels` use
            // `prev_key`/`reverse` plus the per-shard `[min_key, max_key]`
            // to pick the single shard that holds the next key in
            // direction — no retries needed.
            let mutex_idx = context.ks_config.mutex_for_cell(&cell);
            let plan = {
                let mut row = ks_table.lock(mutex_idx, &context.large_table_contention);
                Self::prepare_walk(
                    loader,
                    &mut row,
                    &cell,
                    prev_key.as_deref(),
                    reverse,
                    caches,
                )?
            };

            // Phase 2 (no lock): k-way merge across the snapshot and the
            // on-disk readers. Disk I/O happens here without holding the row
            // mutex, so other cells in the same shard aren't blocked.
            let walk_result = match plan {
                Some(plan) => Self::execute_walk(
                    &plan,
                    &context.ks_config,
                    &context.metrics,
                    prev_key.clone(),
                    reverse,
                    caches,
                    last_processed,
                ),
                None => WalkOutcome::Exhausted,
            };

            match walk_result {
                WalkOutcome::Found(key, val) => {
                    // Phase 3: re-acquire the row lock briefly to consult the
                    // per-entry LRU. Skipped entirely when no LRU is configured.
                    // If the entry was removed between phases, fall back to a
                    // WAL read. Checkpoint reads (`last_processed.is_some()`)
                    // also skip the LRU: it holds the latest value, which may
                    // postdate the checkpoint frontier.
                    let value = if last_processed.is_none()
                        && context.ks_config.value_cache_size().is_some()
                    {
                        let mut row = ks_table.lock(mutex_idx, &context.large_table_contention);
                        if let Some(entry) = row.try_entry_mut(&cell) {
                            Self::lru_or_wal(entry, &key, val)
                        } else {
                            GetResult::<P>::WalPosition(val)
                        }
                    } else {
                        GetResult::<P>::WalPosition(val)
                    };
                    return Ok(Some(IteratorResult {
                        cell: Some(cell),
                        key,
                        value,
                    }));
                }
                WalkOutcome::SkipDeleted(skip_key) => {
                    // Tombstone shadowed an on-disk hit. Advance past it and
                    // re-pick: for sharded cells the advance can cross a
                    // shard boundary, so we must re-enter `prepare_walk`.
                    prev_key = Some(skip_key);
                    continue;
                }
                WalkOutcome::Exhausted => {}
            }

            prev_key = None;
            // Moving to a new cell — the cached buffers are no longer valid.
            caches.clear();
            let Some(next_cell) = self.next_cell(context, &cell, reverse) else {
                return Ok(None);
            };
            if let Some(end_cell_exclusive) = end_cell_exclusive {
                if reverse {
                    if &next_cell <= end_cell_exclusive {
                        return Ok(None);
                    }
                } else if &next_cell >= end_cell_exclusive {
                    return Ok(None);
                }
            }
            cell = next_cell;
        }
    }

    /// Phase 1 of an iterator step: advance the entry's state machine and
    /// build a `WalkPlan` capturing everything Phase 2 needs (snapshot of
    /// the in-memory overlay, level positions, open readers). Caller must
    /// hold the row mutex; on `Ok(None)` there is nothing to walk in this
    /// cell.
    ///
    /// For sharded cells `disk_levels_to_walk_for_iter` picks the one
    /// shard that holds the next key in `prev_key`/`reverse` direction;
    /// no retry plumbing is needed.
    fn prepare_walk<L: Loader<Position = P>>(
        loader: &L,
        row: &mut Row<P>,
        cell: &CellId,
        prev_key: Option<&[u8]>,
        reverse: bool,
        caches: &mut IndexIterCaches,
    ) -> Result<Option<WalkPlan<P>>, L::Error> {
        let Some(entry) = row.try_entry_mut(cell) else {
            return Ok(None);
        };
        entry.promote_pending(loader);
        if !entry.context.ks_config.unloaded_iterator_enabled() {
            entry.maybe_load(loader)?;
        }
        if entry.state == LargeTableEntryState::Empty {
            caches.clear();
            return Ok(None);
        }
        let level_positions = entry.disk_levels_to_walk_for_iter(prev_key, reverse);
        if level_positions.is_empty() && entry.state == LargeTableEntryState::Unloaded {
            // No on-disk blobs and (by invariant) nothing in memory.
            caches.clear();
            return Ok(None);
        }
        // Open readers before we drop the row mutex — same rationale as
        // `get()`: a concurrent relocation must not delete the backing blob
        // out from under us.
        let mut readers: SmallVec<[WalRandomRead; INLINE_LEVELS]> = SmallVec::new();
        for position in level_positions.iter() {
            readers.push(loader.index_reader(*position)?);
        }
        // `clone_shared` migrates the `ArcCow` from `Owned` to `Shared` and
        // hands us an `Arc<IndexTable>`. Subsequent writers go through
        // `make_mut` which copy-on-writes, so the snapshot is stable across
        // the lock-released walk in Phase 2.
        let data = entry.data.clone_shared();
        let is_sharded = entry.levels.is_sharded();
        Ok(Some(WalkPlan {
            data,
            level_positions,
            readers,
            is_sharded,
        }))
    }

    /// Phase 2 of an iterator step: k-way merge across the in-memory snapshot
    /// and the on-disk levels in `plan`. Runs without the row mutex held.
    /// Returns `None` when the cell yields no further entry in `direction`,
    /// otherwise the (key, position) of the next entry.
    fn execute_walk(
        plan: &WalkPlan<P>,
        ks_config: &KeySpaceDesc,
        metrics: &Metrics,
        mut prev_key: Option<Bytes>,
        reverse: bool,
        caches: &mut IndexIterCaches,
        last_processed: Option<P::Cut>,
    ) -> WalkOutcome<P> {
        let direction = Direction::from_bool(reverse);
        runtime::block_in_place(|| {
            let format = ks_config.index_format();
            loop {
                // Checkpoint reads filter the in-memory overlay to positions
                // below the latched frontier; on-disk levels need no filtering
                // (every flat entry is already below it). See IndexTable::get_at.
                let in_memory_next = match last_processed {
                    Some(lp) => plan.data.next_entry_at(prev_key.clone(), reverse, lp),
                    None => plan.data.next_entry(prev_key.clone(), reverse),
                };
                let mut candidates: SmallVec<[Option<(Bytes, P)>; 3]> = SmallVec::new();
                candidates.push(in_memory_next);
                for (level_idx, (position, reader)) in plan
                    .level_positions
                    .iter()
                    .zip(plan.readers.iter())
                    .enumerate()
                {
                    let cache_slot = caches.slot_mut(level_idx);
                    let on_disk_next = format.next_entry_unloaded(
                        ks_config,
                        reader,
                        prev_key.as_deref(),
                        direction,
                        metrics,
                        *position,
                        cache_slot,
                    );
                    candidates.push(on_disk_next);
                }
                match merge_levels_next_entry(candidates, direction) {
                    NextEntryResult::NotFound => return WalkOutcome::Exhausted,
                    NextEntryResult::Found(key, val) => return WalkOutcome::Found(key, val),
                    NextEntryResult::SkipDeleted(skip_key) => {
                        // Sharded cells must re-pick the shard: the skip can
                        // cross a shard boundary, and the picked shard in
                        // this plan would then have no more keys.
                        if plan.is_sharded {
                            return WalkOutcome::SkipDeleted(skip_key);
                        }
                        // Unsharded: the plan stays valid past the tombstone,
                        // absorb the skip inline.
                        prev_key = Some(skip_key);
                    }
                }
            }
        })
    }

    /// Phase 3 of an iterator step: probe the per-entry value LRU for `key`
    /// to short-circuit a WAL read. Returns `Value(full_key, value)` on hit,
    /// `WalPosition(pos)` on miss (caller will read the WAL).
    fn lru_or_wal(entry: &mut LargeTableEntry<P>, key: &[u8], pos: P) -> GetResult<P> {
        if let Some(lru) = &mut entry.value_lru
            && let Some((full_key, value)) = lru.get(key)
        {
            GetResult::<P>::Value(full_key.clone(), value.clone())
        } else {
            GetResult::<P>::WalPosition(pos)
        }
    }

    /// Test-only convenience that drives prepare_walk/execute_walk against
    /// an already-locked `Row`. Production iteration releases the row
    /// mutex between phases (see `next_entry`); the unit tests below
    /// construct `Row` values directly and don't model that release.
    #[cfg(test)]
    fn next_in_cell<L: Loader<Position = P>>(
        loader: &L,
        row: &mut Row<P>,
        cell: &CellId,
        mut prev_key: Option<Bytes>,
        reverse: bool,
        caches: &mut IndexIterCaches,
    ) -> Result<Option<(Bytes, GetResult<P>)>, L::Error> {
        loop {
            let Some(plan) =
                Self::prepare_walk(loader, row, cell, prev_key.as_deref(), reverse, caches)?
            else {
                return Ok(None);
            };
            let walk_result = Self::execute_walk(
                &plan,
                &row.context.ks_config,
                &row.context.metrics,
                prev_key.clone(),
                reverse,
                caches,
                None,
            );
            match walk_result {
                WalkOutcome::Found(key, val) => {
                    let get_result = if let Some(entry) = row.try_entry_mut(cell) {
                        Self::lru_or_wal(entry, &key, val)
                    } else {
                        GetResult::<P>::WalPosition(val)
                    };
                    return Ok(Some((key, get_result)));
                }
                WalkOutcome::SkipDeleted(skip_key) => {
                    prev_key = Some(skip_key);
                }
                WalkOutcome::Exhausted => return Ok(None),
            }
        }
    }

    /// See Db::next_cell for documentation
    /// This function acquires row mutexes, should not be called by code that might hold row mutex
    pub fn next_cell(&self, context: &KsContext, cell: &CellId, reverse: bool) -> Option<CellId> {
        let ks = &context.ks_config;
        match (ks.key_type(), cell) {
            (KeyType::Uniform(config), CellId::Integer(cell)) => {
                config.next_cell(ks, *cell, reverse)
            }
            (KeyType::PrefixedUniform(_), CellId::Bytes(bytes)) => {
                let ks_table = self.ks_table(&context.ks_config);

                let next_cell = next_key_in_tree(&ks_table.cell_index.read(), bytes, reverse);

                next_cell.map(CellId::Bytes)
            }
            (KeyType::Uniform(_), CellId::Bytes(_)) => {
                panic!("next_cell with uniform key type but bytes cell id")
            }
            (KeyType::PrefixedUniform(_), CellId::Integer(_)) => {
                panic!("next_cell with prefix key type but integer cell id")
            }
        }
    }

    /// Drops cells in the range for the hybrid. The publisher's DropCells
    /// barrier admits no uncommitted batch with a row in these cells during a
    /// drop: every lower sequence is already Published and every higher batch
    /// with a row in these cells is deferred, so pending updates in them are
    /// COMMITTED or REVERTED. Discard them under the row lock before
    /// `row.remove_entry(cell)`. For a tree cell `remove_entry` removes the
    /// entry and drops any PENDING updates still in it, which the barrier makes
    /// unreachable; for an array cell it clears the entry. Native
    /// `drop_cells_in_range` is unchanged.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn drop_cells_in_range_hybrid(
        &self,
        context: &KsContext,
        from_cell: &CellId,
        to_cell: &CellId,
    ) -> DbResult<()> {
        self.fp.fp_drop_cells_before_lock();
        let mut current_cell = Some(from_cell.clone());

        while let Some(cell) = current_cell.as_ref() {
            let mut row = self.lock_cell_waiting_for_flush_checked(context, cell)?;
            if let Some(entry) = row.try_entry_mut(cell) {
                let discarded = entry.pending_data.discard_finished();
                if discarded > 0 {
                    entry.context.pending_table_len.add(-(discarded as i64));
                }
            }
            row.remove_entry(cell);

            if cell == to_cell {
                break;
            }

            current_cell = self.next_cell(context, cell, false);

            if let Some(ref next) = current_cell
                && next > to_cell
            {
                break;
            }
        }
        Ok(())
    }

    /// Drops all cells in the specified range for the given key space.
    ///
    /// This method removes all entries from cells between `from_cell` and `to_cell` (inclusive).
    /// For Array-based storage (Uniform key type), entries are cleared but remain in the array.
    /// For Tree-based storage (PrefixedUniform key type), entries are actually removed from the BTreeMap.
    ///
    /// The implementation waits for any pending async flush operations to complete before dropping cells.
    /// `Db::drop_cells_in_range` holds the DropCells frame's WAL guard across this call, so the
    /// wait keeps the WAL frontier at or below the frame.
    pub(crate) fn drop_cells_in_range(
        &self,
        context: &KsContext,
        from_cell: &CellId,
        to_cell: &CellId,
    ) {
        self.fp.fp_drop_cells_before_lock();
        let mut current_cell = Some(from_cell.clone());

        while let Some(cell) = current_cell.as_ref() {
            let mut row = self.lock_cell_waiting_for_flush(context, cell);
            row.remove_entry(cell);

            if cell == to_cell {
                break;
            }

            current_cell = self.next_cell(context, cell, false);

            if let Some(ref next) = current_cell
                && next > to_cell
            {
                break;
            }
        }
    }

    /// Clears every cell of a keyspace. Used by `Db::destroy_key_space`
    /// after the registry tombstone is durable. The keyspace is retained
    /// (no user handle exists), so only internal machinery can touch it
    /// concurrently; any pending async flush per row is waited out before
    /// clearing, mirroring `drop_cells_in_range`.
    pub(crate) fn drop_all_cells(&self, context: &KsContext) {
        let ks_table = self.ks_table(&context.ks_config);
        for mutex in ks_table.rows.mutexes() {
            loop {
                let mut row = mutex.lock();
                if row
                    .entries
                    .iter()
                    .any(|entry| entry.pending_last_processed.is_some())
                {
                    drop(row);
                    thread::sleep(Duration::from_millis(50));
                    continue;
                }
                row.entries.clear_all();
                break;
            }
        }
        // Stale cells in the per-ks cell index are tolerated by iteration,
        // but a destroyed keyspace is never iterated again — release the
        // memory.
        ks_table.cell_index.write().clear();
    }

    /// True when the database's metrics handles exist and the memory-gauge
    /// reporter is enabled (`memory_gauge_interval_secs > 0`).
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn memory_stats_enabled(&self) -> bool {
        self.metrics.memory_stats_enabled() && self.config.memory_gauge_interval_secs > 0
    }

    /// Refresh the cold memory snapshot when the configured interval elapsed.
    ///
    /// This is the single reporter contract: the Sui adapter calls it from
    /// its periodic scrape. Between walks it returns the last snapshot so the
    /// published gauge names and values stay stable. Disabled metrics or a
    /// zero interval return `None` without walking or calling `mallinfo2`.
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn report_memory_stats_if_due(&self) -> Option<MemorySnapshot> {
        if !self.memory_stats_enabled() {
            return None;
        }
        let interval = Duration::from_secs(self.config.memory_gauge_interval_secs);
        let mut state = self.memory_stats_state.lock();
        if let Some(last_walk) = state.last_walk
            && last_walk.elapsed() < interval
        {
            return state.snapshot;
        }
        Some(self.run_memory_stats_walk(&mut state))
    }

    /// Walk every cell once and publish the logical index-memory gauges.
    ///
    /// The per-cell fields read here are O(1): the flat buffer length and
    /// entry count, the overlay key count and key bytes, the level positions
    /// and the Bloom filter bit length. Each row lock copies those raw
    /// counters into a reusable sample buffer and is released before any
    /// aggregation, so the hold is minimal. The caller is a cold periodic
    /// reporter (the Sui adapter sampler) or a test.
    #[cfg(test)]
    pub(crate) fn report_memory_stats(&self) -> MemoryStats {
        self.report_memory_stats_with_allocator().0
    }

    #[cfg(any(test, feature = "experimental-distributed"))]
    fn report_memory_stats_with_allocator(
        &self,
    ) -> (MemoryStats, Option<crate::metrics::AllocatorStats>) {
        let started = Instant::now();
        let (stats, allocator) = self.collect_memory_stats();
        self.metrics
            .memory_gauges()
            .memory_stats_walk_mcs
            .observe(started.elapsed().as_micros() as f64);
        (stats, allocator)
    }

    #[cfg(any(test, feature = "experimental-distributed"))]
    fn run_memory_stats_walk(&self, state: &mut MemoryStatsState) -> MemorySnapshot {
        let started = Instant::now();
        let (stats, allocator) = self.report_memory_stats_with_allocator();
        let snapshot = MemorySnapshot { stats, allocator };
        state.last_walk = Some(started);
        state.snapshot = Some(snapshot);
        state.walks = state.walks.saturating_add(1);
        snapshot
    }

    #[cfg(any(test, feature = "experimental-distributed"))]
    fn collect_memory_stats(&self) -> (MemoryStats, Option<crate::metrics::AllocatorStats>) {
        let data_map_entry_bytes =
            u64::try_from(
                std::mem::size_of::<Bytes>()
                    + std::mem::size_of::<
                        crate::index::versioned_overlay::Versions<IndexWalPosition<P>>,
                    >(),
            )
            .unwrap_or(u64::MAX);
        let mut total = MemoryStats::default();
        let mut samples: Vec<MemoryCellSample> = Vec::new();
        let mut frames: Vec<u32> = Vec::new();
        let gauges = self.metrics.memory_gauges();
        for ks_table in &self.table {
            let mut stats = MemoryStats::default();
            let mut state_bytes = [0u64; 5];
            let mut state_counts = [0u64; 5];
            for mutex in ks_table.rows.mutexes() {
                loop {
                    let lock = mutex.lock();
                    samples.clear();
                    frames.clear();
                    let samples_capacity = samples.capacity();
                    let frames_capacity = frames.capacity();
                    let copied = copy_memory_samples(
                        &lock.entries,
                        &mut samples,
                        &mut frames,
                        samples_capacity,
                        frames_capacity,
                    );
                    drop(lock);
                    if copied {
                        break;
                    }
                    let next_samples = samples_capacity.saturating_mul(2).max(16);
                    let next_frames = frames_capacity.saturating_mul(2).max(16);
                    samples.clear();
                    frames.clear();
                    samples.reserve(next_samples);
                    frames.reserve(next_frames);
                }
                for sample in &samples {
                    let blob_bytes = sample_blob_bytes(&frames, sample);
                    accumulate_memory_sample(
                        &mut stats,
                        &mut state_bytes,
                        &mut state_counts,
                        *sample,
                        blob_bytes,
                        data_map_entry_bytes,
                    );
                }
            }
            stats.state_bytes = state_bytes;
            stats.state_counts = state_counts;
            let ks_name = ks_table.context.name();
            let set = |gauge: &crate::metrics::MetricIntGaugeVec, value: u64| {
                gauge
                    .with_label_values(&[ks_name])
                    .set(saturating_i64(value));
            };
            set(&gauges.index_flat_bytes, stats.flat_bytes);
            set(&gauges.index_blob_bytes, stats.blob_bytes);
            set(&gauges.index_flat_entries, stats.flat_entries);
            set(&gauges.data_map_entries, stats.data_entries);
            set(&gauges.data_map_key_bytes, stats.data_key_bytes);
            set(&gauges.data_map_bytes, stats.data_map_bytes);
            set(&gauges.index_resident_bytes, stats.resident_bytes);
            set(&gauges.bloom_bytes, stats.bloom_bytes);
            set(&gauges.index_loaded_cells, stats.loaded_cells);
            set(&gauges.index_dirty_cells, stats.dirty_cells);
            set(&gauges.index_loaded_clean_cells, stats.loaded_clean_cells);
            set(&gauges.index_dirty_loaded_cells, stats.dirty_loaded_cells);
            set(
                &gauges.index_dirty_unloaded_cells,
                stats.dirty_unloaded_cells,
            );
            set(&gauges.index_empty_cells, stats.empty_cells);
            set(&gauges.index_unloaded_cells, stats.unloaded_cells);
            set(&gauges.index_loaded_bytes, stats.loaded_bytes);
            set(&gauges.index_dirty_bytes, stats.dirty_bytes);
            let state_names = [
                "empty",
                "unloaded",
                "loaded",
                "dirty_unloaded",
                "dirty_loaded",
            ];
            for ((name, bytes), count) in state_names.iter().zip(state_bytes).zip(state_counts) {
                gauges
                    .entry_state_bytes
                    .with_label_values(&[ks_name, name])
                    .set(saturating_i64(bytes));
                self.metrics
                    .entry_state
                    .with_label_values(&[ks_name, name])
                    .set(saturating_i64(count));
            }
            total.add(&stats);
        }
        let allocator = crate::metrics::AllocatorStats::get();
        if let Some(stats) = allocator {
            self.metrics.report_process_allocator(&stats);
        }
        (total, allocator)
    }

    #[cfg(test)]
    pub(crate) fn memory_stats_walk_count(&self) -> u64 {
        self.memory_stats_state.lock().walks
    }

    #[cfg(test)]
    pub(crate) fn mark_memory_stats_due_for_test(&self) {
        self.memory_stats_state.lock().last_walk = None;
    }

    pub fn report_entries_state(&self) {
        let mut states: HashMap<(String, &'static str), i64> = HashMap::new();
        for ks_table in &self.table {
            for mutex in ks_table.rows.mutexes() {
                let lock = mutex.lock();
                for entry in lock.entries.iter() {
                    *states
                        .entry((entry.context.name().to_string(), entry.state.name()))
                        .or_default() += 1;
                }
            }
        }
        let mut prev_keys = self.reported_entry_state_keys.lock();
        for (ks, state) in prev_keys.iter() {
            if !states.contains_key(&(ks.clone(), *state)) {
                self.metrics
                    .entry_state
                    .with_label_values(&[ks, state])
                    .set(0);
            }
        }
        for ((ks, state), value) in &states {
            self.metrics
                .entry_state
                .with_label_values(&[ks, state])
                .set(*value);
        }
        *prev_keys = states.into_keys().collect();
    }

    /// Returns the blob positions the flush removed from the cell's levels
    /// so the caller can retire them.
    pub fn update_flushed_index(
        &self,
        context: &KsContext,
        cell: &CellId,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        self.with_promoted_entry(context, cell, |entry| {
            let before = entry.level_positions();
            entry.update_flushed_index(original_index, new_levels);
            entry.dropped_positions(before)
        })
    }

    /// Called by the flusher after a `ForceRelocate` flush completes.
    /// Updates the entry's level state to reflect the relocated blob without
    /// requiring the original index. Returns the blob positions the update
    /// removed from the cell's levels so the caller can retire them.
    pub(crate) fn update_relocated_index(
        &self,
        context: &KsContext,
        cell: &CellId,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        self.with_promoted_entry(context, cell, |entry| {
            let before = entry.level_positions();
            entry.update_relocated_position(new_levels);
            entry.dropped_positions(before)
        })
    }

    /// [`Self::update_flushed_index`] for a loader whose cut needs its byte
    /// cadence and anchor bound supplied by the loader (the hybrid).
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn update_flushed_index_with_loader<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        self.with_promoted_entry_with_loader(context, cell, loader, |entry| {
            let before = entry.level_positions();
            entry.update_flushed_index(original_index, new_levels);
            entry.dropped_positions(before)
        })
    }

    /// [`Self::update_relocated_index`] for a loader whose cut needs its byte
    /// cadence and anchor bound supplied by the loader (the hybrid).
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn update_relocated_index_with_loader<L: Loader<Position = P>>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        self.with_promoted_entry_with_loader(context, cell, loader, |entry| {
            let before = entry.level_positions();
            entry.update_relocated_position(new_levels);
            entry.dropped_positions(before)
        })
    }

    /// Restores a cell's byte cadence (`flushed_at`). A versioned instantiation
    /// calls this at open for every persisted cell, after construction, because
    /// its per-cell value-byte counter lives in its own control-region side
    /// data rather than in the frontier. One row lock; a cell that no longer
    /// exists is a no-op (it was dropped concurrently).
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn set_flushed_at(&self, context: &KsContext, cell: &CellId, bytes: u64) {
        let row = context.ks_config.mutex_for_cell(cell);
        let ks_table = self.ks_rows(&context.ks_config);
        let mut row = ks_table.lock(row, &context.large_table_contention);
        if let Some(entry) = row.try_entry_mut(cell) {
            entry.set_flushed_at(bytes);
        }
    }

    /// Test-only: positions held in the in-memory overlays of all cells.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn data_position_count_for_test(&self) -> usize {
        let mut count = 0;
        for ks_table in &self.table {
            for mutex in ks_table.rows.mutexes() {
                for entry in mutex.lock().entries.iter() {
                    count += entry.data.data_position_count();
                }
            }
        }
        count
    }

    /// Test-only view of an entry's state name (the state enum is private).
    #[cfg(test)]
    pub(crate) fn entry_state_for_test(&self, context: &KsContext, cell: &CellId) -> String {
        self.with_entry_for_test(context, cell, |entry| format!("{:?}", entry.state))
    }

    /// Test-only view of a cell's byte cadence (`flushed_at`); `None` when the
    /// cell has no entry.
    #[cfg(test)]
    pub(crate) fn flushed_at_for_test(&self, context: &KsContext, cell: &CellId) -> Option<u64> {
        let row = context.ks_config.mutex_for_cell(cell);
        let mut row = self
            .ks_rows(&context.ks_config)
            .lock(row, &context.large_table_contention);
        row.try_entry_mut(cell).map(|entry| entry.flushed_at())
    }

    /// Test-only view of a cell's durable frontier (`last_processed`); `None`
    /// when the cell has no entry.
    #[cfg(test)]
    pub(crate) fn last_processed_for_test(
        &self,
        context: &KsContext,
        cell: &CellId,
    ) -> Option<P::Cut> {
        let row = context.ks_config.mutex_for_cell(cell);
        let mut row = self
            .ks_rows(&context.ks_config)
            .lock(row, &context.large_table_contention);
        row.try_entry_mut(cell).map(|entry| entry.last_processed)
    }

    /// Test-only view of a cell's pending async flush cut and its byte stamp;
    /// `None` when no flush is pending.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn pending_flush_for_test(
        &self,
        context: &KsContext,
        cell: &CellId,
    ) -> Option<(P::Cut, u64)> {
        self.with_entry_for_test(context, cell, |entry| {
            Some((entry.pending_last_processed?, entry.pending_flushed_at()?))
        })
    }

    /// Test-only access to a cell's entry under its row lock, mirroring the
    /// flusher-completion callbacks: like them it runs `promote_pending`
    /// before handing the entry to `f`.
    #[cfg(test)]
    pub(crate) fn with_entry_for_test<R>(
        &self,
        context: &KsContext,
        cell: &CellId,
        f: impl FnOnce(&mut LargeTableEntry<P>) -> R,
    ) -> R {
        self.with_promoted_entry(context, cell, f)
    }

    /// Test-only: marks `cell` with a pending flush, or clears the mark, as
    /// a flush in flight on another thread would.
    #[cfg(test)]
    pub(crate) fn set_pending_flush_for_test(
        &self,
        context: &KsContext,
        cell: &CellId,
        pending: bool,
    ) {
        self.with_promoted_entry(context, cell, |entry| {
            assert_eq!(
                entry.pending_last_processed.is_some(),
                !pending,
                "the cell's pending mark must change"
            );
            entry.pending_last_processed = pending.then_some(entry.last_processed);
        })
    }

    /// Locks the row containing `cell`, calls `promote_pending` on the entry,
    /// then hands it to `f`. Shared by flusher-completion callbacks.
    fn with_promoted_entry<R>(
        &self,
        context: &KsContext,
        cell: &CellId,
        f: impl FnOnce(&mut LargeTableEntry<P>) -> R,
    ) -> R {
        let row = context.ks_config.mutex_for_cell(cell);
        let ks_table = self.ks_rows(&context.ks_config);
        let mut row = ks_table.lock(row, &context.large_table_contention);
        let entry = self.entry_mut(&mut row, cell);
        entry.promote_pending_native();
        f(entry)
    }

    #[cfg(feature = "experimental-distributed")]
    fn with_promoted_entry_with_loader<L: Loader<Position = P>, R>(
        &self,
        context: &KsContext,
        cell: &CellId,
        loader: &L,
        f: impl FnOnce(&mut LargeTableEntry<P>) -> R,
    ) -> R {
        let row = context.ks_config.mutex_for_cell(cell);
        let ks_table = self.ks_rows(&context.ks_config);
        let mut row = ks_table.lock(row, &context.large_table_contention);
        let entry = self.entry_mut(&mut row, cell);
        entry.promote_pending(loader);
        f(entry)
    }

    /// Pass 1 of the two-pass snapshot flush: iterate all entries, queue async flushes
    /// for dirty entries whose `last_processed` is at or below `threshold_position`,
    /// and accumulate live-byte counts per index WAL file from current on-disk levels.
    ///
    /// The accumulator captures pre-flush levels — files written by the queued flushes
    /// land past the WAL position recorded by the caller before pass 1 began, so they
    /// are excluded by `RelocateFiles::from_accumulator`'s `exclude_from` filter.
    ///
    /// No IO is performed under cell locks.
    pub(crate) fn flush_and_accumulate<L: Loader<Position = P>>(
        &self,
        loader: &L,
        layout: &WalLayout,
        threshold_position: u64,
    ) -> HashMap<WalFileId, u64> {
        self.walk_and_accumulate(loader, layout, |entry, last_processed, flushed_at| {
            entry.request_flush_if_behind(
                &self.flusher,
                last_processed,
                flushed_at,
                threshold_position,
            );
        })
    }

    /// [`Self::flush_and_accumulate`] for the store that covers a relocation
    /// stripe, native's `rebuild_control_region_from(stripe_end.max(..))`: a
    /// cell behind `scan_cut` or holding a re-point no blob holds is flushed
    /// whatever its byte age, so that the stored cut can cover the scan.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn flush_and_accumulate_for_relocation<L: Loader<Position = P>>(
        &self,
        loader: &L,
        layout: &WalLayout,
        threshold_position: u64,
        scan_cut: P::Cut,
    ) -> HashMap<WalFileId, u64> {
        self.walk_and_accumulate(loader, layout, |entry, last_processed, flushed_at| {
            let threshold = entry.relocation_threshold(scan_cut, threshold_position);
            entry.request_flush_if_behind(&self.flusher, last_processed, flushed_at, threshold);
        })
    }

    /// [`Self::flush_and_accumulate_for_relocation`] in chunks: at most
    /// `chunk` flushes are asked for before the flushers finish them and
    /// `between` runs with the count of cells left and the time the chunk
    /// took. No row lock is held over that wait or over `between`. The last,
    /// partial chunk is left to the caller's barrier.
    ///
    /// The first walk asks for no flush: it advances every clean cell, so
    /// that a write landing between two chunks does not add a cell to flush.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn flush_for_relocation_in_chunks<L: Loader<Position = P>, E>(
        &self,
        loader: &L,
        layout: &WalLayout,
        threshold_position: u64,
        scan_cut: P::Cut,
        chunk: usize,
        mut between: impl FnMut(usize, Duration) -> Result<(), E>,
    ) -> Result<HashMap<WalFileId, u64>, E> {
        let mut left = 0usize;
        let accumulator = self.walk_and_accumulate(loader, layout, |entry, _, _| {
            let threshold = entry.relocation_threshold(scan_cut, threshold_position);
            left += usize::from(
                entry.pending_last_processed.is_none()
                    && entry.state.is_dirty()
                    && entry.flushed_at() <= threshold,
            );
        });
        let mut asked = 0;
        let mut started = Instant::now();
        for ks_table in self.table.iter() {
            for mutex in ks_table.rows.mutexes() {
                // The last cell of this row that a full chunk ended at.
                let mut seen: Option<CellId> = None;
                loop {
                    let mut row = mutex.lock();
                    let entries = row
                        .entries
                        .iter_mut()
                        .skip_while(|entry| seen.as_ref().is_some_and(|seen| entry.cell <= *seen));
                    let mut full_at = None;
                    for entry in entries {
                        // Read before `promote_pending`, as a flush does.
                        let (last_processed, flushed_at) = loader.last_processed_with_bytes();
                        entry.promote_pending(loader);
                        if entry.pending_last_processed.is_some() {
                            continue;
                        }
                        let threshold = entry.relocation_threshold(scan_cut, threshold_position);
                        entry.request_flush_if_behind(
                            &self.flusher,
                            last_processed,
                            flushed_at,
                            threshold,
                        );
                        if entry.pending_last_processed.is_none() {
                            continue;
                        }
                        if asked == 0 {
                            started = Instant::now();
                        }
                        asked += 1;
                        if asked == chunk {
                            full_at = Some(entry.cell.clone());
                            break;
                        }
                    }
                    drop(row);
                    if full_at.is_none() {
                        break;
                    }
                    seen = full_at;
                    self.flusher.barrier();
                    left = left.saturating_sub(asked);
                    asked = 0;
                    between(left, started.elapsed())?;
                }
            }
        }
        Ok(accumulator)
    }

    /// Cells with writes no blob holds.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn dirty_cells_for_test(&self) -> usize {
        self.table
            .iter()
            .flat_map(|ks_table| ks_table.rows.mutexes())
            .map(|mutex| {
                mutex
                    .lock()
                    .entries
                    .iter_mut()
                    .filter(|entry| entry.state.is_dirty())
                    .count()
            })
            .sum()
    }

    /// Cells marked with a pending flush.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn pending_flushes_for_test(&self) -> usize {
        self.table
            .iter()
            .flat_map(|ks_table| ks_table.rows.mutexes())
            .map(|mutex| {
                mutex
                    .lock()
                    .entries
                    .iter_mut()
                    .filter(|entry| entry.pending_last_processed.is_some())
                    .count()
            })
            .sum()
    }

    /// Walks every entry as pass 1 does: promotes its pending writes, advances
    /// a clean frontier, counts the live bytes of its levels, then runs
    /// `visit` with the frontier and byte stamp read before the promotion.
    fn walk_and_accumulate<L: Loader<Position = P>>(
        &self,
        loader: &L,
        layout: &WalLayout,
        mut visit: impl FnMut(&mut LargeTableEntry<P>, P::Cut, u64),
    ) -> HashMap<WalFileId, u64> {
        let mut accumulator: HashMap<WalFileId, u64> = HashMap::new();
        for ks_table in self.table.iter() {
            for mutex in ks_table.rows.mutexes() {
                let mut row = mutex.lock();
                for entry in row.entries.iter_mut() {
                    // Important - read last_processed before promote_pending.
                    // See also comments in unload_if_ks_enabled.
                    let (loader_last_processed, loader_flushed_at) = if P::SEPARATE_CADENCE {
                        loader.last_processed_with_bytes()
                    } else {
                        (loader.last_processed(), 0)
                    };
                    entry.promote_pending(loader);
                    // A write that reaches a cell clean since an older store would
                    // else pull `replay_from` below the frontier for this store.
                    if P::SEPARATE_CADENCE {
                        entry.advance_clean_frontier(loader_last_processed, loader_flushed_at);
                    }
                    for pos in entry.levels.iter() {
                        let file_id = layout.locate_file(pos.offset());
                        *accumulator.entry(file_id).or_insert(0) += pos.frame_len() as u64;
                    }
                    visit(entry, loader_last_processed, loader_flushed_at);
                }
                // row lock released immediately — no IO under lock
            }
        }
        accumulator
    }

    /// Whether any cell holds a relocation re-point or drop that no blob holds.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn has_unflushed_repoint(&self) -> bool {
        self.table.iter().any(|ks_table| {
            ks_table.rows.mutexes().iter().any(|mutex| {
                mutex
                    .lock()
                    .entries
                    .iter()
                    .any(|entry| entry.extra.unflushed_repoint() != P::Cut::NONE)
            })
        })
    }

    /// Pass 2 of the two-pass snapshot flush: queue force-relocation flushes for
    /// entries with positions in low-occupancy files, wait for completion, then
    /// build the snapshot.
    pub(crate) fn relocate_and_snapshot<L: Loader<Position = P>>(
        &self,
        loader: &L,
        relocate_files: &RelocateFiles,
    ) -> LargeTableSnapshot<P::Cut> {
        if !relocate_files.is_empty() {
            for ks_table in self.table.iter() {
                for mutex in ks_table.rows.mutexes() {
                    let mut row = mutex.lock();
                    for entry in row.entries.iter_mut() {
                        let (loader_last_processed, loader_flushed_at) = if P::SEPARATE_CADENCE {
                            loader.last_processed_with_bytes()
                        } else {
                            (loader.last_processed(), 0)
                        };
                        entry.promote_pending(loader);
                        entry.request_force_relocate(
                            &self.flusher,
                            loader_last_processed,
                            loader_flushed_at,
                            relocate_files,
                        );
                    }
                }
            }
            self.flusher.barrier();
        }
        self.snapshot(loader)
    }

    /// Lowers every cell `last_processed` that is above `position` down to
    /// it and returns how many cells were lowered.
    ///
    /// `Db::open` calls this with the position the WAL writer resumes at. A
    /// control region is never stored ahead of the WAL tail, so a frontier
    /// above the replayed prefix means the WAL no longer holds frames it
    /// held at that store. The writer hands those offsets out again, and a
    /// frontier left above them would claim the new records for levels that
    /// never held them.
    pub(crate) fn lower_last_processed_to(&self, limit: P::Cut) -> usize {
        let mut lowered = 0;
        for ks_table in &self.table {
            for mutex in ks_table.rows.mutexes() {
                let mut row = mutex.lock();
                for entry in row.entries.iter_mut() {
                    if entry.last_processed > limit {
                        entry.last_processed = limit;
                        lowered += 1;
                    }
                }
            }
        }
        lowered
    }

    #[cfg(test)]
    pub(crate) fn each_entry(&self, mut f: impl FnMut(&mut LargeTableEntry<P>)) {
        for ks_table in &self.table {
            for mutex in ks_table.rows.mutexes() {
                let mut lock = mutex.lock();
                for entry in lock.entries.iter_mut() {
                    f(entry);
                }
            }
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn is_all_clean(&self) -> bool {
        for ks_table in &self.table {
            for mutex in ks_table.rows.mutexes() {
                let mut lock = mutex.lock();
                for entry in lock.entries.iter_mut() {
                    if entry.state.is_dirty() {
                        return false;
                    }
                }
            }
        }
        true
    }

    #[cfg(test)]
    pub fn force_unload_clean(&self) {
        for ks_table in &self.table {
            for mutex in ks_table.rows.mutexes() {
                let mut row = mutex.lock();
                for entry in row.entries.iter_mut() {
                    if entry.state == LargeTableEntryState::Loaded {
                        entry.state = LargeTableEntryState::Unloaded;
                        entry.data = Default::default();
                    }
                }
            }
        }
    }
}

impl<P: IndexPosition> Row<P> {
    /// Get mutable entry.
    /// You should normally use LargeTable:entry_mut rather than this function.
    pub fn entry_mut(&mut self, id: &CellId) -> (&mut LargeTableEntry<P>, bool) {
        self.entries.entry_mut(id, &self.context)
    }

    pub fn try_entry_mut(&mut self, id: &CellId) -> Option<&mut LargeTableEntry<P>> {
        self.entries.try_entry_mut(id, &self.context)
    }

    pub fn remove_entry(&mut self, id: &CellId) {
        self.entries.remove_entry(id, &self.context)
    }
}

/// Blob positions of a cell's levels, shards included. The completion
/// hooks hand the positions they removed from a cell back to `Db`, which
/// retires them from the index blob cache; nothing references them any
/// more and positions are never reused within a `Db` instance.
pub(crate) type LevelPositions = SmallVec<[WalPosition; INLINE_LEVELS]>;

/// A relocation flush that `LargeTable::sync_flush_for_relocation` started
/// on a cell and runs outside the row lock. `complete` applies its result;
/// dropping it without completing (nothing to write, or a panic in the
/// flush) clears the cell's pending-flush marker and leaves the cell as it
/// was, so later flushes and waits on the cell do not wedge. Holds
/// `LargeTable::relocation_flushes` shared until then.
///
/// `update_cell_index_with_cleanup` uses it too, to mark a cell while it reads
/// index blobs without the row lock. It writes none, so it takes no
/// `relocation_flushes`.
struct PendingRelocationFlush<'a, P: IndexPosition> {
    table: &'a LargeTable<P>,
    context: &'a KsContext,
    cell_id: &'a CellId,
    /// Set by the completion once it has taken the cell's pending marker.
    marker_taken: bool,
    _in_flight: Option<RwLockReadGuard<'a, ()>>,
}

#[cfg(feature = "experimental-distributed")]
impl<'a, P: IndexPosition> PendingRelocationFlush<'a, P> {
    /// Locks the cell's row and clears the marker: the blob reads are done.
    fn unmark(mut self) -> RowGuard<'a, P> {
        let (table, context, cell_id) = (self.table, self.context, self.cell_id);
        let mutex = context.ks_config.mutex_for_cell(cell_id);
        let mut row = table
            .ks_rows(&context.ks_config)
            .lock(mutex, &context.large_table_contention);
        if let Some(entry) = row.try_entry_mut(cell_id) {
            entry.abort_relocation_flush();
        }
        self.marker_taken = true;
        row
    }
}

impl<P: IndexPosition> PendingRelocationFlush<'_, P> {
    /// [`Self::complete`] for a loader whose cut needs the loader's anchor
    /// bound to promote pending writes (the hybrid).
    #[cfg(feature = "experimental-distributed")]
    fn complete_with_loader<L: Loader<Position = P>>(
        mut self,
        loader: &L,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        let marker_taken = &mut self.marker_taken;
        self.table
            .with_promoted_entry_with_loader(self.context, self.cell_id, loader, |entry| {
                let before = entry.level_positions();
                entry.complete_relocation_flush(original_index, new_levels, marker_taken);
                entry.dropped_positions(before)
            })
    }

    fn complete(
        mut self,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    ) -> LevelPositions {
        let marker_taken = &mut self.marker_taken;
        self.table
            .with_promoted_entry(self.context, self.cell_id, |entry| {
                let before = entry.level_positions();
                entry.complete_relocation_flush(original_index, new_levels, marker_taken);
                entry.dropped_positions(before)
            })
    }
}

impl<P: IndexPosition> Drop for PendingRelocationFlush<'_, P> {
    /// Clears the marker unless the completion took it, without promoting
    /// the cell's pending writes, so that nothing here can panic while the
    /// flush or its completion is unwinding. A marker the cell carries after
    /// a completion took this flush's belongs to another flush, set once the
    /// unwinding completion released the row lock.
    fn drop(&mut self) {
        if self.marker_taken {
            return;
        }
        let mutex = self.context.ks_config.mutex_for_cell(self.cell_id);
        let mut row = self
            .table
            .ks_rows(&self.context.ks_config)
            .lock(mutex, &self.context.large_table_contention);
        if let Some(entry) = row.try_entry_mut(self.cell_id) {
            entry.abort_relocation_flush();
        }
    }
}

pub trait Loader {
    /// Value-position type stored in the index (native: `WalPosition`).
    type Position: IndexPosition;
    type Error: std::fmt::Debug;

    /// Load the index blob at `position`, an **index-WAL position** (the
    /// coordinator's local index log), never a value position `P`.
    fn load(
        &self,
        ks: &KeySpaceDesc,
        position: WalPosition, // index WAL position, not P
    ) -> Result<IndexTable<Self::Position>, Self::Error>;

    fn index_reader(
        &self,
        position: WalPosition, // index WAL position, not P
    ) -> Result<WalRandomRead, Self::Error>;

    /// Opens the index blob at `position` for a scan that reads it whole,
    /// once. Unlike [`Self::index_reader`], which serves point lookups and
    /// may admit the blob into the index blob cache, a scan reader serves a
    /// resident blob from the cache but never admits one, and reads a cold
    /// blob as one whole frame.
    fn index_scan_reader(&self, position: WalPosition) -> Result<WalRandomRead, Self::Error> {
        self.index_reader(position)
    }

    fn flush_supported(&self) -> bool;

    /// Write an on-disk index blob. Any `Removed` entries in `data` are
    /// persisted as tombstones. Callers writing the deepest level should call
    /// `IndexTable::clean_self` first to strip them.
    fn flush(
        &self,
        ks: KeySpace,
        data: &IndexTable<Self::Position>,
    ) -> Result<WalPosition, Self::Error>;

    /// Returns the frontier below which every write is in the index. Native:
    /// the tracker's `last_processed`. Hybrid: `min(Version B durable cut,
    /// contiguous index-applied cut)`, clamped by held checkpoint latches.
    fn last_processed(&self) -> <Self::Position as IndexPosition>::Cut;

    /// Returns the current tail frontier. Native: the WAL writer position.
    fn current(&self) -> <Self::Position as IndexPosition>::Cut;

    /// The cut a snapshot may cap its `replay_from` at: a frontier read
    /// before the walk that never falls during this instance's lifetime and
    /// never sits below a write the walk cannot see (see [`LargeTable::snapshot`]).
    ///
    /// Native: the tracker's `last_processed`, which only grows. A versioned
    /// engine whose `last_processed` is additionally capped by held reader
    /// latches (which can sit below the stored cut) overrides this with its
    /// contiguous index-applied prefix: lowering the cut would make the
    /// stored control region regress.
    fn snapshot_replay_bound(&self) -> <Self::Position as IndexPosition>::Cut {
        self.last_processed()
    }

    /// Returns the control-region frontier (the relocation floor).
    fn min_position(&self) -> <Self::Position as IndexPosition>::Cut;

    /// Whether a relocation pass reclaimed the record at `position` of a key
    /// space with a relocation filter, so that an L1 promotion drops the entry.
    /// Native needs only [`Self::min_position`], its one floor; an engine with
    /// one floor per value stream answers here.
    fn reclaimed(&self, _position: Self::Position) -> bool {
        false
    }

    /// A valid position at the current tail, used as the sharded-promote
    /// tombstone placeholder. Native: `WalPosition::new(position.max(1), 1)`.
    fn current_position(&self) -> Self::Position;

    /// Byte position of the value WAL at `cut`, for the native byte-cadence
    /// thresholds (`snapshot_written_bytes`, `snapshot_unload_threshold`).
    /// Native: exactly `cut.byte_position()`. A versioned instantiation
    /// supplies its own value-byte counter (its cut has no byte meaning).
    fn flushed_at_bytes(&self, cut: <Self::Position as IndexPosition>::Cut) -> u64;

    /// Combined cold read of the flush frontier and the byte position to stamp
    /// with it. A version-carrying loader overrides this to read the composed
    /// cut and its latch pin bytes from one consistent latch snapshot at
    /// request time; the default composes the two existing reads for native
    /// positions, where the cut is its own byte position.
    fn last_processed_with_bytes(&self) -> (<Self::Position as IndexPosition>::Cut, u64) {
        let cut = self.last_processed();
        (cut, self.flushed_at_bytes(cut))
    }

    /// The bound a cell's anchor must not exceed when its first write is
    /// inserted (see [`IndexPosition::anchor_cut`] and `mark_dirty`): a cut
    /// below which every write is already in the index, so every write still to
    /// be inserted is at or above it. Read on the `Empty` -> dirty edge only,
    /// under the row lock and before the insert, so a later read cannot
    /// overtake an in-flight lower write.
    ///
    /// It keeps the invariant I(cell): `cell.last_processed` is at or below the
    /// version of every overlay entry the cell's blobs do not cover.
    ///
    /// Provided method, never `unreachable!()`: test doubles inherit the
    /// default `last_processed`, native `Db` reads its tracker's frontier (the
    /// same value `last_processed` returns), and a version-carrying loader
    /// returns a plain cut read (no lock) of its contiguous index-applied
    /// prefix.
    fn insert_anchor_bound(&self) -> <Self::Position as IndexPosition>::Cut {
        self.last_processed()
    }
}

/// Splits an `lru_update` from the pending table into `(full_key, lru_value)`.
///
/// When `lru_update` is `None` (LRU not configured or deletion), the reduced key
/// is returned as `full_key` — it won't be stored in the LRU anyway.
fn split_lru_update(
    reduced_key: &Bytes,
    lru_update: Option<(Bytes, Bytes)>,
) -> (Bytes, Option<Bytes>) {
    match lru_update {
        Some((full_key, value)) => (full_key, Some(value)),
        None => (reduced_key.clone(), None),
    }
}

impl<P: IndexPosition> LargeTableEntry<P> {
    pub fn new_unloaded(
        context: KsContext,
        cell: CellId,
        levels: IndexLevels,
        unload_jitter: usize,
        bloom_filter: Option<BloomFilter>,
    ) -> Self {
        Self::new_with_state(
            context,
            cell,
            LargeTableEntryState::Unloaded,
            levels,
            unload_jitter,
            bloom_filter,
        )
    }

    pub fn new_empty(context: KsContext, cell: CellId, unload_jitter: usize) -> Self {
        let bloom_filter = context.ks_config.bloom_filter().map(|params| {
            BloomFilter::with_false_pos(params.rate as f64).expected_items(params.count as usize)
        });
        Self::new_with_state(
            context,
            cell,
            LargeTableEntryState::Empty,
            IndexLevels::new(),
            unload_jitter,
            bloom_filter,
        )
    }

    fn new_with_state(
        context: KsContext,
        cell: CellId,
        state: LargeTableEntryState,
        levels: IndexLevels,
        unload_jitter: usize,
        bloom_filter: Option<BloomFilter>,
    ) -> Self {
        let value_lru = context.ks_config.value_cache_size().map(LruCache::new);
        Self {
            context,
            cell,
            state,
            levels,
            data: Default::default(),
            pending_data: Default::default(),
            bloom_filter,
            unload_jitter,
            pending_last_processed: None,
            last_processed: P::Cut::NONE,
            extra: P::Extra::default(),
            value_lru,
            last_reported_key_bytes: 0,
            last_reported_flat_bytes: 0,
            last_reported_dirty_count: 0,
        }
    }

    pub fn from_snapshot_data(
        context: KsContext,
        cell: CellId,
        entry_data: &SnapshotEntryData<P::Cut>,
        unload_jitter: usize,
        bloom_filter: Option<BloomFilter>,
    ) -> Self {
        let levels = entry_data.levels();
        let mut entry = if levels.is_empty() {
            LargeTableEntry::new_empty(context, cell, unload_jitter)
        } else {
            LargeTableEntry::new_unloaded(
                context,
                cell,
                levels.clone(),
                unload_jitter,
                bloom_filter,
            )
        };
        // Restore the byte cadence from the persisted frontier: a reopened cell
        // must be treated as freshly flushed at that cut, not as never flushed
        // (which would force-unload every dirty cell on the first pass). The
        // native cut's byte position is the persisted one; a versioned cut has
        // no byte meaning, so its engine re-seeds the per-cell counter itself.
        if P::SEPARATE_CADENCE {
            entry.set_last_processed(
                entry_data.last_processed,
                entry_data.last_processed.byte_position(),
            );
        } else {
            entry.last_processed = entry_data.last_processed;
        }
        entry
    }

    /// Advances the durable frontier, keeping the byte cadence (`flushed_at`)
    /// in step. Natively the two are the same number; a cut that carries no
    /// byte meaning supplies its own counter through [`Loader::flushed_at_bytes`].
    #[inline]
    fn set_last_processed(&mut self, cut: P::Cut, flushed_at: u64) {
        self.last_processed = cut;
        if P::SEPARATE_CADENCE {
            self.extra.set_flushed_at(flushed_at);
        }
    }

    /// Advances a clean cell's frontier to `cut`, so that `replay_from` in a
    /// snapshot reflects the WAL frontier rather than the position of its last
    /// write. A version cut never moves back: a loader inside its pinned-NONE
    /// window must not drag a cell below what is already stored. Not while a
    /// flush is pending: its completion sets the frontier the flush captured,
    /// below this one, and the next snapshot's `replay_from` would go back.
    fn advance_clean_frontier(&mut self, cut: P::Cut, flushed_at: u64) {
        if self.state.is_dirty() || self.state.is_empty() || self.pending_last_processed.is_some() {
            return;
        }
        if !P::SEPARATE_CADENCE {
            self.last_processed = cut;
        } else if cut >= self.last_processed {
            self.set_last_processed(cut, flushed_at);
        }
    }

    /// The byte threshold of this cell in the store that covers a relocation
    /// stripe with scan cut `scan_cut`: none for a cell behind the cut or with
    /// an unwritten re-point.
    #[cfg(feature = "experimental-distributed")]
    fn relocation_threshold(&self, scan_cut: P::Cut, threshold_position: u64) -> u64 {
        if self.last_processed < scan_cut || self.extra.unflushed_repoint() != P::Cut::NONE {
            u64::MAX
        } else {
            threshold_position
        }
    }

    /// Records that relocation re-pointed or dropped entries of this cell up to
    /// `version`, not yet in a blob. A re-point is in no WAL, so a store that
    /// relocation retires files on must find none; only a flush whose own cut
    /// admits it clears it, since a flush below it keeps the entry in memory
    /// only.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn note_repoint(&mut self, version: P::Cut) {
        let through = self.extra.unflushed_repoint().max(version);
        self.extra.set_unflushed_repoint(through);
    }

    /// The commit half of a flush: the cell's durable frontier becomes the
    /// position type's [`IndexPosition::committed_cut`] of its current frontier
    /// and the cut the flush wrote below, and the byte cadence (`flushed_at`)
    /// takes the new flush's value.
    #[inline]
    fn commit_flushed_cut(&mut self, cut: P::Cut, flushed_at: u64) {
        #[cfg(feature = "experimental-distributed")]
        if self.extra.unflushed_repoint() < cut {
            self.extra.set_unflushed_repoint(P::Cut::NONE);
        }
        if P::SEPARATE_CADENCE {
            self.set_last_processed(P::committed_cut(self.last_processed, cut), flushed_at);
        } else {
            self.last_processed = cut;
        }
    }

    /// Sets the byte cadence for this cell.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn set_flushed_at(&mut self, bytes: u64) {
        if P::SEPARATE_CADENCE {
            self.extra.set_flushed_at(bytes);
        }
    }

    /// The value-byte cadence this cell compares with the snapshot thresholds.
    /// Native uses the cut's own byte position, exactly as upstream compared
    /// `last_processed`; a version-carrying position uses its stored counter.
    #[cfg(any(test, feature = "experimental-distributed"))]
    fn value_cache_bytes(&self) -> usize {
        if P::SEPARATE_CADENCE {
            self.extra.value_cache_bytes()
        } else {
            self.value_lru.as_ref().map_or(0, |lru| {
                lru.iter()
                    .map(|(key, (full_key, value))| key.len() + full_key.len() + value.len())
                    .sum()
            })
        }
    }

    #[inline]
    fn flushed_at(&self) -> u64 {
        if P::SEPARATE_CADENCE {
            self.extra.flushed_at()
        } else {
            self.last_processed.byte_position()
        }
    }

    #[inline]
    fn set_pending_flushed_at(&mut self, bytes: u64) {
        if P::SEPARATE_CADENCE {
            self.extra.set_pending_flushed_at(Some(bytes));
        }
    }

    #[cfg(all(test, feature = "experimental-distributed"))]
    #[inline]
    fn pending_flushed_at(&self) -> Option<u64> {
        if P::SEPARATE_CADENCE {
            self.extra.pending_flushed_at()
        } else {
            self.pending_last_processed
                .map(<P::Cut as IndexCut>::byte_position)
        }
    }

    /// Counts a write that `IndexTable` ordered behind a newer write to the
    /// same key (`WriteOrder::Stale`).
    fn count_stale_update(&self, op: &'static str) {
        self.context
            .metrics
            .skip_stale_update
            .with_label_values(&[self.context.name(), op])
            .inc();
    }

    /// Transitions the entry into a dirty state for a write at position `v`
    /// and keeps `last_processed` at or below every write the entry has
    /// applied. A snapshot records a dirty entry's `last_processed` as its
    /// replay start, so an unflushed write below it is lost after a crash.
    ///
    /// `Empty`: anchor at [`IndexPosition::anchor_cut`] of `v` and
    /// `anchor_bound`. Without an anchor a fresh dirty entry carries
    /// `last_processed = 0` until its first flush and pins the snapshot's
    /// `replay_from` to 0. `v.frontier()` alone over-claims: writes take the
    /// row lock in allocation order only by chance, and a direct write
    /// allocated below `v` that has not reached the lock yet holds its guard,
    /// which pins the frontier at or below its position. The write itself
    /// stays unprocessed under strict `<`.
    ///
    /// Otherwise: `min(last_processed, v.frontier())`. A batch drops its guards
    /// at commit, so the frontier can pass its ops before they are applied,
    /// and they are applied in `take_committed`'s HashMap order or one key at a
    /// time by `promote_pending_for`: a lower op can arrive after a higher
    /// op, or a direct write, anchored the entry above it. Every reader of
    /// `last_processed` (`ks_snapshot`, the flush captures) runs a full
    /// `promote_pending` under the row lock first, so the anchor it reads has
    /// been lowered by every committed op of the cell.
    ///
    /// Lowering never regresses the stored control region. A write allocated
    /// before a store either pinned the frontier at or below its offset while
    /// the store ran, or was a committed batch op the store promoted itself;
    /// a store never records more than the frontier. A write allocated after
    /// a store sits above the WAL tail of that time.
    ///
    /// The byte cadence (`flushed_at`) is the loader's value for the cut the
    /// write stores. A native [`LastProcessed`] cut is its own byte position,
    /// so the cadence follows every change of it and the snapshot's flush gate
    /// compares the same number upstream compared (`last_processed`). A
    /// version-carrying cut has no byte meaning: its engine seeds the cadence
    /// on the `Empty` edge and owns it afterwards, so a later write to the
    /// same dirty cell leaves it alone.
    fn mark_dirty(
        &mut self,
        v: P,
        flushed_at: impl FnOnce(P::Cut) -> u64,
        anchor_bound: impl FnOnce() -> P::Cut,
    ) {
        if !P::SEPARATE_CADENCE {
            self.mark_dirty_native(v);
            return;
        }
        let was_empty = self.state.is_empty();
        let cut = if was_empty {
            P::anchor_cut(v, anchor_bound)
        } else {
            cmp::min(self.last_processed, v.frontier())
        };
        let cadence = if was_empty || P::Cut::from_byte_position(cut.byte_position()).is_some() {
            flushed_at(cut)
        } else {
            self.extra.flushed_at()
        };
        self.set_last_processed(cut, cadence);
        self.state.mark_dirty();
    }

    /// Native `mark_dirty`, matching upstream instructions: one frontier read
    /// on the empty edge and no cadence callback or extra state.
    #[inline]
    fn mark_dirty_native(&mut self, v: P) {
        let write = v.frontier();
        self.last_processed = if self.state.is_empty() {
            P::native_mark_cut(write, self.context.last_processed_wal_position())
        } else {
            cmp::min(self.last_processed, write)
        };
        self.state.mark_dirty();
    }

    /// Native insert, matching upstream: `mark_dirty` reads the tracker
    /// frontier on the empty edge and the LRU update changes only the gauge.
    pub fn insert_native(
        &mut self,
        k: Bytes,
        v: P,
        full_key: Bytes,
        lru_value: Option<&Bytes>,
        settled: impl FnOnce() -> P::Cut,
    ) {
        self.mark_dirty_native(v);
        self.insert_bloom_filter(&k);
        if self.data.make_mut().insert_settled(k.clone(), v, settled) == WriteOrder::Stale {
            self.count_stale_update("insert");
            return;
        }
        self.report_loaded_keys_count();

        if let Some(value_lru) = &mut self.value_lru {
            let lru_value = lru_value.expect("lru_value must be provided if LRU is configured");
            let delta: i64 = (k.len() + full_key.len() + lru_value.len()) as i64;
            let previous = value_lru.push(k, (full_key, lru_value.clone()));
            Self::update_lru_metric(&self.context, previous, delta);
        }
    }

    /// Native remove, matching upstream.
    pub fn remove_native(&mut self, k: Bytes, v: P, settled: impl FnOnce() -> P::Cut) {
        self.mark_dirty_native(v);
        if self.data.make_mut().remove_settled(k.clone(), v, settled) == WriteOrder::Stale {
            self.count_stale_update("remove");
            return;
        }
        self.report_loaded_keys_count();

        if let Some(value_lru) = &mut self.value_lru {
            let previous = value_lru.pop(&k).map(|(full_key, v)| (k, (full_key, v)));
            Self::update_lru_metric(&self.context, previous, 0);
        }
    }

    #[inline]
    fn update_lru_metric(
        context: &KsContext,
        previous: Option<(Bytes, (Bytes, Bytes))>,
        mut delta: i64,
    ) {
        if let Some((p_key, (p_full_key, p_value))) = previous {
            delta -= (p_key.len() + p_full_key.len() + p_value.len()) as i64;
        }
        context.value_cache_size.add(delta);
    }

    /// Records the write of `k` at position `v`.
    /// The lru_value must be provided if LRU is configured.
    /// `settled` is [`IndexTable::insert_settled`]'s.
    #[allow(clippy::too_many_arguments)]
    pub fn insert(
        &mut self,
        k: Bytes,
        v: P,
        full_key: Bytes,
        lru_value: Option<&Bytes>,
        flushed_at: impl FnOnce(P::Cut) -> u64,
        anchor_bound: impl FnOnce() -> P::Cut,
        settled: impl FnOnce() -> P::Cut,
    ) {
        self.mark_dirty(v, flushed_at, anchor_bound);
        self.insert_bloom_filter(&k);
        if self.data.make_mut().insert_settled(k.clone(), v, settled) == WriteOrder::Stale {
            // Nothing else changes: the key and dirty counts are per key, and
            // the value LRU holds the live value, which is the newer write's.
            self.count_stale_update("insert");
            return;
        }
        self.report_loaded_keys_count();

        if self.value_lru.is_some() {
            let lru_value = lru_value.expect("lru_value must be provided if LRU is configured");
            let delta: i64 = (k.len() + full_key.len() + lru_value.len()) as i64;
            let previous = {
                let Some(value_lru) = &mut self.value_lru else {
                    unreachable!()
                };
                value_lru.push(k, (full_key, lru_value.clone()))
            };
            self.apply_lru_change(previous, delta);
        }
    }

    /// Records the removal of `k` at position `v`.
    pub fn remove(
        &mut self,
        k: Bytes,
        v: P,
        flushed_at: impl FnOnce(P::Cut) -> u64,
        anchor_bound: impl FnOnce() -> P::Cut,
        settled: impl FnOnce() -> P::Cut,
    ) {
        self.mark_dirty(v, flushed_at, anchor_bound);
        if self.data.make_mut().remove_settled(k.clone(), v, settled) == WriteOrder::Stale {
            // See `insert`.
            self.count_stale_update("remove");
            return;
        }
        self.report_loaded_keys_count();

        // Remove from LRU cache if enabled
        let previous = self
            .value_lru
            .as_mut()
            .and_then(|value_lru| value_lru.pop(&k))
            .map(|(full_key, v)| (k, (full_key, v)));
        self.apply_lru_change(previous, 0);
    }

    /// Removes one key from the value LRU and updates the memory gauge.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn drop_cached_value(&mut self, key: &Bytes) {
        let previous = self.value_lru.as_mut().and_then(|value_lru| {
            value_lru
                .pop(key)
                .map(|(full_key, value)| (key.clone(), (full_key, value)))
        });
        self.apply_lru_change(previous, 0);
    }

    /// Drain a [`CellReplayBuffer`] into this entry. See
    /// `LargeTable::apply_replay_buffer` for the broader rationale.
    ///
    /// `cutoff` is the WAL offset above which entries belong to an
    /// incomplete `BatchStart` group and must be dropped. Entries are
    /// pushed in WAL order, so the cutoff resolves to a single
    /// `partition_point` + `truncate`.
    ///
    /// A cell with no in-memory index is in `Empty` state (no `maybe_load`
    /// call) or holds only its blob (`Unloaded`), so its entries replace the
    /// default IndexTable wholesale as one flat buffer built from the sorted
    /// entries. A cell an earlier spill left an overlay in keeps it: those
    /// entries are merged into, never replaced (`retain_unprocessed` clears
    /// `flat`, so a spilled cell's unprocessed entries must live in `data`).
    fn apply_replay_buffer<L: Loader<Position = P>>(
        &mut self,
        mut entries: CellReplayBuffer<P>,
        cutoff: Option<P>,
        loader: &L,
    ) {
        if entries.is_empty() {
            return;
        }
        // Discard entries from an incomplete BatchStart group. Entries were
        // pushed in write order, so one partition point finds the cut.
        if let Some(cutoff) = cutoff {
            let cut = entries.partition_point(|(_, iwp)| P::tagged_position(*iwp).precedes(cutoff));
            entries.truncate(cut);
        }
        self.drop_covered_replay_entries(&mut entries);
        if entries.is_empty() {
            return;
        }
        if !self.data.is_empty() {
            self.merge_replay_buffer(entries, loader);
            return;
        }
        // `entries` was pushed in write order, so `entries[0]` has the earliest
        // position for this cell — anchor `mark_dirty` on it. A fresh cell
        // anchors exactly: replay has no write in flight, so `mark_dirty`'s
        // frontier bound is not needed (the bound is the first position's own
        // frontier). An `Unloaded` cell keeps the `last_processed` its control
        // region recorded.
        if self.state.is_empty() {
            let first_position = P::tagged_update_position(entries[0].1);
            if P::SEPARATE_CADENCE {
                // The byte cadence comes from the loader, so a cell first
                // created by replay is not left looking never-flushed.
                self.mark_dirty(
                    first_position,
                    |cut| loader.flushed_at_bytes(cut),
                    || first_position.frontier(),
                );
            } else {
                self.last_processed = first_position.frontier();
                self.state.mark_dirty();
            }
        } else {
            self.state.mark_dirty();
        }
        Self::sort_and_dedup_replay_entries(&mut entries);
        Self::record_replay_entries_in_bloom(&mut self.bloom_filter, &entries);
        self.data = ArcCow::new_owned(IndexTable::from_sorted_entries(entries));
        self.report_loaded_keys_count();
    }

    /// Merge a [`CellReplayBuffer`] into a cell that already holds replayed
    /// data: an earlier spill applied entries to it, and a flush may have
    /// written some of them to a blob and retained the rest in `data`. A
    /// replacement would drop those retained entries (`retain_unprocessed`
    /// clears `flat`, so they must live in `data`) and the cell's levels.
    ///
    /// The later write of a key wins and a tombstone stays a tombstone.
    fn merge_replay_buffer<L: Loader<Position = P>>(
        &mut self,
        mut entries: CellReplayBuffer<P>,
        loader: &L,
    ) {
        self.drop_covered_replay_entries(&mut entries);
        if entries.is_empty() {
            return;
        }
        // The fresh-cell branch of `apply_replay_buffer` never reaches here,
        // but a spill may be the first thing replay applies to an `Empty`
        // cell with a non-empty buffer; anchor it exactly as that branch does.
        if self.state.is_empty() {
            let first_position = P::tagged_update_position(entries[0].1);
            if P::SEPARATE_CADENCE {
                self.mark_dirty(
                    first_position,
                    |cut| loader.flushed_at_bytes(cut),
                    || first_position.frontier(),
                );
            } else {
                self.last_processed = first_position.frontier();
                self.state.mark_dirty();
            }
        } else {
            self.state.mark_dirty();
        }
        Self::sort_and_dedup_replay_entries(&mut entries);
        Self::record_replay_entries_in_bloom(&mut self.bloom_filter, &entries);
        // One entry per key survives the dedup, so this table never holds two
        // positions of a key and `checked_insert`'s ordering assertions hold.
        let mut incoming = IndexTable::<P>::default();
        for (key, iwp) in entries {
            let position = P::tagged_position(iwp);
            if P::tagged_is_removed(iwp) {
                incoming.remove(key, position);
            } else {
                incoming.insert(key, position);
            }
        }
        self.data.make_mut().merge_dirty_no_clean(&incoming);
        self.report_loaded_keys_count();
    }

    /// Drop the replayed entries the cell's own blob already covers: every
    /// position below `last_processed` when the filter applies. Native drops
    /// them only in a key space with promoted records and on a cell that has
    /// levels (upstream's guard); a version-carrying position drops them on
    /// every non-empty cell.
    fn drop_covered_replay_entries(&self, entries: &mut CellReplayBuffer<P>) {
        let filter = match P::REPLAY_COVERED_FILTER {
            ReplayCoveredFilter::PromotedWithLevels => {
                self.context.has_promoted() && !self.state.is_empty()
            }
            ReplayCoveredFilter::NonEmpty => !self.state.is_empty(),
        };
        if !filter {
            return;
        }
        let frontier = self.last_processed;
        let covered = entries.partition_point(|(_, iwp)| P::tagged_position(*iwp).below(frontier));
        if covered > 0 {
            entries.drain(..covered);
        }
    }

    /// Resolve the replay buffer's per-key overwrites: entries were pushed in
    /// write order, so sorting by key with the newest position first lets
    /// `dedup_by` keep exactly the latest write of each key.
    fn sort_and_dedup_replay_entries(entries: &mut CellReplayBuffer<P>) {
        entries.sort_unstable_by(|a, b| {
            a.0.as_ref()
                .cmp(b.0.as_ref())
                .then_with(|| P::replay_order_newest_first(a.1, b.1))
        });
        entries.dedup_by(|a, b| a.0.as_ref() == b.0.as_ref());
    }

    /// Record the entries' keys in the cell's bloom filter. Match the live
    /// path: only inserts populate the bloom; tombstones do not. A key whose
    /// last replay write is a `Removed` tombstone and that has no value in any
    /// deeper level would otherwise show up as a false-positive "maybe
    /// present" until the next bloom rebuild.
    fn record_replay_entries_in_bloom(
        bloom_filter: &mut Option<BloomFilter>,
        entries: &[(Bytes, IndexWalPosition<P>)],
    ) {
        if let Some(bloom_filter) = bloom_filter {
            for (key, iwp) in entries {
                if !P::tagged_is_removed(*iwp) {
                    bloom_filter.insert(&key.as_ref());
                }
            }
        }
    }

    fn promote_pending<L: Loader<Position = P>>(&mut self, loader: &L) {
        if self.pending_data.is_empty() {
            return;
        }
        if P::Cut::from_byte_position(<P::Cut as IndexCut>::NONE.byte_position()).is_some() {
            // Native path: identical to the pre-generic code (pre-sized result,
            // per-change bound from the shared tracker, byte-position cadence).
            let (committed, removed) = self.pending_data.take_committed();
            if removed > 0 {
                self.context.pending_table_len.add(-(removed as i64));
            }
            // One frontier read for the whole call, made only if something is
            // overwritten.
            let settled = LazyCell::new(|| loader.last_processed());
            for committed_change in committed {
                self.apply_committed_change(
                    committed_change,
                    |cut| cut.byte_position(),
                    <P::Cut as IndexCut>::NONE,
                    || *settled,
                );
            }
            return;
        }
        // Version cut (hybrid): capture the loader's contiguous applied bound
        // before `take_committed`; a lower PENDING batch can commit and advance
        // `applied` while this row lock is held. Use the lazy take so a reader
        // meeting a large uncommitted batch does not allocate its result.
        let anchor_bound = loader.insert_anchor_bound();
        let (committed, removed) = self.pending_data.take_committed_lazy();
        if removed > 0 {
            self.context.pending_table_len.add(-(removed as i64));
        }
        let settled = LazyCell::new(|| loader.last_processed());
        for committed_change in committed {
            self.apply_committed_change(
                committed_change,
                |cut| loader.flushed_at_bytes(cut),
                anchor_bound,
                || *settled,
            );
        }
    }

    /// Promotes pending entries for a single key.
    fn promote_pending_for<L: Loader<Position = P>>(&mut self, key: &Bytes, loader: &L) {
        if P::Cut::from_byte_position(<P::Cut as IndexCut>::NONE.byte_position()).is_some() {
            let (committed, removed) = self.pending_data.take_committed_for(key);
            if removed > 0 {
                self.context.pending_table_len.add(-(removed as i64));
            }
            let settled = LazyCell::new(|| loader.last_processed());
            for committed_change in committed {
                self.apply_committed_change(
                    committed_change,
                    |cut| cut.byte_position(),
                    <P::Cut as IndexCut>::NONE,
                    || *settled,
                );
            }
            return;
        }
        let anchor_bound = loader.insert_anchor_bound();
        let (committed, removed) = self.pending_data.take_committed_for_lazy(key);
        if removed > 0 {
            self.context.pending_table_len.add(-(removed as i64));
        }
        let settled = LazyCell::new(|| loader.last_processed());
        for committed_change in committed {
            self.apply_committed_change(
                committed_change,
                |cut| loader.flushed_at_bytes(cut),
                anchor_bound,
                || *settled,
            );
        }
    }

    /// Loader-less native promotion for the flusher-completion callbacks,
    /// preserving their existing byte-position semantics.
    fn promote_pending_native(&mut self) {
        let (committed, removed) = self.pending_data.take_committed();
        if removed > 0 {
            self.context.pending_table_len.add(-(removed as i64));
        }
        for committed_change in committed {
            self.apply_committed_change(
                committed_change,
                |cut| cut.byte_position(),
                <P::Cut as IndexCut>::NONE,
                // No loader here, so no frontier: nothing is dropped.
                || <P::Cut as IndexCut>::NONE,
            );
        }
    }

    fn apply_committed_change(
        &mut self,
        committed_change: CommittedChange<P>,
        flushed_at: impl Fn(P::Cut) -> u64,
        anchor_bound: P::Cut,
        settled: impl FnOnce() -> P::Cut,
    ) {
        // todo perf - report_loaded_keys_count and make_mut calls can be done once
        // Committed batch ops get the same stale-update ordering as direct writes.
        if committed_change.is_modified {
            let (full_key, lru_value) =
                split_lru_update(&committed_change.key, committed_change.lru_update);
            if P::SEPARATE_CADENCE {
                self.insert(
                    committed_change.key,
                    committed_change.value,
                    full_key,
                    lru_value.as_ref(),
                    flushed_at,
                    || anchor_bound,
                    settled,
                );
            } else {
                self.insert_native(
                    committed_change.key,
                    committed_change.value,
                    full_key,
                    lru_value.as_ref(),
                    settled,
                );
            }
        } else if P::SEPARATE_CADENCE {
            self.remove(
                committed_change.key,
                committed_change.value,
                flushed_at,
                || anchor_bound,
                settled,
            );
        } else {
            self.remove_native(committed_change.key, committed_change.value, settled);
        }
    }

    /// Promotes pending entries and checks if flush is needed due to too many dirty keys.
    /// Returns the number of remaining pending entries.
    fn promote_pending_and_check_flush<L: Loader<Position = P>>(
        &mut self,
        loader: &L,
        flusher: &IndexFlusher<P>,
    ) -> Result<usize, L::Error> {
        self.promote_pending(loader);
        let remaining_pending = self.pending_data.len();
        let should_flush = loader.flush_supported() && self.state.is_dirty() && {
            let dirty_count = self.data.dirty_count();
            self.context
                .excess_dirty_keys(dirty_count.saturating_sub(self.unload_jitter))
        };
        if should_flush {
            self.unload_if_ks_enabled(flusher, loader)?;
        }
        Ok(remaining_pending)
    }

    fn report_loaded_keys_count(&mut self) {
        let new_bytes = self.data.total_key_bytes() as i64;
        let delta = new_bytes - self.last_reported_key_bytes;
        self.last_reported_key_bytes = new_bytes;
        self.context.loaded_key_bytes.add(delta);

        let new_flat_bytes = self.data.flat_key_bytes() as i64;
        let flat_delta = new_flat_bytes - self.last_reported_flat_bytes;
        self.last_reported_flat_bytes = new_flat_bytes;
        self.context.flat_index_bytes.add(flat_delta);

        let new_dirty = self.data.dirty_count() as i64;
        let dirty_delta = new_dirty - self.last_reported_dirty_count;
        self.last_reported_dirty_count = new_dirty;
        self.context.dirty_keys.add(dirty_delta);
    }

    fn insert_bloom_filter(&mut self, key: &[u8]) {
        let Some(bloom_filter) = &mut self.bloom_filter else {
            return;
        };
        // todo - rebuild bloom filter from time to time?
        bloom_filter.insert(&key);
    }

    /// Returns true if key is definitely not in the cell
    fn bloom_filter_not_found(&self, key: &[u8]) -> bool {
        if let Some(bloom_filter) = &self.bloom_filter {
            !bloom_filter.contains(&key)
        } else {
            false
        }
    }

    fn apply_lru_change(&mut self, previous: Option<(Bytes, (Bytes, Bytes))>, mut delta: i64) {
        if let Some((p_key, (p_full_key, p_value))) = previous {
            delta -= (p_key.len() + p_full_key.len() + p_value.len()) as i64;
        }
        if P::SEPARATE_CADENCE {
            let bytes = self.extra.value_cache_bytes();
            let bytes = if delta >= 0 {
                bytes.saturating_add(usize::try_from(delta).unwrap_or(usize::MAX))
            } else {
                bytes.saturating_sub(usize::try_from(delta.unsigned_abs()).unwrap_or(usize::MAX))
            };
            self.extra.set_value_cache_bytes(bytes);
        }
        self.context.value_cache_size.add(delta);
    }

    pub fn get(&self, k: &[u8]) -> Option<P> {
        if self.state == LargeTableEntryState::Unloaded {
            panic!("Can't get in unloaded state");
        }
        self.data.get(k)
    }

    /// Checkpoint variant of [`Self::get`]: only considers overlay/flat index
    /// positions processed relative to `last_processed`. Returns `None` when
    /// the key has only positions that postdate the checkpoint frontier, so the
    /// caller falls through to deeper on-disk levels. See [`IndexTable::get_at`].
    pub fn get_at(&self, k: &[u8], last_processed: P::Cut) -> Option<P> {
        if self.state == LargeTableEntryState::Unloaded {
            panic!("Can't get in unloaded state");
        }
        self.data.get_at(k, last_processed)
    }

    /// On-disk level positions the read path still needs to consult after
    /// probing `self.data`. For Loaded/DirtyLoaded, `maybe_load` folded L0
    /// into `self.data`, so only L1+ remain; everything else walks all levels.
    ///
    /// When the cell is sharded, every shard blob is included. Point-lookup
    /// callers should use [`disk_levels_to_walk_for_key`] and iterator
    /// callers should use [`disk_levels_to_walk_for_iter`] so only the
    /// covering shard is opened.
    pub(crate) fn disk_levels_to_walk(&self) -> SmallVec<[WalPosition; INLINE_LEVELS]> {
        match self.state {
            LargeTableEntryState::Loaded | LargeTableEntryState::DirtyLoaded => {
                self.levels.iter_below_l0().collect()
            }
            _ => self.levels.iter().collect(),
        }
    }

    /// The stamp of the blobs that hold `key`'s entry on disk, whatever the
    /// state of the cell: every level, or L0 and the shard of `key`.
    fn level_stamp(&self, key: &[u8]) -> LevelStamp {
        if !self.levels.is_sharded() {
            return self.levels.iter().collect();
        }
        self.levels
            .l0()
            .into_iter()
            .chain(self.levels.shard_for(key).map(|shard| shard.position))
            .collect()
    }

    /// Point-lookup specialization of [`disk_levels_to_walk`]: for a sharded
    /// cell, returns at most one shard — the one whose `[min, max]` covers
    /// `key` — instead of every shard. When `key` lies outside every
    /// shard's content range the shard is omitted entirely, so the caller
    /// can short-circuit a wasted on-disk read. For unsharded cells the
    /// result is identical to [`disk_levels_to_walk`].
    pub(crate) fn disk_levels_to_walk_for_key(
        &self,
        key: &[u8],
    ) -> SmallVec<[WalPosition; INLINE_LEVELS]> {
        if !self.levels.is_sharded() {
            return self.disk_levels_to_walk();
        }
        let mut out: SmallVec<[WalPosition; INLINE_LEVELS]> = SmallVec::new();
        let below_l0_only = matches!(
            self.state,
            LargeTableEntryState::Loaded | LargeTableEntryState::DirtyLoaded
        );
        if !below_l0_only && let Some(l0) = self.levels.l0() {
            out.push(l0);
        }
        if let Some(shard) = self.levels.shard_for(key) {
            out.push(shard.position);
        }
        out
    }

    /// Iterator-step specialization of [`disk_levels_to_walk`]: for a
    /// sharded cell, opens **one** shard per step — the one whose
    /// content range contains the iterator's next key in
    /// `prev_key`/`reverse` direction. Returns an empty list when the
    /// cell's on-disk side is exhausted in that direction (no shard
    /// has a content key past `prev_key`). For unsharded cells the
    /// result matches [`disk_levels_to_walk`].
    pub(crate) fn disk_levels_to_walk_for_iter(
        &self,
        prev_key: Option<&[u8]>,
        reverse: bool,
    ) -> SmallVec<[WalPosition; INLINE_LEVELS]> {
        if !self.levels.is_sharded() {
            return self.disk_levels_to_walk();
        }
        let shard = if reverse {
            self.levels.shard_for_iter_reverse(prev_key)
        } else {
            self.levels.shard_for_iter_forward(prev_key)
        };

        let mut out: SmallVec<[WalPosition; INLINE_LEVELS]> = SmallVec::new();
        let below_l0_only = matches!(
            self.state,
            LargeTableEntryState::Loaded | LargeTableEntryState::DirtyLoaded
        );
        if !below_l0_only && let Some(l0) = self.levels.l0() {
            out.push(l0);
        }
        if let Some(s) = shard {
            out.push(s.position);
        }
        out
    }

    /// See IndexTable::next_entry for documentation.
    pub fn next_entry(&self, prev_key: Option<Bytes>, reverse: bool) -> Option<(Bytes, P)> {
        if self.state == LargeTableEntryState::Unloaded {
            panic!("Can't next_entry in unloaded state");
        }
        self.data.next_entry(prev_key, reverse)
    }

    /// Loads an unloaded cell's L0 blob and folds the dirty overlay on top.
    /// A no-op for a loaded or empty cell, and for a cell whose async flush is in
    /// flight (`pending_last_processed` set): the caller then serves the cell
    /// in its unloaded shape, as every unloaded-iterator key space does.
    ///
    /// The fold (`merge_dirty_no_clean`) preserves the overlay's full per-key
    /// position lists, including processed below-frontier positions: they are
    /// not yet durable in any blob, and a held checkpoint reads them via
    /// `get_at`. Collapsing to latest-per-key here would drop the
    /// as-of-frontier position for a key overwritten across the frontier and
    /// serve the stale flat/L0 entry to checkpoint reads. The backlog drains
    /// through the usual `promote_to_flat`/flush paths once processed.
    pub fn maybe_load<L: Loader<Position = P>>(&mut self, loader: &L) -> Result<(), L::Error> {
        let Some(unloaded) = self.as_unloaded_state() else {
            return Ok(());
        };
        if self.pending_last_processed.is_some() {
            return Ok(());
        }
        // Load only the L0 slot — never L1. Reading L1 into `self.data` here
        // would make the next flush treat L1 content as "L0 + overlay" and
        // rewrite L1 as the new L0. On the read path, lookups already walk
        // `levels` level-by-level, so L1 is reached via on-disk reads.
        let mut data = match self.levels.l0() {
            Some(pos) => loader.load(&self.context.ks_config, pos)?,
            None => IndexTable::<P>::default(),
        };
        let is_dirty = match unloaded {
            UnloadedState::Dirty => {
                data.merge_dirty_no_clean(&self.data);
                true
            }
            UnloadedState::Clean => {
                assert!(self.data.is_empty());
                false
            }
        };
        self.data = ArcCow::new_owned(data);
        self.report_loaded_keys_count();
        // Levels unchanged — maybe_load doesn't alter the on-disk state.
        if is_dirty {
            self.state = LargeTableEntryState::DirtyLoaded;
        } else {
            self.state = LargeTableEntryState::Loaded;
        }
        Ok(())
    }

    /// The locked half of [`LargeTable::update_cell_index`]: runs `f` on the
    /// merged table of the cell and marks the entry dirty when `f` changed it.
    /// An unloaded cell merges `l0`, its L0 blob, with the overlay, and keeps
    /// the result only if it changed or its key space never unloads. The entry
    /// is not `Empty` (the caller treats that as absent), so the edge to
    /// `DirtyLoaded` here never needs a frontier anchor.
    #[cfg(feature = "experimental-distributed")]
    fn update_index<R, E>(
        &mut self,
        l0: Option<IndexTable<P>>,
        f: impl FnOnce(&mut IndexTable<P>, &IndexLevels) -> Result<(R, bool), E>,
    ) -> Result<R, E> {
        debug_assert!(!self.state.is_empty(), "update_index on an empty entry");
        // `unmerge_flushed` identifies flushed entries logically, so a mutation
        // while a flush is in flight could be unmerged away at its completion.
        debug_assert!(
            self.pending_last_processed.is_none(),
            "update_index while an async flush is in flight"
        );
        let Some(unloaded) = self.as_unloaded_state() else {
            // Disjoint fields: `data` is the table `f` mutates, `levels` is the
            // read-only description of the blobs below it.
            let (result, changed) = f(self.data.make_mut(), &self.levels)?;
            if changed {
                self.state.mark_dirty();
            }
            self.report_loaded_keys_count();
            return Ok(result);
        };
        debug_assert_eq!(
            l0.is_some(),
            self.levels.l0().is_some(),
            "an unloaded cell is updated with its L0 blob"
        );
        let mut merged = l0.unwrap_or_default();
        merged.merge_dirty_no_clean(&self.data);
        let (result, changed) = f(&mut merged, &self.levels)?;
        if changed || self.context.ks_config.unloading_disabled() {
            self.data = ArcCow::new_owned(merged);
            self.state = if changed || matches!(unloaded, UnloadedState::Dirty) {
                LargeTableEntryState::DirtyLoaded
            } else {
                LargeTableEntryState::Loaded
            };
            self.report_loaded_keys_count();
        }
        Ok(result)
    }

    /// Pass 1 helper: queues a normal async flush if this entry is dirty and its
    /// `last_processed` is at or below `threshold_position`.
    /// No IO is performed — flushes are dispatched asynchronously.
    pub fn request_flush_if_behind(
        &mut self,
        flusher: &IndexFlusher<P>,
        loader_last_processed: P::Cut,
        flushed_at: u64,
        threshold_position: u64,
    ) {
        if self.pending_last_processed.is_some() {
            return;
        }
        if !self.state.is_dirty() {
            return;
        }
        if self.flushed_at() > threshold_position {
            return;
        }
        self.pending_last_processed = Some(loader_last_processed);
        self.set_pending_flushed_at(flushed_at);
        self.context
            .metrics
            .snapshot_force_unload
            .with_label_values(&[self.context.name()])
            .inc();
        let flush_kind = self
            .flush_kind(HashSet::new(), loader_last_processed)
            .expect("entry must be dirty here (state checked above)");
        flusher.request_flush(self.context.id(), self.cell.clone(), flush_kind);
    }

    /// Pass 2 helper: queues a force-relocation flush if any populated level lives
    /// in a low-occupancy file. For dirty entries we issue a normal flush carrying
    /// the flagged positions instead — any L0 it writes lands past the relocation
    /// cutoff, and its post-pass reflushes the flagged blobs the merge left in place.
    /// No IO is performed — flushes are dispatched asynchronously.
    pub fn request_force_relocate(
        &mut self,
        flusher: &IndexFlusher<P>,
        loader_last_processed: P::Cut,
        flushed_at: u64,
        relocate_files: &RelocateFiles,
    ) {
        if self.pending_last_processed.is_some() {
            return;
        }
        // Check every populated level (not just the freshest): a `[L0, L1]` cell
        // may have an ancient L1 in a sparse file even when L0 is fresh.
        let relocate_positions: HashSet<WalPosition> = self
            .levels
            .iter()
            .filter(|p| relocate_files.contains(p))
            .collect();
        if relocate_positions.is_empty() {
            return;
        }
        self.context
            .metrics
            .snapshot_forced_relocation
            .with_label_values(&[self.context.name()])
            .inc();
        self.pending_last_processed = Some(loader_last_processed);
        self.set_pending_flushed_at(flushed_at);
        self.context
            .metrics
            .snapshot_force_unload
            .with_label_values(&[self.context.name()])
            .inc();
        if self.state.is_dirty() {
            // Dirty entry: dispatch a normal Flush carrying `relocate_positions`
            // so the flusher's post-pass rewrites any blob the merge/promote
            // leaves in place (e.g. untouched re-sharding shards or a stale L1
            // under the L0-write branch).
            let kind = self
                .flush_kind(relocate_positions, loader_last_processed)
                .expect("entry must be dirty here (state checked above)");
            flusher.request_flush(self.context.id(), self.cell.clone(), kind);
        } else {
            // Clean entry: dispatch the levels plus the subset of positions
            // in low-occupancy files. See `FlushKind::ForceRelocate` for the
            // two semantics.
            flusher.request_flush(
                self.context.id(),
                self.cell.clone(),
                FlushKind::ForceRelocate {
                    levels: self.levels.clone(),
                    relocate_positions,
                },
            );
        }
    }

    /// Updates the entry's level state after a `ForceRelocate` flush completes.
    /// Unlike `update_flushed_index`, this handles clean entries (Unloaded/Loaded)
    /// since forced relocation re-flushes an already-clean entry to a new position.
    pub fn update_relocated_position(&mut self, new_levels: IndexLevels) {
        let last_processed = self.commit_pending_last_processed();
        // Force-relocate on an unsharded cell collapses all populated levels
        // into a single new blob, so `new_levels` is single-level. On a
        // sharded cell it rewrites a subset of shards in place, preserving
        // the sharded shape. Overwriting `self.levels` wholesale is
        // intentional in both cases: any pre-flush blob that was rewritten
        // has been replaced at a fresh position.
        debug_assert!(
            new_levels.is_single_level() || new_levels.is_sharded(),
            "force-relocate must produce either a single-level blob or a sharded set (got {:?})",
            new_levels,
        );
        match self.state {
            LargeTableEntryState::Unloaded => {
                self.levels = new_levels;
            }
            LargeTableEntryState::Loaded => {
                // Unload after relocation (snapshot context)
                self.levels = new_levels;
                self.state = LargeTableEntryState::Unloaded;
                self.data = Default::default();
                self.report_loaded_keys_count();
            }
            LargeTableEntryState::DirtyUnloaded => {
                // A write arrived while the relocation was in flight. The
                // overlay holds only those writes — none are covered by the
                // relocated blob — so it stays intact over the new levels.
                self.levels = new_levels;
            }
            LargeTableEntryState::DirtyLoaded => {
                // A write arrived while the relocation was in flight, on a
                // cell whose overlay covers the *old* L0 blob.
                //
                // Sharded relocation rewrites blobs in place with identical
                // content, and an unsharded cell with nothing below L0
                // collapses into a blob whose content the overlay already
                // covers — in both cases the loaded overlay remains a
                // superset of the L0 slot and the cell can stay loaded.
                let overlay_still_covers_l0 =
                    new_levels.is_sharded() || self.levels.iter_below_l0().next().is_none();
                self.levels = new_levels;
                if overlay_still_covers_l0 {
                    return;
                }
                // The relocated blob folded the levels below L0 into the L0
                // slot, so the overlay no longer covers it. Keeping the cell
                // loaded would hide the folded-in keys from reads (loaded
                // cells skip the L0 slot in `disk_levels_to_walk`) and drop
                // them at the next flush (which clones the overlay as the
                // cell's entire L0 content). Retain the racing writes and
                // demote, so reads and flushes consult the new blob again.
                //
                // The request frontier is the exact cutoff: the cell was
                // clean at request time and in-flight writes hold their WAL
                // guards until applied, so every overlay entry sits at or
                // above it and the retain below keeps all of them, clearing
                // only `flat`, whose content the new blob folded in (the
                // promote job never moves entries at or above a pending
                // frontier into flat).
                self.data.make_mut().retain_unprocessed(last_processed);
                self.report_loaded_keys_count();
                if self.data.is_empty() {
                    self.state = LargeTableEntryState::Unloaded;
                } else {
                    self.state = LargeTableEntryState::DirtyUnloaded;
                }
            }
            LargeTableEntryState::Empty => {
                panic!("update_relocated_position called in Empty state")
            }
        }
    }

    /// Performs a synchronous flush regardless of the config setting.
    /// A flush requested by relocation (`relocation` other than
    /// `RelocationFlush::None`) happens even for a clean cell.
    /// If unload is false, the in-memory index is kept after the flush (no eviction from cache).
    /// Caller is responsible for checking two things:
    /// * pending_last_processed is None
    fn sync_flush<L: Loader<Position = P>>(
        &mut self,
        loader: &L,
        relocation: RelocationFlush<P>,
    ) -> Result<(), L::Error> {
        assert!(
            self.pending_last_processed.is_none(),
            "sync_flush is called while async flush is in progress"
        );
        // Capture the frontier and its byte stamp together before any I/O:
        // a latch that clamps the cut can release during handle_command, and a
        // later flushed_at_bytes read would fall back to the live counter.
        let (last_processed, flushed_at) = if P::SEPARATE_CADENCE {
            loader.last_processed_with_bytes()
        } else {
            (loader.last_processed(), 0)
        };
        // Important: promote pending should be called after last_processed read from loader
        // See also comments in unload_if_ks_enabled.
        self.promote_pending(loader);
        let flush_kind = match self.flush_kind(HashSet::new(), last_processed) {
            Some(kind) => kind,
            None => {
                if matches!(relocation, RelocationFlush::None) {
                    return Ok(()); // Not in a flushable state and relocation was not requested
                }
                self.maybe_load(loader)?;
                FlushKind::Flush {
                    dirty: self.data.clone_shared(),
                    current_levels: self.levels.clone(),
                    loaded: true,
                    relocate_positions: HashSet::new(),
                    cut: P::request_cut(last_processed),
                }
            }
        };

        // Perform a synchronous flush
        let Some((_original_index, new_levels)) = handle_command(
            loader,
            &IndexFlushCommand::new(self.context.id(), self.cell.clone(), flush_kind),
            &self.context,
            relocation,
        ) else {
            return Ok(());
        };
        self.commit_flushed_cut(last_processed, flushed_at);
        if self.context.ks_config.unloading_disabled() && self.state.is_loaded() {
            // An unloading-disabled cell is never evicted, so its reads stay on
            // the in-memory overlay and never fall through to the freshly
            // written blob. Relocation just moved this cell's as-of values to
            // new WAL positions and reclaimed the old frames, so re-point the
            // overlay: adopt the blob's flat (the as-of view, incl. relocated
            // copies) and keep only post-frontier writes in the BTree. Without
            // this the overlay would keep below-frontier positions whose frames
            // are now gone. `clear_after_flush` below then just fixes up state
            // (its loaded branch keeps `self.data` as-is).
            let blob = match new_levels.l0() {
                Some(pos) => loader.load(&self.context.ks_config, pos)?,
                None => IndexTable::<P>::default(),
            };
            self.data.make_mut().rebase_on_as_of(blob, last_processed);
        }
        self.clear_after_flush(new_levels, last_processed, true);
        #[cfg(feature = "experimental-distributed")]
        self.clear_repoint_mark_if_clean();
        Ok(())
    }

    fn unload_if_ks_enabled<L: Loader<Position = P>>(
        &mut self,
        flusher: &IndexFlusher<P>,
        loader: &L,
    ) -> Result<(), L::Error> {
        if self.context.ks_config.unloading_disabled() {
            return Ok(());
        }
        if self.pending_last_processed.is_none() {
            if self.context.config.sync_flush {
                self.sync_flush(loader, RelocationFlush::None)?;
            } else {
                // Perform async flush - store the captured value and its byte
                // stamp from one consistent latch snapshot, never re-read after
                // the flush I/O.
                let (loader_last_processed, loader_flushed_at) = if P::SEPARATE_CADENCE {
                    loader.last_processed_with_bytes()
                } else {
                    (loader.last_processed(), 0)
                };
                self.pending_last_processed = Some(loader_last_processed);
                self.set_pending_flushed_at(loader_flushed_at);
                // Important - it is required to call promote_pending once
                // more after acquiring Loader::last_processed.
                // This ensures that all batch writes committed
                // before last_processed are propagated to the index.
                self.promote_pending(loader);
                let flush_kind = self
                    .flush_kind(HashSet::new(), loader_last_processed)
                    .expect("unload_if_ks_enabled is called in clean state");
                flusher.request_flush(self.context.id(), self.cell.clone(), flush_kind);
            }
        }
        Ok(())
    }

    /// Consumes the `pending_last_processed` captured when the async flush
    /// was requested and commits it to `self.last_processed`. Returns the
    /// value so callers can reuse it without re-reading `self`. Panics if
    /// no pending value is set — call only from paths that match a prior
    /// `pending_last_processed = Some(...)` assignment.
    fn commit_pending_last_processed(&mut self) -> P::Cut {
        let pending = self
            .pending_last_processed
            .take()
            .expect("commit_pending_last_processed called while pending_last_processed is not set");
        if P::SEPARATE_CADENCE {
            let flushed_at = self
                .extra
                .pending_flushed_at()
                .expect("pending_flushed_at is set together with pending_last_processed");
            self.extra.set_pending_flushed_at(None);
            // The byte cadence follows the durable frontier: a cell whose flush
            // just completed is no longer behind.
            self.commit_flushed_cut(pending, flushed_at);
        } else {
            self.last_processed = pending;
        }
        pending
    }

    fn clear_after_flush(&mut self, new_levels: IndexLevels, last_processed: P::Cut, unload: bool) {
        self.levels = new_levels;
        if !unload && self.state == LargeTableEntryState::DirtyUnloaded {
            // Keep dirty entries in memory; just update the on-disk index position.
            // Transitioning to DirtyLoaded would be wrong — self.data only has the dirty
            // overlay, not the full merged index that was written to disk.
            return;
        }
        if self.state.is_loaded() && (!unload || self.context.ks_config.unloading_disabled()) {
            if self.data.has_unprocessed(last_processed) {
                // Some entries remain (newer than last_processed), keep state as DirtyLoaded
                self.state = LargeTableEntryState::DirtyLoaded;
            } else {
                // All entries are processed — if nothing on-disk sits below L0,
                // strip tombstones from `self.data` (in Loaded state `self.data`
                // is authoritative for L0; a tombstone against nothing is dead
                // weight and is canonicalised away to keep the Loaded overlay
                // in clean form).
                //
                // With an L1 below, tombstones in `self.data` shadow L1 entries
                // on reads — dropping them here would let L1 entries resurface
                // (the flusher keeps tombstones in the new L0 blob under the
                // same invariant; see `flusher.rs` "deepest level" comment).
                if self.levels.iter_below_l0().next().is_none() {
                    self.data.make_mut().clean_self();
                }
                self.report_loaded_keys_count();
                self.state = LargeTableEntryState::Loaded;
            }
            return;
        }
        // Unloading enabled: keep only the positions at or above
        // last_processed, per position. The blob just written holds each
        // key's as-of-frontier position (or dropped it on purpose), and a
        // relocation flush re-pointed that position to a copy whose original
        // the run's GC reclaims, so a key overwritten past the frontier must
        // not keep its older position behind the newer one: a checkpoint read
        // would find it instead of the blob's copy.
        self.data.make_mut().retain_unprocessed(last_processed);
        self.report_loaded_keys_count();

        // If all entries were removed, update state to Unloaded
        if self.data.is_empty() {
            self.state = LargeTableEntryState::Unloaded;
            self.context
                .metrics
                .flush_update
                .with_label_values(&["clear"])
                .inc();
        } else {
            // Some entries remain, keep state as DirtyUnloaded
            self.state = LargeTableEntryState::DirtyUnloaded;
            self.context
                .metrics
                .flush_update
                .with_label_values(&["partial"])
                .inc();
        }
    }

    pub fn update_flushed_index(
        &mut self,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    ) {
        match self.state {
            LargeTableEntryState::DirtyUnloaded => {}
            LargeTableEntryState::DirtyLoaded => {}
            LargeTableEntryState::Empty => panic!("update_merged_index in Empty state"),
            LargeTableEntryState::Unloaded => panic!("update_merged_index in Unloaded state"),
            LargeTableEntryState::Loaded => panic!("update_merged_index in Loaded state"),
        }
        let last_processed = self.commit_pending_last_processed();
        self.apply_flush_completion(last_processed, original_index, new_levels);
    }

    /// Starts a relocation flush that runs outside the row lock (see
    /// `LargeTable::sync_flush_for_relocation`): captures the frontier, marks
    /// the flush pending and returns what to flush. A clean cell is flushed
    /// too when `flush_clean` is set (a relocation must rewrite it); an
    /// empty cell has nothing to flush. Returns `None` when there is nothing
    /// to flush, leaving the cell untouched.
    fn start_relocation_flush<L: Loader<Position = P>>(
        &mut self,
        loader: &L,
        flush_clean: bool,
    ) -> Option<FlushKind<P>> {
        assert!(
            self.pending_last_processed.is_none(),
            "relocation flush started while a flush is in progress"
        );
        let last_processed = loader.last_processed();
        // Important: promote pending should be called after last_processed read from loader
        // See also comments in unload_if_ks_enabled.
        self.promote_pending(loader);
        let flush_kind = match self.flush_kind(HashSet::new(), last_processed) {
            Some(kind) => kind,
            None => {
                // A clean cell: an unloaded one has an empty overlay and its
                // L0 on disk, which the flush loads; a loaded one holds its L0
                // in `data`.
                let loaded = match self.state {
                    LargeTableEntryState::Empty => return None,
                    _ if !flush_clean => return None,
                    LargeTableEntryState::Unloaded => false,
                    LargeTableEntryState::Loaded => true,
                    LargeTableEntryState::DirtyUnloaded | LargeTableEntryState::DirtyLoaded => {
                        unreachable!("flush_kind returns a flush for a dirty cell")
                    }
                };
                FlushKind::Flush {
                    dirty: self.data.clone_shared(),
                    current_levels: self.levels.clone(),
                    loaded,
                    relocate_positions: HashSet::new(),
                    cut: P::request_cut(last_processed),
                }
            }
        };
        self.pending_last_processed = Some(last_processed);
        Some(flush_kind)
    }

    /// Applies a relocation flush started by `start_relocation_flush`. The
    /// cell may have been written since, and may still be clean if it was
    /// clean at the start: unlike `update_flushed_index`, any state other
    /// than `Empty` is valid here. Sets `*marker_taken` as soon as it has
    /// taken the cell's pending marker.
    fn complete_relocation_flush(
        &mut self,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
        marker_taken: &mut bool,
    ) {
        assert!(
            !self.is_empty(),
            "relocation flush completed on an empty cell"
        );
        let last_processed = self.commit_pending_last_processed();
        *marker_taken = true;
        self.apply_flush_completion(last_processed, original_index, new_levels);
    }

    /// Clears the marker of a relocation flush started by
    /// `start_relocation_flush` that the cell has not taken back: one that
    /// wrote nothing, or whose flush panicked, or whose completion panicked
    /// before it took the marker. The cell keeps its levels and every write
    /// in its overlay. Runs while unwinding, so it asserts nothing.
    fn abort_relocation_flush(&mut self) {
        let _: Option<P::Cut> = self.pending_last_processed.take();
    }

    /// Applies a flush that ran while the cell was marked with a pending
    /// flush. With no write since the flush started, the overlay is the one
    /// the flush wrote and is cleared as a sync flush would; otherwise the
    /// flushed entries are removed from it and the writes since stay.
    /// `last_processed` is the frontier the flush captured, just taken from
    /// the cell's pending marker.
    fn apply_flush_completion(
        &mut self,
        last_processed: P::Cut,
        original_index: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    ) {
        if self.data.same_shared(&original_index) {
            self.clear_after_flush(new_levels, last_processed, true);
        } else {
            // For unmerge, the captured frontier (not u64::MAX) ensures only
            // entries that were actually committed are removed.
            self.data
                .make_mut()
                .unmerge_flushed(&original_index, last_processed);
            self.report_loaded_keys_count();
            self.levels = new_levels;
            // A swap that left nothing unflushed (e.g. `promote_flat_job`
            // writing back a promoted copy of the flushed overlay) leaves the
            // cell clean, as `clear_after_flush` would.
            self.state = if self.data.is_empty() {
                LargeTableEntryState::Unloaded
            } else {
                LargeTableEntryState::DirtyUnloaded
            };
            self.context
                .metrics
                .flush_update
                .with_label_values(&["unmerge"])
                .inc();
        }
        #[cfg(feature = "experimental-distributed")]
        self.clear_repoint_mark_if_clean();
    }

    /// A completed flush that leaves the cell clean wrote all of it, also a
    /// re-point at or above its cut: flat entries are written whatever the cut.
    #[cfg(feature = "experimental-distributed")]
    fn clear_repoint_mark_if_clean(&mut self) {
        if !self.state.is_dirty() {
            self.extra.set_unflushed_repoint(P::Cut::NONE);
        }
    }

    pub fn is_empty(&self) -> bool {
        matches!(self.state, LargeTableEntryState::Empty)
    }

    #[cfg(test)]
    pub(crate) fn state_is_empty_for_test(&self) -> bool {
        self.state.is_empty()
    }

    /// Clears this entry, setting its state to Empty and dropping all data.
    pub(crate) fn clear(&mut self) {
        self.state = LargeTableEntryState::Empty;
        self.levels = IndexLevels::new();
        self.data = Default::default();
        if let Some(ref mut bloom) = self.bloom_filter {
            bloom.clear();
        }
        // Drop cached values too. A cleared cell has no live entries, but the
        // read path consults the value LRU *before* the `Empty` state check, so
        // a retained entry would serve a stale value for a dropped key.
        let freed = self
            .value_lru
            .as_mut()
            .map(|value_lru| {
                let freed: i64 = value_lru
                    .iter()
                    .map(|(k, (full_key, value))| (k.len() + full_key.len() + value.len()) as i64)
                    .sum();
                value_lru.clear();
                freed
            })
            .unwrap_or(0);
        self.apply_lru_change(None, -freed);
        // A cleared cell is a fresh empty one: no cadence yet, as in `new_empty`.
        self.last_processed = P::Cut::NONE;
        if P::SEPARATE_CADENCE {
            // A range drop is a logged batch, so no re-point is left to write.
            self.extra.set_unflushed_repoint(P::Cut::NONE);
            self.extra.set_flushed_at(0);
            self.extra.set_pending_flushed_at(None);
        }
        self.report_loaded_keys_count();
    }

    /// The flush to request for this entry, if it is dirty. `cut` is the
    /// frontier the caller stored in `pending_last_processed` for this flush
    /// (`sync_flush`: the one it commits afterwards); see [`FlushKind::Flush`].
    pub fn flush_kind(
        &mut self,
        relocate_positions: HashSet<WalPosition>,
        cut: P::Cut,
    ) -> Option<FlushKind<P>> {
        match self.state {
            LargeTableEntryState::Empty => None,
            LargeTableEntryState::Unloaded => None,
            LargeTableEntryState::Loaded => None,
            LargeTableEntryState::DirtyUnloaded => Some(FlushKind::Flush {
                dirty: self.data.clone_shared(),
                current_levels: self.levels.clone(),
                loaded: false,
                relocate_positions,
                cut: P::request_cut(cut),
            }),
            LargeTableEntryState::DirtyLoaded => Some(FlushKind::Flush {
                dirty: self.data.clone_shared(),
                current_levels: self.levels.clone(),
                loaded: true,
                relocate_positions,
                cut: P::request_cut(cut),
            }),
        }
    }

    /// Returns true if the in-memory index is currently loaded (Loaded or DirtyLoaded).
    #[cfg(test)]
    pub fn is_index_loaded(&self) -> bool {
        matches!(
            self.state,
            LargeTableEntryState::Loaded | LargeTableEntryState::DirtyLoaded
        )
    }

    /// Returns the on-disk index blobs for this cell.
    pub fn levels(&self) -> &IndexLevels {
        &self.levels
    }

    /// Test hook: overrides the cell's frontier, e.g. to model a control
    /// region stored with a frontier above a write its levels do not hold.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn set_levels_for_test(&mut self, levels: IndexLevels) {
        assert!(!levels.is_empty(), "test helper needs a non-empty blob");
        self.levels = levels;
        self.state = LargeTableEntryState::Unloaded;
    }

    #[cfg(test)]
    pub(crate) fn set_last_processed_for_test(&mut self, last_processed: P::Cut) {
        self.last_processed = last_processed;
    }

    /// Every blob position the levels reference, shards included.
    fn level_positions(&self) -> LevelPositions {
        self.levels.iter().collect()
    }

    /// The positions in `before` that the current levels no longer
    /// reference: the blobs a completed flush or relocation replaced.
    fn dropped_positions(&self, before: LevelPositions) -> LevelPositions {
        let after = self.level_positions();
        before
            .into_iter()
            .filter(|position| !after.contains(position))
            .collect()
    }

    /// If this entry is in an unloaded state, returns which flavor of
    /// unloaded it is. Returns `None` for loaded / empty states.
    fn as_unloaded_state(&self) -> Option<UnloadedState> {
        match self.state {
            LargeTableEntryState::Empty => None,
            LargeTableEntryState::Unloaded => Some(UnloadedState::Clean),
            LargeTableEntryState::Loaded => None,
            LargeTableEntryState::DirtyUnloaded => Some(UnloadedState::Dirty),
            LargeTableEntryState::DirtyLoaded => None,
        }
    }
}

impl LargeTableEntryState {
    /// Pure state-label transition for the dirty edge. Callers go through
    /// `LargeTableEntry::mark_dirty` (or `apply_replay_buffer` for replay),
    /// which also anchor `last_processed` on the `Empty → DirtyLoaded` edge.
    fn mark_dirty(&mut self) {
        match self {
            LargeTableEntryState::Empty => *self = LargeTableEntryState::DirtyLoaded,
            LargeTableEntryState::Loaded => *self = LargeTableEntryState::DirtyLoaded,
            LargeTableEntryState::DirtyLoaded => {}
            LargeTableEntryState::Unloaded => *self = LargeTableEntryState::DirtyUnloaded,
            LargeTableEntryState::DirtyUnloaded => {}
        }
    }

    /// Empty, Loaded and DirtyLoaded is considered 'loaded' state.
    /// No disk lookup is needed when accessing entry in this state.
    pub fn is_loaded(&self) -> bool {
        match self {
            LargeTableEntryState::Empty => true,
            LargeTableEntryState::Unloaded => false,
            LargeTableEntryState::Loaded => true,
            LargeTableEntryState::DirtyUnloaded => false,
            LargeTableEntryState::DirtyLoaded => true,
        }
    }

    pub fn is_empty(&self) -> bool {
        matches!(self, LargeTableEntryState::Empty)
    }

    /// Returns whether wal needs to be replayed from this entry's
    /// `last_processed` to restore the large-table entry.
    pub fn is_dirty(&self) -> bool {
        match self {
            LargeTableEntryState::Empty => false,
            LargeTableEntryState::Unloaded => false,
            LargeTableEntryState::Loaded => false,
            LargeTableEntryState::DirtyUnloaded => true,
            LargeTableEntryState::DirtyLoaded => true,
        }
    }

    #[allow(dead_code)]
    pub fn name(&self) -> &'static str {
        match self {
            LargeTableEntryState::Empty => "empty",
            LargeTableEntryState::Unloaded => "unloaded",
            LargeTableEntryState::Loaded => "loaded",
            LargeTableEntryState::DirtyUnloaded => "dirty_unloaded",
            LargeTableEntryState::DirtyLoaded => "dirty_loaded",
        }
    }
}

#[derive(Debug)]
pub enum GetResult<P = WalPosition> {
    /// LRU hit: `(full_key, value)`. `full_key` is the original (non-reduced) WAL
    /// key. For non-key-reduction keyspaces, `full_key == index_key`.
    Value(Bytes, Bytes),
    WalPosition(P),
    NotFound,
}

impl<P: Copy> GetResult<P> {
    pub fn is_found(&self) -> bool {
        match self {
            GetResult::<P>::Value(..) => true,
            GetResult::<P>::WalPosition(..) => true,
            GetResult::<P>::NotFound => false,
        }
    }

    #[cfg(test)]
    pub fn unwrap_wal_position(self) -> P
    where
        P: std::fmt::Debug,
    {
        match self {
            GetResult::<P>::WalPosition(p) => p,
            other => panic!("expected WalPosition, got {other:?}"),
        }
    }
}

enum UnloadedState {
    Dirty,
    Clean,
}

impl Default for LargeTableEntryState {
    fn default() -> Self {
        Self::Empty
    }
}

impl<P: IndexPosition> Entries<P> {
    /// Return cell for the given CellId. Create cell if it does not exist for byte-addressed cell spaces.
    /// Returns the cell and whether cell was just crated.
    pub fn entry_mut(
        &mut self,
        cell_id: &CellId,
        context: &KsContext,
    ) -> (&mut LargeTableEntry<P>, bool) {
        match self {
            Entries::Array(num_mutexes, arr) => {
                let CellId::Integer(cell) = cell_id else {
                    panic!("Invalid cell id for array entry list: {cell_id:?}");
                };
                let offset = *cell / *num_mutexes;
                (arr.get_mut(offset).unwrap(), false)
            }
            Entries::Tree(tree) => {
                let CellId::Bytes(cell) = cell_id else {
                    panic!("Invalid cell id for tree entry list: {cell_id:?}");
                };
                match tree.entry(cell.clone()) {
                    Entry::Occupied(o) => (o.into_mut(), false),
                    Entry::Vacant(v) => {
                        let unload_jitter = context
                            .config
                            .gen_dirty_keys_jitter(&mut ThreadRng::default());
                        let new_entry = LargeTableEntry::new_empty(
                            context.clone(),
                            cell_id.clone(),
                            unload_jitter,
                        );
                        (v.insert(new_entry), true)
                    }
                }
            }
        }
    }

    pub fn try_entry_mut(
        &mut self,
        cell_id: &CellId,
        context: &KsContext,
    ) -> Option<&mut LargeTableEntry<P>> {
        match self {
            Entries::Array(_, _) => {
                let (entry, _) = self.entry_mut(cell_id, context);
                Some(entry)
            }
            Entries::Tree(tree) => {
                let CellId::Bytes(cell) = cell_id else {
                    panic!("Invalid cell id for tree entry list: {cell_id:?}");
                };
                tree.get_mut(cell)
            }
        }
    }

    /// Removes an entry from the container.
    /// For Array-based entries, this clears the entry but does not remove it.
    /// For Tree-based entries, this actually removes the entry from the BTreeMap.
    ///
    /// Caller must ensure entry does not have pending async flush, otherwise this function panics.
    pub fn remove_entry(&mut self, cell_id: &CellId, context: &KsContext) {
        match self {
            Entries::Array(_, _) => {
                // For arrays, we can't remove entries, only clear them
                if let Some(entry) = self.try_entry_mut(cell_id, context) {
                    assert!(
                        entry.pending_last_processed.is_none(),
                        "remove_entry on cell while async flush is pending"
                    );
                    entry.clear();
                }
            }
            Entries::Tree(tree) => {
                let CellId::Bytes(cell) = cell_id else {
                    panic!("Invalid cell id for tree entry list: {cell_id:?}");
                };
                if let Some(mut entry) = tree.remove(cell) {
                    assert!(
                        entry.pending_last_processed.is_none(),
                        "remove_entry on cell while async flush is pending"
                    );
                    entry.clear();
                }
            }
        }
    }

    /// Clears every entry: array entries are cleared in place, tree entries
    /// are removed. Caller must ensure no entry has a pending async flush.
    pub fn clear_all(&mut self) {
        for entry in self.iter_mut() {
            assert!(
                entry.pending_last_processed.is_none(),
                "clear_all on cell while async flush is pending"
            );
            entry.clear();
        }
        if let Entries::Tree(tree) = self {
            tree.clear();
        }
    }

    pub fn is_empty(&self) -> bool {
        self.iter().all(LargeTableEntry::is_empty)
    }

    pub fn iter_mut(&mut self) -> Box<dyn Iterator<Item = &mut LargeTableEntry<P>> + '_> {
        match self {
            Entries::Array(_, arr) => {
                let iter = arr.iter_mut();
                Box::new(iter)
            }
            Entries::Tree(tree) => {
                let iter = tree.iter_mut().map(|(_k, v)| v);
                Box::new(iter)
            }
        }
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = &LargeTableEntry<P>> + '_> {
        match self {
            Entries::Array(_, arr) => Box::new(arr.iter()),
            Entries::Tree(tree) => Box::new(tree.values()),
        }
    }
}

#[cfg(not(test))]
#[derive(Default)]
pub(crate) struct LargeTableFailPoints;

#[cfg(test)]
#[derive(Default)]
pub(crate) struct LargeTableFailPoints(pub(crate) parking_lot::RwLock<LargeTableFailPointsInner>);

#[cfg(test)]
#[derive(Default)]
pub(crate) struct LargeTableFailPointsInner {
    pub fp_insert_before_lock: crate::failpoints::FailPoint,
    pub fp_remove_before_lock: crate::failpoints::FailPoint,
    pub fp_lookup_after_lock_drop: crate::failpoints::FailPoint,
    /// Hit by the flusher thread between the flush work and the visible
    /// completion (`update_flushed_index` / `update_relocated_index`).
    pub fp_flush_before_completion: crate::failpoints::FailPoint,
    /// Hit after releasing a row whose pending flush has not completed.
    pub fp_waiting_for_flush: crate::failpoints::FailPoint,
    /// Hit by a pending-promotion thread on wakeup, before it takes any row
    /// lock, so a test can keep a committed batch pending.
    pub fp_promote_dirty_pending: crate::failpoints::FailPoint,
    /// Hit by `promote_flat_job` between compacting a cell outside the row
    /// lock and writing it back.
    pub fp_promote_flat_before_write_back: crate::failpoints::FailPoint,
    /// Hit by the snapshot walk after it releases each row's lock, so a test
    /// can park the walk between two rows.
    pub fp_snapshot_after_row: crate::failpoints::FailPoint,
    /// Hit by `drop_cells_in_range` before it locks any cell, so a test can
    /// park a drop between its DropCells frame and the clear.
    pub fp_drop_cells_before_lock: crate::failpoints::FailPoint,
    /// Hit by a WAL-based relocation run after each stripe has stored its
    /// control region and reclaimed the WAL below its end.
    pub fp_relocation_after_stripe: crate::failpoints::FailPoint,
    /// Hit by an index-based relocation run after it saved its cursor.
    pub fp_index_relocation_after_cursor_save: crate::failpoints::FailPoint,
    /// Hit by a relocation flush between the flush work, which runs outside
    /// the row lock, and its completion.
    pub fp_relocation_flush_before_completion: crate::failpoints::FailPoint,
    /// Hit by a control-region rebuild right after it waited for the
    /// relocation flushes in flight, before its pass 1.
    pub fp_rebuild_after_relocation_wait: crate::failpoints::FailPoint,
    /// Hit by side-WAL reclamation after it copied the live records out of
    /// the files it reclaims, before it stores the control region that
    /// lists them as reclaimed.
    pub fp_side_wal_reclaim_before_store: crate::failpoints::FailPoint,
    /// Hit by a read between the index lookup that returned a WAL position
    /// and the read of the record there.
    pub fp_get_before_value_read: crate::failpoints::FailPoint,
}

#[cfg(not(test))]
impl LargeTableFailPoints {
    pub fn fp_insert_before_lock(&self) {}
    pub fn fp_remove_before_lock(&self) {}

    pub fn fp_lookup_after_lock_drop(&self) {}

    pub fn fp_flush_before_completion(&self) {}
    pub fn fp_waiting_for_flush(&self) {}

    pub fn fp_promote_dirty_pending(&self) {}

    pub fn fp_promote_flat_before_write_back(&self) {}

    pub fn fp_snapshot_after_row(&self) {}

    pub fn fp_drop_cells_before_lock(&self) {}

    pub fn fp_relocation_after_stripe(&self) {}

    pub fn fp_index_relocation_after_cursor_save(&self) {}

    pub fn fp_relocation_flush_before_completion(&self) {}

    pub fn fp_rebuild_after_relocation_wait(&self) {}

    pub fn fp_side_wal_reclaim_before_store(&self) {}

    pub fn fp_get_before_value_read(&self) {}
}

#[cfg(test)]
impl LargeTableFailPoints {
    pub fn fp_insert_before_lock(&self) {
        self.0.read().fp_insert_before_lock.fp();
    }

    pub fn fp_remove_before_lock(&self) {
        self.0.read().fp_remove_before_lock.fp();
    }
    pub fn fp_lookup_after_lock_drop(&self) {
        self.0.read().fp_lookup_after_lock_drop.fp();
    }

    pub fn fp_flush_before_completion(&self) {
        self.0.read().fp_flush_before_completion.fp();
    }

    pub fn fp_waiting_for_flush(&self) {
        self.0.read().fp_waiting_for_flush.fp();
    }

    pub fn fp_promote_dirty_pending(&self) {
        self.0.read().fp_promote_dirty_pending.fp();
    }

    pub fn fp_promote_flat_before_write_back(&self) {
        self.0.read().fp_promote_flat_before_write_back.fp();
    }

    pub fn fp_snapshot_after_row(&self) {
        self.0.read().fp_snapshot_after_row.fp();
    }

    pub fn fp_drop_cells_before_lock(&self) {
        self.0.read().fp_drop_cells_before_lock.fp();
    }

    pub fn fp_relocation_after_stripe(&self) {
        self.0.read().fp_relocation_after_stripe.fp();
    }

    pub fn fp_index_relocation_after_cursor_save(&self) {
        self.0.read().fp_index_relocation_after_cursor_save.fp();
    }

    pub fn fp_relocation_flush_before_completion(&self) {
        self.0.read().fp_relocation_flush_before_completion.fp();
    }

    pub fn fp_rebuild_after_relocation_wait(&self) {
        self.0.read().fp_rebuild_after_relocation_wait.fp();
    }

    pub fn fp_side_wal_reclaim_before_store(&self) {
        self.0.read().fp_side_wal_reclaim_before_store.fp();
    }

    pub fn fp_get_before_value_read(&self) {
        self.0.read().fp_get_before_value_read.fp();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::levels::IndexShard;
    use crate::key_shape::{KeyShapeBuilder, KeySpaceConfig};
    use crate::wal::Wal;
    use crate::wal::layout::WalKind;
    use smallvec::SmallVec;
    use std::io;

    #[test]
    fn test_ks_allocation() {
        let config = Config::small();
        let mut ks = KeyShapeBuilder::new();
        ks.add_key_space("a", 0, 1, KeyType::uniform(1));
        ks.add_key_space("b", 0, 1, KeyType::uniform(1));
        ks.add_key_space("c", 0, 1, KeyType::uniform(1));
        let ks = ks.build();
        let kss = crate::key_shape::KeySpaces::from_key_shape(&ks);
        let a = kss.ks("a");
        let b = kss.ks("b");
        let tmp_dir = tempdir::TempDir::new("test_ks_allocation").unwrap();
        let wal = Wal::open(
            tmp_dir.path(),
            config.wal_layout(WalKind::Replay),
            Metrics::new(),
        )
        .unwrap();
        let l = LargeTable::from_unloaded(
            &ks,
            &LargeTableContainer::new_from_key_shape(&ks, SnapshotEntryData::empty()),
            Arc::new(config),
            IndexFlusher::new_unstarted_for_test(),
            Metrics::new(),
            SharedLastProcessed::default(),
            wal.as_ref(),
        );
        let (mut row, cell) = l.row(l.ks_context(a), &[]);
        assert_eq!(row.entry_mut(&cell).0.context.name(), "a");
        let (mut row, cell) = l.row(l.ks_context(b), &[5, 2, 3, 4]);
        assert_eq!(row.entry_mut(&cell).0.context.name(), "b");
    }

    /// A two-keyspace table of a database with a side WAL, for the replay
    /// filter tests. Neither key space has promoted records until a test
    /// marks it. The WAL only backs the loader argument of `from_unloaded`.
    fn replay_filter_table() -> (tempdir::TempDir, LargeTable, KeySpace, KeySpace) {
        let mut config = Config::small();
        config.wal_generations = 2;
        let mut ks = KeyShapeBuilder::new();
        ks.add_key_space("a", 8, 1, KeyType::uniform(1));
        ks.add_key_space("b", 8, 1, KeyType::uniform(1));
        let ks = ks.build();
        let kss = crate::key_shape::KeySpaces::from_key_shape(&ks);
        let tmp_dir = tempdir::TempDir::new("test_replay_filter").unwrap();
        let wal = Wal::open(
            tmp_dir.path(),
            config.wal_layout(WalKind::Replay),
            Metrics::new(),
        )
        .unwrap();
        let l = LargeTable::from_unloaded(
            &ks,
            &LargeTableContainer::new_from_key_shape(&ks, SnapshotEntryData::empty()),
            Arc::new(config),
            IndexFlusher::new_unstarted_for_test(),
            Metrics::new(),
            SharedLastProcessed::default(),
            wal.as_ref(),
        );
        (tmp_dir, l, kss.ks("a"), kss.ks("b"))
    }

    /// Puts `entry` in the state a control region loads a flushed cell in:
    /// `Unloaded`, one level, `last_processed` at the store's frontier.
    fn load_as_flushed(entry: &mut LargeTableEntry, last_processed: u64) {
        entry.levels = IndexLevels::single(WalPosition::test_value(42));
        entry.state = LargeTableEntryState::Unloaded;
        entry.last_processed = LastProcessed::new(last_processed);
    }

    fn replay_filter_key(n: u64) -> Bytes {
        n.to_be_bytes().to_vec().into()
    }

    /// One replayed write per `(key, offset)`, in WAL order.
    fn replay_records(records: &[(u64, u64)]) -> crate::replay_buffer::CellReplayBuffer {
        use crate::index::index_table::TaggedWalPosition;
        records
            .iter()
            .map(|(key, offset)| {
                (
                    replay_filter_key(*key),
                    TaggedWalPosition::new_modified(WalPosition::test_value(*offset)),
                )
            })
            .collect()
    }

    struct ReplayFilterLoader;

    impl Loader for ReplayFilterLoader {
        type Position = WalPosition;
        type Error = io::Error;

        fn load(
            &self,
            _ks: &KeySpaceDesc,
            _position: WalPosition,
        ) -> Result<IndexTable, Self::Error> {
            unreachable!("replay filter tests never load blobs")
        }

        fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, Self::Error> {
            unreachable!("replay filter tests never read index blobs")
        }

        fn flush_supported(&self) -> bool {
            false
        }

        fn flush(
            &self,
            _ks: KeySpace,
            _data: &IndexTable<Self::Position>,
        ) -> Result<WalPosition, Self::Error> {
            unreachable!("replay filter tests never flush")
        }

        fn last_processed(&self) -> LastProcessed {
            LastProcessed::none()
        }

        fn current(&self) -> LastProcessed {
            LastProcessed::none()
        }

        fn min_position(&self) -> LastProcessed {
            LastProcessed::none()
        }

        fn current_position(&self) -> WalPosition {
            WalPosition::test_value(1)
        }

        fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
            cut.byte_position()
        }
    }

    #[test]
    fn test_apply_replay_buffer_skips_covered_records() {
        // Records below a cell's CR-loaded `last_processed` are already
        // covered by its persisted levels and must not be re-applied — the
        // global replay start is the minimum frontier across cells, so a
        // laggard cell can put another cell's covered records back into the
        // replay range. A replayed tombstone or stale value would shadow a
        // generation-flagged entry the levels hold (side WALs are not
        // replayed, so nothing would re-establish it).
        let (_dir, l, a, b) = replay_filter_table();
        l.ks_context(a).mark_promoted();
        l.ks_context(b).mark_promoted();
        let (key_below, key_above) = (replay_filter_key(1), replay_filter_key(2));

        let (mut row, cell) = l.row(l.ks_context(a), &key_below);
        let entry = row.entry_mut(&cell).0;
        load_as_flushed(entry, 500);
        entry.apply_replay_buffer(
            replay_records(&[(1, 100), (2, 700)]),
            None,
            &ReplayFilterLoader,
        );
        assert_eq!(
            entry.data.get(&key_below),
            None,
            "record below last_processed is covered by levels and must be skipped"
        );
        assert_eq!(
            entry.data.get(&key_above),
            Some(WalPosition::test_value(700)),
            "record at or above last_processed must be applied"
        );
        assert!(entry.state == LargeTableEntryState::DirtyUnloaded);
        assert_eq!(
            entry.last_processed,
            LastProcessed::new(500),
            "a cell with levels keeps the frontier its control region recorded"
        );

        // A fully-covered buffer must be a no-op that leaves the entry clean.
        let (mut row, cell) = l.row(l.ks_context(b), &key_below);
        let entry = row.entry_mut(&cell).0;
        load_as_flushed(entry, 500);
        entry.apply_replay_buffer(replay_records(&[(1, 100)]), None, &ReplayFilterLoader);
        assert!(
            entry.data.is_empty(),
            "fully-covered buffer must be a no-op"
        );
        assert!(
            entry.state == LargeTableEntryState::Unloaded,
            "a fully-covered replay must not dirty the entry"
        );
    }

    #[test]
    fn test_apply_replay_buffer_keeps_records_of_cell_without_levels() {
        // A cell stored without levels has no blob that could cover a
        // record: the `last_processed` loaded for it is the anchor of its
        // unflushed writes, and a record below that anchor is still the only
        // copy of a write. The cell re-anchors on its first replayed record.
        let (_dir, l, a, _b) = replay_filter_table();
        l.ks_context(a).mark_promoted();
        let (key_below, key_above) = (replay_filter_key(1), replay_filter_key(2));

        let (mut row, cell) = l.row(l.ks_context(a), &key_below);
        let entry = row.entry_mut(&cell).0;
        assert!(entry.state.is_empty());
        entry.last_processed = LastProcessed::new(500);
        entry.apply_replay_buffer(
            replay_records(&[(1, 100), (2, 700)]),
            None,
            &ReplayFilterLoader,
        );
        assert_eq!(
            entry.data.get(&key_below),
            Some(WalPosition::test_value(100)),
            "a cell without levels must apply a record below its stored anchor"
        );
        assert_eq!(
            entry.data.get(&key_above),
            Some(WalPosition::test_value(700))
        );
        assert!(entry.state == LargeTableEntryState::DirtyLoaded);
        assert_eq!(entry.last_processed, LastProcessed::new(100));
    }

    #[test]
    fn test_apply_replay_buffer_keeps_covered_records_of_key_space_without_promoted_records() {
        // The levels of a key space that never had a record promoted hold no
        // flagged position, so there is nothing a covered record could
        // shadow: every replayed record is applied, whatever frontier the
        // control region stored, also while another key space of the same
        // database has promoted records.
        let (_dir, l, a, b) = replay_filter_table();
        l.ks_context(a).mark_promoted();
        let (key_below, key_above) = (replay_filter_key(1), replay_filter_key(2));

        let (mut row, cell) = l.row(l.ks_context(b), &key_below);
        let entry = row.entry_mut(&cell).0;
        load_as_flushed(entry, 500);
        entry.apply_replay_buffer(
            replay_records(&[(1, 100), (2, 700)]),
            None,
            &ReplayFilterLoader,
        );
        assert_eq!(
            entry.data.get(&key_below),
            Some(WalPosition::test_value(100)),
            "a key space without promoted records must re-apply a covered record"
        );
        assert_eq!(
            entry.data.get(&key_above),
            Some(WalPosition::test_value(700))
        );
        assert!(entry.state == LargeTableEntryState::DirtyUnloaded);
        assert_eq!(entry.last_processed, LastProcessed::new(500));
    }

    #[test]
    fn test_bloom_size() {
        let f = BloomFilter::with_false_pos(0.01).expected_items(8000);
        println!("hashes: {}, bytes: {}", f.num_hashes(), f.num_bits() / 8);
    }

    #[test]
    fn test_next_in_cell() {
        // Create a test setup with different entry states
        let metrics = Metrics::new();

        // Create key space with unloaded_iterator enabled
        let config = KeySpaceConfig::default().with_unloaded_iterator(true);
        let shape = KeyShape::new_single_config(8, 1, KeyType::uniform(1), config);
        let ks_id = KeySpace::first();

        let ks = shape.ks(ks_id);
        let context = KsContext::new(
            Arc::new(Config::small()),
            ks.clone(),
            metrics.clone(),
            SharedLastProcessed::default(),
        );

        // A cell ID to use in our tests
        let cell_id = CellId::Integer(0);

        // Create mock loader implementation
        struct MockLoader {
            disk_index: IndexTable,
            serialized_data: Bytes,
        }

        impl Loader for MockLoader {
            type Position = WalPosition;
            type Error = io::Error;

            fn load(
                &self,
                _ks: &KeySpaceDesc,
                _position: WalPosition,
            ) -> Result<IndexTable, Self::Error> {
                Ok(self.disk_index.clone())
            }

            fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, Self::Error> {
                Ok(WalRandomRead::Mapped(self.serialized_data.clone()))
            }

            fn flush_supported(&self) -> bool {
                true
            }

            fn flush(
                &self,
                _ks: KeySpace,
                _data: &IndexTable<Self::Position>,
            ) -> Result<WalPosition, Self::Error> {
                Ok(WalPosition::test_value(100))
            }

            fn last_processed(&self) -> LastProcessed {
                // Return a test value for mock
                LastProcessed::none()
            }

            fn current(&self) -> LastProcessed {
                // Return a test value for mock
                LastProcessed::new(1000)
            }

            fn min_position(&self) -> LastProcessed {
                LastProcessed::none()
            }

            fn current_position(&self) -> WalPosition {
                WalPosition::test_value(1000)
            }

            fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
                cut.byte_position()
            }
        }

        // Create test data for our disk index
        let mut disk_index = IndexTable::default();
        for i in 1..6u64 {
            let key = (i * 10).to_be_bytes().to_vec();
            disk_index.insert(Bytes::from(key), WalPosition::test_value(i));
        }
        // We now have keys [10, 20, 30, 40, 50] in the on-disk index

        // Serialize the disk index for our mock reader
        let format = ks.index_format();
        let serialized_data = format.clean_serialize_index(&mut disk_index, ks);

        let loader = MockLoader {
            disk_index: disk_index.clone(),
            serialized_data,
        };

        // TEST CASE 1: Empty state
        {
            // Create a row with an Empty entry
            let mut row = Row {
                context: context.clone(),
                entries: Entries::Array(
                    1,
                    Box::new([LargeTableEntry::new_empty(
                        context.clone(),
                        cell_id.clone(),
                        0,
                    )]),
                ),
            };

            // Test next_in_cell with empty state
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                None,
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_none(), "Empty state should return None");
        }

        // TEST CASE 2: Loaded state
        {
            // Create a row with a Loaded entry
            let mut entry = LargeTableEntry::new_empty(context.clone(), cell_id.clone(), 0);
            entry.data = ArcCow::new_owned(disk_index.clone());
            entry.levels = IndexLevels::single(WalPosition::test_value(42));
            entry.state = LargeTableEntryState::Loaded;

            let mut row = Row {
                context: context.clone(),
                entries: Entries::Array(1, Box::new([entry])),
            };

            // Test forward iteration with loaded state
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                None,
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_some(), "Loaded state should return first entry");
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 10_u64.to_be_bytes());
            assert_eq!(pos, WalPosition::test_value(1));

            // Test forward iteration from a key
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                Some(Bytes::from(20_u64.to_be_bytes().to_vec())),
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_some());
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 30_u64.to_be_bytes());
            assert_eq!(pos, WalPosition::test_value(3));

            // Test backward iteration
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                None,
                true,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_some());
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 50_u64.to_be_bytes());
            assert_eq!(pos, WalPosition::test_value(5));
        }

        // TEST CASE 3: Unloaded state
        {
            // Create a row with an Unloaded entry
            let entry = LargeTableEntry::new_unloaded(
                context.clone(),
                cell_id.clone(),
                IndexLevels::single(WalPosition::test_value(42)),
                0,
                None,
            );

            let mut row = Row {
                context: context.clone(),
                entries: Entries::Array(1, Box::new([entry])),
            };

            // Test forward iteration with unloaded state
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                None,
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(
                result.is_some(),
                "Unloaded state should return first entry from disk"
            );
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 10_u64.to_be_bytes());
            assert_eq!(pos, WalPosition::test_value(1));

            // Test forward iteration from a key
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                Some(Bytes::from(20_u64.to_be_bytes().to_vec())),
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_some());
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 30_u64.to_be_bytes());
            assert_eq!(pos, WalPosition::test_value(3));
        }

        // TEST CASE 4: DirtyLoaded state
        {
            // Create a row with a DirtyLoaded entry
            let mut entry = LargeTableEntry::new_empty(context.clone(), cell_id.clone(), 0);
            entry.data = ArcCow::new_owned(disk_index.clone());

            // Add a new key and mark one as deleted
            entry.data.make_mut().insert(
                Bytes::from(15_u64.to_be_bytes().to_vec()),
                WalPosition::test_value(15),
            );
            entry.data.make_mut().remove(
                Bytes::from(40_u64.to_be_bytes().to_vec()),
                WalPosition::test_value(18),
            ); // Deleted key

            entry.levels = IndexLevels::single(WalPosition::test_value(42));
            entry.state = LargeTableEntryState::DirtyLoaded;

            let mut row = Row {
                context: context.clone(),
                entries: Entries::Array(1, Box::new([entry])),
            };

            // Test iteration with deleted key
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                Some(Bytes::from(30_u64.to_be_bytes().to_vec())),
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_some());
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 50_u64.to_be_bytes()); // Should skip over the deleted 40
            assert_eq!(pos, WalPosition::test_value(5));

            // Test finding the new key
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                Some(Bytes::from(10_u64.to_be_bytes().to_vec())),
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_some());
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 15_u64.to_be_bytes()); // Should find our new key
            assert_eq!(pos, WalPosition::test_value(15));
        }

        // TEST CASE 5: DirtyUnloaded state
        {
            // Create a row with a DirtyUnloaded entry
            let mut entry = LargeTableEntry::new_unloaded(
                context.clone(),
                cell_id.clone(),
                IndexLevels::single(WalPosition::test_value(42)),
                0,
                None,
            );

            // Add a new key (in-memory but marked dirty)
            entry.data.make_mut().insert(
                Bytes::from(15_u64.to_be_bytes().to_vec()),
                WalPosition::test_value(15),
            );
            // Add a deleted key (in-memory but marked as deleted)
            entry.data.make_mut().remove(
                Bytes::from(40_u64.to_be_bytes().to_vec()),
                WalPosition::test_value(16),
            );

            entry.state = LargeTableEntryState::DirtyUnloaded;

            let mut row = Row {
                context: context.clone(),
                entries: Entries::Array(1, Box::new([entry])),
            };

            // Test finding the in-memory added key
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                Some(Bytes::from(10_u64.to_be_bytes().to_vec())),
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_some());
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 15_u64.to_be_bytes());
            assert_eq!(pos, WalPosition::test_value(15));

            // Test skipping the in-memory deleted key and finding the next on-disk key
            let result = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                Some(Bytes::from(30_u64.to_be_bytes().to_vec())),
                false,
                &mut IndexIterCaches::new(),
            )
            .unwrap();
            assert!(result.is_some());
            let (key, get_result) = result.unwrap();
            let pos = get_result.unwrap_wal_position();
            assert_eq!(key.as_ref(), 50_u64.to_be_bytes()); // Should skip over the deleted 40
            assert_eq!(pos, WalPosition::test_value(5));
        }
    }

    #[test]
    fn test_disk_levels_to_walk_for_key_sharded() {
        let metrics = Metrics::new();
        let config = KeySpaceConfig::default().with_unloaded_iterator(true);
        let shape = KeyShape::new_single_config(8, 1, KeyType::uniform(1), config);
        let ks_id = KeySpace::first();
        let ks = shape.ks(ks_id);
        let context = KsContext::new(
            Arc::new(Config::small()),
            ks.clone(),
            metrics.clone(),
            SharedLastProcessed::default(),
        );
        let cell_id = CellId::Integer(0);

        // Three-shard btree. Ranges are tight `[min, max]` content extents:
        // A: [b"a", b"l"], B: [b"m", b"t"], C: [b"u", b"z"].
        let mut shards = BTreeMap::new();
        shards.insert(
            b"a".to_vec(),
            IndexShard::new(WalPosition::test_value(11), b"l".to_vec()),
        );
        shards.insert(
            b"m".to_vec(),
            IndexShard::new(WalPosition::test_value(22), b"t".to_vec()),
        );
        shards.insert(
            b"u".to_vec(),
            IndexShard::new(WalPosition::test_value(33), b"z".to_vec()),
        );

        // Unloaded + sharded (no L0): just `shard_for(key).position`.
        let entry: LargeTableEntry = LargeTableEntry::new_unloaded(
            context.clone(),
            cell_id.clone(),
            IndexLevels::sharded(shards.clone()),
            0,
            None,
        );
        // Keys inside each shard's content range:
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"a").as_slice(),
            &[WalPosition::test_value(11)],
        );
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"p").as_slice(),
            &[WalPosition::test_value(22)],
        );
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"u").as_slice(),
            &[WalPosition::test_value(33)],
        );
        // Keys outside every shard's content range: no on-disk read needed.
        assert!(entry.disk_levels_to_walk_for_key(b"").is_empty()); // below A.min
        assert!(entry.disk_levels_to_walk_for_key(b"~").is_empty()); // above C.max

        // Unloaded + sharded with L0: L0 first, then the covering shard.
        let entry: LargeTableEntry = LargeTableEntry::new_unloaded(
            context.clone(),
            cell_id.clone(),
            IndexLevels::sharded_with_l0(WalPosition::test_value(7), shards.clone()),
            0,
            None,
        );
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"a").as_slice(),
            &[WalPosition::test_value(7), WalPosition::test_value(11)],
        );
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"z").as_slice(),
            &[WalPosition::test_value(7), WalPosition::test_value(33)],
        );
        // Out-of-range key still consults L0 (the dirty overlay might hold it).
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"~").as_slice(),
            &[WalPosition::test_value(7)],
        );

        // Loaded + sharded with L0: L0 is already folded into `self.data`, so
        // the disk walk drops it and only the covering shard remains.
        let mut entry: LargeTableEntry =
            LargeTableEntry::new_empty(context.clone(), cell_id.clone(), 0);
        entry.levels = IndexLevels::sharded_with_l0(WalPosition::test_value(7), shards.clone());
        entry.state = LargeTableEntryState::Loaded;
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"a").as_slice(),
            &[WalPosition::test_value(11)],
        );
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"q").as_slice(),
            &[WalPosition::test_value(22)],
        );

        // Unsharded: identical to `disk_levels_to_walk` regardless of `key`.
        let mut entry: LargeTableEntry =
            LargeTableEntry::new_empty(context.clone(), cell_id.clone(), 0);
        entry.levels = IndexLevels::promoted(WalPosition::test_value(99));
        entry.state = LargeTableEntryState::Loaded;
        assert_eq!(
            entry.disk_levels_to_walk_for_key(b"anything"),
            entry.disk_levels_to_walk(),
        );
    }

    /// Counts `load` and `index_reader` calls per position so tests can
    /// assert the iterator opens shard readers on demand instead of all
    /// at once.
    struct CountingByPosLoader {
        blobs: HashMap<u64, (IndexTable, Bytes)>,
        opens_by_pos: parking_lot::Mutex<HashMap<u64, usize>>,
    }

    impl CountingByPosLoader {
        fn new(blobs: HashMap<u64, (IndexTable, Bytes)>) -> Self {
            Self {
                blobs,
                opens_by_pos: parking_lot::Mutex::new(HashMap::new()),
            }
        }

        fn opens_for(&self, pos: WalPosition) -> usize {
            *self.opens_by_pos.lock().get(&pos.offset()).unwrap_or(&0)
        }

        fn total_opens(&self) -> usize {
            self.opens_by_pos.lock().values().sum()
        }
    }

    impl Loader for CountingByPosLoader {
        type Position = WalPosition;
        type Error = io::Error;
        fn load(&self, _ks: &KeySpaceDesc, position: WalPosition) -> Result<IndexTable, io::Error> {
            Ok(self.blobs.get(&position.offset()).unwrap().0.clone())
        }
        fn index_reader(&self, position: WalPosition) -> Result<WalRandomRead, io::Error> {
            *self
                .opens_by_pos
                .lock()
                .entry(position.offset())
                .or_insert(0) += 1;
            Ok(WalRandomRead::Mapped(
                self.blobs.get(&position.offset()).unwrap().1.clone(),
            ))
        }
        fn flush_supported(&self) -> bool {
            true
        }
        fn flush(
            &self,
            _ks: KeySpace,
            _data: &IndexTable<Self::Position>,
        ) -> Result<WalPosition, io::Error> {
            unreachable!("sharded iteration test never flushes")
        }
        fn last_processed(&self) -> LastProcessed {
            LastProcessed::none()
        }
        fn current(&self) -> LastProcessed {
            LastProcessed::new(1000)
        }
        fn min_position(&self) -> LastProcessed {
            LastProcessed::none()
        }
        fn current_position(&self) -> WalPosition {
            WalPosition::test_value(1000)
        }
        fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
            cut.byte_position()
        }
    }

    /// Builds a two-shard cell. Shard A: keys 10, 20. Shard B: keys 30, 40, 50.
    /// Returns the loader, the row holding the entry, and the WAL positions of
    /// each shard so callers can assert per-shard open counts.
    fn make_two_shard_cell(
        context: KsContext,
        ks: &KeySpaceDesc,
        cell_id: CellId,
    ) -> (CountingByPosLoader, Row, WalPosition, WalPosition) {
        let mut shard_a_table = IndexTable::default();
        shard_a_table.insert(
            Bytes::from(10_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(101),
        );
        shard_a_table.insert(
            Bytes::from(20_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(102),
        );
        let mut shard_b_table = IndexTable::default();
        shard_b_table.insert(
            Bytes::from(30_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(103),
        );
        shard_b_table.insert(
            Bytes::from(40_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(104),
        );
        shard_b_table.insert(
            Bytes::from(50_u64.to_be_bytes().to_vec()),
            WalPosition::test_value(105),
        );

        let format = ks.index_format();
        let serialized_a = format.clean_serialize_index(&mut shard_a_table.clone(), ks);
        let serialized_b = format.clean_serialize_index(&mut shard_b_table.clone(), ks);

        let pos_a = WalPosition::test_value(201);
        let pos_b = WalPosition::test_value(202);

        let mut blobs = HashMap::new();
        blobs.insert(pos_a.offset(), (shard_a_table, serialized_a));
        blobs.insert(pos_b.offset(), (shard_b_table, serialized_b));
        let loader = CountingByPosLoader::new(blobs);

        // Shard A: [10, 20] at pos_a. Shard B: [30, 50] at pos_b.
        // Btree keys are real content mins (8-byte BE), values carry max_key.
        let mut shards = BTreeMap::new();
        shards.insert(
            10_u64.to_be_bytes().to_vec(),
            IndexShard::new(pos_a, 20_u64.to_be_bytes().to_vec()),
        );
        shards.insert(
            30_u64.to_be_bytes().to_vec(),
            IndexShard::new(pos_b, 50_u64.to_be_bytes().to_vec()),
        );

        let entry = LargeTableEntry::new_unloaded(
            context.clone(),
            cell_id.clone(),
            IndexLevels::sharded(shards),
            0,
            None,
        );
        let row = Row {
            context,
            entries: Entries::Array(1, Box::new([entry])),
        };
        (loader, row, pos_a, pos_b)
    }

    #[test]
    fn test_next_in_cell_sharded() {
        // Two-shard cell, forward iteration. The min/max metadata on each
        // shard lets `shard_for_iter_forward` pick the right shard in one
        // btree probe per step — no boundary retries.
        let metrics = Metrics::new();
        let config = KeySpaceConfig::default().with_unloaded_iterator(true);
        let shape = KeyShape::new_single_config(8, 1, KeyType::uniform(1), config);
        let ks_id = KeySpace::first();
        let ks = shape.ks(ks_id);
        let context = KsContext::new(
            Arc::new(Config::small()),
            ks.clone(),
            metrics.clone(),
            SharedLastProcessed::default(),
        );
        let cell_id = CellId::Integer(0);

        let (loader, mut row, pos_a, pos_b) = make_two_shard_cell(context, ks, cell_id.clone());

        let expected: Vec<(u64, WalPosition)> = vec![
            (10, WalPosition::test_value(101)),
            (20, WalPosition::test_value(102)),
            (30, WalPosition::test_value(103)),
            (40, WalPosition::test_value(104)),
            (50, WalPosition::test_value(105)),
        ];
        let mut yielded: Vec<(u64, WalPosition)> = Vec::new();
        let mut prev: Option<Bytes> = None;
        let mut caches = IndexIterCaches::new();
        loop {
            let next = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                prev.clone(),
                false,
                &mut caches,
            )
            .unwrap();
            let Some((key, get_result)) = next else {
                break;
            };
            let mut buf = [0u8; 8];
            buf.copy_from_slice(key.as_ref());
            yielded.push((u64::from_be_bytes(buf), get_result.unwrap_wal_position()));
            prev = Some(key);
        }
        assert_eq!(
            yielded, expected,
            "sharded iteration must merge in key order"
        );

        // Open accounting: one shard open per emitted key. The terminating
        // call (prev = 50 = max of B) returns no plan at all because
        // `shard_for_iter_forward` reports no shard past prev_key, so
        // prepare_walk short-circuits before opening any reader.
        // A handles emits 10, 20 → 2 opens. B handles 30, 40, 50 → 3 opens.
        assert_eq!(loader.opens_for(pos_a), 2);
        assert_eq!(loader.opens_for(pos_b), 3);
        assert_eq!(loader.total_opens(), 5);
    }

    #[test]
    fn test_next_in_cell_sharded_reverse() {
        // Same cell, reverse iteration. `shard_for_iter_reverse` picks B
        // first and switches to A exactly when prev_key drops to B.min.
        let metrics = Metrics::new();
        let config = KeySpaceConfig::default().with_unloaded_iterator(true);
        let shape = KeyShape::new_single_config(8, 1, KeyType::uniform(1), config);
        let ks_id = KeySpace::first();
        let ks = shape.ks(ks_id);
        let context = KsContext::new(
            Arc::new(Config::small()),
            ks.clone(),
            metrics.clone(),
            SharedLastProcessed::default(),
        );
        let cell_id = CellId::Integer(0);

        let (loader, mut row, pos_a, pos_b) = make_two_shard_cell(context, ks, cell_id.clone());

        let expected_keys: Vec<u64> = vec![50, 40, 30, 20, 10];
        let mut yielded: Vec<u64> = Vec::new();
        let mut prev: Option<Bytes> = None;
        let mut caches = IndexIterCaches::new();
        loop {
            let next = LargeTable::next_in_cell(
                &loader,
                &mut row,
                &cell_id,
                prev.clone(),
                true,
                &mut caches,
            )
            .unwrap();
            let Some((key, _)) = next else {
                break;
            };
            let mut buf = [0u8; 8];
            buf.copy_from_slice(key.as_ref());
            yielded.push(u64::from_be_bytes(buf));
            prev = Some(key);
        }
        assert_eq!(yielded, expected_keys);
        // Mirror of the forward case: B handles 50, 40, 30 → 3 opens, A
        // handles 20, 10 → 2 opens. The final call (prev = 10 = A.min)
        // short-circuits before any open.
        assert_eq!(loader.opens_for(pos_b), 3);
        assert_eq!(loader.opens_for(pos_a), 2);
        assert_eq!(loader.total_opens(), 5);
    }

    #[test]
    fn test_next_cell_prefixed_uniform() {
        // This test verifies that next_cell correctly handles PrefixedUniform key types
        // where cells are distributed across mutexes by hashing.
        // The fix ensures cells are returned in sorted order regardless of mutex distribution.

        let config = Arc::new(Config::small());
        let mut ks_builder = KeyShapeBuilder::new();

        // Create a PrefixedUniform keyspace with 3-byte prefix and 1024 mutexes
        ks_builder.add_key_space(
            "test",
            36,   // key_size in bytes
            1024, // mutexes (must be power of 2)
            KeyType::prefix_uniform(3, 0),
        );
        let shape = ks_builder.build();
        let ks_id = crate::key_shape::KeySpaces::from_key_shape(&shape).ks("test");
        let tmp_dir = tempdir::TempDir::new("test_next_cell_prefixed").unwrap();
        let wal = Wal::open(
            tmp_dir.path(),
            config.wal_layout(WalKind::Replay),
            Metrics::new(),
        )
        .unwrap();

        let table = LargeTable::from_unloaded(
            &shape,
            &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
            config.clone(),
            IndexFlusher::new_unstarted_for_test(),
            Metrics::new(),
            SharedLastProcessed::default(),
            wal.as_ref(),
        );

        let context = table.ks_context(ks_id);

        // Insert test cells with prefixes that will hash to different mutexes
        // Using prefixes: [0,0,1], [0,0,2], [0,0,5], [0,0,10], [0,0,255]
        let test_cells = vec![
            vec![0u8, 0, 1],
            vec![0, 0, 2],
            vec![0, 0, 5],
            vec![0, 0, 10],
            vec![0, 0, 255],
        ];

        // Insert a key into each cell to make them non-empty
        for cell_bytes in &test_cells {
            let (mut row, cell) = table.row(context, cell_bytes);
            let (entry, _) = row.entry_mut(&cell);

            // Create a key for this cell (prefix + random bytes)
            let mut key = cell_bytes.clone();
            key.extend_from_slice(&[0u8; 33]); // Pad to 36 bytes total

            entry
                .data
                .make_mut()
                .insert(Bytes::from(key), WalPosition::test_value(1));

            // Manually update cell_index since we're bypassing LargeTable::insert
            if let CellId::Bytes(bytes) = &cell {
                let ks_table = table.ks_table(&context.ks_config);
                ks_table.cell_index.write().insert(bytes.clone());
            }
        }

        // Test forward iteration: should visit cells in sorted order
        let mut current_cell = CellId::Bytes(SmallVec::from_slice(&[0u8, 0, 0]));
        let mut visited_cells = Vec::new();

        for _ in 0..10 {
            // Safety limit
            match table.next_cell(context, &current_cell, false) {
                Some(next_cell) => {
                    let bytes = next_cell.assume_bytes_id();
                    visited_cells.push(bytes.to_vec());
                    current_cell = next_cell;
                }
                None => break,
            }
        }

        // Verify forward iteration found all cells in sorted order
        assert_eq!(visited_cells.len(), 5, "Should find all 5 test cells");
        assert_eq!(visited_cells[0], vec![0u8, 0, 1]);
        assert_eq!(visited_cells[1], vec![0, 0, 2]);
        assert_eq!(visited_cells[2], vec![0, 0, 5]);
        assert_eq!(visited_cells[3], vec![0, 0, 10]);
        assert_eq!(visited_cells[4], vec![0, 0, 255]);

        // Test reverse iteration: should visit cells in reverse sorted order
        let mut current_cell = CellId::Bytes(SmallVec::from_slice(&[255u8, 255, 255]));
        let mut visited_cells_reverse = Vec::new();

        for _ in 0..10 {
            // Safety limit
            match table.next_cell(context, &current_cell, true) {
                Some(next_cell) => {
                    let bytes = next_cell.assume_bytes_id();
                    visited_cells_reverse.push(bytes.to_vec());
                    current_cell = next_cell;
                }
                None => break,
            }
        }

        // Verify reverse iteration found all cells in reverse sorted order
        assert_eq!(
            visited_cells_reverse.len(),
            5,
            "Should find all 5 test cells in reverse"
        );
        assert_eq!(visited_cells_reverse[0], vec![0u8, 0, 255]);
        assert_eq!(visited_cells_reverse[1], vec![0, 0, 10]);
        assert_eq!(visited_cells_reverse[2], vec![0, 0, 5]);
        assert_eq!(visited_cells_reverse[3], vec![0, 0, 2]);
        assert_eq!(visited_cells_reverse[4], vec![0, 0, 1]);

        // Verify reverse is the exact reverse of forward
        let forward_reversed: Vec<_> = visited_cells.into_iter().rev().collect();
        assert_eq!(
            forward_reversed, visited_cells_reverse,
            "Reverse iteration should be exact reverse of forward"
        );

        // Test iteration from a specific cell (not the start/end)
        let start_cell = CellId::Bytes(SmallVec::from_slice(&[0u8, 0, 2]));
        let next = table
            .next_cell(context, &start_cell, false)
            .expect("Should find next cell after [0,0,2]");
        assert_eq!(
            next.assume_bytes_id().as_slice(),
            &[0u8, 0, 5],
            "Next cell after [0,0,2] should be [0,0,5]"
        );

        let prev = table
            .next_cell(context, &start_cell, true)
            .expect("Should find previous cell before [0,0,2]");
        assert_eq!(
            prev.assume_bytes_id().as_slice(),
            &[0u8, 0, 1],
            "Previous cell before [0,0,2] should be [0,0,1]"
        );
    }

    #[test]
    fn test_report_entries_state() {
        let config = Arc::new(Config::small());
        let metrics = Arc::new(Metrics::new());
        let mut ks_builder = KeyShapeBuilder::new();
        // Single-cell KS: 1-byte key, 1 mutex
        ks_builder.add_key_space("test", 1, 1, KeyType::uniform(1));
        let shape = ks_builder.build();
        let ks_id = crate::key_shape::KeySpaces::from_key_shape(&shape).ks("test");
        let tmp_dir = tempdir::TempDir::new("test_report_entries_state").unwrap();
        let wal = Wal::open(
            tmp_dir.path(),
            config.wal_layout(WalKind::Replay),
            Metrics::new(),
        )
        .unwrap();
        let table = LargeTable::from_unloaded(
            &shape,
            &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
            config.clone(),
            IndexFlusher::new_unstarted_for_test(),
            Arc::clone(&metrics),
            SharedLastProcessed::default(),
            wal.as_ref(),
        );

        let entry_state = |state: &str| {
            metrics
                .entry_state
                .with_label_values(&["test", state])
                .get()
        };

        // Before any report: all label combinations are absent (metrics return 0 by default)
        table.report_entries_state();
        assert_eq!(entry_state("empty"), 1, "one cell should be in empty state");
        assert_eq!(
            metrics.entry_state.label_count(),
            1,
            "only one label after first report"
        );

        // Manually set the single entry to DirtyLoaded to simulate a write
        let context = table.ks_context(ks_id);
        let (mut row, cell) = table.row(context, &[0u8]);
        let (entry, _) = row.entry_mut(&cell);
        entry
            .data
            .make_mut()
            .insert(Bytes::from(vec![0u8]), WalPosition::test_value(1));
        entry.levels = IndexLevels::single(WalPosition::test_value(1));
        entry.state = LargeTableEntryState::DirtyLoaded;
        drop(row);

        table.report_entries_state();
        assert_eq!(entry_state("empty"), 0, "empty should be 0 after insert");
        assert_eq!(
            entry_state("dirty_loaded"),
            1,
            "one cell should be dirty_loaded"
        );
        assert_eq!(
            metrics.entry_state.label_count(),
            2,
            "empty + dirty_loaded after second report"
        );
    }

    #[test]
    fn test_get_index_for_cell_view_covers_every_shard() {
        // The relocation as-of view of an unloaded sharded cell must carry
        // the keys of every shard, with the L0 blob winning on overlap.
        let key = |k: u64| Bytes::from(k.to_be_bytes().to_vec());
        let shard_a_pos = WalPosition::new(100, 64);
        let shard_b_pos = WalPosition::new(200, 64);
        let l0_pos = WalPosition::new(300, 64);
        let mut shards = BTreeMap::new();
        shards.insert(
            1u64.to_be_bytes().to_vec(),
            IndexShard::new(shard_a_pos, 3u64.to_be_bytes().to_vec()),
        );
        shards.insert(
            10u64.to_be_bytes().to_vec(),
            IndexShard::new(shard_b_pos, 12u64.to_be_bytes().to_vec()),
        );

        let config = Config::small();
        let mut ks = KeyShapeBuilder::new();
        ks.add_key_space("a", 8, 1, KeyType::uniform(1));
        let ks = ks.build();
        let a = crate::key_shape::KeySpaces::from_key_shape(&ks).ks("a");
        let tmp_dir = tempdir::TempDir::new("test_get_index_for_cell_sharded").unwrap();
        let wal = Wal::open(
            tmp_dir.path(),
            config.wal_layout(WalKind::Replay),
            Metrics::new(),
        )
        .unwrap();
        let table = LargeTable::from_unloaded(
            &ks,
            &LargeTableContainer::new_from_key_shape(&ks, SnapshotEntryData::empty()),
            Arc::new(config),
            IndexFlusher::new_unstarted_for_test(),
            Metrics::new(),
            SharedLastProcessed::default(),
            wal.as_ref(),
        );
        let context = table.ks_context(a);
        let cell = {
            let (mut row, cell) = table.row(context, &key(1));
            let (entry, _) = row.entry_mut(&cell);
            entry.levels = IndexLevels::sharded_with_l0(l0_pos, shards);
            entry.state = LargeTableEntryState::Unloaded;
            cell
        };

        // The view decodes shards from their serialized form, as from disk,
        // and loads L0 as a table; the loader serves both.
        let blob = |entries: &[(u64, u64)]| {
            let mut table = IndexTable::default();
            for (k, pos) in entries {
                table.insert(key(*k), WalPosition::test_value(*pos));
            }
            let serialized = context
                .ks_config
                .index_format()
                .clean_serialize_index(&mut table, &context.ks_config);
            (table, serialized)
        };
        let mut blobs = HashMap::new();
        blobs.insert(shard_a_pos.offset(), blob(&[(1, 1), (2, 2), (3, 3)]));
        blobs.insert(shard_b_pos.offset(), blob(&[(10, 10), (11, 11), (12, 12)]));
        blobs.insert(l0_pos.offset(), blob(&[(2, 500), (20, 501)]));
        let loader = CountingByPosLoader::new(blobs);

        let mut index = table
            .get_index_for_cell(context, &cell, &loader, LastProcessed::new(u64::MAX / 2))
            .unwrap()
            .expect("cell exists");
        // Shards are opened as readers, L0 is loaded as a table.
        assert_eq!(loader.opens_for(shard_a_pos), 1);
        assert_eq!(loader.opens_for(shard_b_pos), 1);
        assert_eq!(loader.opens_for(l0_pos), 0);
        let mut entries: Vec<(u64, u64)> = index
            .iter(context)
            .map(|(k, pos)| {
                let bytes: [u8; 8] = k.as_ref().try_into().unwrap();
                (u64::from_be_bytes(bytes), pos.offset())
            })
            .collect();
        // Levels are yielded in turn, not merged in key order.
        entries.sort();
        assert_eq!(
            entries,
            vec![
                (1, 1),
                (2, 500),
                (3, 3),
                (10, 10),
                (11, 11),
                (12, 12),
                (20, 501)
            ]
        );
    }
}

#[cfg(test)]
mod cadence_tests;

#[cfg(test)]
mod memory_stats_tests;

#[cfg(test)]
mod flush_cut_tests;

#[cfg(test)]
mod entry_extra_tests;

#[cfg(all(test, feature = "experimental-distributed"))]
mod cell_update_tests;

#[cfg(all(test, feature = "experimental-distributed"))]
mod flush_stamp_tests;
