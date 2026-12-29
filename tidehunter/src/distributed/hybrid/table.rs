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
    AllocationView, CutFront, CutSources, HybridLoader, KsContextVec, next_stored_target,
};
use super::location::LocationTable;
use super::position::VersionPosition;
use super::region::{HybridRegionStore, OlderStream, StreamFront};
use super::snapshot::{self, StoredSnapshot};
use crate::background_health::{BackgroundHealth, BackgroundThread};
use crate::db::DbError;
use crate::distributed::remote_db::StreamControls;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::{BatchVersion, RecordKind};
use crate::key_shape::{KeyShape, KeySpace, KeySpaceDesc};
use crate::large_table::{LargeTable, Loader};
use crate::metrics::Metrics;
use minibytes::Bytes;
use parking_lot::Mutex;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use tidehunter_sync_core::pending::{DirtyFlag, DirtyQueue};

#[cfg_attr(test, path = "table/tests/hooks.rs")]
mod hooks;
mod lookup;
mod open;
mod publish;
mod relocation;
mod workers;
pub(crate) use relocation::{RelocationApply, RelocationTargets};

use hooks::Hooks;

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
    ///
    /// The value is set from a pass's drain of the owner queues until its
    /// region is stored, and stays set if it does not get there: the queues no
    /// longer hold what lies below that cut. A later store under a lower cut (a
    /// held checkpoint) would start replay above batches its region does not
    /// cover, so none may run; the reopen replays from the stored region.
    pass: Mutex<bool>,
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
    pub(super) hooks: Hooks,
}

impl HybridTable {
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
            promotion_cut,
            older,
            durable_ends,
            durable,
        )
    }
}

impl TableInner {
    /// Attaches the coordinator's owner drain lanes; once per open, before the
    /// database is handed to a caller, so the first snapshot can drain.
    pub(crate) fn attach_stream_controls(&self, streams: StreamControls) {
        // A second attach is a programming error, not a state to merge.
        // The `set` must run in release builds too, so it is not inside the assert.
        let attached = self.streams.set(streams).is_ok();
        debug_assert!(attached, "owner lanes attached twice");
    }

    /// The single-flight lock of the snapshot pass; its value is set while the
    /// owner queues are drained to a cut no stored region names.
    pub(crate) fn pass_lock(&self) -> &Mutex<bool> {
        &self.pass
    }

    /// Stops the database after a store failed between its drain and its
    /// region, as native stops on a failed store.
    pub(crate) fn fail_drained_store(&self, error: &LocalDbError) {
        let error = DbError::Io(std::io::Error::other(error.message().to_owned()));
        self.health.record_error(BackgroundThread::Snapshot, &error);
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

    /// The monotone value-byte counter, native's `wal_writer.position()` in the
    /// byte cadence (A26/A27).
    pub(crate) fn value_bytes(&self) -> u64 {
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

    pub(crate) fn ks_desc(&self, ks: KeySpace) -> &KeySpaceDesc {
        &self.contexts.ks_context(ks).ks_config
    }

    /// Whether [`HybridTable::start_flat_promotion`] ran.
    pub(super) fn flat_promotion_started(&self) -> bool {
        self.flat_promotion_thread.get().is_some()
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

    /// Native `Db::check_background_health`: once a flusher (or any worker the
    /// shared health tracks) failed, every later mutation and snapshot is
    /// refused instead of acknowledging writes into cells that can never flush.
    fn check_background_health(&self) -> Result<(), LocalDbError> {
        self.health.check().map_err(|error| {
            LocalDbError::new(format!("hybrid index background worker failed: {error:?}"))
        })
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

#[cfg(test)]
mod tests;
