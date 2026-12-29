//! What the background threads call: the loader and flusher host of the table,
//! and the two promotion jobs.

use super::{TableInner, hooks};
use crate::background_health::{BackgroundHealth, BackgroundThread};
use crate::cell::CellId;
use crate::context::KsContext;
use crate::db::DbError;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::flusher::FlusherHost;
use crate::index::index_table::IndexTable;
use crate::index::levels::IndexLevels;
use crate::key_shape::{KeySpace, KeySpaceDesc};
use crate::large_table::Loader;
use crate::metrics::TimerExt;
use crate::wal::WalRandomRead;
use crate::wal::position::WalPosition;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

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
        hooks::before_flushed_at_bytes();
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
pub(super) fn start_flat_promotion_job(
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
pub(super) fn start_pending_promotion_job(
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

impl TableInner {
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
}
