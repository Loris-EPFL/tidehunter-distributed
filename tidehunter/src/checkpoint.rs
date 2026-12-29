//! Point-in-time read views over a [`Db`] — see [`DbCheckpoint`].
//!
//! # The unprocessed-write retention invariant
//!
//! A checkpoint captures a WAL frontier `L` (the latched `last_processed`) and
//! reads as of it: in-memory overlay (BTree) positions are filtered to
//! `offset < L`, but on-disk index levels (and the in-memory `flat` buffer) are
//! read **unfiltered** — a checkpoint point read / iterator walks a blob as-is.
//! For that to be correct the on-disk image must never hold a *user* value newer
//! than the frontier. That is guaranteed by this invariant:
//!
//! > Every user-initiated write (anything except a relocation copy) stays in the
//! > BTree overlay until `last_processed` advances past its WAL position. A user
//! > write at position `P` is never promoted to flat nor flushed to disk while it
//! > is unprocessed (`last_processed <= P`); only once `last_processed > P` may it
//! > leave the overlay.
//!
//! `last_processed` is monotonic, and a live checkpoint *pins* it at `L` through
//! the WAL-tracker latch, so while the checkpoint is held nothing it considers
//! post-frontier (`offset >= L`) can reach flat or disk. Reading on-disk levels
//! unfiltered therefore yields the as-of-`L` value.
//!
//! Enforcement points, both keyed on `last_processed`:
//!   - overlay -> flat: `IndexTable::promote_to_flat` (via `merge_into_flat`,
//!     which folds only processed positions);
//!   - overlay -> disk: the flusher calls `IndexTable::retain_processed` on the
//!     blob before writing it. The filter is per-position, so every merge that
//!     feeds it (`IndexTable::merge_dirty`) must fold the overlay's full
//!     position lists — a latest-per-key collapse ahead of the filter would
//!     hand it only a post-frontier position and revert the key to its stale
//!     base entry in the blob. For the same reason the merge keeps the
//!     overlay's `flat` entry for a key the overlay also holds in `data`: when
//!     the filter drops every `data` position of that key, the promoted
//!     `flat` entry is the as-of value the blob must hold.
//!
//! Relocation is the deliberate exception: a relocated copy sits at a WAL-tail
//! offset (`>= L`) yet holds the as-of-frontier *value*, so an unfiltered read
//! still returns the correct value (see [`crate::relocation`]).

use crate::cell::CellId;
use crate::context::DbOpKind;
use crate::db::{Db, DbResult};
use crate::index::index_format::IndexIterCaches;
use crate::iterators::IteratorResult;
use crate::iterators::db_iterator::{DbIterator, IterationSource};
use crate::key_shape::{KeySpace, KeySpaceDesc};
use crate::large_table::GetResult;
use crate::wal::tracker::WalTrackerLatch;
use minibytes::Bytes;
use std::sync::Arc;

/// A stable, point-in-time read view of a [`Db`], created by [`Db::checkpoint`].
///
/// Reads observe the database state as of the WAL frontier captured when the
/// checkpoint was created: values written before the checkpoint are visible,
/// values written afterward are not — even as the underlying database keeps
/// advancing. The view stays stable for the lifetime of this object; dropping
/// it releases the latch and lets the WAL tracker's external frontier catch up.
pub struct DbCheckpoint {
    db: Arc<Db>,
    latch: WalTrackerLatch,
}

impl Drop for DbCheckpoint {
    fn drop(&mut self) {
        // The latch is a cheap value token; clone it to hand an owned copy back
        // to the tracker (the field is behind `&mut self` and cannot be moved).
        self.db.wal_writer.release_latch(self.latch.clone());
    }
}

impl DbCheckpoint {
    pub(crate) fn new(db: Arc<Db>, latch: WalTrackerLatch) -> Self {
        Self { db, latch }
    }

    /// Reads `k` from `ks` as of the checkpoint frontier.
    ///
    /// Only index positions at or below the latched frontier are considered
    /// (see [`crate::large_table::LargeTable::get_checkpoint`]). The bloom
    /// filter and value LRU are reused soundly: the bloom only short-circuits
    /// keys absent from the index, and the LRU is consulted only for keys not
    /// written since the checkpoint.
    pub fn get(&self, ks: KeySpace, k: &[u8]) -> DbResult<Option<Bytes>> {
        let db = self.db.as_ref();
        let context = db.ks_context(ks);
        let _timer = context.db_op_timer(DbOpKind::Get);
        let reduced_key = context.ks_config.reduce_key(k);
        let last_processed = self.latch.position();
        let deletions = db.value_wal_deletions();
        match db
            .large_table
            .get_checkpoint(context, reduced_key.as_ref(), last_processed, db)?
        {
            // An LRU hit returns the value directly; apply the same index-key
            // check as `Db::get` for keyspaces that reduce keys.
            GetResult::Value(full_key, value) => {
                if context.ks_config.need_check_index_key() && full_key.as_ref() != k {
                    return Ok(None);
                }
                Ok(Some(value))
            }
            GetResult::WalPosition(w) => db.read_looked_up_value(context, k, deletions, w, || {
                db.large_table
                    .get_checkpoint(context, reduced_key.as_ref(), last_processed, db)
            }),
            GetResult::NotFound => Ok(None),
        }
    }

    /// Ordered iterator over the checkpoint's snapshot for `ks`.
    ///
    /// The returned [`DbIterator`] holds an `Arc` to this checkpoint, so the
    /// latch stays pinned and the view stays stable for the iterator's whole
    /// lifetime, independent of writes to the live database.
    pub fn iterator(self: &Arc<Self>, ks: KeySpace) -> DbIterator {
        DbIterator::new(IterationSource::Checkpoint(self.clone()), ks)
    }

    pub(crate) fn ks(&self, ks: KeySpace) -> &KeySpaceDesc {
        self.db.ks_desc(ks)
    }

    pub(crate) fn next_cell(
        &self,
        ks: &KeySpaceDesc,
        cell: &CellId,
        reverse: bool,
    ) -> Option<CellId> {
        self.db.next_cell(ks, cell, reverse)
    }

    /// Checkpoint counterpart of [`Db::next_entry`]: walks the index as of the
    /// latched frontier (overlay positions at or above it are skipped) and
    /// reads matching records from the WAL without touching the value LRU.
    pub(crate) fn next_entry(
        &self,
        ks: KeySpace,
        mut cell: CellId,
        mut prev_key: Option<Bytes>,
        end_cell_exclusive: &Option<CellId>,
        reverse: bool,
        cache: &mut IndexIterCaches,
    ) -> DbResult<Option<IteratorResult<Bytes>>> {
        let db = self.db.as_ref();
        let context = db.ks_context(ks);
        let _timer = context.db_op_timer(DbOpKind::NextEntry);
        let last_processed = self.latch.position();
        loop {
            let deletions = db.value_wal_deletions();
            let Some(result) = db.large_table.next_entry(
                context,
                cell,
                prev_key,
                db,
                end_cell_exclusive,
                reverse,
                cache,
                Some(last_processed),
            )?
            else {
                return Ok(None);
            };
            let (key, value) = match result.value {
                // No LRU is consulted on the checkpoint path, so `Value` is never
                // produced; handle it for completeness.
                GetResult::Value(ref full_key, ref v) => (full_key.clone(), v.clone()),
                GetResult::WalPosition(w) => {
                    let record = db.read_looked_up_record(
                        context,
                        result.key.as_ref(),
                        deletions,
                        w,
                        || {
                            db.large_table.get_checkpoint(
                                context,
                                result.key.as_ref(),
                                last_processed,
                                db,
                            )
                        },
                    )?;
                    match record {
                        // Deliberately no `update_lru`: a checkpoint read must
                        // not seed the live value LRU with as-of values that
                        // may be stale for live reads. (Sharing the
                        // decompressed-batch cache is sound: it is keyed by
                        // WAL position and holds immutable frame bodies, not
                        // per-key values.)
                        Some((k, v)) => (k, v),
                        // Same as `Db::next_entry`: a stale index entry must be
                        // skipped, not treated as the end of the key space.
                        None => {
                            let Some(next_cell) = result.cell.clone() else {
                                return Ok(None);
                            };
                            cell = next_cell;
                            prev_key = Some(result.key.clone());
                            continue;
                        }
                    }
                }
                GetResult::NotFound => unreachable!(),
            };
            return Ok(Some(result.with_key_value(key, value)));
        }
    }
}

#[cfg(test)]
mod tests;
