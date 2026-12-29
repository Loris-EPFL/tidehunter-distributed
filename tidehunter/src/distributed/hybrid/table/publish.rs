//! What publication puts into the index: batch inserts, range drops and the cuts
//! they advance.

use super::{PublishedMutation, TableInner};
use crate::cell::CellId;
use crate::distributed::codec::Mutation;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::{BatchVersion, RecordKind};
use crate::index::pending_table::Transaction;
use crate::key_shape::KeySpace;
use crate::large_table::PendingBatchOp;
use minibytes::Bytes;
use smallvec::SmallVec;

/// One staged member of a multi-mutation batch, after key reduction and shard
/// routing. Owned so it can be sorted by `(keyspace, mutex)` before staging.
struct StagedMutation {
    keyspace: KeySpace,
    mutex: usize,
    cell: CellId,
    op: PendingBatchOp,
    position: VersionPosition,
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

impl TableInner {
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
            self.hooks.group_staged(start..end)
        };
        if let Some(pool) = &self.commit_pool {
            use rayon::prelude::*;
            pool.install(|| {
                ranges
                    .par_iter()
                    .enumerate()
                    .with_min_len(1)
                    .try_for_each(|(group, &range)| {
                        self.hooks.commit_pool_task();
                        apply_range(range)?;
                        self.hooks.after_group(group);
                        Ok::<(), LocalDbError>(())
                    })
            })?;
        } else {
            for (group, &range) in ranges.iter().enumerate() {
                apply_range(range)?;
                self.hooks.after_group(group);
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
}
