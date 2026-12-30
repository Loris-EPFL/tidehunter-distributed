//! The index side of a relocation pass: the view of a cell at the scan cut and
//! the re-point or drop of the entries the pass copied or filtered.

use super::TableInner;
use crate::background_health::BackgroundThread;
use crate::cell::CellId;
use crate::distributed::hybrid::loader::HybridLoader;
use crate::distributed::hybrid::location::LocationTable;
use crate::distributed::hybrid::position::{TaggedVersionPosition, VersionPosition};
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::index::index_table::IndexEntryKind;
use crate::index::index_table::IndexTable;
use crate::index::levels::IndexLevels;
use crate::index::position::IndexPosition;
use crate::key_shape::{KeySpace, KeySpaceDesc};
use crate::large_table::{CellUpdateError, Loader};
use crate::wal::position::WalPosition;
use minibytes::Bytes;
use std::collections::HashSet;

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

impl TableInner {
    /// The view of one cell at the relocation scan cut `q`.
    ///
    /// **Guarantee: the view shows every entry at or above `q`, not the prefix
    /// `q`.** An earlier flush may already have promoted entries newer than `q`
    /// into a flat or on-disk level. A latch at `q`, held for this read, keeps
    /// the overlay filter (`retain_processed(q)`) and the on-disk levels on the
    /// same prefix for every version below `q`.
    ///
    /// Nothing is held after the read, as native holds nothing between its read
    /// and its re-point. `relocation_apply` re-points only by a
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
        let is_expected = |tagged: TaggedVersionPosition, expected: &VersionPosition| {
            let (current, kind) = (tagged.position(), tagged.kind());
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
                    let kind = tagged.kind();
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
                    let frontier = loader.last_processed_wal_position();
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
}
