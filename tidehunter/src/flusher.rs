// See docs/snapshot_mechanism.md for an overview of how the flusher integrates
// with the two-pass snapshot mechanism.
use crate::cell::CellId;
use crate::context::KsContext;
#[cfg(feature = "experimental-distributed")]
use crate::db::BackgroundThread;
use crate::db::Db;
use crate::index::index_format::IndexFormat;
use crate::index::index_table::IndexTable;
use crate::index::levels::{IndexLevels, IndexShard};
use crate::key_shape::{KeySpace, KeySpaceDesc};
use crate::large_table::Loader;
use crate::metrics::Metrics;
use crate::relocation::updates::RelocationUpdates;
use crate::wal::position::{IndexPosition, WalPosition};
use minibytes::Bytes;
use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::mpsc;
use std::thread;
use std::thread::JoinHandle;
use std::time::Instant;

pub struct IndexFlusher<P: IndexPosition = WalPosition> {
    senders: Vec<mpsc::Sender<FlusherCommand<P>>>,
    metrics: Arc<Metrics>,
}

/// What an index flusher thread needs from its host. Natively the host is
/// `Db`; the hybrid coordinator implements it on its table.
///
/// The host is also the flusher thread's [`Loader`], so the thread reads and
/// writes index blobs through the native loader contract (`load`, `flush`,
/// `last_processed`, `min_position`, `current_position`) instead of through a
/// second, parallel set of adapter methods. `Loader`'s blob positions are the
/// coordinator's **index-WAL** positions, never value positions `P`.
pub(crate) trait FlusherHost<P: IndexPosition>:
    Loader<Position = P> + Sized + Send + Sync + 'static
{
    fn update_flushed_index(
        &self,
        ks: KeySpace,
        cell: CellId,
        original: Arc<IndexTable<P>>,
        new_levels: IndexLevels,
    );

    fn update_relocated_index(&self, ks: KeySpace, cell: CellId, new_levels: IndexLevels);

    fn ks_context(&self, ks: KeySpace) -> &KsContext;

    /// Hook between the flush work and its visible completion. Natively the
    /// large-table failpoint; a host without failpoints keeps it a no-op.
    fn before_flush_completion(&self) {}

    #[cfg(feature = "experimental-distributed")]
    fn background_health(&self) -> Arc<crate::background_health::BackgroundHealth>;
}

pub(crate) struct IndexFlusherThread<P: IndexPosition = WalPosition, H: FlusherHost<P> = Db> {
    db: Weak<H>,
    receiver: mpsc::Receiver<FlusherCommand<P>>,
    metrics: Arc<Metrics>,
    thread_id: usize,
}

pub enum FlusherCommand<P: IndexPosition = WalPosition> {
    Command(IndexFlushCommand<P>),
    Barrier(Arc<SendGuard>),
}

pub struct IndexFlushCommand<P: IndexPosition = WalPosition> {
    pub(crate) ks: KeySpace,
    pub(crate) cell: CellId,
    pub(crate) flush_kind: FlushKind<P>,
}

impl<P: IndexPosition> IndexFlushCommand<P> {
    pub fn new(ks: KeySpace, cell: CellId, flush_kind: FlushKind<P>) -> Self {
        Self {
            ks,
            cell,
            flush_kind,
        }
    }
}

/// What the flusher is asked to do for one cell.
///
/// `flusher` is a private module and this type is not re-exported, so nothing
/// outside this crate can build one. Inside it, only
/// `LargeTableEntry::flush_kind` and `LargeTableEntry::sync_flush` construct
/// `Flush`, `LargeTableEntry::request_force_relocate` constructs
/// `ForceRelocate`, and the tests of this file and of `large_table/` build both
/// (a search of `tidehunter/`, `benchmarks/` and `tools/` finds no other
/// mention), so a new field such as `Flush::cut` has no hidden constructor.
pub enum FlushKind<P: IndexPosition = WalPosition> {
    /// Flush dirty contents, producing a new on-disk level state.
    ///
    /// - `dirty` is the dirty/loaded in-memory index provided by the caller.
    /// - `current_levels` is the entry's on-disk level state at the time the
    ///   flush was scheduled. It tells the flusher which L0 (if any) to
    ///   load-and-merge and which L1 (if any) to consult on promote.
    /// - `loaded` distinguishes the two caller shapes:
    ///   - `loaded = true` (was `FlushLoaded`): `dirty` already reflects
    ///     L0 + overlay — no separate L0 load is needed.
    ///   - `loaded = false` (was `MergeUnloaded`): `dirty` is only the
    ///     overlay; the flusher must load L0 from `current_levels.l0()`
    ///     (if any) and merge.
    /// - `relocate_positions` is the subset of pre-flush **index-WAL**
    ///   positions flagged by the snapshot pass for low-occupancy-file
    ///   evacuation. Empty for ordinary unload-driven flushes. When non-empty,
    ///   the flusher runs a post-pass after the normal merge/promote: any blob
    ///   in the resulting levels whose position is still in
    ///   `relocate_positions` is reflushed at a fresh position. This is how
    ///   dirty sharded cells evacuate stale shards that re-sharding leaves
    ///   untouched.
    /// - `cut` is the frontier captured when the flush was requested: the value
    ///   the cell stores as `pending_last_processed` and commits at completion
    ///   (`unmerge_flushed` removes every overlay position below it). The flush
    ///   writes exactly the overlay positions below this same `cut`, never the
    ///   loader's *live* frontier at execution time: a frontier that can fall
    ///   (a latch held after the request) would otherwise leave positions in
    ///   `[live, cut)` out of the blob while completion still unmerges them.
    ///   Natively the frontier never falls, so `cut <= live` and the only
    ///   effect is that positions in `[cut, live)` wait one more cycle.
    Flush {
        dirty: Arc<IndexTable<P>>,
        current_levels: IndexLevels,
        loaded: bool,
        relocate_positions: HashSet<WalPosition>,
        cut: P::RequestCut,
    },
    /// Re-write a clean entry's on-disk blobs that live in low-occupancy
    /// WAL files so those files become GC-eligible.
    ///
    /// `relocate_positions` is the subset of positions in `levels` flagged
    /// by the snapshot pass.
    ///
    /// Unsharded `levels`: collapse all populated blobs into a single new
    /// L0 (L0 wins on overlap) regardless of `relocate_positions`. Trades
    /// a one-time WAF penalty for a reduced level count.
    ///
    /// Sharded `levels`: rewrite only the shards (and the L0 blob, if
    /// present) whose position is in `relocate_positions`. The shard btree
    /// shape is preserved — only touched positions change.
    ForceRelocate {
        levels: IndexLevels,
        relocate_positions: HashSet<WalPosition>,
    },
}

impl<P: IndexPosition> IndexFlusher<P> {
    pub fn new(senders: Vec<mpsc::Sender<FlusherCommand<P>>>, metrics: Arc<Metrics>) -> Self {
        assert!(!senders.is_empty(), "Must have at least one flusher thread");
        Self { senders, metrics }
    }

    /// Start flusher threads with the given receivers and host reference
    pub(crate) fn start_threads<H: FlusherHost<P>>(
        receivers: Vec<mpsc::Receiver<FlusherCommand<P>>>,
        db: Weak<H>,
        metrics: Arc<Metrics>,
    ) -> Vec<JoinHandle<()>> {
        receivers
            .into_iter()
            .enumerate()
            .map(|(thread_id, receiver)| {
                let flusher_thread = IndexFlusherThread::<P, H>::new(
                    db.clone(),
                    receiver,
                    metrics.clone(),
                    thread_id,
                );
                let run = move || flusher_thread.run();
                #[cfg(feature = "experimental-distributed")]
                let run = {
                    let health = db
                        .upgrade()
                        .expect("opener keeps the database alive")
                        .background_health();
                    move || health.run(BackgroundThread::Flusher, run)
                };

                thread::Builder::new()
                    .name(format!("flusher-{thread_id}"))
                    .spawn(run)
                    .unwrap()
            })
            .collect()
    }

    pub fn request_flush(&self, ks: KeySpace, cell: CellId, flush_kind: FlushKind<P>) {
        let thread_index = self.get_thread_for_cell(&cell);
        let command = IndexFlushCommand::new(ks, cell, flush_kind);
        self.metrics.flush_pending.add(1);
        self.senders[thread_index]
            .send(FlusherCommand::Command(command))
            .expect("Flusher has stopped unexpectedly")
    }

    fn get_thread_for_cell(&self, cell: &CellId) -> usize {
        cell.mutex_seed() % self.senders.len()
    }

    #[cfg(test)]
    pub fn new_unstarted_for_test() -> Self {
        let (sender, _receiver) = mpsc::channel();
        Self::new(vec![sender], Metrics::new())
    }

    /// Wait until all messages that are currently queued for all flusher threads are processed.
    pub fn barrier(&self) {
        let mutex = Arc::new(parking_lot::Mutex::new(()));
        let guard = Arc::new(SendGuard(mutex.lock_arc()));
        for sender in &self.senders {
            self.metrics.flush_pending.add(1);
            sender
                .send(FlusherCommand::Barrier(Arc::clone(&guard)))
                .expect("Flusher has stopped unexpectedly");
        }
        drop(guard);
        drop(mutex.lock());
    }
}

/// Returns `(min_key, max_key)` from a non-empty sorted slice of entries.
fn shard_bounds<P>(entries: &[(Bytes, P)]) -> (Vec<u8>, Vec<u8>) {
    (
        entries
            .first()
            .expect("entries must be non-empty")
            .0
            .to_vec(),
        entries
            .last()
            .expect("entries must be non-empty")
            .0
            .to_vec(),
    )
}

/// What a relocation asks of a flush on top of flushing the cell. Updates
/// and a cutoff never combine: a cutoff flush that changes nothing returns
/// without a level set, which would discard shards the updates had
/// rewritten.
pub enum RelocationFlush<P: IndexPosition = WalPosition> {
    /// A regular flush, which a clean cell skips; the other variants flush
    /// a clean cell too.
    None,
    /// Re-point the positions relocation copied: each update is a
    /// compare-and-set on the key's latest position, which must be below
    /// the frontier or, for the copy of a side-WAL record, exactly the
    /// position the copy was made from.
    Updates(RelocationUpdates<P>),
    /// Drop the L0 and overlay entries below this position: relocation-filter
    /// key spaces reclaim their values instead of copying them, and deeper
    /// levels shed theirs on their next rewrite.
    Cutoff(P::Cut),
}

impl<P: IndexPosition, H: FlusherHost<P>> IndexFlusherThread<P, H> {
    pub fn new(
        db: Weak<H>,
        receiver: mpsc::Receiver<FlusherCommand<P>>,
        metrics: Arc<Metrics>,
        thread_id: usize,
    ) -> Self {
        Self {
            db,
            receiver,
            metrics,
            thread_id,
        }
    }

    pub fn run(self) {
        while let Ok(command) = self.receiver.recv() {
            match command {
                FlusherCommand::Barrier(_guard) => {
                    self.metrics.flush_pending.add(-1);
                    // Dropping _guard releases the mutex, allowing the barrier() caller to proceed
                }
                FlusherCommand::Command(command) => {
                    self.metrics.flush_pending.add(-1);
                    let now = Instant::now();
                    let Some(db) = self.db.upgrade() else {
                        return;
                    };

                    let ks_context = db.ks_context(command.ks);
                    let is_relocation =
                        matches!(command.flush_kind, FlushKind::ForceRelocate { .. });
                    if let Some((original_index, new_levels)) =
                        handle_command(&*db, &command, ks_context, RelocationFlush::None)
                    {
                        // Failpoint between the flush work and its visible
                        // completion: lets tests pause here to interleave
                        // writes with an in-flight flush deterministically.
                        db.before_flush_completion();
                        if is_relocation {
                            db.update_relocated_index(command.ks, command.cell, new_levels);
                        } else {
                            db.update_flushed_index(
                                command.ks,
                                command.cell,
                                original_index,
                                new_levels,
                            );
                        }
                    }

                    self.metrics
                        .flush_time_mcs
                        .with_label_values(&[&self.thread_id.to_string()])
                        .inc_by(now.elapsed().as_micros() as u64);
                }
            }
        }
    }
}

/// The flush work, as a free function: it needs only the [`Loader`] contract
/// (blob positions are the index WAL's, never value positions `P`), so the
/// coordinator's host can run the same code as native `Db`.
pub(crate) fn handle_command<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    command: &IndexFlushCommand<P>,
    ctx: &KsContext,
    relocation: RelocationFlush<P>,
) -> Option<(Arc<IndexTable<P>>, IndexLevels)> {
    // Sharded ForceRelocate short-circuits before the merge-build
    // path below, which would collapse the shard btree into one blob.
    if let FlushKind::ForceRelocate {
        levels,
        relocate_positions,
    } = &command.flush_kind
        && levels.is_sharded()
    {
        ctx.metrics
            .unload
            .with_label_values(&["force_relocate"])
            .inc();
        let new_levels =
            relocate_in_levels(loader, ctx, command.ks, levels.clone(), relocate_positions);
        return Some((Arc::new(IndexTable::<P>::default()), new_levels));
    }

    // Build the merged L0 candidate plus the cell's pre-flush levels.
    //
    // For `Flush`, `current_levels` describes the cell's pre-flush on-disk
    // state; we honour the sentinel (empty L0 slot after a prior promote)
    // so post-promote cells start a fresh L0 with just the overlay.
    //
    // Unsharded `ForceRelocate` collapses L0+L1 into one blob handed
    // downstream as `merged_l0` with empty `current_levels`, so the
    // non-promote branch writes it as a single level and strips
    // tombstones. Sharded ForceRelocate never reaches this match.
    let (original_index, mut merged_l0, current_levels) = match &command.flush_kind {
        FlushKind::Flush {
            dirty,
            current_levels,
            loaded,
            ..
        } => {
            let label = if *loaded { "flush" } else { "merge_flush" };
            ctx.metrics.unload.with_label_values(&[label]).inc();
            let merged = if *loaded {
                // `dirty` already reflects L0+overlay. Clone so we can
                // mutate (compact, strip tombstones, etc.) without
                // touching the shared in-memory table. Tombstone handling
                // is deferred to the per-level branch below: if this
                // flush produces the deepest blob we will `clean_self`
                // there; otherwise tombstones must survive to shadow L1.
                // todo - no need to make copy if there is no compactor
                IndexTable::clone(dirty)
            } else {
                let mut base = match current_levels.l0() {
                    Some(pos) => loader
                        .load(&ctx.ks_config, pos)
                        .expect("Failed to load L0 index in flusher thread"),
                    None => IndexTable::<P>::default(),
                };
                base.merge_dirty_and_clean(dirty);
                base
            };
            (dirty.clone(), merged, current_levels.clone())
        }
        FlushKind::ForceRelocate { levels, .. } => {
            // Start from L1, merge L0 on top so L0 wins on overlap.
            // Force-relocate runs on clean entries only — no dirty
            // overlay to merge.
            ctx.metrics
                .unload
                .with_label_values(&["force_relocate"])
                .inc();
            let mut merged = load_l1_or_default(loader, ctx, levels.l1());
            if let Some(l0_pos) = levels.l0() {
                let l0 = loader
                    .load(&ctx.ks_config, l0_pos)
                    .expect("Failed to load L0 for forced relocation");
                merged.merge_dirty_and_clean(&l0);
            }
            let arc_index = Arc::new(merged);
            (
                arc_index.clone(),
                IndexTable::clone(&arc_index),
                IndexLevels::new(),
            )
        }
    };
    // Unprocessed entries may still be read by an in-flight checkpoint, so
    // don't merge them to disk; keep them in the in-memory overlay.
    //
    // The filter uses the cut captured at request time (`FlushKind::Flush::cut`)
    // only when the frontier can fall while the flush is queued (a
    // version-carrying position). Native reads the loader's live frontier at
    // execution, as upstream does, because the native frontier only grows.
    // A `ForceRelocate` merge holds no overlay (disk-derived entries live in
    // `flat`), so the filter is a no-op there and is skipped.
    //
    // Ordering: this frontier filter must run before
    // `RelocationUpdates::apply` below. `apply` lifts re-pointed
    // disk-derived entries (relocated copies at WAL-tail offsets, i.e.
    // >= the frontier) into `data`, where this offset predicate would
    // misread them as unprocessed in-flight writes and drop them.
    if let FlushKind::Flush { cut, .. } = &command.flush_kind {
        let filter_cut = if P::REQUEST_CUT {
            P::unpack_request_cut(*cut)
        } else {
            loader.last_processed()
        };
        merged_l0.retain_processed(filter_cut);
    }

    // `RelocationUpdates::apply` uses compare-and-set semantics — it can
    // only rewrite positions for keys already in the table it is applied
    // to, so keys living only below L0 need that level brought in:
    //
    // - a single L1 blob (the common post-promote `[INVALID, L1]` shape)
    //   is pre-loaded into `merged_l0` so apply sees the full key set.
    //   The subsequent promote branch still re-loads L1 from disk; the
    //   duplication is acceptable on the relocation path;
    // - a sharded L1 is re-pointed shard by shard instead, rewriting only
    //   the shards that changed (see `apply_relocation_updates_sharded`).
    //   A promote in the same flush rewrites those shards once more; the
    //   duplicate write is acceptable on the relocation path.
    let (current_levels, cutoff) = match relocation {
        RelocationFlush::Updates(updates) if current_levels.is_sharded() => (
            apply_relocation_updates_sharded(
                loader,
                ctx,
                command.ks,
                &mut merged_l0,
                current_levels,
                updates,
            ),
            None,
        ),
        RelocationFlush::Updates(updates) => {
            if let Some(l1) = current_levels.l1() {
                let mut combined = loader
                    .load(&ctx.ks_config, l1)
                    .expect("Failed to load L1 index in flusher thread");
                // `merged_l0` is the fresher overlay (L0 + dirty) — it wins
                // on overlapping keys, so treat it as the "dirty" side.
                combined.merge_dirty_and_clean(&merged_l0);
                merged_l0 = combined;
            }
            updates.apply(&mut merged_l0);
            (current_levels, None)
        }
        RelocationFlush::Cutoff(cutoff) => (current_levels, Some(cutoff)),
        RelocationFlush::None => (current_levels, None),
    };
    let existing_l1 = current_levels.l1();

    // Both `cutoff` and `loader.min_position()` are main-WAL (G0) offsets,
    // always below the generation flag bit, so flagged entries (relocated
    // side-WAL copies) pass through retained by construction — a G0 cutoff
    // cannot obsolete data that is durable outside the main WAL. See
    // `IndexTable::retain_above_position`.
    let keep_tombstones = ctx.has_promoted();
    match cutoff {
        Some(cutoff) => {
            if !merged_l0.retain_above_position(cutoff, keep_tombstones) {
                return None;
            }
        }
        // TODO: Used only if relocation doesn't call sync flush. Remove if no such implementation is needed anymore
        None => {
            let _: bool = merged_l0.retain_above_position(loader.min_position(), keep_tombstones);
        }
    }

    // Decide: write as a new L0 on top of the existing L1, or promote by
    // merging L0 into L1. `ForceRelocate` keeps single-level semantics.
    //
    // The read path walks `entry.levels()` — `get()` does a miss-chain
    // across levels and `next_in_cell` does a k-way merge — so
    // producing `[L0, L1]` is safe.
    let is_relocation = matches!(&command.flush_kind, FlushKind::ForceRelocate { .. });
    let l0_threshold = ctx.l0_max_entries();
    let over_threshold = !is_relocation && merged_l0.len() > l0_threshold;

    let deeper_level_exists = existing_l1.is_some() || current_levels.is_sharded();
    let new_levels = if over_threshold {
        ctx.metrics
            .promote_total
            .with_label_values(&[ctx.name()])
            .inc();
        if current_levels.is_sharded() {
            // Re-sharding: spread merged_l0 across existing shards, rewriting
            // only those that received keys (each possibly split again
            // if it overflows the shard budget). Untouched shards keep
            // their existing WAL blobs.
            write_sharded_promote(loader, ctx, command.ks, &merged_l0, current_levels.shards())
        } else {
            // Promote: merge the freshly-built L0 with the existing L1 (if
            // any). `merge_dirty_and_clean` lets `merged_l0` win on overlap
            // by treating it as the "dirty" overlay.
            let mut new_l1 = load_l1_or_default(loader, ctx, existing_l1);
            new_l1.merge_dirty_and_clean(&merged_l0);
            process_l1_blob(loader, ctx, &mut new_l1);
            write_promoted_l1(loader, ctx, command.ks, new_l1)
        }
    } else if merged_l0.is_empty() && deeper_level_exists {
        // An empty L0 shadows nothing, and a blob for it would only add a
        // level for every lookup on this cell to probe until the next
        // promote. Leave the cell on its deeper levels.
        if current_levels.is_sharded() {
            IndexLevels::sharded(current_levels.shards().clone())
        } else {
            IndexLevels::promoted(existing_l1.expect("deeper level below L0 is L1"))
        }
    } else {
        run_compactor(ctx, &mut merged_l0);
        // If no deeper level exists, this L0 is the deepest — strip
        // tombstones. Otherwise (L1 or shards below) leave them in so
        // they shadow the level beneath.
        if !deeper_level_exists {
            merged_l0.clean_self();
        }
        let new_l0_pos = loader
            .flush(command.ks, &merged_l0)
            .expect("Failed to flush index");
        if !is_relocation {
            ctx.metrics
                .l0_bytes_written
                .with_label_values(&[ctx.name()])
                .inc_by(new_l0_pos.frame_len() as u64);
        }
        if current_levels.is_sharded() {
            IndexLevels::sharded_with_l0(new_l0_pos, current_levels.shards().clone())
        } else {
            let mut levels = IndexLevels::single(new_l0_pos);
            if let Some(l1) = existing_l1 {
                levels.set(1, l1);
            }
            levels
        }
    };

    // Post-pass: any blob in `new_levels` whose position is still in
    // `relocate_positions` wasn't naturally rewritten by the merge/promote
    // above (untouched re-sharding shards, a stale L1 under the L0-write
    // branch, or a flush that wrote no L0). Reflush those at fresh positions.
    let new_levels = match &command.flush_kind {
        FlushKind::Flush {
            relocate_positions, ..
        } => relocate_in_levels(loader, ctx, command.ks, new_levels, relocate_positions),
        FlushKind::ForceRelocate { .. } => new_levels,
    };

    Some((original_index, new_levels))
}

/// Load the L1 blob at `l1`, or return an empty `IndexTable` when `l1` is
/// `None`. The `expect` here matches the other flusher `load` call sites —
/// a failure indicates a corrupt or missing blob and isn't recoverable on
/// this thread.
fn load_l1_or_default<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ctx: &KsContext,
    l1: Option<WalPosition>,
) -> IndexTable<P> {
    match l1 {
        Some(pos) => loader
            .load(&ctx.ks_config, pos)
            .expect("Failed to load L1 index in flusher thread"),
        None => IndexTable::<P>::default(),
    }
}

/// Rewrites the shards of `current_shards` that `work` names, in btree
/// order. Each is loaded and handed to `rewrite` with its work item;
/// `rewrite` returns whether the shard must be written back. A shard
/// written back is first reclaimed below the WAL floor, compacted and
/// stripped of tombstones, then flushed under its content bounds — as one
/// blob, or several when it outgrew the auto-shard threshold — and
/// dropped if the cleanup emptied it. Shards without work, or that
/// `rewrite` leaves alone, keep their blobs. Every key of `work` must be
/// a btree key of `current_shards`. Records the L1 shard metrics and
/// returns the new shard btree, which is empty only when the cleanup
/// emptied every rewritten shard and no other shard existed.
fn rewrite_shards<'a, P: IndexPosition, L: Loader<Position = P>, T>(
    loader: &L,
    ctx: &KsContext,
    ks: KeySpace,
    current_shards: &'a BTreeMap<Vec<u8>, IndexShard>,
    mut work: BTreeMap<&'a [u8], T>,
    mut rewrite: impl FnMut(&mut IndexTable<P>, T) -> bool,
) -> BTreeMap<Vec<u8>, IndexShard> {
    // `usize::MAX` when auto-sharding is disabled, so a rewrite never
    // splits the shard.
    let split_threshold = ctx.config.auto_shard_threshold();
    let mut new_shards: BTreeMap<Vec<u8>, IndexShard> = BTreeMap::new();
    let mut total_bytes: u64 = 0;
    let mut rewritten: u64 = 0;
    let mut blobs_written: u64 = 0;
    let mut split_events: u64 = 0;
    for (btree_key, shard) in current_shards {
        let Some(item) = work.remove(btree_key.as_slice()) else {
            new_shards.insert(btree_key.clone(), shard.clone());
            continue;
        };
        let mut shard_table = loader
            .load(&ctx.ks_config, shard.position)
            .expect("Failed to load shard for rewrite");
        if !rewrite(&mut shard_table, item) {
            new_shards.insert(btree_key.clone(), shard.clone());
            continue;
        }
        rewritten += 1;
        // This shard is being rewritten anyway, so it is reclaimed here.
        // Untouched shards keep their blobs until a later rewrite touches
        // them.
        process_l1_blob(loader, ctx, &mut shard_table);
        if shard_table.is_empty() {
            // All entries in this shard's range were tombstoned out.
            continue;
        }
        let entries: Vec<(Bytes, P)> = shard_table.iter().collect();
        let serialized = ctx
            .ks_config
            .index_format()
            .serialize_index(&shard_table, &ctx.ks_config);
        let sub_shards = if serialized.len() <= split_threshold {
            let (min_key, max_key) = shard_bounds(&entries);
            vec![(min_key, max_key, shard_table)]
        } else {
            split_events += 1;
            let mut sub_shards: Vec<(Vec<u8>, Vec<u8>, IndexTable<P>)> = Vec::new();
            split_recursive(&entries, &ctx.ks_config, split_threshold, &mut sub_shards);
            sub_shards
        };
        total_bytes += flush_shard_tables(loader, ks, &sub_shards, &mut new_shards);
        blobs_written += sub_shards.len() as u64;
    }
    assert!(
        work.is_empty(),
        "every work item must match a current shard btree key",
    );

    ctx.metrics
        .l1_bytes_written
        .with_label_values(&[ctx.name()])
        .inc_by(total_bytes);
    ctx.metrics
        .l1_shard_rewritten_total
        .with_label_values(&[ctx.name()])
        .inc_by(rewritten);
    ctx.metrics
        .l1_shards_total
        .with_label_values(&[ctx.name()])
        .inc_by(blobs_written);
    ctx.metrics
        .l1_shard_split_total
        .with_label_values(&[ctx.name()])
        .inc_by(split_events);
    new_shards
}

/// Relocation compare-and-set on a sharded cell. Updates whose key
/// `merged_l0` (L0 + overlay) holds apply there: that copy shadows the
/// shard copy, the way an L0 copy shadows L1 on an unsharded cell. The
/// rest are routed to the shard whose content range covers their key and
/// applied shard by shard; a shard with at least one re-pointed key is
/// rewritten, the others keep their blobs. Updates for keys no level
/// holds are dropped. Returns the level set the caller builds L0 over
/// (its own L0 slot, if any, is ignored): `levels` when no shard changed,
/// the rewritten shard set otherwise, or an empty set when the cleanup
/// emptied every shard.
fn apply_relocation_updates_sharded<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ctx: &KsContext,
    ks: KeySpace,
    merged_l0: &mut IndexTable<P>,
    levels: IndexLevels,
    updates: RelocationUpdates<P>,
) -> IndexLevels {
    let frontier = updates.last_processed();
    let mut local = RelocationUpdates::new(frontier);
    let mut by_shard: BTreeMap<&[u8], RelocationUpdates<P>> = BTreeMap::new();
    for update in updates.into_updates() {
        if merged_l0.contains_key(update.reduced_key()) {
            local.push(update);
        } else if let Some((min_key, _)) = levels.shard_entry_for(update.reduced_key()) {
            by_shard
                .entry(min_key.as_slice())
                .or_insert_with(|| RelocationUpdates::new(frontier))
                .push(update);
        }
    }
    local.apply(merged_l0);
    if by_shard.is_empty() {
        return levels;
    }

    let new_shards = rewrite_shards(
        loader,
        ctx,
        ks,
        levels.shards(),
        by_shard,
        |shard_table, shard_updates| shard_updates.apply(shard_table),
    );

    if new_shards.is_empty() {
        // The cleanup emptied every rewritten shard and there were no
        // others: the cell is unsharded again, with nothing below L0.
        return IndexLevels::new();
    }
    IndexLevels::sharded(new_shards)
}

/// Prepares a table that is about to be written as the deepest level for
/// its key range (a promoted L1, or one shard of a sharded promote).
///
/// Entries below the WAL floor are dropped first: their data was already
/// reclaimed, e.g. records a relocation filter removed, so they can never
/// be read again. A promote rewrites the whole blob anyway, which makes it
/// the cheap place to reclaim that index space - the relocation cutoff pass
/// only sees the in-memory/L0 overlay, so without this the entries stay
/// forever. Tombstones are stripped last because nothing below this level
/// remains to be shadowed; in a key space with promoted records the floor
/// keeps them and turns the values below it into tombstones, so
/// `clean_self` drops each together with the flat entry it shadows (see
/// `IndexTable::retain_above_position`).
fn process_l1_blob<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ctx: &KsContext,
    table: &mut IndexTable<P>,
) {
    let floor = loader.min_position();
    let filtered = ctx.ks_config.relocation_filter().is_some();
    let _: bool = table.retain_positions(
        |position| position.at_or_above_cut(floor) && !(filtered && loader.reclaimed(position)),
        ctx.has_promoted(),
    );
    run_compactor(ctx, table);
    table.clean_self();
}

// todo - result of compactor is not applied to in-memory index for DirtyLoaded
fn run_compactor<P: IndexPosition>(ctx: &KsContext, index: &mut IndexTable<P>) {
    if let Some(compactor) = ctx.ks_config.compactor() {
        let pre_compact_len = index.len();
        index.compact_with(|iter| (compactor)(iter));
        let compacted = pre_compact_len.saturating_sub(index.len());
        ctx.metrics
            .compacted_keys
            .with_label_values(&[ctx.name()])
            .inc_by(compacted as u64);
    }
}

/// Writes the freshly-promoted L1 image. When auto-sharding is enabled
/// and the serialized blob exceeds the shard-split threshold, splits
/// in-memory and flushes one blob per shard. The split is a pure
/// in-memory partition of `new_l1` — no further shards are loaded
/// from disk.
fn write_promoted_l1<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ctx: &KsContext,
    ks: KeySpace,
    new_l1: IndexTable<P>,
) -> IndexLevels {
    let threshold = ctx.config.auto_shard_threshold();
    let serialized = ctx
        .ks_config
        .index_format()
        .serialize_index(&new_l1, &ctx.ks_config);
    if serialized.len() > threshold {
        return flush_split_l1(loader, ctx, ks, new_l1, threshold);
    }
    let pos = loader.flush(ks, &new_l1).expect("Failed to flush index");
    ctx.metrics
        .l1_bytes_written
        .with_label_values(&[ctx.name()])
        .inc_by(pos.frame_len() as u64);
    IndexLevels::promoted(pos)
}

/// Median-by-index splits `new_l1` until every shard's serialized
/// size is ≤ `size_limit`, then flushes each as its own WAL blob.
/// A shard that's still oversize after collapsing to a single entry
/// is written as-is — the WAL layer will panic if the frame exceeds
/// the fragment, matching the design's "reshape the keyspace" guidance.
fn flush_split_l1<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ctx: &KsContext,
    ks: KeySpace,
    new_l1: IndexTable<P>,
    size_limit: usize,
) -> IndexLevels {
    let entries: Vec<(Bytes, P)> = new_l1.iter().collect();
    let mut shard_tables: Vec<(Vec<u8>, Vec<u8>, IndexTable<P>)> = Vec::new();
    split_recursive(&entries, &ctx.ks_config, size_limit, &mut shard_tables);
    debug_assert!(
        !shard_tables.is_empty(),
        "split_recursive returned no shards for a non-empty L1",
    );

    let mut shards: BTreeMap<Vec<u8>, IndexShard> = BTreeMap::new();
    let total_bytes = flush_shard_tables(loader, ks, &shard_tables, &mut shards);
    ctx.metrics
        .l1_bytes_written
        .with_label_values(&[ctx.name()])
        .inc_by(total_bytes);
    ctx.metrics
        .l1_shards_total
        .with_label_values(&[ctx.name()])
        .inc_by(shards.len() as u64);
    ctx.metrics
        .l1_shard_split_total
        .with_label_values(&[ctx.name()])
        .inc();
    IndexLevels::sharded(shards)
}

/// Flushes each `(min_key, max_key, table)` triple as its own WAL blob
/// and inserts the resulting `IndexShard` into `target` keyed by
/// `min_key`. Returns the total `frame_len` written.
fn flush_shard_tables<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ks: KeySpace,
    tables: &[(Vec<u8>, Vec<u8>, IndexTable<P>)],
    target: &mut BTreeMap<Vec<u8>, IndexShard>,
) -> u64 {
    let mut total_bytes = 0u64;
    for (min_key, max_key, table) in tables {
        let pos = loader.flush(ks, table).expect("Failed to flush shard");
        total_bytes += pos.frame_len() as u64;
        target.insert(min_key.clone(), IndexShard::new(pos, max_key.clone()));
    }
    total_bytes
}

/// Re-sharding promote: partitions `merged_l0` by owning shard,
/// rewrites touched shards (re-splitting on overflow), and preserves
/// untouched shard positions.
fn write_sharded_promote<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ctx: &KsContext,
    ks: KeySpace,
    merged_l0: &IndexTable<P>,
    current_shards: &BTreeMap<Vec<u8>, IndexShard>,
) -> IndexLevels {
    // `iter_with_tombstones` collapses Removed→INVALID and discards the
    // original position. Use the loader's current position as the
    // placeholder so the merge path's monotonic-position assertion holds.
    let tombstone_placeholder = loader.current_position();
    let first_owner: &[u8] = current_shards
        .keys()
        .next()
        .map(Vec::as_slice)
        .expect("write_sharded_promote requires non-empty current_shards");

    // Owner = largest btree_key ≤ key. Keys below the first shard's
    // btree key fall to the first shard so they extend it leftward.
    // Partition keys borrow into `current_shards`, so the routing loop
    // does not allocate per dirty key.
    let mut partitions: BTreeMap<&[u8], IndexTable<P>> = BTreeMap::new();
    for (key, pos) in merged_l0.iter_with_tombstones() {
        let owner: &[u8] = current_shards
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key.as_ref())))
            .next_back()
            .map(|(bk, _)| bk.as_slice())
            .unwrap_or(first_owner);
        let table = partitions.entry(owner).or_default();
        if pos.is_valid() {
            table.insert(key, pos);
        } else {
            table.remove(key, tombstone_placeholder);
        }
    }

    let new_shards = rewrite_shards(
        loader,
        ctx,
        ks,
        current_shards,
        partitions,
        |shard_table, dirty_subset| {
            // Every partition holds keys for its shard, so it is written back.
            shard_table.merge_dirty_and_clean(&dirty_subset);
            true
        },
    );

    if new_shards.is_empty() {
        // Every shard got tombstoned out. Fall back to a single empty
        // L1 blob so the cell still has a valid post-promote shape.
        let empty = IndexTable::<P>::default();
        let pos = loader
            .flush(ks, &empty)
            .expect("Failed to flush empty post-collapse L1");
        return IndexLevels::promoted(pos);
    }

    IndexLevels::sharded(new_shards)
}

fn relocate_in_levels<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ctx: &KsContext,
    ks: KeySpace,
    levels: IndexLevels,
    relocate_positions: &HashSet<WalPosition>,
) -> IndexLevels {
    if relocate_positions.is_empty() {
        return levels;
    }

    let mut total_bytes: u64 = 0;
    let mut shards_rewritten: u64 = 0;

    let new_l0 = match levels.l0() {
        Some(pos) if relocate_positions.contains(&pos) => {
            let new_pos = reflush_blob_at(loader, ctx, ks, pos, "L0");
            total_bytes += new_pos.frame_len() as u64;
            Some(new_pos)
        }
        other => other,
    };

    let new_levels = if levels.is_sharded() {
        let mut new_shards: BTreeMap<Vec<u8>, IndexShard> = BTreeMap::new();
        for (btree_key, shard) in levels.shards().iter() {
            let new_pos = if relocate_positions.contains(&shard.position) {
                let p = reflush_blob_at(loader, ctx, ks, shard.position, "shard");
                total_bytes += p.frame_len() as u64;
                shards_rewritten += 1;
                p
            } else {
                shard.position
            };
            new_shards.insert(
                btree_key.clone(),
                IndexShard::new(new_pos, shard.max_key.clone()),
            );
        }
        match new_l0 {
            Some(l0) => IndexLevels::sharded_with_l0(l0, new_shards),
            None => IndexLevels::sharded(new_shards),
        }
    } else {
        let new_l1 = match levels.l1() {
            Some(pos) if relocate_positions.contains(&pos) => {
                let new_pos = reflush_blob_at(loader, ctx, ks, pos, "L1");
                total_bytes += new_pos.frame_len() as u64;
                Some(new_pos)
            }
            other => other,
        };
        match (new_l0, new_l1) {
            (None, None) => IndexLevels::new(),
            (Some(l0), None) => IndexLevels::single(l0),
            (None, Some(l1)) => IndexLevels::promoted(l1),
            (Some(l0), Some(l1)) => {
                let mut lvls = IndexLevels::single(l0);
                lvls.set(1, l1);
                lvls
            }
        }
    };

    if shards_rewritten > 0 {
        ctx.metrics
            .l1_shard_rewritten_total
            .with_label_values(&[ctx.name()])
            .inc_by(shards_rewritten);
        ctx.metrics
            .l1_shards_total
            .with_label_values(&[ctx.name()])
            .inc_by(shards_rewritten);
    }
    if total_bytes > 0 {
        ctx.metrics
            .l1_bytes_written
            .with_label_values(&[ctx.name()])
            .inc_by(total_bytes);
    }

    new_levels
}

/// Loads the blob at `pos` and reflushes it at a fresh WAL position.
/// `label` names the blob ("shard", "L0") for `expect` messages.
fn reflush_blob_at<P: IndexPosition, L: Loader<Position = P>>(
    loader: &L,
    ctx: &KsContext,
    ks: KeySpace,
    pos: WalPosition,
    label: &str,
) -> WalPosition {
    let table = loader
        .load(&ctx.ks_config, pos)
        .unwrap_or_else(|_| panic!("Failed to load {label} for sharded force-relocate"));
    loader
        .flush(ks, &table)
        .unwrap_or_else(|_| panic!("Failed to flush {label} for sharded force-relocate"))
}

/// Recursively bisect `entries` by index. Appends each chunk that
/// fits `size_limit` (or has a single entry, which is always
/// accepted) to `out`.
fn split_recursive<P: IndexPosition>(
    entries: &[(Bytes, P)],
    ks: &KeySpaceDesc,
    size_limit: usize,
    out: &mut Vec<(Vec<u8>, Vec<u8>, IndexTable<P>)>,
) {
    if entries.is_empty() {
        return;
    }
    let table = build_shard_table(entries);
    let serialized = ks.index_format().serialize_index(&table, ks);
    if serialized.len() <= size_limit || entries.len() == 1 {
        let (min_key, max_key) = shard_bounds(entries);
        out.push((min_key, max_key, table));
        return;
    }
    let mid = entries.len() / 2;
    split_recursive(&entries[..mid], ks, size_limit, out);
    split_recursive(&entries[mid..], ks, size_limit, out);
}

fn build_shard_table<P: IndexPosition>(entries: &[(Bytes, P)]) -> IndexTable<P> {
    let mut table = IndexTable::default();
    for (k, v) in entries {
        table.insert(k.clone(), *v);
    }
    table
}

pub struct SendGuard(#[allow(dead_code)] parking_lot::ArcMutexGuard<parking_lot::RawMutex, ()>);

// Rather than enable send_guard feature globally in parking_lot,
// using this just for flusher barrier
unsafe impl Send for SendGuard {}

#[cfg(test)]
mod tests;
