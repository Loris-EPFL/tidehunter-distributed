//! The replay driver of the distributed store.
//!
//! Drives a [`ReplaySource`] through every replay frame and accumulates
//! per-cell writes into a [`ReplayBuffer`]. It follows native `wal_replay`:
//! at end-of-stream the buffer is drained into the [`LargeTable`] in bulk (one
//! row lock per mutex shard, one sort per cell). The distributed store needs
//! its own driver for two things native replay does not have: its input is the
//! merge of the owner streams with batch versions as positions, and the buffer
//! is *spilled* into the cells when the WAL is larger than the memory the live
//! write path allows itself.
//!
//! ## BatchStart handling
//!
//! A `BatchStart` frame declares the next `count` frames as a single atomic
//! unit — if any of them is missing the whole batch must be discarded. As in
//! native replay, each in-batch record is applied inline while the batch's
//! first position is remembered; if the batch is interrupted, the apply path
//! receives that position as a cutoff and drops every entry that does not
//! precede it.

use crate::compressed_batch::{InnerIter, decompress_wal_entry};
use crate::db::WalEntry;
use crate::index::index_table::IndexTable;
use crate::index::position::{IndexCut, IndexPosition};
use crate::key_shape::{KeyShape, KeySpace, KeySpaceDesc};
use crate::large_table::{LargeTable, Loader};
use crate::metrics::Metrics;
use crate::replay_buffer::ReplayBuffer;
use crate::wal::WalRandomRead;
use crate::wal::position::WalPosition;
use parking_lot::Mutex;

/// One unit of replay input, already decoded into a [`WalEntry`]. `P` is the
/// value position: a batch version in the distributed store.
pub(crate) enum ReplayFrame<P: IndexPosition> {
    /// Opens an atomic group of `count` entries. `position` is the group's
    /// first position; it is both the rewind point when the group is torn and
    /// the cutoff below which already-applied entries must be discarded.
    BatchStart { position: P, count: u32 },
    /// One entry at `position`. A `BatchStart` group's members carry their own
    /// positions in ascending order.
    Entry { position: P, entry: WalEntry },
}

/// A replay input stream.
///
/// Implementations own the transport detail and report end-of-input as
/// `Ok(None)`. A torn tail is not an error: the source decides what counts as
/// an acceptable end.
pub(crate) trait ReplaySource<P: IndexPosition> {
    type Error: std::fmt::Debug;
    /// What `finish` yields.
    type Output;

    fn next(&mut self) -> Result<Option<ReplayFrame<P>>, Self::Error>;

    /// Consumes the source. `cutoff` is `Some(position)` when replay ended
    /// inside a `BatchStart` group, so a source that must rewind its writer to
    /// the group's first position receives it here.
    fn finish(self, cutoff: Option<P>) -> Result<Self::Output, Self::Error>;
}

/// Counters accumulated during one replay pass for open-time diagnostics.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ReplaySpillStats {
    /// Records and tombstones the replay driver processed.
    pub(crate) entries_replayed: u64,
    /// Replay-buffer entry budget at the last spill, or at replay start when
    /// no spill ran.
    pub(crate) replay_buffer_budget: usize,
    /// Number of replay-buffer spills.
    pub(crate) spills: u64,
    /// Total wall time spent in replay-buffer spills.
    pub(crate) spill_total_ns: u64,
    /// Longest single replay-buffer spill.
    pub(crate) spill_max_ns: u64,
}

/// Replay failure: the source failed, or applying an entry to the index did.
#[derive(Debug)]
pub(crate) enum ReplayError<S, I> {
    Source(S),
    Index(I),
}

impl<S: std::fmt::Display, I: std::fmt::Display> std::fmt::Display for ReplayError<S, I> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Source(error) => write!(f, "replay source failed: {error}"),
            Self::Index(error) => write!(f, "applying a replayed entry failed: {error}"),
        }
    }
}

/// The frontier of the records replay has applied: the position of the last
/// frame it saw, hence the cut below which every replayed write is in the
/// index.
///
/// The replay thread is the only writer; the loader hands reads to the apply
/// path, which may run on rayon workers, so the frontier sits behind a mutex
/// rather than a `Cell`.
struct ReplayFrontier<P: IndexPosition> {
    applied: Mutex<Option<P>>,
}

impl<P: IndexPosition> ReplayFrontier<P> {
    fn new() -> Self {
        Self {
            applied: Mutex::new(None),
        }
    }

    /// Publish `position` as applied. The driver feeds frames in ascending
    /// order, so the stored position only grows and no ordering check is
    /// needed.
    fn advance(&self, position: P) {
        *self.applied.lock() = Some(position);
    }

    fn cut(&self) -> Option<P::Cut> {
        self.applied.lock().map(IndexPosition::frontier)
    }
}

/// The [`Loader`] replay applies through: the caller's loader for everything
/// that touches storage, with the frontier questions answered by
/// [`ReplayFrontier`] instead of the live cuts.
///
/// A cell that a spill flushes must record how far replay has come, so the
/// frontier is the replay loop's own.
struct ReplayLoader<'a, P: IndexPosition, L: Loader<P>> {
    inner: &'a L,
    frontier: &'a ReplayFrontier<P>,
}

impl<P: IndexPosition, L: Loader<P>> Loader<P> for ReplayLoader<'_, P, L> {
    type Error = L::Error;

    fn load(&self, ks: &KeySpaceDesc, position: WalPosition) -> Result<IndexTable<P>, L::Error> {
        self.inner.load(ks, position)
    }

    fn index_reader(&self, position: WalPosition) -> Result<WalRandomRead, L::Error> {
        self.inner.index_reader(position)
    }

    fn index_scan_reader(&self, position: WalPosition) -> Result<WalRandomRead, L::Error> {
        self.inner.index_scan_reader(position)
    }

    fn flush_supported(&self) -> bool {
        self.inner.flush_supported()
    }

    fn flush(&self, ks: KeySpace, data: &IndexTable<P>) -> Result<WalPosition, L::Error> {
        self.inner.flush(ks, data)
    }

    fn last_processed_wal_position(&self) -> P::Cut {
        // Before the first frame there is nothing to be processed: `NONE` is
        // the frontier before any write on every position type.
        self.frontier.cut().unwrap_or(P::Cut::NONE)
    }

    #[expect(clippy::expect_used, reason = "a spill cannot be empty")]
    fn current_wal_position(&self) -> P::Offset {
        // A spill only runs with a non-empty buffer, and every buffered entry
        // came from a frame that advanced the frontier. The tail must order at
        // or above every entry a flush merges, and the flush drops the entries
        // at the cut itself, so the cut of the last applied position is it.
        P::cut_offset(self.frontier.cut().expect(
            "replay asked for its tail position before applying a record; a spill cannot be empty",
        ))
    }

    fn min_wal_position(&self) -> P::Offset {
        self.inner.min_wal_position()
    }

    fn flushed_at_bytes(&self, cut: P::Cut) -> u64 {
        self.inner.flushed_at_bytes(cut)
    }

    fn retain_live_entries(
        &self,
        table: &mut IndexTable<P>,
        ks: &KeySpaceDesc,
        keep_tombstones: bool,
    ) {
        self.inner.retain_live_entries(table, ks, keep_tombstones);
    }
}

/// Replays `source` into `large_table` and returns the source's output.
///
/// ## Bounded buffer
///
/// Replay accumulates a write per record and applies the buffer in bulk. The
/// buffer would otherwise hold every record between the control region's cut
/// and the WAL tail, which on a database whose snapshot lags its writes is the
/// whole log.
///
/// So replay *spills*: when the buffer reaches
/// [`LargeTable::replay_buffer_budget`] (the dirty bound the live write path
/// already allows itself, one `max_dirty_keys` per cell), capped by
/// `spill_cap`, and no `BatchStart` group is open, it merges the buffer into
/// the cells and flushes every cell above its bound synchronously on this
/// thread, then continues with an empty buffer. Spilling only at a batch
/// boundary keeps the end-of-stream cutoff correct: a group's members are
/// applied inline into the buffer, so they are never split across a spill.
///
/// The spill keeps crash consistency: it stores no control region, the index
/// blobs it writes lie above every position the stored control region names,
/// and a crash before the next store reopens from the stored cut and replays
/// the same records.
pub(crate) fn replay_wal<P: IndexPosition, S: ReplaySource<P>, L: Loader<P> + Sync>(
    large_table: &LargeTable<P>,
    key_shape: &KeyShape,
    mut source: S,
    metrics: &Metrics,
    loader: &L,
    stats: &mut ReplaySpillStats,
    spill_cap: usize,
) -> Result<S::Output, ReplayError<S::Error, L::Error>> {
    let frontier = ReplayFrontier::<P>::new();
    let loader = ReplayLoader {
        inner: loader,
        frontier: &frontier,
    };
    let mut buffer = ReplayBuffer::<P>::new(key_shape);
    // Entries pushed into `buffer` since the last spill. A `DropCells` removes
    // some of them without lowering the count, which only spills earlier.
    let mut buffered: usize = 0;
    // Number of records still expected inside the currently-open BatchStart
    // group. `0` means we're not inside a batch.
    let mut batch_remaining: u32 = 0;
    // Position of the BatchStart frame. `Some(_)` only while a batch is open;
    // serves both as the `finish` rewind argument and as the apply-time cutoff
    // if replay terminates with a partial batch.
    let mut batch_start_position: Option<P> = None;
    // Spills before this one; reported to the test hook only.
    #[cfg(test)]
    let mut spills: usize = 0;
    let spill_budget = large_table.replay_buffer_budget().min(spill_cap);
    stats.replay_buffer_budget = spill_budget;

    loop {
        // Spill between frames, and only at a batch boundary: a `BatchStart`
        // group's members are applied inline, so they must reach the cells
        // together or a later cutoff could not discard the whole group.
        // `buffered` overshoots the budget by at most the last frame's records.
        if batch_remaining == 0 && buffered >= spill_budget && loader.flush_supported() {
            let spill_started = std::time::Instant::now();
            let full = std::mem::replace(&mut buffer, ReplayBuffer::new(key_shape));
            large_table
                .spill_replay_buffer(full, &loader)
                .map_err(ReplayError::Index)?;
            let spill_ns = u64::try_from(spill_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            stats.spills += 1;
            stats.spill_total_ns = stats.spill_total_ns.saturating_add(spill_ns);
            stats.spill_max_ns = stats.spill_max_ns.max(spill_ns);
            #[cfg(test)]
            {
                spills += 1;
                hooks::after_spill(hooks::Spill {
                    ordinal: spills,
                    buffered,
                    budget: spill_budget,
                });
            }
            buffered = 0;
        }
        let Some(frame) = source.next().map_err(ReplayError::Source)? else {
            break;
        };
        let (position, entry) = match frame {
            ReplayFrame::BatchStart { position, count } => {
                // A batch opened inside another batch is a writer bug.
                if batch_remaining > 0 {
                    panic!(
                        "encountered entry BatchStart({count}) at position {position:?} during replay, while expected record or tombstone"
                    );
                }
                // The writer never opens an empty batch, and the bytes are
                // verified: a 0 is a writer bug that would latch the cutoff and
                // drop every record past this frame.
                assert!(
                    count > 0,
                    "WalEntry::BatchStart(0) at {position:?} — writer invariant violated"
                );
                batch_start_position = Some(position);
                batch_remaining = count;
                continue;
            }
            ReplayFrame::Entry { position, entry } => (position, entry),
        };

        // The frame is applied (or deliberately skipped: a relocated copy, a
        // destroyed keyspace). Publishing it here means a spill between
        // frames flushes with a cut that covers everything replay has seen.
        frontier.advance(position);

        // Inside a BatchStart group: apply inline and tick down the counter.
        // The `batch_start_position` carried forward lets us drop these
        // records at apply time if the batch never completes.
        if batch_remaining > 0 {
            match entry {
                WalEntry::Record(ks, k, _v, relocated) => {
                    metrics.replayed_wal_records.inc();
                    stats.entries_replayed += 1;
                    let context = large_table.ks_context(ks);
                    if !relocated && !context.destroyed() {
                        let reduced_key = context.ks_config.reduced_key_bytes(k);
                        let cell = context.ks_config.cell_id(&reduced_key);
                        buffer.insert(ks, cell, reduced_key, position);
                        buffered += 1;
                    }
                }
                WalEntry::Remove(ks, k) => {
                    metrics.replayed_wal_records.inc();
                    stats.entries_replayed += 1;
                    let context = large_table.ks_context(ks);
                    if !context.destroyed() {
                        let reduced_key = context.ks_config.reduced_key_bytes(k);
                        let cell = context.ks_config.cell_id(&reduced_key);
                        buffer.remove(ks, cell, reduced_key, position);
                        buffered += 1;
                    }
                }
                other => panic!(
                    "encountered entry {other:?} at position {position:?} during replay, while expected record or tombstone"
                ),
            }
            batch_remaining -= 1;
            if batch_remaining == 0 {
                batch_start_position = None;
            }
            continue;
        }

        match entry {
            WalEntry::Record(ks, k, _v, relocated) => {
                metrics.replayed_wal_records.inc();
                stats.entries_replayed += 1;
                if relocated {
                    // Nothing needs to be done for the relocated record
                    continue;
                }
                let context = large_table.ks_context(ks);
                if context.destroyed() {
                    continue;
                }
                let reduced_key = context.ks_config.reduced_key_bytes(k);
                let cell = context.ks_config.cell_id(&reduced_key);
                buffer.insert(ks, cell, reduced_key, position);
                buffered += 1;
            }
            WalEntry::Index(_ks, _bytes) => {
                unreachable!("Should not have index entries in wal");
            }
            WalEntry::Remove(ks, k) => {
                metrics.replayed_wal_records.inc();
                stats.entries_replayed += 1;
                let context = large_table.ks_context(ks);
                if context.destroyed() {
                    continue;
                }
                let reduced_key = context.ks_config.reduced_key_bytes(k);
                let cell = context.ks_config.cell_id(&reduced_key);
                buffer.remove(ks, cell, reduced_key, position);
                buffered += 1;
            }
            WalEntry::BatchStart(_) => {
                // A source reports batch boundaries as `ReplayFrame`, never as
                // an entry: only the source knows the group's anchor position.
                unreachable!("replay source yielded BatchStart as an entry");
            }
            WalEntry::DropCells(ks, from_cell, to_cell) => {
                metrics.replayed_wal_records.inc();
                stats.entries_replayed += 1;
                let context = large_table.ks_context(ks);
                if context.destroyed() {
                    continue;
                }
                // Drop on both sides: the buffer (so pre-drop writes don't
                // resurrect at apply time) and `large_table` (in case the
                // cells exist as Unloaded entries from a CR snapshot loaded
                // at replay start).
                buffer.drop_cells_in_range(ks, &from_cell, &to_cell);
                large_table.drop_cells_in_range(context, &from_cell, &to_cell);
            }
            entry @ WalEntry::CompressedBatch(..) => {
                // A compressed batch is one durable frame, so every inner entry
                // applies; all of them share `position`.
                let Some(decompressed) = decompress_wal_entry(entry) else {
                    unreachable!("matched above");
                };
                for inner in InnerIter::new(decompressed) {
                    metrics.replayed_wal_records.inc();
                    stats.entries_replayed += 1;
                    match inner {
                        WalEntry::Record(ks, key, _value, _relocated) => {
                            let context = large_table.ks_context(ks);
                            if context.destroyed() {
                                continue;
                            }
                            let reduced_key = context.ks_config.reduced_key_bytes(key);
                            let cell = context.ks_config.cell_id(&reduced_key);
                            buffer.insert(ks, cell, reduced_key, position);
                            buffered += 1;
                        }
                        WalEntry::Remove(ks, key) => {
                            let context = large_table.ks_context(ks);
                            if context.destroyed() {
                                continue;
                            }
                            let reduced_key = context.ks_config.reduced_key_bytes(key);
                            let cell = context.ks_config.cell_id(&reduced_key);
                            buffer.remove(ks, cell, reduced_key, position);
                            buffered += 1;
                        }
                        other => panic!(
                            "Unexpected inner entry in CompressedBatch at {position:?}: {other:?}"
                        ),
                    }
                }
            }
        }
    }

    // If replay ended mid-batch, anything we already buffered at or after
    // `batch_start_position` is from an incomplete batch and must be
    // discarded. `None` (= complete or no batch) keeps everything.
    large_table.apply_replay_buffer_hybrid(buffer, batch_start_position, &loader);
    source
        .finish(batch_start_position)
        .map_err(ReplayError::Source)
}

#[cfg(test)]
pub(crate) mod hooks;

#[cfg(test)]
mod tests;
