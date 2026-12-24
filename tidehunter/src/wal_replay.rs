//! WAL replay driver.
//!
//! Drives a [`ReplaySource`] through every replay frame and accumulates
//! per-cell writes into a [`ReplayBuffer`]. At end-of-stream the buffer is
//! drained into the [`LargeTable`] in bulk via `apply_replay_buffer`:
//!
//!   - one row lock per mutex shard instead of one per WAL record,
//!   - one per-cell sort + flat-buffer build instead of per-record BTreeMap
//!     inserts (see `replay_buffer` for the per-cell accumulator).
//!
//! The driver is generic over the value position `P`: natively it consumes a
//! [`WalIterator`] over WAL offsets, and a distributed coordinator consumes
//! its owner streams, with the batch-version position from
//! `distributed::hybrid`. Only the source differs; frame handling, batch
//! accounting and the apply path are shared.
//!
//! ## BatchStart handling
//!
//! A `WalEntry::BatchStart(N)` declares the next `N` frames as a single
//! atomic unit — if any of them is missing (CRC fail or EOF before the
//! count is reached) the whole batch must be discarded. The straightforward
//! approach was to buffer those `N` entries into a `VecDeque` and only
//! dispatch once the batch completed; profiling showed the deque was a
//! ~26% bottleneck because its 88-byte slots get evicted from L1 between
//! the push pass and the drain pass.
//!
//! Instead we apply each in-batch record inline, the same as any other
//! WAL record, while remembering the BatchStart's position. If the batch
//! is interrupted, `apply_replay_buffer` receives that position as a cutoff
//! and silently drops any per-cell entries whose position does not precede
//! it. Per-cell entries are pushed in write order — the per-cell buffer is
//! already sorted — so the cutoff translates to a single `partition_point` +
//! `truncate` at apply time.
//!
//! Lives in its own module so `db.rs` doesn't carry the loop body.

use crate::compressed_batch::{InnerIter, decompress_wal_entry};
use crate::db::{DbError, WalEntry};
use crate::index::index_table::IndexTable;
use crate::key_shape::{KeyShape, KeySpace, KeySpaceDesc};
use crate::large_table::{LargeTable, Loader};
use crate::metrics::Metrics;
use crate::replay_buffer::ReplayBuffer;
use crate::wal::position::{IndexCut, IndexPosition, WalPosition};
use crate::wal::tracker::SharedLastProcessed;
use crate::wal::{WalError, WalIterator, WalRandomRead, WalWriter};
use parking_lot::Mutex;

/// One unit of replay input, already decoded into a [`WalEntry`]. `P` is the
/// value position: a WAL offset natively, a batch version for the distributed
/// coordinator.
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
/// Implementations own the transport detail (a local WAL iterator, an owner
/// RPC pull) and report end-of-input as `Ok(None)`. A torn tail is not an
/// error: the source decides what counts as an acceptable end (natively the
/// first bad CRC or end-of-WAL; distributed, a Version-B-truncated tail).
pub(crate) trait ReplaySource<P: IndexPosition> {
    type Error: std::fmt::Debug;
    /// What `finish` yields — natively the writer positioned after replay.
    type Output;

    fn next(&mut self) -> Result<Option<ReplayFrame<P>>, Self::Error>;

    /// Consumes the source. `cutoff` is `Some(position)` when replay ended
    /// inside a `BatchStart` group, so a source that must rewind its writer to
    /// the group's first position receives it here.
    fn finish(self, cutoff: Option<P>) -> Result<Self::Output, Self::Error>;
}

/// Counters accumulated during one replay pass for open-time diagnostics.
impl ReplaySpillStats {
    #[inline(always)]
    fn record_replay_entry<const SPILL: bool>(&mut self) {
        if SPILL {
            self.entries_replayed += 1;
        }
    }
}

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
///
/// The two sides carry their own error types: a source reports its transport
/// error (natively [`WalError`]), the index its loader's (natively
/// [`DbError`]).
#[derive(Debug)]
pub(crate) enum ReplayError<S, I = S> {
    Source(S),
    Index(I),
    /// A background worker failed while replay applied an entry.
    Background(DbError),
}

impl<S, I> ReplayError<S, I> {
    /// Collapse into the database error type. Native replay's source error is
    /// [`WalError`], which converts; a source with its own error type reports
    /// through [`std::fmt::Display`] instead.
    pub(crate) fn into_db_error(self) -> DbError
    where
        S: Into<DbError>,
        I: Into<DbError>,
    {
        match self {
            Self::Source(error) => error.into(),
            Self::Index(error) => error.into(),
            Self::Background(error) => error,
        }
    }
}

impl<S: std::fmt::Display, I: std::fmt::Display> std::fmt::Display for ReplayError<S, I> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Source(error) => write!(f, "replay source failed: {error}"),
            Self::Index(error) => write!(f, "applying a replayed entry failed: {error}"),
            Self::Background(error) => write!(f, "replay apply failed: {error:?}"),
        }
    }
}

/// The native source: a WAL iterator over the value WAL.
///
/// Replay stops at the first bad CRC or at the end of the WAL, which is the
/// native recovery contract: a tail that does not verify is not applied.
///
/// The iterator alone is not the source: the writer it becomes must publish
/// its externally observed `last_processed` into the handle the key space
/// contexts were built on, or a reader would never see replay's progress.
pub(crate) struct WalReplaySource {
    pub(crate) iterator: WalIterator,
    pub(crate) last_processed: SharedLastProcessed,
}

impl ReplaySource<WalPosition> for WalReplaySource {
    type Error = WalError;
    type Output = WalWriter;

    fn next(&mut self) -> Result<Option<ReplayFrame<WalPosition>>, Self::Error> {
        let (position, raw_entry) = match WalIterator::next(&mut self.iterator) {
            Ok(frame) => frame,
            Err(WalError::Crc(_) | WalError::EndOfWal) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(Some(match WalEntry::from_bytes(raw_entry) {
            WalEntry::BatchStart(count) => ReplayFrame::BatchStart { position, count },
            entry => ReplayFrame::Entry { position, entry },
        }))
    }

    fn finish(self, cutoff: Option<WalPosition>) -> Result<Self::Output, Self::Error> {
        Ok(self.iterator.into_writer_with_last_processed(
            cutoff.map(|position| position.offset()),
            self.last_processed,
        ))
    }
}

/// The frontier of the records replay has applied: the position of the last
/// frame it saw, hence the cut below which every replayed write is in the
/// index. Natively a WAL offset, distributed a batch version.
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

    fn position(&self) -> Option<P> {
        *self.applied.lock()
    }

    fn cut(&self) -> Option<P::Cut> {
        self.position().map(IndexPosition::frontier)
    }
}

/// The [`Loader`] replay applies through: the caller's loader for everything
/// that touches storage (index blob reads and writes, the value WAL floor),
/// with the frontier questions answered by [`ReplayFrontier`] instead of a
/// live tracker.
///
/// No tracker exists while replay runs: the value WAL writer, which publishes
/// `last_processed`, is created when replay finishes. A cell that a spill
/// flushes must still record how far replay has come, so the frontier is the
/// replay loop's own.
struct ReplayLoader<'a, L: Loader> {
    inner: &'a L,
    frontier: &'a ReplayFrontier<L::Position>,
}

impl<L: Loader> Loader for ReplayLoader<'_, L> {
    type Position = L::Position;
    type Error = L::Error;

    fn load(
        &self,
        ks: &KeySpaceDesc,
        position: WalPosition,
    ) -> Result<IndexTable<L::Position>, L::Error> {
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

    fn flush(&self, ks: KeySpace, data: &IndexTable<L::Position>) -> Result<WalPosition, L::Error> {
        self.inner.flush(ks, data)
    }

    fn last_processed(&self) -> <L::Position as IndexPosition>::Cut {
        // Before the first frame there is nothing to be processed: `NONE` is
        // the frontier before any write on every position type.
        self.frontier
            .cut()
            .unwrap_or(<L::Position as IndexPosition>::Cut::NONE)
    }

    fn current(&self) -> <L::Position as IndexPosition>::Cut {
        self.last_processed()
    }

    fn min_position(&self) -> <L::Position as IndexPosition>::Cut {
        self.inner.min_position()
    }

    fn current_position(&self) -> L::Position {
        // A spill only runs with a non-empty buffer, and every buffered entry
        // came from a frame that advanced the frontier. The placeholder must
        // order at or above every entry a flush merges, and the flush drops
        // the entries at the cut itself (`retain_processed` keeps positions
        // strictly below it), so the last applied position is that tail.
        self.frontier.position().expect(
            "replay asked for its tail position before applying a record; a spill cannot be empty",
        )
    }

    fn flushed_at_bytes(&self, cut: <L::Position as IndexPosition>::Cut) -> u64 {
        self.inner.flushed_at_bytes(cut)
    }
}

/// Replays `source` into `large_table` and returns the source's output.
///
/// ## Bounded buffer
///
/// Replay accumulates a write per record and applies the buffer in bulk (one
/// row lock per cell instead of one per record, one sort per cell). The buffer
/// would otherwise hold every record between the control region's
/// `last_position` and the WAL tail, which on a database whose snapshot lags
/// its writes is the whole log: tens of GiB for a large fill, and the reason a
/// reopen can exceed the memory of the fill itself.
///
/// So replay *spills*: when the buffer reaches
/// [`LargeTable::replay_buffer_budget`] (the dirty bound the live write path
/// already allows itself, one `max_dirty_keys` per cell) and no `BatchStart`
/// group is open, it merges the buffer into the cells and flushes every cell
/// above its bound synchronously on this thread, then continues with an empty
/// buffer. Spilling only at a batch boundary keeps the end-of-stream cutoff
/// correct: a group's members are applied inline into the buffer, so they are
/// never split across a spill.
///
/// This deviates from the paper's §3.4 order, which starts the flusher threads
/// only after replay. The spill keeps crash consistency: it stores no control
/// region, the index blobs it writes lie above every position the stored
/// control region names, and a crash before the next store reopens from the
/// stored `replay_from` and replays the same records. The first snapshot after
/// replay keeps the existing order (index WAL fsync, value WAL fsync, then the
/// control region store), so the blobs a spill wrote become referenced only
/// after they are durable.
pub(crate) fn replay_wal<
    P: IndexPosition,
    S: ReplaySource<P>,
    L: Loader<Position = P> + Sync,
    const SPILL: bool,
>(
    large_table: &LargeTable<P>,
    key_shape: &KeyShape,
    mut source: S,
    metrics: &Metrics,
    loader: &L,
    stats: &mut ReplaySpillStats,
    spill_cap: Option<usize>,
) -> Result<S::Output, ReplayError<S::Error, L::Error>> {
    let frontier = ReplayFrontier::<P>::new();
    let loader = ReplayLoader {
        inner: loader,
        frontier: &frontier,
    };
    let mut buffer = ReplayBuffer::<P>::new(key_shape);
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
    let spill_budget = if SPILL {
        let cap = spill_cap.expect("spill enabled without a cap");
        large_table.replay_buffer_budget().min(cap)
    } else {
        0
    };
    if SPILL {
        stats.replay_buffer_budget = spill_budget;
    }

    loop {
        // Spill between frames, and only at a batch boundary: a `BatchStart`
        // group's members are applied inline, so they must reach the cells
        // together or a later cutoff could not discard the whole group.
        // `num_entries` overshoots the budget by at most the last frame's
        // records.
        if SPILL && batch_remaining == 0 && loader.flush_supported() {
            let buffered = buffer.num_entries();
            if buffered >= spill_budget {
                let spill_started = std::time::Instant::now();
                large_table
                    .spill_replay_buffer(&mut buffer, &loader)
                    .map_err(ReplayError::Index)?;
                let spill_ns =
                    u64::try_from(spill_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                stats.spills += 1;
                stats.spill_total_ns = stats.spill_total_ns.saturating_add(spill_ns);
                stats.spill_max_ns = stats.spill_max_ns.max(spill_ns);
                stats.replay_buffer_budget = spill_budget;
                #[cfg(test)]
                {
                    spills += 1;
                    hooks::after_spill(hooks::Spill {
                        ordinal: spills,
                        buffered,
                        budget: spill_budget,
                    });
                }
            }
        }
        let Some(frame) = source.next().map_err(ReplayError::Source)? else {
            break;
        };
        let (position, entry) = match frame {
            ReplayFrame::BatchStart { position, count } => {
                // A batch opened inside another batch is a writer bug, exactly
                // as an unexpected entry kind inside a batch is: keep the same
                // loud failure the entry-level match used to produce.
                if batch_remaining > 0 {
                    panic!(
                        "encountered entry BatchStart({count}) at position {position:?} during replay, while expected record or tombstone"
                    );
                }
                // `BatchStart(0)` is unreachable from the writer: only
                // `Db::write_batch_into_wal` (`db.rs:649`) constructs a
                // `BatchStart`, with `entries.len() as u32`, and
                // `Db::do_write_batch` (`db.rs:439-441`) short-circuits empty
                // batches before that call. CRC has already validated this
                // frame's bytes, so a 0 here is a writer bug, not random
                // corruption. Asserting loudly is strictly better than
                // skipping silently — a silent skip would mask the bug and a
                // forged 0 here would still be catastrophic anyway (it would
                // latch `batch_start_position` forever and the apply-time
                // cutoff would drop every record past this frame).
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
        if SPILL {
            frontier.advance(position);
        }

        // Inside a BatchStart group: apply inline and tick down the counter.
        // The `batch_start_position` carried forward lets us drop these
        // records at apply time if the batch never completes.
        if batch_remaining > 0 {
            match entry {
                WalEntry::Record(ks, k, _v, relocated) => {
                    metrics.replayed_wal_records.inc();
                    stats.record_replay_entry::<SPILL>();
                    let context = large_table.ks_context(ks);
                    if !relocated && !context.destroyed() {
                        let reduced_key = context.ks_config.reduced_key_bytes(k);
                        let cell = context.ks_config.cell_id(&reduced_key);
                        buffer.insert::<SPILL>(ks, cell, reduced_key, position);
                    }
                }
                WalEntry::Remove(ks, k) => {
                    metrics.replayed_wal_records.inc();
                    stats.record_replay_entry::<SPILL>();
                    let context = large_table.ks_context(ks);
                    if !context.destroyed() {
                        let reduced_key = context.ks_config.reduced_key_bytes(k);
                        let cell = context.ks_config.cell_id(&reduced_key);
                        buffer.remove::<SPILL>(ks, cell, reduced_key, position);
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
                stats.record_replay_entry::<SPILL>();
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
                buffer.insert::<SPILL>(ks, cell, reduced_key, position);
            }
            WalEntry::Index(_ks, _bytes) => {
                unreachable!("Should not have index entries in wal");
            }
            WalEntry::Remove(ks, k) => {
                metrics.replayed_wal_records.inc();
                stats.record_replay_entry::<SPILL>();
                let context = large_table.ks_context(ks);
                if context.destroyed() {
                    continue;
                }
                let reduced_key = context.ks_config.reduced_key_bytes(k);
                let cell = context.ks_config.cell_id(&reduced_key);
                buffer.remove::<SPILL>(ks, cell, reduced_key, position);
            }
            WalEntry::BatchStart(_) => {
                // A source reports batch boundaries as `ReplayFrame`, never as
                // an entry: only the source knows the group's anchor position.
                unreachable!("replay source yielded BatchStart as an entry");
            }
            WalEntry::DropCells(ks, from_cell, to_cell) => {
                metrics.replayed_wal_records.inc();
                stats.record_replay_entry::<SPILL>();
                let context = large_table.ks_context(ks);
                if context.destroyed() {
                    continue;
                }
                // Drop on both sides: the buffer (so pre-drop writes don't
                // resurrect at apply time) and `large_table` (in case the
                // cells exist as Unloaded entries from a CR snapshot loaded
                // at replay start).
                buffer.drop_cells_in_range::<SPILL>(ks, &from_cell, &to_cell);
                large_table
                    .drop_cells_in_range(context, &from_cell, &to_cell)
                    .map_err(ReplayError::Background)?;
            }
            entry @ WalEntry::CompressedBatch(..) => {
                // A compressed batch is one durable WAL frame — either it
                // CRC-verifies (full batch present) or it does not. There is
                // no half-state, so we apply every inner entry
                // unconditionally; all of them share `position`.
                let decompressed = decompress_wal_entry(entry).expect("matched above");
                for inner in InnerIter::new(decompressed) {
                    metrics.replayed_wal_records.inc();
                    stats.record_replay_entry::<SPILL>();
                    match inner {
                        WalEntry::Record(ks, key, _value, _relocated) => {
                            let context = large_table.ks_context(ks);
                            if context.destroyed() {
                                continue;
                            }
                            let reduced_key = context.ks_config.reduced_key_bytes(key);
                            let cell = context.ks_config.cell_id(&reduced_key);
                            buffer.insert::<SPILL>(ks, cell, reduced_key, position);
                        }
                        WalEntry::Remove(ks, key) => {
                            let context = large_table.ks_context(ks);
                            if context.destroyed() {
                                continue;
                            }
                            let reduced_key = context.ks_config.reduced_key_bytes(key);
                            let cell = context.ks_config.cell_id(&reduced_key);
                            buffer.remove::<SPILL>(ks, cell, reduced_key, position);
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
    large_table.apply_replay_buffer(buffer, batch_start_position, &loader);
    source
        .finish(batch_start_position)
        .map_err(ReplayError::Source)
}

#[cfg(test)]
pub(crate) mod hooks;

#[cfg(test)]
mod tests;
