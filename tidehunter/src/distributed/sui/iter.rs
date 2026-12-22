//! Native iterators over the distributed index.
//!
//! The hybrid keeps the index in the coordinator's `LargeTable`, not in a
//! native [`crate::db::Db`], so an ordered walk cannot hold a `Db` or a
//! `DbCheckpoint`. It holds a [`HybridIterSource`] instead: the three calls
//! [`crate::iterators::db_iterator::IterationSource`] makes (`ks`, `next_cell`,
//! `next_entry`). The index walk is the hybrid table's, at the view's cut; the
//! value of each entry is then fetched from its owner by position, as native
//! `Db::next_entry` reads the record of a `WalPosition`. Bounds, key reduction,
//! reversal and the skip/stop rules stay in the native `DbIterator`, so a
//! remote database iterates exactly as a native one does.
//!
//! A refill walks up to N index entries ahead and resolves their positions as
//! one owner-grouped value page ([`ValueReader::read_many_entries`]) in a
//! bounded FIFO, so a scan waits for one owner round trip per page instead of
//! one per record. The page keeps the scalar walk's cursor, cut, cell and
//! tombstone-skip rules; a retired-member page failure falls back to the scalar
//! read for every entry of that page, exactly as `get_many_with` does. The
//! iterator owns the FIFO, so the read-ahead takes no lock.
//!
//! A live iterator is native's `IterationSource::Db`: unfiltered, no latch.
//! A held [`RemoteCheckpoint`] is native's `DbCheckpoint`: it pins the current
//! publication cut and every read is filtered to versions below it, so a
//! concurrent overwrite stays invisible to the view (plan invariant I6). The
//! latch lives in the source, so it is released exactly when the iterator that
//! reads the view is dropped; there is no separate snapshot lifetime to get
//! wrong.

use super::remote_error;
use crate::cell::CellId;
use crate::db::DbResult;
use crate::distributed::hybrid::loader::CutLatch;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::table::ResolvedValue;
use crate::distributed::remote_db::ConcurrentRemoteDatabase;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::index::index_format::IndexIterCaches;
use crate::iterators::db_iterator::{DbIterator, IterationSource};
use crate::iterators::{DistributedIterSource, IteratorResult};
use crate::key_shape::{KeyIndexing, KeySpace, KeySpaceDesc};
use minibytes::Bytes;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Default number of index entries one refill walks and fetches ahead.
const DEFAULT_PREFETCH: usize = 64;
/// Maximum read-ahead window: the value path's maximum page size.
const MAX_PREFETCH: usize = 256;

/// Cumulative clocks and batch counters of distributed iterators, exported as
/// `iterator_*` metrics.
///
/// `fetch_ns` is the wall time of the value fetch, batched or scalar fallback:
/// the owner wait plus the inline value decode that call returns. `local_ns`
/// is the rest of `next_entry` (index walk, queue and refill bookkeeping), and
/// `index_ns` is the index-walk part of it. `gap_ns` is the time between two
/// `next_entry` calls: the caller's own local work per record (a scan's value
/// decode, digest and accumulator). Local serial work per record is
/// `local_ns + gap_ns`, remote wait is `fetch_ns`. All stores and loads are
/// `Relaxed`: these are independent statistics, never a data hand-off. Each
/// iterator accumulates its counters locally and publishes them once when the
/// walk is dropped; a concurrent scrape loads the cumulative counters
/// independently, so it is not a global cut across calls, and `local_ns` is
/// accumulated per call rather than derived at read time.
#[derive(Default)]
pub(super) struct IteratorScanMetrics {
    next_calls: AtomicU64,
    total_ns: AtomicU64,
    fetch_ns: AtomicU64,
    local_ns: AtomicU64,
    index_ns: AtomicU64,
    gap_ns: AtomicU64,
    refill_pages: AtomicU64,
    walked_entries: AtomicU64,
    fallback_pages: AtomicU64,
    fallback_records: AtomicU64,
}

impl IteratorScanMetrics {
    pub(super) fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
        set(
            "iterator_next_calls",
            self.next_calls.load(Ordering::Relaxed),
        );
        set("iterator_total_ns", self.total_ns.load(Ordering::Relaxed));
        set("iterator_fetch_ns", self.fetch_ns.load(Ordering::Relaxed));
        set("iterator_local_ns", self.local_ns.load(Ordering::Relaxed));
        set("iterator_index_ns", self.index_ns.load(Ordering::Relaxed));
        set("iterator_gap_ns", self.gap_ns.load(Ordering::Relaxed));
        set(
            "iterator_refill_pages",
            self.refill_pages.load(Ordering::Relaxed),
        );
        set(
            "iterator_walked_entries",
            self.walked_entries.load(Ordering::Relaxed),
        );
        set(
            "iterator_fallback_pages",
            self.fallback_pages.load(Ordering::Relaxed),
        );
        set(
            "iterator_fallback_records",
            self.fallback_records.load(Ordering::Relaxed),
        );
    }
}

/// A test-only outcome of a scalar fallback read, used to drive the
/// re-resolved skip accounting and the error-position path without a damaged
/// owner file.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) enum ScalarTestFault {
    /// A plain tombstone: `read_entry_with_resolve` returns `Ok(None)` with no
    /// re-resolve.
    Tombstone,
    /// A retired member whose bounded re-resolve ran and left nothing to
    /// serve: `Ok(None)` after the re-resolve.
    RetiredGone,
}

/// Counters accumulated by one `next_entry` call and published together at its
/// end.
#[derive(Default)]
struct CallTiming {
    fetch_ns: u64,
    index_ns: u64,
    refill_pages: u64,
    walked_entries: u64,
    fallback_pages: u64,
    fallback_records: u64,
}

/// Counters owned by one iterator for the whole walk. They touch no shared
/// cache line per record; `publish` adds them to the database metrics once,
/// when the iterator is dropped.
#[derive(Default)]
struct LocalScanMetrics {
    next_calls: u64,
    total_ns: u64,
    fetch_ns: u64,
    local_ns: u64,
    index_ns: u64,
    gap_ns: u64,
    refill_pages: u64,
    walked_entries: u64,
    fallback_pages: u64,
    fallback_records: u64,
    scanned: u64,
}

impl LocalScanMetrics {
    fn publish(&self, metrics: &IteratorScanMetrics, scanned: &AtomicU64) {
        if self.next_calls == 0 && self.scanned == 0 {
            return;
        }
        metrics
            .next_calls
            .fetch_add(self.next_calls, Ordering::Relaxed);
        metrics.total_ns.fetch_add(self.total_ns, Ordering::Relaxed);
        metrics.fetch_ns.fetch_add(self.fetch_ns, Ordering::Relaxed);
        metrics.local_ns.fetch_add(self.local_ns, Ordering::Relaxed);
        metrics.index_ns.fetch_add(self.index_ns, Ordering::Relaxed);
        metrics.gap_ns.fetch_add(self.gap_ns, Ordering::Relaxed);
        metrics
            .refill_pages
            .fetch_add(self.refill_pages, Ordering::Relaxed);
        metrics
            .walked_entries
            .fetch_add(self.walked_entries, Ordering::Relaxed);
        metrics
            .fallback_pages
            .fetch_add(self.fallback_pages, Ordering::Relaxed);
        metrics
            .fallback_records
            .fetch_add(self.fallback_records, Ordering::Relaxed);
        scanned.fetch_add(self.scanned, Ordering::Relaxed);
    }
}

/// One walked index entry and the cursor that produced it.
struct Walked {
    /// Cell before the walk step that found this entry; the scalar re-resolve
    /// repeats that exact step.
    cursor_cell: CellId,
    /// Key before the walk step that found this entry.
    cursor_key: Option<Bytes>,
    /// Cell the index reported for the entry, which `DbIterator` records.
    cell: Option<CellId>,
    /// Index key (reduced for a reducing keyspace).
    key: Bytes,
    value: ResolvedValue,
}

/// A resolved live row waiting in the read-ahead FIFO.
struct QueuedRow {
    cell: Option<CellId>,
    key: Bytes,
    value: Bytes,
}

/// Where the next refill continues walking after every entry walked so far.
struct WalkCursor {
    cell: CellId,
    prev_key: Option<Bytes>,
}

/// The cursor `DbIterator` presents for the next row of the buffered page: the
/// cell and reduced key of the row it just consumed, in the same view.
struct ExpectedCursor {
    cell: CellId,
    prev_key: Option<Bytes>,
    reverse: bool,
    end_cell: Option<CellId>,
}

/// Read-ahead buffer and walk cursor owned by one iterator.
#[derive(Default)]
struct PrefetchState {
    queue: VecDeque<QueuedRow>,
    /// Failure of the scalar fallback, returned after the live rows before it.
    pending_error: Option<LocalDbError>,
    expected: Option<ExpectedCursor>,
    walk: Option<WalkCursor>,
    exhausted: bool,
}

impl PrefetchState {
    fn reset(&mut self, cell: CellId, prev_key: Option<Bytes>) {
        self.queue.clear();
        self.pending_error = None;
        self.expected = None;
        self.walk = Some(WalkCursor { cell, prev_key });
        self.exhausted = false;
    }
}

/// One ordered view over the coordinator index: the live one (`cut: None`) or
/// a latched checkpoint (`cut: Some`).
struct HybridIterSource {
    /// Keeps the database alive for the iterator's lifetime, exactly as the
    /// native sources keep their `Db`.
    db: Arc<ConcurrentRemoteDatabase>,
    /// Versions at or above this cut are invisible. `None` reads the live
    /// index, as native's `IterationSource::Db` does.
    cut: Option<BatchVersion>,
    /// Held for a checkpoint only: promotion may not pass `cut` while it
    /// exists, so every version the view could see stays answerable.
    _latch: Option<CutLatch>,
    /// Entries a held checkpoint skipped after the bounded re-resolve ran (the
    /// file under the position was retired and the same walk step no longer
    /// finds the entry). Native skips these silently too, but a latch is
    /// supposed to keep every visible row readable, so a rise here is the
    /// observable symptom of a latch that failed. Plain tombstones are routine
    /// and not counted. Shared with the database's timing metrics; `None` for a
    /// live view, where a concurrent delete is an ordinary reason to skip.
    latched_skips: Option<Arc<AtomicU64>>,
    /// Rows returned by iterators of this database: the `scan_records` counter
    /// the Sui metrics sampler reads from the adapter.
    scanned: Arc<AtomicU64>,
    /// Why the view could not be pinned, if the drain before the pin failed.
    /// The view then refuses every step instead of reading a cut that may
    /// exclude an acknowledged write.
    failure: Option<String>,
    /// Maximum index entries one refill walks and fetches ahead.
    prefetch: usize,
    /// Cumulative iterator timing and batch counters, published once at the
    /// end of the walk.
    metrics: Arc<IteratorScanMetrics>,
    /// This iterator's unpublished counters; no per-record shared writes.
    local: LocalScanMetrics,
    /// The FIFO and walk cursor of this iterator.
    state: PrefetchState,
    /// Full-key stop bound for an unreduced keyspace (`None` when unbounded or
    /// when the index key is not the full key).
    stop_bound: Option<Bytes>,
    /// End of the previous `next_entry` call, for the caller-work clock.
    last_call_end: Option<Instant>,
    /// Test-only scalar fallback outcome override.
    #[cfg(test)]
    scalar_fault: Option<ScalarTestFault>,
}

/// The live ordered view of `ks`: no latch, so writes published while the
/// iterator runs may become visible, which is native's live-iterator contract.
pub(super) fn live_iterator(
    db: &Arc<ConcurrentRemoteDatabase>,
    scanned: Arc<AtomicU64>,
    metrics: Arc<IteratorScanMetrics>,
    ks: KeySpace,
) -> DbIterator {
    live_iterator_with_prefetch(db, scanned, metrics, ks, DEFAULT_PREFETCH)
}

/// The live ordered view with an explicit read-ahead window, clamped to the
/// value page bound. Tests use it to hit every refill boundary.
pub(super) fn live_iterator_with_prefetch(
    db: &Arc<ConcurrentRemoteDatabase>,
    scanned: Arc<AtomicU64>,
    metrics: Arc<IteratorScanMetrics>,
    ks: KeySpace,
    prefetch: usize,
) -> DbIterator {
    let source = HybridIterSource {
        db: Arc::clone(db),
        cut: None,
        _latch: None,
        latched_skips: None,
        scanned,
        failure: None,
        prefetch: prefetch.clamp(1, MAX_PREFETCH),
        metrics,
        local: LocalScanMetrics::default(),
        state: PrefetchState::default(),
        stop_bound: None,
        last_call_end: None,
        #[cfg(test)]
        scalar_fault: None,
    };
    DbIterator::new(IterationSource::Distributed(Box::new(source)), ks)
}

/// A held checkpoint of a distributed database.
///
/// Created by `Db::checkpoint`; consuming it into an iterator moves the pinned
/// cut into the iterator, so the latch is held for exactly the view's life.
pub struct RemoteCheckpoint {
    source: Box<HybridIterSource>,
}

impl RemoteCheckpoint {
    /// Pin the current publication cut and build the view that reads it.
    ///
    /// `pin_checkpoint` is the hybrid's native `DbCheckpoint` latch: it returns
    /// the monotone publication cut together with a latch that keeps promotion
    /// from passing it (see `HybridTable::pin_checkpoint` for why the cut is the
    /// publication frontier and not `last_processed`, which a latch can lower).
    pub(super) fn new(
        db: Arc<ConcurrentRemoteDatabase>,
        scanned: Arc<AtomicU64>,
        latched_skips: Arc<AtomicU64>,
        metrics: Arc<IteratorScanMetrics>,
    ) -> Self {
        // The checkpoint must cover every acknowledged write. In `native`
        // visibility an acknowledgement does not wait for the published floor,
        // so drain first, as `RemoteDatabase::checkpoint` does; the pinned cut
        // is then the prefix after every earlier submission published.
        let failure = db.drain().err().map(|error| error.message().to_string());
        let (cut, latch) = db.hybrid_table().pin_checkpoint();
        Self {
            source: Box::new(HybridIterSource {
                db,
                cut: Some(cut),
                _latch: Some(latch),
                latched_skips: Some(latched_skips),
                scanned,
                failure,
                prefetch: DEFAULT_PREFETCH,
                metrics,
                local: LocalScanMetrics::default(),
                state: PrefetchState::default(),
                stop_bound: None,
                last_call_end: None,
                #[cfg(test)]
                scalar_fault: None,
            }),
        }
    }

    pub(super) fn iterator(self, ks: KeySpace) -> DbIterator {
        DbIterator::new(IterationSource::Distributed(self.source), ks)
    }

    #[cfg(test)]
    pub(super) fn set_scalar_fault(&mut self, fault: ScalarTestFault) {
        self.source.scalar_fault = Some(fault);
    }
}

impl HybridIterSource {
    #[allow(
        clippy::too_many_arguments,
        reason = "mirrors DistributedIterSource::next_entry plus the call timing accumulator"
    )]
    fn next_entry_inner(
        &mut self,
        ks: KeySpace,
        cell: CellId,
        prev_key: Option<Bytes>,
        end_cell_exclusive: &Option<CellId>,
        reverse: bool,
        cache: &mut IndexIterCaches,
        timing: &mut CallTiming,
    ) -> Result<Option<IteratorResult<Bytes>>, LocalDbError> {
        if let Some(failure) = &self.failure {
            return Err(LocalDbError::new(failure.clone()));
        }
        // The fail-stop gate the old row-at-a-time scan applied: a failed
        // authority must stop an open iterator, not keep serving its view.
        self.db.validate_cached_read()?;
        let resumable = self.state.expected.as_ref().is_some_and(|expected| {
            expected.cell == cell
                && expected.prev_key.as_deref() == prev_key.as_deref()
                && expected.reverse == reverse
                && expected.end_cell == *end_cell_exclusive
        });
        if !resumable {
            self.state.reset(cell, prev_key);
        }
        loop {
            if let Some(row) = self.state.queue.pop_front() {
                let expected_key = self
                    .db
                    .hybrid_table()
                    .ks_desc(ks)
                    .reduced_key_bytes(row.key.clone());
                self.state.expected = row.cell.as_ref().map(|cell| ExpectedCursor {
                    cell: cell.clone(),
                    prev_key: Some(expected_key),
                    reverse,
                    end_cell: end_cell_exclusive.clone(),
                });
                self.local.scanned = self.local.scanned.saturating_add(1);
                return Ok(Some(IteratorResult {
                    cell: row.cell,
                    key: row.key,
                    value: row.value,
                }));
            }
            if let Some(error) = self.state.pending_error.take() {
                self.state.expected = None;
                self.state.walk = None;
                self.state.exhausted = true;
                return Err(error);
            }
            if self.state.exhausted {
                return Ok(None);
            }
            if let Err(error) = self.refill_once(ks, end_cell_exclusive, reverse, cache, timing) {
                self.state.queue.clear();
                self.state.walk = None;
                self.state.expected = None;
                self.state.exhausted = true;
                return Err(error);
            }
        }
    }

    /// Walk up to `prefetch` index entries from the stored cursor and resolve
    /// their values as one page, appending live rows to the FIFO and any
    /// failure to `pending_error` after the rows before it.
    fn refill_once(
        &mut self,
        ks: KeySpace,
        end_cell_exclusive: &Option<CellId>,
        reverse: bool,
        cache: &mut IndexIterCaches,
        timing: &mut CallTiming,
    ) -> Result<(), LocalDbError> {
        let table = self.db.hybrid_table();
        let reader = self.db.value_reader();
        let desc = table.ks_desc(ks);
        let cut = self.cut;
        let latched = cut.is_some();
        let refill = !latched && desc.value_cache_size().is_some();
        // A Fixed or VariableLength index key is the full key, so the value
        // reader's position-keyed cache is valid. A Reduction or Hash index key
        // is not the full key; the scan needs the key the member carries, so it
        // uses the entry reader, which deliberately bypasses that cache.
        let use_value_cache = matches!(
            desc.key_indexing(),
            KeyIndexing::Fixed(_) | KeyIndexing::VariableLength
        );
        let prefix_reduced = matches!(
            desc.key_indexing(),
            KeyIndexing::Reduction(_, range) if range.start == 0
        );
        let limit = self.prefetch;
        let stop_bound = self.stop_bound.clone();
        let latched_skips = self.latched_skips.clone();
        let state = &mut self.state;

        let Some(cursor) = state.walk.take() else {
            state.exhausted = true;
            return Ok(());
        };
        let mut walk_cell = cursor.cell;
        let mut walk_key = cursor.prev_key;
        let mut walked: Vec<Walked> = Vec::with_capacity(limit);
        let mut exhausted = false;
        let mut walk_error = None;
        let walk_started = Instant::now();
        while walked.len() < limit {
            match table.next_entry(
                ks,
                walk_cell.clone(),
                walk_key.clone(),
                end_cell_exclusive,
                reverse,
                cache,
                cut,
            ) {
                Ok(Some(found)) => {
                    if stops_before_bound(&found.key, stop_bound.as_ref(), reverse, prefix_reduced)
                    {
                        exhausted = true;
                        break;
                    }
                    let cursor_cell = walk_cell.clone();
                    let cursor_key = walk_key.clone();
                    if let Some(found_in) = &found.cell {
                        walk_cell = found_in.clone();
                    }
                    walk_key = Some(found.key.clone());
                    walked.push(Walked {
                        cursor_cell,
                        cursor_key,
                        cell: found.cell,
                        key: found.key,
                        value: found.value,
                    });
                }
                Ok(None) => {
                    exhausted = true;
                    break;
                }
                Err(error) => {
                    walk_error = Some(error);
                    exhausted = true;
                    break;
                }
            }
        }
        timing.index_ns = timing.index_ns.saturating_add(nanos_since(walk_started));
        state.walk = if exhausted {
            None
        } else {
            Some(WalkCursor {
                cell: walk_cell,
                prev_key: walk_key,
            })
        };
        state.exhausted = exhausted;
        if walked.is_empty() {
            return match walk_error {
                Some(error) => Err(error),
                None => Ok(()),
            };
        }
        timing.refill_pages = timing.refill_pages.saturating_add(1);
        timing.walked_entries = timing.walked_entries.saturating_add(walked.len() as u64);

        let mut rows: Vec<(Bytes, VersionPosition)> = Vec::new();
        for entry in &walked {
            if let ResolvedValue::Position(position) = &entry.value {
                rows.push((entry.key.clone(), *position));
            }
        }
        let batch: Result<Vec<Option<(Bytes, Bytes)>>, LocalDbError> = if rows.is_empty() {
            Ok(Vec::new())
        } else {
            let fetch_started = Instant::now();
            let result = if use_value_cache {
                reader.read_many(ks, &rows).map(|values| {
                    rows.iter()
                        .zip(values)
                        .map(|((key, _), value)| value.map(|value| (key.clone(), value)))
                        .collect()
                })
            } else {
                reader.read_many_entries(ks, &rows)
            };
            timing.fetch_ns = timing.fetch_ns.saturating_add(nanos_since(fetch_started));
            result
        };
        match batch {
            Ok(outcomes) => {
                if outcomes.len() != rows.len() {
                    state.walk = None;
                    state.exhausted = true;
                    return Err(LocalDbError::new(
                        "batched value page returned the wrong count",
                    ));
                }
                let mut outcomes = outcomes.into_iter();
                let mut stopped = false;
                for entry in walked {
                    match entry.value {
                        ResolvedValue::Resident { full_key, value } => {
                            let cellless = entry.cell.is_none();
                            state.queue.push_back(QueuedRow {
                                cell: entry.cell,
                                key: full_key,
                                value,
                            });
                            if cellless {
                                stopped = true;
                                break;
                            }
                        }
                        ResolvedValue::Position(position) => {
                            let Some(outcome) = outcomes.next() else {
                                state.walk = None;
                                state.exhausted = true;
                                return Err(LocalDbError::new(
                                    "batched value page returned fewer entries than requested",
                                ));
                            };
                            let Some((full_key, value)) = outcome else {
                                // A tombstone or a member no longer held: the
                                // scalar skip loop advances past it.
                                continue;
                            };
                            if refill {
                                table.refill_value(
                                    ks,
                                    entry.key,
                                    position,
                                    full_key.clone(),
                                    value.clone(),
                                );
                            }
                            let cellless = entry.cell.is_none();
                            state.queue.push_back(QueuedRow {
                                cell: entry.cell,
                                key: full_key,
                                value,
                            });
                            if cellless {
                                stopped = true;
                                break;
                            }
                        }
                    }
                }
                if stopped {
                    state.walk = None;
                    state.exhausted = true;
                } else if let Some(error) = walk_error {
                    state.pending_error = Some(error);
                }
            }
            Err(_batch_error) => {
                // A batched page cannot say which slot failed, so every slot
                // re-reads through the scalar path in walk order: a per-member
                // error surfaces after the rows before it, and a whole-page
                // fault fails at the first entry. A retired member re-resolves
                // once, exactly as the scalar iterator did.
                timing.fallback_pages = timing.fallback_pages.saturating_add(1);
                timing.fallback_records = timing.fallback_records.saturating_add(rows.len() as u64);
                let mut skipped = 0u64;
                let mut stopped = false;
                for entry in walked {
                    let Walked {
                        cursor_cell,
                        cursor_key,
                        cell,
                        key,
                        value,
                    } = entry;
                    match value {
                        ResolvedValue::Resident { full_key, value } => {
                            let cellless = cell.is_none();
                            state.queue.push_back(QueuedRow {
                                cell,
                                key: full_key,
                                value,
                            });
                            if cellless {
                                stopped = true;
                                break;
                            }
                        }
                        ResolvedValue::Position(position) => {
                            let mut re_resolved = false;
                            let resolve = || -> Result<Option<ResolvedValue>, LocalDbError> {
                                re_resolved = true;
                                let mut fresh = IndexIterCaches::new();
                                Ok(table
                                    .next_entry(
                                        ks,
                                        cursor_cell.clone(),
                                        cursor_key.clone(),
                                        end_cell_exclusive,
                                        reverse,
                                        &mut fresh,
                                        cut,
                                    )?
                                    .filter(|again| again.key == key)
                                    .map(|again| again.value))
                            };
                            let read_started = Instant::now();
                            let read_row = || {
                                if use_value_cache {
                                    reader
                                        .read_with_resolve(ks, &key, position, resolve, latched)
                                        .map(|value| value.map(|value| (key.clone(), value)))
                                } else {
                                    reader.read_entry_with_resolve(
                                        ks, &key, position, resolve, latched,
                                    )
                                }
                            };
                            #[cfg(test)]
                            let row = if let Some(fault) = self.scalar_fault {
                                match fault {
                                    ScalarTestFault::Tombstone => {
                                        re_resolved = false;
                                        Ok(None)
                                    }
                                    ScalarTestFault::RetiredGone => {
                                        re_resolved = true;
                                        Ok(None)
                                    }
                                }
                            } else {
                                read_row()
                            };
                            #[cfg(not(test))]
                            let row = read_row();
                            timing.fetch_ns =
                                timing.fetch_ns.saturating_add(nanos_since(read_started));
                            match row {
                                Ok(Some((full_key, value))) => {
                                    let cellless = cell.is_none();
                                    if refill {
                                        table.refill_value(
                                            ks,
                                            key.clone(),
                                            position,
                                            full_key.clone(),
                                            value.clone(),
                                        );
                                    }
                                    state.queue.push_back(QueuedRow {
                                        cell,
                                        key: full_key,
                                        value,
                                    });
                                    if cellless {
                                        stopped = true;
                                        break;
                                    }
                                }
                                Ok(None) => {
                                    if re_resolved {
                                        skipped += 1;
                                    }
                                }
                                Err(error) => {
                                    state.pending_error = Some(error);
                                    break;
                                }
                            }
                        }
                    }
                }
                if skipped != 0
                    && let Some(counter) = &latched_skips
                {
                    counter.fetch_add(skipped, Ordering::Relaxed);
                }
                if stopped {
                    state.walk = None;
                    state.exhausted = true;
                } else if state.pending_error.is_none()
                    && let Some(error) = walk_error
                {
                    state.pending_error = Some(error);
                }
            }
        }
        Ok(())
    }
}

impl DistributedIterSource for HybridIterSource {
    fn ks(&self, ks: KeySpace) -> &KeySpaceDesc {
        self.db.hybrid_table().ks_desc(ks)
    }

    fn next_cell(&self, ks: &KeySpaceDesc, cell: &CellId, reverse: bool) -> Option<CellId> {
        self.db.hybrid_table().next_cell(ks, cell, reverse)
    }

    fn next_entry(
        &mut self,
        ks: KeySpace,
        cell: CellId,
        prev_key: Option<Bytes>,
        end_cell_exclusive: &Option<CellId>,
        reverse: bool,
        cache: &mut IndexIterCaches,
    ) -> DbResult<Option<IteratorResult<Bytes>>> {
        let started = Instant::now();
        let gap_ns = self
            .last_call_end
            .map_or(0, |previous| nanos_between(previous, started));
        let mut timing = CallTiming::default();
        let result = self.next_entry_inner(
            ks,
            cell,
            prev_key,
            end_cell_exclusive,
            reverse,
            cache,
            &mut timing,
        );
        let finished = Instant::now();
        self.last_call_end = Some(finished);
        let total_ns = nanos_between(started, finished);
        let fetch_ns = timing.fetch_ns.min(total_ns);
        let local_ns = total_ns.saturating_sub(fetch_ns);
        let local = &mut self.local;
        local.next_calls = local.next_calls.saturating_add(1);
        local.total_ns = local.total_ns.saturating_add(total_ns);
        local.fetch_ns = local.fetch_ns.saturating_add(fetch_ns);
        local.local_ns = local.local_ns.saturating_add(local_ns);
        local.index_ns = local
            .index_ns
            .saturating_add(timing.index_ns.min(local_ns));
        local.gap_ns = local.gap_ns.saturating_add(gap_ns);
        local.refill_pages = local.refill_pages.saturating_add(timing.refill_pages);
        local.walked_entries = local
            .walked_entries
            .saturating_add(timing.walked_entries);
        local.fallback_pages = local
            .fallback_pages
            .saturating_add(timing.fallback_pages);
        local.fallback_records = local
            .fallback_records
            .saturating_add(timing.fallback_records);
        result.map_err(remote_error)
    }

    fn set_stop_bound(&mut self, stop: Option<Bytes>) {
        self.stop_bound = stop;
        // Bounds and reversal reset the native iterator cursor, so the buffered
        // page and walk cursor belong to the previous view.
        self.state = PrefetchState::default();
    }
}

impl Drop for HybridIterSource {
    fn drop(&mut self) {
        self.local.publish(&self.metrics, &self.scanned);
    }
}

/// Whether the index walk has passed the stop bound in walk order. For a
/// prefix reduction, a reduced key equal to the reduced bound can still hold a
/// full key inside the bound, so forward iteration stops only strictly past
/// it; `DbIterator` still checks every returned full key itself.
fn stops_before_bound(
    key: &Bytes,
    bound: Option<&Bytes>,
    reverse: bool,
    prefix_reduced: bool,
) -> bool {
    let Some(bound) = bound else {
        return false;
    };
    if reverse {
        key < bound
    } else if prefix_reduced {
        key > bound
    } else {
        key >= bound
    }
}

fn nanos_since(started: Instant) -> u64 {
    nanos_between(started, Instant::now())
}

fn nanos_between(started: Instant, ended: Instant) -> u64 {
    u64::try_from(ended.saturating_duration_since(started).as_nanos()).unwrap_or(u64::MAX)
}
