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
//! Every `next_entry` takes its entry from the index at that moment, as native
//! does, so a live iterator sees what is committed then. Values are fetched
//! ahead: a refill walks up to a window of entries and reads their positions as
//! one owner-grouped page ([`ValueReader::read_many_entries`]), so a scan waits
//! for one owner round trip per page instead of one per record. A buffered
//! value is served only for the same key at the same version; any other entry
//! is read by itself. The window starts at one entry and doubles per refill up
//! to the iterator's `prefetch`, so a caller that takes one row (a seek for the
//! newest version of a key) fetches one. Once the window is full size, the next
//! page is read on a read-ahead thread while the caller consumes this one. A
//! page that failed is read entry by entry, and an owner that missed its
//! deadline is not asked again.
//!
//! A live iterator is native's `IterationSource::Db`: unfiltered, no latch.
//! A held [`RemoteCheckpoint`] is native's `DbCheckpoint`: it pins the current
//! publication cut and every read is filtered to versions below it, so a
//! concurrent overwrite stays invisible to the view (plan invariant I6). The
//! latch lives in the source, so it is released exactly when the iterator that
//! reads the view is dropped; there is no separate snapshot lifetime to get
//! wrong.

use super::{read_ahead, remote_error};
use crate::cell::CellId;
use crate::db::DbResult;
use crate::distributed::hybrid::loader::CutLatch;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::read::PageRead;
use crate::distributed::hybrid::table::ResolvedValue;
use crate::distributed::remote_db::ConcurrentRemoteDatabase;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::index::index_format::IndexIterCaches;
use crate::iterators::db_iterator::{DbIterator, IterationSource};
use crate::iterators::{DistributedIterSource, IteratorResult};
use crate::key_shape::{KeyIndexing, KeySpace, KeySpaceDesc};
use minibytes::Bytes;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::Instant;

/// Default bound of the read-ahead window: the most index entries one refill
/// walks and fetches ahead.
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
/// iterator accumulates its counters locally and publishes them once per
/// refill page and once more when the walk is dropped; a concurrent scrape
/// loads the cumulative counters independently, so it is not a global cut
/// across calls, and `local_ns` is accumulated per call rather than derived
/// at read time.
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

/// Counters accumulated by one `next_entry` call and merged into the
/// iterator's local counters at its end.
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
/// cache line per record; `publish` adds them to the database metrics once per
/// refill page and once when the iterator is dropped.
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
    fn publish(&mut self, metrics: &IteratorScanMetrics, scanned: &AtomicU64) {
        if self.next_calls == 0 && self.scanned == 0 {
            return;
        }
        let published = std::mem::take(self);
        metrics
            .next_calls
            .fetch_add(published.next_calls, Ordering::Relaxed);
        metrics
            .total_ns
            .fetch_add(published.total_ns, Ordering::Relaxed);
        metrics
            .fetch_ns
            .fetch_add(published.fetch_ns, Ordering::Relaxed);
        metrics
            .local_ns
            .fetch_add(published.local_ns, Ordering::Relaxed);
        metrics
            .index_ns
            .fetch_add(published.index_ns, Ordering::Relaxed);
        metrics
            .gap_ns
            .fetch_add(published.gap_ns, Ordering::Relaxed);
        metrics
            .refill_pages
            .fetch_add(published.refill_pages, Ordering::Relaxed);
        metrics
            .walked_entries
            .fetch_add(published.walked_entries, Ordering::Relaxed);
        metrics
            .fallback_pages
            .fetch_add(published.fallback_pages, Ordering::Relaxed);
        metrics
            .fallback_records
            .fetch_add(published.fallback_records, Ordering::Relaxed);
        scanned.fetch_add(published.scanned, Ordering::Relaxed);
    }
}

/// Where an index walk goes on: the cell and index key of the last entry it
/// returned.
struct WalkCursor {
    cell: CellId,
    prev_key: Option<Bytes>,
}

/// The fixed part of the walk step a `next_entry` call makes.
#[derive(Clone, Copy)]
struct Step<'a> {
    ks: KeySpace,
    end_cell_exclusive: &'a Option<CellId>,
    reverse: bool,
}

/// One walked position and what its page returned for it.
struct Slot {
    /// Index key (reduced for a reducing keyspace).
    key: Bytes,
    position: VersionPosition,
    /// The member's full key and value; `None` is read by itself.
    row: Option<(Bytes, Bytes)>,
}

/// The read of the page after the buffered one.
enum NextRead {
    /// On a read-ahead thread. The lock is never taken: it makes the source
    /// `Sync`, as `DistributedIterSource` asks.
    InFlight(Mutex<mpsc::Receiver<PageRead>>),
    /// No read-ahead thread was free: read when the caller gets there.
    NotSent,
    Failed(LocalDbError),
}

/// The page after the buffered one, walked while the caller consumes that.
struct NextPage {
    rows: Vec<(Bytes, VersionPosition)>,
    read: NextRead,
    tail: Option<WalkCursor>,
}

/// Values fetched ahead by one iterator. The index walk of each step decides
/// what is returned; the buffer only saves the value round trips.
#[derive(Default)]
struct PrefetchState {
    /// In walk order.
    page: VecDeque<Slot>,
    next: Option<NextPage>,
    /// Where the walk behind `page` goes on, while there is no `next`.
    tail: Option<WalkCursor>,
    /// Index entries the last refill was allowed to walk; zero before the first
    /// refill of a view.
    window: usize,
    /// Owners that missed a page deadline of this view.
    late: SmallVec<[usize; 2]>,
    /// Index level buffers of the walk ahead; the step's walk has those of
    /// `DbIterator`.
    ahead_cache: IndexIterCaches,
}

impl PrefetchState {
    /// Drop the slots the walk is past: their entries are gone.
    fn pass(&mut self, key: &Bytes, reverse: bool) {
        while self.page.front().is_some_and(|slot| {
            if reverse {
                slot.key > *key
            } else {
                slot.key < *key
            }
        }) {
            self.page.pop_front();
        }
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
    /// Maximum index entries of one page.
    prefetch: usize,
    /// Cumulative iterator timing and batch counters, published per refill page
    /// and at walk end.
    metrics: Arc<IteratorScanMetrics>,
    /// This iterator's counters waiting for the next page publication or drop;
    /// no per-record shared writes.
    local: LocalScanMetrics,
    /// The values this iterator fetched ahead.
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

/// The live ordered view of `ks`: no latch, so each step returns what is
/// committed at that moment, which is native's live-iterator contract.
pub(super) fn live_iterator(
    db: &Arc<ConcurrentRemoteDatabase>,
    scanned: Arc<AtomicU64>,
    metrics: Arc<IteratorScanMetrics>,
    ks: KeySpace,
) -> DbIterator {
    live_iterator_with_prefetch(db, scanned, metrics, ks, DEFAULT_PREFETCH)
}

/// The live ordered view with an explicit bound of the read-ahead window,
/// clamped to the value page bound. Tests use it to hit every refill boundary.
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
        mut cell: CellId,
        mut prev_key: Option<Bytes>,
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
        let step = Step {
            ks,
            end_cell_exclusive,
            reverse,
        };
        loop {
            let found = self.walk_one(step, cell.clone(), prev_key.clone(), cache, timing)?;
            let Some(found) = found else {
                return Ok(None);
            };
            let position = match found.value {
                ResolvedValue::Resident { full_key, value } => {
                    self.state.pass(&found.key, reverse);
                    return Ok(Some(self.returned(found.cell, full_key, value)));
                }
                ResolvedValue::Position(position) => position,
            };
            let buffered = self.buffered(step, &found.key, position, found.cell.as_ref(), timing);
            self.read_ahead(step, timing);
            let row = match buffered {
                Some(row) => Some(row),
                None => self.read_alone(step, &found.key, position, &cell, &prev_key, timing)?,
            };
            if let Some((full_key, value)) = row {
                let table = self.db.hybrid_table();
                if self.cut.is_none() && table.ks_desc(ks).value_cache_size().is_some() {
                    table.refill_value(ks, found.key, position, full_key.clone(), value.clone());
                }
                return Ok(Some(self.returned(found.cell, full_key, value)));
            }
            // No record under the entry: the scan goes on behind it, as
            // native's does.
            let Some(next_cell) = found.cell else {
                return Ok(None);
            };
            cell = next_cell;
            prev_key = Some(found.key);
        }
    }

    fn returned(
        &mut self,
        cell: Option<CellId>,
        key: Bytes,
        value: Bytes,
    ) -> IteratorResult<Bytes> {
        self.local.scanned = self.local.scanned.saturating_add(1);
        IteratorResult { cell, key, value }
    }

    /// The index entry after `prev_key` as of now, or `None` at the end of the
    /// view or past the stop bound.
    fn walk_one(
        &self,
        step: Step<'_>,
        cell: CellId,
        prev_key: Option<Bytes>,
        cache: &mut IndexIterCaches,
        timing: &mut CallTiming,
    ) -> Result<Option<IteratorResult<ResolvedValue>>, LocalDbError> {
        let table = self.db.hybrid_table();
        let prefix_reduced = matches!(
            table.ks_desc(step.ks).key_indexing(),
            KeyIndexing::Reduction(_, range) if range.start == 0
        );
        let started = Instant::now();
        let found = table.next_entry(
            step.ks,
            cell,
            prev_key,
            step.end_cell_exclusive,
            step.reverse,
            cache,
            self.cut,
        );
        timing.index_ns = timing.index_ns.saturating_add(nanos_since(started));
        Ok(found?.filter(|found| {
            !stops_before_bound(
                &found.key,
                self.stop_bound.as_ref(),
                step.reverse,
                prefix_reduced,
            )
        }))
    }

    /// Walk up to `limit` entries behind `from` and append the positions to
    /// fetch to `rows`; a resident value needs no fetch. Returns where the walk
    /// goes on. An index error ends it here: the step that gets there reports
    /// it.
    fn walk_ahead(
        &mut self,
        step: Step<'_>,
        mut from: WalkCursor,
        limit: usize,
        rows: &mut Vec<(Bytes, VersionPosition)>,
        timing: &mut CallTiming,
    ) -> Option<WalkCursor> {
        let mut cache = std::mem::take(&mut self.state.ahead_cache);
        let mut walked = 0;
        let tail = loop {
            if walked == limit {
                break Some(from);
            }
            let found = self.walk_one(
                step,
                from.cell.clone(),
                from.prev_key.clone(),
                &mut cache,
                timing,
            );
            let Ok(Some(found)) = found else {
                break None;
            };
            walked += 1;
            if let ResolvedValue::Position(position) = found.value {
                rows.push((found.key.clone(), position));
            }
            let Some(cell) = found.cell else {
                break None;
            };
            from = WalkCursor {
                cell,
                prev_key: Some(found.key),
            };
        };
        self.state.ahead_cache = cache;
        timing.walked_entries = timing.walked_entries.saturating_add(walked as u64);
        tail
    }

    /// The buffered value of the entry the step found: the slot of the same
    /// key, when it names the same version. `None`: the entry was written after
    /// its page was walked, or its page did not answer it. An empty buffer is
    /// filled first.
    fn buffered(
        &mut self,
        step: Step<'_>,
        key: &Bytes,
        position: VersionPosition,
        cell: Option<&CellId>,
        timing: &mut CallTiming,
    ) -> Option<(Bytes, Bytes)> {
        loop {
            self.state.pass(key, step.reverse);
            if let Some(slot) = self.state.page.front() {
                if slot.key != *key {
                    return None;
                }
                let slot = self.state.page.pop_front()?;
                return slot.row.filter(|_| slot.position == position);
            }
            match self.state.next.take() {
                Some(next) => self.take_next(step.ks, next, timing),
                None => self.refill(step, key, position, cell, timing),
            }
        }
    }

    /// Fill the empty buffer with a page that starts at the step's entry. The
    /// window is twice the last one, at least one and at most `prefetch`.
    fn refill(
        &mut self,
        step: Step<'_>,
        key: &Bytes,
        position: VersionPosition,
        cell: Option<&CellId>,
        timing: &mut CallTiming,
    ) {
        let window = (self.state.window * 2).clamp(1, self.prefetch);
        self.state.window = window;
        let mut rows = Vec::with_capacity(window);
        rows.push((key.clone(), position));
        timing.walked_entries = timing.walked_entries.saturating_add(1);
        self.state.tail = cell.and_then(|cell| {
            let from = WalkCursor {
                cell: cell.clone(),
                prev_key: Some(key.clone()),
            };
            self.walk_ahead(step, from, window - 1, &mut rows, timing)
        });
        let values = self.fetch(step.ks, &rows, timing);
        self.install(rows, values, timing);
    }

    /// One batched read on this thread. After a missed deadline every entry is
    /// read by itself, so that the late owner is not asked again.
    fn fetch(
        &self,
        ks: KeySpace,
        rows: &[(Bytes, VersionPosition)],
        timing: &mut CallTiming,
    ) -> Result<Vec<Option<(Bytes, Bytes)>>, LocalDbError> {
        if !self.state.late.is_empty() {
            return Ok(Vec::new());
        }
        let started = Instant::now();
        let values = self.db.value_reader().read_many_entries(ks, rows);
        timing.fetch_ns = timing.fetch_ns.saturating_add(nanos_since(started));
        values
    }

    /// Buffer the next page, waiting for its read or making it.
    fn take_next(&mut self, ks: KeySpace, next: NextPage, timing: &mut CallTiming) {
        let values = match next.read {
            NextRead::InFlight(reply) => {
                let started = Instant::now();
                let values = match reply.into_inner().recv() {
                    Ok(page) => {
                        self.db
                            .value_reader()
                            .decode_entry_batch(ks, &next.rows, page, |_| {})
                    }
                    Err(mpsc::RecvError) => Err(LocalDbError::new("read-ahead thread stopped")),
                };
                timing.fetch_ns = timing.fetch_ns.saturating_add(nanos_since(started));
                values
            }
            NextRead::NotSent => self.fetch(ks, &next.rows, timing),
            NextRead::Failed(error) => Err(error),
        };
        self.state.tail = next.tail;
        self.install(next.rows, values, timing);
    }

    /// Buffer `rows` with what their read returned. A failed page leaves every
    /// entry to be read by itself, so that each gets its own error or re-resolve.
    fn install(
        &mut self,
        rows: Vec<(Bytes, VersionPosition)>,
        values: Result<Vec<Option<(Bytes, Bytes)>>, LocalDbError>,
        timing: &mut CallTiming,
    ) {
        timing.refill_pages = timing.refill_pages.saturating_add(1);
        let values = values.unwrap_or_else(|error| {
            timing.fallback_pages = timing.fallback_pages.saturating_add(1);
            timing.fallback_records = timing.fallback_records.saturating_add(rows.len() as u64);
            if error.kind() == io::ErrorKind::TimedOut {
                self.state.late.extend_from_slice(error.late_owners());
            }
            Vec::new()
        });
        let mut values = values.into_iter();
        self.state
            .page
            .extend(rows.into_iter().map(|(key, position)| Slot {
                key,
                position,
                row: values.next().flatten(),
            }));
    }

    /// Once the window is full size and half of the page is consumed, walk the
    /// page behind it and send its read to a read-ahead thread.
    fn read_ahead(&mut self, step: Step<'_>, timing: &mut CallTiming) {
        let window = self.state.window;
        if window < 2
            || window < self.prefetch
            || self.state.page.len() > window / 2
            || self.state.next.is_some()
            || !self.state.late.is_empty()
        {
            return;
        }
        let Some(from) = self.state.tail.take() else {
            return;
        };
        let mut rows = Vec::with_capacity(window);
        let tail = self.walk_ahead(step, from, window, &mut rows, timing);
        if rows.is_empty() {
            self.state.tail = tail;
            return;
        }
        let read = match self.db.value_reader().entry_batch(&rows) {
            Ok(page) => {
                let (sender, reply) = mpsc::sync_channel(1);
                // A dropped iterator drops `reply`; the send then fails.
                let sent = read_ahead::try_run(move || {
                    let _ = sender.send(page.run());
                });
                if sent {
                    NextRead::InFlight(Mutex::new(reply))
                } else {
                    NextRead::NotSent
                }
            }
            Err(error) => NextRead::Failed(error),
        };
        self.state.next = Some(NextPage { rows, read, tail });
    }

    /// Read the step's entry by itself, with the one re-resolve of a retired
    /// file: the walk step that found it is repeated.
    fn read_alone(
        &mut self,
        step: Step<'_>,
        key: &Bytes,
        position: VersionPosition,
        cell: &CellId,
        prev_key: &Option<Bytes>,
        timing: &mut CallTiming,
    ) -> Result<Option<(Bytes, Bytes)>, LocalDbError> {
        let table = self.db.hybrid_table();
        let reader = self.db.value_reader();
        if !self.state.late.is_empty()
            && reader
                .owner_to_fetch(step.ks, position, true)
                .is_some_and(|owner| self.state.late.contains(&owner))
        {
            return Err(LocalDbError::with_kind(
                io::ErrorKind::TimedOut,
                "the owner of this row missed the deadline of its page",
            ));
        }
        let cut = self.cut;
        let latched = cut.is_some();
        let mut re_resolved = false;
        let resolve = || -> Result<Option<ResolvedValue>, LocalDbError> {
            re_resolved = true;
            let mut fresh = IndexIterCaches::new();
            Ok(table
                .next_entry(
                    step.ks,
                    cell.clone(),
                    prev_key.clone(),
                    step.end_cell_exclusive,
                    step.reverse,
                    &mut fresh,
                    cut,
                )?
                .filter(|again| again.key == *key)
                .map(|again| again.value))
        };
        let started = Instant::now();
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
            reader.read_entry_with_resolve(step.ks, key, position, resolve, latched)
        };
        #[cfg(not(test))]
        let row = reader.read_entry_with_resolve(step.ks, key, position, resolve, latched);
        timing.fetch_ns = timing.fetch_ns.saturating_add(nanos_since(started));
        let row = row?;
        if row.is_none()
            && re_resolved
            && let Some(counter) = &self.latched_skips
        {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        Ok(row)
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
        local.index_ns = local.index_ns.saturating_add(timing.index_ns.min(local_ns));
        local.gap_ns = local.gap_ns.saturating_add(gap_ns);
        local.refill_pages = local.refill_pages.saturating_add(timing.refill_pages);
        local.walked_entries = local.walked_entries.saturating_add(timing.walked_entries);
        local.fallback_pages = local.fallback_pages.saturating_add(timing.fallback_pages);
        local.fallback_records = local
            .fallback_records
            .saturating_add(timing.fallback_records);
        if timing.refill_pages != 0 {
            self.local.publish(&self.metrics, &self.scanned);
        }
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
