//! R1 relocation pass: native `WalBased` relocation semantics on leased owner
//! WALs (paper §2.3 principle 3 and §4.4: relocation never blocks writes).
//!
//! Convention (A13): cuts are exclusive (`below(cut)` is `version < cut`),
//! starts are inclusive and ends are exclusive.
//!
//! One pass:
//! 1. Freeze the scan cut `Q` = `Loader::last_processed()` (`min` of the
//!    Version B durable cut, the contiguous index-applied cut and any held
//!    checkpoint latch) and, per retained stream `(partition, fencing
//!    generation)`, the scan interval `[callback start, durable end)`.
//! 2. Page each stream's original batches from its owner (`RelocationPage`,
//!    metadata only) and merge them in global
//!    `(generation, batch sequence, member)` order with one page and one head
//!    per stream. Every authenticated put of a filtered keyspace is read
//!    through the ordinary position read and passed to the filter once,
//!    including puts the index no longer holds. The first `Stop` ends all
//!    callbacks, later members of its batch included. `Keep` is not a copy
//!    decision: like native at the parity tip, a filtered keyspace copies
//!    nothing.
//! 3. Per stream: the scan stops at the first batch at or above `Q` (cuts are
//!    exclusive, so that batch is not read) and otherwise at the durable end.
//!    Terminal = the `Stop` batch, the first batch after `Stop` (other
//!    streams) or the clean tail at the durable end; the clean tail is a
//!    terminal only when the pass saw a `Stop` or a record at or above `Q`,
//!    and without either the pass reports `NoWork`. The target is the native
//!    rule `round_down_to_file(min(terminal, lo + budget))` with the per-owner
//!    `relocation_max_reclaim_pct` budget. Each owner has its own WAL and disk,
//!    so its budget is `pct` percent of that owner's span, with at least one
//!    whole file; across N owners the aggregate can exceed `pct` by at most
//!    N whole files. Without one complete file before a target the pass is
//!    `NoWork`: no copy, no start, no snapshot. It still runs retirement when
//!    a stream has a non-zero whole-file target or an adopted start, as native
//!    re-runs its gc against a target that did not advance.
//! 4. Stripe the target: each stripe is at most `relocation_stripe_bytes`
//!    rounded down to one owner WAL file, shared across all streams in
//!    `(fencing generation, partition)` order. Offsets of different streams
//!    are never compared; only the byte count assigned to the stripe is. A
//!    stripe ends with the covering store, the adopted callback starts and
//!    retirement, then the next stripe runs until every stream reaches its
//!    target. A crash between stripes keeps the completed stripes stored and
//!    retired; the next pass resumes from the adopted starts. Retirement
//!    deletes what it can, as native's gc: a file it cannot delete yet (a pin,
//!    a seal in progress, an unstable page) does not stop the stripes; every
//!    later retirement takes it (the next stripe, the next pass, the snapshot
//!    cadence, close and open).
//! 5. `DidWork`: a filtered keyspace copies nothing and drops every entry
//!    below its stream's TERMINAL unread, as native's cutoff
//!    (`relocation/mod.rs` `relocate_stripe`, `RelocationFlush::Cutoff`) does;
//!    entries from the target to the terminal go with them. Every other
//!    keyspace copies each live entry below its own stream's target to the
//!    serving generation at the head, then re-points it by compare-and-set on
//!    its exact expected position (never `insert`: equal order would be
//!    dropped, I4b). A copy keeps the logical version and operation index of
//!    the position it re-points and gets a new address and payload CRC, so the
//!    winner never changes by version.
//! 6. Make it durable after each stripe: the pass waits, on the durable cut and
//!    without a bound, for its copies and every write that hid a value; one
//!    snapshot stores the re-pointed index and the control region (per-stream
//!    `replay_from`), one manifest replacement raises the callback starts
//!    monotonically, then retirement runs under the advanced watermark. Bytes
//!    below both terms hold no live value, so no `Keep` survivor is ever
//!    unreachable and no reference walk is needed. A shutdown or a failed
//!    owner ends the wait with an error.
//!
//! A `NoWork` pass copies nothing, stores nothing and moves no start; only its
//! retirement retry can delete retired files. Offsets of different streams are
//! never compared: every target and every watermark term is per `(partition,
//! generation)`, because independent owner WALs have no shared byte order.

use super::concurrent::RelocatedCopies;
use super::dead_wal_files::core_retire_dead_wal_files;
use super::file_inventory::{OwnerSpan, span_budget_end};
use super::*;
use crate::cell::CellId;
use crate::distributed::hybrid::RelocationApply;
use crate::distributed::hybrid::StoredSnapshot;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::read::MAX_PAGE_RECORDS;
use crate::distributed::storage::{RelocationBatch, RelocationPut};
use crate::distributed::types::OwnerPosition;
use crate::wal::position::IndexCut;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

/// Batches requested per owner page; one page per stream is the merge state.
const PAGE_BATCHES: u16 = 256;
/// Pause between polls of an owner whose adoption is behind the required end.
const BEHIND_POLL: Duration = Duration::from_millis(2);

/// Keeps the snapshot thread's byte trigger off while one relocation pass
/// runs, as native `PeriodicSnapshotPause` (`relocation/mod.rs:78-93` and
/// `db.rs:801-824`): the pass's own copies advance the owner tails and would
/// otherwise store a region every `snapshot_written_bytes`. Only the timed
/// root runs meanwhile.
struct RelocationRunning<'a>(&'a AtomicBool);

impl<'a> RelocationRunning<'a> {
    fn new(flag: &'a AtomicBool) -> Self {
        // Release pairs with the snapshot thread's Acquire load; the flag
        // only selects the cadence and orders no data.
        flag.store(true, Ordering::Release);
        Self(flag)
    }
}

impl Drop for RelocationRunning<'_> {
    fn drop(&mut self) {
        // Release pairs with the snapshot thread's Acquire load.
        self.0.store(false, Ordering::Release);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RelocationGate {
    /// Nothing to do: no target, or no whole file before one.
    NoWork,
    /// The pass had work. Whether it persisted it is `RelocationReport`'s
    /// `stored_target`/`deferred` pair: `DidWork` with `stored_target: Some`
    /// adopted the starts and retired; `DidWork` with `deferred: true` changed
    /// the index, persisted nothing and retired nothing (the routine outcome
    /// under a held checkpoint latch).
    DidWork,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CallbackDecision {
    Keep,
    Remove,
    Stop,
}

/// One callback, recorded only for an observed (test) pass.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(
    not(feature = "test_methods"),
    allow(dead_code, reason = "read only by the observed test pass")
)]
pub(crate) struct CallbackRecord {
    pub keyspace: KeySpace,
    pub key: Bytes,
    pub value: Bytes,
    /// Stream-local offset of the member's batch frame.
    pub wal_position: u64,
    pub decision: CallbackDecision,
}

/// Per scanned stream bounds, sorted by `(partition, fencing_generation)`.
/// Offsets of different streams are never comparable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StreamReport {
    pub partition: u32,
    pub fencing_generation: u64,
    /// Oldest unretired position at or after the callback start.
    pub lo: u64,
    pub processed_upper: u64,
    /// The stream's durable end (the scan's required end).
    pub stream_end: u64,
    pub terminal_position: u64,
    pub rounded_target: u64,
}

#[derive(Clone, Debug)]
#[cfg_attr(
    not(feature = "test_methods"),
    allow(dead_code, reason = "production passes report through fail-stop only")
)]
pub(crate) struct RelocationReport {
    pub gate: RelocationGate,
    pub streams: Vec<StreamReport>,
    pub callbacks: Vec<CallbackRecord>,
    /// Survivors copied to the serving generation and re-pointed.
    pub copied_survivors: u64,
    /// Survivors whose bytes failed the indexed CRC. They keep their old
    /// position and their stream's start does not advance this pass.
    pub rejected_survivors: u64,
    /// The scan cut `Q` this pass copied against.
    pub scan_cut: BatchVersion,
    /// The stored target that covers this pass's re-points, or `None` when the
    /// final stripe's store was a no-op or could not cover the scan cut: no
    /// start moved and no file was retired for that stripe. Earlier stripes of
    /// the same pass may have stored, moved starts and retired files. A forced
    /// store must still return a cut at or above `Q`, as `usable_after_snapshot`
    /// enforces: see `stored_forced`.
    pub stored_target: Option<BatchVersion>,
    /// True when the covering store was the forced relocation path: the region
    /// was rewritten at the previous target after the dirty re-pointed cells
    /// were flushed and the index WAL synced.
    pub stored_forced: bool,
    /// The flush frontier the attempted store actually used (for a forced store
    /// the promotion clamp, for a non-forced one its own cut), or `None` when no
    /// store was attempted. Evidence for why a pass deferred.
    pub promotion_cut: Option<BatchVersion>,
    /// The final stripe may have mutated the index (its copies, and its drops,
    /// since `relocation_apply` returns no drop count) and did not persist that
    /// mutation: no store covered it. Earlier stripes of the same pass may
    /// already have stored and retired. A shutdown or a failed owner ends a
    /// pass with an error instead.
    pub deferred: bool,
    /// Files below an adopted start that the last retirement could not delete
    /// (a pin, a seal in progress, an unstable page); a later retirement takes
    /// them. An unstable page counts as one.
    pub files_left: u64,
}

/// Raise the adopted starts by the proposals of one pass. Every proposal names
/// a retained stream and is file-aligned; a proposal below the adopted start
/// leaves the adopted one (starts never move back).
pub(super) fn merge_callback_starts(
    adopted: &BTreeMap<(u32, u64), u64>,
    proposed: &BTreeMap<(u32, u64), u64>,
    retained_epochs: &[Vec<u64>],
    partition_indexes: &HashMap<u32, usize>,
    wal_file_bytes: u64,
) -> Result<BTreeMap<(u32, u64), u64>, LocalDbError> {
    let mut merged = adopted.clone();
    for (&(partition, generation), &from) in proposed {
        let retained = partition_indexes
            .get(&partition)
            .and_then(|node| retained_epochs.get(*node))
            .is_some_and(|epochs| epochs.contains(&generation));
        if !retained || from % wal_file_bytes != 0 {
            return Err(LocalDbError::new(
                "relocation callback start names no retained stream or is not file-aligned",
            ));
        }
        let start = merged.entry((partition, generation)).or_insert(0);
        *start = (*start).max(from);
    }
    Ok(merged)
}

/// One stream's scanned interval, frozen with `Q`.
struct StreamScan {
    node: usize,
    partition: u32,
    generation: u64,
    from: u64,
    required_end: u64,
}

/// Merge cursor of one stream: at most one owner page of batches.
struct Cursor {
    scan: StreamScan,
    next: Option<u64>,
    buffer: VecDeque<RelocationBatch>,
    /// Members read ahead for the next filtered puts of the stream, each with
    /// its put's position; `None` when the page read failed or the record is
    /// not a put.
    members: VecDeque<(OwnerPosition, Option<(Bytes, Bytes)>)>,
    /// First unretired offset at or after `from`, from the first page.
    start: Option<u64>,
    /// Set once nothing more will be fetched.
    upper: Option<u64>,
    /// True when a scanned batch's version is at or above the scan cut `Q`:
    /// native's scan stops at its first record at or above its upper limit.
    /// A stream that ends without one ended at its durable end, where native
    /// reaches `EndOfWal` and stops with terminal 0.
    above_cut: bool,
}

/// Whether `version` is at or above the scan cut `q`. Cuts are exclusive, so
/// the batch at `q` is the first unprocessed one and the scan stops there, as
/// native's `position.offset() >= upper_limit` test does.
fn at_or_above_cut(version: BatchVersion, q: BatchVersion) -> bool {
    version >= q
}

/// One value copy for the serving generation: full key, value and the logical
/// version the copy re-points.
type RelocatedValue = (Bytes, Bytes, BatchVersion);

fn cancelled() -> LocalDbError {
    LocalDbError::new("relocation pass cancelled by shutdown")
}

/// Whether a store may carry the pass's adoption and retirement. Every stored
/// region must cover the scan cut (`cut >= q`, Amendment 13a) because its rows
/// are built at `cut`. A forced store must also have a flush frontier at or
/// above `q` (`promotion_cut >= q`). A store that covers neither stays
/// deferred for the next trigger instead of adopting starts or retiring files.
/// A store that did not store is never usable, whatever the other fields say.
pub(super) fn usable_after_snapshot(
    stored: bool,
    forced: bool,
    cut: BatchVersion,
    promotion_cut: BatchVersion,
    q: BatchVersion,
) -> bool {
    stored && cut >= q && (!forced || promotion_cut >= q)
}

/// Whether `position` lies below the exclusive byte target of its own stream.
/// `targets` are `(location_id, exclusive byte end)` resolved once per chunk;
/// offsets of different owner WALs have no shared order.
fn below_target(position: &VersionPosition, targets: &[(u32, u64)]) -> bool {
    let location_id = position.location_id();
    let offset = position.offset();
    targets
        .iter()
        .any(|&(target_id, end)| location_id == target_id && offset < end)
}

/// Bytes one relocation stripe covers: `stripe_bytes` rounded down to whole
/// owner WAL files and at least one file, as native `stripe_range`.
pub(super) fn stripe_range(stripe_bytes: u64, wal_file_bytes: u64) -> u64 {
    let file = wal_file_bytes.max(1);
    (stripe_bytes / file).max(1).saturating_mul(file)
}

/// One stream's remaining range for stripe planning: exclusive `start` and
/// `target`, both whole-file aligned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct StripeSpan {
    pub partition: u32,
    pub generation: u64,
    pub start: u64,
    pub target: u64,
}

/// Next whole-file end per stream for one stripe, `(partition, generation,
/// end)`. The stripe is a total byte count shared across streams in
/// `(generation, partition)` order (older generations first, then partition):
/// offsets of different streams are never compared, only the bytes assigned.
/// Every end is a multiple of the file size because `range`, `start` and
/// `target` are. A stream with no bytes left in the stripe is absent.
pub(super) fn stripe_plan(spans: &[StripeSpan], range: u64) -> Vec<(u32, u64, u64)> {
    let mut ordered = spans.to_vec();
    ordered.sort_unstable_by_key(|span| (span.generation, span.partition));
    let mut remaining = range;
    let mut ends = Vec::new();
    for span in ordered {
        if remaining == 0 {
            break;
        }
        let available = span.target.saturating_sub(span.start);
        let take = remaining.min(available);
        if take == 0 {
            continue;
        }
        ends.push((
            span.partition,
            span.generation,
            span.start.saturating_add(take),
        ));
        remaining -= take;
    }
    ends
}

impl ConcurrentRemoteDatabase {
    /// Ends every durable wait of a relocation pass whose cancel flag is set.
    pub(crate) fn wake_relocation_waits(&self) {
        if let Some(cut) = self.write_core().durable_cut.get() {
            cut.wake_waiters();
        }
    }

    /// One production pass. Native panics its relocator on a pass error and
    /// its background health then fails every later operation; the leased
    /// pass fail-stops the authority the same way. A shutdown cancellation is
    /// not a failure.
    pub(crate) fn background_relocation_pass(&self, cancel: &AtomicBool) {
        if let Err(error) = self.relocation_pass(false, cancel) {
            if error.defers_relocation() {
                self.value_reader().note_relocation_deferral();
                eprintln!("relocation pass deferred by a filter read: {error}");
                return;
            }
            // Relaxed: the flag only selects the outcome; no data is handed off.
            if !cancel.load(Ordering::Relaxed) {
                self.poison(&error);
            }
        }
    }

    /// Run one relocation pass. `observe` records every callback with its key
    /// and value (test observation only; production keeps none). `cancel` is
    /// checked between merged batches and owner polls, before any copy.
    pub(crate) fn relocation_pass(
        &self,
        observe: bool,
        cancel: &AtomicBool,
    ) -> Result<RelocationReport, LocalDbError> {
        self.ensure_healthy()?;
        let core = self.write_core();
        let _running = RelocationRunning::new(&core.relocation_running);
        // Relaxed: it only limits the log.
        core.retirement_warned.store(false, Ordering::Relaxed);
        let (cut, streams, any_adopted_start) = self.freeze_relocation_scan()?;
        let file = core.config.storage.wal_file_bytes;
        let pct = core.config.index.relocation_max_reclaim_pct;
        // Native reports the callbacks its filters produced even when the
        // pass has no whole file before a target and reclaims nothing
        // (`relocation/mod.rs`: the observed callbacks are pushed before the
        // `target_position < wal_file_size + min_wal_position` early return
        // leaves the gate at `NoWork`). The scan is paid for either way, so a
        // `NoWork` report carries it too.
        let empty =
            |streams: Vec<StreamReport>, callbacks: Vec<CallbackRecord>, scan_cut: BatchVersion| {
                RelocationReport {
                    gate: RelocationGate::NoWork,
                    streams,
                    callbacks,
                    copied_survivors: 0,
                    rejected_survivors: 0,
                    scan_cut,
                    stored_target: None,
                    stored_forced: false,
                    promotion_cut: None,
                    deferred: false,
                    // Relaxed: a count of the latest retirement.
                    files_left: core.retirement_left.load(Ordering::Relaxed),
                }
            };
        let Some(q) = cut else {
            return Ok(empty(Vec::new(), Vec::new(), BatchVersion::NONE));
        };
        let mut cursors: Vec<Cursor> = streams
            .into_iter()
            .map(|scan| Cursor {
                next: Some(scan.from),
                scan,
                buffer: VecDeque::new(),
                members: VecDeque::new(),
                start: None,
                upper: None,
                above_cut: false,
            })
            .collect();
        let mut clients = self.relocation_clients()?;
        // One page per stream first: the per-owner budget needs the stream's
        // current oldest unretired offset, and a kept survivor must never fall
        // outside a budget the pass later reclaims against.
        for cursor in &mut cursors {
            self.fill_cursor(&mut clients[cursor.scan.node], cursor, q, cancel)?;
        }
        let mut callbacks = Vec::new();
        let mut stop: Option<(usize, BatchVersion, u64)> = None;
        'merge: loop {
            // Relaxed: a cancellation hint; shutdown joins the worker.
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            for cursor in &mut cursors {
                self.fill_cursor(&mut clients[cursor.scan.node], cursor, q, cancel)?;
            }
            let Some(index) = (0..cursors.len())
                .filter(|&index| !cursors[index].buffer.is_empty())
                .min_by_key(|&index| cursors[index].buffer[0].version)
            else {
                break;
            };
            let batch = cursors[index]
                .buffer
                .pop_front()
                .ok_or_else(|| LocalDbError::new("relocation merge head vanished"))?;
            for (at, put) in batch.puts.iter().enumerate() {
                let keyspace = KeySpace(put.keyspace);
                let descriptor = self.shape.ks(keyspace);
                if descriptor.destroyed() {
                    continue;
                }
                let Some(filter) = descriptor.relocation_filter() else {
                    continue;
                };
                let cursor = &mut cursors[index];
                if cursor
                    .members
                    .front()
                    .is_none_or(|(position, _)| *position != put.position)
                {
                    cursor.members = self.read_members(keyspace, &batch.puts[at..], &cursor.buffer);
                }
                let (key, value) = match cursor.members.pop_front() {
                    Some((_, Some(member))) => member,
                    // The page read failed: read this record alone, so only
                    // its own error ends the pass. As in single-node, a device
                    // or checksum error stops the database. A deadline or a
                    // refused request only defers the pass.
                    _ => self
                        .relocation_member(descriptor, &put.reduced_key, put.position)
                        .map_err(|error| {
                            let device = io::Error::from_raw_os_error(libc::EIO).kind();
                            match error.kind() {
                                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => error,
                                kind if kind == device => error,
                                _ => error.defer_relocation(),
                            }
                        })?,
                };
                let decision = match filter(&key, &value) {
                    crate::Decision::Keep => CallbackDecision::Keep,
                    crate::Decision::Remove => CallbackDecision::Remove,
                    crate::Decision::StopRelocation => CallbackDecision::Stop,
                };
                if observe {
                    callbacks.push(CallbackRecord {
                        keyspace,
                        key: key.clone(),
                        value,
                        wal_position: batch.address.offset,
                        decision,
                    });
                }
                match decision {
                    // Native's scan stops at the Stop record's own position, so
                    // the record and every later one survive and the earlier
                    // members of its batch (called before it in this loop) are
                    // dropped with the rest of the prefix.
                    CallbackDecision::Stop => {
                        stop = Some((index, batch.version, put.position.address.offset));
                        break 'merge;
                    }
                    // Native at the parity tip: a filtered keyspace decides
                    // only where to stop. `Keep` and `Remove` copy nothing.
                    CallbackDecision::Keep | CallbackDecision::Remove => {}
                }
            }
        }
        let reports = stream_reports(&cursors, stop, file, pct, core.epoch)?;
        // One exclusive byte end per stream below which its files are
        // reclaimed: the native whole-file target.
        let mut targets: Vec<(u32, u64, u64)> = reports
            .iter()
            .map(|stream| {
                (
                    stream.partition,
                    stream.fencing_generation,
                    stream.rounded_target,
                )
            })
            .collect();
        targets.retain(|&(partition, generation, target)| {
            let lo = reports
                .iter()
                .find(|stream| {
                    stream.partition == partition && stream.fencing_generation == generation
                })
                .map_or(0, |stream| stream.lo);
            if generation < core.epoch {
                // A sealed stream only needs progress past its oldest live
                // byte; its last file may be partial.
                target > lo
            } else {
                // Native: one whole completed file before its bytes move.
                target >= lo.saturating_add(file)
            }
        });
        if targets.is_empty() {
            // Native runs its GC with the whole-file target on every run that
            // has one, including a target that did not advance; the hybrid
            // retries the retirement here under the already adopted watermark.
            // A finished retained stream has no target but may still own files
            // below its adopted start; retirement must run for it too. Nothing
            // is copied, dropped or stored.
            if reports.iter().any(|stream| stream.rounded_target > 0) || any_adopted_start {
                let _retirement = core.retirement.lock();
                core_retire_dead_wal_files(core)?;
            }
            return Ok(empty(reports, callbacks, q));
        }
        // Native's unread-drop bound: a filtered keyspace drops its entries
        // below the TERMINAL unread, never below the rounded target
        // (`relocation/mod.rs` `relocate_stripe`, `RelocationFlush::Cutoff`
        // carries `terminal_position`). Entries between the target and the
        // terminal go with them, exactly as native's cutoff removes them.
        //
        // Safety of the bound: `relocation_apply` compares an entry with the
        // terminal of its OWN `(partition, generation)` stream only, never
        // with another stream's terminal and never with a global offset. Each
        // terminal is at or below the durable end the scan read, and the scan
        // cut `Q` was frozen under `last_processed` (paper 4.4: relocation
        // reclaims processed bytes). A write admitted after the scan gets a
        // position above `Q`, so it lies above its stream's terminal and is
        // never dropped by this pass.
        // Only the streams that qualified above can drop: a stream with no
        // whole file before its target reclaims nothing, and native's early
        // return leaves its entries alone (`relocation/mod.rs`, the
        // `target_position < wal_file_size + min_wal_position` return).
        let mut spans: Vec<StripeSpan> = targets
            .iter()
            .map(|&(partition, generation, target)| {
                let lo = reports
                    .iter()
                    .find(|stream| {
                        stream.partition == partition && stream.fencing_generation == generation
                    })
                    .map_or(0, |stream| stream.lo);
                StripeSpan {
                    partition,
                    generation,
                    start: lo,
                    target,
                }
            })
            .collect();
        spans.sort_unstable_by_key(|span| (span.generation, span.partition));
        let cutoffs: BTreeMap<(u32, u64), u64> = reports
            .iter()
            .map(|stream| {
                (
                    (stream.partition, stream.fencing_generation),
                    stream.terminal_position,
                )
            })
            .collect();
        // A filtered keyspace drops below its terminal unread on the first
        // stripe that moves its stream, as native applies its cutoff once in
        // the first stripe of the run. Later stripes of the stream have no
        // entry left below the terminal.
        let mut pending_cutoff: BTreeSet<(u32, u64)> = spans
            .iter()
            .map(|span| (span.partition, span.generation))
            .collect();
        let range = stripe_range(core.config.index.relocation_stripe_bytes, file);
        let mut copied = 0u64;
        let mut rejected = 0u64;
        let mut last_store: Option<(BatchVersion, bool, BatchVersion)> = None;
        loop {
            // Relaxed: a cancellation hint; shutdown joins the worker.
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            // The stripe is shared across all streams: offsets of different
            // owner WALs are never compared, only the byte count assigned.
            let plan = stripe_plan(&spans, range);
            if plan.is_empty() {
                break;
            }
            let drop_targets: Vec<(u32, u64, u64)> = plan
                .iter()
                .filter_map(|&(partition, generation, _)| {
                    if !pending_cutoff.contains(&(partition, generation)) {
                        return None;
                    }
                    Some(
                        cutoffs
                            .get(&(partition, generation))
                            .copied()
                            .map(|terminal| (partition, generation, terminal))
                            .ok_or_else(|| LocalDbError::new("relocation cutoff lost a stream")),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            let (stripe_copied, stripe_rejected, blocked) =
                self.relocate_cells(q, &plan, &drop_targets, cancel)?;
            // A newer write applied during the copies can make a re-point
            // miss, and a delete or range drop can hide a value; either way the
            // old value in a reclaimed file stays hidden only while that write
            // survives. Native syncs the value WAL before it deletes files.
            // Wait until every version allocated so far is durable before this
            // stripe's starts are adopted, so a power loss never needs a
            // retired value back.
            core.await_allocated_durable(cancel)?;
            copied = copied.saturating_add(stripe_copied);
            rejected = rejected.saturating_add(stripe_rejected);
            // A survivor this stripe could not verify or copy keeps its
            // stream's start where it was: advancing it would let retirement
            // reclaim bytes that still hold a live value. The copy of that
            // key is not applied.
            let callback_starts: BTreeMap<(u32, u64), u64> = plan
                .iter()
                .filter(|&&(partition, generation, _)| !blocked.contains(&(partition, generation)))
                .map(|&(partition, generation, end)| ((partition, generation), end))
                .collect();
            // The durable index, the control-region fronts and the allocation
            // view the watermark reads, in one native snapshot. Under
            // Amendment 11 the store is a no-op when its target does not
            // advance, and the re-points of this stripe live only in the
            // overlay until a store covers them: a re-point keeps the old
            // version, so nothing else persists it and recovery rebuilds
            // every position from the batch's own address.
            // A no-op store is the routine case for this pass: it re-points
            // and drops *old* versions, while a held checkpoint latch freezes
            // the target. The returned cut alone cannot tell a real store from
            // a no-op (a no-op returns the previous target, wherever it sits
            // relative to `Q`), so the store reports itself.
            // `relocation_apply` returns no drop count, so a stripe that
            // copied nothing still counts as mutating when it had a target to
            // drop against: deferring costs one pass and changes no state,
            // while adopting early can lose data.
            // A real store needs its target to advance, but relocation
            // re-points *old* versions: on an idle database or under a held
            // latch the normal store is a no-op forever and nothing would
            // ever be reclaimed. The forced path therefore runs whenever the
            // normal store did not cover the scan cut. It is unconditional on
            // mutation, which is unknowable until `relocation_apply` returns
            // a drop count; a stripe with a target may always have dropped. It
            // force-flushes the dirty re-pointed cells, syncs the index WAL
            // and rewrites the region at the previous cut, which is native's
            // `rebuild_control_region_from(target)` before `wal.gc`.
            let StoredSnapshot {
                cut,
                stored,
                forced,
                promotion_cut,
                ..
            } = core.relocation_store(q, cancel)?;
            // A forced store keeps the previous target and is bounded by its
            // flush frontier instead: it returns `stored = true` only when
            // `Q <= last_processed_at_capture`, so `retain_processed` kept
            // nothing of `[Q, capture)` in the overlay. A non-forced store
            // must actually cover the scan cut (Amendment 13a). Every
            // re-pointed version is below `Q` (exclusive as-of view), so
            // `cut >= Q` covers all of them. The forced branch's safety lives
            // in the store's flush frontier, so the precondition is checked
            // here instead of trusted: a forced store is usable only when the
            // frontier it used reaches `Q`; a non-forced store must cover the
            // scan cut itself (Amendment 13a).
            let usable = usable_after_snapshot(stored, forced, cut, promotion_cut, q);
            if !usable {
                // The copies and in-memory re-points stay, unreferenced but
                // present; this stripe's start must not move and no file may
                // be retired, or a replay of the stored blobs would read
                // deleted bytes.
                return Ok(RelocationReport {
                    gate: RelocationGate::DidWork,
                    streams: reports,
                    callbacks,
                    copied_survivors: copied,
                    rejected_survivors: rejected,
                    scan_cut: q,
                    stored_target: None,
                    stored_forced: false,
                    promotion_cut: Some(promotion_cut),
                    deferred: true,
                    files_left: core.retirement_left.load(Ordering::Relaxed),
                });
            }
            // Starts rise monotonically; a crash before this repeats the
            // stripe and never retires a file the start does not cover.
            core.adopt_callback_starts(&callback_starts)?;
            last_store = Some((cut, forced, promotion_cut));
            // Test hook: the crash boundary after the durable capture (the
            // region store above and the adopted starts) and before any
            // pruning. The pass fails with every side effect up to it in
            // place, the way a process crash there leaves the files.
            #[cfg(test)]
            if std::mem::take(&mut core.test_hooks.lock().relocation_prune_interruption) {
                return Err(LocalDbError::new("injected relocation prune interruption"));
            }
            // Retirement under the advanced watermark. Like native, a held
            // checkpoint does not keep owner WAL files: the watermark is the
            // two stored terms alone (`dead_wal_files::take_snapshot`). Like
            // native's gc, it deletes what it can and the run goes on: a file
            // it cannot delete yet (a pin, a seal in progress, an unstable
            // page) is taken by a later retirement.
            {
                let _retirement = core.retirement.lock();
                core_retire_dead_wal_files(core)?;
            }
            core.table.metrics().relocation_stripes.inc();
            for &(partition, generation, end) in &plan {
                if blocked.contains(&(partition, generation)) {
                    spans.retain(|span| {
                        span.partition != partition || span.generation != generation
                    });
                    continue;
                }
                if let Some(span) = spans
                    .iter_mut()
                    .find(|span| span.partition == partition && span.generation == generation)
                {
                    span.start = span.start.max(end);
                }
                pending_cutoff.remove(&(partition, generation));
            }
            spans.retain(|span| span.start < span.target);
            // Test hook: the crash boundary after a completed stripe's store,
            // adoption and retirement, before the next stripe copies.
            #[cfg(test)]
            if std::mem::take(&mut core.test_hooks.lock().relocation_stripe_interruption) {
                return Err(LocalDbError::new("injected relocation stripe interruption"));
            }
        }
        let Some((cut, forced, promotion_cut)) = last_store else {
            return Err(LocalDbError::new("relocation stripe loop made no progress"));
        };
        Ok(RelocationReport {
            gate: RelocationGate::DidWork,
            streams: reports,
            callbacks,
            copied_survivors: copied,
            rejected_survivors: rejected,
            scan_cut: q,
            stored_target: Some(cut),
            stored_forced: forced,
            promotion_cut: Some(promotion_cut),
            deferred: false,
            // Relaxed: a count of the latest retirement, of this pass or the
            // snapshot thread.
            files_left: core.retirement_left.load(Ordering::Relaxed),
        })
    }

    /// Drop every entry of a filtered keyspace below its stream's terminal,
    /// then copy and re-point every live entry of every other keyspace below
    /// its own stream's target. Native's rule at the parity tip: a filtered
    /// keyspace copies nothing (`relocation/mod.rs` calls only
    /// `sync_flush_for_relocation(.., Cutoff)` for it). No exclusive gate and
    /// no write barrier: entries at or above their target are untouched, and a
    /// concurrent write above `Q` keeps its version because a re-point never
    /// changes a version.
    #[allow(
        clippy::type_complexity,
        reason = "three scalars of one pass outcome; a struct would rename the tuple fields only"
    )]
    #[allow(
        clippy::too_many_arguments,
        reason = "one internal call site; the accumulators are the pass's own outputs"
    )]
    fn relocate_cells(
        &self,
        q: BatchVersion,
        targets: &[(u32, u64, u64)],
        drop_targets: &[(u32, u64, u64)],
        cancel: &AtomicBool,
    ) -> Result<(u64, u64, BTreeSet<(u32, u64)>), LocalDbError> {
        let limit = self.relocation_batch_max_bytes();
        let mut copied = 0u64;
        let mut rejected = 0u64;
        let mut blocked: BTreeSet<(u32, u64)> = BTreeSet::new();
        // A stream whose survivor was rejected keeps no target: neither a copy
        // re-point nor a drop may touch its entries for the rest of the pass.
        let mut live_targets: Vec<(u32, u64, u64)> = targets.to_vec();
        for descriptor in self.shape.iter_ks() {
            let keyspace = descriptor.id();
            if descriptor.destroyed() {
                continue;
            }
            let filtered = descriptor.relocation_filter().is_some();
            if filtered && drop_targets.is_empty() {
                // The cutoff ran in the first stripe that moved each stream;
                // later stripes have no entry left below a terminal.
                continue;
            }
            let mut cell = descriptor.first_cell();
            loop {
                if cancel.load(Ordering::Relaxed) {
                    return Err(cancelled());
                }
                live_targets.retain(|&(partition, generation, _)| {
                    !blocked.contains(&(partition, generation))
                });
                if filtered {
                    // Native copies nothing for a filtered keyspace: the
                    // entries it removes are dropped unread below the terminal.
                    self.write_core().table.relocation_apply(
                        keyspace,
                        &cell,
                        RelocationApply::Drop,
                        drop_targets,
                    )?;
                } else {
                    copied += self.relocate_cell(
                        keyspace,
                        descriptor,
                        &cell,
                        q,
                        &live_targets,
                        limit,
                        cancel,
                        &mut rejected,
                        &mut blocked,
                    )?;
                }
                let Some(next) = self.write_core().table.next_cell(descriptor, &cell, false) else {
                    break;
                };
                cell = next;
            }
        }
        Ok((copied, rejected, blocked))
    }

    /// One cell: copy its live survivors in bounded chunks and re-point each
    /// chunk before the next. The view holds a cut latch, so promotion cannot
    /// pass `Q` while its positions are still being copied (I6).
    #[allow(
        clippy::too_many_arguments,
        reason = "one internal call site; the accumulators are the pass's own outputs"
    )]
    fn relocate_cell(
        &self,
        keyspace: KeySpace,
        descriptor: &crate::key_shape::KeySpaceDesc,
        cell: &CellId,
        q: BatchVersion,
        targets: &[(u32, u64, u64)],
        limit: usize,
        cancel: &AtomicBool,
        rejected: &mut u64,
        blocked: &mut BTreeSet<(u32, u64)>,
    ) -> Result<u64, LocalDbError> {
        let (view, latch) = self.write_core().table.relocation_view(keyspace, cell, q)?;
        let locations = self.write_core().table.locations();
        // A target stream with no location row cannot hold any indexed
        // position, so it matches nothing and is skipped.
        let resolved_targets: Vec<(u32, u64)> = targets
            .iter()
            .filter_map(|&(partition, generation, end)| {
                locations
                    .location_id(partition, generation)
                    .map(|id| (id, end))
            })
            .collect();
        let mut chunk: Vec<RelocatedValue> = Vec::new();
        let mut expected: Vec<(Bytes, VersionPosition)> = Vec::new();
        let mut bytes = 0usize;
        let mut copied = 0u64;
        // Below its own stream's target only: offsets of other streams are
        // never comparable.
        let mut survivors = view
            .iter()
            .filter(|(_, position)| below_target(position, &resolved_targets));
        let mut page: Vec<(Bytes, VersionPosition)> = Vec::new();
        loop {
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            let mut page_bytes = 0usize;
            for row in survivors.by_ref() {
                page_bytes = page_bytes.saturating_add(row.1.len() as usize);
                page.push(row);
                if page.len() == MAX_PAGE_RECORDS || page_bytes >= limit {
                    break;
                }
            }
            if page.is_empty() {
                break;
            }
            // One read per owner for the page. A failed page is read again
            // row by row, so only a failing row is rejected.
            let members: Vec<_> = match self.value_reader().read_many_entries(keyspace, &page) {
                Ok(members) => members.into_iter().map(Ok).collect(),
                Err(_) => {
                    let mut members = Vec::with_capacity(page.len());
                    for (reduced_key, position) in &page {
                        // Each read of a hung owner can take a whole deadline,
                        // and close joins the pass.
                        if cancel.load(Ordering::Relaxed) {
                            return Err(cancelled());
                        }
                        members.push(self.value_reader().read_indexed(
                            descriptor,
                            reduced_key,
                            *position,
                        ));
                    }
                    members
                }
            };
            for ((reduced_key, position), member) in page.drain(..).zip(members) {
                // A survivor whose bytes do not verify against the indexed CRC
                // is not copied: the entry keeps its old position, the
                // rejection is counted, and its stream's start will not
                // advance this pass.
                let member = match member {
                    Ok(member) => member,
                    Err(_) => {
                        *rejected += 1;
                        let entry = locations.resolve(position.location_id()).ok_or_else(|| {
                            LocalDbError::new(format!(
                                "relocation position names location {} outside the table",
                                position.location_id()
                            ))
                        })?;
                        blocked.insert((entry.partition, entry.generation));
                        continue;
                    }
                };
                let Some((key, value)) = member else {
                    // A tombstone has no value to copy. A filtered keyspace
                    // never reaches here; another keyspace keeps the
                    // tombstone's entry, and native copies nothing for it
                    // either.
                    continue;
                };
                bytes = bytes.saturating_add(value.len());
                chunk.push((key, value, position.batch()));
                expected.push((reduced_key, position));
                if bytes >= limit {
                    copied += self.flush_relocated(
                        keyspace,
                        cell,
                        &mut chunk,
                        &mut expected,
                        targets,
                        rejected,
                        blocked,
                        cancel,
                    )?;
                    bytes = 0;
                }
            }
        }
        // A stream that lost a survivor anywhere in this cell keeps no target
        // for the remaining chunks either, or a re-point would name bytes the
        // pass did not verify.
        let live: Vec<(u32, u64, u64)> = targets
            .iter()
            .copied()
            .filter(|&(partition, generation, _)| !blocked.contains(&(partition, generation)))
            .collect();
        copied += self.flush_relocated(
            keyspace,
            cell,
            &mut chunk,
            &mut expected,
            &live,
            rejected,
            blocked,
            cancel,
        )?;
        drop(latch);
        Ok(copied)
    }

    /// Write one chunk of copies to the serving generation, then re-point the
    /// expected positions. The copy is written before the compare-and-set, so a
    /// crash leaves either the old position (copy unreferenced) or the new one.
    #[allow(
        clippy::too_many_arguments,
        reason = "one internal call site; a context struct would only rename the parameters"
    )]
    fn flush_relocated(
        &self,
        keyspace: KeySpace,
        cell: &CellId,
        chunk: &mut Vec<RelocatedValue>,
        expected: &mut Vec<(Bytes, VersionPosition)>,
        targets: &[(u32, u64, u64)],
        rejected: &mut u64,
        blocked: &mut BTreeSet<(u32, u64)>,
        cancel: &AtomicBool,
    ) -> Result<u64, LocalDbError> {
        if chunk.is_empty() {
            return Ok(0);
        }
        let RelocatedCopies {
            members,
            last_version,
        } = self.write_relocated_batch(keyspace, cell, chunk.as_slice())?;
        let locations = self.write_core().table.locations();
        // The invariant: an index entry never names a position that is not
        // durable-proven. A re-point keeps its entry's old version, so no cut
        // check on the index covers the copy; on the native tier the copy is
        // only in the owner's page cache until this returns. On error nothing is
        // applied: the copies stay unreferenced and the next pass retries.
        self.write_core()
            .await_copies_durable(last_version, cancel)?;
        #[cfg(test)]
        {
            let pause = self
                .write_core()
                .test_hooks
                .lock()
                .relocation_copy_pause
                .take();
            if let Some((entered, resume)) = pause {
                let _ = entered.try_send((keyspace, expected.first().map(|(key, _)| key.clone())));
                let _ = resume.recv();
            }
        }
        if members.len() != chunk.len() || expected.len() != chunk.len() {
            return Err(LocalDbError::new(
                "relocation copy returned a different member count",
            ));
        }
        let mut updates: Vec<(Bytes, VersionPosition, VersionPosition)> =
            Vec::with_capacity(chunk.len());
        // The reverse stream lookup is once per distinct (partition, generation)
        // in the chunk, not once per member.
        let mut last_stream: Option<(u32, u64, u32)> = None;
        for ((key, expected_position), member) in expected.drain(..).zip(members) {
            // The owner's CRC verifies the transfer. It is never stored: a
            // write that differs from the indexed bytes is rejected, keeps its
            // old position and withdraws its stream's target, so a later read
            // can never succeed on corrupted bytes.
            if member.payload_crc != expected_position.payload_crc() {
                *rejected += 1;
                let entry = locations
                    .resolve(expected_position.location_id())
                    .ok_or_else(|| {
                        LocalDbError::new(format!(
                            "relocation position names location {} outside the table",
                            expected_position.location_id()
                        ))
                    })?;
                blocked.insert((entry.partition, entry.generation));
                continue;
            }
            let stream = (member.address.partition, member.address.segment_generation);
            let location_id = match last_stream {
                Some((partition, generation, id)) if (partition, generation) == stream => id,
                _ => {
                    let id = locations.location_id(stream.0, stream.1).ok_or_else(|| {
                        LocalDbError::new(format!(
                            "relocated copy names stream ({}, {}) not in the location table",
                            stream.0, stream.1
                        ))
                    })?;
                    last_stream = Some((stream.0, stream.1, id));
                    id
                }
            };
            let new = expected_position.repointed_to(
                location_id,
                member.address.offset,
                member.address.len,
            )?;
            updates.push((key, expected_position, new));
        }
        let copied = u64::try_from(updates.len()).unwrap_or(u64::MAX);
        chunk.clear();
        // A stream blocked by this write keeps no target: its entries are
        // neither re-pointed nor dropped in the rest of the pass.
        let live: Vec<(u32, u64, u64)> = targets
            .iter()
            .copied()
            .filter(|&(partition, generation, _)| !blocked.contains(&(partition, generation)))
            .collect();
        self.write_core().table.relocation_apply(
            keyspace,
            cell,
            RelocationApply::Repoint(&updates),
            &live,
        )?;
        Ok(copied)
    }

    /// `Q` and the retained streams' scan intervals, frozen together in one
    /// publication-actor capture.
    fn freeze_relocation_scan(
        &self,
    ) -> Result<(Option<BatchVersion>, Vec<StreamScan>, bool), LocalDbError> {
        let core = self.write_core();
        let q = core.table.last_processed();
        // One consistent view from the actor: `published_next` and the scan
        // intervals are captured together, and no lock is held across the pass.
        let state = core.capture_publisher()?;
        let published_next = state.published_next;
        // Cuts are exclusive (`below(cut) = version < cut`) and `published_next`
        // is the next sequence to publish, so `q == published_next` names only
        // published batches: it is the normal idle state (everything published
        // and processed). A cut ABOVE the published floor names a batch that may
        // still be published under us; the publisher state is the authority.
        if q != BatchVersion::NONE && q.epoch == core.epoch && q.sequence > published_next {
            return Err(LocalDbError::new(
                "relocation stable cut exceeds published floor",
            ));
        }
        let q = (q != BatchVersion::NONE).then_some(q);
        let mut streams = Vec::new();
        let mut any_adopted_start = false;
        for (node, generations) in state.retained_epochs.iter().enumerate() {
            let partition = core.config.endpoints[node].partition;
            for &generation in generations {
                let from = state
                    .callback_starts
                    .get(&(partition, generation))
                    .copied()
                    .unwrap_or(0);
                any_adopted_start |= from > 0;
                let Some(position) = state.positions.get(&(partition, generation)) else {
                    continue;
                };
                // A stream whose durable prefix is not contiguous yet has no
                // scan bound that proves completeness: skip it, never guess.
                if !position.complete {
                    continue;
                }
                // A sealed stream whose adopted start reached its end has no
                // byte left to scan. The clean-tail target is rounded up to
                // the end of the last file, so the start can lie above the
                // end; the owner refuses a page whose start is above its end.
                if generation < core.epoch && from >= position.durable_end {
                    continue;
                }
                streams.push(StreamScan {
                    node,
                    partition,
                    generation,
                    from,
                    required_end: position.durable_end,
                });
            }
        }
        streams.sort_by_key(|stream| (stream.partition, stream.generation));
        Ok((q, streams, any_adopted_start))
    }

    /// One dedicated authenticated session per owner: relocation pages never
    /// use the owner worker's control lane.
    fn relocation_clients(&self) -> Result<Vec<Client>, LocalDbError> {
        let config = &self.write_core().config;
        let tls_config = config
            .tls
            .client_config_with_identity()
            .map_err(LocalDbError::component)?;
        config
            .endpoints
            .iter()
            .map(|endpoint| {
                let mut tls = config.tls.clone();
                tls.server_name = endpoint.server_name.clone();
                Client::connect_shared(
                    &endpoint.address,
                    &tls,
                    tls_config.clone(),
                    config.timeout,
                    config.partition_config(1, endpoint.partition),
                    &self.shape,
                )
                .map_err(|error| {
                    LocalDbError::new(format!(
                        "relocation session to partition {} failed: {error}",
                        endpoint.partition
                    ))
                })
            })
            .collect()
    }

    /// Give `cursor` a head batch or mark it ended. Batches above `Q` end
    /// the stream at their offset. Waits, bounded by the configured timeout,
    /// while the owner has not adopted the required end.
    fn fill_cursor(
        &self,
        client: &mut Client,
        cursor: &mut Cursor,
        q: BatchVersion,
        cancel: &AtomicBool,
    ) -> Result<(), LocalDbError> {
        let deadline = Instant::now() + self.config.timeout;
        while cursor.buffer.is_empty() && cursor.upper.is_none() {
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            let Some(from) = cursor.next else {
                cursor.upper = Some(cursor.scan.required_end);
                break;
            };
            let page = client
                .relocation_page(
                    self.epoch,
                    cursor.scan.generation,
                    from,
                    cursor.scan.required_end,
                    PAGE_BATCHES,
                )
                .map_err(|error| {
                    LocalDbError::new(format!(
                        "relocation page of partition {} generation {} failed: {error}",
                        cursor.scan.partition, cursor.scan.generation
                    ))
                })?;
            cursor.start.get_or_insert(page.start);
            if page.available_end < cursor.scan.required_end {
                if Instant::now() >= deadline {
                    return Err(LocalDbError::new(
                        "relocation scan: owner adoption stays below the published cut",
                    ));
                }
                std::thread::sleep(BEHIND_POLL);
                continue;
            }
            for batch in page.batches {
                if at_or_above_cut(batch.version, q) {
                    cursor.upper = Some(batch.address.offset);
                    cursor.above_cut = true;
                    break;
                }
                cursor.buffer.push_back(batch);
            }
            cursor.next = page.next;
        }
        Ok(())
    }

    /// The members of the next filtered puts of `keyspace` in scan order,
    /// `first` and then the batches of `later`, with one page read per owner,
    /// bounded by the page length and the copy batch bytes. A failed page
    /// keeps its rows without members, so the caller reads each of them alone
    /// and does not read the page again.
    fn read_members(
        &self,
        keyspace: KeySpace,
        first: &[RelocationPut],
        later: &VecDeque<RelocationBatch>,
    ) -> VecDeque<(OwnerPosition, Option<(Bytes, Bytes)>)> {
        let limit = self.relocation_batch_max_bytes();
        let locations = self.write_core().table.locations();
        let mut positions = Vec::new();
        let mut rows = Vec::new();
        let mut bytes = 0usize;
        for put in first
            .iter()
            .chain(later.iter().flat_map(|batch| &batch.puts))
        {
            let descriptor = self.shape.ks(KeySpace(put.keyspace));
            if descriptor.destroyed() || descriptor.relocation_filter().is_none() {
                continue;
            }
            if KeySpace(put.keyspace) != keyspace
                || rows.len() == MAX_PAGE_RECORDS
                || bytes >= limit
            {
                break;
            }
            let Ok(position) = VersionPosition::from_owner(put.position, locations) else {
                break;
            };
            bytes = bytes.saturating_add(position.len() as usize);
            positions.push(put.position);
            rows.push((put.reduced_key.clone(), position));
        }
        let members = self
            .value_reader()
            .read_many_entries(keyspace, &rows)
            .unwrap_or_else(|_| vec![None; rows.len()]);
        positions.into_iter().zip(members).collect()
    }

    /// The member value of one exact position through the native decode
    /// helper. The scan's `payload_crc` covers the bytes the owner just read,
    /// so a corrupt frame fails here and never reaches a copy; the copy ladder
    /// re-points from the index view, whose own CRC is the authority.
    fn relocation_member(
        &self,
        descriptor: &crate::key_shape::KeySpaceDesc,
        reduced_key: &[u8],
        position: crate::distributed::types::OwnerPosition,
    ) -> Result<(Bytes, Bytes), LocalDbError> {
        // Our own scan and location table: a position they cannot express is
        // a defect, never a deferral.
        let position = VersionPosition::from_owner(position, self.write_core().table.locations())
            .map_err(|error| {
            LocalDbError::with_kind(io::ErrorKind::InvalidData, error.message())
        })?;
        self.value_reader()
            .read_indexed(descriptor, reduced_key, position)?
            .ok_or_else(|| {
                // Our own index named it: a defect, never a deferral.
                LocalDbError::with_kind(
                    io::ErrorKind::InvalidData,
                    "relocation member is not a put",
                )
            })
    }
}

/// Per-stream lo, terminal and native whole-file target. `stop` names the
/// cursor, version and offset of the first Stop batch.
fn stream_reports(
    cursors: &[Cursor],
    stop: Option<(usize, BatchVersion, u64)>,
    file: u64,
    pct: u8,
    serving: u64,
) -> Result<Vec<StreamReport>, LocalDbError> {
    let mut reports: Vec<StreamReport> = cursors
        .iter()
        .enumerate()
        .map(|(index, cursor)| {
            let start = cursor
                .start
                .unwrap_or(cursor.scan.from)
                .max(cursor.scan.from);
            let lo = start - start % file;
            let processed_upper = cursor.upper.unwrap_or(cursor.scan.required_end);
            let ended = || processed_upper;
            // No `Stop` and no record at or above `Q` anywhere in the scan:
            // native's scan reaches `EndOfWal` and leaves the terminal at 0, so
            // the pass performs no stripe (no copy, no cutoff, no retirement).
            // The clean tail only becomes a terminal once some stream stopped
            // at a record at or above `Q`, which is the position native stops
            // at when its frontier lags the written data.
            let no_stop = stop.is_none() && !cursors.iter().any(|cursor| cursor.above_cut);
            let terminal_position = match stop {
                _ if no_stop => 0,
                Some((stream, _, offset)) if stream == index => offset,
                // Every unconsumed head is after the Stop in logical order, so
                // this stream stops at its first record, the position native's
                // linear scan would have stopped at.
                Some(_) => cursor.buffer.front().map_or_else(ended, |head| {
                    head.puts
                        .first()
                        .map_or(head.address.offset, |put| put.position.address.offset)
                }),
                None => ended(),
            };
            StreamReport {
                partition: cursor.scan.partition,
                fencing_generation: cursor.scan.generation,
                lo,
                processed_upper,
                stream_end: cursor.scan.required_end,
                terminal_position,
                rounded_target: 0,
            }
        })
        .collect();
    // Per owner: budget over its streams, oldest generation first.
    let mut partitions: Vec<u32> = reports.iter().map(|stream| stream.partition).collect();
    partitions.dedup();
    for partition in partitions {
        let spans: Vec<OwnerSpan> = reports
            .iter()
            .filter(|stream| stream.partition == partition)
            .map(|stream| OwnerSpan {
                generation: stream.fencing_generation,
                lo: stream.lo,
                hi: stream.processed_upper.max(stream.lo),
            })
            .collect();
        let ends = span_budget_end(&spans, file, pct);
        for stream in reports
            .iter_mut()
            .filter(|stream| stream.partition == partition)
        {
            let budget_end = ends
                .get(&stream.fencing_generation)
                .copied()
                .ok_or_else(|| LocalDbError::new("relocation budget lost a stream"))?;
            let target = stream.terminal_position.min(budget_end);
            // A sealed stream can never append, so its clean tail (the exact
            // stream end) is rounded UP to the end of its last file: a
            // callback start is a file-aligned offset (the manifest and the
            // merge refuse any other), and a start below the stream end could
            // never satisfy trim eligibility (`callback_start >= durable_end`)
            // or the full-coverage retirement of the last partial file. The
            // bytes between the stream end and the file end hold no frame,
            // so no copy is skipped. Any other target, a mid-file Stop or a
            // percentage budget included, rounds down as native does;
            // otherwise the file would be retired with live bytes above the
            // target that no copy covers.
            // The clean tail is exactly the stream end: a Stop or record at
            // or above Q made the scan end there without a budget cut.
            let clean_tail = stream.fencing_generation < serving
                && target == stream.processed_upper
                && target == stream.stream_end;
            stream.rounded_target = if clean_tail {
                target
                    .checked_next_multiple_of(file)
                    .ok_or_else(|| LocalDbError::new("relocation clean-tail target overflow"))?
            } else {
                target - target % file
            };
        }
    }
    Ok(reports)
}

#[cfg(test)]
#[path = "relocation_unit_tests.rs"]
mod unit_tests;

#[cfg(test)]
#[path = "relocation_promoted_l1_tests.rs"]
mod promoted_l1_tests;
