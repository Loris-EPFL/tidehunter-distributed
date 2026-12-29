//! R1 relocation pass: native `WalBased` relocation semantics on leased owner
//! WALs (paper §2.3 principle 3 and §4.4: relocation never blocks writes).
//!
//! Convention (A13): cuts are exclusive (`below(cut)` is `version < cut`),
//! starts are inclusive and ends are exclusive.
//!
//! One pass:
//! 1. Freeze the scan cut `Q` = `Loader::last_processed()` (`min` of the
//!    contiguous index-applied cut and any held checkpoint latch) and, per
//!    retained stream `(partition, fencing generation)`, the scan interval
//!    `[callback start, durable end)`.
//! 2. Page each stream's original batches from its owner (`RelocationPage`,
//!    metadata only). Without a relocation filter no callback runs, and each
//!    owner is asked only where its stream reaches `Q`. With a filter, merge
//!    the batches in global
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
//!    terminal only when the pass saw a `Stop` or a record at or above `Q`, or
//!    batches were published while it scanned (native sees those on its live
//!    WAL), and otherwise the pass reports `NoWork`. The target is the native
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
//! 6. The copies of a stripe are made in log order, so that values written
//!    together stay together, and re-pointed cell by cell after them
//!    ([`log_order`]); a stripe with too many survivors to list is copied and
//!    re-pointed cell by cell, as native does. Each cell's re-points and drops
//!    are written to the index at once, as native writes them
//!    (`relocation/mod.rs` `relocate_stripe`). Make the
//!    stripe durable after it: one snapshot writes what native's threshold rule
//!    names plus what the scan cut needs, waits until every version allocated
//!    before it is synced on its owner, so also its copies and every write that
//!    hid a value, then stores the re-pointed index and the control
//!    region (per-stream `replay_from`). One manifest replacement raises the
//!    callback starts monotonically, then retirement runs under the advanced
//!    watermark. Bytes below both terms hold no live value, so no `Keep`
//!    survivor is ever unreachable and no reference walk is needed. A store
//!    that is not usable (its wait timed out, or its cut does not cover `Q`)
//!    defers the pass: no start moves and nothing is retired. A failed owner
//!    ends the pass with an error.
//!
//! A `NoWork` pass copies nothing, stores nothing and moves no start; only its
//! retirement retry can delete retired files. Offsets of different streams are
//! never compared: every target and every watermark term is per `(partition,
//! generation)`, because independent owner WALs have no shared byte order.

use super::concurrent::RelocatedMember;
use super::dead_wal_files::core_retire_dead_wal_files;
use super::file_inventory::{OwnerSpan, span_budget_end};
use super::owner_sessions::{OwnerSessions, owner_error};
use super::pending_read::{PositionHashBuilder, member_read_is_retired};
use super::*;
use crate::cell::CellId;
use crate::distributed::hybrid::RelocationApply;
use crate::distributed::hybrid::RelocationTargets;
use crate::distributed::hybrid::StoredSnapshot;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::read::MAX_PAGE_RECORDS;
use crate::distributed::storage::{RelocationBatch, RelocationPut};
use crate::distributed::types::{OwnerPosition, PhysicalValueAddress};
use crate::wal::position::IndexCut;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

/// Held by the one relocation pass that runs. It keeps the snapshot thread's
/// byte trigger off, as native `PeriodicSnapshotPause`
/// (`relocation/mod.rs:78-93` and `db.rs:801-824`): the pass's own copies
/// advance the owner tails and would otherwise store a region every
/// `snapshot_written_bytes`. Only the timed root runs meanwhile.
///
/// A second pass is refused, and deferred, not fail-stop. A re-point is in no
/// WAL, so no replay position covers it: the pass stores the re-points itself,
/// after it applies them and before it retires a file. A second pass could
/// retire originals that the re-points of the first still replace only in
/// memory.
struct RelocationRunning<'a>(&'a AtomicBool);

impl<'a> RelocationRunning<'a> {
    fn new(flag: &'a AtomicBool) -> Result<Self, LocalDbError> {
        // AcqRel: the release pairs with the snapshot thread's Acquire load,
        // the acquire with the Release of the previous pass.
        if flag.swap(true, Ordering::AcqRel) {
            let refused = LocalDbError::new("a relocation pass is already running");
            return Err(refused.defer_relocation());
        }
        Ok(Self(flag))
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
    /// Survivors whose record failed its checks, or whose copy differed from
    /// it. They keep their old position and their stream's start does not
    /// advance this pass.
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
    /// The flush frontier the attempted store actually used (the promotion
    /// clamp, or the new cut when the store moved it), or `None` when no store
    /// was attempted. Evidence for why a pass deferred.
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
    partition_indexes: &HashMap<u32, usize, PositionHashBuilder>,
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

/// One value copy for the serving generation: keyspace, full key, value and the
/// logical version the copy re-points.
type RelocatedValue = (KeySpace, Bytes, Bytes, BatchVersion);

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

    /// One production pass, and the one verdict on its failure. A failure that
    /// a later pass can heal is marked where it arose (an owner exchange, a
    /// copy write, a wait for an owner): the pass is deferred, counted and
    /// logged. Every other failure, and any failure that stopped the write
    /// core, fail-stops the database, as native's relocator panics on a pass
    /// error. A shutdown cancellation is not a failure.
    pub(crate) fn background_relocation_pass(&self, cancel: &AtomicBool) {
        if let Err(error) = self.relocation_pass(false, cancel) {
            if error.defers_relocation() && self.ensure_healthy().is_ok() {
                self.value_reader().note_relocation_deferral();
                eprintln!("relocation pass deferred: {error}");
                return;
            }
            // Relaxed: the flag only selects the outcome; no data is handed off.
            if !cancel.load(Ordering::Relaxed) {
                self.poison(&error);
            }
        }
    }
}

mod copy;
mod hooks;
mod log_order;
mod pass;
mod scan;

use scan::{Cursor, stream_reports};
#[cfg(test)]
use scan::{StreamScan, at_or_above_cut};

#[cfg(test)]
mod unit_tests;

#[cfg(test)]
mod promoted_l1_tests;
