//! The snapshot pass and the thread that paces it.
//!
//! Convention (A13): cuts are exclusive (`below(cut)` is `version < cut`),
//! starts are inclusive and ends are exclusive.
//!
//! This is native `Db::rebuild_control_region_from` (`db.rs:1627-1730`) and its
//! periodic driver (`db.rs:505-555`) over the hybrid index. The pass is the same
//! sequence with two substitutions, and nothing else:
//!
//! * the **stale-cell threshold** and the **root trigger** are value-byte
//!   distances (`snapshot_unload_threshold`, `snapshot_written_bytes`) exactly
//!   as native, taken from the monotone published-byte counter (I2b);
//! * the **value WAL fsync** becomes a release-mode proof that the region head
//!   is at or below the persisted Version B durable cut. Native syncs because
//!   its `last_processed` is an in-process frontier with no durable record; the
//!   hybrid has one, and it is fsynced before this region, so every position
//!   the stored region names is already owner-synced or aborted. A head above
//!   the cut is a Version B defect: the pass stores nothing and reports
//!   `Invalid`, which is the fail-closed behaviour native's `expect` provides.
//!
//! Ordering that must not be rearranged:
//!
//! 1. a cut latch is pinned across both passes, so promotion cannot walk past
//!    the head this pass will prove (native's flush frontier cannot pass
//!    `last_processed` for the same reason);
//! 2. both passes run unconditionally, so a stalled cut still force-flushes
//!    stale cells, relocates and collects garbage exactly as native does;
//! 3. the cut the region names is native's `replay_from` — the minimum
//!    `last_processed` over the snapshot's non-empty cells, capped at the head —
//!    not the head itself: a dirty cell that was not flushed is replayed from
//!    its own frontier instead of being lost. The cut is proved durable and the
//!    owner views are drained at it **after** the snapshot, because the
//!    per-cell frontiers the snapshot captured are what the region will name;
//! 4. only the region store and the unlink are conditional on the cut having
//!    advanced. Without a new region on disk, deleting a file the previous
//!    region names would break recovery.
//!
//! Everything after the pass-1 barrier is cold: it runs once per
//! `snapshot_written_bytes` or hour, never on a put or a get.

use super::region::{
    HybridControlRegion, MAX_REGION_STREAMS, OlderStream, StreamFront, max_region_cells,
    older_replay_from, snapshot_due, stale_threshold,
};
use super::table::HybridTable;
use crate::control::RelocateFiles;
use crate::distributed::remote_db::RemoteDatabase;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::metrics::TimerExt;
use crate::wal::position::WalFileId;
use std::collections::{BTreeMap, HashSet};
use std::sync::Weak;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Cadence of the snapshot thread. Native hardcodes one death check per second,
/// sixty per pass, and one timed root per hour; the defaults reproduce that.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SnapshotConfig {
    /// Native `snapshot_written_bytes`: value bytes between roots.
    pub(crate) written_bytes: u64,
    /// Native `SNAPSHOT_EVERY_SECS`: a root per interval whatever the bytes.
    pub(crate) interval: Duration,
    /// Liveness poll between checks.
    pub(crate) poll: Duration,
    /// Polls per check; `poll * polls_per_check` is the byte-check cadence.
    pub(crate) polls_per_check: u32,
}

impl SnapshotConfig {
    /// Native cadence: 60 s polls, hourly root.
    pub(crate) fn native(written_bytes: u64) -> Self {
        Self {
            written_bytes,
            interval: Duration::from_secs(3600),
            poll: Duration::from_secs(1),
            polls_per_check: 60,
        }
    }
}

/// Runs the pass until the database is dropped or a pass fails.
///
/// A failed pass is fail-stop: the exact cause becomes the engine's first
/// recorded failure, the way native's `expect("Failed to rebuild control
/// region")` stops the process, so a caller cannot keep serving from an index
/// whose root no longer advances.
pub(crate) fn spawn_snapshot_thread(
    db: Weak<RemoteDatabase>,
    config: SnapshotConfig,
) -> std::io::Result<JoinHandle<()>> {
    // Native initialises the distance at the WAL position current when the
    // thread starts, so the first root after a restart comes a full window
    // later. Owner stream tails are the hybrid analogue and use the same bytes
    // as the stored rows' `replay_from`. This initial seed is the current
    // stream-tail sum, matching native's start position, not the stored
    // region's `replay_from`; every completed pass resets it to that pass's
    // `replay_from`.
    let mut stored = db.upgrade().map_or(0, |db| db.owner_stream_tail_bytes());
    thread::Builder::new()
        .name("hybrid-snapshot".to_owned())
        .spawn(move || {
            let mut last_root = Instant::now();
            loop {
                for _ in 0..config.polls_per_check {
                    if db.strong_count() == 0 {
                        return;
                    }
                    thread::sleep(config.poll);
                }
                let Some(db) = db.upgrade() else {
                    return;
                };
                let current = db.owner_stream_tail_bytes();
                let timed = last_root.elapsed() >= config.interval;
                if !timed && !snapshot_due(current, stored, config.written_bytes) {
                    continue;
                }
                // Native sets its position to the `replay_from` that
                // `rebuild_control_region` returns after every pass
                // (`db.rs:605-609`), which is where value-WAL replay resumes,
                // not the pass start: a lagging cell holds that baseline back
                // so the replay tail stays within `snapshot_written_bytes`. A
                // pass that stores nothing returns the stored region's
                // `replay_from` unchanged. If a lagging cell keeps
                // `replay_from` behind the tail, native repeats the pass at its
                // next 60-second cadence check (never per one-second liveness
                // poll); this loop matches that cadence.
                match db.snapshot_index() {
                    Ok(pass) => stored = pass.replay_from,
                    Err(error) => {
                        db.record_snapshot_failure(&error);
                        return;
                    }
                }
                last_root = Instant::now();
            }
        })
}

/// What one snapshot pass did.
///
/// Both facts come from the same call so a caller cannot disagree about whether
/// a region was written: the relocation/retirement pass must not adopt a scan cut
/// when the store was a no-op, and the cadence thread must not reset its byte
/// window either.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StoredSnapshot {
    /// The cut the stored region names; also correct when nothing was stored.
    pub(crate) cut: BatchVersion,
    /// A new region was written. `false` means the region and every per-stream
    /// front are byte-identical to the previous store.
    pub(crate) stored: bool,
    /// A store at an unchanged head, requested by the relocation path so its
    /// scan cut is covered. The normal cadence path never sets it.
    pub(crate) forced: bool,
    /// The flush frontier the store actually used. Equal to `cut` on the cadence
    /// path (and on a no-op, where `cut` is the previous head); a forced store at
    /// an unchanged head reports the frontier captured for it, so a consumer can
    /// assert its scan cut is covered instead of trusting the caller's bound
    /// (Amendment 24).
    pub(crate) promotion_cut: BatchVersion,
    /// Summed `replay_from` of the serving owner rows in the stored region: the
    /// native value-WAL `replay_from` position the cadence baseline uses. A
    /// serving stream with no stored row for its current generation contributes
    /// 0, because a new generation replays from its start.
    pub(crate) replay_from: u64,
    /// A `DropCells` clear included in the captured cells requires this
    /// version to be durable before the region may be stored. The pass stored
    /// nothing; the caller syncs owners through this version and retries.
    pub(crate) deferred_sync: Option<BatchVersion>,
}

/// The snapshot's frontier fell below the stored region cut during a forced
/// store. Storing at the stored cut would name a region whose dirty cells are
/// older than its cut, so the pass fails with this typed cause instead of a
/// message built at the call site. A defensive fail-closed invariant: the
/// forced pass flushes every dirty cell before the snapshot, so it is not
/// expected to fire when the promotion cut is at or above `stored`. A cadence
/// pass in the same state stores nothing and
/// counts a deferral (`snapshot_latch_deferrals`).
#[derive(Debug)]
struct CutBelowStored {
    cut: BatchVersion,
    stored: BatchVersion,
}

impl std::fmt::Display for CutBelowStored {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "snapshot cut {:?} is below the stored region cut {:?}: a reader latch is \
             pinned below the stored head",
            self.cut, self.stored
        )
    }
}

impl std::error::Error for CutBelowStored {}

/// One native snapshot pass over the hybrid index.
///
/// `older` lists every retained older generation of every owner (see
/// [`OlderStream`]); the stored region names each of them, so a generation
/// that is no longer serving keeps the replay floor retirement and trim need.
pub(crate) fn rebuild_control_region(
    table: &HybridTable,
    force_store: bool,
    promotion_cut: Option<BatchVersion>,
    older: &[OlderStream],
) -> Result<StoredSnapshot, LocalDbError> {
    // One pass at a time (see `TableInner::pass`): the stored cut and the head
    // below are read under it, so no other pass can store between this pass
    // choosing its head and storing it.
    let _single_flight = table.pass_lock().lock();
    let stored = table.stored_cut();
    // The head this pass stores at. It is `min(durable, applied, lowest held
    // latch)` raised to the stored head, so it never moves back and never
    // exceeds the durable cut. Pinning the clamp at exactly this value keeps the
    // two cuts from being compared: every cell frontier the snapshot captures is
    // at or below the pin, whatever `last_processed()` reports before or after.
    let head = table.stored_target();
    #[cfg(test)]
    table.run_pass_pause();
    // The frontier the flush actually covers: the relocation clamp on a forced
    // pass, the head otherwise.
    let flush_frontier = promotion_cut.unwrap_or(head);
    if force_store && promotion_cut.is_none() {
        return Err(LocalDbError::new(
            "forced store requires a promotion frontier",
        ));
    }
    // A frontier above the head would flush cells past the cut the region stores,
    // so the stored region would name positions its own head excludes. Above the
    // published floor it is a caller defect and is refused. At or below it, only a
    // checkpoint latch visible during the head read can hold the head back:
    // defer the forced store instead of failing the relocation pass. The
    // previous region and files remain authoritative.
    if flush_frontier > head && flush_frontier > table.current() {
        return Err(LocalDbError::new(
            "forced promotion cut above the stored target",
        ));
    }
    if flush_frontier > head {
        return Ok(StoredSnapshot {
            cut: stored,
            stored: false,
            forced: false,
            promotion_cut: flush_frontier,
            replay_from: stored_serving_replay_from(table),
            deferred_sync: None,
        });
    }
    // Pin the clamp across both passes. Without it the frontier advances while
    // the pass runs, and the region would name flushed cells above the head this
    // pass proves durable. The pin is released when it drops at the end.
    let latch = table.pin_cut(head);

    let large_table = table.large_table();
    let loader = table.loader();
    let index_wal = loader.index_wal();
    let index_writer = loader.index_writer();
    let config = table.config();

    // Files written by this pass must not enter the relocation candidate set.
    let pre_snapshot_index_position = index_writer.position();
    let layout = index_wal.layout().clone();

    // Pass 1: queue async flushes for cells stale by at least the threshold and
    // accumulate per-file live bytes; no I/O under a cell lock. `threshold` is
    // an inclusive frontier: a cell is skipped when its `last_processed` is
    // above it. The forced path therefore passes the current byte position (the
    // hybrid analogue of native's `force_rebuild_control_region` using
    // `wal_writer.position()`), which flushes every dirty cell — zero would skip
    // them all, and the re-pointed cells are dirty whatever their byte age.
    let threshold = if force_store {
        table.value_bytes()
    } else {
        stale_threshold(table.value_bytes(), config.snapshot_unload_threshold)
    };
    let alive_bytes = large_table.flush_and_accumulate(loader, &layout, threshold);
    large_table.flusher.barrier();
    #[cfg(test)]
    if let Some(error) = injected(SnapshotBoundary::AfterFlush) {
        return Err(error);
    }

    let relocate_files = RelocateFiles::from_accumulator(
        alive_bytes,
        layout,
        config.index_min_occupancy_pct,
        pre_snapshot_index_position,
    );

    // Pass 2: force-relocate low-occupancy files, wait for them, snapshot.
    let mut region = table.region().lock();
    let _timer = table
        .metrics()
        .rebuild_control_region_time_mcs
        .clone()
        .mcs_timer();
    let _snapshot_timer = table.metrics().snapshot_lock_time_mcs.clone().mcs_timer();
    let snapshot = large_table.relocate_and_snapshot(loader, &relocate_files);
    // Read the DropCells floor after the snapshot captured every cell under its
    // row lock. A clear the capture saw released that row lock after raising
    // the floor (Release), so this Acquire read cannot miss it. Never lower
    // the stored head of the previous region.
    let stored_head = head.max(table.drop_cells_floor()).max(region.stored_head());

    // Sparse GC: a file is reclaimable iff no position in the snapshot names it
    // and it sits below both safety bounds — a file written during this pass
    // (its fresh blob's updated levels live only in memory) and the highest
    // live file (the writer rewinds to `next_after(max(live))`).
    let layout = index_wal.layout();
    let pre_snapshot_file = layout.locate_file(pre_snapshot_index_position);
    let mut live_files: HashSet<WalFileId> = HashSet::new();
    let mut max_live_file: Option<WalFileId> = None;
    for position in snapshot.data.iter_valid_val_positions() {
        let file = layout.locate_file(position.offset());
        live_files.insert(file);
        max_live_file = Some(max_live_file.map_or(file, |current| current.max(file)));
    }
    let to_delete = match max_live_file {
        Some(max_live_file) => {
            let cutoff = pre_snapshot_file.min(max_live_file);
            index_wal
                .file_ids()
                .into_iter()
                .filter(|file| *file < cutoff && !live_files.contains(file))
                .collect()
        }
        // Empty snapshot: restart rewinds the writer to offset 0, so every file
        // it may traverse must stay.
        None => Vec::new(),
    };
    // The region depends on the index blobs it references. The map syncer is
    // asynchronous, so persist those files before the region can become
    // durable; the processed frontier was captured before these syncs, so every
    // write below it has finished.
    // The unlatched frontier is safe here without `wait_processed_through`:
    // tracker.rs guarantees every position below it is already applied to the
    // index, so no write below it is unfinished. `sync_files_through` records
    // that completeness in `synced_below`, so later calls skip those files;
    // this is a stronger completion bound than the latch, not a wider scan.
    let index_complete_below = layout.locate_file(index_writer.unlatched_last_processed().as_u64());
    if let Some(max_live_file) = max_live_file {
        index_wal.sync_files_through(max_live_file, index_complete_below)?;
    }
    #[cfg(test)]
    if let Some(error) = injected(SnapshotBoundary::AfterIndexSync) {
        return Err(error);
    }

    // The cut the region names is native's: the minimum `last_processed` over the
    // snapshot's non-empty cells (`snapshot.replay_from`), capped at the head.
    // A cell whose puts are below the head but newer than its last flush is
    // dirty and unflushed: it is in neither a blob nor the replay range of a
    // region headed at `head`, so a crash would lose it. Heading the region (and
    // the owner drain, and so the stored fronts) at the cell's own frontier makes
    // recovery replay it, with no extra flush: the byte-distance windows above
    // stay exactly native's, and a cell that stays dirty only holds the cut back
    // until the next stale-cell flush, as in native. The pin keeps every cell
    // frontier at or below `head`, so the cap is a guard rather than a rule.
    let cut = head.min(snapshot.replay_from);
    // The no-op decision gates only the durable proof, the drain, the store and
    // the unlink: both passes above always run, so a stalled cut still
    // force-flushes, relocates and collects garbage exactly as native does.
    //
    // `cut < stored` cannot come from `stored_target()` (monotone) or from the
    // pin above, and a reader latch below `stored` no longer lowers a CLEAN
    // cell: native `ks_snapshot` assigns the loader's `last_processed()` only
    // when it is not below the cell's own frontier (`large_table.rs`,
    // `loader_last_processed >= entry.last_processed`). What remains reachable
    // in a cadence pass is a DIRTY cell whose own frontier is below `stored`
    // (a re-pointed cell keeps its older frontier until its flush); the pass
    // then stores nothing and the table counts the deferral.
    //
    // The two modes answer it differently on purpose. A cadence pass stores
    // nothing: the previous region and its fronts stay valid and
    // byte-identical, the same safe no-op as an unmoved cut, and an error
    // would fail-stop the database over a frontier that lost no data. A forced
    // store must store something and storing at `stored` would name a region
    // whose dirty cells are older than its cut, so it keeps the check as a
    // fail-closed invariant. What backs it (checked): (i) a forced pass flushes
    // with threshold `value_bytes()` (pass 1 above) and a cell's `flushed_at`
    // never exceeds the counter (seeded at open, `table.rs` `seed_cell_bytes`),
    // so the cadence filter skips no dirty cell; (ii) a flush completion
    // stores `max(old, request cut)` (`large_table.rs` `commit_flushed_cut`,
    // `position.rs` `committed_cut`), so a flushed cell's frontier is at or
    // above the flush frontier; (iii) `mark_dirty` (`large_table.rs`) anchors
    // only an Empty cell, at `min(first batch, applied)`, so an insert into a
    // non-Empty cell during pass 1 lowers no frontier; (iv) a failed flush is a
    // fatal background-health error and the pass returns before the region
    // store, never a silent skip. The remaining clause, flush frontier at or
    // above `stored`, is not a theorem: the flush frontier is the loader's
    // `last_processed()` at capture, below `stored` only while a latch below
    // `stored` is held. The latch analysis closes it: the checkpoint and
    // snapshot pins are never below `stored`, the NONE window defers through
    // `q > promotion_cut`, and relocation latches are dropped before
    // `snapshot_for_relocation`. The error is defensive and not expected to
    // fire when the promotion cut is at or above `stored`.
    if cut < stored && force_store {
        return Err(LocalDbError::component(CutBelowStored { cut, stored }));
    }
    if !force_store && cut <= stored {
        if cut < stored {
            // A dirty cell whose own frontier is below the stored head lowered
            // the cut (a reader latch no longer lowers a clean cell: pinned by
            // `a_latch_below_the_stored_cut_does_not_lower_a_clean_cell`; the
            // dirty case by
            // `two_deferrals_under_a_dirty_cell_below_stored_are_counted`,
            // both in `snapshot_tests`).
            // The pass stores nothing, so the no-op is safe, but it must not
            // be silent: such a cell holds every later snapshot back the same
            // way until it is flushed. The table counts each deferral
            // (`snapshot_latch_deferrals`) so that shows up in its metrics.
            table.record_snapshot_latch_deferral();
        }
        // Nothing the region could add: keep the previous region and its
        // per-stream fronts byte-identical. Its serving rows still name the
        // current cadence baseline for the streams that are serving now.
        let serving = table.stream_fronts();
        return Ok(StoredSnapshot {
            cut: stored,
            stored: false,
            forced: false,
            promotion_cut: stored,
            replay_from: matched_serving_replay_from(region.stream_fronts(), &serving),
            deferred_sync: None,
        });
    }
    // A DropCells clear included in the captured cells must be durable on the
    // owners before the region can store it. Defer without storing or unlinking
    // so the caller can sync through `stored_head` and retry outside every
    // snapshot lock.
    if stored_head > table.durable_cut() {
        return Ok(StoredSnapshot {
            cut: stored,
            stored: false,
            forced: false,
            promotion_cut: if force_store { flush_frontier } else { stored },
            replay_from: matched_serving_replay_from(
                region.stream_fronts(),
                &table.stream_fronts(),
            ),
            deferred_sync: Some(stored_head),
        });
    }
    // A forced pass whose cut did move is an ordinary store: the re-pointed
    // cells were flushed anyway, and the new cut is what the region must name.
    let forced_same_cut = force_store && cut == stored;
    // What the caller sees as the promotion frontier: the cut on the ordinary
    // path, the relocation clamp on a same-cut forced store.
    let stored_promotion = if forced_same_cut { flush_frontier } else { cut };
    // Native fsyncs the value WAL here; the persisted durable cut is the proof.
    // The blobs this pass wrote were flushed at `flush_frontier` (the head on
    // the ordinary path, the relocation clamp on the forced one), which can be
    // above `cut`, so that is the frontier proved, not the cut. A frontier above
    // the durable cut is a Version B defect and must fail closed, before the
    // store, so no region ever names an unproven position.
    loader.ensure_durable_target(flush_frontier.max(stored_head))?;
    #[cfg(test)]
    if let Some(error) = injected(SnapshotBoundary::AfterDurableTarget) {
        return Err(error);
    }
    // Freeze each owner worker's allocation view at the cut and acknowledge, so
    // the fronts stored below cover every allocated extent from the cut on,
    // including one whose batch has not been published yet. A front above a live
    // extent would leave that extent out of recovery.
    table.drain_owner_streams(cut)?;
    #[cfg(test)]
    if let Some(error) = injected(SnapshotBoundary::AfterDrain) {
        return Err(error);
    }

    // Store before unlinking: a crash between the two leaves extra files, which
    // the next pass tolerates, never a region naming a deleted file. The region
    // cut is monotone (`cut >= stored` above), which is what the head assertion
    // of the next store compares against; a forced store keeps the cut exactly
    // as it was and only re-covers it with the new per-cell bases.
    // The rows: the serving generation's allocation fronts, plus one row per
    // retained older generation taken from `older` (the manifest's retained
    // set), never from the previous region, so a trimmed generation drops out
    // at the next store. The cut is this store's own, computed above and
    // already drained to, so the rows and the cut are one claim.
    let serving = table.stream_fronts();
    let replay_from = serving_replay_from(&serving);
    let streams = region_rows(table, &region, cut, serving, older);
    // Record the live byte counter with the exclusive published floor. Read
    // the floor first, then the counter: every batch below the floor was
    // published before the floor read and is therefore in the counter, so
    // replaying only batches at or above the floor can never undercount. If
    // the thread is descheduled between the loads, batches published in that
    // window are in the counter and at or above the floor, so replay counts
    // them again; that only makes one index save come earlier. It never
    // undercounts or loses a byte, and the counter is pacing only.
    let published_floor = table.current();
    let byte_counter = table.value_bytes();
    let next_region = HybridControlRegion::new(
        snapshot.data,
        cut,
        table.shape(),
        streams,
        table.cell_bytes(),
        table.locations().stored(),
        byte_counter,
        published_floor,
        stored_head,
    );
    // Fail closed: a region over the stream or cell bound is never written
    // (and never truncated), so the previous region stays authoritative.
    next_region.validate_bounds(MAX_REGION_STREAMS, max_region_cells(table.shape()))?;
    region.store(next_region)?;
    index_writer.delete_files(to_delete)?;
    drop(latch);
    Ok(StoredSnapshot {
        cut,
        stored: true,
        forced: forced_same_cut,
        promotion_cut: stored_promotion,
        replay_from,
        deferred_sync: None,
    })
}

/// Sum of `replay_from` over the serving rows of a store.
fn serving_replay_from(serving: &[StreamFront]) -> u64 {
    serving
        .iter()
        .fold(0u64, |sum, row| sum.saturating_add(row.replay_from))
}

/// Sum of `replay_from` for the current serving streams in the stored region.
/// Rows of an older generation do not match the current serving identities and
/// contribute 0: a new generation's replay starts at its own start.
fn matched_serving_replay_from(stored: &[StreamFront], serving: &[StreamFront]) -> u64 {
    serving.iter().fold(0u64, |sum, front| {
        let replay_from = stored
            .iter()
            .find(|row| row.partition == front.partition && row.generation == front.generation)
            .map_or(0, |row| row.replay_from);
        sum.saturating_add(replay_from)
    })
}

/// The stored region's serving `replay_from` sum for a pass that did not
/// store, shared with the relocation early return.
pub(crate) fn stored_serving_replay_from(table: &HybridTable) -> u64 {
    let serving = table.stream_fronts();
    let stored = table.region().lock();
    matched_serving_replay_from(stored.stream_fronts(), &serving)
}

/// The replay table a store at `cut` writes: the serving rows, then one row per
/// older stream (`older_replay_from`). An older stream whose end the
/// coordinator does not know is carried, counted, and never dropped.
fn region_rows(
    table: &HybridTable,
    stored: &super::region::HybridRegionStore,
    cut: BatchVersion,
    serving: Vec<StreamFront>,
    older: &[OlderStream],
) -> Vec<StreamFront> {
    let mut rows = serving;
    let previous: BTreeMap<(u32, u64), u64> = stored
        .stream_fronts()
        .iter()
        .map(|front| ((front.partition, front.generation), front.replay_from))
        .collect();
    for stream in older {
        let carried = previous
            .get(&(stream.partition, stream.generation))
            .copied()
            .unwrap_or(0);
        let (replay_from, end_unknown) = older_replay_from(carried, cut, stream);
        if end_unknown {
            table.record_older_row_without_end();
        }
        rows.push(StreamFront {
            partition: stream.partition,
            generation: stream.generation,
            replay_from,
        });
    }
    rows
}

/// A durable step of the pass. A pass that fails at one has performed every
/// side effect up to it and none after, exactly what a process crash at that
/// boundary leaves on disk.
#[cfg(test)]
#[allow(
    clippy::enum_variant_names,
    reason = "each variant names the durable step the pass has just completed"
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SnapshotBoundary {
    /// Pass-1 flushes completed; nothing stored.
    AfterFlush,
    /// The region head is at or below the durable cut; nothing stored.
    AfterDurableTarget,
    /// Owner allocation views drained to the head; nothing stored.
    AfterDrain,
    /// Index WAL files synced; no region stored.
    AfterIndexSync,
}

#[cfg(test)]
thread_local! {
    static SNAPSHOT_FAULT: std::cell::Cell<Option<SnapshotBoundary>> =
        const { std::cell::Cell::new(None) };
}

/// Test hook: fail the next pass at `boundary` on this thread.
#[cfg(test)]
pub(crate) fn inject_snapshot_fault(boundary: SnapshotBoundary) {
    SNAPSHOT_FAULT.with(|slot| slot.set(Some(boundary)));
}

#[cfg(test)]
fn injected(boundary: SnapshotBoundary) -> Option<LocalDbError> {
    if SNAPSHOT_FAULT.with(std::cell::Cell::get) == Some(boundary) {
        SNAPSHOT_FAULT.with(|slot| slot.set(None));
        Some(LocalDbError::new(format!(
            "injected snapshot crash at {boundary:?}"
        )))
    } else {
        None
    }
}
