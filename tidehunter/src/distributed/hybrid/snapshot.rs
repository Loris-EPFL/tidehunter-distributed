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
//! * the **value WAL fsync** becomes the durability gate: the store waits until
//!   every version allocated before it is synced on its owner, so every
//!   position the region and its blobs name is owner-synced.
//!
//! Ordering that must not be rearranged:
//!
//! 1. the pass pins no cut, as native: flushes requested while it runs read the
//!    live frontier, so the dirty overlay keeps native's bound. A captured cell
//!    frontier and its blob may therefore lie above the head; the store is
//!    gated on the highest of them, and records it as `stored_head`;
//! 2. both passes run unconditionally, so a stalled cut still force-flushes
//!    stale cells, relocates and collects garbage exactly as native does;
//! 3. the cut the region names is native's `replay_from` — the minimum
//!    `last_processed` over the snapshot's non-empty cells, capped at the head —
//!    not the head itself: a dirty cell that was not flushed is replayed from
//!    its own frontier instead of being lost. The owners are synced and their
//!    views drained at it **after** the snapshot, because the per-cell
//!    frontiers the snapshot captured are what the region will name;
//! 4. only the region store and the unlink are conditional on the cut having
//!    advanced. Without a new region on disk, deleting a file the previous
//!    region names would break recovery.
//!
//! Everything after the pass-1 barrier is cold: it runs once per
//! `snapshot_written_bytes` or hour, never on a put or a get.

use super::pacing::{PaceSignals, SavePace, WriterLoad};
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
use crate::wal::position::{IndexCut, WalFileId};
use std::collections::{BTreeMap, HashSet};
use std::sync::Weak;
use std::sync::atomic::{AtomicU64, Ordering};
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

/// Whether one cadence check runs a snapshot pass.
///
/// Native `relocation/mod.rs:78-93` and `db.rs:801-824`: while a WAL-based
/// relocation run is active, the byte trigger is off because the run's own
/// copies advance the WAL position and would otherwise store a region every
/// `snapshot_written_bytes`; only the timed hourly root runs meanwhile. The
/// flag only selects the cadence.
pub(crate) fn snapshot_pass_due(
    timed: bool,
    relocating: bool,
    current: u64,
    stored: u64,
    snapshot_written_bytes: u64,
) -> bool {
    timed || (!relocating && snapshot_due(current, stored, snapshot_written_bytes))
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
    // Only paced cleanup saves read the writer signal.
    let mut load = db
        .upgrade()
        .filter(|db| db.paces_cleanup_save())
        .map(|_| WriterLoad::default());
    thread::Builder::new()
        .name("hybrid-snapshot".to_owned())
        .spawn(move || {
            // Files an earlier run left below its adopted starts.
            if let Some(db) = db.upgrade() {
                db.retire_left_files();
            }
            let mut last_root = Instant::now();
            loop {
                for _ in 0..config.polls_per_check {
                    if db.strong_count() == 0 {
                        return;
                    }
                    thread::sleep(config.poll);
                    if let Some(load) = &mut load
                        && let Some(db) = db.upgrade()
                    {
                        db.sample_writer_load(load);
                    }
                }
                let Some(db) = db.upgrade() else {
                    return;
                };
                // Native's gc takes what a run left on a later call. An idle
                // database stores no region, so every check retries it.
                db.retire_left_files();
                let current = db.owner_stream_tail_bytes();
                let timed = last_root.elapsed() >= config.interval;
                // Native keeps the timed root on under relocation and turns
                // off the byte trigger while the pass's own copies advance the
                // tails (`relocation/mod.rs:78-93`, `db.rs:801-824`).
                if !snapshot_pass_due(
                    timed,
                    db.relocation_running(),
                    current,
                    stored,
                    config.written_bytes,
                ) {
                    continue;
                }
                // Native sets its position to the `replay_from` that
                // `rebuild_control_region` returns after every pass
                // (`db.rs:819-824`), which is where value-WAL replay resumes,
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
}

/// One native snapshot pass over the hybrid index.
///
/// `older` lists every retained older generation of every owner (see
/// [`OlderStream`]); the stored region names each of them, so a generation
/// that is no longer serving keeps the replay floor retirement and trim need.
/// `durable_ends` holds, per owner partition, the proven durable byte end of
/// its serving stream; the pass reads it when it takes the fronts.
///
/// `durable` is the store's durability gate, native's value WAL sync before the
/// region. A pass that will store calls it after pass 2 captured every cell,
/// with the exclusive version the region names through (its head, the drop
/// floor, the captured cell frontiers and the relocation copies), which is
/// fixed by then: writes that arrive later do not move it. `Ok(true)` once the
/// owners synced it, `Ok(false)` when the pass must store nothing. No region
/// lock is held while it runs.
pub(crate) fn rebuild_control_region(
    table: &HybridTable,
    force_store: bool,
    promotion_cut: Option<BatchVersion>,
    older: &[OlderStream],
    durable_ends: &[(u32, &AtomicU64)],
    durable: impl FnOnce(BatchVersion) -> Result<bool, LocalDbError>,
) -> Result<StoredSnapshot, LocalDbError> {
    // A forced store without a relocation scan covers its whole frontier.
    let scan_cut = promotion_cut.unwrap_or(<BatchVersion as IndexCut>::NONE);
    rebuild(
        table,
        force_store.then_some(scan_cut),
        None,
        promotion_cut,
        older,
        durable_ends,
        durable,
    )
}

/// The forced store that covers a relocation stripe: [`rebuild_control_region`]
/// with the pass's scan cut, which may be below the flush frontier. With
/// `pace`, its flush pass is spread over time (`super::pacing`).
pub(crate) fn rebuild_control_region_for_scan(
    table: &HybridTable,
    scan_cut: BatchVersion,
    pace: Option<&PaceSignals<'_>>,
    promotion_cut: BatchVersion,
    older: &[OlderStream],
    durable_ends: &[(u32, &AtomicU64)],
    durable: impl FnOnce(BatchVersion) -> Result<bool, LocalDbError>,
) -> Result<StoredSnapshot, LocalDbError> {
    rebuild(
        table,
        Some(scan_cut),
        pace,
        Some(promotion_cut),
        older,
        durable_ends,
        durable,
    )
}

/// `forced` holds the scan cut of a forced store.
fn rebuild(
    table: &HybridTable,
    forced: Option<BatchVersion>,
    pace: Option<&PaceSignals<'_>>,
    promotion_cut: Option<BatchVersion>,
    older: &[OlderStream],
    durable_ends: &[(u32, &AtomicU64)],
    durable: impl FnOnce(BatchVersion) -> Result<bool, LocalDbError>,
) -> Result<StoredSnapshot, LocalDbError> {
    let force_store = forced.is_some();
    // One pass at a time (see `TableInner::pass`): the stored cut and the head
    // below are read under it, so no other pass can store between this pass
    // choosing its head and storing it.
    let _single_flight = table.pass_lock().lock();
    let stored = table.stored_cut();
    // The head this pass stores at. It is `min(applied, lowest held latch)`
    // raised to the stored head, so it never moves back.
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
        });
    }
    let large_table = table.large_table();
    let loader = table.loader();
    let index_wal = loader.index_wal();
    let index_writer = loader.index_writer();
    let config = table.config();

    // Files written by this pass must not enter the relocation candidate set.
    let pre_snapshot_index_position = index_writer.position();
    // Relocation writes blobs on its own thread during its copy. One in flight
    // may have written below that position a blob its cell does not name yet,
    // which the index GC below must see (native `db.rs:2655`).
    large_table.wait_for_relocation_flushes();
    let layout = index_wal.layout().clone();

    // Pass 1: queue async flushes for cells stale by at least the threshold and
    // accumulate per-file live bytes; no I/O under a cell lock. `threshold` is
    // an inclusive frontier: a cell is skipped when its `flushed_at` is above
    // it. A forced store takes the same threshold, as native ends a relocation
    // stripe, and flushes whatever its age every cell behind the scan cut or
    // with an unwritten re-point.
    let threshold = stale_threshold(table.value_bytes(), config.snapshot_unload_threshold);
    let alive_bytes = match (forced, pace) {
        (Some(scan_cut), Some(signals)) => {
            // No row or region lock is held while it pauses; a cancelled pass
            // stores nothing and leaves no flush pending.
            let mut pace = SavePace::new(table, signals);
            large_table.flush_for_relocation_in_chunks(
                loader,
                &layout,
                threshold,
                scan_cut,
                pace.chunk_cells(),
                |cells_left, chunk_time| pace.pause(cells_left, chunk_time),
            )?
        }
        (Some(scan_cut), None) => {
            large_table.flush_and_accumulate_for_relocation(loader, &layout, threshold, scan_cut)
        }
        (None, _) => large_table.flush_and_accumulate(loader, &layout, threshold),
    };
    large_table.flusher.barrier();
    #[cfg(test)]
    if let Some(error) = injected(SnapshotBoundary::AfterFlush) {
        return Err(error);
    }
    // A re-point is in no WAL: a forced store covers it only once a flush wrote
    // it. Read after pass 1 and before pass 2 captures the levels, which only
    // move forward.
    let unwritten_repoint = force_store && large_table.has_unflushed_repoint();

    let relocate_files = RelocateFiles::from_accumulator(
        alive_bytes,
        layout,
        config.index_min_occupancy_pct,
        pre_snapshot_index_position,
    );

    // Pass 2: force-relocate low-occupancy files, wait for them, snapshot.
    let region = table.region().lock();
    let _timer = table
        .metrics()
        .rebuild_control_region_time_mcs
        .clone()
        .mcs_timer();
    let snapshot_timer = table.metrics().snapshot_lock_time_mcs.clone().mcs_timer();
    let snapshot = large_table.relocate_and_snapshot(loader, &relocate_files);
    // Read the DropCells floor after the snapshot captured every cell under its
    // row lock. A clear the capture saw released that row lock after raising
    // the floor (Release), so this Acquire read cannot miss it. Never lower
    // the stored head of the previous region.
    let stored_head = head.max(table.drop_cells_floor()).max(region.stored_head());
    // The blob floor: the highest version a blob the region names can hold. A
    // flush writes only entries below the frontier it commits with its blob
    // root, under one row lock, so the captured frontiers bound every captured
    // blob; a head chosen before the passes does not (a flush may run past it).
    // A relocation re-point puts copies above its cell's frontier, so their
    // floor is read too, after the capture: a re-point the capture saw raised it
    // before. A published frontier never covers a frame still in flight.
    //
    // A blob can also hold an older row than the latest write below its cut:
    // a version it would have held was dropped as superseded
    // (`IndexTable::insert_settled`) by a write at or above that cut. That
    // write is below the applied cut, read after the capture, so a power cut
    // cannot leave the older row without the write that replaced it.
    let named_through = snapshot
        .data
        .iter_cells()
        .map(|cell| cell.last_processed)
        .fold(
            stored_head
                .max(table.relocation_floor())
                .max(table.cuts().applied()),
            Ord::max,
        );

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
    // until the next stale-cell flush, as in native. A cell flushed while the
    // pass ran has a frontier above `head`; the cap keeps the cut at the head.
    let cut = head.min(snapshot.replay_from);
    // The no-op decision gates only the durable proof, the drain, the store and
    // the unlink: both passes above always run, so a stalled cut still
    // force-flushes, relocates and collects garbage exactly as native does.
    //
    // A forced store covers a relocation: every re-point must be in a blob,
    // and its cut must not move back. A checkpoint pin that latched NONE during
    // the pass can keep a re-point out of its flush. No region is stored then,
    // the previous one stays authoritative, and the next trigger retries. A
    // cell written during the pass only holds the cut back; the pass that
    // retires on this store checks that its scan cut is covered.
    if force_store && (unwritten_repoint || cut < stored) {
        return Ok(StoredSnapshot {
            cut: stored,
            stored: false,
            forced: false,
            promotion_cut: cut,
            replay_from: matched_serving_replay_from(
                region.stream_fronts(),
                &table.stream_fronts(),
            ),
        });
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
        });
    }
    // A forced pass whose cut did move is an ordinary store: the re-pointed
    // cells were flushed anyway, and the new cut is what the region must name.
    let forced_same_cut = force_store && cut == stored;
    // What the caller sees as the promotion frontier: the cut on the ordinary
    // path, the relocation clamp on a same-cut forced store.
    let stored_promotion = if forced_same_cut { flush_frontier } else { cut };
    // Native syncs the value WAL here. The blobs hold entries below their cells'
    // captured frontiers, which may pass the head, and re-points to relocation
    // copies; `named_through` covers both. Only
    // this pass holder drains the streams or writes the region, and the
    // captured data does not change, so the region lock is free while the
    // owners sync.
    drop(snapshot_timer);
    drop(region);
    if !durable(named_through)? {
        let region = table.region().lock();
        return Ok(StoredSnapshot {
            cut: stored,
            stored: false,
            forced: false,
            promotion_cut: if force_store { flush_frontier } else { stored },
            replay_from: matched_serving_replay_from(
                region.stream_fronts(),
                &table.stream_fronts(),
            ),
        });
    }
    let mut region = table.region().lock();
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
    let serving = bounded_fronts(table.stream_fronts(), durable_ends);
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
        snapshot.flushed_at,
        table.locations().stored(),
        byte_counter,
        published_floor,
        // Through every captured frontier, not only the head: the blobs this
        // region names may hold writes up to it, and the open refuses a
        // recovered end below it.
        named_through,
    );
    // Fail closed: a region over the stream or cell bound is never written
    // (and never truncated), so the previous region stays authoritative.
    next_region.validate_bounds(MAX_REGION_STREAMS, max_region_cells(table.shape()))?;
    region.store(next_region)?;
    index_writer.delete_files(to_delete)?;
    Ok(StoredSnapshot {
        cut,
        stored: true,
        forced: forced_same_cut,
        promotion_cut: stored_promotion,
        replay_from,
    })
}

/// The serving fronts a store may name. Native syncs the value WAL before it
/// stores the region, so no stored position names a byte a power loss can
/// take. A stream front can name an appended but unsynced batch, so replay
/// starts no later than the owner's proven durable end, which the row records
/// as `synced_end`. Replay then reads more, never less.
fn bounded_fronts(
    mut fronts: Vec<StreamFront>,
    durable_ends: &[(u32, &AtomicU64)],
) -> Vec<StreamFront> {
    for front in &mut fronts {
        if let Some((_, end)) = durable_ends
            .iter()
            .find(|(partition, _)| *partition == front.partition)
        {
            // Acquire pairs with the poller's Release store.
            front.synced_end = end.load(Ordering::Acquire);
            front.replay_from = front.replay_from.min(front.synced_end);
        }
    }
    fronts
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
/// coordinator does not know is carried, counted, and never dropped. An older
/// row's `synced_end` is the stream's durable end, never below the stored one.
fn region_rows(
    table: &HybridTable,
    stored: &super::region::HybridRegionStore,
    cut: BatchVersion,
    serving: Vec<StreamFront>,
    older: &[OlderStream],
) -> Vec<StreamFront> {
    let mut rows = serving;
    let previous: BTreeMap<(u32, u64), StreamFront> = stored
        .stream_fronts()
        .iter()
        .map(|front| ((front.partition, front.generation), *front))
        .collect();
    for stream in older {
        let (carried, synced) = previous
            .get(&(stream.partition, stream.generation))
            .map_or((0, 0), |front| (front.replay_from, front.synced_end));
        let (replay_from, end_unknown) = older_replay_from(carried, cut, stream);
        if end_unknown {
            table.record_older_row_without_end();
        }
        rows.push(StreamFront {
            partition: stream.partition,
            generation: stream.generation,
            replay_from,
            synced_end: stream.durable_end.map_or(synced, |end| end.max(synced)),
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
    /// The owners synced every version the store names; nothing stored.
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
