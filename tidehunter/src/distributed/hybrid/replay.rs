//! Recovery replay of the remote value WAL into the hybrid index.
//!
//! Native replay (`crate::wal_replay`) walks one local WAL and hands whole
//! frames to the index in offset order. Independent owner WALs have no shared
//! byte order, so this module supplies the other half of that driver: an
//! [`OwnerPages`] reader per owner stream, a k-way merge of the streams in
//! [`BatchVersion`] order, and the recovery prefix filter
//! (`RecoveryPlan::keep`) that decides which merged batches the index may see.
//!
//! Three rules carry over from native unchanged:
//!
//! * **Whole batches.** A batch is yielded as `BatchStart(count)` followed by
//!   its members, all with the batch's version. The index never sees a partial
//!   batch: an owner page holds only fully validated batches, and this source
//!   yields a batch's frames only once the whole batch is in hand.
//! * **Start at the region cut.** Replay begins at the replay-from position the
//!   control region recorded. Each stream has a stored byte
//!   front; replay starts at the group boundary at or below it, which is
//!   what native replay reads from its frame-aligned snapshot replay-from (a
//!   group frame holds one or more batches, so a stored front, a member offset
//!   or a batch end, can lie inside one). A front off the frame grid falls back to the fragment floor. Batches
//!   below the region's version cut are read but never yielded. Such a batch is already in the stored
//!   blobs, and applying it again is not harmless: a replayed entry sits in the
//!   cell overlay, and a read finds the overlay before the blob, so an old entry
//!   from one stream would hide a newer entry of the same key that the blob
//!   holds from another stream. The merge therefore never yields a batch below
//!   the cut (`ReplayOutcome::below_cut_skipped`), as native replay yields no
//!   frame below `replay_from`.
//! * **The recovery filter rejects per epoch and globally, but the merge keeps
//!   draining.** Recovery keeps one global version-order prefix: it stops at
//!   the first missing batch of an epoch and rejects every later batch of that
//!   epoch; when a retained epoch ends below its recorded end, everything newer
//!   is rejected. Version order sort rejected batches before surviving newer
//!   ones, so the merge continues to drain every rejected batch instead of
//!   stopping the scan.

use super::region::StreamFront;
use super::table::HybridTable;
use crate::distributed::storage::{LocalDbError, aligned_replay_start};
use crate::distributed::tcp::{Client, RecoveryControl, RecoveryPage};
use crate::distributed::types::BatchVersion;
use producer::PrefetchedPages;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod merge;
mod producer;
mod report;
pub(crate) use merge::HybridReplaySource;
pub(crate) use report::{ReplayOutcome, ReplayReport, ReplaySourceError};

/// Everything replay needs from the coordinator's owner connections.
///
/// `partitions[i]` is the partition served by `clients[i]`; `page_limit` bounds
/// the batches one owner page may carry (the page's bytes are bounded by the
/// owner); `authority_epoch` is the fencing generation this open replays
/// under.
pub(crate) struct ReplayTransport<'a> {
    pub(crate) clients: &'a mut [Client],
    pub(crate) partitions: &'a [u32],
    pub(crate) page_limit: usize,
    pub(crate) authority_epoch: u64,
    pub(crate) fragment_bytes: u64,
    /// One shared deadline/inactivity window for all replay producers.
    pub(crate) recovery_timeout: Duration,
}

/// One owner's replayable WAL suffix.
pub(crate) trait OwnerPages {
    /// Whole validated batches from `from`, in stream order. `require_end` is
    /// the offset the owner's sealed WAL must still cover.
    fn read_page(
        &mut self,
        partition: u32,
        generation: u64,
        from: u64,
        limit: usize,
        require_end: u64,
    ) -> Result<RecoveryPage, ReplaySourceError>;
}

/// One retained owner stream of a replay plan.
#[derive(Clone, Copy, Debug)]
struct StreamStart {
    pub(crate) partition: u32,
    pub(crate) generation: u64,
    pub(crate) from: u64,
}

/// Replay starts at the stored front.
///
/// The owner starts the first page at the largest group boundary at or below
/// the front: a group frame holds one or more batches, so a stored front (a
/// member offset or a batch end) can lie inside one. A front that is not on the
/// 8-byte frame grid cannot be a member start, so it falls back to the
/// conservative fragment floor.
/// Flooring every front to a fragment, as replay did before, re-read up to one
/// fragment per stream of history the stored blobs already hold.
pub(crate) fn replay_start(front: u64, fragment_bytes: u64) -> u64 {
    if front.is_multiple_of(8) {
        front
    } else {
        aligned_replay_start(front, fragment_bytes)
    }
}

/// The streams the loaded region replays, in merge order.
///
/// Merge order is `(generation, partition)`: every batch of one generation
/// sorts below every batch of the next, so replay reads one generation at a
/// time.
///
/// A stored front outside `live_streams` belongs to a trim-pending or
/// already-absent generation: dead by construction, so it is skipped and
/// counted. A live generation with no stored front is refused, because
/// replaying without it would silently drop that stream's suffix. A stream named
/// twice is refused: each entry is one reader thread.
fn stream_starts(
    fronts: &[StreamFront],
    live_streams: &[(u32, u64)],
    fragment_bytes: u64,
) -> Result<(Vec<StreamStart>, u64), ReplaySourceError> {
    // Sets: both lists hold one entry per retained stream, up to the bound.
    let mut stored = HashSet::with_capacity(fronts.len());
    for front in fronts {
        if !stored.insert((front.partition, front.generation)) {
            return Err(ReplaySourceError::DuplicateFront {
                partition: front.partition,
                generation: front.generation,
            });
        }
    }
    for &(partition, generation) in live_streams {
        if !stored.contains(&(partition, generation)) {
            return Err(ReplaySourceError::MissingFront {
                partition,
                generation,
            });
        }
    }
    let live: HashSet<(u32, u64)> = live_streams.iter().copied().collect();
    let mut skipped_dead = 0;
    let mut starts = Vec::with_capacity(fronts.len());
    for front in fronts {
        if !live.contains(&(front.partition, front.generation)) {
            skipped_dead += 1;
            continue;
        }
        starts.push(StreamStart {
            partition: front.partition,
            generation: front.generation,
            from: replay_start(front.replay_from, fragment_bytes),
        });
    }
    starts.sort_unstable_by_key(|stream| (stream.generation, stream.partition));
    Ok((starts, skipped_dead))
}

/// Replays every retained owner stream into `table` from the cut of the control
/// region the table opened with. Batches below that cut are read but not
/// applied (`ReplayOutcome::below_cut_skipped`); every batch at or above it is
/// applied in version order.
///
/// `keep` is the recovery filter (`RecoveryPlan::keep` in the
/// coordinator). It is per batch because a truncation is recorded per fencing
/// generation: an older generation's unacknowledged tail is still in the
/// retained owner WALs and must be dropped while the newer epoch replays.
///
/// `live_streams` is the manifest's retained authority as
/// `(partition, generation)`: a stored front outside it is dead by construction
/// and skipped, while a live generation with no stored front fails closed.
pub(crate) fn replay_into(
    table: &HybridTable,
    transport: &mut ReplayTransport<'_>,
    keep: impl FnMut(BatchVersion) -> bool,
    fronts: &[StreamFront],
    live_streams: &[(u32, u64)],
) -> Result<ReplayReport, LocalDbError> {
    let page_limit = transport.page_limit;
    let fragment_bytes = transport.fragment_bytes;
    let authority_epoch = transport.authority_epoch;
    let partitions = transport.partitions;
    let recovery_timeout = transport.recovery_timeout;
    let clients = &mut *transport.clients;
    // The merge and the producers must agree on the plan: the producer sends
    // the cursor it read, and the merge compares it with the cursor it asks
    // for, so a divergent start would fail closed instead of skipping bytes.
    let (starts, _) =
        stream_starts(fronts, live_streams, fragment_bytes).map_err(LocalDbError::component)?;
    let locks: Vec<Mutex<&mut Client>> = clients.iter_mut().map(Mutex::new).collect();
    let control = Arc::new(RecoveryControl::new(recovery_timeout));
    std::thread::scope(|scope| {
        let pages = PrefetchedPages {
            scope,
            locks: &locks,
            partitions,
            pages: starts.iter().map(|_| None).collect(),
            starts,
            started: 0,
            page_limit,
            authority_epoch,
            control: Arc::clone(&control),
        };
        replay_pages(
            table,
            pages,
            keep,
            fronts,
            live_streams,
            page_limit,
            fragment_bytes,
        )
    })
}

/// [`replay_into`] over any owner page reader, so a test can script the owners.
/// The replay starts at `table.opened_cut()`, the cut of the region loaded at
/// open, and never at a later store.
fn replay_pages<P: OwnerPages>(
    table: &HybridTable,
    pages: P,
    keep: impl FnMut(BatchVersion) -> bool,
    fronts: &[StreamFront],
    live_streams: &[(u32, u64)],
    page_limit: usize,
    fragment_bytes: u64,
) -> Result<ReplayReport, LocalDbError> {
    let source = HybridReplaySource::new(
        pages,
        keep,
        fronts,
        live_streams,
        table.opened_cut(),
        table.opened_published_floor(),
        page_limit,
        fragment_bytes,
        table.locations(),
    )
    .map_err(LocalDbError::component)?;
    // A spill flushes cells itself, so no job that requests a flush may run.
    debug_assert!(
        !table.flat_promotion_started(),
        "flat promotion started before replay finished"
    );
    let replay_started = std::time::Instant::now();
    let mut spill_stats = crate::wal_replay::ReplaySpillStats::default();
    let outcome = crate::wal_replay::replay_wal::<_, _, _, true>(
        table.large_table(),
        table.shape(),
        source,
        table.metrics(),
        table.loader(),
        &mut spill_stats,
        Some(usize::MAX),
    )
    .map_err(LocalDbError::component)?;
    let tail_replay_ns = u64::try_from(replay_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    // `merged`, `discarded`, `skipped_dead` and `tail_bytes` are read here to
    // build the report, and the caller folds every field into `RecoveryStats`;
    // nothing is printed, because stdout is not an operator channel.
    Ok(ReplayReport {
        tail_batches: outcome
            .merged
            .saturating_sub(outcome.discarded)
            .saturating_sub(outcome.relocated_skipped)
            .saturating_sub(outcome.below_cut_skipped),
        tail_bytes: outcome.tail_bytes,
        tail_value_bytes: outcome.tail_value_bytes,
        tail_replay_ns,
        discarded: outcome.discarded,
        skipped_dead: outcome.skipped_dead,
        relocated_skipped: outcome.relocated_skipped,
        below_cut_skipped: outcome.below_cut_skipped,
        tail_entries: spill_stats.entries_replayed,
        replay_buffer_budget: spill_stats.replay_buffer_budget,
        spills: spill_stats.spills,
        spill_total_ns: spill_stats.spill_total_ns,
        spill_max_ns: spill_stats.spill_max_ns,
    })
}

#[cfg(test)]
mod tests;
