//! Coordinator pass: retire dead owner WAL files of every retained stream,
//! keyed to the native value watermark (CAPACITY-R0-R1.md §4 on the native
//! index). No Exact root and no reference walk decide a victim.
//!
//! One pass, under the cold `WriteCore::retirement` gate (the caller holds
//! it; foreground writes, reads and snapshots never take it):
//! 1. Freeze, per retained stream `(partition, fencing generation)`, the
//!    native two-term watermark `min(adopted relocation callback start,
//!    durable control-region replay_from)`. Bytes below `replay_from` are
//!    represented by the stored index, so recovery never replays them; bytes
//!    below the callback start hold no live value, because every survivor of
//!    an unfiltered keyspace was copied to the serving generation and
//!    re-pointed before the start moved past it, and a filtered keyspace
//!    dropped the entries below the start.
//! 2. Serving stream: page the owner inventory over a dedicated authenticated
//!    session, never the owner worker's control lane. A victim needs an exact
//!    durable seal of the observed inode, its file end at or below the
//!    watermark and every batch below the persisted Version B cut. The owner
//!    rechecks every bound it can compare, drains and disables the exact
//!    namespace, and answers `Busy` without a durable decision when a pin, an
//!    unprepared successor or the pending bound stands in the way. A refused
//!    request of more than one file is sent again file by file.
//! 3. Older retained generations: page the owner's retirement list and push
//!    the same watermark as a bare proof (`retire_files_if_idle`); the owner
//!    runs its sealed-stream path. Readiness to trim a generation is a
//!    separate check (see `fencing_generations`).
//!
//! A held checkpoint does not keep owner WAL files, exactly as native
//! `Db::checkpoint` does not (its docs: "does not itself hold WAL files from
//! being reclaimed, so it is intended for short-lived reads"). The watermark
//! is the two stored terms alone. A read through a checkpoint whose frame a
//! pass reclaimed answers as native answers for an unreachable position:
//! absent (`hybrid::read`, below the stream's retired start).
//!
//! Nothing here is fatal for the authority: a failed or refused request made
//! no coordinator state change, and a later retirement re-pages the owner.
//! Later retirements are the next stripe, the next pass, the snapshot thread's
//! check (also on an idle database), its start at open, and close.

use super::file_inventory::{FileInventoryReply, MAX_FILE_INVENTORY_PAGE, WalFileObservation};
use super::owner_sessions::{OwnerSessions, owner_error};
use super::write_core::core::WriteCore;
use super::{Client, LocalDbError};
use crate::distributed::storage::{RetireProof, RetirementWitness, WalInode};
use crate::distributed::tcp::checkpoint::RetirementResult;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

/// Owner inventory pages per pass and owner; a stream has far fewer files.
const MAX_PAGES_PER_STREAM: usize = 1 << 16;
/// Proofs per request; equal to the owner's bounded pending set.
const MAX_PROOFS_PER_REQUEST: usize = 256;
/// Sealed-stream files per owner page and retirement request.
const MAX_FILES_PER_PAGE: usize = 256;

/// One stream's frozen watermark and the terms it was taken from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct StreamWatermark {
    /// Exclusive end of the dead prefix: `min(callback_from, replay_from)`.
    end: u64,
    /// Durable control-region `replay_from` of this stream.
    replay_from: u64,
    /// Adopted relocation callback start; `0` when no pass has adopted one,
    /// whatever the shape. An unfiltered shape still copies every record it
    /// reclaims, so this term is never vacuous.
    callback_from: u64,
}

/// Frozen per-pass evidence: one watermark per retained stream plus the
/// Version B cut of the serving generation.
struct Snapshot {
    watermark: BTreeMap<(u32, u64), StreamWatermark>,
    /// Adopted callback start of every retained stream, including a stream
    /// with no position or replay row: a non-zero start still means files
    /// below it wait for retirement.
    callback_starts: BTreeMap<(u32, u64), u64>,
    /// Contiguous durable end per stream, from the publisher positions: the
    /// end of a sealed stream.
    durable_end: BTreeMap<(u32, u64), u64>,
    /// In-memory durable cut of the serving generation.
    ///
    /// `None` means one of exactly two states, never "unknown": Version B is
    /// disabled at the native tier, where every acknowledged write is already
    /// durable by the tier's own contract, so the B term is redundant; or the
    /// cut belongs to another generation, which defers the pass entirely.
    /// A future config that disables Version B at the native tier must keep
    /// that invariant or make this `None` impossible for a serving stream.
    persisted_cut_next: Option<u64>,
    /// Retained generations per owner, read once with the watermark.
    retained: Vec<Vec<u64>>,
}

impl WriteCore {
    /// Deletes the files an earlier retirement left, as native's gc takes them
    /// on a later call. An error changes no state and a later call retries; the
    /// first one after a relocation run started is logged.
    pub(in crate::distributed::remote_db) fn retire_left_files(&self) {
        // Relaxed: a count; the lock below orders the retirements.
        let left = self.retirement_left.load(Ordering::Relaxed);
        if left == 0 {
            return;
        }
        let mut retirement = self.retirement.lock();
        let mut sessions = OwnerSessions::resume(self, std::mem::take(&mut *retirement));
        if let Err(error) = core_retire_dead_wal_files(self, &mut sessions)
            // Relaxed: it only limits the log.
            && !self.retirement_warned.swap(true, Ordering::Relaxed)
        {
            eprintln!(
                "warning: retirement of {left} left files failed, later retirements retry: {error}"
            );
        }
        // The next retry uses the same sessions, while files are left.
        // Relaxed: a count under the retirement lock.
        if self.retirement_left.load(Ordering::Relaxed) != 0 {
            *retirement = sessions.into_connections();
        }
    }
}

/// Retire every dead sealed file of every retained stream. The caller holds
/// `core.retirement` (as `gate`); no other coordinator lock is held across a
/// page, an RPC or an unlink. Like native's gc, it deletes what it can:
/// returns how many files below a stream's adopted callback start are left on
/// their owners (a pin, a seal in progress; an unstable page counts as one)
/// and stores that count in `core.retirement_left`. A later call takes them.
pub(in crate::distributed::remote_db) fn core_retire_dead_wal_files(
    core: &WriteCore,
    sessions: &mut OwnerSessions<&WriteCore>,
) -> Result<u64, LocalDbError> {
    let snapshot = take_snapshot(core)?;
    if snapshot.callback_starts.values().all(|&from| from == 0) {
        // Relaxed: a count under the retirement lock.
        core.retirement_left.store(0, Ordering::Relaxed);
        return Ok(0);
    }
    // A failure below leaves the count non-zero, so it is retried.
    core.retirement_left.store(1, Ordering::Relaxed);
    let mut left = 0u64;
    // The streams of each owner that can lose files.
    let mut streams = Vec::with_capacity(core.config.endpoints.len());
    for (node, endpoint) in core.config.endpoints.iter().enumerate() {
        let mut owned = Vec::new();
        for &generation in snapshot.retained.get(node).into_iter().flatten() {
            let key = (endpoint.partition, generation);
            let (Some(&watermark), Some(&stream_end)) =
                (snapshot.watermark.get(&key), snapshot.durable_end.get(&key))
            else {
                if snapshot.callback_starts.get(&key).copied().unwrap_or(0) > 0 {
                    left += 1;
                }
                continue;
            };
            // No adopted start: no file lies below it, so nothing can be
            // retired or left behind. Do not page such a stream. An owner file
            // roll during paging makes the page unstable, which would count a
            // left file that does not exist.
            if watermark.callback_from == 0 {
                continue;
            }
            owned.push((generation, watermark, stream_end));
        }
        streams.push(owned);
    }
    // One thread per owner: the files of two owners are independent.
    let (mut owners, unreachable) = sessions.get_each(|node| !streams[node].is_empty());
    let kept = super::endpoint_map(&mut owners, |_, (node, client)| {
        let node = *node;
        let partition = core.config.endpoints[node].partition;
        let mut left = 0u64;
        for &(generation, watermark, stream_end) in &streams[node] {
            left += if generation == core.epoch {
                retire_serving_stream(
                    core,
                    client,
                    node,
                    partition,
                    watermark,
                    snapshot.persisted_cut_next,
                )?
            } else {
                retire_sealed_stream(
                    core, client, node, partition, generation, watermark, stream_end,
                )?
            };
        }
        Ok(left)
    })?;
    // Reported only now: one unreachable owner does not stop the others.
    unreachable?;
    left += kept.iter().sum::<u64>();
    // Relaxed: a count under the retirement lock.
    core.retirement_left.store(left, Ordering::Relaxed);
    Ok(left)
}

fn take_snapshot(core: &WriteCore) -> Result<Snapshot, LocalDbError> {
    // Two guards of the deleted Exact design are replaced, not lost:
    // `install_seq`/the installed-cut bound existed to freeze one image while
    // walking its references, and `referenced_files` existed because a file
    // could hold a live value the index still named. The watermark now supplies
    // both: the control region is stored under Amendment 11's stored-target
    // rule (never ahead of an unapplied batch), and the relocation term below
    // guarantees every live value in a reclaimed file was copied first. Reads
    // hold their cut latches (I6), which clamps the frontier they need.
    let (starts, adopted_starts, durable_end, retained) = {
        // One consistent view from the actor: `published_next` names a prefix
        // every position below covers, and no lock is held across the store.
        let state = core.capture_publisher()?;
        let mut starts = BTreeMap::new();
        let mut adopted_starts = BTreeMap::new();
        let mut durable_end = BTreeMap::new();
        let retained = state.retained_epochs.clone();
        for (node, generations) in state.retained_epochs.iter().enumerate() {
            let partition = core.config.endpoints[node].partition;
            for &generation in generations {
                let key = (partition, generation);
                // No adopted start means no relocation pass reached this
                // stream yet: no byte of it can be proven dead, with or
                // without a filter. An unfiltered shape still copies every
                // record it reclaims, so the term is never vacuous.
                let callback_from = state.callback_starts.get(&key).copied().unwrap_or(0);
                adopted_starts.insert(key, callback_from);
                // A stream without a position has no proven end: nothing of it
                // can be proven dead, so it is skipped, never read as empty.
                let Some(position) = state.positions.get(&key) else {
                    continue;
                };
                starts.insert(key, callback_from);
                durable_end.insert(key, position.durable_end);
            }
        }
        (starts, adopted_starts, durable_end, retained)
    };
    // Per stream, never one global term: independent owner offset spaces.
    //
    // Read order matters: `starts` above came first, the stored rows come now.
    // A store between the two reads can only add rows (the retained set changes
    // at open only), so the subset check below cannot trip on that race.
    let mut fronts: BTreeMap<(u32, u64), u64> = BTreeMap::new();
    for front in &core.table.stored_fronts() {
        fronts.insert((front.partition, front.generation), front.replay_from);
    }
    // Native's rule: `min(adopted callback start, stored replay_from)` per
    // stream, with no latch term. A held checkpoint therefore never keeps a
    // file, and a read through it whose frame a pass reclaimed answers absent,
    // as native's unreachable-position read does.
    let mut watermark = BTreeMap::new();
    for (&key, &callback_from) in &starts {
        // A stream the durable control region never covered has no replay
        // floor yet: no byte of it can be proven dead.
        let Some(&replay_from) = fronts.get(&key) else {
            continue;
        };
        watermark.insert(
            key,
            StreamWatermark {
                end: callback_from.min(replay_from),
                replay_from,
                callback_from,
            },
        );
    }
    let persisted_cut_next = match core.durable_cut.get() {
        None => None,
        Some(cut) => {
            let stats = cut.stats();
            // Disabled, or owned by another generation: no B term.
            (stats.enabled && stats.epoch == core.epoch).then_some(stats.persisted_next)
        }
    };
    // A start without a control-region row is legitimate until THIS process
    // stores a region: a generation that wrote and closed before any store has
    // a start seeded at open and no row, even when an older region was loaded
    // (the first snapshot is cadence-driven, 8 GiB of values); and the serving
    // generation can publish before its first store. The loop above skips such
    // a stream (no byte can be proven dead without a replay floor).
    //
    // From the first store of this process on, every start stream has a row:
    // the store names the serving generation and one row per retained older
    // generation of the manifest (`HybridTable::snapshot_with`). The serving
    // generation is new at every open, so a loaded region can never name it:
    // its row is the proof that a store happened since this open. A start
    // without a row after that is a broken invariant. Release builds keep the
    // skip above (nothing retires without a floor) and count it.
    let stored_by_this_process = fronts
        .keys()
        .any(|&(_, generation)| generation == core.epoch);
    if stored_by_this_process {
        let missing: Vec<(u32, u64)> = starts
            .keys()
            .filter(|key| !fronts.contains_key(key))
            .copied()
            .collect();
        if !missing.is_empty() {
            // Relaxed: a diagnostic count; nothing is ordered against it.
            core.retirement_missing_rows.fetch_add(
                u64::try_from(missing.len()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        debug_assert!(
            missing.is_empty(),
            "every seeded start stream (serving or retained older) must have a row in the \
             region this process stored; missing (partition, generation): {missing:?}"
        );
    }
    Ok(Snapshot {
        watermark,
        callback_starts: adopted_starts,
        durable_end,
        persisted_cut_next,
        retained,
    })
}

/// Serving stream: retire durably sealed whole files at or below the
/// watermark, in owner page order, with the watermark as the witness. Returns
/// how many files below the adopted start are left.
fn retire_serving_stream(
    core: &WriteCore,
    client: &mut Client,
    node: usize,
    partition: u32,
    watermark: StreamWatermark,
    persisted_cut_next: Option<u64>,
) -> Result<u64, LocalDbError> {
    // An owner whose allocator, lease or root moved during paging yields no
    // trustworthy proof: a later retirement takes its files.
    // Test hook: every page is unstable, as during an owner file roll.
    #[cfg(test)]
    if core.test_hooks.lock().retirement_unstable_inventory {
        return Ok(1);
    }
    let Some(rows) = page_serving_stream(client, core.epoch)? else {
        return Ok(1);
    };
    let proofs = victims(core, &rows, watermark, persisted_cut_next)?;
    // Every proof lies below the adopted start, so this counts what stays.
    let mut left = rows
        .iter()
        .filter(|row| row.file_start < watermark.callback_from)
        .count();
    let witness = RetirementWitness {
        replay_from: watermark.replay_from,
        callback_from: watermark.callback_from,
        persisted_cut_next,
    };
    // The page lists every file the stream still has, so the files below the
    // last one that it does not list are retired.
    let file_bytes = core.config.partition_config(1, partition).wal_file_bytes;
    let mut retired = rows.last().map_or(0, |last| {
        (last.file_start / file_bytes + 1).saturating_sub(rows.len() as u64)
    });
    for chunk in proofs.chunks(MAX_PROOFS_PER_REQUEST) {
        if retire_proofs(core, client, node, partition, chunk, witness)? {
            left = left.saturating_sub(chunk.len());
            retired += chunk.len() as u64;
        } else if chunk.len() > 1 {
            // One pinned file refuses the whole request: retire the others.
            for proof in chunk {
                let proof = std::slice::from_ref(proof);
                if retire_proofs(core, client, node, partition, proof, witness)? {
                    left = left.saturating_sub(1);
                    retired += 1;
                }
            }
        }
    }
    core.room.retired(node, retired);
    Ok(u64::try_from(left).unwrap_or(u64::MAX))
}

/// One retirement request of sealed serving files. `false` when the
/// coordinator's own read grants or the owner refused it (`Busy`): no durable
/// decision was made for any of them.
fn retire_proofs(
    core: &WriteCore,
    client: &mut Client,
    node: usize,
    partition: u32,
    proofs: &[RetireProof],
    witness: RetirementWitness,
) -> Result<bool, LocalDbError> {
    let files: Vec<u64> = proofs.iter().map(|proof| proof.file_start).collect();
    let offsets = super::super::tcp::live_read::WalFileOffsets::from_offsets(files.clone());
    if !core
        .reads
        .evict_retirement_grants(node, core.epoch, &offsets)
    {
        // Relaxed: a diagnostic count; nothing is ordered against it.
        core.retirement_busy_replies.fetch_add(1, Ordering::Relaxed);
        return Ok(false);
    }
    let file_bytes = core.config.partition_config(1, partition).wal_file_bytes;
    let claim = core
        .r1_events
        .claimed(core, partition, file_bytes, proofs, &witness);
    let outcome = client
        .retire_sealed_files(core.epoch, proofs.to_vec(), witness)
        .map_err(|error| {
            let what = format!("retirement request to partition {partition}");
            owner_error(what, Some(client), &error)
        })?;
    if let Some((attempt, after)) = claim {
        core.r1_events
            .replied(partition, core.epoch, attempt, &after, &files, outcome);
    }
    if outcome == RetirementResult::Busy {
        core.retirement_busy_replies.fetch_add(1, Ordering::Relaxed);
        return Ok(false);
    }
    core.table
        .metrics()
        .wal_retired_files
        .inc_by(files.len() as u64);
    Ok(true)
}

/// Older retained generation: push the same watermark as a bare proof. The
/// owner's sealed-stream path rechecks its own pins and read admission.
fn retire_sealed_stream(
    core: &WriteCore,
    client: &mut Client,
    node: usize,
    partition: u32,
    generation: u64,
    watermark: StreamWatermark,
    stream_end: u64,
) -> Result<u64, LocalDbError> {
    let mut after = None;
    let mut left = 0usize;
    loop {
        let files = client
            .retirement_files(core.epoch, generation, after, MAX_FILES_PER_PAGE)
            .map_err(|error| {
                let what =
                    format!("retirement list of partition {partition} generation {generation}");
                owner_error(what, Some(client), &error)
            })?;
        if files.is_empty() {
            return Ok(u64::try_from(left).unwrap_or(u64::MAX));
        }
        after = files.last().copied();
        // A sealed stream can never append, so its last file is dead once the
        // watermark covers the whole stream: bytes after the stream end are the
        // seal scan's zero or skip suffix. Without that full coverage a file is
        // only dead when its *end* is at or below the watermark, exactly like
        // the serving stream: a mid-file target leaves live bytes above it.
        let size = core.config.partition_config(1, partition).wal_file_bytes;
        let dead: Vec<u64> = files
            .iter()
            .copied()
            .filter(|&start| sealed_file_is_dead(start, size, watermark.end, stream_end))
            .collect();
        // Every dead file lies below the adopted start.
        left += files
            .iter()
            .filter(|&&start| start < watermark.callback_from)
            .count();
        if dead.is_empty() {
            continue;
        }
        if retire_dead(core, client, node, partition, generation, &dead)? {
            left = left.saturating_sub(dead.len());
        } else if dead.len() > 1 {
            // One pinned file refuses the whole request: retire the others.
            for &start in &dead {
                if retire_dead(core, client, node, partition, generation, &[start])? {
                    left = left.saturating_sub(1);
                }
            }
        }
    }
}

/// One retirement request of dead files of an older generation; `false` when
/// refused, as [`retire_proofs`].
fn retire_dead(
    core: &WriteCore,
    client: &mut Client,
    node: usize,
    partition: u32,
    generation: u64,
    files: &[u64],
) -> Result<bool, LocalDbError> {
    let offsets = super::super::tcp::live_read::WalFileOffsets::from_offsets(files.to_vec());
    if !core
        .reads
        .evict_retirement_grants(node, generation, &offsets)
    {
        // Relaxed: a diagnostic count; nothing is ordered against it.
        core.retirement_busy_replies.fetch_add(1, Ordering::Relaxed);
        return Ok(false);
    }
    let outcome = client
        .retire_files_if_idle(core.epoch, generation, files.to_vec())
        .map_err(|error| {
            let what =
                format!("sealed retirement of partition {partition} generation {generation}");
            owner_error(what, Some(client), &error)
        })?;
    if outcome == RetirementResult::Busy {
        core.retirement_busy_replies.fetch_add(1, Ordering::Relaxed);
        return Ok(false);
    }
    core.table
        .metrics()
        .wal_retired_files
        .inc_by(files.len() as u64);
    Ok(true)
}

/// Whether the file starting at `start` of a sealed stream ending at
/// `stream_end` is dead under a watermark ending at `watermark_end`. Full
/// coverage (`watermark_end >= stream_end`) kills every file that starts below
/// the watermark, including the last one whose tail past the stream end is the
/// seal scan's zero or skip suffix; otherwise the file's own end must be at or
/// below the watermark.
fn sealed_file_is_dead(start: u64, size: u64, watermark_end: u64, stream_end: u64) -> bool {
    if watermark_end >= stream_end {
        start < watermark_end
    } else {
        start
            .checked_add(size)
            .is_some_and(|end| end <= watermark_end)
    }
}

/// Page the serving stream to its end. Rows are ordered by `file_start`;
/// `None` when the owner identity or allocator moved during pagination.
fn page_serving_stream(
    client: &mut Client,
    authority: u64,
) -> Result<Option<Vec<WalFileObservation>>, LocalDbError> {
    let mut after = None;
    let mut rows = Vec::new();
    let mut header: Option<FileInventoryReply> = None;
    for _ in 0..MAX_PAGES_PER_STREAM {
        let mut reply = client
            .file_inventory_page(authority, authority, after, MAX_FILE_INVENTORY_PAGE)
            .map_err(|error| owner_error("retirement inventory page", Some(client), &error))?;
        if let Some(first) = &header
            && (first.owner_incarnation != reply.owner_incarnation
                || first.owner_root_generation != reply.owner_root_generation)
        {
            return Ok(None);
        }
        if !reply.stable {
            return Ok(None);
        }
        let full = reply.rows.len() == usize::from(MAX_FILE_INVENTORY_PAGE);
        after = reply.rows.last().map(|row| row.file_start);
        rows.append(&mut reply.rows);
        header = Some(reply);
        if !full {
            return Ok(Some(rows));
        }
    }
    Err(LocalDbError::new(
        "retirement owner inventory exceeds its page bound",
    ))
}

/// Proofs for the durably sealed files of one owner at or below the watermark.
fn victims(
    core: &WriteCore,
    rows: &[WalFileObservation],
    watermark: StreamWatermark,
    persisted_cut_next: Option<u64>,
) -> Result<Vec<RetireProof>, LocalDbError> {
    let size = core.config.storage.wal_file_bytes;
    let mut proofs = Vec::new();
    for row in rows {
        let file_end = row
            .file_start
            .checked_add(size)
            .ok_or_else(|| LocalDbError::new("retirement file bound overflow"))?;
        // Only an exact durable seal of the observed inode is a candidate.
        let Some(seal) = row.seal.filter(|seal| {
            seal.start == row.file_start
                && seal.end == file_end
                && seal.device == row.device
                && seal.inode == row.inode
        }) else {
            continue;
        };
        if file_end > watermark.end {
            continue;
        }
        if seal
            .last_batch_sequence
            .is_some_and(|last| persisted_cut_next.is_some_and(|next| last >= next))
        {
            continue;
        }
        proofs.push(RetireProof {
            file_start: row.file_start,
            inode: Some(WalInode {
                device: row.device,
                inode: row.inode,
            }),
            seal_generation: Some(seal.root_generation),
        });
    }
    Ok(proofs)
}

#[cfg(test)]
mod tests;
