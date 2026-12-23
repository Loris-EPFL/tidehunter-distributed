//! Recovery replay of the remote value WAL into the hybrid index.
//!
//! Native replay (`crate::wal_replay`) walks one local WAL and hands whole
//! frames to the index in offset order. Independent owner WALs have no shared
//! byte order, so this module supplies the other half of that driver: an
//! [`OwnerPages`] reader per owner stream, a k-way merge of the streams in
//! [`BatchVersion`] order (invariant I1), and the recovery prefix filter
//! (`RecoveryPlan::keep`) that decides which merged batches the index may see.
//!
//! Three rules carry over from native unchanged:
//!
//! * **Whole batches.** A batch is yielded as `BatchStart(count)` followed by
//!   its members, all with the batch's version. The index never sees a partial
//!   batch: an owner page holds only fully validated batches, and this source
//!   yields a batch's frames only once the whole batch is in hand.
//! * **Start at the region cut.** Replay begins at the replay-from position the
//!   control region recorded (paper 3.3 and 3.4). Each stream has a stored byte
//!   front (I3/I4); replay starts at the group boundary at or below it, which is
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

use super::location::LocationTable;
use super::position::VersionPosition;
use super::region::StreamFront;
use super::table::HybridTable;
use crate::CellId;
use crate::db::WalEntry;
use crate::distributed::codec::{CompleteBatch, Mutation};
use crate::distributed::storage::{LocalDbError, aligned_replay_start};
use crate::distributed::tcp::{Client, RecoveryControl, RecoveryPage, RecoveryStage, TcpError};
use crate::distributed::types::{BatchVersion, PhysicalValueAddress, RecordDescriptor};
use crate::key_shape::KeySpace;
use crate::wal_replay::{ReplayFrame, ReplaySource};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet, VecDeque};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// `[len u32][entry CRC u32]` in front of every member frame of a batch payload.
/// `RecordDescriptor::offset` points at it, so the member's own bytes start
/// `MEMBER_HEADER_LEN` later. Mirrors the codec's private constant of the same
/// name; the two must change together.
const MEMBER_HEADER_LEN: usize = 8;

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
pub(crate) struct StreamStart {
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
/// replaying without it would silently drop that stream's suffix.
pub(crate) fn stream_starts(
    fronts: &[StreamFront],
    live_streams: &[(u32, u64)],
    fragment_bytes: u64,
) -> Result<(Vec<StreamStart>, u64), ReplaySourceError> {
    // Sets: both lists hold one entry per retained stream, up to the bound.
    let stored: HashSet<(u32, u64)> = fronts
        .iter()
        .map(|front| (front.partition, front.generation))
        .collect();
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

/// One page handed from a producer thread to the merge: the cursor it was
/// requested from, and the owner's verdict.
pub(super) type ProducedPage = (u64, Result<RecoveryPage, ReplaySourceError>);

/// Pages one producer may queue ahead of the merge.
///
/// A rendezvous channel is the smallest window: the producer starts the next
/// page read as soon as the merge takes the delivered page, so that read
/// overlaps the merge's decode and index work without buffering a second page.
/// A page's frame bytes are bounded by the owner, so the pipeline holds at most
/// one page per stream in the producer and one in the merge.
const REPLAY_PAGE_WINDOW: usize = 0;

/// [`OwnerPages`] served by one reader thread per stream of the generation
/// being replayed.
///
/// The replay is a k-way merge of independent owner streams: a page read from
/// one owner does not depend on any other stream, so reading them one at a time
/// makes replay wait for the sum of the owner round trips instead of for the
/// slowest one. Each thread reads one stream and hands whole validated pages
/// over a bounded channel. A producer blocks only on its own stream's full
/// window, and the merge drains every stream in version order, so no producer
/// can wait for a stream the merge is not about to consume.
///
/// The producers of a generation start at the merge's first request for one of
/// its streams, so replay holds pages of one generation only: at most two per
/// owner, however many generations are retained.
///
/// A partition may retain more than one fencing generation, and its one client
/// serves all of them. The client is therefore behind a mutex, held only for
/// one page read and never while a producer waits on its channel.
struct PrefetchedPages<'scope, 'env, 'client> {
    scope: &'scope std::thread::Scope<'scope, 'env>,
    /// `locks[i]` is the client of `partitions[i]`; a plan stream with no
    /// client is left without a producer, and [`OwnerPages::read_page`]
    /// refuses it with [`ReplaySourceError::UnknownPartition`].
    locks: &'scope [Mutex<&'client mut Client>],
    partitions: &'scope [u32],
    /// The plan, in merge order.
    starts: Vec<StreamStart>,
    /// Plan indexes below this one have their producers started.
    started: usize,
    /// That plan index's pages; `None` before its generation starts and when
    /// no connection serves its partition.
    pages: Vec<Option<Receiver<ProducedPage>>>,
    page_limit: usize,
    authority_epoch: u64,
    control: Arc<RecoveryControl>,
}

impl PrefetchedPages<'_, '_, '_> {
    /// Starts one page producer per stream of the next generation.
    fn start_generation(&mut self) -> Result<(), ReplaySourceError> {
        let Some(generation) = self.starts.get(self.started).map(|start| start.generation) else {
            return Ok(());
        };
        // Applying the generation before this one is local work: it must not
        // count against the owner deadline.
        self.control.progressed();
        while let Some(&stream) = self.starts.get(self.started) {
            if stream.generation != generation {
                break;
            }
            let index = self.started;
            self.started += 1;
            let locks = self.locks;
            let Some(client) = self
                .partitions
                .iter()
                .position(|served| *served == stream.partition)
                .and_then(|client| locks.get(client))
            else {
                continue;
            };
            let (sender, receiver) = sync_channel(REPLAY_PAGE_WINDOW);
            self.pages[index] = Some(receiver);
            let (page_limit, authority_epoch) = (self.page_limit, self.authority_epoch);
            let control = Arc::clone(&self.control);
            std::thread::Builder::new()
                .name(format!(
                    "th-replay-{}-{}",
                    stream.partition, stream.generation
                ))
                .spawn_scoped(self.scope, move || {
                    produce_stream(
                        client,
                        stream,
                        sender,
                        page_limit,
                        authority_epoch,
                        &control,
                    );
                })
                .map_err(|error| {
                    ReplaySourceError::Transport(TcpError::with_kind(
                        error.kind(),
                        format!("failed to start a replay producer: {error}"),
                    ))
                })?;
        }
        Ok(())
    }
}

impl OwnerPages for PrefetchedPages<'_, '_, '_> {
    fn read_page(
        &mut self,
        partition: u32,
        generation: u64,
        from: u64,
        limit: usize,
        _require_end: u64,
    ) -> Result<RecoveryPage, ReplaySourceError> {
        let index = self
            .starts
            .binary_search_by_key(&(generation, partition), |start| {
                (start.generation, start.partition)
            })
            .map_err(|_| ReplaySourceError::UnknownPartition(partition))?;
        if limit != self.page_limit {
            return Err(ReplaySourceError::InvalidPage(
                "replay page limit changed between requests",
            ));
        }
        while index >= self.started {
            self.start_generation()?;
        }
        let pages = self.pages[index]
            .as_ref()
            .ok_or(ReplaySourceError::UnknownPartition(partition))?;
        // A producer that ended without a verdict for the merge's cursor broke
        // the pipeline invariant: the merge only asks for a cursor its own page
        // stream produced, and every page is followed by the next or an error.
        // A cancelled or expired shared control is a real replay failure, not
        // an invalid page, so surface its stored first cause.
        let (read_from, page) = pages.recv().map_err(|_| {
            if let Some(error) =
                self.control
                    .check(RecoveryStage::LocalHandOff, partition, generation)
            {
                ReplaySourceError::Transport(error)
            } else {
                ReplaySourceError::InvalidPage("owner replay producer ended before its stream")
            }
        })?;
        if read_from != from {
            return Err(ReplaySourceError::InvalidPage(
                "owner page does not follow its requested cursor",
            ));
        }
        page
    }
}

/// Outcome of one producer step: advance to the next cursor or stop the stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ProduceStep {
    Continue(u64),
    Stop,
}

/// One producer step. The client guard is released before any channel send:
/// the merge may wait on another stream of the same partition, whose producer
/// needs this mutex, while this producer blocks on its rendezvous channel.
fn produce_step<C, F>(
    client: &Mutex<C>,
    from: u64,
    sender: &SyncSender<ProducedPage>,
    control: &RecoveryControl,
    read: F,
) -> ProduceStep
where
    F: FnMut(&mut C, u64) -> Result<RecoveryPage, TcpError>,
{
    produce_step_inner(client, from, sender, control, read, || {})
}

#[cfg(test)]
pub(super) fn produce_step_with_hook<C, F, H>(
    client: &Mutex<C>,
    from: u64,
    sender: &SyncSender<ProducedPage>,
    control: &RecoveryControl,
    read: F,
    after_lock: H,
) -> ProduceStep
where
    F: FnMut(&mut C, u64) -> Result<RecoveryPage, TcpError>,
    H: FnOnce(),
{
    produce_step_inner(client, from, sender, control, read, after_lock)
}

fn produce_step_inner<C, F, H>(
    client: &Mutex<C>,
    from: u64,
    sender: &SyncSender<ProducedPage>,
    control: &RecoveryControl,
    mut read: F,
    after_lock: H,
) -> ProduceStep
where
    F: FnMut(&mut C, u64) -> Result<RecoveryPage, TcpError>,
    H: FnOnce(),
{
    let result = {
        // The lock covers one page read only. A poisoned lock means another
        // producer panicked; this open fails through that panic, so recovering
        // the guard here only keeps the unrelated page from panicking too.
        let mut client = client
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        after_lock();
        if control.cancelled() {
            None
        } else {
            Some(read(&mut client, from))
        }
    };
    let result = match result {
        Some(result) => result,
        None => {
            let _ = sender.send((
                from,
                Err(ReplaySourceError::Transport(control.cancelled_failure())),
            ));
            return ProduceStep::Stop;
        }
    };
    match result {
        Ok(page) => {
            let next = match page.next {
                Some(next) => match u64::try_from(next) {
                    Ok(next) if next > from => Some(next),
                    _ => {
                        control.cancel_with(&TcpError::with_kind(
                            std::io::ErrorKind::InvalidData,
                            "page cursor does not advance",
                        ));
                        let _ = sender.send((
                            from,
                            Err(ReplaySourceError::InvalidPage(
                                "page cursor does not advance",
                            )),
                        ));
                        return ProduceStep::Stop;
                    }
                },
                None => None,
            };
            if sender.send((from, Ok(page))).is_err() {
                return ProduceStep::Stop;
            }
            // The producer waited only on the local merge, not on an owner or
            // archive read. A slow spill on the merge thread must not charge
            // that wait to the shared owner deadline.
            control.progressed();
            match next {
                Some(next) => ProduceStep::Continue(next),
                None => ProduceStep::Stop,
            }
        }
        Err(error) => {
            control.cancel_with(&error);
            let _ = sender.send((from, Err(ReplaySourceError::Transport(error))));
            ProduceStep::Stop
        }
    }
}

/// Read one stream into its channel.
///
/// The request cursor is exactly the previous page's `next`, so the owner's
/// boundary walk runs once per stream and every later page starts at a proven
/// frame boundary. A cursor that does not advance is a malformed page: report
/// it instead of reading the same page forever.
fn produce_stream(
    client: &Mutex<&mut Client>,
    stream: StreamStart,
    sender: SyncSender<ProducedPage>,
    page_limit: usize,
    authority_epoch: u64,
    control: &RecoveryControl,
) {
    let mut cursor = Some(stream.from);
    while let Some(from) = cursor {
        match produce_step(client, from, &sender, control, |client, from| {
            client.replay_live_wal_page_controlled(
                authority_epoch,
                stream.generation,
                from,
                page_limit,
                stream.from,
                control,
            )
        }) {
            ProduceStep::Continue(next) => cursor = Some(next),
            ProduceStep::Stop => return,
        }
    }
}

/// Why a stream could not be read. The replay driver wraps these in
/// `ReplayError::Source`. A torn or absent tail is not an error: the owner
/// reports it as the end of the stream.
#[derive(Debug)]
pub(crate) enum ReplaySourceError {
    Transport(TcpError),
    /// A stream named by the control region has no connection.
    UnknownPartition(u32),
    /// A live generation with no stored front, so its suffix would be dropped
    /// silently. Fail closed.
    MissingFront {
        partition: u32,
        generation: u64,
    },
    /// A replay stream has no location ID in the frozen V5 table. Fail closed.
    MissingLocation {
        partition: u32,
        generation: u64,
    },
    /// A peer-provided frame described a position the encoding rejects. The
    /// typed cause is kept so a bad address is distinguishable from bad bytes.
    Position(LocalDbError),
    /// The owner returned a page that violates the recovery invariants: too
    /// many batches, no cursor progress, a foreign generation, a version that
    /// does not advance, or a batch whose descriptors do not match its members.
    InvalidPage(&'static str),
}

impl std::fmt::Display for ReplaySourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(error) => write!(f, "owner replay page: {error}"),
            Self::UnknownPartition(partition) => {
                write!(f, "replay stream for unknown partition {partition}")
            }
            Self::MissingFront {
                partition,
                generation,
            } => write!(
                f,
                "live generation {generation} on partition {partition} has no stored replay front"
            ),
            Self::MissingLocation {
                partition,
                generation,
            } => write!(
                f,
                "stream ({partition}, {generation}) has no location ID in the V5 table"
            ),
            Self::Position(error) => write!(f, "invalid replay position: {error}"),
            Self::InvalidPage(reason) => write!(f, "invalid owner replay page: {reason}"),
        }
    }
}

impl std::error::Error for ReplaySourceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(error) => Some(error),
            Self::Position(error) => Some(error),
            Self::UnknownPartition(_)
            | Self::MissingFront { .. }
            | Self::MissingLocation { .. }
            | Self::InvalidPage(_) => None,
        }
    }
}

/// What one replay pass produced. `applied` is the highest batch the index
/// consumed whole; the caller serves at that cut.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ReplayOutcome {
    pub(crate) applied: Option<BatchVersion>,
    /// Batches merged from owner pages.
    pub(crate) merged: u64,
    /// Merged batches the acknowledgement filter rejected; they stay in their
    /// owner WALs, unindexed.
    pub(crate) discarded: u64,
    /// Acknowledged batches below the region cut that the merge read again: a
    /// stream front only a lower-bound estimate (the dropped floor at the
    /// extent-queue cap, an older-generation row carried forward, or a front
    /// off the frame grid floored to a fragment), a retained generation with no
    /// stored row (replayed from offset 0). The stored blobs already hold them,
    /// so the index never receives them (see the module comment).
    pub(crate) below_cut_skipped: u64,
    /// Stored fronts whose generation the manifest no longer retains: a
    /// trim-pending or already-trimmed generation, dead by construction.
    pub(crate) skipped_dead: u64,
    /// Encoded bytes of the batches the index received.
    pub(crate) tail_bytes: u64,
    /// Sum of the member-frame `address.len` over indexed point batches and
    /// skipped relocated copies at or above the stored published floor; range
    /// clears add nothing, as they add nothing to the live counter.
    pub(crate) tail_value_bytes: u64,
    /// Relocated-copy batches skipped: durable owner batches that consumed an
    /// allocator version but were never published, so replaying their members
    /// would let a stale copy override a newer user write of the same key.
    pub(crate) relocated_skipped: u64,
}

/// What the caller records about one recovery replay. Native's replay-tail
/// evidence (`RecoveryStats`) is re-sourced from here, so no hot-path counter is
/// added.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReplayReport {
    /// Batches the index received.
    pub(crate) tail_batches: u64,
    /// Sum of `CompleteBatch::encoded().len()` over the indexed batches: the
    /// canonical batch payload bytes, not owner WAL bytes (which include
    /// framing, padding and retired extents).
    pub(crate) tail_bytes: u64,
    /// Sum of the member-frame `address.len` over indexed point batches and
    /// relocated copies at or above the stored published floor; range clears
    /// add nothing, as they add nothing to the live counter.
    pub(crate) tail_value_bytes: u64,
    /// Time spent inside the replay driver.
    pub(crate) tail_replay_ns: u64,
    /// Batches Version B refused; still in their owner WALs.
    pub(crate) discarded: u64,
    /// Dead-generation fronts skipped.
    pub(crate) skipped_dead: u64,
    /// Relocated copies skipped (never indexed; they consumed an allocator
    /// version and are not part of the tail).
    pub(crate) relocated_skipped: u64,
    /// Batches below the region cut that were read again and not indexed; not
    /// part of the tail.
    pub(crate) below_cut_skipped: u64,
    /// Records and tombstones the replay driver processed.
    pub(crate) tail_entries: u64,
    /// Replay-buffer entry budget at the last spill, or at replay start.
    pub(crate) replay_buffer_budget: usize,
    /// Number of replay-buffer spills.
    pub(crate) spills: u64,
    /// Total wall time spent in replay-buffer spills.
    pub(crate) spill_total_ns: u64,
    /// Longest single replay-buffer spill.
    pub(crate) spill_max_ns: u64,
}

/// One owner stream's read state.
struct Stream {
    partition: u32,
    generation: u64,
    /// Frozen V5 location ID of this stream, resolved once at setup.
    location_id: u32,
    /// Next page cursor; `None` once the owner reported no further page.
    cursor: Option<usize>,
    /// Batches of the pages read so far, not yet merged.
    batches: VecDeque<(CompleteBatch, PhysicalValueAddress)>,
    /// Last version accepted from this stream. A non-increasing version is
    /// corruption: a batch lives on exactly one owner.
    last: Option<BatchVersion>,
    /// Stored start, also the offset the owner's sealed WAL must cover.
    replay_from: u64,
}

/// A batch whose frames are being handed to the replay driver.
struct BatchCursor {
    batch: CompleteBatch,
    version: BatchVersion,
    address: PhysicalValueAddress,
    location_id: u32,
    descriptors: Vec<RecordDescriptor>,
    /// `Some` for the singleton `DropCells` member, which has no descriptor.
    range: Option<(KeySpace, CellId, CellId)>,
    /// The leading `BatchStart` (or the range member) has been yielded.
    started: bool,
    next_member: usize,
}

impl BatchCursor {
    fn new(
        batch: CompleteBatch,
        address: PhysicalValueAddress,
        location_id: u32,
    ) -> Result<Self, ReplaySourceError> {
        let descriptors = batch.record_descriptors().to_vec();
        let range = batch
            .drop_cells()
            .map(|(keyspace, first, last)| (keyspace, first.clone(), last.clone()));
        if range.is_none() {
            if descriptors.len() != batch.mutations().len() {
                return Err(ReplaySourceError::InvalidPage(
                    "batch descriptors do not match its members",
                ));
            }
            // The batch came from an owner page, so the framing is peer data:
            // every member range must lie inside the payload before a position
            // is derived from it. A range outside would otherwise produce a
            // zero CRC that looks like the "not a member" sentinel.
            let payload = batch.encoded().len();
            for descriptor in &descriptors {
                let start = descriptor.offset as usize;
                let end = start.checked_add(descriptor.len as usize).ok_or(
                    ReplaySourceError::InvalidPage("member frame outside the batch payload"),
                )?;
                if (descriptor.len as usize) < MEMBER_HEADER_LEN || start > end || end > payload {
                    return Err(ReplaySourceError::InvalidPage(
                        "member frame outside the batch payload",
                    ));
                }
            }
        }
        Ok(Self {
            version: batch.version(),
            batch,
            address,
            location_id,
            descriptors,
            range,
            started: false,
            next_member: 0,
        })
    }

    /// The position that sorts at member 0 of this batch: before every later
    /// member and after the previous batch, so it is the anchor the driver's
    /// truncation cutoff compares to.
    fn batch_start(&self) -> Result<VersionPosition, ReplaySourceError> {
        VersionPosition::batch_start(self.version, self.location_id, self.address)
            .map_err(ReplaySourceError::Position)
    }

    fn next_frame(&mut self) -> Result<Option<ReplayFrame<VersionPosition>>, ReplaySourceError> {
        if let Some((keyspace, first, last)) = &self.range {
            if self.started {
                return Ok(None);
            }
            self.started = true;
            // A range clear is yielded as one lone `Entry`, never inside a
            // `BatchStart` group. The replay driver's `DropCells` arm applies it
            // by cell range, to both the replay buffer and the large table, and
            // never reads the frame's position or buffers it; inside a group the
            // driver would reject it outright. A range member has no
            // `RecordDescriptor`, so no real member position exists for it, and
            // none is needed: the position it carries is the batch anchor, a
            // cutoff value that is never buffered or stored.
            return Ok(Some(ReplayFrame::Entry {
                position: self.batch_start()?,
                entry: WalEntry::DropCells(*keyspace, first.clone(), last.clone()),
            }));
        }
        if !self.started {
            self.started = true;
            return Ok(Some(ReplayFrame::BatchStart {
                position: self.batch_start()?,
                count: u32::try_from(self.batch.mutations().len()).map_err(|_| {
                    ReplaySourceError::InvalidPage("batch member count exceeds the frame count")
                })?,
            }));
        }
        let index = self.next_member;
        // Every member was yielded: the batch is exhausted. (Asking past the
        // last member is the normal end of a batch, not a malformed page; the
        // descriptor count was validated against the mutation count at `new`.)
        if index >= self.descriptors.len() {
            return Ok(None);
        }
        let descriptor = self
            .descriptors
            .get(index)
            .ok_or(ReplaySourceError::InvalidPage(
                "member index outside the batch descriptors",
            ))?;
        let mutation = self
            .batch
            .mutations()
            .get(index)
            .ok_or(ReplaySourceError::InvalidPage(
                "member index outside the batch mutations",
            ))?;
        let payload_crc =
            self.batch
                .member_payload_crc(descriptor)
                .ok_or(ReplaySourceError::InvalidPage(
                    "member frame outside the batch payload",
                ))?;
        let operation_index = u32::try_from(index).map_err(|_| {
            ReplaySourceError::InvalidPage("member index exceeds the position encoding")
        })?;
        let entry = match mutation {
            Mutation::Put {
                keyspace,
                key,
                value,
            } => WalEntry::Record(*keyspace, key.clone(), value.clone(), false),
            Mutation::Delete { keyspace, key } => WalEntry::Remove(*keyspace, key.clone()),
            // A range clear is the singleton handled above.
            Mutation::DropCells { .. } => {
                return Err(ReplaySourceError::InvalidPage(
                    "range clear inside a point batch",
                ));
            }
        };
        let position = VersionPosition::member_checked(
            self.version,
            self.location_id,
            self.address,
            operation_index,
            *descriptor,
            payload_crc,
        )
        .map_err(ReplaySourceError::Position)?;
        self.next_member += 1;
        Ok(Some(ReplayFrame::Entry { position, entry }))
    }
}

/// K-way merge of owner streams in [`BatchVersion`] order, filtered by Version
/// B's per-generation acknowledgement rule and started at the region cut.
pub(crate) struct HybridReplaySource<P: OwnerPages, K: FnMut(BatchVersion) -> bool> {
    pages: P,
    /// Decides whether the index may see a batch. Version B's recovery plan
    /// supplies it (`RecoveryPlan::keep`), so a recorded truncation of an older
    /// generation and the open cut of the current one both apply.
    keep: K,
    /// The cut of the control region this open loaded: every batch below it is
    /// in the stored blobs, so none is yielded. Fixed at construction.
    region_cut: BatchVersion,
    /// The stored exclusive published floor: replay adds value bytes only for
    /// batches at or above this version. Fixed at construction.
    count_from: BatchVersion,
    /// In merge order; the generations before `opened` are being merged or are
    /// exhausted.
    streams: Vec<Stream>,
    opened: usize,
    ready: BinaryHeap<Reverse<(BatchVersion, usize)>>,
    current: Option<BatchCursor>,
    /// Last merged version, for the cross-stream order check.
    last_merged: Option<BatchVersion>,
    page_limit: usize,
    outcome: ReplayOutcome,
}

impl<P: OwnerPages, K: FnMut(BatchVersion) -> bool> HybridReplaySource<P, K> {
    /// `fronts` are the stored per-stream starts (I3/I4); `live_streams` is the
    /// coordinator manifest's retained authority as `(partition, generation)`;
    /// `region_cut` is the cut of the loaded control region, below which no
    /// batch reaches the index; `page_limit` bounds retained batches;
    /// `fragment_bytes` is the fallback floor of a start off the frame grid.
    // The replay inputs are independent bindings; bundling them into a one-use
    // struct would not make the constructor clearer.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        pages: P,
        keep: K,
        fronts: &[StreamFront],
        live_streams: &[(u32, u64)],
        region_cut: BatchVersion,
        count_from: BatchVersion,
        page_limit: usize,
        fragment_bytes: u64,
        locations: &LocationTable,
    ) -> Result<Self, ReplaySourceError> {
        if page_limit == 0 {
            return Err(ReplaySourceError::InvalidPage("empty page limit"));
        }
        let (starts, skipped_dead) = stream_starts(fronts, live_streams, fragment_bytes)?;
        let mut streams = Vec::with_capacity(starts.len());
        for start in starts {
            let location_id = locations
                .location_id(start.partition, start.generation)
                .ok_or(ReplaySourceError::MissingLocation {
                    partition: start.partition,
                    generation: start.generation,
                })?;
            streams.push(Stream {
                partition: start.partition,
                generation: start.generation,
                location_id,
                cursor: usize::try_from(start.from).map(Some).map_err(|_| {
                    ReplaySourceError::InvalidPage("start exceeds the address space")
                })?,
                batches: VecDeque::new(),
                last: None,
                replay_from: start.from,
            });
        }
        let mut source = Self {
            pages,
            keep,
            region_cut,
            count_from,
            streams,
            opened: 0,
            ready: BinaryHeap::new(),
            current: None,
            last_merged: None,
            page_limit,
            outcome: ReplayOutcome {
                skipped_dead,
                ..ReplayOutcome::default()
            },
        };
        source.open_next_generation()?;
        Ok(source)
    }

    /// Reads the first page of every stream of the oldest generation not yet
    /// opened. The merge needs the streams of one generation at a time, which
    /// bounds retained batches at `owners * page_limit`.
    fn open_next_generation(&mut self) -> Result<(), ReplaySourceError> {
        let Some(generation) = self.streams.get(self.opened).map(|s| s.generation) else {
            return Ok(());
        };
        while self
            .streams
            .get(self.opened)
            .is_some_and(|stream| stream.generation == generation)
        {
            let index = self.opened;
            self.opened += 1;
            self.fill(index)?;
            self.announce(index);
        }
        Ok(())
    }

    /// Read pages until the stream has a batch or its owner reports no further
    /// page. A page may hold only retired or skipped groups, so a single read
    /// is not enough to prove the stream is exhausted.
    fn fill(&mut self, index: usize) -> Result<(), ReplaySourceError> {
        loop {
            if !self.streams[index].batches.is_empty() {
                return Ok(());
            }
            let Some(cursor) = self.streams[index].cursor else {
                return Ok(());
            };
            // Copy the request out before borrowing the page reader: `Stream`
            // owns a `VecDeque`, so it cannot be destructured through an index.
            let partition = self.streams[index].partition;
            let generation = self.streams[index].generation;
            let replay_from = self.streams[index].replay_from;
            let page = self.pages.read_page(
                partition,
                generation,
                cursor as u64,
                self.page_limit,
                replay_from,
            )?;
            if page.batches.len() > self.page_limit {
                return Err(ReplaySourceError::InvalidPage("page exceeds its limit"));
            }
            if page.next.is_some_and(|next| next <= cursor) {
                return Err(ReplaySourceError::InvalidPage(
                    "page cursor does not advance",
                ));
            }
            let stream = &mut self.streams[index];
            for (batch, durable) in page.batches {
                let version = batch.version();
                if version.epoch != generation {
                    return Err(ReplaySourceError::InvalidPage(
                        "batch belongs to another fencing generation",
                    ));
                }
                if stream.last.is_some_and(|last| last >= version) {
                    return Err(ReplaySourceError::InvalidPage(
                        "stream versions are not strictly ordered",
                    ));
                }
                stream.last = Some(version);
                stream
                    .batches
                    .push_back((batch, durable.appended().address()));
            }
            stream.cursor = page.next;
        }
    }

    fn announce(&mut self, index: usize) {
        if let Some((batch, _)) = self.streams[index].batches.front() {
            self.ready.push(Reverse((batch.version(), index)));
        }
    }

    /// Next acknowledged batch in version order, refilling a depleted stream on
    /// demand and draining rejected batches without stopping.
    fn pop_batch(&mut self) -> Result<Option<BatchCursor>, ReplaySourceError> {
        loop {
            let Some(Reverse((version, index))) = self.ready.pop() else {
                if self.opened == self.streams.len() {
                    return Ok(None);
                }
                self.open_next_generation()?;
                continue;
            };
            if self.last_merged.is_some_and(|last| last >= version) {
                return Err(ReplaySourceError::InvalidPage(
                    "replay streams are not strictly ordered",
                ));
            }
            self.last_merged = Some(version);
            let Some((batch, address)) = self.streams[index].batches.pop_front() else {
                return Err(ReplaySourceError::InvalidPage("queued batch disappeared"));
            };
            self.fill(index)?;
            self.announce(index);
            self.outcome.merged += 1;
            if !(self.keep)(version) {
                // Recovery rejected this batch above the first missing version
                // (or a recorded truncation), so the index must not see it.
                // Later batches still get filtered and counted; draining
                // continues.
                self.outcome.discarded += 1;
                continue;
            }
            if batch.is_relocated() {
                if version >= self.count_from {
                    self.outcome.tail_value_bytes = self
                        .outcome
                        .tail_value_bytes
                        .saturating_add(u64::from(address.len));
                }
                // A relocation copy is a durable owner batch that consumed an
                // allocator version and was never published. Its members are
                // older values copied to a new place, so inserting them would
                // let the copy at `vR` override a user write `vu < vR` of the
                // same key after a crash (native replay avoids this by skipping
                // relocated records). Nothing is inserted, but the version is a
                // processed no-op, so `applied` advances past it and the
                // consistent prefix is not stalled behind a batch no one reads.
                //
                // Skipping never leaves an index entry pointing at a retired
                // file: a re-point reaches disk only through a store that flushed
                // the re-pointed cells, and relocation adopts starts and retires
                // files only after such a store covers its scan cut. So when the
                // copy is the live location of a key, the stored blob already
                // names it, and when it is not, the original extent still exists.
                self.outcome.relocated_skipped += 1;
                self.outcome.applied = Some(version);
                continue;
            }
            if version < self.region_cut {
                // Read again for one of these reasons: the stream's front is
                // only a lower bound (floored to a fragment, the dropped floor
                // at the queue cap, or an older generation's row carried
                // forward); a retained generation with no stored row replays
                // from offset 0. The stored blobs hold this batch (the region cut is
                // the minimum frontier over its non-empty cells, and a blob holds
                // every entry below its cell's frontier). It is after `keep` and
                // the relocated check, so Version B accounting is unchanged, and
                // before the cursor, so the batch is not decoded.
                self.outcome.below_cut_skipped += 1;
                continue;
            }
            return Ok(Some(BatchCursor::new(
                batch,
                address,
                self.streams[index].location_id,
            )?));
        }
    }
}

impl<P: OwnerPages, K: FnMut(BatchVersion) -> bool> ReplaySource<VersionPosition>
    for HybridReplaySource<P, K>
{
    type Error = ReplaySourceError;
    type Output = ReplayOutcome;

    fn next(&mut self) -> Result<Option<ReplayFrame<VersionPosition>>, Self::Error> {
        loop {
            if let Some(cursor) = &mut self.current {
                if let Some(frame) = cursor.next_frame()? {
                    return Ok(Some(frame));
                }
                self.outcome.applied = Some(cursor.version);
                self.outcome.tail_bytes = self
                    .outcome
                    .tail_bytes
                    .saturating_add(cursor.batch.encoded().len() as u64);
                // A range clear adds no value bytes live, so it adds none here;
                // a point batch at or above the stored published floor adds the
                // same member-frame length publication counted.
                if cursor.version >= self.count_from && cursor.range.is_none() {
                    self.outcome.tail_value_bytes = self
                        .outcome
                        .tail_value_bytes
                        .saturating_add(u64::from(cursor.address.len));
                }
                self.current = None;
                continue;
            }
            match self.pop_batch()? {
                Some(cursor) => self.current = Some(cursor),
                None => return Ok(None),
            }
        }
    }

    fn finish(self, cutoff: Option<VersionPosition>) -> Result<Self::Output, Self::Error> {
        // A batch's frames are yielded only once the whole batch is in hand, so
        // a cutoff would mean an invariant broke rather than a torn tail.
        if cutoff.is_some() {
            return Err(ReplaySourceError::InvalidPage(
                "replay ended inside a batch",
            ));
        }
        Ok(self.outcome)
    }
}

/// Replays every retained owner stream into `table` from the cut of the control
/// region the table opened with. Batches below that cut are read but not
/// applied (`ReplayOutcome::below_cut_skipped`); every batch at or above it is
/// applied in version order.
///
/// `keep` is Version B's recovery filter (`RecoveryPlan::keep` in the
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
pub(crate) fn replay_pages<P: OwnerPages>(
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
