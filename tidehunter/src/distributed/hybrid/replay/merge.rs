//! The k-way merge of the owner streams in batch-version order, yielding the
//! frames the native replay driver applies.

use super::{OwnerPages, ReplayOutcome, ReplaySourceError, stream_starts};
use crate::CellId;
use crate::db::WalEntry;
use crate::distributed::codec::{Mutation, ReplayBatch};
use crate::distributed::hybrid::location::LocationTable;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::region::StreamFront;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress, RecordDescriptor};
use crate::key_shape::KeySpace;
use crate::wal_replay::{ReplayFrame, ReplaySource};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

/// One owner stream's read state.
struct Stream {
    partition: u32,
    generation: u64,
    /// Frozen V5 location ID of this stream, resolved once at setup.
    location_id: u32,
    /// Next page cursor; `None` once the owner reported no further page.
    cursor: Option<usize>,
    /// Batches of the pages read so far, not yet merged.
    batches: VecDeque<(BatchVersion, ReplayBatch, PhysicalValueAddress)>,
    /// Last version accepted from this stream. A non-increasing version is
    /// corruption: a batch lives on exactly one owner.
    last: Option<BatchVersion>,
    /// Stored start, also the offset the owner's sealed WAL must cover.
    replay_from: u64,
}

/// A batch whose frames are being handed to the replay driver.
struct BatchCursor {
    /// Point members; empty for a range clear.
    members: Vec<(RecordDescriptor, Mutation)>,
    version: BatchVersion,
    address: PhysicalValueAddress,
    location_id: u32,
    /// `Some` for the singleton `DropCells` member, which has no descriptor.
    range: Option<(KeySpace, CellId, CellId)>,
    /// The leading `BatchStart` (or the range member) has been yielded.
    started: bool,
    next_member: usize,
}

impl BatchCursor {
    fn new(
        version: BatchVersion,
        members: Vec<(RecordDescriptor, Mutation)>,
        range: Option<(KeySpace, CellId, CellId)>,
        address: PhysicalValueAddress,
        location_id: u32,
    ) -> Self {
        Self {
            members,
            version,
            address,
            location_id,
            range,
            started: false,
            next_member: 0,
        }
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
                count: u32::try_from(self.members.len()).map_err(|_| {
                    ReplaySourceError::InvalidPage("batch member count exceeds the frame count")
                })?,
            }));
        }
        let index = self.next_member;
        // Every member was yielded: the batch is exhausted.
        let Some((descriptor, mutation)) = self.members.get(index) else {
            return Ok(None);
        };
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
                let version = durable.appended().version();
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
                    .push_back((version, batch, durable.appended().address()));
            }
            stream.cursor = page.next;
        }
    }

    fn announce(&mut self, index: usize) {
        if let Some((version, ..)) = self.streams[index].batches.front() {
            self.ready.push(Reverse((*version, index)));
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
            let Some((version, batch, address)) = self.streams[index].batches.pop_front() else {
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
            let (members, range) = match batch {
                ReplayBatch::Points(members) => (members, None),
                ReplayBatch::DropCells(keyspace, first, last) => {
                    (Vec::new(), Some((keyspace, first, last)))
                }
                ReplayBatch::Relocated => {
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
            };
            if version < self.region_cut {
                // Read again for one of these reasons: the stream's front is
                // only a lower bound (floored to a fragment, the start of a merged
                // run at the queue cap, or an older generation's row carried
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
                version,
                members,
                range,
                address,
                self.streams[index].location_id,
            )));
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
                    .saturating_add(u64::from(cursor.address.len));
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
