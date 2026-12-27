//! Worker-local per-stream extent queue behind the native index's replay table.
//!
//! The coordinator's index loader needs one number per owner stream (plan
//! invariant I3/I4): the owner byte offset at which recovery must start
//! replaying that stream. That is the oldest *allocated* extent the index has not
//! represented yet, or the stream tail when none is outstanding.
//!
//! Ownership: exactly one owner worker appends this stream's frames, so it alone
//! owns the queue, its cap accounting and the drain; the snapshot thread only
//! reads the atomics in [`AllocationView`]. There is no lock and no shared
//! collection.
//!
//! Ordering (`AllocationView::fronts` takes `tail` first, then `front`, both
//! `Acquire`): a new `tail` is published only after the `front` store a reader
//! needs (`Release`), so a snapshot that observes the new tail also observes a
//! start at or below the extent just reserved — it can therefore never step over
//! an allocated batch. `outstanding` is evidence only and never gates the result.
//!
//! Drain: a snapshot sends one `DrainTo(stored_target)` per real store (never on
//! the write path). Every batch strictly below the target is represented by the
//! region that store writes, so its extent no longer needs replay; the head left
//! behind therefore has a version `>= target` by construction.
//!
//! Cap: the queue never forgets an extent. An entry is a run of neighbouring
//! batches, with the start of its oldest and its highest version. A new batch
//! joins the newest run while that holds fewer than `span` batches. When the
//! queue is full, each pair of neighbouring runs becomes one and `span`
//! doubles, so that new runs are as large as the merged ones; a drain that
//! leaves it under half full halves `span`. The stored start is that of the
//! first run a cut does not cover, so it lags the cut by at most one run: about
//! twice the most batches queued since that run was made, over the number of
//! entries.
//!
//! New runs must be as large as the old ones. Folding everything past the cap
//! into the newest entry leaves one run that no cut passes while writes go on,
//! and merging the oldest runs again and again grows the first one faster than
//! a cut that trails far behind the writes.
//!
//! A pass over a full queue is in place and rare: the next one needs half the
//! entries filled again, each with `span` batches.

use crate::distributed::hybrid::loader::AllocationView;
use crate::distributed::types::BatchVersion;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// The most entries of one queue: a pass over a full one stays short, and the
/// lag of one run small against the queued batches.
const MAX_ENTRIES: usize = 1 << 16;

/// One queue entry: the member frames of a run of neighbouring batches in this
/// stream's value WAL. `offset` is the start of the first, `version` the highest
/// of them and `batches` their count. The queue's tail carries the end.
#[derive(Clone, Copy, Debug)]
struct Extent {
    version: BatchVersion,
    offset: u64,
    batches: u64,
}

/// One owner worker's offset-ordered allocation queue.
pub(super) struct ExtentQueue {
    view: Arc<AllocationView>,
    stream: u32,
    /// Hard bound on the entries, at least two: half of the capacity sized from
    /// the snapshot interval by
    /// [`crate::distributed::hybrid::loader::allocation_capacity`], and at most
    /// [`MAX_ENTRIES`]. A run costs replay precision, never a loss.
    limit: usize,
    /// The batches a new run takes before the next one is opened.
    span: u64,
    /// Runs not yet below a drained target, in offset order.
    pending: VecDeque<Extent>,
    cap_hits: u64,
}

impl ExtentQueue {
    /// Opens an empty queue for one dense partition stream.
    ///
    /// `partition` is the owner's real partition id (not this dense slot index)
    /// and `generation` its fencing generation: both are immutable while the
    /// epoch serves, so they are published once here and every later `fronts()`
    /// carries them. A stored replay table must name the owner, not a slot.
    ///
    /// The queue grows to its cap only when the index falls a whole snapshot
    /// interval behind, so an idle owner holds no capacity at all.
    pub(super) fn new(
        view: Arc<AllocationView>,
        stream: u32,
        partition: u32,
        generation: u64,
        capacity: NonZeroUsize,
    ) -> Self {
        debug_assert!(
            (stream as usize) < view.streams(),
            "stream {stream} is not in the allocation view",
        );
        view.publish_partition(stream, partition);
        view.publish_generation(stream, generation);
        Self {
            view,
            stream,
            limit: (capacity.get() / 2).clamp(2, MAX_ENTRIES),
            span: 1,
            pending: VecDeque::new(),
            cap_hits: 0,
        }
    }

    /// Records one allocated batch extent, in the order the frames were written.
    ///
    /// `version` is the batch's logical version and `[offset, end)` its member
    /// frame in the owner's value WAL. The tail describes the bytes that exist,
    /// so it moves even when the queue is at its cap.
    pub(super) fn reserve(&mut self, version: BatchVersion, offset: u64, end: u64) {
        // Frames are recorded in the order the owner wrote them: the head is
        // the lowest start, and a run keeps the start of its first extent.
        debug_assert!(self.pending.back().is_none_or(|last| last.offset < offset));
        let was_empty = self.pending.is_empty();
        if !self.join(version) {
            if self.pending.len() >= self.limit {
                self.compact();
            }
            // After a pass the newest run has room if it was the odd one out.
            if !self.join(version) {
                self.pending.push_back(Extent {
                    version,
                    offset,
                    batches: 1,
                });
            }
        }
        // Publish the start before the end: a reader that sees the new tail must
        // also see this store. Without it `fronts()` would narrow to the tail
        // above this extent when the queue was empty. The head of a non-empty
        // queue does not change here: a run keeps its first start.
        if was_empty {
            self.publish_head();
        }
        self.view
            .publish_outstanding(self.stream, len_u32(self.pending.len()));
        self.view.publish_tail(self.stream, end);
    }

    /// Adds a batch to the newest run, if that has room.
    fn join(&mut self, version: BatchVersion) -> bool {
        match self.pending.back_mut() {
            Some(run) if run.batches < self.span => {
                run.version = run.version.max(version);
                run.batches += 1;
                true
            }
            _ => false,
        }
    }

    /// Makes one run of each pair of neighbours, oldest first and in place; an
    /// odd one out stays as it is.
    fn compact(&mut self) {
        let len = self.pending.len();
        for kept in 0..len.div_ceil(2) {
            let mut run = self.pending[2 * kept];
            if let Some(newer) = self.pending.get(2 * kept + 1) {
                run.version = run.version.max(newer.version);
                run.batches += newer.batches;
            }
            self.pending[kept] = run;
        }
        self.pending.truncate(len.div_ceil(2));
        self.span *= 2;
        self.cap_hits += 1;
    }

    /// Drops every queued extent strictly below the snapshot's stored target.
    ///
    /// The caller has already reserved every extent the writer allocated, and the
    /// target is the cut the region being written records, so each dropped extent
    /// is represented by that region. A run is dropped only when its highest
    /// version is below the target.
    pub(super) fn drain_to(&mut self, target: BatchVersion) {
        let mut drained = false;
        while self
            .pending
            .front()
            .is_some_and(|head| head.version < target)
        {
            self.pending.pop_front();
            drained = true;
        }
        if drained {
            if self.pending.is_empty() {
                self.span = 1;
            } else if self.pending.len() < self.limit / 2 {
                self.span = (self.span / 2).max(1);
            }
            self.publish_head();
            self.view
                .publish_outstanding(self.stream, len_u32(self.pending.len()));
        }
    }

    /// Republishes the start from the queue itself, so "`front` is UNSET if and
    /// only if the queue is empty" cannot drift from `pending`. With that
    /// invariant `fronts()` = `min(front, tail)` is always at or
    /// below every extent the published cut does not represent.
    fn publish_head(&self) {
        self.view
            .publish_front(self.stream, self.pending.front().map(|head| head.offset));
    }

    /// Passes over a full queue since open. Sustained growth is a finding for
    /// the capacity report, never a correctness issue.
    pub(super) fn cap_hits(&self) -> u64 {
        self.cap_hits
    }

    /// Queued entries.
    #[cfg(test)]
    pub(super) fn queued(&self) -> usize {
        self.pending.len()
    }

    /// The start offsets of the queued entries, oldest first.
    #[cfg(test)]
    pub(super) fn starts(&self) -> Vec<u64> {
        self.pending.iter().map(|entry| entry.offset).collect()
    }
}

/// Saturating `u32` count for the evidence atomic; a queue never holds more than
/// `usize::MAX` extents in practice, and the value is diagnostics only.
fn len_u32(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests;
