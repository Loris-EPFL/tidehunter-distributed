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
//! Cap: the queue never forgets an extent. When it is full, a new extent is
//! folded into the newest entry, which then stands for a run of extents with the
//! start of its first one and the highest version. A drain that pops an older entry
//! makes room, and the next reservation opens a new entry, so the run closes and
//! is popped once the target passes its highest version. A floor that only rose
//! with the newest dropped version would never release under continuous writes
//! and would keep every value-WAL file from being retired.

use crate::distributed::hybrid::loader::AllocationView;
use crate::distributed::types::BatchVersion;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// One queue entry: the member frame of one batch in this stream's value WAL, or
/// at the cap a run of them. `offset` is the start of the run and `version` its
/// highest batch. The queue's tail carries the end.
#[derive(Clone, Copy, Debug)]
struct Extent {
    version: BatchVersion,
    offset: u64,
}

/// One owner worker's offset-ordered allocation queue.
pub(super) struct ExtentQueue {
    view: Arc<AllocationView>,
    stream: u32,
    /// Hard bound on `pending.len()`, at least two (a run at the back must be
    /// able to close behind an older head). Sized from the snapshot interval by
    /// [`crate::distributed::hybrid::loader::allocation_capacity`]: the queue
    /// spans one store interval counted in 4 KiB frames, while an entry is one
    /// batch, so small packed batches can reach the cap without the index being
    /// behind; a cap hit costs replay precision, never a loss.
    capacity: usize,
    /// Extents not yet below a drained target, in offset order.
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
            capacity: capacity.get().max(2),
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
        let full = self.pending.len() >= self.capacity;
        match self.pending.back_mut() {
            Some(run) if full => {
                run.version = run.version.max(version);
                self.cap_hits += 1;
            }
            _ => self.pending.push_back(Extent { version, offset }),
        }
        // Publish the start before the end: a reader that sees the new tail must
        // also see this store. Without it `fronts()` would narrow to the tail
        // above this extent when the queue was empty. The head of a non-empty
        // queue does not change here.
        if was_empty {
            self.publish_head();
        }
        self.view
            .publish_outstanding(self.stream, len_u32(self.pending.len()));
        self.view.publish_tail(self.stream, end);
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

    /// Extents folded into a run at the cap since open. Sustained growth is a
    /// finding for the capacity report, never a correctness issue.
    pub(super) fn cap_hits(&self) -> u64 {
        self.cap_hits
    }

    /// Queued extents; the metrics variant of `pending.len()`.
    #[cfg(test)]
    pub(super) fn queued(&self) -> usize {
        self.pending.len()
    }
}

/// Saturating `u32` count for the evidence atomic; a queue never holds more than
/// `usize::MAX` extents in practice, and the value is diagnostics only.
fn len_u32(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests;
