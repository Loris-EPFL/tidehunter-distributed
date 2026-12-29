//! What the owner workers publish about their streams' allocations, from which a
//! snapshot takes each stream's replay start.

use crate::distributed::hybrid::region::StreamFront;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

/// Sentinel for an unset offset: an empty stream's front.
pub(crate) const UNSET_OFFSET: u64 = u64::MAX;

/// Per-stream allocation queue capacity for one snapshot interval.
///
/// The queue spans the whole snapshot interval (there is no continuous
/// drain), so the capacity is `ceil(snapshot_written_bytes /
/// min_batch_frame_bytes) + margin`: at Sui's 8 GiB root cadence and a ~20 KB
/// batch frame that is ≈4.2×10^5 extents ≈ 9.6 MB per stream, ≈154 MB at 16
/// owners. If the coordinator memory budget does not allow it, lower the
/// hybrid's `snapshot_written_bytes`. A queue holds at most half of this and at
/// most 65,536 entries (`ExtentQueue`): past that, an entry is a run of
/// neighbouring batches and the stored replay start less exact, by one run.
pub(crate) fn allocation_capacity(
    snapshot_written_bytes: u64,
    min_batch_frame_bytes: u64,
    margin: usize,
) -> NonZeroUsize {
    debug_assert!(min_batch_frame_bytes > 0, "a frame is at least one byte");
    let extents = snapshot_written_bytes.div_ceil(min_batch_frame_bytes.max(1));
    let capacity = extents.saturating_add(margin as u64);
    NonZeroUsize::new(capacity.min(usize::MAX as u64) as usize).unwrap_or(NonZeroUsize::MIN)
}

/// One stream's published allocation watermarks.
///
/// Only the owner worker writes these atomics; the snapshot reads them. The
/// extent queue and its `drain_to(target)` are worker-local in S7, not here. `front` is the minimum
/// outstanding offset, or [`UNSET_OFFSET`] when nothing is outstanding; `tail`
/// is the highest published end; `outstanding` is metrics/evidence only and is
/// not part of the reader's gate.
#[derive(Debug)]
pub(super) struct StreamState {
    /// Published partition id; initialised to the dense slot index and
    /// replaced by `publish_partition` with the real owner id.
    partition: AtomicU32,
    pub(super) front: AtomicU64,
    pub(super) tail: AtomicU64,
    pub(super) outstanding: AtomicU32,
    /// Fencing generation of this stream (immutable while serving).
    generation: AtomicU64,
}

impl StreamState {
    fn new(partition: u32) -> Self {
        Self {
            partition: AtomicU32::new(partition),
            front: AtomicU64::new(UNSET_OFFSET),
            tail: AtomicU64::new(0),
            outstanding: AtomicU32::new(0),
            generation: AtomicU64::new(0),
        }
    }
}

/// The publish-side allocation view shared by the owner workers and the
/// snapshot pass.
///
/// `fronts()` is `min(front, tail)` per stream. Independent atomic stores are
/// safe: the reader takes `tail` first, so a tail load that observes a new
/// reservation is followed by a load that observes its front store (the worker
/// stores front before tail); an older/stale front only makes the result older, never newer. `outstanding` is not a gate: a
/// stale zero with a new tail would return the tail above an allocated but
/// unapplied extent.
#[derive(Debug)]
pub(crate) struct AllocationView {
    streams: Box<[StreamState]>,
}

impl AllocationView {
    /// `streams` is the number of dense partition streams at open.
    pub(crate) fn new(streams: usize) -> Self {
        assert!(
            streams <= u32::MAX as usize,
            "more allocation streams than partitions can represent",
        );
        Self {
            streams: (0..streams)
                .map(|index| StreamState::new(u32::try_from(index).unwrap_or(u32::MAX)))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        }
    }

    pub(crate) fn streams(&self) -> usize {
        self.streams.len()
    }

    /// Summed byte tail of the serving streams: the value-WAL position
    /// analogue for the hybrid's byte cadence. Read only by the snapshot
    /// thread; `Acquire` pairs with the worker's `Release` tail store.
    pub(crate) fn tail_bytes(&self) -> u64 {
        self.streams.iter().fold(0u64, |sum, stream| {
            sum.saturating_add(stream.tail.load(Ordering::Acquire))
        })
    }

    /// Publishes the highest written end. The worker is the sole writer, so
    /// an absolute store is enough; `Release` orders it after the front store
    /// a reader relies on.
    pub(crate) fn publish_tail(&self, stream: u32, end: u64) {
        self.state(stream).tail.store(end, Ordering::Release);
    }

    /// Publishes the minimum outstanding offset, or `None` when empty.
    pub(crate) fn publish_front(&self, stream: u32, front: Option<u64>) {
        self.state(stream)
            .front
            .store(front.unwrap_or(UNSET_OFFSET), Ordering::Release);
    }

    /// Publishes the queue length for evidence (not a correctness gate).
    pub(crate) fn publish_outstanding(&self, stream: u32, outstanding: u32) {
        self.state(stream)
            .outstanding
            .store(outstanding, Ordering::Release);
    }

    /// Publishes the owner fencing generation of this stream.
    pub(crate) fn publish_generation(&self, stream: u32, generation: u64) {
        self.state(stream)
            .generation
            .store(generation, Ordering::Release);
    }

    /// Publishes the real owner partition id of this stream (the dense slot
    /// index is only the initial value; partition ids are arbitrary `u32`s).
    pub(crate) fn publish_partition(&self, stream: u32, partition: u32) {
        self.state(stream)
            .partition
            .store(partition, Ordering::Release);
    }

    /// The per-stream replay table for a snapshot (plan invariant I3/I4).
    ///
    /// Caller contract: `front` is [`UNSET_OFFSET`] **iff** the worker's queue
    /// is empty. Under that contract `min(front, tail) <=` every unrepresented
    /// offset. If the caller publishes an unset front while its queue is
    /// non-empty, the minimum degenerates to the tail and can skip an unapplied
    /// extent; the `ExtentQueue` must never do that.
    pub(crate) fn fronts(&self) -> Vec<StreamFront> {
        self.streams
            .iter()
            .map(|stream| {
                // Tail first: a new tail means the worker's preceding front
                // store is visible. An older front only widens replay.
                let tail = stream.tail.load(Ordering::Acquire);
                let front = stream.front.load(Ordering::Acquire);
                let generation = stream.generation.load(Ordering::Acquire);
                let partition = stream.partition.load(Ordering::Acquire);
                // `synced_end` is set by the store (`bounded_fronts`).
                StreamFront {
                    partition,
                    generation,
                    replay_from: front.min(tail),
                    synced_end: 0,
                }
            })
            .collect()
    }

    pub(super) fn state(&self, stream: u32) -> &StreamState {
        &self.streams[stream as usize]
    }
}
