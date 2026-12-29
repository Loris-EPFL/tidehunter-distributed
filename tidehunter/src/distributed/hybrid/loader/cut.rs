//! The cut fronts shared by publication, the loader, the flusher and the
//! snapshot pass: lock-free cut cells, held latches and the value-byte counter.

use crate::distributed::types::BatchVersion;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// A cut cell with lock-free reads.
///
/// The cut fields are the plan's 16 B `(epoch, sequence)` pair; the marker and
/// writer flag are control state. The marker is `u64`, so ABA needs 2^63
/// updates. `get` has no backoff beyond `spin_loop`: the writer owns the cell
/// for exactly two field stores, so yielding would only add put-path latency.
#[derive(Debug)]
pub(super) struct CutCell {
    /// Even when stable, odd while a writer is publishing. Bumped by two on
    /// every store.
    pub(super) sequence_marker: AtomicU64,
    epoch: AtomicU64,
    sequence: AtomicU64,
    /// Writer exclusion. Readers never take it.
    writer: AtomicBool,
}

/// Releases the writer lock even if the critical section panics.
pub(super) struct WriterGuard<'a>(&'a CutCell);

impl Drop for WriterGuard<'_> {
    fn drop(&mut self) {
        // Release: the published fields are visible before the lock is free.
        self.0.writer.store(false, Ordering::Release);
    }
}

impl CutCell {
    pub(super) const fn new(initial: BatchVersion) -> Self {
        Self {
            sequence_marker: AtomicU64::new(0),
            epoch: AtomicU64::new(initial.epoch),
            sequence: AtomicU64::new(initial.sequence),
            writer: AtomicBool::new(false),
        }
    }

    pub(super) fn get(&self) -> BatchVersion {
        loop {
            let before = self.sequence_marker.load(Ordering::Acquire);
            if before & 1 == 0 {
                // Order the field loads after the marker load (seqlock
                // reader barrier); pairs with the writer's releasing fence
                // before its field stores.
                std::sync::atomic::fence(Ordering::Acquire);
                let epoch = self.epoch.load(Ordering::Relaxed);
                let sequence = self.sequence.load(Ordering::Relaxed);
                std::sync::atomic::fence(Ordering::Acquire);
                // `Acquire` pairs with the writer's releasing store: a stable
                // marker means both fields were loaded from one publication.
                if self.sequence_marker.load(Ordering::Acquire) == before {
                    return BatchVersion { epoch, sequence };
                }
            }
            std::hint::spin_loop();
        }
    }

    /// Publishes `cut`. The caller must hold the writer lock.
    fn write_locked(&self, cut: BatchVersion) {
        self.write_with_marker(cut, || {});
    }

    pub(super) fn write_with_marker(&self, cut: BatchVersion, between: impl FnOnce()) {
        // Odd marker: readers retry while the fields change.
        self.sequence_marker.fetch_add(1, Ordering::Relaxed);
        // Release fence: the field stores below cannot become visible before
        // the odd marker (seqlock writer barrier).
        std::sync::atomic::fence(Ordering::Release);
        between();
        self.epoch.store(cut.epoch, Ordering::Relaxed);
        self.sequence.store(cut.sequence, Ordering::Relaxed);
        // Even, with release: readers that observe it also observe the fields.
        self.sequence_marker.fetch_add(1, Ordering::Release);
    }

    pub(super) fn lock_writer(&self) -> WriterGuard<'_> {
        while self.writer.swap(true, Ordering::Acquire) {
            std::hint::spin_loop();
        }
        WriterGuard(self)
    }

    /// Monotone max update; returns whether the cut advanced.
    pub(super) fn advance(&self, cut: BatchVersion) -> bool {
        if cut <= self.get() {
            return false;
        }
        let _guard = self.lock_writer();
        let current = BatchVersion {
            epoch: self.epoch.load(Ordering::Relaxed),
            sequence: self.sequence.load(Ordering::Relaxed),
        };
        let advanced = cut > current;
        if advanced {
            self.write_locked(cut);
        }
        advanced
    }

    /// Non-monotone replacement, used only by the latch mirror where releasing
    /// a checkpoint raises the effective minimum.
    pub(super) fn store(&self, cut: BatchVersion) {
        let _guard = self.lock_writer();
        self.write_locked(cut);
    }
}

macro_rules! cut_front {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug)]
        pub(crate) struct $name(CutCell);

        impl $name {
            pub(crate) const fn new(initial: BatchVersion) -> Self {
                Self(CutCell::new(initial))
            }

            pub(crate) fn get(&self) -> BatchVersion {
                self.0.get()
            }

            pub(crate) fn advance(&self, cut: BatchVersion) -> bool {
                self.0.advance(cut)
            }
        }
    };
}

cut_front! {
    /// A monotone cut, such as the `DropCells` floor.
    CutFront
}

cut_front! {
    /// Contiguous index-applied cut: every published batch below it is fully
    /// inserted into `LargeTable`; gaps from discarded groups are skipped.
    AppliedFront
}

cut_front! {
    /// Publication watermark: every batch below it is visible.
    PublishedFront
}

/// Held checkpoint cuts (plan invariant I6).
///
/// A read served from a cut must keep that cut answerable, so promotion may
/// not pass it. `pin` is called when a checkpoint or iterator view is created
/// (cold path); `Loader::last_processed` reads the mirror lock-free on every
/// index insert.
#[derive(Debug)]
pub(crate) struct CutLatches {
    state: Mutex<LatchState>,
    /// Mirror of `state.held.values().min()`, or `NO_LATCH` when nothing is
    /// held; read lock-free through the seqlock (`CutCell::get`).
    min: CutCell,
}

/// "No latch is held", a value no real cut can take (a version's epoch is a
/// fencing generation, far below `u64::MAX`).
const NO_LATCH: BatchVersion = BatchVersion {
    epoch: u64::MAX,
    sequence: u64::MAX,
};

#[derive(Debug, Default)]
struct LatchState {
    next_id: u64,
    /// Held cut and the published value-byte position when it was pinned.
    /// The byte position is what a flush cut clamped to this latch stamps;
    /// using the live counter instead would make a cell flushed under a long
    /// held latch look freshly flushed for a whole extra unload window.
    held: BTreeMap<u64, (BatchVersion, u64)>,
}

impl CutLatches {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(LatchState::default()),
            min: CutCell::new(NO_LATCH),
        })
    }

    /// Pins `cut` and the value-byte position `bytes` at the pin, until the
    /// returned latch is dropped.
    pub(crate) fn pin(self: &Arc<Self>, cut: BatchVersion, bytes: u64) -> CutLatch {
        let mut state = self.state.lock();
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        state.held.insert(id, (cut, bytes));
        self.publish_min(&state);
        CutLatch {
            id,
            latches: Arc::clone(self),
        }
    }

    /// `None` when no latch is held; otherwise the lowest held cut.
    pub(crate) fn min_held(&self) -> Option<BatchVersion> {
        // The reader half of the pair documented at `publish_min`: it runs after
        // the caller's loads of `applied` and `durable`.
        std::sync::atomic::fence(Ordering::SeqCst);
        let min = self.min.get();
        (min != NO_LATCH).then_some(min)
    }

    /// The lowest held cut and the value-byte position captured when it was
    /// pinned. Cold: only a flush that stamps its cut's cadence reads it.
    pub(crate) fn min_held_with_bytes(&self) -> Option<(BatchVersion, u64)> {
        // No latch: the usual case of a per-cell flush walk, without the mutex.
        // `min_held` fences as `publish_min` requires, so it misses a latch only
        // when the pin's sample is at or above the caller's frontier loads.
        self.min_held()?;
        let state = self.state.lock();
        state
            .held
            .values()
            .min_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)))
            .copied()
    }

    fn release(&self, id: u64) {
        let mut state = self.state.lock();
        state.held.remove(&id);
        self.publish_min(&state);
    }

    fn publish_min(&self, state: &LatchState) {
        // Lock order: `state` then the cut-cell writer. Readers take neither.
        // "No latch" is a sentinel inside the same seqlocked cell as the minimum,
        // so a reader's single consistent read can never pair a stale count with
        // a new minimum (two separate loads could, in either store order). A
        // latch at NONE stays representable: NONE != NO_LATCH.
        let min = state
            .held
            .values()
            .map(|(cut, _)| *cut)
            .min()
            .unwrap_or(NO_LATCH);
        self.min.store(min);
        // SeqCst fence, the writer half of a store-then-load pair (Dekker): a
        // pin stores its latch here and then samples the publication watermark,
        // while a flusher reads `applied`/`durable` and then the latch mirror
        // (`min_held`, which fences the same way). With a SeqCst fence on both
        // sides at least one of them observes the other: either the flusher sees
        // the latch and clamps, or the pin's sample is at or above everything
        // the flusher read. Release/Acquire alone permits both to miss (store
        // buffering), which is the race the NONE latch exists to close. Main's
        // decision: not a documented architecture assumption.
        std::sync::atomic::fence(Ordering::SeqCst);
    }
}

/// A held cut. Dropping it releases the clamp.
#[derive(Debug)]
pub(crate) struct CutLatch {
    id: u64,
    latches: Arc<CutLatches>,
}

impl Drop for CutLatch {
    fn drop(&mut self) {
        self.latches.release(self.id);
    }
}

/// Monotone publication byte counter.
///
/// `current = Σ per-stream owner tails`; publication advances it with the
/// value bytes it just published. The byte cadence uses it only for pacing
/// (root trigger and staleness); it never decides what is durable or what the
/// index may flush.
#[derive(Debug)]
pub(crate) struct ValueBytes {
    current: AtomicU64,
}

impl ValueBytes {
    pub(crate) const fn new(initial: u64) -> Self {
        Self {
            current: AtomicU64::new(initial),
        }
    }

    pub(crate) fn get(&self) -> u64 {
        self.current.load(Ordering::Acquire)
    }

    /// Adds published value bytes; returns the previous value.
    pub(crate) fn add(&self, bytes: u64) -> u64 {
        self.current.fetch_add(bytes, Ordering::AcqRel)
    }
}

/// The cut sources one hybrid database shares between publication, the loader,
/// the flusher and the snapshot pass.
#[derive(Clone, Debug)]
pub(crate) struct CutSources {
    applied: Arc<AppliedFront>,
    published: Arc<PublishedFront>,
    latches: Arc<CutLatches>,
    bytes: Arc<ValueBytes>,
    epoch: u64,
}

impl CutSources {
    /// A fresh serving epoch. All cuts start at `(epoch, 0)`, below every real
    /// batch of the epoch.
    pub(crate) fn new(epoch: u64) -> Self {
        debug_assert!(epoch != 0, "epoch 0 is the reserved NONE cut");
        let start = BatchVersion { epoch, sequence: 0 };
        Self {
            applied: Arc::new(AppliedFront::new(start)),
            published: Arc::new(PublishedFront::new(start)),
            latches: CutLatches::new(),
            bytes: Arc::new(ValueBytes::new(0)),
            epoch,
        }
    }

    /// The serving fencing generation this open runs under.
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Contiguous index-applied cut (cold path: publication completion).
    pub(crate) fn set_applied(&self, cut: BatchVersion) {
        self.applied.advance(cut);
    }

    /// Publication watermark (publication path).
    pub(crate) fn set_published(&self, cut: BatchVersion) {
        self.published.advance(cut);
    }

    /// Publication advances the value-byte counter by the bytes it published.
    pub(crate) fn add_bytes(&self, bytes: u64) {
        self.bytes.add(bytes);
    }

    /// Pins a cut for a read view (plan invariant I6), recording the published
    /// value-byte position at the pin for cadence stamping.
    ///
    /// Approximation (I2b): a version cut has no intrinsic byte position, so
    /// the recorded counter is the live published bytes at pin time. It can
    /// include bytes published above the pinned cut while durable/applied
    /// lags; that over-stamp is bounded by the publication/durable lag at pin
    /// time (at Sui's settings about a fragment window plus the in-flight
    /// pending window) and is accounted for in the resident-memory bound.
    pub(crate) fn pin_cut(&self, cut: BatchVersion) -> CutLatch {
        self.latches.pin(cut, self.bytes.get())
    }

    pub(crate) fn applied(&self) -> BatchVersion {
        self.applied.get()
    }

    pub(crate) fn published(&self) -> BatchVersion {
        self.published.get()
    }

    pub(crate) fn lowest_held(&self) -> Option<BatchVersion> {
        self.latches.min_held()
    }

    /// The lowest held cut and its pin-time value-byte position.
    pub(crate) fn lowest_held_with_bytes(&self) -> Option<(BatchVersion, u64)> {
        self.latches.min_held_with_bytes()
    }

    /// Cold combined read of the flush frontier and the value-byte position to
    /// stamp with it: `min(applied, lowest held latch)` and, when that
    /// cut is the held latch, the byte counter captured when the latch was
    /// pinned. One consistent latch snapshot; hot `last_processed()` stays
    /// lock-free.
    ///
    /// Approximation (I2b): a version cut has no intrinsic byte position. A
    /// latch's pin byte count is the published counter at pin time, so it can
    /// include published bytes above the cut while the applied cut lags; when
    /// no latch clamps the composed cut the live counter is used. The
    /// over-stamp is bounded by the publication lag at pin time and must be
    /// included in the resident-memory bound.
    pub(crate) fn last_processed_with_bytes(&self) -> (BatchVersion, u64) {
        let applied = self.applied();
        // Its `min_held` fence keeps the latch read after the load above.
        let held = self.latches.min_held_with_bytes();
        let cut = compose_last_processed(applied, held.map(|(cut, _)| cut));
        let bytes = match held {
            Some((held_cut, held_bytes)) if held_cut == cut => held_bytes,
            _ => self.bytes.get(),
        };
        (cut, bytes)
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes.get()
    }
}

/// `min(applied, lowest held latch)` (plan invariant I2/I6).
pub(crate) fn compose_last_processed(
    applied: BatchVersion,
    held: Option<BatchVersion>,
) -> BatchVersion {
    held.map_or(applied, |held| applied.min(held))
}

/// The monotone stored target (Amendment 9).
///
/// The stored target is `max(previous, min(applied, lowest held
/// latch))`, where `previous` is the cut the stored control region names
/// (`HybridTable::stored_cut`), not the head of the live index: a held
/// checkpoint taken below the region cut must never lower what the last
/// snapshot already persisted. An unchanged target makes the store a no-op
/// (the previous region and `replay_from` are kept).
pub(crate) fn next_stored_target(
    previous: BatchVersion,
    applied: BatchVersion,
    held: Option<BatchVersion>,
) -> BatchVersion {
    previous.max(compose_last_processed(applied, held))
}
