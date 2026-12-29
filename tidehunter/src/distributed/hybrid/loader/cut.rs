//! The cut fronts shared by publication, the loader, the flusher and the
//! snapshot pass: lock-free cut cells, held latches and the value-byte counter.

use crate::distributed::types::BatchVersion;
use parking_lot::{Mutex, MutexGuard};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Reads a [`CutCell::get`] attempts before it waits for the writer.
const READ_SPINS: u32 = 64;

/// A cut cell with lock-free reads.
///
/// The cut is the `(epoch, sequence)` pair; the marker is control state. It is
/// `u64`, so ABA needs 2^63 updates. A writer owns the cell for two field
/// stores, so a reader spins; one that still finds the cell busy after
/// `READ_SPINS` attempts takes the writer lock, because the writer was then
/// preempted and spinning would only burn its core.
#[derive(Debug)]
pub(super) struct CutCell {
    /// Even when stable, odd while a writer is publishing. Bumped by two on
    /// every store.
    pub(super) sequence_marker: AtomicU64,
    epoch: AtomicU64,
    sequence: AtomicU64,
    /// Writer exclusion.
    writer: Mutex<()>,
}

impl CutCell {
    pub(super) const fn new(initial: BatchVersion) -> Self {
        Self {
            sequence_marker: AtomicU64::new(0),
            epoch: AtomicU64::new(initial.epoch),
            sequence: AtomicU64::new(initial.sequence),
            writer: Mutex::new(()),
        }
    }

    pub(super) fn get(&self) -> BatchVersion {
        for _ in 0..READ_SPINS {
            if let Some(cut) = self.try_get() {
                return cut;
            }
            std::hint::spin_loop();
        }
        // No writer is mid-store while this lock is held, and taking it
        // synchronizes with the last writer's unlock.
        let _writer = self.lock_writer();
        self.fields()
    }

    /// The cut, or `None` while a writer publishes.
    fn try_get(&self) -> Option<BatchVersion> {
        let before = self.sequence_marker.load(Ordering::Acquire);
        if before & 1 != 0 {
            return None;
        }
        // Order the field loads after the marker load (seqlock reader
        // barrier); pairs with the writer's releasing fence before its field
        // stores.
        std::sync::atomic::fence(Ordering::Acquire);
        let cut = self.fields();
        std::sync::atomic::fence(Ordering::Acquire);
        // `Acquire` pairs with the writer's releasing store: a stable marker
        // means both fields were loaded from one publication.
        (self.sequence_marker.load(Ordering::Acquire) == before).then_some(cut)
    }

    /// The two fields, consistent only between a marker check or under the
    /// writer lock.
    fn fields(&self) -> BatchVersion {
        BatchVersion {
            epoch: self.epoch.load(Ordering::Relaxed),
            sequence: self.sequence.load(Ordering::Relaxed),
        }
    }

    /// Publishes `cut`; the guard proves the writer lock is held.
    fn write_locked(&self, _writer: &MutexGuard<'_, ()>, cut: BatchVersion) {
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

    pub(super) fn lock_writer(&self) -> MutexGuard<'_, ()> {
        self.writer.lock()
    }

    /// Monotone max update; returns whether the cut advanced.
    pub(super) fn advance(&self, cut: BatchVersion) -> bool {
        if cut <= self.get() {
            return false;
        }
        let writer = self.lock_writer();
        let advanced = cut > self.fields();
        if advanced {
            self.write_locked(&writer, cut);
        }
        advanced
    }

    /// Non-monotone replacement, used only by the latch mirror where releasing
    /// a checkpoint raises the effective minimum.
    pub(super) fn store(&self, cut: BatchVersion) {
        let writer = self.lock_writer();
        self.write_locked(&writer, cut);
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

/// Held checkpoint cuts.
///
/// A read served from a cut must keep that cut answerable, so promotion may
/// not pass it. `pin` is called when a checkpoint or iterator view is created
/// (cold path); `Loader::last_processed` reads the mirror lock-free on every
/// index insert.
#[derive(Debug)]
pub(super) struct CutLatches {
    state: Mutex<LatchState>,
    /// Mirror of the lowest held cut, or `NO_LATCH` when nothing is held; read
    /// lock-free through the seqlock (`CutCell::get`).
    min: CutCell,
}

/// "No latch is held", a value no real cut can take (a version's epoch is a
/// fencing generation, far below `u64::MAX`).
const NO_LATCH: BatchVersion = BatchVersion {
    epoch: u64::MAX,
    sequence: u64::MAX,
};

/// A held cut, the published value-byte position when it was pinned and a
/// unique id. The byte position is what a flush cut clamped to this latch
/// stamps; the live counter instead would make a cell flushed under a long held
/// latch look freshly flushed for a whole extra unload window.
type LatchKey = (BatchVersion, u64, u64);

#[derive(Debug, Default)]
struct LatchState {
    next_id: u64,
    /// Ordered, so that the first key is the lowest cut.
    held: BTreeSet<LatchKey>,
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
        let key = (cut, bytes, state.next_id);
        state.next_id = state.next_id.wrapping_add(1);
        state.held.insert(key);
        self.publish_min(&state);
        CutLatch {
            key,
            latches: Arc::clone(self),
        }
    }

    /// `None` when no latch is held; otherwise the lowest held cut.
    pub(super) fn min_held(&self) -> Option<BatchVersion> {
        // The reader half of the pair documented at `publish_min`: it runs after
        // the caller's loads of `applied` and `durable`.
        std::sync::atomic::fence(Ordering::SeqCst);
        let min = self.min.get();
        (min != NO_LATCH).then_some(min)
    }

    /// The lowest held cut and the value-byte position captured when it was
    /// pinned. Cold: only a flush that stamps its cut's cadence reads it.
    fn min_held_with_bytes(&self) -> Option<(BatchVersion, u64)> {
        // No latch: the usual case of a per-cell flush walk, without the mutex.
        // `min_held` fences as `publish_min` requires, so it misses a latch only
        // when the pin's sample is at or above the caller's frontier loads.
        self.min_held()?;
        let state = self.state.lock();
        state.held.first().map(|&(cut, bytes, _)| (cut, bytes))
    }

    fn release(&self, key: &LatchKey) {
        let mut state = self.state.lock();
        state.held.remove(key);
        self.publish_min(&state);
    }

    fn publish_min(&self, state: &LatchState) {
        // Lock order: `state` then the cut-cell writer. Readers take neither.
        // "No latch" is a sentinel inside the same seqlocked cell as the minimum,
        // so a reader's single consistent read can never pair a stale count with
        // a new minimum (two separate loads could, in either store order). A
        // latch at NONE stays representable: NONE != NO_LATCH.
        let min = state.held.first().map_or(NO_LATCH, |&(cut, ..)| cut);
        self.min.store(min);
        // SeqCst fence, the writer half of a store-then-load pair (Dekker): a
        // pin stores its latch here and then samples the publication watermark,
        // while a flusher reads `applied`/`durable` and then the latch mirror
        // (`min_held`, which fences the same way). With a SeqCst fence on both
        // sides at least one of them observes the other: either the flusher sees
        // the latch and clamps, or the pin's sample is at or above everything
        // the flusher read. Release/Acquire alone permits both to miss (store
        // buffering), which is the race the NONE latch exists to close.
        std::sync::atomic::fence(Ordering::SeqCst);
    }
}

/// A held cut. Dropping it releases the clamp.
#[derive(Debug)]
pub(crate) struct CutLatch {
    key: LatchKey,
    latches: Arc<CutLatches>,
}

impl Drop for CutLatch {
    fn drop(&mut self) {
        self.latches.release(&self.key);
    }
}

/// Monotone publication byte counter.
///
/// `current = Σ per-stream owner tails`; publication advances it with the
/// value bytes it just published. The byte cadence uses it only for pacing
/// (root trigger and staleness); it never decides what is durable or what the
/// index may flush.
#[derive(Debug)]
pub(super) struct ValueBytes {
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

    /// Pins a cut for a read view, recording the published value-byte position
    /// at the pin for cadence stamping.
    ///
    /// Approximation: a version cut has no intrinsic byte position, so
    /// the recorded counter is the live published bytes at pin time. It can
    /// include bytes published above the pinned cut while durable/applied
    /// lags; that over-stamp is bounded by the publication/durable lag at pin
    /// time (at the default settings about a fragment window plus the in-flight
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
    pub(super) fn lowest_held_with_bytes(&self) -> Option<(BatchVersion, u64)> {
        self.latches.min_held_with_bytes()
    }

    /// Cold combined read of the flush frontier and the value-byte position to
    /// stamp with it: `min(applied, lowest held latch)` and, when that
    /// cut is the held latch, the byte counter captured when the latch was
    /// pinned. One consistent latch snapshot; hot `last_processed()` stays
    /// lock-free.
    ///
    /// Approximation: a version cut has no intrinsic byte position. A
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

/// `min(applied, lowest held latch)`.
pub(super) fn compose_last_processed(
    applied: BatchVersion,
    held: Option<BatchVersion>,
) -> BatchVersion {
    held.map_or(applied, |held| applied.min(held))
}

/// The monotone stored target.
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
