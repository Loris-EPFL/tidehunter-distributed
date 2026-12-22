//! Always-on evidence for every lock on the distributed hot paths.
//!
//! The publisher mutex had a wait/hold/contention split first (`stall.rs`);
//! this module gives the remaining template locks the same five numbers so a
//! campaign can rank them instead of inferring their cost:
//!
//! * `lock_<name>_acquisitions` — every acquisition, one relaxed `fetch_add` on
//!   the acquiring thread's shard.
//! * `lock_<name>_contended` — acquisitions whose `try_lock` (or `try_read` /
//!   `try_write`) failed. Counted *before* the caller blocks, so a waiter is
//!   visible while it waits.
//! * `lock_<name>_wait_ns` — the blocking interval of those acquisitions only.
//! * `lock_<name>_hold_ns` / `lock_<name>_hold_samples` — one clocked hold per
//!   acquisition for the cold and short classes, every 64th for the classes
//!   that every operation takes (see [`LockClass::hold_stride`]), so the sampled
//!   mean is the reported hold. Every contended acquisition is timed whatever
//!   its stride.
//!
//! Cost, per acquisition: one relaxed increment on the acquiring thread's
//! shard of the class (`SHARDS` lines, so cores at the same lock never write
//! one line), one clock read on the slow path only, and one clock read when the
//! acquisition is sampled for its hold. A state that parks on a condition
//! records its acquisition and wait through [`mutex_lock_parking`] and no hold:
//! the parked interval is a condition wait, not a hold.
//!
//! The counters are process-global and cumulative for the life of the process.
//! They are evidence only: no counter changes a decision, every counter is
//! `Relaxed` (independent statistics, no data is published through them), and
//! a snapshot is weakly consistent while locks are held.
//!
//! This module never adds a lock: the snapshot reads the same relaxed atomics
//! the acquisition path writes.

// The hybrid row shards live on the native route, so this module is compiled in
// every build; the read-path and write_core classes exist only in the
// distributed build, and a native build has no site that constructs them.
#![cfg_attr(not(feature = "experimental-distributed"), allow(dead_code))]

use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use rayon::iter::ParallelIterator;
use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde::ser::{Serialize, SerializeMap, Serializer};
use std::cell::Cell;
use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// One instrumented lock class, its exported name suffix and the number of
/// acquisitions between hold samples (`1` times every hold).
///
/// The stride follows the cost of the clock, not the importance of the lock:
/// a timed hold is two clock reads and two writes of words all threads share.
/// The per-lane and per-owner read-path locks, the hybrid row shards and the
/// write-path locks (Sui gate, admission, sequencer slot, owner queue) are
/// taken on every operation, so their holds are sampled.
macro_rules! lock_classes {
    ($($(#[$attr:meta])* $variant:ident => $name:literal; $stride:literal),+ $(,)?) => {
        /// One instrumented lock, named after the structure it guards.
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub(crate) enum LockClass {
            $($(#[$attr])* $variant,)+
        }

        impl LockClass {
            /// Every class, in discriminant order, so `index` is the array slot.
            pub(crate) const ALL: [Self; lock_classes!(@count $($variant)+)] = [$(Self::$variant,)+];

            pub(crate) const fn index(self) -> usize {
                self as usize
            }

            /// The five exported names, in acquisition/wait/hold order.
            pub(crate) const fn fields(self) -> [&'static str; Self::PARTS] {
                match self {
                    $(Self::$variant => [
                        concat!("lock_", $name, "_acquisitions"),
                        concat!("lock_", $name, "_contended"),
                        concat!("lock_", $name, "_wait_ns"),
                        concat!("lock_", $name, "_hold_ns"),
                        concat!("lock_", $name, "_hold_samples"),
                    ],)+
                }
            }

            const fn hold_stride(self) -> u64 {
                match self {
                    $(Self::$variant => $stride,)+
                }
            }
        }
    };
    (@count $($variant:ident)+) => {
        <[()]>::len(&[$(lock_classes!(@unit $variant)),+])
    };
    (@unit $variant:ident) => { () };
}

lock_classes!(
    /// The per-lane `driver: Mutex<ReactorLane>` lending slot. It holds the
    /// live read cache only while nobody owns it; taking it out is a few
    /// instructions, never a syscall. Sampled holds.
    ReadDriver => "lane_driver"; 64,
    /// The per-lane ring-owner token: exclusive ownership of the lane's live
    /// read cache, held across `io_uring_enter`. The driver slot is taken only
    /// to lend the cache out or return it, never across a syscall. Sampled
    /// holds: one ownership turn per inline leader iteration.
    ReadRing => "lane_ring"; 64,
    /// The per-owner flight registry. There is no lock left: `acquisitions`
    /// counts slot-claim attempts, `contended` counts failed claim
    /// compare-and-swaps, `wait_ns` is the claim retry time and nothing parks.
    ReadFlights => "flight_registry"; 64,
    /// The per-lane `client: Mutex<Client>` that a lane turn holds across its
    /// submissions and one poll. One acquisition per turn, so every hold.
    ReadClient => "lane_client"; 1,
    /// The per-owner `lanes: RwLock<Vec<Lane>>` read acquisitions of the
    /// admission path: two per inline read and one per lane wave. The control,
    /// teardown and status walks take it too and are not charged, so the class
    /// measures the path a read pays for.
    ReadLanes => "lanes"; 1,
    /// The fixed `inline_wakers[slot]` weak-flight slots, two per inline read.
    ReadInlineWaker => "inline_waker"; 64,
    /// `BatchSignal::wait_lock`: the batch readiness predicate.
    ReadBatchSignal => "batch_signal"; 1,
    /// `FlightSignal::wait_lock`: subscription, retirement and the per-flight
    /// wait. Acquired a few times per flight.
    ReadFlightSignal => "flight_signal"; 1,
    /// `InlineFlight::signal`: the follower park that a wake notifies under.
    ReadInlineSignal => "inline_signal"; 1,
    /// The hybrid index row shards (`ShardedMutex<Row>`), one acquisition per
    /// key resolve on both the native and the distributed route. Sampled holds:
    /// the existing `large_table_contention` histogram already times every
    /// contended wait, so this class adds the acquisition split only.
    HybridRows => "index_row"; 64,
    /// The Sui adapter's database-wide `writes: RwLock<()>` gate: shared per
    /// remote batch commit, exclusive per flush or eviction.
    SuiWriteGate => "sui_write_gate"; 64,
    /// The write admission budget ledger, two to three acquisitions per put.
    AdmissionBudget => "admission"; 64,
    /// The sequencer slot payload, about ten acquisitions per put.
    SequencerSlot => "sequencer_slot"; 64,
    /// The per-owner `OwnerQueue::order` sequence, once per owner per window.
    OwnerOrder => "owner_queue"; 64,
);

/// The five exported parts of every class.
pub(crate) const LOCK_PARTS: usize = 5;

impl LockClass {
    /// Parts per class, named so array types read as evidence rather than `5`.
    pub(crate) const PARTS: usize = LOCK_PARTS;
}

/// Classes the snapshot covers.
pub(crate) const LOCK_CLASSES: usize = LockClass::ALL.len();

/// Shards of a [`ShardedCounter`]. One shard per core is the useful bound; more
/// only lengthens the snapshot.
const SHARDS: usize = 16;

thread_local! {
    /// This thread's counter shard, assigned once. More threads than shards
    /// only means two threads share a line again, never a wrong count.
    static SHARD: Cell<usize> = Cell::new(next_shard());
}

fn next_shard() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    // Relaxed: the assignment is a placement hint; the count is exact either
    // way because every shard admits the same increment.
    NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS
}

fn shard() -> usize {
    SHARD.with(Cell::get)
}

/// A value on its own cache line, so that writes to it do not invalidate the
/// line of its neighbours.
#[repr(align(64))]
pub(crate) struct CacheLine<T>(pub(crate) T);

impl<T> Deref for CacheLine<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

/// A counter for events that every operation records: a write goes to the
/// calling thread's own cache line, a read sums the lines. The orderings are
/// the caller's, per shard, as on an `AtomicU64`; the sum is not a snapshot of
/// one instant.
pub(crate) struct ShardedCounter([CacheLine<AtomicU64>; SHARDS]);

impl ShardedCounter {
    pub(crate) const fn new() -> Self {
        Self([const { CacheLine(AtomicU64::new(0)) }; SHARDS])
    }

    /// Adds to the calling thread's shard and returns what that shard held.
    pub(crate) fn fetch_add(&self, value: u64, order: Ordering) -> u64 {
        self.0[shard()].fetch_add(value, order)
    }

    pub(crate) fn load(&self, order: Ordering) -> u64 {
        self.0
            .iter()
            .fold(0, |sum, shard| sum.wrapping_add(shard.load(order)))
    }
}

/// The cumulative counters of one class. A cache line apart, so two classes
/// taken in the same operation never share a line.
#[repr(align(64))]
struct LockProbe {
    /// The one counter every acquisition increments, so it is sharded.
    acquisitions: ShardedCounter,
    contended: AtomicU64,
    wait_ns: AtomicU64,
    hold_ns: AtomicU64,
    hold_samples: AtomicU64,
}

impl LockProbe {
    const fn new() -> Self {
        Self {
            acquisitions: ShardedCounter::new(),
            contended: AtomicU64::new(0),
            wait_ns: AtomicU64::new(0),
            hold_ns: AtomicU64::new(0),
            hold_samples: AtomicU64::new(0),
        }
    }

    fn load(&self) -> [u64; LOCK_PARTS] {
        [
            // Relaxed: a snapshot is weakly consistent evidence, and the shards
            // are only ever added, so the sum never runs backwards.
            self.acquisitions.load(Ordering::Relaxed),
            self.contended.load(Ordering::Relaxed),
            self.wait_ns.load(Ordering::Relaxed),
            self.hold_ns.load(Ordering::Relaxed),
            self.hold_samples.load(Ordering::Relaxed),
        ]
    }
}

static PROBES: [LockProbe; LOCK_CLASSES] = [const { LockProbe::new() }; LOCK_CLASSES];

fn probe(class: LockClass) -> &'static LockProbe {
    // Bounded by construction: `index` is the enum discriminant, and the array
    // has one slot per variant.
    &PROBES[class.index()]
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The armed clock of one acquisition. Dropped with its guard, so a caller
/// cannot take a lock and forget its hold; declared after the guard so the
/// release itself is inside the hold.
#[must_use = "the hold is recorded when this guard drops"]
pub(crate) struct LockHold {
    probe: &'static LockProbe,
    /// `None` when this acquisition was not sampled.
    started: Option<Instant>,
}

impl LockHold {
    fn sampled(class: LockClass, probe: &'static LockProbe, acquisitions: u64) -> Self {
        let started = acquisitions
            .is_multiple_of(class.hold_stride())
            .then(Instant::now);
        Self { probe, started }
    }

    fn always(probe: &'static LockProbe) -> Self {
        Self {
            probe,
            started: Some(Instant::now()),
        }
    }
}

impl Drop for LockHold {
    fn drop(&mut self) {
        let Some(started) = self.started else {
            return;
        };
        // Relaxed: independent evidence; no data is published through it.
        self.probe.hold_samples.fetch_add(1, Ordering::Relaxed);
        self.probe
            .hold_ns
            .fetch_add(nanos(started.elapsed()), Ordering::Relaxed);
    }
}

/// Counts one acquisition of `class` and returns its hold-sample index.
///
/// The hand-rolled lock types that keep their own guard (the hybrid row shards
/// carry a contention histogram, the inline flight carries a condition) call
/// this, then [`contended`] before they block, [`waited`] after the acquisition
/// and [`sampled_hold`] or [`held_hold`] to arm the hold.
pub(crate) fn acquisition(class: LockClass) -> u64 {
    // Relaxed: independent statistics, not a handoff. The shard is this
    // thread's own cache line, so the increment does not bounce between cores.
    probe(class).acquisitions.fetch_add(1, Ordering::Relaxed)
}

/// Counts one acquisition of `class` that found the lock busy. Called before
/// the caller blocks, so a waiter is visible while it waits.
pub(crate) fn contended(class: LockClass) {
    // Relaxed: independent statistics, not the lock's own state.
    probe(class).contended.fetch_add(1, Ordering::Relaxed);
}

/// Records the blocking interval of an acquisition that found `class` busy.
pub(crate) fn waited(class: LockClass, waited: Duration) {
    // Relaxed: independent statistics, not the lock's own state.
    probe(class)
        .wait_ns
        .fetch_add(nanos(waited), Ordering::Relaxed);
}

/// The armed hold of acquisition `index` of `class`: timed when the class's
/// stride selects it. Drop it with the guard.
pub(crate) fn sampled_hold(class: LockClass, index: u64) -> LockHold {
    LockHold::sampled(class, probe(class), index)
}

/// The armed hold of a contended acquisition of `class`: every contended
/// acquisition is timed, whatever the class's stride.
pub(crate) fn held_hold(class: LockClass) -> LockHold {
    LockHold::always(probe(class))
}

/// A `parking_lot::Mutex` acquisition charged to `class`. `Deref` to the
/// guarded value; dropping it records the hold.
pub(crate) struct MutexProbe<'a, T> {
    guard: MutexGuard<'a, T>,
    /// Armed hold of this acquisition; kept alive for its `Drop`, which records
    /// the hold after the guard releases the lock.
    _arm: LockHold,
}

impl<T> Deref for MutexProbe<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T> DerefMut for MutexProbe<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

/// A `parking_lot::Mutex` that charges every acquisition to a fixed class.
///
/// Used by locks whose mutex is embedded in a larger structure (the sequencer
/// slot payload): the field type carries the class, so no call site passes one
/// and none can disagree with it.
pub(crate) struct ProbedMutex<T> {
    inner: Mutex<T>,
    class: LockClass,
}

impl<T> ProbedMutex<T> {
    pub(crate) fn new(value: T, class: LockClass) -> Self {
        Self {
            inner: Mutex::new(value),
            class,
        }
    }

    /// One acquisition: the guard's drop records the hold.
    pub(crate) fn lock(&self) -> MutexProbe<'_, T> {
        mutex_lock(self.class, &self.inner)
    }

    /// One acquisition whose critical section parks on a condition: the
    /// acquisition and its wait are recorded, the parked interval is not a
    /// hold.
    pub(crate) fn lock_parking(&self) -> MutexGuard<'_, T> {
        mutex_lock_parking(self.class, &self.inner)
    }

    /// One non-blocking acquisition: `None` when the mutex is busy, which is a
    /// contention for the class. Nothing blocked, so no wait is recorded; a
    /// snapshot that retries on `None` counts each attempt.
    pub(crate) fn try_lock(&self) -> Option<MutexProbe<'_, T>> {
        let acquisitions = acquisition(self.class);
        match self.inner.try_lock() {
            Some(guard) => Some(MutexProbe {
                guard,
                _arm: sampled_hold(self.class, acquisitions),
            }),
            None => {
                contended(self.class);
                None
            }
        }
    }
}

/// A `parking_lot::RwLock` read acquisition charged to `class`.
pub(crate) struct RwReadProbe<'a, T> {
    guard: RwLockReadGuard<'a, T>,
    /// Armed hold of this acquisition; see [`MutexProbe`].
    _arm: LockHold,
}

impl<T> Deref for RwReadProbe<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.guard
    }
}

/// A `parking_lot::RwLock` write acquisition charged to `class`.
pub(crate) struct RwWriteProbe<'a, T> {
    guard: RwLockWriteGuard<'a, T>,
    /// Armed hold of this acquisition; see [`MutexProbe`].
    _arm: LockHold,
}

impl<T> Deref for RwWriteProbe<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T> DerefMut for RwWriteProbe<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

/// One acquisition of `lock`, charged to `class`: a free `try_lock` first, and
/// a timed blocking `lock` only when the mutex is busy.
pub(crate) fn mutex_lock<'a, T>(class: LockClass, lock: &'a Mutex<T>) -> MutexProbe<'a, T> {
    let acquisitions = acquisition(class);
    if let Some(guard) = lock.try_lock() {
        return MutexProbe {
            guard,
            _arm: sampled_hold(class, acquisitions),
        };
    }
    contended(class);
    let requested = Instant::now();
    let guard = lock.lock();
    waited(class, requested.elapsed());
    MutexProbe {
        guard,
        _arm: held_hold(class),
    }
}

/// One non-blocking acquisition: `None` when the mutex is busy, which is a
/// contention for `class`. Nothing blocked, so no wait is recorded.
pub(crate) fn try_mutex_lock<'a, T>(
    class: LockClass,
    lock: &'a Mutex<T>,
) -> Option<MutexProbe<'a, T>> {
    let acquisitions = acquisition(class);
    match lock.try_lock() {
        Some(guard) => Some(MutexProbe {
            guard,
            _arm: sampled_hold(class, acquisitions),
        }),
        None => {
            contended(class);
            None
        }
    }
}

/// One acquisition of a mutex whose critical section parks on a condition.
/// The acquisition and its wait are recorded; no hold is, because the parked
/// interval releases the mutex and is a condition wait, not a hold.
pub(crate) fn mutex_lock_parking<'a, T>(class: LockClass, lock: &'a Mutex<T>) -> MutexGuard<'a, T> {
    acquisition(class);
    if let Some(guard) = lock.try_lock() {
        return guard;
    }
    contended(class);
    let requested = Instant::now();
    let guard = lock.lock();
    waited(class, requested.elapsed());
    guard
}

/// One read acquisition of `lock`, charged to `class`.
pub(crate) fn rwlock_read<'a, T>(class: LockClass, lock: &'a RwLock<T>) -> RwReadProbe<'a, T> {
    let acquisitions = acquisition(class);
    if let Some(guard) = lock.try_read() {
        return RwReadProbe {
            guard,
            _arm: sampled_hold(class, acquisitions),
        };
    }
    contended(class);
    let requested = Instant::now();
    let guard = lock.read();
    waited(class, requested.elapsed());
    RwReadProbe {
        guard,
        _arm: held_hold(class),
    }
}

/// One write acquisition of `lock`, charged to `class`.
pub(crate) fn rwlock_write<'a, T>(class: LockClass, lock: &'a RwLock<T>) -> RwWriteProbe<'a, T> {
    let acquisitions = acquisition(class);
    if let Some(guard) = lock.try_write() {
        return RwWriteProbe {
            guard,
            _arm: sampled_hold(class, acquisitions),
        };
    }
    contended(class);
    let requested = Instant::now();
    let guard = lock.write();
    waited(class, requested.elapsed());
    RwWriteProbe {
        guard,
        _arm: held_hold(class),
    }
}

/// A snapshot of every class, one row per class in [`LockClass::ALL`] order.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LockSnapshot {
    values: [[u64; LOCK_PARTS]; LOCK_CLASSES],
}

impl LockSnapshot {
    pub(crate) fn values(&self, class: LockClass) -> [u64; LOCK_PARTS] {
        self.values[class.index()]
    }
}

/// Read every class once, in declaration order.
pub(crate) fn snapshot() -> LockSnapshot {
    let mut values = [[0; LOCK_PARTS]; LOCK_CLASSES];
    for class in LockClass::ALL {
        values[class.index()] = probe(class).load();
    }
    LockSnapshot { values }
}

/// Feed every exported lock counter to `set`, names included, so the JSON,
/// Prometheus and delta lists share this one table.
pub(crate) fn visit(snapshot: &LockSnapshot, set: &mut impl FnMut(&'static str, u64)) {
    for class in LockClass::ALL {
        let names = class.fields();
        let values = snapshot.values(class);
        for (name, value) in names.iter().zip(values) {
            set(name, value);
        }
    }
}

/// The class and part a flattened name denotes, for deserializing fixtures.
fn field(name: &str) -> Option<(LockClass, usize)> {
    for class in LockClass::ALL {
        for (part, candidate) in class.fields().iter().enumerate() {
            if *candidate == name {
                return Some((class, part));
            }
        }
    }
    None
}

impl Serialize for LockSnapshot {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(LOCK_CLASSES * LOCK_PARTS))?;
        for class in LockClass::ALL {
            let names = class.fields();
            let values = self.values(class);
            for (name, value) in names.iter().zip(values) {
                map.serialize_entry(*name, &value)?;
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for LockSnapshot {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = LockSnapshot;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("flattened lock counter fields")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut snapshot = LockSnapshot::default();
                while let Some(name) = map.next_key::<String>()? {
                    match field(&name) {
                        Some((class, part)) => {
                            snapshot.values[class.index()][part] = map.next_value()?;
                        }
                        // A producer that predates a class, or one that adds
                        // one, still deserializes: unknown fields are skipped.
                        None => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                        }
                    }
                }
                Ok(snapshot)
            }
        }
        deserializer.deserialize_map(Fields)
    }
}

#[cfg(test)]
mod tests;

/// Sharded row lock for the distributed hybrid's cell rows. It carries the
/// same evidence as the native `ShardedMutex` used to before the types were
/// split: every acquisition records one relaxed counter bump and a sampled
/// hold clock. The native `WalPosition` rows use the upstream plain
/// `ShardedMutex` with no instrumentation.
#[doc(hidden)]
pub struct EvidenceShardedMutex<V>(Box<[Mutex<V>]>);

#[doc(hidden)]
pub struct EvidenceShardGuard<'a, V> {
    guard: MutexGuard<'a, V>,
    _hold: LockHold,
}

impl<V> Deref for EvidenceShardGuard<'_, V> {
    type Target = V;
    fn deref(&self) -> &V {
        &self.guard
    }
}

impl<V> DerefMut for EvidenceShardGuard<'_, V> {
    fn deref_mut(&mut self) -> &mut V {
        &mut self.guard
    }
}

impl<V> EvidenceShardedMutex<V> {
    pub fn from_parallel_iterator(v: impl rayon::iter::ParallelIterator<Item = V>) -> Self
    where
        V: Send,
    {
        let arr = v.map(Mutex::new).collect::<Vec<_>>().into_boxed_slice();
        Self(arr)
    }

    pub fn lock(
        &self,
        n: usize,
        metric: &crate::metrics::MetricHistogram,
    ) -> EvidenceShardGuard<'_, V> {
        let mutex = &self.0[n % self.0.len()];
        let acquisitions = acquisition(LockClass::HybridRows);
        if let Some(guard) = mutex.try_lock() {
            return EvidenceShardGuard {
                guard,
                _hold: sampled_hold(LockClass::HybridRows, acquisitions),
            };
        }
        contended(LockClass::HybridRows);
        let now = Instant::now();
        let guard = crate::runtime::block_in_place(|| mutex.lock());
        let waited_for = now.elapsed();
        metric.observe(waited_for.as_micros() as f64);
        waited(LockClass::HybridRows, waited_for);
        EvidenceShardGuard {
            guard,
            _hold: held_hold(LockClass::HybridRows),
        }
    }

    pub fn mutexes(&self) -> &[Mutex<V>] {
        &self.0
    }
}

impl<V> AsRef<[Mutex<V>]> for EvidenceShardedMutex<V> {
    fn as_ref(&self) -> &[Mutex<V>] {
        &self.0
    }
}
