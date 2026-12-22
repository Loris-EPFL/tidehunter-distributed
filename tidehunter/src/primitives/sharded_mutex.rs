use crate::lock_metrics::{self, LockClass, LockHold};
use crate::metrics::MetricHistogram;
use crate::runtime;
use parking_lot::{Mutex, MutexGuard};
use rayon::iter::ParallelIterator;
use std::ops::{Deref, DerefMut};
use std::time::Instant;

pub struct ShardedMutex<V>(Box<[Mutex<V>]>);

/// One row shard's guard: the lock and the armed hold of its acquisition, so a
/// caller that drops it cannot forget the hold.
pub struct ShardLockGuard<'a, V> {
    guard: MutexGuard<'a, V>,
    /// Armed hold of this acquisition; kept alive for its `Drop`, which records
    /// the hold after the guard releases the lock.
    _hold: LockHold,
}

impl<V> Deref for ShardLockGuard<'_, V> {
    type Target = V;
    fn deref(&self) -> &V {
        &self.guard
    }
}

impl<V> DerefMut for ShardLockGuard<'_, V> {
    fn deref_mut(&mut self) -> &mut V {
        &mut self.guard
    }
}

impl<V> ShardedMutex<V> {
    pub fn from_parallel_iterator(v: impl ParallelIterator<Item = V>) -> Self
    where
        V: Send,
    {
        let arr = v.map(Mutex::new).collect::<Vec<_>>().into_boxed_slice();
        Self(arr)
    }

    /// One shard acquisition. Evidence shares the existing contention clock:
    /// the slow path observes the histogram interval and the class wait with
    /// one timestamp, so the always-on split costs one relaxed increment plus a
    /// sampled hold clock.
    pub fn lock(&self, n: usize, metric: &MetricHistogram) -> ShardLockGuard<'_, V> {
        let mutex = &self.0[n % self.0.len()];
        let acquisitions = lock_metrics::acquisition(LockClass::HybridRows);
        if let Some(guard) = mutex.try_lock() {
            return ShardLockGuard {
                guard,
                _hold: lock_metrics::sampled_hold(LockClass::HybridRows, acquisitions),
            };
        }
        lock_metrics::contended(LockClass::HybridRows);
        let now = Instant::now();
        let guard = runtime::block_in_place(|| mutex.lock());
        let waited = now.elapsed();
        metric.observe(waited.as_micros() as f64);
        lock_metrics::waited(LockClass::HybridRows, waited);
        ShardLockGuard {
            guard,
            _hold: lock_metrics::held_hold(LockClass::HybridRows),
        }
    }

    pub fn mutexes(&self) -> &[Mutex<V>] {
        &self.0
    }
}

impl<V> AsRef<[Mutex<V>]> for ShardedMutex<V> {
    fn as_ref(&self) -> &[Mutex<V>] {
        &self.0
    }
}
