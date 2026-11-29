//! Publisher-lock stall split and readable-prefix wait evidence.
//!
//! The publisher mutex is the one serial point shared by version-ordered write
//! publication, checkpoint and relocation capture, control observation and the
//! remaining lifecycle work. Each acquisition charges its lock wait and its
//! hold time to the class that took it, so every wait on the mutex has a hold
//! to match it. Evidence only: no counter changes a decision, and every counter
//! is relaxed.
//!
//! Cost: a database without a metric registry reads no clock at all. With one,
//! an uncontended acquisition reads one clock for its hold time and records a
//! zero wait; only an acquisition that found the mutex busy reads a second
//! clock for the blocking interval and counts one contention.

use super::core::{PublisherState, WriteCore};
use crate::distributed::nvmeof::live_metrics::PublisherLockClass;
use parking_lot::{Condvar, MutexGuard, WaitTimeoutResult};
use std::ops::{Deref, DerefMut};
use std::time::Instant;

impl WriteCore {
    /// Takes the publisher lock and charges the acquisition to `class`.
    ///
    /// Use this where the lock is held without a parked condition wait. A
    /// critical section that parks on `floor_changed` uses
    /// [`Self::publisher_lock_parking`] instead.
    pub(in crate::distributed::remote_db) fn publisher_lock(
        &self,
        class: PublisherLockClass,
    ) -> PublisherGuard<'_> {
        let (guard, waited_ns) = self.timed_publisher_lock(class);
        PublisherGuard {
            core: self,
            guard,
            class,
            evidence: self.stall_counters.as_ref().map(|_| LockEvidence {
                acquired: Instant::now(),
                waited_ns,
            }),
        }
    }

    /// Takes the publisher lock for a critical section that parks on
    /// `floor_changed`. The caller receives the raw guard, because a condition
    /// wait takes `&mut MutexGuard`, and a charge that closes the hold at each
    /// park: the mutex is released while the caller waits, so the parked
    /// interval is a condition wait, not a hold.
    pub(in crate::distributed::remote_db) fn publisher_lock_parking(
        &self,
        class: PublisherLockClass,
    ) -> (MutexGuard<'_, PublisherState>, PublisherParking<'_>) {
        let (guard, waited_ns) = self.timed_publisher_lock(class);
        if let Some(counters) = &self.stall_counters {
            // Count the acquisition and its wait here. The hold follows in
            // segments, so a parked interval is never charged as a hold.
            counters.record_publisher_lock(class, waited_ns, 0);
        }
        let charge = PublisherParking {
            core: self,
            class,
            acquired: self.stall_counters.as_ref().map(|_| Instant::now()),
        };
        (guard, charge)
    }

    /// One publisher acquisition: a free `try_lock` first, and a timed blocking
    /// `lock` only when the mutex is busy. Returns the wait in nanoseconds, zero
    /// when the acquisition did not block.
    fn timed_publisher_lock(
        &self,
        class: PublisherLockClass,
    ) -> (MutexGuard<'_, PublisherState>, u64) {
        let Some(counters) = &self.stall_counters else {
            return (self.publisher.lock(), 0);
        };
        if let Some(guard) = self.publisher.try_lock() {
            return (guard, 0);
        }
        // Contended: count before blocking, so a waiter is visible while it
        // waits. Relaxed: independent evidence, not publication of the mutex.
        counters.record_publisher_contention(class);
        let requested = Instant::now();
        let guard = self.publisher.lock();
        (guard, super::super::elapsed(requested))
    }
}

/// The clocked part of an armed acquisition: the hold start and the blocking
/// wait that preceded it.
struct LockEvidence {
    acquired: Instant,
    waited_ns: u64,
}

/// One acquisition of the publisher lock, charged to its caller class. `Drop`
/// records the hold, so no caller can take the lock and forget its hold time.
pub(in crate::distributed::remote_db) struct PublisherGuard<'a> {
    core: &'a WriteCore,
    guard: MutexGuard<'a, PublisherState>,
    class: PublisherLockClass,
    /// `None` when the database has no metric registry: the acquisition then
    /// reads no clock.
    evidence: Option<LockEvidence>,
}

impl Deref for PublisherGuard<'_> {
    type Target = PublisherState;

    fn deref(&self) -> &PublisherState {
        &self.guard
    }
}

impl DerefMut for PublisherGuard<'_> {
    fn deref_mut(&mut self) -> &mut PublisherState {
        &mut self.guard
    }
}

impl Drop for PublisherGuard<'_> {
    fn drop(&mut self) {
        let (Some(evidence), Some(counters)) = (&self.evidence, &self.core.stall_counters) else {
            return;
        };
        counters.record_publisher_lock(
            self.class,
            evidence.waited_ns,
            super::super::elapsed(evidence.acquired),
        );
    }
}

/// Charges the hold of a publisher critical section that parks on a condition.
/// Call [`Self::close_hold`] before every wait and [`Self::resume_hold`] after
/// it; `Drop` charges the last segment.
pub(in crate::distributed::remote_db) struct PublisherParking<'a> {
    core: &'a WriteCore,
    class: PublisherLockClass,
    /// Hold start of the running segment; `None` without a registry.
    acquired: Option<Instant>,
}

impl PublisherParking<'_> {
    /// Waits on `condvar`, which releases the publisher mutex. The parked
    /// interval is not a hold: the current segment closes first, and a new one
    /// starts when the mutex is back.
    pub(in crate::distributed::remote_db) fn wait_until(
        &mut self,
        publisher: &mut MutexGuard<'_, PublisherState>,
        condvar: &Condvar,
        deadline: Instant,
    ) -> WaitTimeoutResult {
        if let (Some(acquired), Some(counters)) = (self.acquired, &self.core.stall_counters) {
            counters.record_publisher_hold(self.class, super::super::elapsed(acquired));
        }
        let result = condvar.wait_until(publisher, deadline);
        if self.acquired.is_some() {
            self.acquired = Some(Instant::now());
        }
        result
    }
}

impl Drop for PublisherParking<'_> {
    fn drop(&mut self) {
        let (Some(acquired), Some(counters)) = (self.acquired, &self.core.stall_counters) else {
            return;
        };
        counters.record_publisher_hold(self.class, super::super::elapsed(acquired));
    }
}
