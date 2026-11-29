//! Publisher-lock stall split and readable-prefix wait evidence.
//!
//! The publisher mutex is the one serial point shared by version-ordered write
//! publication, checkpoint snapshot capture and control observation. Each
//! acquisition charges its lock wait and its hold time to the class that took
//! it, so a write stall names the stage that held the lock. Evidence only: no
//! counter changes a decision, and every counter is relaxed.
//!
//! Cost: a database without a metric registry reads no clock at all. With one,
//! an uncontended acquisition reads one clock for its hold time and records a
//! zero wait; only an acquisition that found the mutex busy reads a second
//! clock for the blocking interval and counts one contention.

use super::core::{PublisherState, WriteCore};
use crate::distributed::nvmeof::live_metrics::PublisherLockClass;
use parking_lot::MutexGuard;
use std::ops::{Deref, DerefMut};
use std::time::Instant;

impl WriteCore {
    /// Takes the publisher lock and charges the acquisition to `class`.
    ///
    /// Use this only where the lock is held without a parked condition wait:
    /// `floor_changed` releases the mutex while it waits, so a guard held
    /// across that wait would charge the parked time to the holder.
    pub(super) fn publisher_lock(&self, class: PublisherLockClass) -> PublisherGuard<'_> {
        let Some(counters) = &self.stall_counters else {
            return PublisherGuard {
                core: self,
                guard: self.publisher.lock(),
                class,
                evidence: None,
            };
        };
        // Relaxed: the try_lock result is the acquisition itself; this counter
        // is independent evidence that the mutex was busy.
        if let Some(guard) = self.publisher.try_lock() {
            return PublisherGuard {
                core: self,
                guard,
                class,
                evidence: Some(LockEvidence {
                    acquired: Instant::now(),
                    waited_ns: 0,
                }),
            };
        }
        // Contended: count before blocking, so a waiter is visible while it
        // waits. Relaxed: independent evidence, not publication of the mutex.
        counters.record_publisher_contention(class);
        let requested = Instant::now();
        let guard = self.publisher.lock();
        let acquired = Instant::now();
        PublisherGuard {
            core: self,
            guard,
            class,
            evidence: Some(LockEvidence {
                acquired,
                waited_ns: super::super::elapsed(requested),
            }),
        }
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
pub(super) struct PublisherGuard<'a> {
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
