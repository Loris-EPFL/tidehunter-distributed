//! The published watermark and its sharded park.
//!
//! One `AtomicU64` names the exclusive contiguous publication frontier: every
//! batch with a lower sequence is published (its index rows and its read-cache
//! entry installed) or aborted. The publication actor stores it with `Release`
//! *after* it advanced the index cut, so a caller that observes a covering value
//! with `Acquire` also observes every insert below it: that is the whole
//! read-visibility hand-off, and a covered caller takes no lock.
//!
//! A caller that is not covered parks on one of [`SHARDS`] shards. The wake
//! protocol is an eventcount without a counter word: the notifier takes the
//! shard's gate unconditionally after its watermark store, and only then reads
//! the waiter count (under the gate) to decide whether to notify. A waiter
//! checks the watermark, takes the gate, re-checks it, registers and parks. The
//! gate serialises the two, so one of the two orders below always applies and a
//! wake-up cannot be lost:
//!
//! - the notifier's gate section ran before the waiter's: the waiter's
//!   under-gate re-check observes the new watermark and it does not park;
//! - the waiter's gate section ran before the notifier's: the waiter is
//!   registered before the notifier reads the count, so it is notified after it
//!   is parked (the wait released the gate).
//!
//! The `waiters == 0` load is deliberately **inside** the gate. Read outside, a
//! waiter that failed its check could register after that load and then park
//! with no timestamp to invalidate the wait.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Instant;

/// Park shards. Power of two; a waiter picks the shard of the sequence it
/// waits for, and one advance notifies only the shards it crossed.
const SHARDS: usize = 16;
const MASK: u64 = SHARDS as u64 - 1;

/// Locks a shard gate. The gate protects no data, so a poisoned lock is
/// recovered instead of propagated: a panicking waiter must not wedge the
/// watermark for every other caller.
fn lock_gate(shard: &Shard) -> MutexGuard<'_, ()> {
    shard
        .gate
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The watermark on its own cache line: every caller loads it, the actor
/// stores it once per pass.
#[repr(align(64))]
struct Line(AtomicU64);

#[repr(align(64))]
struct Shard {
    /// Crossings recorded for this shard. Evidence only: written and read
    /// under `gate`, and no decision depends on it.
    epoch: AtomicU64,
    /// Registered waiters. Read and written only under `gate`, which is what
    /// makes the count exact; it is never loaded outside the gate.
    waiters: AtomicUsize,
    /// Serialises "store the watermark and decide to notify" against
    /// "check the watermark and register to park".
    gate: Mutex<()>,
    changed: Condvar,
}

/// What one [`PublishedFloor::wait_until`] call observed. The call also returns
/// whether *it* parked: a wait that wakes with the value covered parked too,
/// and only the invocation itself knows, so no shared counter can attribute it.
pub(super) enum FloorWait {
    /// The watermark covers the requested sequence.
    Covered,
    /// A wake arrived (a crossing, or a failure notification) without a cover.
    /// The caller re-checks its own health and waits again if it is healthy.
    Woken,
    /// The deadline passed without a cover.
    TimedOut,
}

pub(in crate::distributed::remote_db) struct PublishedFloor {
    next: Line,
    shards: [Shard; SHARDS],
    /// Shards whose gate a waiter took. Test observation for "a covered caller
    /// touches no lock on the publication path"; relaxed, nothing reads it
    /// outside a test.
    #[cfg(test)]
    gate_acquisitions: AtomicU64,
    /// Watermark loads. Test observation paired with `gate_acquisitions`.
    #[cfg(test)]
    checks: AtomicU64,
}

impl PublishedFloor {
    pub(super) fn new(next: u64) -> Self {
        Self {
            next: Line(AtomicU64::new(next)),
            shards: std::array::from_fn(|_| Shard {
                epoch: AtomicU64::new(0),
                waiters: AtomicUsize::new(0),
                gate: Mutex::new(()),
                changed: Condvar::new(),
            }),
            #[cfg(test)]
            gate_acquisitions: AtomicU64::new(0),
            #[cfg(test)]
            checks: AtomicU64::new(0),
        }
    }

    /// True when every sequence below `next` is published or aborted. Acquire
    /// pairs with the actor's Release store, which follows `advance_applied`.
    pub(super) fn covers(&self, next: u64) -> bool {
        #[cfg(test)]
        self.checks.fetch_add(1, Ordering::Relaxed);
        self.next.0.load(Ordering::Acquire) >= next
    }

    /// The exclusive contiguous published prefix.
    pub(super) fn value(&self) -> u64 {
        self.next.0.load(Ordering::Acquire)
    }

    /// Publish the crossing `from..=to` (exclusive `from`, the previous value).
    ///
    /// Release on the store, because the index cut and every insert below `to`
    /// happen before it on the actor's thread. The shard gates follow it:
    /// taking a gate unconditionally is what rules out the registration race
    /// described in the module docs, and an uncontended gate costs three
    /// instructions.
    pub(super) fn advance(&self, from: u64, to: u64) {
        if to <= from {
            return;
        }
        self.next.0.store(to, Ordering::Release);
        // The sequences that became covered are `from + 1..=to`; a waiter for
        // `next` parks on shard `next & MASK`.
        let first = (from + 1) & MASK;
        let last = to & MASK;
        if to - from >= SHARDS as u64 {
            for index in 0..SHARDS {
                self.notify(index);
            }
        } else if first <= last {
            for index in first..=last {
                self.notify(index as usize);
            }
        } else {
            for index in first..SHARDS as u64 {
                self.notify(index as usize);
            }
            for index in 0..=last {
                self.notify(index as usize);
            }
        }
    }

    fn notify(&self, index: usize) {
        let Some(shard) = self.shards.get(index) else {
            return;
        };
        let _gate = lock_gate(shard);
        if shard.waiters.load(Ordering::Relaxed) == 0 {
            // The lock stays: only the notify is elided.
            return;
        }
        shard.epoch.fetch_add(1, Ordering::Relaxed);
        shard.changed.notify_all();
    }

    /// Wake every parked waiter without publishing anything. Used by the
    /// failure path: the waiters re-check their health and return an error.
    /// Every gate is taken unconditionally so a waiter registered in the
    /// failure window is woken too.
    pub(super) fn fail(&self) {
        for shard in &self.shards {
            let _gate = lock_gate(shard);
            shard.epoch.fetch_add(1, Ordering::Relaxed);
            shard.changed.notify_all();
        }
    }

    /// Register-and-park for `next`, or return early. `stop` is evaluated under
    /// the gate before parking, so a failure that was published before this
    /// call cannot be parked on: it makes the predicate true and returns
    /// [`FloorWait::Woken`], which the caller turns into its health error.
    pub(super) fn wait_until(
        &self,
        next: u64,
        deadline: Instant,
        mut stop: impl FnMut() -> bool,
    ) -> (FloorWait, bool) {
        #[cfg(test)]
        self.checks.fetch_add(1, Ordering::Relaxed);
        if self.next.0.load(Ordering::Acquire) >= next {
            return (FloorWait::Covered, false);
        }
        let shard = &self.shards[(next & MASK) as usize];
        #[cfg(test)]
        self.gate_acquisitions.fetch_add(1, Ordering::Relaxed);
        let held = lock_gate(shard);
        // Under the gate: a crossing that stored the watermark before its own
        // gate section is visible here, and a notifier that runs its gate
        // section after this one sees the waiter registered below if the
        // watermark still fails to cover.
        if self.next.0.load(Ordering::Acquire) >= next {
            return (FloorWait::Covered, false);
        }
        if stop() {
            return (FloorWait::Woken, false);
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return (FloorWait::TimedOut, false);
        };
        if remaining.is_zero() {
            return (FloorWait::TimedOut, false);
        }
        shard.waiters.fetch_add(1, Ordering::Relaxed);
        let (returned, waited) = shard
            .changed
            .wait_timeout(held, remaining)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        shard.waiters.fetch_sub(1, Ordering::Relaxed);
        let covered = self.next.0.load(Ordering::Acquire) >= next;
        drop(returned);
        // This invocation parked, whatever it observed on the way out.
        if covered {
            return (FloorWait::Covered, true);
        }
        if waited.timed_out() {
            return (FloorWait::TimedOut, true);
        }
        (FloorWait::Woken, true)
    }

    /// Shard gates taken by waiters (test observation).
    #[cfg(test)]
    pub(super) fn gate_acquisitions(&self) -> u64 {
        self.gate_acquisitions.load(Ordering::Relaxed)
    }

    /// Watermark loads (test observation).
    #[cfg(test)]
    pub(super) fn checks(&self) -> u64 {
        self.checks.load(Ordering::Relaxed)
    }

    /// Waiters currently parked, summed over the shards. Relaxed: a test polls
    /// it until it moves; the park is what it waits for, not the exact count.
    #[cfg(test)]
    pub(super) fn parked_waiters(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.waiters.load(Ordering::Relaxed))
            .sum()
    }
}

#[cfg(test)]
mod tests;
