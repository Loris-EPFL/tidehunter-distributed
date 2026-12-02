//! The fresh-`DropCells` publication barrier.
//!
//! A fresh `DropCells` slot is the one order-sensitive index operation: it
//! clears a cell range at its own version, so a *lower*-version point insert
//! arriving after the clear would resurrect an entry the range dropped. The
//! barrier therefore defers publication of every sequence above the range until
//! the range's own lower prefix is published, and the range itself publishes
//! only when the contiguous prefix reaches it.
//!
//! The barrier lives here, not in the publication state, because two threads
//! meet on it: the caller that allocates the fresh range (cold, control class)
//! and the publication actor (one pass). It is a predicate mutex plus one
//! condition variable paired with **that** mutex: a waiter checks the predicate
//! and parks under the guard the clearer takes, which is what makes the wait
//! lost-wakeup free.
//!
//! Lock order: this gate is taken by a fresh `DropCells` caller before its key
//! shards and owner order (the allocate transaction), and by the actor *alone*,
//! never while it holds a key shard, an owner order or a slot. So no cycle can
//! form: the actor releases the gate before it touches the index.

use super::super::LocalDbError;
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

#[derive(Default)]
struct BarrierState {
    /// The unresolved fresh range's sequence, if any.
    sequence: Option<u64>,
    /// Durable sequences above `sequence` whose publication the actor deferred,
    /// in the order they were seen. Bounded by the sequencer window: every
    /// entry is a distinct admitted sequence.
    deferred: Vec<u64>,
}

pub(in crate::distributed::remote_db) struct RangeGate {
    state: Mutex<BarrierState>,
    /// Paired with `state`: the clearer takes `state` and notifies under it.
    cleared: Condvar,
    /// Whether an unresolved range exists. A hint for metrics only; no
    /// decision reads it (the same lost-install race as the floor's withdrawn
    /// outside-the-gate waiter check applies to a decision).
    installed: AtomicBool,
    /// Bound of `deferred`.
    capacity: usize,
}

/// What one [`RangeGate::wait_cleared`] call observed.
pub(super) enum RangeWait {
    Cleared,
    /// A failure was published: the caller maps it to its health error.
    Stopped,
    TimedOut,
}

impl RangeGate {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(BarrierState::default()),
            cleared: Condvar::new(),
            installed: AtomicBool::new(false),
            capacity,
        }
    }

    /// Takes the gate for a fresh range's allocate transaction: the caller
    /// checks [`RangeAllocation::busy`], allocates, and installs the barrier
    /// with [`RangeAllocation::install`] before it releases. Holding the gate
    /// for that section is what stops a higher sequence from publishing between
    /// the range's allocation and its barrier.
    pub(super) fn allocate(&self) -> RangeAllocation<'_> {
        RangeAllocation {
            gate: self,
            state: self.state.lock(),
        }
    }

    /// The unresolved range's sequence, copied under the gate. The actor takes
    /// this at the top of every publication pass: a sequence installed after
    /// the copy was allocated inside the gate, so it is greater than every
    /// sequence the pass can publish, and the next pass sees it.
    pub(super) fn sequence(&self) -> Option<u64> {
        self.state.lock().sequence
    }

    /// Defers a durable sequence above the barrier.
    pub(super) fn defer(&self, sequence: u64) -> Deferred {
        let mut state = self.state.lock();
        let Some(range) = state.sequence else {
            return Deferred::NoBarrier;
        };
        if sequence <= range {
            return Deferred::NoBarrier;
        }
        if state.deferred.len() >= self.capacity {
            return Deferred::Overflow;
        }
        state.deferred.push(sequence);
        Deferred::Accepted
    }

    /// Releases the barrier and takes the deferred suffix, in the order the
    /// actor saw it.
    pub(super) fn release(&self) -> Option<Vec<u64>> {
        self.clear(|_| true)
    }

    /// Releases the barrier only when the aborting allocation owns it: a
    /// `DropCells` slot aborted before READY has no WAL effect.
    pub(super) fn release_if(&self, sequence: u64) -> Option<Vec<u64>> {
        self.clear(|installed| installed == sequence)
    }

    fn clear(&self, owned: impl FnOnce(u64) -> bool) -> Option<Vec<u64>> {
        let mut state = self.state.lock();
        let installed = state.sequence?;
        if !owned(installed) {
            return None;
        }
        state.sequence = None;
        // Release: metrics only; the notify below is the real signal.
        self.installed.store(false, Ordering::Release);
        let deferred = std::mem::take(&mut state.deferred);
        drop(state);
        self.cleared.notify_all();
        Some(deferred)
    }

    /// Parks a fresh `DropCells` caller until no range is unresolved. Holds
    /// only this gate, which the condvar releases while parked; no caller, key
    /// shard or slot lock is held here.
    pub(super) fn wait_cleared(
        &self,
        deadline: Instant,
        mut stop: impl FnMut() -> bool,
    ) -> RangeWait {
        let mut state = self.state.lock();
        loop {
            if state.sequence.is_none() {
                return RangeWait::Cleared;
            }
            if stop() {
                return RangeWait::Stopped;
            }
            if Instant::now() >= deadline {
                return RangeWait::TimedOut;
            }
            self.cleared.wait_until(&mut state, deadline);
        }
    }
}

/// The gate held across one fresh range's allocate transaction.
pub(super) struct RangeAllocation<'a> {
    gate: &'a RangeGate,
    state: MutexGuard<'a, BarrierState>,
}

impl RangeAllocation<'_> {
    /// True when another fresh range is unresolved: the caller drops its
    /// reservation and parks on [`RangeGate::wait_cleared`].
    pub(super) fn busy(&self) -> bool {
        self.state.sequence.is_some()
    }

    /// Records the barrier for the sequence just allocated. `false` when another
    /// range already installed one (the caller found [`Self::busy`] false but
    /// must still handle a racing owner of the gate): the installed barrier is
    /// kept. Release on the hint: metrics may observe the install, and no
    /// decision reads it.
    pub(super) fn install(&mut self, sequence: u64) -> bool {
        if self.state.sequence.is_some() {
            return false;
        }
        self.state.sequence = Some(sequence);
        self.gate.installed.store(true, Ordering::Release);
        true
    }
}

/// Outcome of [`RangeGate::defer`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Deferred {
    Accepted,
    /// No barrier is installed, so the sequence publishes normally.
    NoBarrier,
    /// The defer set would exceed the sequencer window: an invariant violation.
    Overflow,
}

pub(super) fn overflow_error() -> LocalDbError {
    LocalDbError::new("publication barrier deferred set exceeded its window")
}

#[cfg(test)]
mod tests;
