//! The fresh-`DropCells` publication barrier.
//!
//! A fresh `DropCells` slot is the one order-sensitive index operation: it
//! removes whole cells at its own version, so a *lower*-version point insert
//! arriving after the clear would resurrect an entry the range dropped, and a
//! *higher*-version batch still applying would lose the rows it holds pending
//! in a removed cell. The range therefore publishes only when the contiguous
//! prefix reaches it, and until then every higher batch with a row in the
//! dropped cells ([`DropScope`]) waits. Other batches publish: only the
//! applied prefix holds back, as their own outcomes need no prefix.
//!
//! The barrier lives here, not in the publication state, because two threads
//! meet on it: the caller that allocates the fresh range (cold, control class)
//! and the publication actor (one pass). It is a predicate mutex plus one
//! condition variable paired with **that** mutex: a waiter checks the predicate
//! and parks under the guard the clearer takes, which is what makes the wait
//! lost-wakeup free.
//!
//! Publications read a [`RangeFlag`] first and take the mutex only while it is
//! raised. The flag is raised by [`RangeGate::allocate`], so before the range
//! draws its sequence; the ordering proof is at [`RangeFlag`] and its
//! shuttle model.
//!
//! Lock order: this gate is taken by a fresh `DropCells` caller before its key
//! shards and owner order (the allocate transaction), and by the actor *alone*,
//! never while it holds a key shard, an owner order or a slot. So no cycle can
//! form: the actor releases the gate before it touches the index.

use super::super::LocalDbError;
use crate::cell::CellId;
use crate::key_shape::KeySpace;
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::sync::Arc;
use std::time::Instant;
use tidehunter_sync_core::range_flag::RangeFlag;

/// The cells an unresolved range removes.
#[derive(Debug)]
pub(in crate::distributed::remote_db) struct DropScope {
    pub keyspace: KeySpace,
    pub first: CellId,
    pub last: CellId,
}

#[derive(Default)]
struct BarrierState {
    /// The unresolved fresh range's sequence, if any.
    sequence: Option<u64>,
    /// The cells of that range; `None` holds back every higher batch.
    scope: Option<Arc<DropScope>>,
    /// Durable sequences above `sequence` whose publication the actor deferred,
    /// in the order they were seen. Bounded by the sequencer window: every
    /// entry is a distinct admitted sequence.
    deferred: Vec<u64>,
}

pub(in crate::distributed::remote_db) struct RangeGate {
    state: Mutex<BarrierState>,
    /// Paired with `state`: the clearer takes `state` and notifies under it.
    cleared: Condvar,
    /// Raised while a range allocation holds the gate or a range is unresolved.
    /// Written only under `state`.
    pending: RangeFlag,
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
            pending: RangeFlag::new(),
            capacity,
        }
    }

    /// Takes the gate for a fresh range's allocate transaction: the caller
    /// checks [`RangeAllocation::busy`], allocates, and installs the barrier
    /// with [`RangeAllocation::install`] before it releases. Holding the gate
    /// for that section is what stops a higher sequence from publishing between
    /// the range's allocation and its barrier.
    pub(super) fn allocate(&self) -> RangeAllocation<'_> {
        let state = self.state.lock();
        // Before the caller draws the range's sequence, which is what lets
        // `sequence` answer `None` without the mutex.
        self.pending.raise();
        RangeAllocation { gate: self, state }
    }

    /// The unresolved range's sequence, copied under the gate. A publication of
    /// a sequence above a range always sees the flag raised, so it takes the
    /// mutex and waits for the install; without a pending range it takes no
    /// lock. A sequence installed after this call is greater than every
    /// sequence the caller can publish.
    pub(super) fn sequence(&self) -> Option<u64> {
        if !self.pending.raised() {
            return None;
        }
        self.state.lock().sequence
    }

    /// The cells of the unresolved range, when it is scoped. Called only after
    /// [`Self::sequence`] named a range.
    pub(super) fn scope(&self) -> Option<Arc<DropScope>> {
        self.state.lock().scope.clone()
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

    /// Test-only: whether `sequence` is held: deferred behind the range, or
    /// the range itself waiting for the prefix.
    #[cfg(test)]
    pub(super) fn holds(&self, sequence: u64) -> bool {
        let state = self.state.lock();
        state.sequence == Some(sequence) || state.deferred.contains(&sequence)
    }

    /// Releases the barrier and takes the deferred suffix, in the order the
    /// actor saw it.
    pub(super) fn release(&self) -> Option<Vec<u64>> {
        let mut state = self.state.lock();
        state.sequence?;
        state.sequence = None;
        state.scope = None;
        // The range published before the tracker releases it.
        self.pending.lower();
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
    /// kept.
    pub(super) fn install(&mut self, sequence: u64, scope: Option<DropScope>) -> bool {
        if self.state.sequence.is_some() {
            return false;
        }
        self.state.sequence = Some(sequence);
        self.state.scope = scope.map(Arc::new);
        true
    }
}

impl Drop for RangeAllocation<'_> {
    fn drop(&mut self) {
        // No range is installed and none was before: publications need no
        // barrier. Runs before the guard field releases the mutex.
        if self.state.sequence.is_none() {
            self.gate.pending.lower();
        }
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
