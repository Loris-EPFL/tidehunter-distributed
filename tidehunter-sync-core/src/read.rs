//! Concurrency cores of the direct read path.
//!
//! [`RetireGate`] is the per-file-slot retirement handshake. A reader enters
//! the gate with a `SeqCst` increment and then reads `retiring` with `SeqCst`;
//! the retirer stores `retiring` with `SeqCst` and then reads the active count
//! with `SeqCst`. In the `SeqCst` total order, either the retirer observes the
//! active reader or the reader observes the retirement. A reader that sees
//! retirement releases its count and backs off before submission. The release
//! rule uses the same `SeqCst` decrement-then-load pair so the last release
//! notices a deferred retirement; with one shared release function a back-off,
//! a normal completion and a reaper completion all complete the same handshake.
//!
//! [`RingPool`] is the bounded private-ring checkout. Slot states are atomic
//! (`0` free, `1` in use). When every slot is busy, a caller registers as a
//! waiter under the pool gate and rescans the slots before parking. A releaser
//! stores the slot free with `SeqCst` and then reads the waiter count with
//! `SeqCst`; if a waiter registered, it takes the gate and notifies. The gate
//! serialises "register and park" against "store free and notify", so a wakeup
//! cannot be lost. The pool bound is the caller's choice; this core does not
//! create or own rings.

use crate::CacheLine;
use crate::sync::{AtomicBool, AtomicUsize, Condvar, Mutex, MutexGuard, Ordering, PoisonError};
use std::time::Instant;

/// Calls in progress, counted in shards so that callers do not write one shared
/// word, for a stop that must wait for every call, also one that holds no pool
/// slot yet.
///
/// Protocol: a caller counts itself with [`Self::enter`] and then reads the stop
/// flag with `SeqCst`; the stopper stores the flag with `SeqCst` and then polls
/// [`Self::idle`]. In the single `SeqCst` order a caller that did not see the
/// flag counted itself before the store, so every later `idle` reads its shard
/// as nonzero until the caller leaves. A caller leaves the shard it entered.
pub struct ActiveCalls {
    shards: Box<[CacheLine<AtomicUsize>]>,
}

/// One counted call. Dropping it removes the count.
pub struct ActiveCall<'a> {
    shard: &'a AtomicUsize,
}

impl ActiveCalls {
    /// A set of `shards` empty shards; zero is clamped to one.
    #[must_use]
    pub fn new(shards: usize) -> Self {
        Self {
            shards: (0..shards.max(1))
                .map(|_| CacheLine(AtomicUsize::new(0)))
                .collect(),
        }
    }

    /// Count one call in shard `shard` modulo the number of shards.
    #[must_use]
    pub fn enter(&self, shard: usize) -> ActiveCall<'_> {
        let shard = &self.shards[shard % self.shards.len()].0;
        // SeqCst: caller half of the handshake with the stopper; see the type
        // comment.
        shard.fetch_add(1, Ordering::SeqCst);
        ActiveCall { shard }
    }

    /// True when no call is counted. Meaningful to a stopper only after it has
    /// stored its stop flag with `SeqCst`.
    #[must_use]
    pub fn idle(&self) -> bool {
        // SeqCst: ordered after the stopper's flag store.
        self.shards
            .iter()
            .all(|shard| shard.load(Ordering::SeqCst) == 0)
    }
}

impl Drop for ActiveCall<'_> {
    fn drop(&mut self) {
        // SeqCst: the stopper's idle check must see every write of the call
        // that left.
        self.shard.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Result of one attempt to enter a retiring file slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Acquire {
    /// The caller owns one active reference. It must call [`RetireGate::release`].
    Entered,
    /// The slot is retiring; the temporary reference was released by this call.
    /// `notify` carries the last-release notice if this back-off released the
    /// final reference of a deferred retirement.
    Retiring { notify: bool },
}

/// Result of releasing one active reference.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Release {
    /// The reference was released. `notify` is true when this was the last
    /// active reference and the slot is retiring, so the caller must publish a
    /// retire-pending notice to the owner of the slot.
    Released { notify: bool },
    /// The active count was already zero: accounting drift, fail closed.
    Underflow,
}

/// Result of starting a slot retirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Retire {
    /// No active reference remained at the retirer's check. The caller may
    /// release the slot's resource now.
    Retired,
    /// At least one active reference remained. The last release notices the
    /// retirement through [`Release::Released`] with `notify = true`.
    Deferred,
}

/// One file slot's active/retiring handshake.
///
/// Ordering: `Ordering::SeqCst` is required on both stores and both loads of
/// the Dekker pair (`try_enter` increment then `retiring` load, `begin_retire`
/// `retiring` store then active load). `Release` is deliberately not weakened:
/// a last reader that misses `retiring` while the retirer saw a nonzero count
/// would leave the pin held forever.
pub struct RetireGate {
    active: AtomicUsize,
    retiring: AtomicBool,
}

impl Default for RetireGate {
    fn default() -> Self {
        Self::new()
    }
}

impl RetireGate {
    /// A live slot with no active reader and no retirement in progress.
    #[must_use]
    pub fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            retiring: AtomicBool::new(false),
        }
    }

    /// Try to take an active reference. On `Retiring` the temporary reference
    /// has already been released with the same rule as [`Self::release`], so a
    /// deferred retirement is still noticed.
    #[must_use]
    pub fn try_enter(&self) -> Acquire {
        // SeqCst: reader half of the Dekker pair with `begin_retire`.
        self.active.fetch_add(1, Ordering::SeqCst);
        // SeqCst: pair with the retirer's store; see the type comment.
        if self.retiring.load(Ordering::SeqCst) {
            let notify = match self.release() {
                Release::Released { notify } => notify,
                Release::Underflow => false,
            };
            Acquire::Retiring { notify }
        } else {
            Acquire::Entered
        }
    }

    /// Release one active reference. `notify` means the last reference was
    /// released while retirement is in progress.
    #[must_use]
    pub fn release(&self) -> Release {
        // SeqCst: writer half of the release/retire handshake; see the type
        // comment. A weaker decrement can miss a retirer that saw the count.
        let previous = self.active.fetch_sub(1, Ordering::SeqCst);
        if previous == 0 {
            return Release::Underflow;
        }
        // SeqCst: pairs with the retirer's `retiring` store and active load.
        let notify = previous == 1 && self.retiring.load(Ordering::SeqCst);
        Release::Released { notify }
    }

    /// Start retirement. Returns `Retired` when the retirer observed zero
    /// active references and may release the resource immediately, otherwise
    /// `Deferred` and the last release will notify.
    #[must_use]
    pub fn begin_retire(&self) -> Retire {
        // SeqCst: retirer half of the Dekker pair with `try_enter`.
        self.retiring.store(true, Ordering::SeqCst);
        // SeqCst: must be ordered after the retiring store.
        if self.active.load(Ordering::SeqCst) == 0 {
            Retire::Retired
        } else {
            Retire::Deferred
        }
    }

    /// Active references now. Evidence only; a decision uses the `SeqCst` pair.
    #[must_use]
    pub fn active(&self) -> usize {
        // Acquire: reads a published count for tests and diagnostics.
        self.active.load(Ordering::Acquire)
    }

    /// Whether retirement has started for this slot.
    #[must_use]
    pub fn is_retiring(&self) -> bool {
        // SeqCst: paired with the retiring store for the same handshake.
        self.retiring.load(Ordering::SeqCst)
    }
}

/// Outcome of a bounded private-ring checkout.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Checkout {
    /// The caller owns this pool slot until it calls [`RingPool::release`].
    Ring(usize),
    /// The authority stopped or was poisoned while waiting.
    Stopped,
    /// The absolute deadline passed before a slot became free.
    TimedOut,
}

/// The atomic slot set and waiter protocol of a bounded ring pool.
///
/// The pool owns no rings; the caller maps a returned slot index to its ring.
/// The pool gate is used only when no slot is free, never on the unsaturated
/// checkout path.
pub struct RingPool {
    /// One line per slot: each checkout and release writes only its own.
    slots: Box<[CacheLine<AtomicUsize>]>,
    waiters: AtomicUsize,
    gate: Mutex<()>,
    changed: Condvar,
    closed: AtomicBool,
}

impl RingPool {
    /// Build a pool of `slots` free slots; zero is clamped to one.
    #[must_use]
    pub fn new(slots: usize) -> Self {
        let slots = slots.max(1);
        Self {
            slots: (0..slots).map(|_| CacheLine(AtomicUsize::new(0))).collect(),
            waiters: AtomicUsize::new(0),
            gate: Mutex::new(()),
            changed: Condvar::new(),
            closed: AtomicBool::new(false),
        }
    }

    /// Number of pool slots.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.slots.len()
    }

    fn lock_gate(&self) -> MutexGuard<'_, ()> {
        self.gate.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Try one slot, starting at `hint`. One successful CAS marks it in use.
    #[must_use]
    pub fn try_checkout(&self, hint: usize) -> Option<usize> {
        // AcqRel: publish the new owner before it reads the slot's ring, and
        // observe the previous owner's release before reuse. A stale refusal
        // only leads to the ordered rescan under the gate.
        self.claim(hint, Ordering::AcqRel, Ordering::Acquire)
    }

    fn claim(&self, hint: usize, success: Ordering, failure: Ordering) -> Option<usize> {
        let count = self.slots.len();
        let start = hint % count;
        for offset in 0..count {
            let index = (start + offset) % count;
            if self.slots[index]
                .compare_exchange(0, 1, success, failure)
                .is_ok()
            {
                return Some(index);
            }
        }
        None
    }

    /// Return a checked-out slot and wake one waiter if any is registered.
    pub fn release(&self, slot: usize) {
        let Some(state) = self.slots.get(slot) else {
            return;
        };
        // SeqCst: returner half of the register-and-rescan handshake. The
        // waiter's `waiters` increment and rescan are ordered against this
        // store and the following load.
        state.store(0, Ordering::SeqCst);
        // SeqCst: read after the free store; see the module comment.
        if self.waiters.load(Ordering::SeqCst) != 0 {
            let _gate = self.lock_gate();
            self.changed.notify_one();
        }
    }

    /// Close the pool: every current and future wait returns `Stopped`.
    pub fn close(&self) {
        // SeqCst: publish the close before waking every registered waiter.
        self.closed.store(true, Ordering::SeqCst);
        let _gate = self.lock_gate();
        self.changed.notify_all();
    }

    /// Wait until a slot is free, the pool closes, `stop` becomes true or the
    /// deadline passes. `hint` selects the first slot examined on each try.
    ///
    /// The caller must not hold a slot when calling this. A waiter registers
    /// under the gate, rescans the slots, and only then parks, so a release
    /// that stores a slot free before reading the waiter count and a waiter
    /// that registers before its rescan cannot both miss each other.
    pub fn checkout_until(
        &self,
        hint: usize,
        deadline: Instant,
        mut stop: impl FnMut() -> bool,
    ) -> Checkout {
        loop {
            // SeqCst: observe close before checking slots.
            if self.closed.load(Ordering::SeqCst) || stop() {
                return Checkout::Stopped;
            }
            if let Some(slot) = self.try_checkout(hint) {
                // SeqCst: a close can race the successful CAS; do not hand
                // out a slot after close.
                if self.closed.load(Ordering::SeqCst) || stop() {
                    self.release(slot);
                    return Checkout::Stopped;
                }
                return Checkout::Ring(slot);
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return Checkout::TimedOut;
            };
            if remaining.is_zero() {
                return Checkout::TimedOut;
            }
            let guard = self.lock_gate();
            // SeqCst: register the waiter before rescanning, so a releaser
            // either observes this waiter or this waiter observes its slot.
            self.waiters.fetch_add(1, Ordering::SeqCst);
            // SeqCst also when a slot is refused: `release` stores the slot
            // and then reads `waiters`, both SeqCst. A release that missed
            // this waiter is then before this load, which sees the free slot;
            // a weaker load may read the older value and park past it.
            if let Some(slot) = self.claim(hint, Ordering::SeqCst, Ordering::SeqCst) {
                // Deregistration needs no order: a releaser that reads a count
                // too high only notifies without need. `SeqCst` keeps one
                // order on the counter; the `closed` loads below match the
                // `SeqCst` store in `close`.
                self.waiters.fetch_sub(1, Ordering::SeqCst);
                if self.closed.load(Ordering::SeqCst) || stop() {
                    if let Some(state) = self.slots.get(slot) {
                        // The gate is held here, so store directly instead of
                        // calling release, which would take the gate again.
                        state.store(0, Ordering::SeqCst);
                    }
                    drop(guard);
                    return Checkout::Stopped;
                }
                drop(guard);
                return Checkout::Ring(slot);
            }
            if self.closed.load(Ordering::SeqCst) || stop() {
                self.waiters.fetch_sub(1, Ordering::SeqCst);
                drop(guard);
                return Checkout::Stopped;
            }
            let (returned, _) = self
                .changed
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            self.waiters.fetch_sub(1, Ordering::SeqCst);
            drop(returned);
            // The loop rescans before checking the deadline: if a release
            // woke this waiter, it may still take the free slot and hand it
            // back through the normal return path.
        }
    }
}

#[cfg(all(test, feature = "loom"))]
mod loom_tests;
#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests;
