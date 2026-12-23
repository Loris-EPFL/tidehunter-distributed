//! Admission of reads: the ring slots they claim and the block bytes they
//! hold.
//!
//! Each ring holds up to a fixed number of bytes without asking. A read with
//! more block bytes takes all of them from one [`ByteGate`] before it claims a
//! ring, and never waits for bytes while it holds a ring.
//!
//! [`RingPools`] splits the slots into a shared pool and a reserve per owner,
//! so the reads of one owner, dead or slow, never hold the reserve of another.

use std::collections::VecDeque;
use std::time::Instant;

use crate::read::{Checkout, RingPool};
use crate::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

/// Block bytes a read holds for one owner: `(owner, bytes)`.
pub type OwnerBytes = (usize, usize);

/// How a wait for bytes ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admit {
    /// The bytes are held until the same list is released.
    Granted {
        /// The call waited for them.
        waited: bool,
    },
    /// The deadline passed first.
    TimedOut,
    /// The gate closed first.
    Closed,
}

/// A byte budget granted in arrival order.
///
/// A read above the limit takes all of it, so it runs alone. With two or more
/// owners, an owner that holds bytes takes more only up to half the limit; a
/// waiter held back by that rule is passed by the waiters of other owners, not
/// by later ones of its own owner, so it cannot starve. A waiter held back by
/// the limit is passed by nobody.
#[derive(Debug)]
pub struct ByteGate {
    state: Mutex<Gate>,
}

#[derive(Debug)]
struct Gate {
    used: usize,
    owners: Box<[usize]>,
    /// Oldest first.
    waiting: VecDeque<Waiter>,
    /// Owners that an older waiter waits on, during one scan.
    blocked: Box<[bool]>,
    next: u64,
    closed: bool,
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    bytes: Box<[OwnerBytes]>,
    limit: usize,
    wake: Arc<Condvar>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Fits,
    OwnerFull,
    Full,
}

impl Gate {
    fn total(bytes: &[OwnerBytes], limit: usize) -> usize {
        bytes
            .iter()
            .fold(0, |total: usize, &(_, held)| total.saturating_add(held))
            .min(limit)
    }

    fn verdict(&self, bytes: &[OwnerBytes], limit: usize) -> Verdict {
        // One owner has nobody to leave bytes for.
        let share = if self.owners.len() > 1 {
            limit / 2
        } else {
            limit
        };
        let over_share = bytes.iter().any(|&(owner, held)| {
            self.blocked[owner]
                || (self.owners[owner] != 0 && self.owners[owner] + held.min(limit) > share)
        });
        if over_share {
            Verdict::OwnerFull
        } else if self.used + Self::total(bytes, limit) > limit {
            Verdict::Full
        } else {
            Verdict::Fits
        }
    }

    fn take(&mut self, bytes: &[OwnerBytes], limit: usize) {
        self.used += Self::total(bytes, limit);
        for &(owner, held) in bytes {
            self.owners[owner] += held.min(limit);
        }
    }

    /// Whether a new call may take `bytes` now without passing a waiter it
    /// must not pass.
    fn admits_new(&mut self, bytes: &[OwnerBytes], limit: usize) -> bool {
        self.blocked.fill(false);
        for index in 0..self.waiting.len() {
            let waiter = &self.waiting[index];
            if self.verdict(&waiter.bytes, waiter.limit) != Verdict::OwnerFull {
                return false;
            }
            for &(owner, _) in &self.waiting[index].bytes {
                self.blocked[owner] = true;
            }
        }
        self.verdict(bytes, limit) == Verdict::Fits
    }

    /// Grant every waiter that may run now, oldest first, and wake only them.
    fn grant(&mut self) {
        self.blocked.fill(false);
        let mut index = 0;
        while let Some(waiter) = self.waiting.get(index) {
            match self.verdict(&waiter.bytes, waiter.limit) {
                Verdict::Fits => {
                    let Some(waiter) = self.waiting.remove(index) else {
                        break;
                    };
                    self.take(&waiter.bytes, waiter.limit);
                    waiter.wake.notify_one();
                }
                Verdict::OwnerFull => {
                    for &(owner, _) in &self.waiting[index].bytes {
                        self.blocked[owner] = true;
                    }
                    index += 1;
                }
                Verdict::Full => break,
            }
        }
    }

    fn queued(&self, id: u64) -> bool {
        self.waiting.iter().any(|waiter| waiter.id == id)
    }

    /// Drop waiter `id`; those behind it may run now.
    fn leave(&mut self, id: u64) {
        self.waiting.retain(|waiter| waiter.id != id);
        self.grant();
    }
}

impl ByteGate {
    /// A gate for owners `0..owners`.
    #[must_use]
    pub fn new(owners: usize) -> Self {
        Self {
            state: Mutex::new(Gate {
                used: 0,
                owners: vec![0; owners].into_boxed_slice(),
                waiting: VecDeque::new(),
                blocked: vec![false; owners].into_boxed_slice(),
                next: 0,
                closed: false,
            }),
        }
    }

    // A panic under this lock leaves counts that only admit less or more
    // memory; the lock holds no I/O, so the poison is not propagated.
    fn lock(&self) -> MutexGuard<'_, Gate> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take `bytes`, at most `limit` in total, before `deadline`. Each owner
    /// appears once and is below the owner count.
    pub fn acquire(&self, bytes: &[OwnerBytes], limit: usize, deadline: Instant) -> Admit {
        let mut gate = self.lock();
        if gate.closed {
            return Admit::Closed;
        }
        if gate.admits_new(bytes, limit) {
            gate.take(bytes, limit);
            return Admit::Granted { waited: false };
        }
        let id = gate.next;
        gate.next += 1;
        let wake = Arc::new(Condvar::new());
        gate.waiting.push_back(Waiter {
            id,
            bytes: bytes.into(),
            limit,
            wake: Arc::clone(&wake),
        });
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                gate.leave(id);
                return Admit::TimedOut;
            }
            gate = wake
                .wait_timeout(gate, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
            // The releaser removes a waiter only after it took its bytes.
            if !gate.queued(id) {
                return Admit::Granted { waited: true };
            }
            if gate.closed {
                gate.leave(id);
                return Admit::Closed;
            }
        }
    }

    /// Return bytes taken by [`Self::acquire`] with the same list and limit.
    pub fn release(&self, bytes: &[OwnerBytes], limit: usize) {
        let mut gate = self.lock();
        gate.used -= Gate::total(bytes, limit);
        for &(owner, held) in bytes {
            gate.owners[owner] -= held.min(limit);
        }
        gate.grant();
    }

    /// Fail every current and later wait.
    pub fn close(&self) {
        let mut gate = self.lock();
        gate.closed = true;
        for waiter in &gate.waiting {
            waiter.wake.notify_one();
        }
    }

    /// Bytes held now.
    #[must_use]
    pub fn used(&self) -> usize {
        self.lock().used
    }

    /// Calls waiting for bytes now.
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.lock().waiting.len()
    }
}

/// How a claim of a ring slot ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    /// The caller owns this slot until [`RingPools::release`].
    Ring(usize),
    /// No shared slot is free for a read of several owners: split it, so that
    /// each part may use the reserve of its owner.
    Split,
    /// The pools closed or the caller stopped.
    Stopped,
    /// The deadline passed.
    TimedOut,
}

/// Ring slots split into a shared pool and a reserve per owner. With two or
/// more owners each keeps `slots / (4 * owners)` slots for its own reads, and
/// at least one while there are two slots per owner.
pub struct RingPools {
    shared: RingPool,
    /// Slots `shared_slots + owner * reserve_slots ..` belong to `owner`.
    reserves: Box<[RingPool]>,
    shared_slots: usize,
    reserve_slots: usize,
}

impl RingPools {
    /// `slots` slots, at least one, for owners `0..owners`.
    #[must_use]
    pub fn new(slots: usize, owners: usize) -> Self {
        let slots = slots.max(1);
        let reserve_slots = if owners > 1 {
            (slots / (4 * owners)).max(usize::from(slots >= 2 * owners))
        } else {
            0
        };
        let reserved = if reserve_slots == 0 { 0 } else { owners };
        let shared_slots = slots - reserved * reserve_slots;
        Self {
            shared: RingPool::new(shared_slots),
            reserves: (0..reserved)
                .map(|_| RingPool::new(reserve_slots))
                .collect(),
            shared_slots,
            reserve_slots,
        }
    }

    /// Slots of all pools.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.shared_slots + self.reserves.len() * self.reserve_slots
    }

    /// Slots each owner keeps for its own reads.
    #[must_use]
    pub fn reserve_slots(&self) -> usize {
        self.reserve_slots
    }

    /// Claim a slot. A read of one owner takes a shared slot, or else waits
    /// for the reserve of its owner. A read of several owners takes shared
    /// slots only and, when owners have reserves, does not wait for one.
    pub fn checkout(
        &self,
        hint: usize,
        owner: Option<usize>,
        deadline: Instant,
        mut stop: impl FnMut() -> bool,
    ) -> Claim {
        let reserve = owner.and_then(|owner| Some((owner, self.reserves.get(owner)?)));
        if self.reserves.is_empty() || (owner.is_some() && reserve.is_none()) {
            return claim(&self.shared, 0, hint, deadline, stop);
        }
        if let Some(slot) = self.shared.try_checkout(hint) {
            if stop() {
                self.shared.release(slot);
                return Claim::Stopped;
            }
            return Claim::Ring(slot);
        }
        match reserve {
            Some((owner, pool)) => {
                let base = self.shared_slots + owner * self.reserve_slots;
                claim(pool, base, hint, deadline, stop)
            }
            None => Claim::Split,
        }
    }

    /// Return a slot claimed by [`Self::checkout`] or [`Self::try_checkout`].
    pub fn release(&self, slot: usize) {
        match slot.checked_sub(self.shared_slots) {
            None => self.shared.release(slot),
            Some(reserved) => {
                if let Some(pool) = self.reserves.get(reserved / self.reserve_slots.max(1)) {
                    pool.release(reserved % self.reserve_slots.max(1));
                }
            }
        }
    }

    /// Claim any free slot without waiting.
    #[must_use]
    pub fn try_checkout(&self) -> Option<usize> {
        if let Some(slot) = self.shared.try_checkout(0) {
            return Some(slot);
        }
        self.reserves.iter().enumerate().find_map(|(owner, pool)| {
            let slot = pool.try_checkout(0)?;
            Some(self.shared_slots + owner * self.reserve_slots + slot)
        })
    }

    /// Close every pool: current and later claims stop.
    pub fn close(&self) {
        self.shared.close();
        for pool in &self.reserves {
            pool.close();
        }
    }
}

fn claim(
    pool: &RingPool,
    base: usize,
    hint: usize,
    deadline: Instant,
    stop: impl FnMut() -> bool,
) -> Claim {
    match pool.checkout_until(hint, deadline, stop) {
        Checkout::Ring(slot) => Claim::Ring(base + slot),
        Checkout::Stopped => Claim::Stopped,
        Checkout::TimedOut => Claim::TimedOut,
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests;
