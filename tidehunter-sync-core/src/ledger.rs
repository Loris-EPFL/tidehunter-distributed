//! The counters of write admission: what the writes in flight hold, in total
//! and per owner.
//!
//! A grant adds its charge and takes it back when it does not fit. A release
//! subtracts it. Neither takes a lock while no caller waits.
//!
//! One grant larger than a byte limit is taken while no byte of that limit is
//! held, and then nothing else is taken until it returns.
//!
//! # Protocol
//!
//! The gate counts the queued waiters and the threads that watch for a
//! release, plus a closed bit. Only the holder of the caller's queue mutex
//! writes it.
//!
//! - A caller takes without the mutex only while the gate is [open](Ledger::open),
//!   so no later caller passes a queued one.
//! - A waiter [raises](Ledger::raise) the gate and then tries again, both under
//!   the mutex, before it parks.
//! - Every subtraction, of a release or of a grant that did not fit, is
//!   followed by a read of the gate. A non-zero value obliges the thread to
//!   take the mutex and serve the queues.
//!
//! Every access to a counter and to the gate is `SeqCst`: in the single total
//! order the subtracting thread reads the raised gate, or the waiter reads the
//! subtraction. With `Release` and `Acquire` a write and a later read of another
//! word may pass each other on both sides, and the waiter sleeps for ever.

use crate::CacheLine;
use crate::sync::{AtomicU64, AtomicUsize, Ordering};

/// One segment's charge. A grant and each part of it are of this type.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Charge {
    pub requests: usize,
    pub bytes: usize,
    /// Ring slots: one per new version.
    pub slots: usize,
    /// `None` before a version's charge is added and once every charge has
    /// moved to its slot.
    pub owner: Option<OwnerCharge>,
}

/// Unfinished work of one owner: a version until its terminal state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OwnerCharge {
    pub owner: usize,
    pub batches: usize,
    pub records: usize,
    pub bytes: usize,
}

impl Charge {
    /// Adds one version's owner work; a segment names one owner. `false` when
    /// `more` names another owner or a count overflows.
    #[must_use]
    pub fn add_owner(&mut self, more: OwnerCharge) -> bool {
        let Some(held) = &mut self.owner else {
            self.owner = Some(more);
            return true;
        };
        let sums = (
            held.batches.checked_add(more.batches),
            held.records.checked_add(more.records),
            held.bytes.checked_add(more.bytes),
        );
        let (Some(batches), Some(records), Some(bytes)) = sums else {
            return false;
        };
        if held.owner != more.owner {
            return false;
        }
        (held.batches, held.records, held.bytes) = (batches, records, bytes);
        true
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.requests == 0 && self.bytes == 0 && self.slots == 0 && self.owner.is_none()
    }

    /// Takes `part`, which this charge holds, out of it.
    pub fn subtract(&mut self, part: &Self) {
        self.requests -= part.requests;
        self.bytes -= part.bytes;
        self.slots -= part.slots;
        if let (Some(held), Some(part)) = (&mut self.owner, part.owner) {
            held.batches -= part.batches;
            held.records -= part.records;
            held.bytes -= part.bytes;
            if held.batches == 0 {
                self.owner = None;
            }
        }
    }
}

/// The limits a grant must fit.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub requests: usize,
    /// Bytes of all owners; while none are held, one grant of any size fits.
    /// Such a grant waits for an empty budget and later callers queue behind
    /// it, so an owner that stalls while it holds bytes stops the new writes of
    /// every owner until the waiting grant's admission deadline.
    pub bytes: usize,
    pub slots: usize,
    /// Batches of one owner.
    pub share: usize,
    /// Bytes of one owner that already holds some; an owner holding none takes
    /// one grant of any size.
    pub owner_bytes: usize,
}

/// Bits of the low half of a packed word.
const LOW_BITS: u32 = 40;
const LOW_MASK: u64 = (1 << LOW_BITS) - 1;
/// The largest count the high half of a packed word takes, with room for the
/// adds of grants that will be taken back.
pub const MAX_PACKED_HIGH: usize = 1 << 23;

/// Two counts in one word, so that one atomic add charges both.
fn pack(high: usize, low: usize) -> u64 {
    ((high as u64) << LOW_BITS).wrapping_add(low as u64)
}

fn unpack(word: u64) -> (usize, usize) {
    ((word >> LOW_BITS) as usize, (word & LOW_MASK) as usize)
}

fn within(held: usize, more: usize, limit: usize) -> bool {
    held.checked_add(more).is_some_and(|total| total <= limit)
}

#[derive(Debug, Default)]
struct Total {
    /// Requests (high) and bytes (low) of all owners.
    requests_bytes: AtomicU64,
    slots: AtomicUsize,
}

#[derive(Debug, Default)]
struct Owner {
    /// Batches (high) and records (low).
    work: AtomicU64,
    bytes: AtomicUsize,
}

/// Highest requests and bytes of any grant; diagnostics.
#[derive(Debug, Default)]
struct Peaks {
    requests: AtomicUsize,
    bytes: AtomicUsize,
}

const CLOSED: usize = 1 << (usize::BITS - 1);

#[derive(Debug)]
pub struct Ledger {
    total: CacheLine<Total>,
    owners: Box<[CacheLine<Owner>]>,
    gate: CacheLine<AtomicUsize>,
    peaks: CacheLine<Peaks>,
}

impl Ledger {
    #[must_use]
    pub fn new(owners: usize) -> Self {
        Self {
            total: CacheLine::default(),
            owners: (0..owners).map(|_| CacheLine::default()).collect(),
            gate: CacheLine::default(),
            peaks: CacheLine::default(),
        }
    }

    #[must_use]
    pub fn owners(&self) -> usize {
        self.owners.len()
    }

    /// No waiter, no watcher, not closed: a new caller may take without the
    /// queue mutex.
    #[must_use]
    pub fn open(&self) -> bool {
        self.gate.load(Ordering::SeqCst) == 0
    }

    /// Takes `charge` when it fits; `fits_owner` judges the owner's new batch
    /// and record counts. `false` leaves the counters as before, and the caller
    /// must then serve the queues if the gate is not open: a retry of another
    /// thread may have failed on this attempt.
    #[must_use]
    pub fn try_take(
        &self,
        charge: &Charge,
        limits: &Limits,
        fits_owner: impl FnOnce(usize, usize) -> bool,
    ) -> bool {
        if let Some(more) = charge.owner {
            let owner = &self.owners[more.owner];
            let (batches, records) = unpack(
                owner
                    .work
                    .fetch_add(pack(more.batches, more.records), Ordering::SeqCst),
            );
            let bytes = owner.bytes.fetch_add(more.bytes, Ordering::SeqCst);
            let fits = within(batches, more.batches, limits.share)
                && (bytes == 0 || within(bytes, more.bytes, limits.owner_bytes))
                && fits_owner(batches + more.batches, records + more.records);
            if !fits {
                self.subtract_owner(more);
                return false;
            }
        }
        let (requests, bytes) = unpack(
            self.total
                .requests_bytes
                .fetch_add(pack(charge.requests, charge.bytes), Ordering::SeqCst),
        );
        let slots = self.total.slots.fetch_add(charge.slots, Ordering::SeqCst);
        if !(within(requests, charge.requests, limits.requests)
            && (bytes == 0 || within(bytes, charge.bytes, limits.bytes))
            && within(slots, charge.slots, limits.slots))
        {
            self.subtract(charge);
            return false;
        }
        // Relaxed: diagnostics. The load keeps the line shared once warm.
        let (requests, bytes) = (requests + charge.requests, bytes + charge.bytes);
        if requests > self.peaks.requests.load(Ordering::Relaxed) {
            self.peaks.requests.fetch_max(requests, Ordering::Relaxed);
        }
        if bytes > self.peaks.bytes.load(Ordering::Relaxed) {
            self.peaks.bytes.fetch_max(bytes, Ordering::Relaxed);
        }
        true
    }

    fn subtract_owner(&self, part: OwnerCharge) -> bool {
        let owner = &self.owners[part.owner];
        let (batches, records) = unpack(
            owner
                .work
                .fetch_sub(pack(part.batches, part.records), Ordering::SeqCst),
        );
        let bytes = owner.bytes.fetch_sub(part.bytes, Ordering::SeqCst);
        part.batches <= batches && part.records <= records && part.bytes <= bytes
    }

    /// Subtracts `part`, one atomic update per word it names. `false` when a
    /// counter held less.
    fn subtract(&self, part: &Charge) -> bool {
        let mut held = part.owner.is_none_or(|owner| self.subtract_owner(owner));
        if part.requests != 0 || part.bytes != 0 {
            let (requests, bytes) = unpack(
                self.total
                    .requests_bytes
                    .fetch_sub(pack(part.requests, part.bytes), Ordering::SeqCst),
            );
            held &= part.requests <= requests && part.bytes <= bytes;
        }
        if part.slots != 0 {
            held &= part.slots <= self.total.slots.fetch_sub(part.slots, Ordering::SeqCst);
        }
        held
    }

    /// Restores what a refused release subtracted.
    fn add_back(&self, part: &Charge) {
        if let Some(owner) = part.owner {
            let counters = &self.owners[owner.owner];
            counters
                .work
                .fetch_add(pack(owner.batches, owner.records), Ordering::SeqCst);
            counters.bytes.fetch_add(owner.bytes, Ordering::SeqCst);
        }
        self.total
            .requests_bytes
            .fetch_add(pack(part.requests, part.bytes), Ordering::SeqCst);
        self.total.slots.fetch_add(part.slots, Ordering::SeqCst);
    }

    /// Returns a charge. `Ok(true)` obliges the caller to serve the queues.
    ///
    /// # Errors
    /// The counters held less than `part`: the accounting is broken, and they
    /// stay as they were.
    pub fn release(&self, part: &Charge) -> Result<bool, Overdrawn> {
        if part
            .owner
            .is_some_and(|owner| owner.owner >= self.owners.len())
        {
            return Err(Overdrawn);
        }
        if !self.subtract(part) {
            self.add_back(part);
            return Err(Overdrawn);
        }
        Ok(!self.open())
    }

    /// [`Self::release`] with the gate read before the subtraction, the lost
    /// wake-up that the model detects.
    #[cfg(all(test, feature = "shuttle"))]
    fn release_reading_the_gate_first(&self, part: &Charge) -> bool {
        let serve = !self.open();
        assert!(self.subtract(part), "the model releases what it holds");
        serve
    }

    /// The owner whose share, byte share or `fits_owner` rule `charge` would
    /// overflow now.
    #[must_use]
    pub fn blocking_owner(
        &self,
        charge: &Charge,
        limits: &Limits,
        fits_owner: impl FnOnce(usize, usize) -> bool,
    ) -> Option<usize> {
        let more = charge.owner?;
        let (batches, records, bytes) = self.held_by(more.owner);
        let fits = within(batches, more.batches, limits.share)
            && (bytes == 0 || within(bytes, more.bytes, limits.owner_bytes))
            && fits_owner(
                batches.saturating_add(more.batches),
                records.saturating_add(more.records),
            );
        (!fits).then_some(more.owner)
    }

    /// Whether `charge` fits the limits of all owners now.
    #[must_use]
    pub fn fits_total(&self, charge: &Charge, limits: &Limits) -> bool {
        let (requests, bytes, slots) = self.held();
        within(requests, charge.requests, limits.requests)
            && (bytes == 0 || within(bytes, charge.bytes, limits.bytes))
            && within(slots, charge.slots, limits.slots)
    }

    /// Requests, bytes and slots of all owners.
    #[must_use]
    pub fn held(&self) -> (usize, usize, usize) {
        let (requests, bytes) = unpack(self.total.requests_bytes.load(Ordering::SeqCst));
        (requests, bytes, self.total.slots.load(Ordering::SeqCst))
    }

    /// Batches, records and bytes of one owner.
    #[must_use]
    pub fn held_by(&self, owner: usize) -> (usize, usize, usize) {
        let owner = &self.owners[owner];
        let (batches, records) = unpack(owner.work.load(Ordering::SeqCst));
        (batches, records, owner.bytes.load(Ordering::SeqCst))
    }

    /// One owner's unfinished batches as a routing hint.
    #[must_use]
    pub fn batches_of(&self, owner: usize) -> usize {
        // Relaxed: a hint; the grant checks the share.
        unpack(self.owners[owner].work.load(Ordering::Relaxed)).0
    }

    /// Highest requests and bytes of any grant.
    #[must_use]
    pub fn peaks(&self) -> (usize, usize) {
        (
            self.peaks.requests.load(Ordering::Relaxed),
            self.peaks.bytes.load(Ordering::Relaxed),
        )
    }

    /// One more waiter or watcher. Under the queue mutex.
    pub fn raise(&self) {
        self.gate.fetch_add(1, Ordering::SeqCst);
    }

    /// `count` waiters or watchers left. Under the queue mutex.
    pub fn lower(&self, count: usize) {
        self.gate.fetch_sub(count, Ordering::SeqCst);
    }

    /// Stops every take without the mutex for good. Under the queue mutex.
    pub fn close(&self) {
        self.gate.fetch_or(CLOSED, Ordering::SeqCst);
    }

    #[must_use]
    pub fn closed(&self) -> bool {
        self.gate.load(Ordering::SeqCst) & CLOSED != 0
    }
}

/// A release of more than the counters held.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Overdrawn;

#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
