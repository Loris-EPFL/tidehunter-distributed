//! Lock-free slot credit and a position-fingerprint coalescing table.
//!
//! Self-contained by design: only atomic words and plain values appear here.
//! No read-service type, metric or I/O type is referenced, so the concurrency
//! core is modelled under `shuttle` without the rest of the service. The owner
//! of these types records metrics from the returned outcomes.
//!
//! Both structures are the one-entry-per-slot state machine of the read-path
//! flight registry (`tidehunter/src/distributed/remote_db/pending_read.rs`):
//! [`SlotCredit`] decides who owns a slot, [`FingerprintTable`] decides whether
//! a slot's published key is visible to a coalescing lookup. The flight object
//! itself (an `ArcSwapWeak<ReadFlight>` in production) stays with the caller.

use crate::sync::{AtomicU64, AtomicUsize, Ordering};

const BITS_PER_WORD: usize = u64::BITS as usize;

/// Slots one lookup probes in the fingerprint table. A flight that cannot take
/// a slot inside its own window is left unindexed: a coalescing miss, never an
/// admission failure.
pub const PROBES: usize = 8;

/// Outcome of one bounded slot claim.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ClaimOutcome {
    /// Claimed slot, local to the owner, or `None` when every slot is busy or
    /// its previous signal has not retired.
    pub slot: Option<usize>,
    /// A compare-and-swap round lost to another thread. Nothing blocked.
    pub contended: bool,
}

/// One owner's free-slot credit, one bit per slot (1 = free).
///
/// A claim is a bounded compare-and-swap loop: it tries the caller's preferred
/// slots (the fingerprint probe window) first, then any free slot from a
/// rotating word hint. A release is one `fetch_or`. The owner releases exactly
/// once, when the last reference to the slot's flight goes away.
pub struct SlotCredit {
    free: Box<[AtomicU64]>,
    slots: usize,
    /// Rotating word hint. Relaxed: fairness only; the winning claim is the
    /// compare-and-swap itself.
    hint: AtomicUsize,
}

impl SlotCredit {
    /// Build credit for `slots` slots; zero is clamped to one.
    #[must_use]
    pub fn new(slots: usize) -> Self {
        let slots = slots.max(1);
        let words = slots.div_ceil(BITS_PER_WORD).max(1);
        let mut words_bits = vec![0u64; words];
        for (word, bits) in words_bits.iter_mut().enumerate() {
            let first = word * BITS_PER_WORD;
            let count = (slots - first).min(BITS_PER_WORD);
            *bits = if count == BITS_PER_WORD {
                u64::MAX
            } else {
                (1u64 << count) - 1
            };
        }
        Self {
            free: words_bits.into_iter().map(AtomicU64::new).collect(),
            slots,
            hint: AtomicUsize::new(0),
        }
    }

    /// The number of slots this credit owns.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.slots
    }

    /// Try `preferred` in order, then any free slot. `ready(slot)` reports
    /// whether that slot's previous signal retired; a slot whose signal has
    /// not retired is skipped, never waited for.
    #[must_use]
    pub fn claim(
        &self,
        preferred: impl IntoIterator<Item = usize>,
        ready: impl Fn(usize) -> bool,
    ) -> ClaimOutcome {
        let mut contended = false;
        for local in preferred {
            if local < self.slots && self.claim_local(local, &ready, &mut contended) {
                return ClaimOutcome {
                    slot: Some(local),
                    contended,
                };
            }
        }
        let words = self.free.len();
        // Relaxed: fairness only. The claim itself is the fetch-and below.
        let hint = self.hint.fetch_add(1, Ordering::Relaxed) % words;
        for offset in 0..words {
            let word = (hint + offset) % words;
            // Acquire: observe the previous owner's index clears before reuse.
            let mut bits = self.free[word].load(Ordering::Acquire);
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                let local = word * BITS_PER_WORD + bit;
                if local < self.slots && self.claim_local(local, &ready, &mut contended) {
                    return ClaimOutcome {
                        slot: Some(local),
                        contended,
                    };
                }
                bits &= bits - 1;
            }
        }
        ClaimOutcome {
            slot: None,
            contended,
        }
    }

    fn claim_local(
        &self,
        local: usize,
        ready: &impl Fn(usize) -> bool,
        contended: &mut bool,
    ) -> bool {
        let word = &self.free[local / BITS_PER_WORD];
        // Acquire: observe the previous owner's index clears before reuse.
        let bits = word.load(Ordering::Acquire);
        let mask = 1u64 << (local % BITS_PER_WORD);
        if bits & mask == 0 {
            return false;
        }
        if !ready(local) {
            return false;
        }
        // Wait-free claim: only the thread that observes its own bit set in
        // the previous word wins. A concurrent claim or release of another bit
        // of the same word cannot make this slot's claim fail (a plain
        // compare_exchange against the stale `bits` snapshot could).
        let previous = word.fetch_and(!mask, Ordering::AcqRel);
        if previous & mask != 0 {
            true
        } else {
            *contended = true;
            false
        }
    }

    /// Release one claimed slot. Idempotent; the owner calls it exactly once.
    pub fn release(&self, local: usize) {
        if local >= self.slots {
            return;
        }
        // Release: publish the slot's index clears and payload retirement
        // before the next claimant's Acquire fetch-and observes the bit.
        self.free[local / BITS_PER_WORD]
            .fetch_or(1u64 << (local % BITS_PER_WORD), Ordering::Release);
    }
}

/// Outcome of one fingerprint lookup.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FindOutcome<T> {
    /// The verified value, when a matched key also verified.
    pub value: Option<T>,
    /// Probed slots whose key did not match the lookup key.
    pub misses: u64,
}

/// One owner's slot-keyed position fingerprint table.
///
/// `keys[slot]` is a nonzero hash of the flight's first position (0 = no key).
/// A lookup probes a bounded window, reads each key with Acquire and calls the
/// verifier only on a match; the verifier upgrades the slot's flight and
/// compares the exact position, so a reused slot whose new key collides is
/// rejected. Publishing a key with Release after the slot's flight pointer has
/// been published is the no-lost-publish handshake.
pub struct FingerprintTable {
    keys: Box<[AtomicU64]>,
    slots: usize,
}

impl FingerprintTable {
    /// Build a table for `slots` slots; zero is clamped to one.
    #[must_use]
    pub fn new(slots: usize) -> Self {
        let slots = slots.max(1);
        Self {
            keys: (0..slots).map(|_| AtomicU64::new(0)).collect(),
            slots,
        }
    }

    /// First slot of `key`'s probe window.
    #[must_use]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "supported targets are 64-bit and the value is reduced modulo slots"
    )]
    pub fn window_start(&self, key: u64) -> usize {
        (key as usize) % self.slots
    }

    /// Whether `local` lies in `key`'s probe window.
    #[must_use]
    pub fn in_window(&self, key: u64, local: usize) -> bool {
        (local + self.slots - self.window_start(key)) % self.slots < PROBES.min(self.slots)
    }

    /// Probe the window for `key`; `verify(slot)` returns the value only when
    /// the slot's key matched and its flight covers the exact position.
    #[must_use]
    pub fn find<T>(&self, key: u64, mut verify: impl FnMut(usize) -> Option<T>) -> FindOutcome<T> {
        let start = self.window_start(key);
        let mut misses = 0u64;
        for offset in 0..PROBES.min(self.slots) {
            let local = (start + offset) % self.slots;
            // Acquire: pairs with `publish`'s Release, which follows the
            // flight-pointer publish on the same slot.
            if self.keys[local].load(Ordering::Acquire) != key {
                misses += 1;
                continue;
            }
            if let Some(value) = verify(local) {
                return FindOutcome {
                    value: Some(value),
                    misses,
                };
            }
        }
        FindOutcome {
            value: None,
            misses,
        }
    }

    /// Publish `key` at `slot`. The slot's flight pointer must already be
    /// visible; callers publish the weak reference first.
    ///
    /// # Panics
    ///
    /// Debug builds panic if `key` is zero, the table's no-key value.
    pub fn publish(&self, local: usize, key: u64) {
        self.publish_with(local, key, Ordering::Release);
    }

    fn publish_with(&self, local: usize, key: u64, order: Ordering) {
        if local < self.slots {
            debug_assert_ne!(key, 0, "zero is the table's no-key value");
            // Release: the flight pointer publish precedes the key, so a
            // reader that observes the key also observes the pointer.
            self.keys[local].store(key, order);
        }
    }

    /// Model-only weakened publish, kept so the shuttle model can show what
    /// the scheduling-only model cannot see: shuttle executes every atomic
    /// operation as `SeqCst` (`shuttle-std 0.1.5`, `sync/atomic/mod.rs`), so a
    /// `Relaxed` store is indistinguishable from the production `Release`
    /// store and no schedule exposes the difference. The detectable failure
    /// mode is the publication *order* (key before flight), which
    /// `slots/model_tests.rs` injects instead.
    #[cfg(feature = "shuttle")]
    pub fn publish_relaxed(&self, local: usize, key: u64) {
        self.publish_with(local, key, Ordering::Relaxed);
    }

    /// Clear `slot`. Call after the slot's flight pointer is cleared.
    pub fn clear(&self, local: usize) {
        if local < self.slots {
            // Release: a reader that acquires the cleared key is ordered after
            // the pointer clear that preceded it.
            self.keys[local].store(0, Ordering::Release);
        }
    }

    /// One slot's key, for the unit tests only.
    #[cfg(test)]
    #[must_use]
    pub fn key(&self, local: usize) -> u64 {
        self.keys[local].load(Ordering::Acquire)
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
