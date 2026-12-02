//! Lock-free slot credit and a position-fingerprint coalescing table.
//!
//! Self-contained by design: only `std` atomics and plain values appear here.
//! No read-service type, metric or I/O type is referenced, so the concurrency
//! core can be moved into a small crate (for example `tidehunter-sync-core`)
//! with `shuttle` atomics shims and modelled without the rest of the service.
//! The owner of these types records metrics from the returned outcomes.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const BITS_PER_WORD: usize = u64::BITS as usize;

/// Slots one lookup probes in the fingerprint table. A flight that cannot take
/// a slot inside its own window is left unindexed: a coalescing miss, never an
/// admission failure.
pub(crate) const PROBES: usize = 8;

/// Outcome of one bounded slot claim.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ClaimOutcome {
    /// Claimed slot, local to the owner, or `None` when every slot is busy or
    /// its previous signal has not retired.
    pub(crate) slot: Option<usize>,
    /// A compare-and-swap round lost to another thread. Nothing blocked.
    pub(crate) contended: bool,
}

/// One owner's free-slot credit, one bit per slot (1 = free).
///
/// A claim is a bounded compare-and-swap loop: it tries the caller's preferred
/// slots (the fingerprint probe window) first, then any free slot from a
/// rotating word hint. A release is one `fetch_or`. The owner releases exactly
/// once, when the last reference to the slot's flight goes away.
pub(crate) struct SlotCredit {
    free: Box<[AtomicU64]>,
    slots: usize,
    /// Rotating word hint. Relaxed: fairness only; the winning claim is the
    /// compare-and-swap itself.
    hint: AtomicUsize,
}

impl SlotCredit {
    pub(crate) fn new(slots: usize) -> Self {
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

    pub(crate) fn slots(&self) -> usize {
        self.slots
    }

    /// Try `preferred` in order, then any free slot. `ready(slot)` reports
    /// whether that slot's previous signal retired; a slot whose signal has
    /// not retired is skipped, never waited for.
    pub(crate) fn claim(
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
        let hint = self.hint.fetch_add(1, Ordering::Relaxed) % words;
        for offset in 0..words {
            let word = (hint + offset) % words;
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
    pub(crate) fn release(&self, local: usize) {
        if local >= self.slots {
            return;
        }
        self.free[local / BITS_PER_WORD]
            .fetch_or(1u64 << (local % BITS_PER_WORD), Ordering::Release);
    }
}

/// Outcome of one fingerprint lookup.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct FindOutcome<T> {
    /// The verified value, when a matched key also verified.
    pub(crate) value: Option<T>,
    /// Probed slots whose key did not match the lookup key.
    pub(crate) misses: u64,
}

/// One owner's slot-keyed position fingerprint table.
///
/// `keys[slot]` is a nonzero hash of the flight's first position (0 = no key).
/// A lookup probes a bounded window, reads each key with Acquire and calls the
/// verifier only on a match; the verifier upgrades the slot's flight and
/// compares the exact position, so a reused slot whose new key collides is
/// rejected. Publishing a key with Release after the slot's flight pointer has
/// been published is the no-lost-publish handshake.
pub(crate) struct FingerprintTable {
    keys: Box<[AtomicU64]>,
    slots: usize,
}

impl FingerprintTable {
    pub(crate) fn new(slots: usize) -> Self {
        let slots = slots.max(1);
        Self {
            keys: (0..slots).map(|_| AtomicU64::new(0)).collect(),
            slots,
        }
    }

    pub(crate) fn window_start(&self, key: u64) -> usize {
        (key as usize) % self.slots
    }

    pub(crate) fn in_window(&self, key: u64, local: usize) -> bool {
        (local + self.slots - self.window_start(key)) % self.slots < PROBES.min(self.slots)
    }

    /// Probe the window for `key`; `verify(slot)` returns the value only when
    /// the slot's key matched and its flight covers the exact position.
    pub(crate) fn find<T>(
        &self,
        key: u64,
        mut verify: impl FnMut(usize) -> Option<T>,
    ) -> FindOutcome<T> {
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
    pub(crate) fn publish(&self, local: usize, key: u64) {
        if local < self.slots {
            debug_assert_ne!(key, 0, "zero is the table's no-key value");
            self.keys[local].store(key, Ordering::Release);
        }
    }

    /// Clear `slot`. Call after the slot's flight pointer is cleared.
    pub(crate) fn clear(&self, local: usize) {
        if local < self.slots {
            self.keys[local].store(0, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(crate) fn key(&self, local: usize) -> u64 {
        self.keys[local].load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests;
