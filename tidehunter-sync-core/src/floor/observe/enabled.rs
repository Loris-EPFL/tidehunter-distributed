use super::super::PublishedFloor;
use crate::sync::{AtomicU64, Ordering};

pub(in crate::floor) struct Counters {
    /// Shards whose gate a waiter took: "a covered caller touches no lock".
    gate_acquisitions: AtomicU64,
    /// Watermark loads, paired with `gate_acquisitions`.
    checks: AtomicU64,
}

impl Counters {
    pub(in crate::floor) fn new() -> Self {
        Self {
            gate_acquisitions: AtomicU64::new(0),
            checks: AtomicU64::new(0),
        }
    }

    // Relaxed throughout: a test reads these as evidence; no decision and no
    // other memory depends on them.
    pub(in crate::floor) fn checked(&self) {
        self.checks.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::floor) fn gate_taken(&self) {
        self.gate_acquisitions.fetch_add(1, Ordering::Relaxed);
    }
}

impl PublishedFloor {
    /// Shard gates taken by waiters.
    #[must_use]
    pub fn gate_acquisitions(&self) -> u64 {
        self.counters.gate_acquisitions.load(Ordering::Relaxed)
    }

    /// Watermark loads.
    #[must_use]
    pub fn checks(&self) -> u64 {
        self.counters.checks.load(Ordering::Relaxed)
    }

    /// Waiters currently parked, summed over the shards. Relaxed: a test polls
    /// it until it moves; the park is what it waits for, not the exact count.
    #[must_use]
    pub fn parked_waiters(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.waiters.load(Ordering::Relaxed))
            .sum()
    }
}
