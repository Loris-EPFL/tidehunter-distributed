//! The pooled read rings, one per slot, and their counters.

use super::*;

/// One pooled read ring and the counters already folded from it. It is boxed,
/// so a hand-over between the slab, a call and the reaper moves one pointer and
/// not the ring state.
pub(super) struct ReadRing {
    pub(super) io: LiveIo,
    pub(super) recorded: LiveIoStats,
}

impl ReadRing {
    pub(super) fn record_stats(&mut self, counters: Option<&Arc<LiveNvmeCounters>>) {
        if let Some(counters) = counters {
            let delta = self.io.fold_read_stats(&mut self.recorded);
            record_read_io_delta(counters, delta, false);
        }
    }
}

/// One slot's idle ring.
type RingSlot = CacheLine<Mutex<Option<Box<ReadRing>>>>;

pub(super) struct RingSlab {
    slots: Box<[RingSlot]>,
    /// One metrics producer per slot, registered with its first ring, so that
    /// calls on different rings write different counters. A scrape sums them.
    producers: Box<[OnceLock<Arc<LiveNvmeCounters>>]>,
    metrics: Option<Arc<LiveNvmeMetrics>>,
    /// The producer for a slot the registry could not serve.
    shared_counters: Option<Arc<LiveNvmeCounters>>,
    pub(super) pool: Arc<RingPools>,
    pub(super) max_bytes: usize,
    pub(super) hooks: ReadHooks,
}

impl RingSlab {
    pub(super) fn new(
        max_rings: usize,
        owners: usize,
        max_bytes: usize,
        metrics: Option<Arc<LiveNvmeMetrics>>,
        shared_counters: Option<Arc<LiveNvmeCounters>>,
    ) -> Self {
        let pool = Arc::new(RingPools::new(max_rings, owners));
        let count = pool.slots();
        Self {
            slots: (0..count).map(|_| CacheLine(Mutex::new(None))).collect(),
            producers: (0..count).map(|_| OnceLock::new()).collect(),
            metrics,
            shared_counters,
            pool,
            max_bytes,
            hooks: Default::default(),
        }
    }

    /// The counters the ring of `slot` records into.
    pub(super) fn counters(&self, slot: usize) -> Option<&Arc<LiveNvmeCounters>> {
        self.producers
            .get(slot)
            .and_then(OnceLock::get)
            .or(self.shared_counters.as_ref())
    }

    /// Take the ring of one checked-out slot, creating it lazily on first use.
    pub(super) fn take_ring(&self, slot: usize) -> Result<Box<ReadRing>, LocalDbError> {
        let mut guard = self.slots[slot].lock();
        if let Some(ring) = guard.take() {
            return Ok(ring);
        }
        // The ring must hold one largest member even when the budget is
        // smaller: admission lets such a member run alone.
        let ring = LiveIo::new_read_ring(
            LIVE_BLOCK_SIZE,
            READ_RING_ENTRIES,
            self.max_bytes.max(MAX_MEMBER_BLOCK_BYTES),
        )
        .map_err(|error| LocalDbError::new(format!("create read ring: {error}")))?;
        if let Some(metrics) = &self.metrics
            && self.producers[slot].get().is_none()
            && let Ok(counters) = metrics.register()
        {
            // The slot has one owner, so nothing else sets this cell.
            let _ = self.producers[slot].set(counters);
        }
        self.hooks.ring_created();
        Ok(Box::new(ReadRing {
            io: ring,
            recorded: LiveIoStats::default(),
        }))
    }

    /// Return an idle ring to its slot and wake one waiting caller.
    pub(super) fn put(&self, slot: usize, ring: Box<ReadRing>) {
        *self.slots[slot].lock() = Some(ring);
        self.pool.release(slot);
    }

    /// Drop a ring that can no longer serve reads (a recorded ring failure
    /// with no outstanding operations) and make the slot available for a fresh
    /// lazy ring.
    pub(super) fn discard(&self, slot: usize, ring: Box<ReadRing>) {
        drop(ring);
        self.pool.release(slot);
    }
}
