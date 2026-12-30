//! Publication barrier for one fresh `DropCells` slot.
//!
//! The slot registers the barrier at allocation (the range gate held around
//! the allocate transaction), without waiting before READY. Nothing is
//! enumerated: the native index applies the range at the slot's version, so a
//! higher put into the range cannot publish ahead of the drop and a lower put
//! is already published. Higher sequences keep allocating, reaching their
//! owners and becoming durable meanwhile; only their publication waits for the
//! range.

use super::super::LocalDbError;
use super::core::WriteCore;
use super::publisher_actor::ColdWaiterGuard;
use super::range::RangeWait;
use std::time::{Duration, Instant};

impl WriteCore {
    /// Park a `DropCells` caller until no other fresh range holds the barrier.
    /// Holds only the range gate, which its condvar releases while parked; point
    /// admission never waits here.
    ///
    /// The barrier is released only on a tracker pass (a cursor crossing
    /// finalizes the range's prefix), and those wakes are batched behind the
    /// cursor backlog. This wait is a cold consumer of those passes: register
    /// as a waiter so a harvester publishing during the wait wakes the tracker,
    /// and re-wake on each short park slice, so neither a wake whose pass ran
    /// before the barrier was installed nor a coalesced-away wake can strand
    /// it.
    pub(super) fn wait_range_barrier(&self, deadline: Instant) -> Result<(), LocalDbError> {
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        loop {
            let slice_end = deadline.min(Instant::now() + Duration::from_millis(50));
            match self.range.wait_cleared(slice_end, || {
                self.concurrent_failure
                    .load(std::sync::atomic::Ordering::Acquire)
                    || self.reads.failed()
                    || self.stopped.load(std::sync::atomic::Ordering::Acquire)
            }) {
                RangeWait::Cleared => return Ok(()),
                RangeWait::Stopped => {
                    return Err(LocalDbError::new(
                        "write core requires recovery before the range barrier cleared",
                    ));
                }
                RangeWait::TimedOut => {
                    if Instant::now() >= deadline {
                        return Err(LocalDbError::new(
                            "DropCells deadline expired while an earlier range held the publication barrier",
                        ));
                    }
                    // The slice ended, not the deadline: re-wake the tracker
                    // and re-check; the guard keeps harvesters waking it on
                    // every publish meanwhile.
                    self.publisher.wake();
                }
            }
        }
    }
}
