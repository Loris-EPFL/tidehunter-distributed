//! Preflight of one fresh `DropCells` slot under the publication barrier.
//!
//! The slot registers the barrier at allocation (the range gate held around
//! the allocate transaction) and waits for the contiguous lower prefix before
//! READY. Nothing is enumerated: the native index applies the range at the
//! slot's version, so a higher put into the range cannot publish ahead of the
//! drop and a lower put is already published. Higher sequences keep allocating,
//! reaching their owners and becoming durable meanwhile; only their publication
//! waits for the range.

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
    /// Parallel publication: the barrier is released only on a tracker pass (a
    /// cursor crossing finalizes the range's prefix), and those wakes are
    /// batched behind the cursor backlog. This wait is a cold consumer of those
    /// passes: register as a waiter so a harvester publishing during the wait
    /// wakes the tracker, and re-wake on each short park slice, so neither a
    /// wake whose pass ran before the barrier was installed nor a coalesced-away
    /// wake can strand it. A no-op registration and an unsliced park in default
    /// mode.
    pub(super) fn wait_range_barrier(&self, deadline: Instant) -> Result<(), LocalDbError> {
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        loop {
            let slice_end = if self.config.parallel_publication {
                deadline.min(Instant::now() + Duration::from_millis(50))
            } else {
                deadline
            };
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
                    if !self.config.parallel_publication || Instant::now() >= deadline {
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

    /// Wait until every sequence below `sequence` resolved, so the range is
    /// published immediately after a prefix whose effects all precede it in
    /// version order. No publication can then interleave a point write inside
    /// the range between the prefix and the drop. A failure here precedes the
    /// first WAL byte and aborts the slot without effect.
    ///
    /// Parallel publication: the floor advances only on a tracker pass, and
    /// those wakes are batched behind the cursor backlog. This wait is a cold
    /// consumer of those passes: register as a waiter and re-wake on each
    /// short park slice, so the crossing that advances the floor to `sequence`
    /// can never be stranded by a coalesced-away wake.
    pub(super) fn wait_drop_cells_prefix(
        &self,
        sequence: u64,
        deadline: Instant,
    ) -> Result<(), LocalDbError> {
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        loop {
            self.ensure_healthy()?;
            if self.floor.value() == sequence {
                return Ok(());
            }
            if self.floor.value() > sequence {
                return Err(LocalDbError::new(
                    "publication passed an unresolved DropCells slot",
                ));
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(LocalDbError::new(
                    "DropCells deadline expired before its lower prefix resolved",
                ));
            }
            // A crossing, a failure notification and the deadline all re-enter
            // the checks at the top of the loop; none needs its own branch. In
            // parallel mode each park is a short slice that re-wakes the
            // tracker, so the crossing that advances the floor to `sequence`
            // cannot be missed.
            let slice_end = if self.config.parallel_publication {
                deadline.min(now + Duration::from_millis(50))
            } else {
                deadline
            };
            let _ = self.floor.wait_until(sequence, slice_end, || {
                self.concurrent_failure
                    .load(std::sync::atomic::Ordering::Acquire)
                    || self.reads.failed()
                    || self.stopped.load(std::sync::atomic::Ordering::Acquire)
            });
            if self.config.parallel_publication {
                self.publisher.wake();
            }
        }
    }
}
