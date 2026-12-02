//! Preflight of one fresh `DropCells` slot under the publication barrier.
//!
//! The slot registers the barrier at allocation (the range gate held around the
//! allocate transaction) and waits for the contiguous lower prefix before
//! READY. Nothing is enumerated: the native index applies the range at the
//! slot's version, so a higher put into the range cannot publish ahead of the
//! drop and a lower put is already published. Higher sequences keep allocating,
//! reaching their owners and becoming durable meanwhile; only their publication
//! waits for the range.

use super::super::LocalDbError;
use super::core::WriteCore;
use super::range::RangeWait;
use std::time::Instant;

impl WriteCore {
    /// Park a `DropCells` caller until no other fresh range holds the barrier.
    /// Holds only the range gate, which its condvar releases while parked; point
    /// admission never waits here.
    pub(super) fn wait_range_barrier(&self, deadline: Instant) -> Result<(), LocalDbError> {
        match self.range.wait_cleared(deadline, || {
            self.concurrent_failure
                .load(std::sync::atomic::Ordering::Acquire)
                || self.reads.failed()
                || self.stopped.load(std::sync::atomic::Ordering::Acquire)
        }) {
            RangeWait::Cleared => Ok(()),
            RangeWait::Stopped => Err(LocalDbError::new(
                "write core requires recovery before the range barrier cleared",
            )),
            RangeWait::TimedOut => Err(LocalDbError::new(
                "DropCells deadline expired while an earlier range held the publication barrier",
            )),
        }
    }

    /// Wait until every sequence below `sequence` resolved, so the range is
    /// published immediately after a prefix whose effects all precede it in
    /// version order. No publication can then interleave a point write inside
    /// the range between the prefix and the drop. A failure here precedes the
    /// first WAL byte and aborts the slot without effect.
    pub(super) fn wait_drop_cells_prefix(
        &self,
        sequence: u64,
        deadline: Instant,
    ) -> Result<(), LocalDbError> {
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
            if Instant::now() >= deadline {
                return Err(LocalDbError::new(
                    "DropCells deadline expired before its lower prefix resolved",
                ));
            }
            // A crossing, a failure notification and the deadline all re-enter
            // the checks at the top of the loop; none needs its own branch.
            let _ = self.floor.wait_until(sequence, deadline, || {
                self.concurrent_failure
                    .load(std::sync::atomic::Ordering::Acquire)
                    || self.reads.failed()
                    || self.stopped.load(std::sync::atomic::Ordering::Acquire)
            });
        }
    }
}
