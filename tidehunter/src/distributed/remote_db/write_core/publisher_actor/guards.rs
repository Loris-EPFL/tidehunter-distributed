//! Guards of a publishing thread: quiescence counts, the fail-stop on an
//! abandoned apply and the return of terminal admission charges.

use super::super::super::LocalDbError;
use super::super::core::WriteCore;
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounters;
use crate::distributed::remote_db::concurrent::WriteGrant;
use crate::distributed::sharded_counter::ShardedCounter;
use crate::distributed::types::BatchVersion;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

/// RAII decrement of one quiescence count. Declared
/// inside [`PublisherHandle::publish_one`](super::PublisherHandle::publish_one),
/// so every exit path — early returns and errors included — returns the count
/// exactly once.
pub(super) struct HarvestGuard<'a>(pub(super) &'a AtomicUsize);

/// RAII return of one `harvesters_in_flight` entry, on the thread that made it.
pub(super) struct HarvesterGuard<'a>(pub(super) &'a ShardedCounter);

impl Drop for HarvesterGuard<'_> {
    fn drop(&mut self) {
        // Release: pairs with the Acquire sum in `drain_and_stop`, so a zero
        // read orders after this harvester's last slot touch and handoff.
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl Drop for HarvestGuard<'_> {
    fn drop(&mut self) {
        // Release: the bounded quiescence wait in `drain_and_stop` loads
        // Acquire, so observing zero orders after this harvester's last
        // slot touch (rustguides #ed2df6, The Rustonomicon: atomic
        // ordering hand-offs).
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// The publications that are timed: every 64th sequence, the stride of the row
/// shards' hold samples.
pub(super) const PUBLISH_SAMPLE_STRIDE: u64 = 64;

/// Records one sampled publication's wall time on every exit path, as the
/// actor's busy sample records one pass. Evidence only.
pub(super) struct PublishOneTimer<'a> {
    started: Instant,
    counters: &'a LiveNvmeCounters,
}

impl<'a> PublishOneTimer<'a> {
    pub(super) fn new(counters: &'a LiveNvmeCounters) -> Self {
        Self {
            started: Instant::now(),
            counters,
        }
    }
}

impl Drop for PublishOneTimer<'_> {
    fn drop(&mut self) {
        self.counters
            .record_publish_one(super::super::super::elapsed(self.started));
    }
}

/// Fail-stops the database if the applying thread unwinds or leaves an error
/// path before the batch reaches terminal completion. Always dropped outside
/// `slot.data`: `finish_failure` locks every live slot.
pub(super) struct ApplyGuard<'a> {
    core: &'a WriteCore,
    sequence: u64,
    armed: bool,
}

impl<'a> ApplyGuard<'a> {
    pub(super) fn new(core: &'a WriteCore, sequence: u64) -> Self {
        Self {
            core,
            sequence,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }

    pub(super) fn fail(mut self, cause: &LocalDbError) {
        self.armed = false;
        self.core.begin_failure(cause);
        self.core.finish_failure();
    }
}

impl Drop for ApplyGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let version = BatchVersion {
            epoch: self.core.epoch,
            sequence: self.sequence,
        };
        let error = LocalDbError::unknown(version, "publication apply panicked");
        self.core.begin_failure(&error);
        self.core.finish_failure();
    }
}

/// The admission charges of the versions one pass made terminal, copied under
/// their slot guards and returned in one release when dropped. It owns only
/// local values and a reference to the core, so slot reuse cannot change them.
/// Drop it outside every slot lock.
pub(in crate::distributed::remote_db::write_core) struct ChargeToken<'a> {
    core: &'a WriteCore,
    charge: WriteGrant,
}

impl<'a> ChargeToken<'a> {
    pub(in crate::distributed::remote_db::write_core) fn new(core: &'a WriteCore) -> Self {
        Self {
            core,
            charge: WriteGrant::default(),
        }
    }

    /// Adds one version's charge. A charge of another owner returns the held
    /// ones first, so call it outside every slot lock.
    pub(in crate::distributed::remote_db::write_core) fn add(&mut self, more: WriteGrant) {
        if let Some(owner) = more.owner
            && !self.charge.add_owner(owner)
        {
            self.release();
            self.charge.owner = Some(owner);
        }
        self.charge.requests += more.requests;
        self.charge.bytes += more.bytes;
        self.charge.slots += more.slots;
    }

    fn release(&mut self) {
        let charge = std::mem::take(&mut self.charge);
        if charge.is_empty() {
            return;
        }
        if let Some(owner) = &charge.owner {
            self.core.test_hooks.terminal_return(owner);
        }
        // Outside every slot lock, so a fail-stop here cannot deadlock.
        if let Err(error) = self.core.admission.release(&charge) {
            self.core.begin_failure(&error);
            self.core.finish_failure();
        }
    }
}

impl Drop for ChargeToken<'_> {
    fn drop(&mut self) {
        self.release();
    }
}
