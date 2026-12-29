//! Access to the concurrent facade that only tests use.
use super::super::write_core::core::WriteCore;
use super::super::{BatchVersion, LocalDbError, RemoteDatabase, WriteMetricsSnapshot};
use super::{Admission, ConcurrentRemoteDatabase, WriteCredit, WriteGrant};
use std::sync::Arc;
use std::time::Instant;

/// Every dimension the admission ledger charges.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::distributed::remote_db) struct AdmissionCharges {
    pub requests: usize,
    pub bytes: usize,
    pub slots: usize,
    pub partition_batches: usize,
    pub partition_records: usize,
    pub partition_bytes: usize,
}

/// The grant of one request of `bytes`.
pub(super) fn one_request(bytes: usize) -> WriteGrant {
    WriteGrant {
        requests: 1,
        bytes,
        ..WriteGrant::default()
    }
}

impl Admission {
    pub(in crate::distributed::remote_db) fn queued_waiters(&self) -> usize {
        self.queue.lock().queued()
    }

    pub(in crate::distributed::remote_db) fn charges(&self) -> AdmissionCharges {
        let (requests, bytes, slots) = self.ledger.held();
        let mut charges = AdmissionCharges {
            requests,
            bytes,
            slots,
            ..AdmissionCharges::default()
        };
        for owner in 0..self.ledger.owners() {
            let (batches, records, bytes) = self.ledger.held_by(owner);
            charges.partition_batches += batches;
            charges.partition_records += records;
            charges.partition_bytes += bytes;
        }
        charges
    }

    /// Waits on the drained condvar until `done` holds. Every release path
    /// notifies it through grant_waiters once no request credit remains, so
    /// callers must not hold an unreleased request credit while waiting.
    pub(in crate::distributed::remote_db) fn wait_charges(
        &self,
        deadline: Instant,
        done: impl Fn(AdmissionCharges) -> bool,
    ) -> bool {
        let mut queues = self.queue.lock();
        self.ledger.raise();
        let done = loop {
            if done(self.charges()) {
                break true;
            }
            if self.drained.wait_until(&mut queues, deadline).timed_out() {
                break done(self.charges());
            }
        };
        self.ledger.lower(1);
        done
    }

    pub(in crate::distributed::remote_db) fn reserve(
        &self,
        bytes: usize,
        healthy: impl Fn() -> Result<(), LocalDbError>,
    ) -> Result<WriteCredit<'_>, LocalDbError> {
        self.reserve_grant(one_request(bytes), true, healthy)
    }
}

impl ConcurrentRemoteDatabase {
    /// The shared write engine, for the hooks a crash or checkpoint test
    /// installs before it drives the adapter.
    pub(in crate::distributed::remote_db) fn core_for_test(&self) -> &Arc<WriteCore> {
        &self.database.core
    }

    pub(in crate::distributed::remote_db) fn database_for_test(&self) -> Arc<RemoteDatabase> {
        Arc::clone(&self.database)
    }
}

impl ConcurrentRemoteDatabase {
    /// One metrics snapshot that waits for every lock, so tests never see the
    /// "unavailable" answer of [`Self::try_visit_write_metrics`].
    pub(crate) fn visit_write_metrics(&self, visit: impl FnOnce(WriteMetricsSnapshot)) {
        visit(WriteMetricsSnapshot {
            authority: self.database.core.stats.write(),
            pipeline: self.pipeline_stats(),
            read_cache: self.cache.stats(),
        });
    }

    /// The publication watermark: every batch below it is visible.
    pub(crate) fn published_cut(&self) -> Result<BatchVersion, LocalDbError> {
        self.ensure_healthy()?;
        let cut = self.table.current();
        self.ensure_healthy()?;
        Ok(cut)
    }
}
