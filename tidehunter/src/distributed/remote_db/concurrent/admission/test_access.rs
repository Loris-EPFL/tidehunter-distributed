//! Access to admission that only tests use.
use super::{Admission, LocalDbError, WriteCredit, WriteGrant};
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
pub(in crate::distributed::remote_db) fn one_request(bytes: usize) -> WriteGrant {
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
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        self.reserve_grant(one_request(bytes), true, deadline, healthy)
    }
}
