//! Off-worker group commit for the synchronous witness ledger.
//!
//! At the synchronous tier a witness epoch may not be acknowledged before the
//! record covering it is on the device. Doing that `fdatasync` on the owner
//! worker serialises every write behind a local fsync, so one committer thread
//! per owner stream owns the ledger instead:
//!
//! * the worker appends nothing; it hands a [`CommitRecord`] to the bounded
//!   [`COMMIT_QUEUE_CAPACITY`](tidehunter_sync_core::committer::COMMIT_QUEUE_CAPACITY) channel (`try_send`, so it can never block in
//!   an I/O wait) and stops releasing above the last synced record;
//! * the committer drains everything pending, appends each record with one
//!   positioned write, performs ONE `fdatasync` for the whole batch, compacts
//!   when the record budget is due (also off the worker), then publishes the
//!   last synced record and wakes the worker's existing bounded wait;
//! * the release gate advances only from the published record, so the
//!   ordering stays absolute: data CQE durable -> record durable -> ack.
//!
//! One committer per owner stream, not per coordinator: each ledger file is
//! written by exactly one stream and each sync is per file, so a shared
//! committer would add cross-stream coordination without amortising any
//! syscall. The channel carries at most [`COMMIT_QUEUE_CAPACITY`](tidehunter_sync_core::committer::COMMIT_QUEUE_CAPACITY) records (a
//! full queue means the worker keeps its frames unreleased and retries on the
//! next pass — the existing write window is the backpressure). Shutdown closes
//! the channel, drains the pending batch, syncs it, and joins the thread with
//! a bounded wait; a sync error marks the stream failed and stops the
//! committer, and the worker fail-stops without acknowledging anything.
//!
//! The coordination itself (channel, batch loop, last-synced map, sticky
//! failure, bounded shutdown) is the shuttle-modelled core in
//! `tidehunter-sync-core`; this module supplies the ledger I/O and the
//! completion descriptor it owns.

use super::commit::CommitLedger;
use super::commit::CommitRecord;
use std::os::fd::RawFd;
use std::sync::Arc;
use tidehunter_sync_core::committer::{CommitItem, GroupCommit, Shared};

impl CommitItem for CommitRecord {
    fn epoch(&self) -> u64 {
        self.epoch
    }
}

/// The worker's completion descriptor. The committer owns the duplicate and
/// closes it when the closure that signals it is dropped on the committer
/// thread, which is also where the original `run` closed it.
struct CommitWake(Option<RawFd>);

impl CommitWake {
    /// Duplicate `wake` so the committer owns its write end; a missing wake only
    /// costs the worker's 1 ms wait clamp.
    fn new(wake: Option<RawFd>) -> Self {
        let owned = wake.and_then(|fd| {
            // SAFETY: dup reads one valid descriptor number and returns a new
            // owned descriptor or -1; it touches no memory.
            let duplicated = unsafe { libc::dup(fd) };
            (duplicated >= 0).then_some(duplicated)
        });
        Self(owned)
    }

    fn signal(&self) {
        let Some(fd) = self.0 else {
            return;
        };
        let value = 1u64.to_ne_bytes();
        // SAFETY: fd is the duplicated eventfd this committer owns, and value is
        // readable for eight bytes for the duration of the call.
        unsafe {
            let _ = libc::write(fd, value.as_ptr().cast(), value.len());
        }
    }
}

impl Drop for CommitWake {
    fn drop(&mut self) {
        if let Some(fd) = self.0 {
            // SAFETY: fd is the duplicate this type owns and closes exactly once.
            unsafe {
                libc::close(fd);
            }
        }
    }
}

/// The worker's handle to one stream's committer. Dropping it shuts the
/// committer down; `shutdown` is idempotent and bounded.
pub(crate) struct CommitCommitter {
    core: GroupCommit<CommitRecord>,
}

impl CommitCommitter {
    /// Move `ledger` to a committer thread. `wake` is the worker's registered
    /// completion eventfd, duplicated so the committer owns its write end.
    pub(crate) fn start(ledger: CommitLedger, wake: Option<RawFd>) -> std::io::Result<Self> {
        let mut ledger = ledger;
        let flush = move |batch: &[CommitRecord]| -> Result<(), String> {
            for record in batch {
                ledger.append(*record).map_err(|error| error.to_string())?;
            }
            // One sync covers every record of this batch, and any record a
            // later batch appends (the sync is a barrier over the file, not
            // over the batch).
            ledger.sync().map_err(|error| error.to_string())?;
            ledger
                .compact_if_due(true)
                .map_err(|error| error.to_string())?;
            Ok(())
        };
        let wake = CommitWake::new(wake);
        let shared = Arc::new(Shared::new());
        let core = GroupCommit::start(shared, flush, move || wake.signal())?;
        Ok(Self { core })
    }

    /// Hand one record to the committer. `Full` is ordinary backpressure: the
    /// caller keeps the frame unreleased and retries on a later pass. The
    /// record is not lost, because the caller only advances its hand-off end
    /// on `Ok`.
    pub(crate) fn try_commit(
        &self,
        record: CommitRecord,
    ) -> Result<(), std::sync::mpsc::TrySendError<CommitRecord>> {
        self.core.try_commit(record)
    }

    /// The shared state the worker reads.
    pub(crate) fn shared(&self) -> &Arc<Shared<CommitRecord>> {
        self.core.shared()
    }

    /// Drain the pending batch, sync it, join with a bounded wait. A timeout
    /// or a join error leaves the stream marked failed: the worker must not
    /// acknowledge past the last published record.
    pub(crate) fn shutdown(&mut self) {
        self.core.shutdown();
    }
}

impl Drop for CommitCommitter {
    fn drop(&mut self) {
        self.shutdown();
    }
}
