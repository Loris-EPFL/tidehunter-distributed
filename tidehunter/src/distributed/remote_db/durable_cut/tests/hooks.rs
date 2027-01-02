use super::super::{CutRecord, DurableCut, OwnerShared, RECORD};
use crate::distributed::storage::read_metadata;
use crate::distributed::tcp::TcpError;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Counters are `Relaxed`: a test polls one until it moves, and waits for the
/// event, not for data behind the value.
#[derive(Default)]
pub(in crate::distributed::remote_db) struct PollHooks {
    /// The poller's next poll reports a lost wait.
    lose_wait: AtomicBool,
    park_entries: AtomicU64,
    park_samples: AtomicU64,
    nudges: AtomicU64,
}

impl PollHooks {
    pub(in crate::distributed::remote_db) fn nudged(&self) {
        self.nudges.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::distributed::remote_db) fn parking(&self) {
        self.park_entries.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::distributed::remote_db) fn parked(&self) {
        self.park_samples.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::distributed::remote_db) fn polled<T>(
        &self,
        outcome: Result<T, TcpError>,
    ) -> Result<T, TcpError> {
        // Relaxed: the test arms it before the nudge that makes the poll.
        if self.lose_wait.swap(false, Ordering::Relaxed) {
            Err(TcpError::wait_unavailable("injected lost wait"))
        } else {
            outcome
        }
    }
}

/// Persisted truncation entries (zero when no record exists).
pub(in crate::distributed::remote_db) fn truncation_count_for_test(path: &Path) -> usize {
    read_metadata::<CutRecord>(&path.join(RECORD)).map_or(0, |record| record.truncations.len())
}

impl DurableCut {
    fn hook(&self, owner: usize, read: impl Fn(&PollHooks) -> &AtomicU64) -> u64 {
        self.shared
            .owners
            .get(owner)
            .map_or(0, |state: &OwnerShared| {
                read(&state.hooks).load(Ordering::Relaxed)
            })
    }

    /// How many times the poller of `owner` completed its idle park.
    pub(in crate::distributed::remote_db) fn park_samples(&self, owner: usize) -> u64 {
        self.hook(owner, |hooks| &hooks.park_samples)
    }

    /// How many times the poller of `owner` entered its idle park.
    pub(in crate::distributed::remote_db) fn park_entries(&self, owner: usize) -> u64 {
        self.hook(owner, |hooks| &hooks.park_entries)
    }

    /// How many nudge requests `wait_through` issued to `owner`.
    pub(in crate::distributed::remote_db) fn owner_nudges(&self, owner: usize) -> u64 {
        self.hook(owner, |hooks| &hooks.nudges)
    }

    /// The next poll of `owner` reports a lost wait.
    pub(in crate::distributed::remote_db) fn lose_next_wait(&self, owner: usize) {
        if let Some(state) = self.shared.owners.get(owner) {
            state.hooks.lose_wait.store(true, Ordering::Relaxed);
        }
    }
}
