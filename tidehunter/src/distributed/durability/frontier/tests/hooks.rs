use parking_lot::Condvar;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(in crate::distributed::durability::frontier) struct Counts {
    /// Flush waits that reached their first park.
    pub(in crate::distributed::durability::frontier) parked_flush_waits: u64,
    /// Syncer rounds that found unsynced data with nothing due.
    pub(in crate::distributed::durability::frontier) undue_rounds: u64,
    /// Completions that woke the syncer.
    pub(in crate::distributed::durability::frontier) completion_wakes: u64,
    pub(in crate::distributed::durability::frontier) appended_batches: u64,
    pub(in crate::distributed::durability::frontier) synced_batches: u64,
    /// The appended batches at the last capture, and when it was taken.
    captured: Option<(u64, Instant)>,
    /// When the oldest unsynced appended position was appended.
    pub(in crate::distributed::durability::frontier) unsynced_since: Option<Instant>,
    pub(in crate::distributed::durability::frontier) peak_lag_bytes: u64,
    pub(in crate::distributed::durability::frontier) peak_lag_batches: u64,
    pub(in crate::distributed::durability::frontier) peak_lag_age: Duration,
    pub(in crate::distributed::durability::frontier) fsync_calls: u64,
    pub(in crate::distributed::durability::frontier) fsync_failures: u64,
    pub(in crate::distributed::durability::frontier) fsync_bytes: u64,
    pub(in crate::distributed::durability::frontier) fsync_batches: u64,
    pub(in crate::distributed::durability::frontier) max_batches_per_fsync: u64,
    pub(in crate::distributed::durability::frontier) flush_requests: u64,
    pub(in crate::distributed::durability::frontier) flush_waits: u64,
    pub(in crate::distributed::durability::frontier) flush_wait_ns: u64,
    pub(in crate::distributed::durability::frontier) flush_wait_max_ns: u64,
}

impl Counts {
    pub(in crate::distributed::durability::frontier) fn appended(
        &mut self,
        batches: u64,
        first_unsynced: bool,
    ) {
        self.appended_batches += batches;
        if first_unsynced {
            self.unsynced_since = Some(Instant::now());
        }
    }

    pub(in crate::distributed::durability::frontier) fn completion_wake(&mut self) {
        self.completion_wakes += 1;
    }

    pub(in crate::distributed::durability::frontier) fn flush_requested(&mut self) {
        self.flush_requests += 1;
    }

    pub(in crate::distributed::durability::frontier) fn parked_flush_wait(&mut self) {
        self.parked_flush_waits += 1;
    }

    pub(in crate::distributed::durability::frontier) fn flush_waited(
        &mut self,
        waiting: Stopwatch,
    ) {
        let blocked = u64::try_from(waiting.0.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.flush_waits += 1;
        self.flush_wait_ns = self.flush_wait_ns.saturating_add(blocked);
        self.flush_wait_max_ns = self.flush_wait_max_ns.max(blocked);
    }

    pub(in crate::distributed::durability::frontier) fn undue_round(&mut self) {
        self.undue_rounds += 1;
    }

    pub(in crate::distributed::durability::frontier) fn captured(&mut self, lag_bytes: u64) {
        let now = Instant::now();
        let age = now.saturating_duration_since(self.unsynced_since.unwrap_or(now));
        self.peak_lag_bytes = self.peak_lag_bytes.max(lag_bytes);
        self.peak_lag_batches = self
            .peak_lag_batches
            .max(self.appended_batches - self.synced_batches);
        self.peak_lag_age = self.peak_lag_age.max(age);
        self.captured = Some((self.appended_batches, now));
    }

    pub(in crate::distributed::durability::frontier) fn synced(
        &mut self,
        bytes: u64,
        more_unsynced: bool,
    ) {
        let (batches, taken) = self
            .captured
            .unwrap_or((self.appended_batches, Instant::now()));
        let covered = batches.saturating_sub(self.synced_batches);
        self.synced_batches = batches;
        self.fsync_calls += 1;
        self.fsync_bytes += bytes;
        self.fsync_batches += covered;
        self.max_batches_per_fsync = self.max_batches_per_fsync.max(covered);
        // Positions appended during the fsync are older than "now"; the capture
        // instant is an upper bound of their age.
        self.unsynced_since = more_unsynced.then_some(taken);
    }

    pub(in crate::distributed::durability::frontier) fn sync_failed(&mut self) {
        self.fsync_failures += 1;
    }
}

#[derive(Default)]
pub(in crate::distributed::durability::frontier) struct Signal {
    /// Notified after each counted event, under the state lock.
    pub(in crate::distributed::durability::frontier) parked: Condvar,
}

impl Signal {
    pub(in crate::distributed::durability::frontier) fn notify(&self) {
        self.parked.notify_all();
    }
}

pub(in crate::distributed::durability::frontier) struct Stopwatch(Instant);

impl Stopwatch {
    pub(in crate::distributed::durability::frontier) fn start() -> Self {
        Self(Instant::now())
    }
}
