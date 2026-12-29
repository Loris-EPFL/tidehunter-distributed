//! Observers of the frontier and its syncer for the durability tests.

use super::*;

/// A WAL position with the number of batches covered up to it since the frontier started.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FrontierPoint {
    pub end: u64,
    pub batches: u64,
}

/// Snapshot of the frontier counters. Lag is appended minus synced.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct FrontierStats {
    pub appended: FrontierPoint,
    pub synced: FrontierPoint,
    pub lag_bytes: u64,
    pub lag_batches: u64,
    /// Age of the oldest appended-but-unsynced position, zero when synced. An upper-bound
    /// estimate during an fsync: positions appended while the fsync runs count from the
    /// fsync start, which can only overestimate their age.
    pub lag_age: Duration,
    /// Largest lag observed at the start of any fsync.
    pub peak_lag_bytes: u64,
    pub peak_lag_batches: u64,
    pub peak_lag_age: Duration,
    pub pending_completions: usize,
    pub peak_pending_completions: usize,
    /// Completions that blocked on the full out-of-order buffer.
    pub completion_full_waits: u64,
    pub fsync_calls: u64,
    pub fsync_failures: u64,
    /// Bytes and batches made durable by successful fsyncs.
    pub fsync_bytes: u64,
    pub fsync_batches: u64,
    pub max_batches_per_fsync: u64,
    /// Explicit flush requests, the subset whose wait blocked on the condition
    /// variable, and their blocked time. A wait that finds its condition already
    /// true (or the frontier failed or stopped) without parking is not counted.
    pub flush_requests: u64,
    pub flush_waits: u64,
    pub flush_wait_ns: u64,
    pub flush_wait_max_ns: u64,
}

impl Frontier {
    /// A frontier with the default capacity and the native sync cadence for owner WAL
    /// fragments of `fragment_bytes`, starting at `start`.
    pub fn new(start: u64, fragment_bytes: u64) -> Result<Arc<Self>, FrontierError> {
        Self::with_config(FrontierConfig::new(start, fragment_bytes))
    }

    /// Both frontiers with their batch counts, read under one lock acquisition.
    #[must_use]
    pub fn points(&self) -> (FrontierPoint, FrontierPoint) {
        let st = self.state.lock();
        (
            FrontierPoint {
                end: st.appended_end,
                batches: st.appended_batches,
            },
            FrontierPoint {
                end: st.synced_end,
                batches: st.synced_batches,
            },
        )
    }

    /// Record that `batches` batches occupying `[start, end)` are completely written,
    /// in any order relative to other completions. Advances the appended frontier over
    /// every now-contiguous completion. Blocks while the out-of-order buffer is full
    /// (see the module documentation).
    pub fn complete(&self, start: u64, end: u64, batches: u64) -> Result<(), FrontierError> {
        let mut st = self.state.lock();
        self.complete_locked(&mut st, Some(start), end, batches)
    }

    /// Test wait for a passive syncer round: return once `synced_end >= target`
    /// without raising a sync demand. Panics are never part of this path.
    pub(in crate::distributed::durability) fn wait_synced_passive(
        &self,
        target: u64,
        deadline: Instant,
    ) -> Result<(), FrontierError> {
        let mut st = self.state.lock();
        loop {
            if st.synced_end >= target {
                return Ok(());
            }
            if st.failure.is_some() {
                return Err(FrontierError::Failed);
            }
            if st.syncer_exited {
                return Err(FrontierError::Stopped);
            }
            if self.synced_cv.wait_until(&mut st, deadline).timed_out() && st.synced_end < target {
                return Err(FrontierError::Timeout);
            }
        }
    }

    /// Test barrier: block until `count` flush waits have parked at least once. Panics
    /// with a message if `deadline` (a hang guard, never a premise) passes first.
    ///
    /// `flush_waits` counts only waits that park. A test that releases an fsync while a
    /// flusher may still be before its park races the flusher: the flusher can find the
    /// target synced and not wait at all. Releasing the fsync only after this barrier
    /// returns removes that race.
    pub(in crate::distributed::durability) fn wait_parked_flush_waits(
        &self,
        count: u64,
        deadline: Instant,
    ) {
        self.wait_test_counter("parked flush waits", count, deadline, |st| {
            st.hooks.parked_flush_waits
        });
    }

    /// Test hook: how many times the syncer found unsynced data but nothing due.
    pub(in crate::distributed::durability) fn undue_rounds(&self) -> u64 {
        self.state.lock().hooks.undue_rounds
    }

    /// Test hook: how many completions woke the syncer.
    pub(in crate::distributed::durability) fn completion_wakes(&self) -> u64 {
        self.state.lock().hooks.completion_wakes
    }

    /// Test barrier: wake the syncer and block until it has evaluated its cadence with
    /// unsynced data and found nothing due, more times than `baseline` (read through
    /// [`Frontier::undue_rounds`] before the completion under test). Panics with a message
    /// if `deadline` (a hang guard, never a premise) passes first.
    ///
    /// A test that asserts "nothing was synced" after this barrier asserts it at a point
    /// where the syncer provably ran its policy on the data, so the check cannot pass
    /// because the syncer was merely late.
    pub(in crate::distributed::durability) fn wait_undue_rounds_above(
        &self,
        baseline: u64,
        deadline: Instant,
    ) {
        // A completion inside a fragment does not wake the syncer; this wake is the
        // spurious one the syncer must tolerate. The lock keeps it from being lost.
        {
            let _state = self.state.lock();
            self.syncer_cv.notify_one();
        }
        self.wait_test_counter("undue syncer rounds", baseline + 1, deadline, |st| {
            st.hooks.undue_rounds
        });
    }

    /// Wait on the hook signal until `read(state) >= target`. The counters live under the
    /// state lock, so a satisfied check is ordered after the event it counts.
    fn wait_test_counter(
        &self,
        what: &str,
        target: u64,
        deadline: Instant,
        read: impl Fn(&State) -> u64,
    ) {
        let mut st = self.state.lock();
        while read(&st) < target {
            let timed_out = self.hooks.parked.wait_until(&mut st, deadline).timed_out();
            assert!(
                !timed_out || read(&st) >= target,
                "{what} stayed below {target} (now {}) before the hang-guard deadline",
                read(&st)
            );
        }
    }

    /// Test barrier: block until `count` writers counted a full-buffer wait. The count is
    /// taken under the state lock right before the writer parks, so a test that sees it
    /// knows the writer is parked. Panics with a message if `deadline` (a hang guard,
    /// never a premise) passes first.
    pub(in crate::distributed::durability) fn wait_full_waits(&self, count: u64, deadline: Instant) {
        self.wait_test_counter("completion full waits", count, deadline, |st| {
            st.counters.completion_full_waits
        });
    }

    /// True once [`Frontier::stop`] ran: the syncer is on its final drain.
    #[must_use]
    pub fn stopping(&self) -> bool {
        self.state.lock().stopping
    }

    #[must_use]
    pub fn stats(&self) -> FrontierStats {
        self.stats_with(Instant::now)
    }

    /// The statistics as seen at `now`: only `lag_age` depends on the time. A test passes
    /// a chosen time, so it checks the age without a wait.
    #[must_use]
    pub(in crate::distributed::durability) fn stats_at(&self, now: Instant) -> FrontierStats {
        self.stats_with(|| now)
    }

    /// `clock` is called inside the state lock and only when unsynced data exists, as
    /// `Instant::elapsed` was before the split.
    fn stats_with(&self, clock: impl FnOnce() -> Instant) -> FrontierStats {
        let st = self.state.lock();
        let c = &st.counters;
        FrontierStats {
            appended: FrontierPoint {
                end: st.appended_end,
                batches: st.appended_batches,
            },
            synced: FrontierPoint {
                end: st.synced_end,
                batches: st.synced_batches,
            },
            lag_bytes: st.appended_end - st.synced_end,
            lag_batches: st.appended_batches - st.synced_batches,
            lag_age: st.unsynced_since.map_or(Duration::ZERO, |since| {
                clock().saturating_duration_since(since)
            }),
            peak_lag_bytes: c.peak_lag_bytes,
            peak_lag_batches: c.peak_lag_batches,
            peak_lag_age: c.peak_lag_age,
            pending_completions: st.pending.len(),
            peak_pending_completions: c.peak_pending,
            completion_full_waits: c.completion_full_waits,
            fsync_calls: c.fsync_calls,
            fsync_failures: c.fsync_failures,
            fsync_bytes: c.fsync_bytes,
            fsync_batches: c.fsync_batches,
            max_batches_per_fsync: c.max_batches_per_fsync,
            flush_requests: c.flush_requests,
            flush_waits: c.flush_waits,
            flush_wait_ns: c.flush_wait_ns,
            flush_wait_max_ns: c.flush_wait_max_ns,
        }
    }
}

impl Syncer {
    #[must_use]
    pub fn frontier(&self) -> &Arc<Frontier> {
        &self.frontier
    }
}
