//! Retries of calls a server refused as busy without applying them: Aerospike's
//! `DeviceOverload` and `KeyBusy` and TiKV's `ServerIsBusy`. An outcome that is
//! unknown is never retried. The wait is part of the refused call's latency.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use crate::backend::RefusalCounts;

const FIRST_DELAY: Duration = Duration::from_millis(1);
const LONGEST_DELAY: Duration = Duration::from_millis(50);

/// What one client retried since it was opened.
#[derive(Default)]
pub(crate) struct Refusals {
    retries: AtomicU64,
    waited_ns: AtomicU64,
}

impl Refusals {
    /// The retry budget of one call: it may wait until `limit` after now.
    pub(crate) fn call(&self, limit: Duration) -> Backoff<'_> {
        Backoff {
            counts: self,
            started: Instant::now(),
            limit,
            delay: FIRST_DELAY,
        }
    }

    pub(crate) fn counts(&self) -> RefusalCounts {
        // Statistics only: nothing is published through them.
        RefusalCounts {
            retries: self.retries.load(Ordering::Relaxed),
            waited_ns: self.waited_ns.load(Ordering::Relaxed),
        }
    }
}

pub(crate) struct Backoff<'a> {
    counts: &'a Refusals,
    started: Instant,
    limit: Duration,
    delay: Duration,
}

impl Backoff<'_> {
    /// Wait before the next attempt. `false` once the call's time is spent: the
    /// refusal then is the call's result.
    pub(crate) async fn wait(&mut self) -> bool {
        let left = self.limit.saturating_sub(self.started.elapsed());
        if left.is_zero() {
            return false;
        }
        let pause = self.delay.min(left);
        tokio::time::sleep(pause).await;
        self.delay = (self.delay * 2).min(LONGEST_DELAY);
        self.counts.retries.fetch_add(1, Ordering::Relaxed);
        let paused = u64::try_from(pause.as_nanos()).unwrap_or(u64::MAX);
        self.counts.waited_ns.fetch_add(paused, Ordering::Relaxed);
        true
    }
}

#[cfg(test)]
mod tests;
