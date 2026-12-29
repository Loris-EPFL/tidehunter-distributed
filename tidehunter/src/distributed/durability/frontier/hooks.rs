//! Observation points of the frontier for its tests; empty types in a
//! production build, which keeps no counter and reads no clock for them.

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
#[cfg(test)]
pub(super) use enabled::{Counts, Signal, Stopwatch};

/// Events counted under the frontier's state lock.
#[cfg(not(test))]
#[derive(Default)]
pub(super) struct Counts;

#[cfg(not(test))]
impl Counts {
    /// An append published `batches`; it is the first one above the synced
    /// frontier when `first_unsynced`.
    #[inline]
    pub(super) fn appended(&mut self, _batches: u64, _first_unsynced: bool) {}
    /// An append finished a fragment and woke the syncer.
    #[inline]
    pub(super) fn completion_wake(&mut self) {}
    /// A caller asked for a sync.
    #[inline]
    pub(super) fn flush_requested(&mut self) {}
    /// A flush wait parks for the first time.
    #[inline]
    pub(super) fn parked_flush_wait(&mut self) {}
    /// A wait that parked ended.
    #[inline]
    pub(super) fn flush_waited(&mut self, _waiting: Stopwatch) {}
    /// The syncer found unsynced data and nothing due.
    #[inline]
    pub(super) fn undue_round(&mut self) {}
    /// The syncer picked a sync target `lag_bytes` above the synced frontier.
    #[inline]
    pub(super) fn captured(&mut self, _lag_bytes: u64) {}
    /// A sync made `bytes` durable; `more_unsynced` when appends passed it.
    #[inline]
    pub(super) fn synced(&mut self, _bytes: u64, _more_unsynced: bool) {}
    #[inline]
    pub(super) fn sync_failed(&mut self) {}
}

/// Wakes a test that waits for one of those events.
#[cfg(not(test))]
#[derive(Default)]
pub(super) struct Signal;

#[cfg(not(test))]
impl Signal {
    #[inline]
    pub(super) fn notify(&self) {}
}

/// Times a flush wait.
#[cfg(not(test))]
pub(super) struct Stopwatch;

#[cfg(not(test))]
impl Stopwatch {
    #[inline]
    pub(super) fn start() -> Self {
        Self
    }
}
