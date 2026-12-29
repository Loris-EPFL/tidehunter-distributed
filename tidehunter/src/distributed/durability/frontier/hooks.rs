//! Observation points of the frontier for its tests; empty types in a
//! production build.

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
#[cfg(test)]
pub(super) use enabled::{Counts, Signal};

/// Events counted under the frontier's state lock.
#[cfg(not(test))]
#[derive(Default)]
pub(super) struct Counts;

#[cfg(not(test))]
impl Counts {
    #[inline]
    pub(super) fn completion_wake(&mut self) {}
    #[inline]
    pub(super) fn parked_flush_wait(&mut self) {}
    #[inline]
    pub(super) fn undue_round(&mut self) {}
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
