//! Points at which a test lapses a lease or drops renewals. Empty outside tests.

#[cfg(not(test))]
#[derive(Default)]
pub(super) struct StampHooks;

#[cfg(not(test))]
impl StampHooks {
    /// Whether a test forced the lapse.
    pub(super) fn lapsed(&self) -> bool {
        false
    }
}

#[cfg(not(test))]
#[derive(Clone)]
pub(super) struct RenewHooks;

#[cfg(not(test))]
impl RenewHooks {
    pub(super) fn new() -> Self {
        Self
    }

    /// Whether the renewal request of `owner` is sent.
    pub(super) fn send(&self, _owner: usize) -> bool {
        true
    }
}

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
#[cfg(test)]
pub(in crate::distributed::remote_db) use enabled::SendHook;
#[cfg(test)]
pub(super) use enabled::{RenewHooks, StampHooks};
