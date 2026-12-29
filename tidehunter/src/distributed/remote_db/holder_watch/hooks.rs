//! Points at which a test drops holder checks. Empty outside tests.

#[cfg(not(test))]
#[derive(Clone)]
pub(super) struct CheckHooks;

#[cfg(not(test))]
impl CheckHooks {
    pub(super) fn new() -> Self {
        Self
    }

    /// Whether the check of `owner` is sent.
    pub(super) fn send(&self, _owner: usize) -> bool {
        true
    }
}

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
#[cfg(test)]
pub(in crate::distributed::remote_db) use enabled::CheckHook;
#[cfg(test)]
pub(super) use enabled::CheckHooks;
