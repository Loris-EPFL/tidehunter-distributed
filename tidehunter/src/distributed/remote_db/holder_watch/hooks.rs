//! Points at which a test drops holder checks. Empty outside tests.

#[derive(Clone)]
pub(super) struct CheckHooks;

impl CheckHooks {
    pub(super) fn new() -> Self {
        Self
    }

    /// Whether the check of `owner` is sent.
    pub(super) fn send(&self, _owner: usize) -> bool {
        true
    }
}
