//! The point where a test replaces one scalar fallback read, to drive the
//! re-resolved skip accounting and the error-position path without a damaged
//! owner file. Empty outside tests.

#[cfg(not(test))]
#[derive(Default)]
pub(super) struct ScanHooks {}

#[cfg(not(test))]
impl ScanHooks {
    /// `Some(re_resolved)` answers the next scalar read with a missing row.
    #[inline]
    pub(super) fn missing_row(&self) -> Option<bool> {
        None
    }
}

#[cfg(test)]
mod enabled;
#[cfg(test)]
pub(crate) use enabled::{ScalarTestFault, ScanHooks};
