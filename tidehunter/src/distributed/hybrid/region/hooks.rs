//! Events the region store reports so that tests can observe them. In a
//! production build the hook type is zero-sized and does nothing; test builds
//! replace this file with `tests/hooks.rs`.

use super::PRODUCTION_REGION_STREAMS;

/// The stream bound of this build, see [`super::MAX_REGION_STREAMS`].
pub(super) const REGION_STREAM_BOUND: usize = PRODUCTION_REGION_STREAMS;

/// Hooks of one region store.
#[derive(Default)]
pub(super) struct Hooks;

impl Hooks {
    /// Runs after the rename of a new region, before the directory sync.
    #[inline]
    pub(super) fn after_rename(&self) {}
}
