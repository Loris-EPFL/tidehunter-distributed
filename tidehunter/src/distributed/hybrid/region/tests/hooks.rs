//! Test build of the region store's hooks.

/// A smaller stream bound, so that opens at the bound stay fast.
pub(super) const REGION_STREAM_BOUND: usize = 4096;

/// Hooks of one region store.
#[derive(Default)]
pub(super) struct Hooks {
    /// Run after the rename and before the directory sync, the same crash
    /// boundary the native store exposes.
    pub(super) after_rename: Option<Box<dyn Fn() + Send + Sync>>,
}

impl Hooks {
    pub(super) fn after_rename(&self) {
        if let Some(hook) = &self.after_rename {
            hook();
        }
    }
}
