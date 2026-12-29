//! Table locks taken, for tests.

use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
pub(super) struct LockCount(AtomicUsize);

impl LockCount {
    pub(super) fn count(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl std::ops::Deref for LockCount {
    type Target = AtomicUsize;

    fn deref(&self) -> &AtomicUsize {
        &self.0
    }
}
