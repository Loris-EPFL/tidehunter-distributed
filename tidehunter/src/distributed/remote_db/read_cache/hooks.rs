//! The count of table locks that tests read. Without tests it has no size and
//! counts nothing; a test build takes `test_hooks.rs`.

#[derive(Default)]
pub(super) struct LockCount;

impl LockCount {
    #[inline]
    pub(super) fn count(&self) {}
}
