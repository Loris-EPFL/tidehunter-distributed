use super::*;

impl WalAllocator {
    /// Test hook: move the allocator position without allocating.
    pub(crate) fn set_position_for_test(&self, position: u64) {
        // Release: pairs with the Acquire loads of the position.
        self.position.store(position, Ordering::Release);
    }
}
