use super::layout::WalLayout;
use crate::wal::position::HasOffset;
use std::sync::atomic::{AtomicU64, Ordering};

/// A thread-safe WAL position allocator that atomically allocates space in the WAL.
pub struct WalAllocator {
    position: AtomicU64,
    // padding ensures position is alone on cache line
    _pad: [u8; 56], // 64 - 8 bytes for u64
    layout: WalLayout,
}

#[derive(Clone)]
pub struct AllocationResult {
    allocated_position: u64,
    previous_position: u64,
    len_aligned: u64,
}

impl WalAllocator {
    /// Create a new WAL allocator with the given layout and initial position.
    pub fn new(layout: WalLayout, initial_position: u64) -> Self {
        Self {
            position: AtomicU64::new(initial_position),
            _pad: [0u8; 56],
            layout,
        }
    }

    /// Atomically allocate space for an entry of the given size.
    /// Returns an AllocationResult containing the allocated position and previous position.
    pub fn allocate(&self, len: u64) -> AllocationResult {
        let len_aligned = self.layout.align(len);

        loop {
            // Load current position
            let current_pos = self.position.load(Ordering::Acquire);

            // Calculate where this allocation should go
            let allocated_pos = self.layout.next_position(current_pos, len_aligned);

            // Calculate next position after this allocation
            let next_pos = allocated_pos + len_aligned;

            // Try to atomically update position
            match self.position.compare_exchange(
                current_pos,
                next_pos,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return AllocationResult {
                        allocated_position: allocated_pos,
                        previous_position: current_pos,
                        len_aligned,
                    };
                }
                Err(_) => continue, // Contention detected, retry
            }
        }
    }

    /// Get the current position (for testing/monitoring).
    pub fn position(&self) -> u64 {
        self.position.load(Ordering::Acquire)
    }

    /// Test hook: move the allocator position without allocating.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn set_position_for_test(&self, position: u64) {
        self.position.store(position, Ordering::Release);
    }
}

impl AllocationResult {
    /// Returns if allocated position is in the beginning
    /// of new fragment and needs skip marker in previous fragment
    pub fn need_skip_marker(&self) -> Option<u64> {
        if self.previous_position != self.allocated_position {
            Some(self.previous_position)
        } else {
            None
        }
    }

    pub fn allocated_position(&self) -> u64 {
        self.allocated_position
    }

    pub fn next_position(&self) -> u64 {
        self.allocated_position + self.len_aligned
    }

    pub fn previous_position(&self) -> u64 {
        self.previous_position
    }

    pub fn len_aligned(&self) -> u64 {
        self.len_aligned
    }
}

impl HasOffset for AllocationResult {
    fn offset(&self) -> u64 {
        self.allocated_position
    }
}

#[cfg(test)]
mod tests;
