//! The single-batch commit flag shared by pending-table promotion.
//!
//! One `CommitFlag` is cloned into every staged update of a batch. A single
//! `SeqCst` transition at [`CommitFlag::commit`] makes the whole batch
//! visible; a reader that promotes a cell loads the state under the row lock
//! and applies only committed updates.

use crate::sync::{Arc, AtomicUsize, Ordering};

const PENDING: usize = 0;
const COMMITTED: usize = 1;
const REVERTED: usize = 2;

/// State of one batch's commit flag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitState {
    /// Staged, not committed; readers must keep the update pending.
    Pending,
    /// Committed; readers must apply the update.
    Committed,
    /// Dropped without commit; readers must discard the update.
    Reverted,
}

/// Shared commit flag cloned into every pending update of one batch.
#[derive(Clone)]
pub struct CommitFlag {
    status: Arc<AtomicUsize>,
}

impl Default for CommitFlag {
    fn default() -> Self {
        Self {
            status: Arc::new(AtomicUsize::new(PENDING)),
        }
    }
}

impl CommitFlag {
    /// Reads the current state with the production `SeqCst` load.
    ///
    /// # Panics
    /// Panics if the flag holds an invalid raw state, which indicates a
    /// broken protocol invariant rather than a recoverable condition.
    #[must_use]
    pub fn state(&self) -> CommitState {
        match self.status.load(Ordering::SeqCst) {
            PENDING => CommitState::Pending,
            COMMITTED => CommitState::Committed,
            raw => {
                assert_eq!(raw, REVERTED, "invalid transaction status");
                CommitState::Reverted
            }
        }
    }

    /// Makes every update carrying this flag visible, in one `SeqCst` store.
    pub fn commit(&self) {
        self.status.store(COMMITTED, Ordering::SeqCst);
    }

    /// Marks every update carrying this flag discarded, in one `SeqCst` store.
    pub fn revert(&self) {
        self.status.store(REVERTED, Ordering::SeqCst);
    }
}

