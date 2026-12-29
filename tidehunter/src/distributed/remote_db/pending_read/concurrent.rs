//! Read counters on the concurrent coordinator handle.

#[allow(clippy::wildcard_imports)]
// Private read delegate shares its parent's bounded transport types.
use super::*;

impl ConcurrentRemoteDatabase {
    /// Visit the cumulative read-path counters. Lock-free.
    pub(crate) fn visit_read_counters(&self, set: &mut impl FnMut(&'static str, u64)) {
        self.reads.state.diagnostics.visit(set);
    }

    /// Number of remote value requests handed to a live lane so far.
    pub fn live_read_submission_count(&self) -> u64 {
        self.reads
            .state
            .live_read_submissions
            .load(Ordering::Relaxed)
    }
}
