//! Test hooks of the inline read cache. Production code never calls them: the
//! module is compiled only under `cfg(test)`.

use super::*;

impl LiveReadCache {
    /// Adopt the counters of a client whose live metrics a harness installed
    /// after the lane was built. The inline route folds grant stats
    /// into the counters captured at construction, so a fixture that swaps the
    /// client's metrics must swap these too.
    pub(crate) fn set_lane_counters(&mut self, counters: Option<Arc<LiveNvmeCounters>>) {
        self.lane_counters = counters;
    }
}
