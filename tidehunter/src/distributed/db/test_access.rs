//! Adapter access that only tests use.
use super::{Backend, Checkpoint, Db, DbIterator, ScalarTestFault, iter};
use crate::distributed::remote_db::{ConcurrentRemoteDatabase, ReadCacheStats};
use crate::distributed::storage::LocalDbStats;
use crate::key_shape::KeySpace;
use std::sync::Arc;

impl Db {
    /// [`Db::try_visit_timing_metrics`] with its answer checked.
    pub(crate) fn visit_timing_metrics(&self, set: impl FnMut(&'static str, u64)) {
        assert!(self.try_visit_timing_metrics(set).is_some());
    }

    /// The value cache and engine counters and the live reads submitted;
    /// `None` for the native backend.
    pub(crate) fn remote_counters(&self) -> Option<(ReadCacheStats, LocalDbStats, u64)> {
        match &self.backend {
            Backend::Remote(remote) => Some((
                remote.db.read_cache_stats(),
                remote.db.stats(),
                remote.db.live_read_submission_count(),
            )),
            Backend::Native(_) => None,
        }
    }

    pub(crate) fn remote_for_test(&self) -> &ConcurrentRemoteDatabase {
        match &self.backend {
            Backend::Remote(remote) => &remote.db,
            Backend::Native(_) => panic!("test requires the remote backend"),
        }
    }

    /// The live iterator with an explicit read-ahead window.
    pub(crate) fn iterator_with_prefetch(
        self: &Arc<Self>,
        ks: KeySpace,
        prefetch: usize,
    ) -> DbIterator {
        match &self.backend {
            Backend::Native(db) => db.iterator(ks),
            Backend::Remote(remote) => iter::live_iterator_with_prefetch(
                &remote.db,
                Arc::clone(&self.scan_records),
                Arc::clone(&remote.iterator_counters),
                ks,
                prefetch,
            ),
        }
    }
}

impl Checkpoint {
    /// Gives a remote checkpoint iterator a scalar fallback fault.
    pub(crate) fn with_scalar_fault(mut self, fault: ScalarTestFault) -> Self {
        if let Self::Remote(checkpoint) = &mut self {
            checkpoint.set_scalar_fault(fault);
        }
        self
    }
}
