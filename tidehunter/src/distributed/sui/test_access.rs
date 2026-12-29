//! Adapter access that only tests use.
use super::{Backend, Checkpoint, Db, DbIterator, ScalarTestFault, iter};
use crate::distributed::remote_db::ConcurrentRemoteDatabase;
use crate::key_shape::KeySpace;
use std::sync::Arc;

impl Db {
    /// [`Db::try_visit_timing_metrics`], retried until no lock is busy, so a
    /// test always sees one complete set of metrics.
    pub(crate) fn visit_timing_metrics(&self, mut set: impl FnMut(&'static str, u64)) {
        let mut seen = Vec::new();
        while self
            .try_visit_timing_metrics(|name, value| seen.push((name, value)))
            .is_none()
        {
            seen.clear();
            std::thread::yield_now();
        }
        for (name, value) in seen {
            set(name, value);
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
                Arc::clone(&remote.iterator_metrics),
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
