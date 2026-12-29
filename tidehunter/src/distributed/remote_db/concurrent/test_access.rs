//! Access to the concurrent facade that only tests use.
use super::super::write_core::core::WriteCore;
use super::super::{BatchVersion, LocalDbError, RemoteDatabase, WriteMetricsSnapshot};
use super::ConcurrentRemoteDatabase;
use std::sync::Arc;

impl ConcurrentRemoteDatabase {
    /// The shared write engine, for the hooks a crash or checkpoint test
    /// installs before it drives the adapter.
    pub(in crate::distributed::remote_db) fn core_for_test(&self) -> &Arc<WriteCore> {
        &self.database.core
    }

    pub(in crate::distributed::remote_db) fn database_for_test(&self) -> Arc<RemoteDatabase> {
        Arc::clone(&self.database)
    }
}

impl ConcurrentRemoteDatabase {
    /// One metrics snapshot that waits for every lock, so tests never see the
    /// "unavailable" answer of [`Self::try_visit_write_metrics`].
    pub(crate) fn visit_write_metrics(&self, visit: impl FnOnce(WriteMetricsSnapshot)) {
        visit(WriteMetricsSnapshot {
            authority: self.database.core.stats.write(),
            pipeline: self.pipeline_stats(),
            read_cache: self.cache.stats(),
        });
    }

    /// The publication watermark: every batch below it is visible.
    pub(crate) fn published_cut(&self) -> Result<BatchVersion, LocalDbError> {
        self.ensure_healthy()?;
        let cut = self.table.current();
        self.ensure_healthy()?;
        Ok(cut)
    }
}
