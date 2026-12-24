//! Access to the engine that only tests use. Production callers go through
//! [`ConcurrentRemoteDatabase`].
use super::*;

impl RemoteDatabase {
    pub(crate) fn epoch(&self) -> u64 {
        self.core.epoch
    }

    pub(crate) fn validate_cached_read(&self) -> Result<(), LocalDbError> {
        self.ensure_healthy()
    }

    pub(crate) fn live_nvmeof_stats(
        &self,
    ) -> Option<super::super::nvmeof::live_metrics::LiveNvmeStats> {
        self.core
            .live_metrics
            .as_ref()
            .map(|metrics| metrics.snapshot())
    }

    /// Write one batch and wait for its publication. Each call is a new write:
    /// a repeat after an unknown outcome is a second write with a later version.
    pub(crate) fn write_batch(
        &self,
        mutations: Vec<Mutation>,
    ) -> Result<BatchVersion, LocalDbError> {
        self.core.write(mutations, None)
    }

    /// The live read: a scalar lookup at the live cut (every inserted entry
    /// behind the batch fence), which may fill the native per-cell LRU from the
    /// member it fetched.
    pub(crate) fn get(&mut self, ks: KeySpace, key: &[u8]) -> Result<Option<Bytes>, LocalDbError> {
        self.get_at_cut(ks, key, self.core.table.live_cut(), true)
    }

    pub(crate) fn get_many(
        &mut self,
        ks: KeySpace,
        keys: &[Vec<u8>],
    ) -> Result<Vec<Option<Bytes>>, LocalDbError> {
        self.get_many_at_cut(ks, keys, self.core.table.live_cut(), None, true)?
            .into_iter()
            .collect()
    }

    pub(crate) fn exists(&mut self, ks: KeySpace, key: &[u8]) -> Result<bool, LocalDbError> {
        self.exists_at_cut(ks, key, self.core.table.live_cut())
    }

    /// One native snapshot pass: flushes the cells that are stale by value-byte
    /// distance and stores one control region when the flush frontier advanced.
    pub(crate) fn flush_index(&self) -> Result<(), LocalDbError> {
        self.core.flush_index().map(|_| ())
    }

    pub(crate) fn pipeline_stats(&self) -> PipelineStats {
        self.core.pipeline_stats()
    }

    /// Durable-cut progress of this epoch; `enabled` is false after shutdown.
    pub(crate) fn durable_cut_stats(&self) -> DurableCutStats {
        self.core.durable_cut_stats()
    }

    /// Arm a fresh bounded write profile after warm-up, once the admitted
    /// writes have drained.
    pub(crate) fn arm_write_profile(&self, limit: usize) -> Result<(), LocalDbError> {
        self.core.arm_write_profile(limit)
    }

    /// Capture partial opt-in write profiles after all admitted writes have drained.
    pub(crate) fn finish_write_profile(&self) -> Result<(), LocalDbError> {
        self.core.finish_write_profile()
    }

    pub(crate) fn read_cache_stats(&self) -> ReadCacheStats {
        self.core.read_cache.stats()
    }

    pub(crate) fn stats(&self) -> LocalDbStats {
        self.core.database_stats()
    }
}

impl ConcurrentRemoteDatabase {
    /// The publication watermark: every batch below it is visible.
    pub(crate) fn published_cut(&self) -> Result<BatchVersion, LocalDbError> {
        self.ensure_healthy()?;
        let cut = self.table.current();
        self.ensure_healthy()?;
        Ok(cut)
    }

    /// Submit one complete batch and wait for synced, ordered publication.
    pub(crate) fn write_batch(
        &self,
        mutations: Vec<Mutation>,
    ) -> Result<BatchVersion, LocalDbError> {
        self.write_batch_traced(mutations, None)
    }
}
