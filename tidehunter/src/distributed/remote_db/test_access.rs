//! Access to the engine that only tests use. Production callers go through
//! [`ConcurrentRemoteDatabase`].
use super::*;
use crate::distributed::tcp::TcpError;

/// What the test modules of `remote_db` take from it with `use super::*`.
pub(super) mod prelude {
    pub(in crate::distributed::remote_db) use super::super::fencing_generations::GenerationState;
    pub(in crate::distributed::remote_db) use super::super::open::archive::expected_controller_nqns;
    pub(in crate::distributed::remote_db) use super::super::open::bound_nvme_tcp_warning;
    pub(in crate::distributed::remote_db) use super::super::open::settings::EFFECTIVE_SETTINGS_FILE;
    pub(in crate::distributed::remote_db) use crate::distributed::hybrid::loader::CutLatch;
    pub(in crate::distributed::remote_db) use crate::distributed::storage::read_metadata;
    pub(in crate::distributed::remote_db) use std::path::PathBuf;
}

impl RemoteDatabase {
    /// `open` over the unbuffered ordinary-file live I/O fixture.
    pub(crate) fn open_local_live_fixture(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_local_fixture(path, shape, config, None)
    }

    /// `open_local_live_fixture` with an injected initiator device budget, so
    /// a test can exercise the archive budget gate before any connect.
    pub(crate) fn open_local_live_fixture_with_budget(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        budget: crate::distributed::nvmeof::live_pool::ControllerResourceBudget,
    ) -> Result<Self, LocalDbError> {
        let mut hooks = OpenHooks::local_fixture(false);
        hooks.pool_budget = Some(budget);
        Self::open_inner_with(path, shape, config, Metrics::new(), hooks)
    }

    /// `open_local_live_fixture` with an optional injected interruption.
    pub(super) fn open_inner_local_fixture(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        interruption: Option<OpenInterruption>,
    ) -> Result<Self, LocalDbError> {
        let mut hooks = OpenHooks::local_fixture(false);
        hooks.interruption = interruption;
        Self::open_inner_with(path, shape, config, Metrics::new(), hooks)
    }

    /// Enqueue without acknowledging durability. Capacity rejection has no effect.
    pub(super) fn submit(&self, mutations: Vec<Mutation>) -> Result<BatchVersion, LocalDbError> {
        self.core.submit(mutations)
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.core.epoch
    }
    /// The open loaded a stored control region.
    pub(crate) fn region_loaded(&self) -> bool {
        !self.core.table.opened_fronts().is_empty()
    }


    pub(crate) fn validate_cached_read(&self) -> Result<(), LocalDbError> {
        self.ensure_healthy()
    }

    /// Discard derivative cache contents without changing index/WAL state.
    pub(crate) fn clear_read_cache(&mut self) {
        self.core.read_cache.clear();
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
        self.core.write(mutations)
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
        self.get_many_at_cut(ks, keys, self.core.table.live_cut(), true)?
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

    pub(crate) fn read_cache_stats(&self) -> ReadCacheStats {
        self.core.read_cache.stats()
    }

    pub(crate) fn stats(&self) -> LocalDbStats {
        self.core.stats.database()
    }
}

impl ControlHandle {
    pub(super) fn control<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Client) -> Result<T, TcpError> + Send + 'static,
    ) -> Result<T, LocalDbError> {
        receive(self.start_control(operation)?)
    }
}

impl ClientWorker {
    /// The stream fronts the next snapshot would store.
    pub(super) fn allocation_fronts(&self) -> Vec<StreamFront> {
        self.hooks.allocation.fronts()
    }

    pub(super) fn control<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Client) -> Result<T, TcpError> + Send + 'static,
    ) -> Result<T, LocalDbError> {
        self.control_handle().control(operation)
    }

    pub(super) fn enqueue_batch(&self, batch: CompleteBatch) -> Result<(), LocalDbError> {
        if self
            .hooks
            .failure
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(LocalDbError::unknown(
                batch.version(),
                failure_context(
                    &self.hooks.first_failure,
                    "TCP worker stopped before queue admission",
                ),
            ));
        }
        let sequence = batch.version().sequence;
        let (owner_sequence, _) = self.queue.reserve(|| sequence);
        match self.queue.ready(owner_sequence, sequence, batch) {
            Some(tidehunter_sync_core::wake::WaitAt::Thread) => self.sender.unpark_worker(),
            Some(tidehunter_sync_core::wake::WaitAt::Io) => signal_worker_wake(&self.worker_wake)?,
            None => {}
        }
        Ok(())
    }

    pub(super) fn enqueue(
        &self,
        epoch: u64,
        batches: Vec<CompleteBatch>,
    ) -> Result<Pending<Vec<DurableBatch>>, LocalDbError> {
        if self
            .hooks
            .failure
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(LocalDbError::new(failure_context(
                &self.hooks.first_failure,
                "TCP worker stopped",
            )));
        }
        let completion = self
            .hooks
            .test_completion
            .as_ref()
            .ok_or_else(|| LocalDbError::new("test completion sink is not installed"))?;
        if batches.iter().any(|batch| batch.version().epoch != epoch) {
            return Err(LocalDbError::new("test enqueue crossed writer epochs"));
        }
        let receiver = completion.register(&batches).map_err(|error| {
            LocalDbError::new(failure_context(&self.hooks.first_failure, error.message()))
        })?;
        for batch in batches {
            if let Err(error) = self.enqueue_batch(batch) {
                record_first_failure(
                    &self.hooks.first_failure,
                    Some(self.hooks.partition),
                    error.uncertain_version,
                    "test_enqueue",
                    &error,
                );
                self.hooks
                    .failure
                    .store(true, std::sync::atomic::Ordering::Release);
                completion.failed(
                    self.hooks.partition,
                    &[],
                    LocalDbError::new(error.message()),
                );
                return Err(error);
            }
        }
        Ok(receiver)
    }
}
