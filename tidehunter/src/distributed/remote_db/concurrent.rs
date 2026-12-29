//! Independent committed reads and one bounded, pipelined write owner.
//!
//! eRPC §§3.1–3.2 and `ReFlex` §§3–4 separate admission from completion; the
//! owner never waits for a single append before accepting another batch. Like
//! `FoundationDB` §§2.3–2.6, read cuts and durable ordered publication remain
//! separate from scheduling.
use super::super::hybrid::read::ValueReader;
use super::super::hybrid::table::HybridTable;
use super::super::hybrid::{SnapshotConfig, StoredSnapshot, spawn_snapshot_thread};
use super::super::native_publication::member_positions;
#[allow(clippy::wildcard_imports)]
// Private implementation shares its parent's internal types.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

mod admission;
#[cfg(test)]
pub(in crate::distributed::remote_db) use admission::AdmissionCharges;
pub(in crate::distributed::remote_db) use admission::{
    Admission, OwnerCharge, WriteBounds, WriteCredit, WriteGrant,
};

/// Relocation copy batches one caller keeps in flight. Each holds its
/// admission grant until it publishes, so foreground writes queue behind at
/// most these.
const RELOCATION_COPIES_IN_FLIGHT: usize = 16;

/// How many of `copies`, at most `fit`, the next copy batch takes: it ends
/// between two written groups (source versions) when one group ends inside it,
/// so a group that fits one batch is not spread over two owners.
fn group_prefix_len(copies: &[(KeySpace, Bytes, Bytes, BatchVersion)], fit: usize) -> usize {
    let starts_group = |&at: &usize| copies[at - 1].3 != copies[at].3;
    if fit >= copies.len() || starts_group(&fit) {
        return fit;
    }
    (1..fit).rev().find(starts_group).unwrap_or(fit)
}

mod reads;

type LiveTargetReports = Vec<(u32, super::super::nvmeof::LiveTargetStats)>;

/// Evidence collected only after the final sealed authority and initiator drain.
pub struct LiveFinalShutdownEvidence {
    pub metrics: super::super::nvmeof::live_metrics::LiveNvmeStats,
    pub targets: LiveTargetReports,
}

/// Shared read facade over the caller-allocated, owner-published write engine.
/// A write acknowledgement includes the configured durability contract and
/// atomic publication of its own batch.
pub struct ConcurrentRemoteDatabase {
    database: Arc<RemoteDatabase>,
    admission: Arc<Admission>,
    pub(super) table: Arc<HybridTable>,
    pub(super) reader: Arc<ValueReader>,
    pub(super) reads: Arc<ReadService>,
    pub(super) cache: Arc<ReadCache>,
    live_metrics: Option<Arc<super::super::nvmeof::live_metrics::LiveNvmeMetrics>>,
    pub(super) shape: KeyShape,
    pub(super) config: RemoteDatabaseConfig,
    pub(super) epoch: u64,
}

impl ConcurrentRemoteDatabase {
    /// Owner persistence counters summed over owners, for benchmark boundaries.
    pub fn storage_stats(
        &self,
    ) -> Result<crate::distributed::storage::PartitionStats, LocalDbError> {
        self.database.storage_stats()
    }

    /// The provisioned database identity of the wrapped authority.
    pub fn database_id(&self) -> [u8; 16] {
        self.database.database_id()
    }

    pub fn register_nvmeof_metrics(
        &self,
        registry: &prometheus::Registry,
    ) -> Result<(), LocalDbError> {
        if let Some(metrics) = &self.live_metrics {
            super::super::nvmeof::live_prometheus::register(registry, metrics.clone())
                .map_err(LocalDbError::component)?;
        }
        Ok(())
    }

    /// Share the existing engine after resolving the caller's earlier submissions.
    pub fn new(db: RemoteDatabase) -> Result<Self, LocalDbError> {
        db.ensure_healthy()?;
        db.drain()?;
        let database = Arc::new(db);
        let core = &database.core;
        let this = Self {
            admission: Arc::clone(&core.admission),
            table: Arc::clone(&core.table),
            reader: Arc::clone(&database.reader),
            reads: Arc::clone(&core.reads),
            cache: Arc::clone(&core.read_cache),
            live_metrics: core.live_metrics.clone(),
            shape: core.shape.clone(),
            config: core.config.clone(),
            epoch: core.epoch,
            database: Arc::clone(&database),
        };
        // Native cadence: a root per `snapshot_written_bytes` of published value
        // bytes or per hour, never on a put or a get. The thread holds a `Weak`
        // and ends with the database or at the first failed pass, which poisons
        // the engine (native's fail-stop `expect`); dropping the handle detaches
        // it.
        drop(
            spawn_snapshot_thread(
                Arc::downgrade(&database),
                SnapshotConfig::native(this.table.config().snapshot_written_bytes),
            )
            .map_err(|error| LocalDbError::new(format!("spawn snapshot thread: {error}")))?,
        );
        Ok(this)
    }

    pub(super) fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        self.database.core.ensure_healthy()
    }

    /// The shared write core, for maintenance passes in sibling modules.
    pub(super) fn write_core(&self) -> &Arc<super::write_core::core::WriteCore> {
        &self.database.core
    }

    pub(super) fn poison(&self, cause: &LocalDbError) {
        // One fail-stop path: records the exact cause, closes Admission,
        // resolves every unresolved slot as unknown and wakes owner workers.
        self.database.poison(cause);
    }

    /// # Errors
    /// Rejects reads after an observed authority, transport, or shutdown failure.
    pub fn validate_cached_read(&self) -> Result<(), LocalDbError> {
        self.ensure_healthy()
    }

    /// The coordinator's native index, for the iterator and snapshot paths.
    pub(in crate::distributed) fn hybrid_table(&self) -> &HybridTable {
        &self.table
    }

    /// Cold snapshot of the coordinator index's logical memory gauges,
    /// refreshed only when its interval elapsed and the reporter is enabled.
    pub(crate) fn report_memory_stats_if_due(&self) -> Option<crate::large_table::MemorySnapshot> {
        self.hybrid_table().report_memory_stats_if_due()
    }

    /// The value path: a position names an owner member frame; the reader
    /// fetches it, verifies the native CRC and decodes the entry.
    pub(crate) fn value_reader(&self) -> &ValueReader {
        &self.reader
    }

    /// Wait for the published prefix to cover every submitted write, exactly
    /// as [`RemoteDatabase::drain`]. A held checkpoint calls this before it
    /// pins: in `native` visibility an acknowledgement does not wait for the
    /// global floor, so only a drain makes the pinned cut include every
    /// acknowledged write.
    ///
    /// # Errors
    /// Returns the first failure context or the prefix-wait deadline error.
    pub(crate) fn drain(&self) -> Result<(), LocalDbError> {
        self.database.drain()
    }

    /// Submit one complete batch and wait for synced, ordered publication.
    pub(crate) fn write_batch(
        &self,
        mutations: Vec<Mutation>,
    ) -> Result<BatchVersion, LocalDbError> {
        self.database.core.write(mutations)
    }

    /// Commit one singleton `DropCells` batch over the inclusive reduced-cell
    /// range and wait for its ordered publication. One WAL batch whatever the
    /// number of keys or cells; the caller validates the endpoints first.
    ///
    /// # Errors
    /// Returns validation, capacity, storage or publication errors. After an
    /// unknown owner completion the error carries the uncertain version.
    pub(crate) fn drop_cells(
        &self,
        keyspace: crate::key_shape::KeySpace,
        first_cell: crate::cell::CellId,
        last_cell: crate::cell::CellId,
    ) -> Result<BatchVersion, LocalDbError> {
        self.database.core.write_drop_cells(Mutation::DropCells {
            keyspace,
            first_cell,
            last_cell,
        })
    }

    /// Native `relocation_batch_max_bytes`, bounded by the admission byte budget
    /// so one chunk of copies never exceeds what the coordinator may hold.
    pub(crate) fn relocation_batch_max_bytes(&self) -> usize {
        self.table
            .config()
            .to_native_config()
            .relocation_batch_max_bytes()
            .min(self.config.max_pending_bytes)
    }

    /// Writes one chunk of relocation copies to the serving generation and
    /// returns where each landed, in input order. Up to
    /// [`RELOCATION_COPIES_IN_FLIGHT`] of its batches are in flight at once,
    /// fewer while admission has no room; on success all of them published.
    ///
    /// Each copy is a `Put` of the source member's own bytes (the key, the value
    /// and the native record encoding are unchanged, so its record CRC is the
    /// source's, which the relocation checks). The chunk is split into as many
    /// format-5 batches as the batch limits require. A relocated batch takes an
    /// allocator version and publishes in order but inserts nothing into the
    /// index and is skipped by replay, so a copy can never override a later
    /// write of its key. A native-tier acknowledgement is only the owner's page
    /// cache; the control-region store waits for the copies before it names
    /// them.
    ///
    /// # Errors
    /// A copy that cannot fit one batch, or any storage, publication or owner
    /// error; the copies already written stay unreferenced in the log.
    pub(crate) fn write_relocated_batch(
        &self,
        copies: &[(KeySpace, Bytes, Bytes, BatchVersion)],
    ) -> Result<(Vec<RelocatedMember>, BatchVersion), LocalDbError> {
        #[cfg(test)]
        if let Some(fault) = self.write_core().test_hooks.lock().owner_fault.clone()
            && fault.exchange == "copy"
        {
            return Err(LocalDbError::component(fault.fire()));
        }
        let limits = self.config.storage.batch_limits;
        let mutations: Vec<Mutation> = copies
            .iter()
            .map(|(keyspace, key, value, _)| Mutation::Put {
                keyspace: *keyspace,
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        let mut members = Vec::with_capacity(mutations.len());
        let mut through = <BatchVersion as crate::wal::position::IndexCut>::NONE;
        let mut start = 0;
        let mut in_flight = VecDeque::with_capacity(RELOCATION_COPIES_IN_FLIGHT);
        let core = &self.database.core;
        loop {
            while start < mutations.len() && in_flight.len() < RELOCATION_COPIES_IN_FLIGHT {
                let fit = CompleteBatch::fitting_prefix_len(&mutations[start..], limits);
                if fit == 0 {
                    return Err(LocalDbError::new(
                        "a relocation copy exceeds the batch limits",
                    ));
                }
                // One batch goes to one owner, side by side.
                let take = group_prefix_len(&copies[start..], fit);
                // Waits for admission only when no copy of this call is
                // unfinished: an unfinished one holds a slot until this thread
                // finishes it.
                let chunk = mutations[start..start + take].to_vec();
                let Some(queued) = core.submit_relocated(chunk, in_flight.is_empty())? else {
                    break;
                };
                in_flight.push_back(queued);
                start += take;
            }
            // Oldest first, so the members keep the input order.
            let Some(queued) = in_flight.pop_front() else {
                return Ok((members, through));
            };
            // Every member address and payload CRC follows from the written
            // batch exactly as publication derives them.
            let (version, address, batch) = core.finish_relocated(queued)?;
            members.extend(
                member_positions(&batch, address)
                    .map_err(LocalDbError::component)?
                    .into_iter()
                    .map(|(address, payload_crc)| RelocatedMember {
                        address,
                        payload_crc,
                    }),
            );
            through = through.max(BatchVersion {
                epoch: version.epoch,
                sequence: version.sequence.saturating_add(1),
            });
        }
    }

    /// Snapshot passes that were a no-op only because a reader latch held the
    /// flush frontier below the stored head. Diagnostic, exported as the
    /// `snapshot_latch_deferrals` gauge.
    pub(crate) fn snapshot_latch_deferrals(&self) -> u64 {
        self.table.snapshot_latch_deferrals()
    }

    /// How full the owner-stream table is against its control-region bound;
    /// exported as the `retained_streams` / `retained_stream_pressure` gauges
    /// and read once after open to request a priority relocation pass.
    pub(crate) fn stream_pressure(&self) -> super::stream_positions::StreamPressure {
        self.write_core().stream_pressure()
    }

    /// Files below an adopted start that the last retirement left; exported as
    /// the `relocation_files_left` gauge.
    pub(crate) fn relocation_files_left(&self) -> u64 {
        self.write_core().retirement_left.load(Ordering::Relaxed)
    }

    /// Exports the retirement gauge through the caller's sink: the streams a
    /// pass found without a stored row.
    pub(crate) fn visit_retirement_gauges(&self, set: &mut impl FnMut(&'static str, u64)) {
        set("retirement_missing_rows", self.retirement_missing_rows());
    }

    /// Seeded start streams a retirement pass found with no row in the region
    /// this process stored (summed over passes); exported as the
    /// `retirement_missing_rows` gauge. Zero unless an invariant broke.
    pub(crate) fn retirement_missing_rows(&self) -> u64 {
        self.write_core()
            .retirement_missing_rows
            .load(Ordering::Relaxed)
    }

    /// Retirement requests answered `Busy` because a reader pins a victim
    /// file (one count per reply, whether the controller pool or an owner
    /// answered); exported as the `retirement_busy_replies` gauge. Non-zero for
    /// long means a reader holds old files.
    pub(crate) fn retirement_busy_replies(&self) -> u64 {
        self.write_core()
            .retirement_busy_replies
            .load(Ordering::Relaxed)
    }

    /// Older-generation rows stored without a known durable end; exported as
    /// the `older_rows_without_end` gauge. Zero unless an invariant broke.
    pub(crate) fn older_rows_without_end(&self) -> u64 {
        self.table.older_rows_without_end()
    }

    /// Named index rebuild: native `force_rebuild_control_region`. Force-flushes
    /// every dirty cell at the current flush frontier and stores one region, even
    /// when the head did not move. Takes no write gate; later writes proceed.
    ///
    /// # Errors
    /// Returns an observed authority failure, an owner drain failure or an
    /// index/control-region persistence error.
    pub(crate) fn force_rebuild_index(&self) -> Result<StoredSnapshot, LocalDbError> {
        self.ensure_healthy()?;
        let frontier = self.table.last_processed();
        self.write_core()
            .snapshot_table_for_relocation(frontier, &AtomicBool::new(false))
    }

    pub fn read_cache_stats(&self) -> ReadCacheStats {
        self.cache.stats()
    }
    pub fn stats(&self) -> LocalDbStats {
        self.database.core.stats.database()
    }
    pub fn pipeline_stats(&self) -> PipelineStats {
        self.database.core.pipeline_stats()
    }

    /// Visit one local-only snapshot of write owner, checkpoint, and cache
    /// metrics, without a diagnostic RPC. Lock contention makes the whole
    /// snapshot unavailable.
    pub fn try_visit_write_metrics(&self, visit: impl FnOnce(WriteMetricsSnapshot)) -> Option<()> {
        // Copy each domain separately; metrics must not introduce a reverse
        // stats/Admission→slot lock order.
        let stored = self.database.core.stats.write();
        let mut pipeline = self.database.core.stats.pipeline();
        let (requests, bytes) = self.admission.pipeline_peaks();
        pipeline.concurrent_pending_peak = requests;
        pipeline.concurrent_queue_bytes_peak = bytes;
        pipeline.concurrent_queued_peak = requests;
        pipeline.append_requests = self
            .database
            .core
            .clients
            .iter()
            .map(|worker| worker.accounting.formed.load(Ordering::Relaxed))
            .sum();
        let snapshot = WriteMetricsSnapshot {
            authority: stored,
            pipeline,
            read_cache: self.cache.stats(),
        };
        visit(snapshot);
        Some(())
    }
    pub fn try_read_cache_stats(&self) -> Option<ReadCacheStats> {
        Some(self.cache.stats())
    }
    pub fn try_stats(&self) -> Option<LocalDbStats> {
        Some(self.database.core.stats.database())
    }
    pub fn try_per_keyspace_read_cache_stats(
        &self,
    ) -> Option<[PerKeyspaceReadCacheStats; KEYSPACE_COUNTER_COUNT]> {
        Some(self.cache.per_keyspace_stats())
    }
    /// Explicit flush: wait until every batch allocated before the call is
    /// published, synced on its owner and covered by the durable cut. It waits
    /// on the cut; it runs no owner control barrier.
    ///
    /// # Errors
    /// A failed database or owner returns an error; a wedged owner returns
    /// `TimedOut` after `config.timeout`.
    pub fn flush_durable(&self) -> Result<(), LocalDbError> {
        self.database.core.flush_durable()
    }

    /// Engine recovery evidence of this open.
    pub fn recovery_stats(&self) -> RecoveryStats {
        self.database.recovery_stats()
    }
    /// Durable-cut progress of this epoch; `enabled` is false when untracked.
    pub fn durable_cut_stats(&self) -> super::DurableCutStats {
        self.database.core.durable_cut_stats()
    }
    /// # Errors
    /// Returns write-owner, transport, or shutdown failures after joining progress.
    pub fn shutdown(mut self) -> Result<(), LocalDbError> {
        self.stop()
    }

    /// Final campaign teardown, distinct from ordinary close/reopen.
    /// Returns only owner-reported target evidence after successful drain and seal.
    pub fn shutdown_live_target_final(mut self) -> Result<LiveFinalShutdownEvidence, LocalDbError> {
        let metrics = self
            .live_metrics
            .take()
            .ok_or_else(|| LocalDbError::new("live NVMe is not configured"))?;
        let targets = self.database.shutdown_live_target_final()?;
        Ok(LiveFinalShutdownEvidence {
            metrics: metrics.snapshot(),
            targets,
        })
    }
    fn stop(&mut self) -> Result<(), LocalDbError> {
        self.database.shutdown()
    }
}
impl Drop for ConcurrentRemoteDatabase {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

#[cfg(test)]
mod test_access;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod get_many_geometry_tests;

/// Where one relocation copy landed: the member frame address and the CRC-32 of
/// its payload, which the pass compares with the indexed CRC of the source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RelocatedMember {
    pub(crate) address: super::super::types::PhysicalValueAddress,
    pub(crate) payload_crc: u32,
}
