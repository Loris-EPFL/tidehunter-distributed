//! Counters of an open and of the write path.

use super::*;

/// What the last open did and how long its stages took.
#[derive(Clone, Debug, Default)]
pub struct RecoveryStats {
    pub checkpoint_loaded: bool,
    pub checkpoint_load_ns: u64,
    /// Retained older generations the loaded control region did not name, so
    /// the open replayed them from offset 0. Zero in steady state: every store
    /// names every retained generation (`hybrid::region::older_replay_from`).
    /// Non-zero is legitimate only for a generation that ended (clean close or
    /// crash) before its first control-region store, and is a defect
    /// otherwise.
    pub old_generation_replayed_from_zero: u64,
    /// Rows of the loaded control region that name a generation this open does
    /// not retain (trimmed after the store). The open skips them; the next
    /// store drops them.
    pub stale_region_rows_skipped: u64,
    pub tail_replay_ns: u64,
    pub connection_setup_ns: u64,
    pub fencing_ns: u64,
    /// Wall time of the archive open worker (all owners' `open_live_archive`
    /// requests, run concurrently with the table open).
    pub archive_open_ns: u64,
    /// Wall time of the hybrid table open (`HybridTable::open_with_partitions`
    /// plus partition validation).
    pub table_open_ns: u64,
    /// Critical-path wait for the archive open worker after the table open.
    pub archive_join_ns: u64,
    /// The archive controllers' queues and depth this open planned. The budget
    /// gate can lower configured ones (logged), so compare them with what was
    /// asked. An explicit count is connected as planned or the open fails; a
    /// default count can be granted fewer queues (logged).
    pub archive_geometry: Option<crate::distributed::nvmeof::LiveQueueGeometry>,
    /// Blocking NVMe-oF controller connect time during recovery, including
    /// archive controller connects.
    pub controller_connect_ns: u64,
    pub tail_batches: u64,
    pub tail_bytes: u64,
    /// Index entries the replay applied.
    pub tail_entries: u64,
    /// Bytes the replay may buffer before it spills.
    pub replay_buffer_budget: usize,
    /// Times the replay spilled that buffer into the index, and how long the
    /// spills took in total and at most.
    pub replay_spills: u64,
    pub spill_total_ns: u64,
    pub spill_max_ns: u64,
    /// Controllers the recovery replay's fresh acquisitions retired whose
    /// durable intent predates this process. An intent this process created and
    /// then failed does not count.
    pub retired_leftover_controllers: u64,
    /// Of those, the controllers the pre-existing Adopt path would have
    /// adopted: the intent's target matches the caller's, and the controller
    /// was live, identity-verified and queue-geometry-verified. A reopen that
    /// could have adopted the previous incarnation's controller reports at
    /// least one; a dead, incompatible or unverified controller does not.
    pub retired_adoptable_leftovers: u64,
    /// Batches below the loaded region's cut that replay read again and did not
    /// apply, because the stored blobs already hold them. Sources: the
    /// per-stream fragment floor, a retained generation with no stored row
    /// (replayed from offset 0), the start of a merged run at the extent-queue cap, and
    /// an older-generation row carried forward. Not part of `tail_batches`.
    pub below_cut_skipped: u64,
    /// Per-open credential parsing/configuration, before parallel connections.
    pub tls_config_ns: u64,
    /// Read-connection worker wall time; overlaps control setup and recovery.
    pub read_lane_setup_ns: u64,
    /// Critical-path wait for prepared read connections after recovery.
    pub read_lane_wait_ns: u64,
    pub created_connections: u64,
    /// Nested elapsed worker sums across both connection sets, not additive.
    pub connect_worker_ns: u64,
    pub status_worker_ns: u64,
    pub tls_worker_ns: u64,
    /// Batches above the recovered end that replay rejected.
    pub cut_discarded_batches: u64,
    /// Versions from the recovered end through the highest one confirmed
    /// before the last fail-stop: non-zero when confirmed writes are lost.
    pub cut_below_confirmed: u64,
    /// One report per recovered epoch, including newer epochs stopped at their
    /// start because an older retained epoch ended below its recorded end.
    pub recovered_epochs: Vec<RecoveredCut>,
    /// Number of recovered epochs whose end fell below their prior recorded
    /// end (`recovered_below_last`).
    pub recovered_below_persisted_total: u64,
    /// Number of newer epochs rejected because an older retained epoch ended
    /// below its recorded end.
    pub epochs_stopped_by_older_total: u64,
}
impl RecoveryStats {
    pub(super) fn add_connection(
        &mut self,
        profile: crate::distributed::tcp::ClientConnectProfile,
    ) {
        self.connect_worker_ns += profile.connect_ns;
        self.status_worker_ns += profile.status_ns;
        self.tls_worker_ns += profile.tls_ns;
    }
}

/// The owner append pipeline since the open.
#[derive(Clone, Copy, Debug, Default)]
pub struct PipelineStats {
    pub append_requests: u64,
    pub concurrent_admitted: u64,
    pub concurrent_pending_peak: usize,
    pub concurrent_queued_peak: usize,
    pub concurrent_queue_bytes_peak: usize,
    /// Owner-worker extent-queue cap hits: passes that merged the neighbouring
    /// entries of a full queue, which makes the snapshot's replay table coarser.
    pub allocation_cap_hits: u64,
}

/// Cumulative write counts of the concurrent authority.
#[derive(Clone, Copy, Debug, Default)]
pub struct AuthorityWriteStats {
    /// Admitted batches; each is one window, so both counts are equal.
    pub authority_windows: u64,
    pub authority_batches: u64,
}

/// The write and cache counters read at one call.
#[derive(Clone, Copy, Debug, Default)]
pub struct WriteMetricsSnapshot {
    pub authority: AuthorityWriteStats,
    pub pipeline: PipelineStats,
    pub read_cache: ReadCacheStats,
}
