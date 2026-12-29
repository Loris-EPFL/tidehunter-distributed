//! Counters of an open and of the write path.

use super::*;

/// What the last open recovered and gave up.
#[derive(Clone, Debug, Default)]
pub struct RecoveryStats {
    /// The archive controllers' queues and depth this open planned.
    #[cfg(test)]
    pub(crate) archive_geometry: Option<crate::distributed::nvmeof::LiveQueueGeometry>,
    pub tail_batches: u64,
    pub tail_bytes: u64,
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
    /// apply.
    #[cfg(test)]
    pub(crate) below_cut_skipped: u64,
    /// Batches above the recovered end that replay rejected.
    pub cut_discarded_batches: u64,
    /// Versions from the recovered end through the highest one confirmed
    /// before the last fail-stop: non-zero when confirmed writes are lost.
    pub cut_below_confirmed: u64,
    /// One report per recovered epoch, including newer epochs stopped at their
    /// start because an older retained epoch ended below its recorded end.
    #[cfg(test)]
    pub(crate) recovered_epochs: Vec<durable_cut::RecoveredCut>,
    /// Number of recovered epochs whose end fell below their prior recorded
    /// end (`recovered_below_last`).
    pub recovered_below_persisted_total: u64,
    /// Number of newer epochs rejected because an older retained epoch ended
    /// below its recorded end.
    pub epochs_stopped_by_older_total: u64,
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
