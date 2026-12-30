//! Counters of an open.

#[cfg(test)]
use super::*;

/// What the last open recovered and gave up.
#[derive(Clone, Debug, Default)]
pub struct RecoveryStats {
    /// The archive controllers' queues and depth this open planned.
    #[cfg(test)]
    pub(crate) archive_geometry: Option<crate::distributed::nvmeof::LiveQueueGeometry>,
    pub tail_batches: u64,
    pub tail_bytes: u64,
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
