//! Counters of an open.

/// What the last open recovered and gave up.
#[derive(Clone, Debug, Default)]
pub struct RecoveryStats {
    pub tail_batches: u64,
    pub tail_bytes: u64,

    /// Batches above the recovered end that replay rejected.
    pub cut_discarded_batches: u64,
    /// Versions from the recovered end through the highest one confirmed
    /// before the last fail-stop: non-zero when confirmed writes are lost.
    pub cut_below_confirmed: u64,

    /// Number of recovered epochs whose end fell below their prior recorded
    /// end (`recovered_below_last`).
    pub recovered_below_persisted_total: u64,
    /// Number of newer epochs rejected because an older retained epoch ended
    /// below its recorded end.
    pub epochs_stopped_by_older_total: u64,
}
