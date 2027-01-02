//! Owner retirement counts that tests observe.

/// Owner retirement counts of this process. Changed only under the inventory
/// mutex.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FileMaintenanceStats {
    /// Serving-stream files whose retirement finished unlink, directory sync
    /// and cleanup.
    pub retired_files: u64,
    /// Retirement requests that made no durable decision.
    pub busy_retirements: u64,
}
