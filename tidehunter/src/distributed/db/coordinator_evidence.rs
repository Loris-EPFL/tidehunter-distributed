//! Coordinator evidence through the adapter: the engine's recovery record. The
//! native index snapshots on its own cadence and reports through its own
//! metrics.

use super::super::remote_db::RecoveryStats;
use super::{Backend, Db};

impl Db {
    /// Engine recovery evidence of this open; `None` for native databases.
    pub fn remote_recovery_stats(&self) -> Option<RecoveryStats> {
        match &self.backend {
            Backend::Remote(remote) => Some(remote.db.recovery_stats()),
            Backend::Native(_) => None,
        }
    }
}
