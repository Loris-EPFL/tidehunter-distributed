//! `StorageNode` accessors that the control owner hosts.

use super::super::StorageNode;
use super::*;
use crate::distributed::durability::DurabilityConfig;

impl StorageNode {
    /// Select the write durability tier. Call after `open` and before the first
    /// client request; it fails once an append has fixed the policy.
    pub fn set_durability(&self, config: DurabilityConfig) -> Result<(), TcpError> {
        self.control.set_durability(config)
    }

    /// The durability configuration new log frontiers are attached with.
    pub fn durability(&self) -> DurabilityConfig {
        self.control.durability()
    }
}
