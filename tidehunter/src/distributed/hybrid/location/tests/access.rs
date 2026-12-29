//! Test access to the location table.

use super::super::{LocationTable, LocationTableBuilder, StreamLocation};
use crate::distributed::storage::LocalDbError;

impl LocationTable {
    /// Builds a frozen table from the persisted rows and the configured owner
    /// partitions. Fails closed on an over-bound table, a duplicate stream, or
    /// a row naming a partition this database does not configure.
    pub(crate) fn from_stored(
        stored: &[StreamLocation],
        partitions: &[u32],
    ) -> Result<Self, LocalDbError> {
        LocationTableBuilder::new(stored.to_vec())?.freeze_inner(partitions)
    }

    /// One array load: the owner lane index a location ID names.
    pub(crate) fn owner_slot(&self, id: u32) -> Option<usize> {
        self.entries
            .get(id as usize)
            .map(|entry| entry.owner_slot as usize)
    }
}
