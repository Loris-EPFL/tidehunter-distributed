//! Test access to a position.

use super::super::VersionPosition;
use crate::distributed::hybrid::location::LocationTable;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::PhysicalValueAddress;

impl VersionPosition {
    /// The logical batch epoch (fencing generation).
    pub(crate) fn epoch(&self) -> u32 {
        self.epoch
    }

    /// The logical batch sequence.
    pub(crate) fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Resolves the location ID to the full owner address. One array load.
    pub(crate) fn resolve_address(
        &self,
        locations: &LocationTable,
    ) -> Result<PhysicalValueAddress, LocalDbError> {
        self.resolve(locations).map(|(_, address)| address)
    }
    /// The same logical write re-pointed at a relocated member copy.
    pub(crate) fn moved_to(
        self,
        location_id: u32,
        offset: u64,
        len: u32,
    ) -> Result<Self, LocalDbError> {
        let packed = Self::pack(location_id, offset)?;
        Ok(Self {
            packed,
            len,
            ..self
        })
    }
}
