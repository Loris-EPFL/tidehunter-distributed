//! Test access to a position.

use super::super::VersionPosition;
use crate::distributed::hybrid::location::LocationTable;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::PhysicalValueAddress;

impl VersionPosition {
    /// The logical batch epoch (fencing generation).
    pub(crate) fn epoch(&self) -> u32 {
        u32::try_from(self.batch().epoch).expect("an epoch of 18 bits")
    }

    /// The logical batch sequence.
    pub(crate) fn sequence(&self) -> u64 {
        self.batch().sequence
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
        self.repointed_to(location_id, offset, len)
    }

    /// [`Self::max_len`], exact for the short records of most tests.
    pub(crate) fn len(&self) -> u32 {
        self.max_len()
    }
}
