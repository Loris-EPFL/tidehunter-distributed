//! Test access to a position.

use super::super::VersionPosition;
use crate::distributed::storage::LocalDbError;

impl VersionPosition {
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
