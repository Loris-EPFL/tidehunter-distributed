//! The durable steps of a snapshot pass, at which a test can make it fail. In a
//! production build every function does nothing; test builds replace this file
//! with `tests/hooks.rs`.

use crate::distributed::storage::LocalDbError;

/// Pass-1 flushes completed; nothing stored.
#[inline]
pub(super) fn after_flush() -> Result<(), LocalDbError> {
    Ok(())
}

/// Index WAL files synced; no region stored.
#[inline]
pub(super) fn after_index_sync() -> Result<(), LocalDbError> {
    Ok(())
}

/// The owners synced every version the store names; nothing stored.
#[inline]
pub(super) fn after_durable_target() -> Result<(), LocalDbError> {
    Ok(())
}

/// Owner allocation views drained to the cut; nothing stored.
#[inline]
pub(super) fn after_drain() -> Result<(), LocalDbError> {
    Ok(())
}
