//! Events the value reader reports so that tests can observe them or decide
//! their outcome. In a production build the hook type is zero-sized and every
//! method does nothing; test builds replace this file with `tests/hooks.rs`.

use crate::distributed::storage::LocalDbError;
use crate::distributed::types::PhysicalValueAddress;

/// Hooks of one value reader.
#[derive(Default)]
pub(super) struct Hooks;

impl Hooks {
    /// Runs before one member is fetched alone; an error is the fetch's result.
    #[inline]
    pub(super) fn before_fetch(&self) -> Result<(), LocalDbError> {
        Ok(())
    }

    /// Runs before a batched read; an error fails the whole batch.
    #[inline]
    pub(super) fn before_batch_read(&self) -> Result<(), LocalDbError> {
        Ok(())
    }

    /// Runs with the outcome of each value cache lookup.
    #[inline]
    pub(super) fn looked_up(&self, _hit: bool) {}

    /// Runs with the number of members a scan or relocation page fetches.
    #[inline]
    pub(super) fn page_fetch(&self, _members: usize) {}

    /// Runs with the `(owner, slot, address)` rows a batch is about to ask.
    #[inline]
    pub(super) fn before_batch_submit(
        &self,
        _wanted: &[(usize, usize, PhysicalValueAddress)],
    ) -> Result<(), LocalDbError> {
        Ok(())
    }
}
