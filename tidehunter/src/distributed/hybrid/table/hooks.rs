//! Events the table reports so that tests can observe them or decide their
//! outcome. In a production build the hook type is zero-sized and every method
//! does nothing; test builds replace this file with `tests/hooks.rs`.

use crate::distributed::storage::LocalDbError;
use std::ops::Range;

/// Hooks of one table.
#[derive(Default)]
pub(in crate::distributed::hybrid) struct Hooks;

impl Hooks {
    /// Runs after a snapshot pass chose its head.
    #[inline]
    pub(in crate::distributed::hybrid) fn after_head_chosen(&self) {}

    /// Whether a checkpoint pin latches low before it samples the publication
    /// watermark, the order `TableInner::pin_checkpoint` requires.
    #[inline]
    pub(super) fn pins_low(&self) -> bool {
        true
    }

    /// Runs between a checkpoint pin's sample and its latch at that sample.
    #[inline]
    pub(super) fn after_pin_sample(&self) {}

    /// Runs after the staged members `members` of a batch reached their shard,
    /// before the batch commits. An error fails the publication.
    #[inline]
    pub(super) fn group_staged(&self, _members: Range<usize>) -> Result<(), LocalDbError> {
        Ok(())
    }

    /// Runs on the commit pool before one shard group is staged.
    #[inline]
    pub(super) fn commit_pool_task(&self) {}

    /// Runs after shard group `group` of a batch was staged.
    #[inline]
    pub(super) fn after_group(&self, _group: usize) {}
}

/// Runs between the two reads of a flush's frontier and its byte position.
#[inline]
pub(super) fn before_flushed_at_bytes() {}
