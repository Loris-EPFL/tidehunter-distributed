//! Test build of the snapshot hooks: fail a pass at one durable step.

use crate::distributed::storage::LocalDbError;
use std::cell::Cell;

/// A durable step of the pass. A pass that fails at one has performed every
/// side effect up to it and none after, exactly what a process crash at that
/// boundary leaves on disk.
#[allow(
    clippy::enum_variant_names,
    reason = "each variant names the durable step the pass has just completed"
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SnapshotBoundary {
    /// Pass-1 flushes completed; nothing stored.
    AfterFlush,
    /// The owners synced every version the store names; nothing stored.
    AfterDurableTarget,
    /// Owner allocation views drained to the head; nothing stored.
    AfterDrain,
    /// Index WAL files synced; no region stored.
    AfterIndexSync,
}

thread_local! {
    static SNAPSHOT_FAULT: Cell<Option<SnapshotBoundary>> = const { Cell::new(None) };
}

/// Fail the next pass at `boundary` on this thread.
pub(crate) fn inject_snapshot_fault(boundary: SnapshotBoundary) {
    SNAPSHOT_FAULT.with(|slot| slot.set(Some(boundary)));
}

fn reached(boundary: SnapshotBoundary) -> Result<(), LocalDbError> {
    if SNAPSHOT_FAULT.with(Cell::get) != Some(boundary) {
        return Ok(());
    }
    SNAPSHOT_FAULT.with(|slot| slot.set(None));
    Err(LocalDbError::new(format!(
        "injected snapshot crash at {boundary:?}"
    )))
}

pub(super) fn after_flush() -> Result<(), LocalDbError> {
    reached(SnapshotBoundary::AfterFlush)
}

pub(super) fn after_index_sync() -> Result<(), LocalDbError> {
    reached(SnapshotBoundary::AfterIndexSync)
}

pub(super) fn after_durable_target() -> Result<(), LocalDbError> {
    reached(SnapshotBoundary::AfterDurableTarget)
}

pub(super) fn after_drain() -> Result<(), LocalDbError> {
    reached(SnapshotBoundary::AfterDrain)
}
