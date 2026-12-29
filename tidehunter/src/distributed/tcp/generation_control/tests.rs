//! Test control of an owner's generation trim.

use crate::distributed::storage::CrashCut;
use crate::distributed::tcp::StorageNode;
use std::sync::mpsc::{Receiver, SyncSender};

/// Owner crash points inside `TrimGeneration`, after the named durable step.
/// The owner reports an error at the point and the test restarts it from disk,
/// which is exactly the durable state at that boundary.
#[allow(
    clippy::enum_variant_names,
    reason = "each variant names the durable trim step the owner has just completed"
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OwnerTrimCrash {
    /// A zero-end seal for an abandoned generation was installed.
    AfterEmptySeal,
    /// The files of a pending retirement are unlinked and their tombstones
    /// dropped; the ledger still names the generation.
    AfterPendingFiles,
    /// Ledger without the generation and with `trim_pending` is installed.
    AfterLedger,
    /// The lookahead marker was removed but its directory was not synced.
    AfterLookaheadMarkerUnlink,
    /// Lookahead marker release and marker directory sync completed.
    AfterLookaheadMarker,
    /// The lookahead WAL was unlinked but its parent was not synced.
    AfterLookaheadFileUnlink,
    /// Lookahead WAL unlink and its parent directory sync completed.
    AfterLookaheadUnlink,
    /// The generation directory is deleted and the root synced.
    AfterUnlink,
}

impl StorageNode {
    pub(crate) fn fail_next_generation_trim(&self, point: OwnerTrimCrash) {
        self.inventory.lock().fail_next_trim(point);
    }

    /// Arm a crash cut on the log of a sealed generation, whatever serves now.
    pub(crate) fn arm_sealed_crash_cut(&self, generation: u64, cut: CrashCut) {
        self.inventory
            .lock()
            .sealed_log_for_test(generation)
            .arm_crash_cut(cut);
    }

    /// Park the next trim after it detached the generation, with the
    /// inventory held. Returns (entered, resume).
    pub(crate) fn pause_next_trim_after_detach(&self) -> (Receiver<()>, SyncSender<()>) {
        self.inventory.lock().pause_trim_after_detach()
    }
}
