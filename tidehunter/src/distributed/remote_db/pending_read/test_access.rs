//! What tests reach inside [`ReadService`].

use super::*;
use std::sync::mpsc;

impl ReadService {
    pub(crate) fn live_pool_for_test(&self) -> Option<Arc<LiveControllerPool>> {
        self.state.live_pool.lock().clone()
    }

    pub(crate) fn live_archive_for_test(
        &self,
        epoch: u64,
    ) -> Option<crate::distributed::tcp::ClientLiveArchive> {
        self.direct.live_archive_for_test(epoch)
    }

    /// Replace the immutable read limits for later admissions.
    pub(in super::super) fn set_limits_for_test(&self, max_bytes: Option<usize>) {
        if let Some(bytes) = max_bytes {
            self.direct.set_max_bytes_for_test(bytes);
        }
    }

    /// Arm one completion result override on the ring of the next read.
    pub(crate) fn arm_next_completion_result_for_test(&self, result: i32) {
        self.direct.arm_next_completion_result_for_test(result);
    }

    pub(crate) fn read_errors_for_test(&self) -> u64 {
        self.state.diagnostics.read_errors.load(Ordering::Relaxed)
    }

    #[cfg(feature = "test_methods")]
    pub(crate) fn relocation_deferrals_for_test(&self) -> u64 {
        self.state
            .diagnostics
            .relocation_deferrals
            .load(Ordering::Relaxed)
    }

    /// Live read submissions so far.
    pub(in super::super) fn live_read_submissions_for_test(&self) -> u64 {
        self.state.live_read_submissions.load(Ordering::Relaxed)
    }

    pub(in super::super) fn direct_rings_created_for_test(&self) -> usize {
        self.direct.rings_created_for_test()
    }

    pub(in super::super) fn direct_checked_out_rings_for_test(&self) -> usize {
        self.direct.checked_out_rings_for_test()
    }

    /// Take every ring a read of `owner` may claim until the guard drops.
    pub(in super::super) fn hold_rings_for_test(&self, owner: usize) -> impl Drop + '_ {
        self.direct.hold_rings_for_test(Some(owner))
    }

    pub(in super::super) fn direct_stop_polls_for_test(&self) -> usize {
        self.direct.stop_polls_for_test()
    }

    pub(in super::super) fn direct_pause_next_read_entry(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        self.direct.pause_next_read_entry()
    }

    /// Hold every byte of the gate, so a read above its ring's share waits.
    pub(in super::super) fn hold_gate_for_test(&self) -> Result<admission::GateHold, LocalDbError> {
        let (_, limit) = admission::byte_limits(self.max_bytes(), self.direct.rings_for_test());
        self.state.hold_bytes(
            smallvec::smallvec![(0, usize::MAX)],
            limit,
            Instant::now() + self.timeout,
        )
    }
}
