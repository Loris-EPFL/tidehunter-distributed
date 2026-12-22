//! Test observation of the admission counters. Production code never calls
//! these accessors: the module is compiled only under `cfg(test)`.

use super::*;

impl Admission {
    /// Both reserved counts from one SeqCst load, for the admission-pause
    /// handshake only.
    fn retained_counts_seqcst(&self) -> (usize, usize) {
        let packed = self.retained.load(Ordering::SeqCst);
        (Self::packed_requests(packed), Self::packed_bytes(packed))
    }
}

impl State {
    /// Both reserved counts from one SeqCst load, for the admission-pause
    /// handshake only.
    ///
    /// The pauser sets `admission_paused` and then reads these counts, while
    /// an admission reserves with SeqCst and rechecks the flag with SeqCst.
    /// A total order over the flag and the packed word is required, so an
    /// Acquire load is not enough here.
    pub(in crate::distributed::remote_db::pending_read) fn retained_counts_seqcst(
        &self,
    ) -> (usize, usize) {
        self.admission.retained_counts_seqcst()
    }

    /// Registered admission waiters.
    pub(in crate::distributed::remote_db::pending_read) fn admission_waiters(&self) -> usize {
        self.admission.waiters.load(Ordering::Acquire)
    }
}
