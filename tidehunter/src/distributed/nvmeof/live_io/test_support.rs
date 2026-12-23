//! Test hooks and test-only helpers of `LiveIo`. Production code never calls
//! them: the module is compiled only under `cfg(test)`.

use super::*;

impl LiveIo {
    /// Wake-poll CQEs reaped so far. Test only: proves a producer write reached
    /// the ring without being mistaken for a frame completion.
    pub(crate) fn wake_poll_completions(&self) -> u64 {
        self.wake_poll_completions
    }

    pub(crate) fn hold_completions(&mut self, ids: &[u64]) {
        self.held_ids.clear();
        self.held_ids.extend_from_slice(ids);
    }

    pub(crate) fn release_held(&mut self) {
        self.held_ids.clear();
    }

    /// Holds request `id` in addition to the held ones.
    pub(crate) fn hold_also(&mut self, id: u64) {
        self.held_ids.push(id);
    }

    /// Takes back one [`Self::hold_also`] of `id`.
    pub(crate) fn unhold(&mut self, id: u64) {
        if let Some(index) = self.held_ids.iter().position(|&held| held == id) {
            self.held_ids.remove(index);
        }
    }

    pub(crate) fn held_completion_count(&self) -> usize {
        self.held_completions.len()
    }

    /// The next accepted request is submitted normally, then its deadline is
    /// set to the insertion time. The kernel CQE arrives for a request already
    /// past its deadline: a terminal success or a failed CQE, observed late. No
    /// sleep and no device delay are involved.
    pub(crate) fn expire_after_submit(&mut self) {
        self.expire_after_submit = true;
    }

    /// Override one harvested CQE only after the real kernel operation retires.
    /// No submission or buffer lifetime is simulated.
    pub(crate) fn override_next_completion_result(&mut self, result: i32) {
        self.next_completion_result = Some(result);
    }

    pub(crate) fn override_completion_result(&mut self, id: u64, result: i32) {
        self.completion_results.push((id, result));
    }

    /// Fail read request `id` with `EIO` on its first CQE and again on the
    /// first one-page command of its re-read, so the operation fails.
    pub(crate) fn override_read_eio_exhausted(&mut self, id: u64) {
        for _ in 0..2 {
            self.completion_results.push((id, -libc::EIO));
        }
    }

    /// Fail write request `id` with `EIO` on its first CQE and again on the
    /// first one-page command of its rewrite, so the operation fails.
    pub(crate) fn override_write_eio_exhausted(&mut self, id: u64) {
        for _ in 0..2 {
            self.completion_results.push((id, -libc::EIO));
        }
    }

    /// Fail the next submission with `errno`, before any SQE.
    pub(crate) fn override_submit_result(&mut self, errno: i32) {
        self.next_submit_result = Some(errno);
    }

    /// Fail the next `submit_pending_write` with `errno`, as the kernel submit
    /// syscall does for a queue whose controller was deleted.
    pub(crate) fn override_pending_submit_result(&mut self, errno: i32) {
        self.next_pending_submit_result = Some(errno);
    }

    /// Fail the next waiting enter with `errno`, as a submit the kernel refuses
    /// does. SQEs already queued stay queued for the next progress call.
    pub(crate) fn override_enter_result(&mut self, errno: i32) {
        self.next_enter_result = Some(errno);
    }

    /// Fail every later enter of this queue with `errno`; no entry is taken.
    pub(crate) fn refuse_enters(&mut self, errno: i32) {
        self.refused_enters = Some(errno);
    }

    /// Let the next waiting enter take the first `count` entries, then fail it
    /// with `errno`.
    pub(crate) fn take_then_fail_enter(&mut self, count: u32, errno: i32) {
        self.partial_enter = Some((count, errno));
    }

    /// The result the armed hooks give the next waiting enter, if any.
    pub(super) fn injected_enter(&mut self) -> Option<io::Result<usize>> {
        let errno = match (self.partial_enter.take(), self.refused_enters) {
            (Some((count, errno)), _) => {
                if let Err(error) = self.ring.submit_first(count) {
                    return Some(Err(error));
                }
                errno
            }
            (None, Some(errno)) => errno,
            (None, None) => self.next_enter_result.take()?,
        };
        Some(Err(io::Error::from_raw_os_error(errno)))
    }

    /// `(offset, len)` of every accepted write, in order.
    pub(crate) fn submitted_writes(&self) -> &[(u64, usize)] {
        &self.submitted_writes
    }

    /// `(offset, bytes)` of every page command a write retry submitted, in
    /// order.
    pub(crate) fn retried_writes(&self) -> &[(u64, Vec<u8>)] {
        &self.retried_writes
    }

    /// Every write CQE of request `id`, including the page commands of its
    /// rewrite, reports `result`. Test only: the device keeps failing it.
    pub(crate) fn fail_write_completions_forever(&mut self, id: u64, result: i32) {
        self.failed_write_requests.push((id, result));
    }

    /// Safe upper bound for one member: its aligned block plus alignment slack.
    /// Summing member charges remains safe when a request merges reads. The
    /// production plan computes the exact charge of every submitted read.
    pub(crate) fn read_charge(&self, offset: u64, len: usize) -> Result<usize, LiveIoError> {
        let bytes = self
            .namespace
            .as_ref()
            .map(|namespace| namespace.bytes)
            .ok_or(LiveIoError::Invalid("queue has no own namespace"))?;
        let (_, size, _) = self.range(bytes, offset, len)?;
        let alignment = (self.block_size as usize).max(4096);
        size.checked_add(alignment - 1)
            .ok_or(LiveIoError::Invalid("request charge overflow"))
    }

    /// [`LiveIo::submit_planned_reads_traced`] with the submit left to the
    /// caller's next waiting enter.
    pub(crate) fn submit_planned_reads_traced_deferred(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_planned(id, plan, deadline, Instant::now(), trace, false)
    }
}
