//! Test hooks and test-only helpers of `LiveIo`. Production code never calls
//! them: the module is compiled only under `cfg(test)`.

use super::*;

impl LiveIo {
    /// Wake-poll CQEs reaped so far. Test only: proves a producer or committer
    /// write reached the ring without being mistaken for a frame completion.
    pub(crate) fn wake_poll_completions(&self) -> u64 {
        self.wake_poll_completions
    }

    /// Stop the ring wake poll and register the completion eventfd, as an
    /// unsupported kernel does. Lets a test pin the ppoll fallback. The poll
    /// removal's CQEs are drained so the fallback starts on an empty ring.
    pub(crate) fn force_ppoll_fallback(&mut self) {
        self.cancel_wake_poll();
        if let Some(fd) = self.wake_fd {
            self.ring
                .register_eventfd(fd)
                .expect("the test eventfd registers as the completion wake");
        }
        let _ = self.wait(Duration::from_millis(10));
        let _ = self.progress();
        let _ = self.progress();
        if let Some(fd) = self.wake_fd {
            // The kernel may have signalled the completion eventfd for the
            // removal's CQEs. Drain that notification, so the next poll sees
            // only a caller's write.
            let mut value = 0u64;
            // SAFETY: value is writable for eight bytes and fd is open.
            unsafe { libc::read(fd, (&mut value as *mut u64).cast(), 8) };
        }
    }

    pub(crate) fn hold_completions(&mut self, ids: &[u64]) {
        self.held_ids.clear();
        self.held_ids.extend_from_slice(ids);
    }

    pub(crate) fn release_held(&mut self) {
        self.held_ids.clear();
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

    /// `(offset, len)` of every accepted write, in order.
    pub(crate) fn submitted_writes(&self) -> &[(u64, usize)] {
        &self.submitted_writes
    }

    /// Whether each submitted write carried FUA, in submission order.
    pub(crate) fn submitted_data_sync(&self) -> &[bool] {
        &self.submitted_data_sync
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

    /// Terminal CQEs observed but not yet delivered, for the read path only.
    ///
    /// The hook `hold_completions` retires an operation and postpones its
    /// delivery. A reader must treat that completion as outstanding: its
    /// result has not been harvested, exactly like a CQE the ring still holds.
    pub(crate) fn outstanding_with_held(&self) -> usize {
        self.operations.len() + self.held_completions.len()
    }

    /// Safe upper bound for one member: its aligned block plus alignment slack.
    /// Summing member charges remains safe when a request merges reads. The
    /// production plan computes the exact charge of every submitted read.
    pub(crate) fn read_charge(&self, offset: u64, len: usize) -> Result<usize, LiveIoError> {
        let (_, size, _) = self.range(self.namespace.bytes, offset, len)?;
        let alignment = (self.namespace.block_size as usize).max(4096);
        size.checked_add(alignment - 1)
            .ok_or(LiveIoError::Invalid("request charge overflow"))
    }

    /// Plan and submit one read against an attached namespace, with the submit
    /// left to the caller's next waiting enter. The production inline paths
    /// plan once and submit the plan; this is the ranges form for fixtures.
    pub(crate) fn submit_reads_at_deferred(
        &mut self,
        id: u64,
        slot: NamespaceSlot,
        ranges: &[(u64, usize)],
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let plan = self.plan_read_request_at(slot, ranges)?;
        self.submit_planned_at(id, slot, plan, deadline, trace, false)
    }

    /// [`LiveIo::submit_reads_traced`] with the submit left to the caller's
    /// next waiting enter.
    pub(crate) fn submit_reads_traced_deferred(
        &mut self,
        id: u64,
        ranges: &[(u64, usize)],
        deadline: Instant,
        trace: Option<&crate::distributed::remote_db::ReadTraceChild>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let plan = self.plan_read_request(ranges)?;
        self.submit_planned(0, id, plan, deadline, trace, false)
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
        self.submit_planned(0, id, plan, deadline, trace, false)
    }
}
