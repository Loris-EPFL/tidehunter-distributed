//! Constructors, observers and arming methods of `LiveIo` that only tests call.

use super::*;

const MAX_ATTACHED_NAMESPACES: usize = 1024;

impl ReadPlan {
    /// SQE slots this plan takes.
    pub(crate) fn slots(&self) -> usize {
        self.reads.len()
    }

    /// Buffer bytes of the direct reads: each block range plus the 4095-byte
    /// alignment slack of a 4 KiB block.
    pub(crate) fn bytes(&self) -> usize {
        self.reads
            .iter()
            .filter(|read| read.len != 0)
            .map(|read| read.len + 4095)
            .sum()
    }
}

impl LiveIo {
    pub(crate) fn attach(
        &mut self,
        namespace: Arc<LiveNamespace>,
    ) -> Result<NamespaceSlot, LiveIoError> {
        if self.closed {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        if namespace.block_size != self.block_size {
            return Err(LiveIoError::Invalid(
                "attached namespace block size differs",
            ));
        }
        let (slot, reused) = match self.attached.iter().position(Option::is_none) {
            Some(index) => (index, true),
            None => {
                if self.attached.len() >= MAX_ATTACHED_NAMESPACES {
                    return Err(LiveIoError::Invalid("too many attached namespaces"));
                }
                (self.attached.len(), false)
            }
        };
        let fd = namespace.file.as_raw_fd();
        if !reused {
            self.attached.push(Some(namespace));
            self.slot_registered.push(false);
        } else {
            self.attached[slot] = Some(namespace);
        }
        if self.fixed_table
            && self
                .ring
                .register_files_update(slot as u32 + 1, &[fd])
                .is_ok_and(|updated| updated == 1)
        {
            self.slot_registered[slot] = true;
        }
        Ok(NamespaceSlot(slot as u32))
    }

    /// Plan one read against an attached namespace.
    pub(crate) fn plan_read_request_at(
        &self,
        slot: NamespaceSlot,
        ranges: &[(u64, usize)],
    ) -> Result<ReadPlan, LiveIoError> {
        let namespace = self
            .attached
            .get(slot.0 as usize)
            .and_then(Option::as_ref)
            .ok_or(LiveIoError::Invalid("invalid namespace slot"))?;
        let reads = self.plan_reads_single(slot.0 as usize + 1, namespace.bytes, ranges)?;
        Ok(ReadPlan { reads })
    }

    /// Submit a read planned against an attached namespace.
    pub(crate) fn submit_planned_reads_at(
        &mut self,
        id: u64,
        slot: NamespaceSlot,
        plan: ReadPlan,
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        if !self
            .attached
            .get(slot.0 as usize)
            .is_some_and(Option::is_some)
        {
            return Err(LiveIoError::Invalid("invalid namespace slot"));
        }
        self.submit_planned(id, plan, deadline, Instant::now(), true)
    }

    /// Submit now for an ordinary lane, or enqueue the SQEs for a deferred
    /// lane-worker batch without entering the kernel.
    pub(crate) fn submit_planned_reads_or_deferred(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
        defer: bool,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_planned(id, plan, deadline, Instant::now(), !defer)
    }

    /// Bytes currently held by idle blocks in this ring's cache.
    pub(crate) fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    /// Bytes returned by dropped slices and still queued for this ring.
    pub(crate) fn pending_return_bytes(&self) -> usize {
        self.lane.queued_bytes.load(Ordering::Relaxed)
    }

    /// Free request credit: `(SQE slots, bytes)` another read may take now.
    pub(crate) fn credit(&self) -> (usize, usize) {
        (
            self.slots.saturating_sub(self.operations.len()),
            self.max_bytes.saturating_sub(self.used_bytes),
        )
    }

    /// Total request credit, for the check that a read fits an idle queue.
    pub(crate) fn capacity(&self) -> (usize, usize) {
        (self.slots, self.max_bytes)
    }

    pub(super) fn plan_reads(
        &self,
        bytes: u64,
        ranges: &[(u64, usize)],
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        self.plan_reads_single(0, bytes, ranges)
    }

    fn plan_reads_single(
        &self,
        file_index: usize,
        bytes: u64,
        ranges: &[(u64, usize)],
    ) -> Result<SmallVec<[PlannedRead; 1]>, LiveIoError> {
        if ranges.is_empty() || ranges.len() > self.slots * MAX_MERGE_MEMBERS {
            return Err(LiveIoError::Invalid("request exceeds member limit"));
        }
        // Built in this frame: `with_capacity` returns the inline array by value.
        let mut aligned = SmallVec::<[AlignedRange; 32]>::new();
        aligned.reserve(ranges.len());
        for (index, &(offset, len)) in ranges.iter().enumerate() {
            let (start, size, member) = self.range(bytes, offset, len)?;
            aligned.push(AlignedRange {
                file_index,
                direct_fd: None,
                offset: start,
                len: size,
                member,
                member_len: len,
                index,
            });
        }
        self.plan_aligned(&mut aligned, ranges.len())
    }

    pub(crate) fn stats(&self) -> LiveIoStats {
        self.stats
    }

    /// Writes one aligned whole frame, copied into an owned buffer.
    pub(crate) fn submit_write(
        &mut self,
        id: u64,
        offset: u64,
        data: &[u8],
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let namespace = self.own_namespace()?;
        if namespace.access != LiveNamespaceAccess::ReadWrite {
            return Err(LiveIoError::Invalid("namespace is read only"));
        }
        let (start, size, member) = self.range(namespace.bytes, offset, data.len())?;
        if member != 0 || size != data.len() {
            return Err(LiveIoError::Invalid("write must cover aligned whole frame"));
        }
        self.submit(
            id,
            smallvec::smallvec![PlannedRead {
                file_index: 0,
                direct_fd: None,
                offset: start,
                len: size,
                members: smallvec::smallvec![MemberSlice {
                    index: 0,
                    start: 0,
                    len: size,
                }],
            }],
            Some(WriteData::Borrowed(data)),
            deadline,
            Instant::now(),
        )
    }

    /// Plan one read against this queue's own namespace.
    pub(crate) fn plan_read_request(
        &self,
        ranges: &[(u64, usize)],
    ) -> Result<ReadPlan, LiveIoError> {
        let namespace = self
            .namespace
            .as_ref()
            .ok_or(LiveIoError::Invalid("queue has no own namespace"))?;
        let reads = self.plan_reads_single(0, namespace.bytes, ranges)?;
        Ok(ReadPlan { reads })
    }

    /// Submit a read planned against this queue's own namespace.
    pub(crate) fn submit_planned_reads(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_planned(id, plan, deadline, Instant::now(), true)
    }

    /// Plan and submit one read against this queue's own namespace.
    pub(crate) fn submit_reads(
        &mut self,
        id: u64,
        ranges: &[(u64, usize)],
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let plan = self.plan_read_request(ranges)?;
        self.submit_planned_reads(id, plan, deadline)
    }

    /// Cancellation does not release ownership or imply that a write had no effect.
    pub(crate) fn cancel(&mut self, id: u64) {
        if let Some(r) = self.requests.get_mut(&id) {
            r.cancelled_at.get_or_insert_with(Instant::now);
        }
    }

    /// Wake-poll CQEs reaped so far. Test only: proves a producer write reached
    /// the ring without being mistaken for a frame completion.
    pub(crate) fn wake_poll_completions(&self) -> u64 {
        self.hooks.wake_poll_completions
    }

    pub(crate) fn hold_completions(&mut self, ids: &[u64]) {
        self.hooks.held_ids.clear();
        self.hooks.held_ids.extend_from_slice(ids);
    }

    pub(crate) fn release_held(&mut self) {
        self.hooks.held_ids.clear();
    }

    /// Holds request `id` in addition to the held ones.
    pub(crate) fn hold_also(&mut self, id: u64) {
        self.hooks.held_ids.push(id);
    }

    /// Takes back one [`Self::hold_also`] of `id`.
    pub(crate) fn unhold(&mut self, id: u64) {
        if let Some(index) = self.hooks.held_ids.iter().position(|&held| held == id) {
            self.hooks.held_ids.remove(index);
        }
    }

    pub(crate) fn held_completion_count(&self) -> usize {
        self.hooks.held_completions.len()
    }

    /// The next accepted request is submitted normally, then its deadline is
    /// set to the insertion time. The kernel CQE arrives for a request already
    /// past its deadline: a terminal success or a failed CQE, observed late. No
    /// sleep and no device delay are involved.
    pub(crate) fn expire_after_submit(&mut self) {
        self.hooks.expire_after_submit = true;
    }

    /// Override one harvested CQE only after the real kernel operation retires.
    /// No submission or buffer lifetime is simulated.
    pub(crate) fn override_next_completion_result(&mut self, result: i32) {
        self.hooks.next_completion_result = Some(result);
    }

    pub(crate) fn override_completion_result(&mut self, id: u64, result: i32) {
        self.hooks.completion_results.push((id, result));
    }

    /// Fail read request `id` with `EIO` on its first CQE and again on the
    /// first one-page command of its re-read, so the operation fails.
    pub(crate) fn override_read_eio_exhausted(&mut self, id: u64) {
        for _ in 0..2 {
            self.hooks.completion_results.push((id, -libc::EIO));
        }
    }

    /// Fail write request `id` with `EIO` on its first CQE and again on the
    /// first one-page command of its rewrite, so the operation fails.
    pub(crate) fn override_write_eio_exhausted(&mut self, id: u64) {
        for _ in 0..2 {
            self.hooks.completion_results.push((id, -libc::EIO));
        }
    }

    /// Fail the next submission with `errno`, before any SQE.
    pub(crate) fn override_submit_result(&mut self, errno: i32) {
        self.hooks.next_submit_result = Some(errno);
    }

    /// Fail the next waiting enter with `errno`, as a submit the kernel refuses
    /// does. SQEs already queued stay queued for the next progress call.
    pub(crate) fn override_enter_result(&mut self, errno: i32) {
        self.hooks.next_enter_result = Some(errno);
    }

    /// Fail every later enter of this queue with `errno`; no entry is taken.
    pub(crate) fn refuse_enters(&mut self, errno: i32) {
        self.hooks.refused_enters = Some(errno);
    }

    /// Let the next waiting enter take the first `count` entries, then fail it
    /// with `errno`.
    pub(crate) fn take_then_fail_enter(&mut self, count: u32, errno: i32) {
        self.hooks.partial_enter = Some((count, errno));
    }

    /// `(offset, len)` of every accepted write, in order.
    pub(crate) fn submitted_writes(&self) -> &[(u64, usize)] {
        &self.hooks.submitted_writes
    }

    /// `(offset, bytes)` of every page command a write retry submitted, in
    /// order.
    pub(crate) fn retried_writes(&self) -> &[(u64, Vec<u8>)] {
        &self.hooks.retried_writes
    }

    /// Every write CQE of request `id`, including the page commands of its
    /// rewrite, reports `result`. Test only: the device keeps failing it.
    pub(crate) fn fail_write_completions_forever(&mut self, id: u64, result: i32) {
        self.hooks.failed_write_requests.push((id, result));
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

    /// [`LiveIo::submit_planned_reads`] with the submit left to the caller's
    /// next waiting enter.
    pub(crate) fn submit_planned_reads_deferred(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_planned(id, plan, deadline, Instant::now(), false)
    }
}
