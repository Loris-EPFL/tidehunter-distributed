use super::*;

impl LiveIo {
    /// Queue one planned direct read without entering the kernel. The caller
    /// submits and waits with [`Self::submit_and_wait_reads`]. `now` is the
    /// clock the caller read for its own deadlines.
    pub(crate) fn submit_planned_direct(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
        now: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        self.submit_planned(id, plan, deadline, now, false)
    }

    pub(super) fn submit_planned(
        &mut self,
        id: u64,
        plan: ReadPlan,
        deadline: Instant,
        now: Instant,
        submit_now: bool,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let outcome = self.submit(id, plan.reads, None, deadline, now)?;
        if submit_now && outcome == LiveSubmitOutcome::Submitted {
            // Start the I/O now: a lane keeps several requests in flight and
            // must not wait for its next progress call to submit. A deferred
            // caller leaves the SQE for its waiting enter instead.
            let _ = self.flush_submissions();
        }
        Ok(outcome)
    }

    /// Re-admits blocks that dropped member slices returned. Lent blocks left
    /// the byte budget, so a block re-enters only while the budget has room;
    /// retained slices therefore cannot starve this queue. Bounded by `slots`.
    pub(super) fn reclaim(&mut self) {
        for _ in 0..self.slots {
            // Nothing queued: skip the channel. Relaxed: a block returned just
            // now is taken by a later call.
            if self.lane.queued_bytes.load(Ordering::Relaxed) == 0 {
                return;
            }
            let Ok(buffer) = self.returns.try_recv() else {
                return;
            };
            let len = buffer.data.len();
            self.lane.queued_bytes.fetch_sub(len, Ordering::Relaxed);
            if self
                .allocated_bytes
                .checked_add(len)
                .is_some_and(|n| n <= self.max_bytes)
                && self.retained_bytes.saturating_add(len) <= self.max_retain_bytes
            {
                self.allocated_bytes += len;
                self.retained_bytes += len;
                self.pool.push(buffer);
            }
        }
    }

    pub(super) fn buffer(&mut self, len: usize) -> Result<Buffer, LiveIoError> {
        self.hooks.buffer()?;
        self.reclaim();
        if let Some(index) = self.pool.iter().position(|b| b.len == len) {
            let buffer = self.pool.swap_remove(index);
            self.retained_bytes -= buffer.data.len();
            return Ok(buffer);
        }
        let align = (self.block_size as usize).max(4096);
        let charge = len
            .checked_add(align - 1)
            .ok_or(LiveIoError::Invalid("buffer overflow"))?;
        while self
            .allocated_bytes
            .checked_add(charge)
            .is_none_or(|n| n > self.max_bytes)
        {
            let Some(buffer) = self.pool.pop() else {
                return Err(LiveIoError::Invalid("buffer capacity exhausted"));
            };
            self.retained_bytes -= buffer.data.len();
            self.allocated_bytes -= buffer.data.len();
        }
        let b = Buffer::new(len, align);
        self.allocated_bytes += b.data.len();
        Ok(b)
    }

    /// Returns a prepared operation's DMA buffer to the pool that owns it. Only
    /// called before an SQE names it, so no device reference exists.
    fn release_prepared(&mut self, op: Operation) {
        if op.owned {
            self.write_pool.release(op.buffer);
        } else {
            Self::return_buffer(
                &mut self.pool,
                &mut self.retained_bytes,
                &mut self.allocated_bytes,
                self.max_retain_bytes,
                op.buffer,
            );
        }
    }

    /// Drop the operations of `entries`, which never reached the submission
    /// queue, so no SQE names their buffers.
    fn unstage(&mut self, entries: &[(Sqe, u64)]) {
        for (_, token) in entries {
            if let Some(op) = self.operations.remove(token) {
                self.release_prepared(op);
            }
        }
    }

    /// Return a block to this ring's idle cache, or drop it when the retained
    /// byte cap is reached. `allocated_bytes` already counts the block.
    pub(super) fn return_buffer(
        pool: &mut Vec<Buffer>,
        retained_bytes: &mut usize,
        allocated_bytes: &mut usize,
        max_retain_bytes: usize,
        buffer: Buffer,
    ) {
        let len = buffer.data.len();
        if retained_bytes.saturating_add(len) <= max_retain_bytes {
            *retained_bytes += len;
            pool.push(buffer);
        } else {
            *allocated_bytes -= len;
        }
    }

    /// Tests slot and byte credit without borrowing a buffer.
    pub(crate) fn has_credit(&self, len: usize) -> bool {
        self.operations.len() < self.slots
            && len
                .checked_add((self.block_size as usize).max(4096) - 1)
                .and_then(|charge| self.used_bytes.checked_add(charge))
                .is_some_and(|bytes| bytes <= self.max_bytes)
    }

    /// Takes one owned aligned write buffer of at least `len` bytes, or returns
    /// Full without waiting. On a queue with a configured pool the buffer holds
    /// one maximum frame; otherwise it holds exactly `len` bytes under the
    /// queue's byte budget. Bytes are initialized but may hold a prior write.
    /// Callers must fill the whole frame, including padding, before submitting.
    ///
    /// The value owns its allocation and does not borrow this queue, so a filler
    /// thread can hold it and the queue's owner can submit it afterwards. It
    /// returns to the pool only when its CQE is harvested, when submission is
    /// refused, or when it is dropped before submission.
    pub fn write_buffer(&mut self, len: usize) -> Result<LiveWriteBuffer, LiveIoError> {
        if self.closed || self.fatal_at.is_some() {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        self.hooks.write_buffer(&mut self.stats)?;
        let namespace = self.own_namespace()?;
        if namespace.access != LiveNamespaceAccess::ReadWrite {
            return Err(LiveIoError::Invalid("namespace is read only"));
        }
        let (_, size, member) = self.range(namespace.bytes, 0, len)?;
        if member != 0 || size != len {
            return Err(LiveIoError::Invalid("write must cover aligned whole frame"));
        }
        let charge = len
            .checked_add((self.block_size as usize).max(4096) - 1)
            .ok_or(LiveIoError::Invalid("buffer overflow"))?;
        if self.operations.len() == self.slots
            || self
                .used_bytes
                .checked_add(charge)
                .is_none_or(|n| n > self.max_bytes)
        {
            return Err(LiveIoError::Full);
        }
        let buffer = self.write_pool.acquire(len)?;
        Ok(LiveWriteBuffer {
            buffer: Some(buffer),
            pool: Arc::clone(&self.write_pool),
        })
    }

    /// Submits a buffer taken by [`Self::write_buffer`]. Called through
    /// [`LiveWriteBuffer::submit_write_buffer`], which owns the buffer. Every
    /// error path returns the buffer to its pool before this function returns:
    /// no SQE names it then, so the device cannot read it.
    pub(super) fn submit_write_buffer(
        &mut self,
        buffer: Buffer,
        id: u64,
        offset: u64,
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let len = buffer.len;
        let mut owned = Some(buffer);
        let result = self.submit_owned_write(id, offset, len, deadline, &mut owned);
        if let Some(buffer) = owned.take() {
            self.write_pool.release(buffer);
        }
        result
    }

    fn submit_owned_write(
        &mut self,
        id: u64,
        offset: u64,
        len: usize,
        deadline: Instant,
        buffer: &mut Option<Buffer>,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let namespace = self.own_namespace()?;
        if namespace.access != LiveNamespaceAccess::ReadWrite {
            return Err(LiveIoError::Invalid("namespace is read only"));
        }
        let (start, size, member) = self.range(namespace.bytes, offset, len)?;
        if member != 0 || size != len {
            return Err(LiveIoError::Invalid("write must cover aligned whole frame"));
        }
        self.submit(
            id,
            smallvec::smallvec![PlannedRead {
                direct_fd: None,
                offset: start,
                len: size,
                members: smallvec::smallvec![MemberSlice {
                    index: 0,
                    start: 0,
                    len: size,
                }],
            }],
            Some(WriteData::Owned(buffer)),
            deadline,
            Instant::now(),
        )
    }

    /// Checks a request against the queue's state and limits. Returns its byte
    /// charge, or `None` when the queue has no room for it now.
    fn admit(
        &mut self,
        id: u64,
        ranges: &[PlannedRead],
        write: bool,
        deadline: Instant,
        now: Instant,
    ) -> Result<Option<usize>, LiveIoError> {
        if self.closed || self.fatal_at.is_some() {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        if ranges.is_empty() || self.requests.contains_key(&id) {
            return Err(LiveIoError::Invalid("empty or duplicate request"));
        }
        if now >= deadline {
            // Nothing was submitted and no buffer left the pool: the caller
            // may retry this read. A reused buffer could still receive DMA, so
            // only a request that never reached the ring is retry-safe.
            self.stats.timeouts += 1;
            return Err(LiveIoError::Timeout);
        }
        let charge = self.plan_charge(ranges)?;
        if ranges.len() > self.slots || charge > self.max_bytes {
            return if write {
                Err(LiveIoError::Invalid("request exceeds queue limit"))
            } else {
                Ok(None)
            };
        }
        if self.operations.len() + ranges.len() > self.slots
            || self
                .used_bytes
                .checked_add(charge)
                .is_none_or(|n| n > self.max_bytes)
        {
            return Ok(None);
        }
        Ok(Some(charge))
    }

    /// Takes the buffer of one planned range of `request` and records its
    /// operation under `token`. Returns the entry to push for it.
    fn stage(
        &mut self,
        request: u64,
        read: PlannedRead,
        data: &mut Option<WriteData<'_>>,
        token: u64,
        now: Instant,
    ) -> Result<(Sqe, u64), LiveIoError> {
        let PlannedRead {
            direct_fd,
            offset,
            len,
            members,
        } = read;
        let target = match direct_fd {
            Some(fd) => FileTarget {
                file: fd,
                fixed_file: false,
            },
            None => self.own_target()?,
        };
        let mut buffer = match data {
            Some(WriteData::Owned(buffer)) => buffer
                .take()
                .ok_or(LiveIoError::Invalid("write buffer missing"))?,
            _ => self.buffer(len)?,
        };
        self.hooks.fill(data.as_ref(), &mut buffer);
        let write = data.is_some();
        let entry = if write {
            Sqe::Write {
                fd: target.file,
                buf: buffer.ptr(),
                len: len as u32,
                offset,
                fixed_file: target.fixed_file,
            }
        } else {
            Sqe::Read {
                fd: target.file,
                buf: buffer.ptr(),
                len: len as u32,
                offset,
                fixed_file: target.fixed_file,
            }
        };
        if write {
            self.hooks.write_accepted(offset, len);
        }
        // Built in place: no second copy moves every operation.
        self.operations.insert(
            token,
            Operation {
                request,
                members,
                buffer,
                write,
                owned: matches!(data, Some(WriteData::Owned(_))),
                queued: now,
                submitted: None,
                retry: Retry {
                    target,
                    offset,
                    len: len as u32,
                    paged: None,
                },
            },
        );
        Ok((entry, token))
    }

    pub(super) fn submit(
        &mut self,
        id: u64,
        ranges: SmallVec<[PlannedRead; 1]>,
        mut data: Option<WriteData<'_>>,
        deadline: Instant,
        now: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        let write = data.is_some();
        let Some(charge) = self.admit(id, &ranges, write, deadline, now)? else {
            return Ok(LiveSubmitOutcome::Full);
        };
        let end = self
            .next_token
            .checked_add(ranges.len() as u64)
            .ok_or(LiveIoError::Invalid("token exhausted"))?;
        let members: usize = ranges.iter().map(|read| read.members.len()).sum();
        let read_bytes: u64 = ranges.iter().map(|read| read.len as u64).sum();
        let operations = ranges.len();
        // Scalar reads and writes keep all transient SQE metadata inline.
        let mut entries = SmallVec::<[(Sqe, u64); 1]>::with_capacity(ranges.len());
        for (token, read) in (self.next_token..end).zip(ranges) {
            match self.stage(id, read, &mut data, token, now) {
                Ok(entry) => entries.push(entry),
                Err(error) => {
                    self.unstage(&entries);
                    return Err(error);
                }
            }
        }
        // SAFETY: SQEs reference buffers moved into `operations` above, and those
        // allocations live until every terminal CQE, or the queue is abandoned
        // and never enters the kernel again. A fixed-file SQE names the slot of
        // the queue's own namespace, which `replace_namespace` changes only with
        // no operation queued. A direct-fd SQE names a descriptor that the
        // caller keeps open until the terminal CQE (`ActiveCall` or
        // `QuarantineJob` holds the file slot).
        if !unsafe { self.ring.push(&entries) } {
            self.unstage(&entries);
            return Ok(LiveSubmitOutcome::Full);
        }
        let deadline = self.hooks.deadline(deadline);
        self.requests.insert(
            id,
            Request {
                remaining: operations,
                records: if write {
                    Vec::new()
                } else {
                    (0..members).map(|_| None).collect()
                },
                write,
                deadline,
                cancelled_at: None,
                error: None,
                failed_fd: None,
                charge,
            },
        );
        self.used_bytes += charge;
        self.queued.extend(self.next_token..end);
        self.next_token = end;
        if write {
            self.stats.write_requests += 1;
            self.stats.write_operations += operations as u64;
            self.stats.requested_write_bytes += read_bytes;
        } else {
            self.stats.read_requests += 1;
            self.stats.read_operations += operations as u64;
            self.stats.requested_read_bytes += read_bytes;
            self.stats.merged_members += (members - operations) as u64;
            self.stats.read_sqes_saved += (members - operations) as u64;
        }
        Ok(LiveSubmitOutcome::Submitted)
    }
}
