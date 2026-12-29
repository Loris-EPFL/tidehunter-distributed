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
    pub(super) fn release_prepared(&mut self, op: Operation) {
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
    pub(super) fn unstage(&mut self, entries: &[(Sqe, u64)]) {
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

    pub(super) fn submit_owned_write(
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
            Some(WriteData::Owned(buffer)),
            deadline,
            Instant::now(),
        )
    }

    pub(super) fn submit(
        &mut self,
        id: u64,
        ranges: SmallVec<[PlannedRead; 1]>,
        mut data: Option<WriteData<'_>>,
        deadline: Instant,
        now: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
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
        let charge = self.plan_charge(&ranges)?;
        if ranges.len() > self.slots || charge > self.max_bytes {
            return if data.is_some() {
                Err(LiveIoError::Invalid("request exceeds queue limit"))
            } else {
                Ok(LiveSubmitOutcome::Full)
            };
        }
        if self.operations.len() + ranges.len() > self.slots
            || self
                .used_bytes
                .checked_add(charge)
                .is_none_or(|n| n > self.max_bytes)
        {
            return Ok(LiveSubmitOutcome::Full);
        }
        let end = self
            .next_token
            .checked_add(ranges.len() as u64)
            .ok_or(LiveIoError::Invalid("token exhausted"))?;
        let members: usize = ranges.iter().map(|read| read.members.len()).sum();
        let read_bytes: u64 = ranges.iter().map(|read| read.len as u64).sum();
        let operations = ranges.len();
        let flush = data.is_some() && read_bytes == 0;
        let owned = matches!(data, Some(WriteData::Owned(_)));
        // Scalar reads and writes keep all transient SQE metadata inline.
        let mut entries = SmallVec::<[(Sqe, u64); 1]>::with_capacity(ranges.len());
        for (index, read) in ranges.into_iter().enumerate() {
            let PlannedRead {
                file_index,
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
                None => match self.target_for(file_index) {
                    Ok(target) => target,
                    Err(error) => {
                        self.unstage(&entries);
                        return Err(error);
                    }
                },
            };
            let buffer = if flush {
                Ok(Buffer {
                    data: Vec::new(),
                    start: 0,
                    len: 0,
                })
            } else {
                match data.as_mut() {
                    Some(WriteData::Owned(buffer)) => buffer
                        .take()
                        .ok_or(LiveIoError::Invalid("write buffer missing")),
                    _ => self.buffer(len),
                }
            };
            let mut buffer = match buffer {
                Ok(buffer) => buffer,
                Err(error) => {
                    self.unstage(&entries);
                    return Err(error);
                }
            };
            self.hooks.fill(data.as_ref(), &mut buffer);
            let token = self.next_token + index as u64;
            let entry = if flush {
                Sqe::DataSync {
                    fd: target.file,
                    fixed_file: target.fixed_file,
                }
            } else if data.is_some() {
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
            entries.push((entry, token));
            if data.is_some() && !flush {
                self.hooks.write_accepted(offset, len);
            }
            // Built in place: no second copy moves every operation.
            self.operations.insert(
                token,
                Operation {
                    request: id,
                    members,
                    buffer,
                    write: data.is_some(),
                    owned,
                    queued: now,
                    submitted: None,
                    retry: (!flush).then_some(Retry {
                        target,
                        offset,
                        len: len as u32,
                        paged: None,
                    }),
                },
            );
        }
        // SAFETY: SQEs reference buffers moved into `operations` above and those
        // allocations remain alive until every terminal CQE. A fixed-file SQE
        // names a slot whose kernel file reference is held for this request's
        // lifetime: a fixed-file update replaces the slot under the ring lock and
        // defers release of the old file until in-flight requests release the old
        // resource node (both register_files_sparse and the pre-5.19 dense
        // register_files fallback use that same fixed-file update path; verified
        // in Linux v5.14 fs/io_uring.c __io_sqe_files_update/io_rsrc_node_switch).
        // A direct-fd SQE names an open descriptor whose lifetime is held
        // outside this ring: the lane path keeps its namespace Arc in
        // `attached` and detaches only after `grant_idle`, while the direct
        // path keeps the FileSlot active reference (and its LiveNamespace)
        // in ActiveCall or QuarantineJob until the terminal CQE. Neither path
        // may drop or retire the slot while this operation is outstanding.
        if !unsafe { self.ring.push(&entries) } {
            self.unstage(&entries);
            return Ok(LiveSubmitOutcome::Full);
        }
        let deadline = self.hooks.deadline(deadline);
        self.requests.insert(
            id,
            Request {
                remaining: operations,
                records: if data.is_some() {
                    Vec::new()
                } else {
                    (0..members).map(|_| None).collect()
                },
                write: data.is_some(),
                flush,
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
        if flush {
            self.stats.barrier_count += 1;
        } else if data.is_some() {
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
