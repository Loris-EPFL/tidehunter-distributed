//! One read call: the byte gate, a ring, the submission and its completion.

use super::*;

/// Block bytes the call holds per owner, as the ring plans them: members of
/// one file whose blocks touch share one buffer, up to `MAX_MERGE_MEMBERS`
/// of them and `max_read` bytes, and each buffer has the plan slack.
fn held_bytes(
    unique: &[(usize, PhysicalValueAddress)],
    wal_file_bytes: u64,
    max_read: u64,
) -> Result<SmallVec<[OwnerBytes; 2]>, LocalDbError> {
    let block = u64::from(LIVE_BLOCK_SIZE);
    // `(owner, generation, partition, file, start, end)` of each member.
    let mut spans = SmallVec::<[(usize, u64, u32, u64, u64, u64); 1]>::with_capacity(unique.len());
    for &(node, position) in unique {
        check_frame_bound(&position)?;
        let offset = position.offset % wal_file_bytes;
        let end = (offset + u64::from(position.len)).next_multiple_of(block);
        let file = position.offset / wal_file_bytes;
        let start = offset - offset % block;
        spans.push((
            node,
            position.segment_generation,
            position.partition,
            file,
            start,
            end,
        ));
    }
    spans.sort_unstable();
    let mut held = SmallVec::<[OwnerBytes; 2]>::new();
    let mut spans = spans.into_iter().peekable();
    while let Some((node, generation, partition, file, start, mut end)) = spans.next() {
        let mut members = 1;
        while let Some(&(.., next_end)) = spans.peek().filter(|next| {
            (next.0, next.1, next.2, next.3) == (node, generation, partition, file)
                && next.4 <= end
                && members < MAX_MERGE_MEMBERS
                && next.5.max(end) - start <= max_read
        }) {
            end = end.max(next_end);
            members += 1;
            spans.next();
        }
        let bytes = usize::try_from(end - start)
            .unwrap_or(usize::MAX)
            .saturating_add(LIVE_BLOCK_SIZE as usize - 1);
        match held.iter_mut().find(|(owner, _)| *owner == node) {
            Some((_, total)) => *total = total.saturating_add(bytes),
            None => held.push((node, bytes)),
        }
    }
    Ok(held)
}

impl DirectReads {
    fn protocol_error(&self, message: &'static str) -> LocalDbError {
        super::super::record_first_failure(
            &self.state.first_failure,
            None,
            None,
            "live_read_protocol",
            &message,
        );
        self.state.poison();
        LocalDbError::new(message)
    }

    fn ring_error(&self, error: &LiveIoError) -> LocalDbError {
        self.state.note_read_error();
        // A syscall/transport error fails only this read; only a ring,
        // protocol or accounting defect stops the authority.
        if let LiveIoError::Io(io_error) = error {
            return LocalDbError::with_kind(
                io_error.kind(),
                format!("live read ring I/O: {io_error}"),
            );
        }
        super::super::record_first_failure(
            &self.state.first_failure,
            None,
            None,
            "live_read_ring",
            error,
        );
        self.state.poison();
        LocalDbError::new(format!("live read ring failed: {error}"))
    }

    /// The time `node` has to answer a read: its I/O timeout within the read
    /// timeout.
    fn owner_bound(&self, node: usize) -> Duration {
        self.io_timeouts
            .get(node)
            .copied()
            .flatten()
            .map_or(self.timeout, |timeout| timeout.min(self.timeout))
    }

    /// The owners of the reads still in flight on `ring`.
    fn late_owners(
        &self,
        ring: &LiveIo,
        files: &[(&Arc<FileSlot>, usize)],
        until: Instant,
    ) -> SmallVec<[usize; 2]> {
        ring.pending_fds()
            .filter_map(|(fd, sent)| {
                let (_, node) = files.iter().find(|(slot, _)| slot.fd() == fd)?;
                had_time(sent, until, self.owner_bound(*node)).then_some(*node)
            })
            .collect()
    }

    /// Whether a failed read lost its controller. A short read is probed once
    /// more after a bounded wait, as the loss can show late.
    fn lost_verdict(
        resolved: &[(Arc<FileSlot>, usize)],
        error: &io::Error,
        deadline: Instant,
    ) -> bool {
        let probe = || {
            resolved
                .iter()
                .any(|(slot, _)| slot.lease().is_some_and(|lease| lease.controller_lost()))
        };
        if retryable_lost_read(error, probe()) {
            return true;
        }
        if error.kind() != io::ErrorKind::UnexpectedEof {
            return false;
        }
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        thread::sleep(crate::distributed::tcp::CONTROLLER_LOSS_REPROBE.min(deadline - now));
        retryable_lost_read(error, probe())
    }

    /// One read call: resolve all distinct positions, submit every SQE in one
    /// private ring and return the member frames in input order.
    pub(in super::super) fn read_members(
        &self,
        members: &[(usize, PhysicalValueAddress)],
        deadline: Instant,
        budget: usize,
    ) -> Result<Frames, LocalDbError> {
        if members.is_empty() {
            return Ok(Frames::new());
        }
        if members.len() > READ_RING_ENTRIES {
            return Err(LocalDbError::new("read request exceeds page bound"));
        }
        let _active = self.active_reads.enter(shard());
        self.slab.hooks.read_entered();
        // Duplicate positions inside one call read once and expand in input
        // order. Cross-caller coalescing is deliberately absent.
        // Inline for one member: a get allocates no list of its own.
        let mut unique =
            SmallVec::<[(usize, PhysicalValueAddress); 1]>::with_capacity(members.len());
        let mut slots_for_member = SmallVec::<[usize; 1]>::with_capacity(members.len());
        if members.len() <= 32 {
            for &(node, position) in members {
                let index = unique
                    .iter()
                    .position(|(known_node, known)| *known_node == node && *known == position)
                    .unwrap_or_else(|| {
                        unique.push((node, position));
                        unique.len() - 1
                    });
                slots_for_member.push(index);
            }
        } else {
            let mut index: HashMap<(usize, PhysicalValueAddress), usize, PositionHashBuilder> =
                HashMap::with_capacity_and_hasher(members.len(), PositionHashBuilder);
            for &(node, position) in members {
                let index = *index.entry((node, position)).or_insert_with(|| {
                    unique.push((node, position));
                    unique.len() - 1
                });
                slots_for_member.push(index);
            }
        }
        if self.wal_file_bytes == 0 {
            return Err(LocalDbError::new("live WAL file size is not set"));
        }
        let max_read = self.slab.max_bytes.max(MAX_MEMBER_BLOCK_BYTES) - LIVE_BLOCK_SIZE as usize;
        let mut held = held_bytes(&unique, self.wal_file_bytes, max_read as u64)?;
        let total = held
            .iter()
            .fold(0usize, |total, &(_, bytes)| total.saturating_add(bytes));
        let owners_touched = held.len();
        let one_owner = (owners_touched == 1).then(|| held[0].0);
        let (free, limit) = byte_limits(budget, self.slab.pool.slots());
        // The ring of the call holds its share; only the rest comes from the
        // gate. A page above the gate splits; one member above it runs there
        // alone, as native reads a value of any size.
        let mut share = free;
        for (_, bytes) in &mut held {
            let own = share.min(*bytes);
            *bytes -= own;
            share -= own;
        }
        held.retain(|&mut (_, bytes)| bytes > 0);
        if total.saturating_sub(free) > limit && unique.len() > 1 {
            return Err(LocalDbError::new(SPLIT));
        }
        // Taken before any ring, and kept across retries.
        let mut hold = if held.is_empty() {
            None
        } else {
            Some(self.state.hold_bytes(held, limit, deadline)?)
        };

        let mut controller_losses = 0u8;
        let mut start_retries = 0u8;
        let mut retire_races = 0u32;
        loop {
            if self.state.failed.load(Ordering::Acquire)
                || self.state.stopped.load(Ordering::SeqCst)
            {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            let warm = self.warm_snapshots(&unique);
            // A warm resolve cannot wait; the deadline of this attempt is
            // checked below, after the ring checkout.
            if warm.is_none() && Instant::now() >= deadline {
                return Err(deadline_error("remote read deadline expired"));
            }
            let mut resolved = SmallVec::<[(SlotRef<'_>, usize); 1]>::with_capacity(unique.len());
            match &warm {
                Some(snapshots) => {
                    for (node, position) in &unique {
                        let held = snapshots.iter().find(|(known, _)| known == node).and_then(
                            |(_, snapshot)| snapshot.lookup(self.wal_file_bytes, position),
                        );
                        // A slot started to retire since the check above.
                        let Some(slot) = held else { break };
                        resolved.push((SlotRef::Snapshot(slot), *node));
                    }
                }
                None => resolved.extend(
                    self.resolve_all(&unique, deadline)?
                        .into_iter()
                        .zip(&unique)
                        .map(|(slot, (node, _))| (SlotRef::Resolved(slot), *node)),
                ),
            }
            if resolved.len() != unique.len() {
                continue;
            }
            // One active reference per distinct file slot, not per member.
            let mut distinct: SmallVec<[(&Arc<FileSlot>, usize); 4]> = SmallVec::new();
            for (slot, node) in &resolved {
                if !distinct.iter().any(|(known, _)| Arc::ptr_eq(known, slot)) {
                    distinct.push((slot, *node));
                }
            }

            let hint = RING_HINT.with(Cell::get);
            let ring_slot = match self.slab.pool.checkout(hint, one_owner, deadline, || {
                self.state.failed.load(Ordering::Acquire)
                    || self.state.stopped.load(Ordering::SeqCst)
            }) {
                Claim::Ring(slot) => slot,
                // No shared ring: each owner's part may use its reserve.
                Claim::Split => return Err(LocalDbError::new(SPLIT)),
                Claim::Stopped => {
                    return Err(LocalDbError::new("read authority is poisoned or closed"));
                }
                Claim::TimedOut => {
                    return Err(deadline_error("remote read deadline expired"));
                }
            };
            RING_HINT.with(|cell| {
                cell.set(ring_slot);
            });
            let ring = match self.slab.take_ring(ring_slot) {
                Ok(taken) => taken,
                Err(error) => {
                    self.slab.pool.release(ring_slot);
                    return Err(error);
                }
            };
            let mut io_timeout: Option<Duration> = None;
            for (_, node) in &distinct {
                if let Some(timeout) = self.io_timeouts.get(*node).copied().flatten() {
                    io_timeout = Some(io_timeout.map_or(timeout, |current| current.min(timeout)));
                }
            }
            // The one clock of this attempt until its first completion.
            let mut now = Instant::now();
            let io_deadline = match io_timeout {
                Some(timeout) => deadline.min(now + timeout),
                None => deadline,
            };
            let mut call = ActiveCall::new(self, ring_slot, ring, &mut hold);
            // An expired call is no owner's lateness: nothing was asked.
            if now >= deadline {
                return Err(deadline_error("remote read deadline expired"));
            }
            self.slab.hooks.before_submit(&mut call);

            let mut ranges = SmallVec::<[(RawFd, u64, u64, usize); 8]>::new();
            for (index, (_, position)) in unique.iter().enumerate() {
                let slot = &resolved[index].0;
                let offset = position.offset % self.wal_file_bytes;
                let end = offset.checked_add(u64::from(position.len)).ok_or_else(|| {
                    LocalDbError::with_kind(io::ErrorKind::InvalidData, "member range overflow")
                })?;
                if end > slot.bytes() {
                    return Err(LocalDbError::with_kind(
                        io::ErrorKind::InvalidData,
                        "member range exceeds live namespace",
                    ));
                }
                let len = usize::try_from(position.len).map_err(|_| {
                    LocalDbError::with_kind(io::ErrorKind::InvalidData, "member length overflow")
                })?;
                ranges.push((slot.fd(), slot.bytes(), offset, len));
            }
            let plan = match call.ring().plan_read_request_direct(&ranges) {
                Ok(plan) => plan,
                Err(LiveIoError::Invalid(message)) => {
                    return Err(LocalDbError::with_kind(
                        io::ErrorKind::InvalidData,
                        format!("live read plan: {message}"),
                    ));
                }
                Err(other) => {
                    return Err(LocalDbError::new(format!("live read plan: {other}")));
                }
            };
            call.blocks.admit(&self.slab.hooks, &plan);
            match call.acquire_files(&distinct) {
                Ok(true) => {}
                Ok(false) => {
                    retire_races += 1;
                    if retire_races > MAX_RETIRE_RACES {
                        return Err(LocalDbError::new("live read retirement did not settle"));
                    }
                    // Return the ring before re-resolving.
                    drop(call);
                    continue;
                }
                Err(error) => return Err(error),
            }

            if self.state.failed.load(Ordering::Acquire)
                || self.state.stopped.load(Ordering::SeqCst)
            {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            match call
                .ring_mut()
                .submit_planned_direct(REQUEST_ID, plan, io_deadline, now)
            {
                Ok(LiveSubmitOutcome::Submitted) => {
                    self.state
                        .live_read_submissions
                        .fetch_add(owners_touched as u64, Ordering::Relaxed);
                }
                Ok(LiveSubmitOutcome::Full) | Err(LiveIoError::Full) => {
                    drop(call);
                    start_retries += 1;
                    if start_retries > MAX_START_RETRIES {
                        return Err(LocalDbError::new("live read ring has no free credit"));
                    }
                    continue;
                }
                Err(LiveIoError::Timeout) => {
                    drop(call);
                    self.state.note_read_timeout();
                    return Err(deadline_error("remote read deadline expired"));
                }
                Err(other) => {
                    let outstanding = call.ring().outstanding();
                    let error = self.ring_error(&other);
                    if outstanding > 0 {
                        call.quarantine();
                    } else {
                        let _ = call.finish();
                    }
                    return Err(error);
                }
            }

            self.slab.hooks.submitted(&mut call, &mut now)?;

            let mut completion = None;
            let mut progress_error = None;
            loop {
                if now >= io_deadline {
                    if let Err(error) = call
                        .ring_mut()
                        .progress_with(|done| completion = Some(done))
                    {
                        progress_error = Some(error);
                        break;
                    }
                    if completion.is_some() {
                        break;
                    }
                    // A failed enter is this ring's failure, not a late owner.
                    if let Some(error) = call.ring().submit_failure() {
                        return Err(call.fail_after_enter(&error));
                    }
                    // Entries the kernel never took asked nothing of an owner.
                    // With none in flight the ring drops here: no blame, and
                    // the reaper has nothing to wait for.
                    if call.ring_mut().abandon_unsubmitted() {
                        self.state.note_read_error();
                        let _ = call.finish();
                        return Err(deadline_error("remote read I/O deadline expired"));
                    }
                    self.state.note_read_timeout();
                    let late = self.late_owners(call.ring(), &distinct, io_deadline);
                    call.quarantine();
                    return Err(
                        deadline_error("remote read I/O deadline expired").with_late_owners(late)
                    );
                }
                // `progress` flushes queued entries and keeps a failure of
                // that enter on the ring.
                if let Some(error) = call.ring().submit_failure() {
                    return Err(call.fail_after_enter(&error));
                }
                let pending = call.ring().outstanding();
                if pending == 0 {
                    if let Err(error) = call
                        .ring_mut()
                        .progress_with(|done| completion = Some(done))
                    {
                        progress_error = Some(error);
                        break;
                    }
                    if completion.is_some() {
                        break;
                    }
                    let error = self.protocol_error("live read completed without a result");
                    let _ = call.finish();
                    return Err(error);
                }
                let remaining = io_deadline.saturating_duration_since(now);
                let waited = call.ring_mut().submit_and_wait_reads(pending, remaining);
                if let Err(other) = waited {
                    if let Some(error) = call.ring().submit_failure() {
                        return Err(call.fail_after_enter(&error));
                    }
                    let outstanding = call.ring().outstanding();
                    let local = self.ring_error(&other);
                    if outstanding > 0 {
                        call.quarantine();
                    } else {
                        let _ = call.finish();
                    }
                    return Err(local);
                }
                if let Err(error) = call
                    .ring_mut()
                    .progress_after_enter(|done| completion = Some(done))
                {
                    progress_error = Some(error);
                    break;
                }
                if completion.is_some() {
                    break;
                }
                now = Instant::now();
            }
            if let Some(error) = progress_error {
                if let Some(failure) = call.ring().submit_failure() {
                    return Err(call.fail_after_enter(&failure));
                }
                let outstanding = call.ring().outstanding();
                let local = self.ring_error(&error);
                if outstanding > 0 {
                    call.quarantine();
                } else {
                    let _ = call.finish();
                }
                return Err(local);
            }
            let Some(completion) = completion else {
                let error = self.protocol_error("live read produced no completion");
                let _ = call.finish();
                return Err(error);
            };
            if completion.id != REQUEST_ID {
                let error = self.protocol_error("unexpected live read completion id");
                let _ = call.finish();
                return Err(error);
            }
            let failed_fd = completion.failed_fd;
            match completion.result {
                Ok(LiveIoResult::Reads(records)) => {
                    if records.len() != unique.len() {
                        let error = self.protocol_error("live read count mismatch");
                        let _ = call.finish();
                        return Err(error);
                    }
                    let mut output = Frames::with_capacity(members.len());
                    for &index in &slots_for_member {
                        output.push(records[index].clone());
                    }
                    let release = call.finish();
                    // Poison or fence wins the handoff race: withhold the
                    // result even though the I/O completed.
                    if self.state.failed.load(Ordering::Acquire)
                        || self.state.stopped.load(Ordering::SeqCst)
                    {
                        return Err(LocalDbError::new("read authority is poisoned or closed"));
                    }
                    release?;
                    return Ok(output);
                }
                Ok(LiveIoResult::Written | LiveIoResult::Flushed) => {
                    let error = self.protocol_error("unexpected live write completion");
                    let _ = call.finish();
                    return Err(error);
                }
                Err(LiveIoError::Timeout) => {
                    let release = call.finish();
                    self.state.note_read_timeout();
                    release?;
                    return Err(deadline_error("remote read I/O deadline expired"));
                }
                Err(LiveIoError::Io(error)) => {
                    let mut affected: SmallVec<[(Arc<FileSlot>, usize); 1]> = match failed_fd {
                        Some(fd) => distinct
                            .iter()
                            .filter(|(slot, _)| slot.fd() == fd)
                            .map(|&(slot, node)| (Arc::clone(slot), node))
                            .collect(),
                        None => SmallVec::new(),
                    };
                    if affected.is_empty() {
                        affected.extend(
                            distinct
                                .iter()
                                .map(|&(slot, node)| (Arc::clone(slot), node)),
                        );
                    }
                    let lost = Self::lost_verdict(&affected, &error, io_deadline);
                    let release = call.finish();
                    // The retirement below waits for a control actor.
                    drop(distinct);
                    drop(resolved);
                    drop(warm);
                    release?;
                    if lost {
                        if controller_losses >= MAX_CONTROLLER_LOSSES {
                            return Err(LocalDbError::with_kind(
                                io::ErrorKind::ConnectionAborted,
                                "live read lost its controller again within one request",
                            ));
                        }
                        self.retire_files(&affected, true, deadline)?;
                        controller_losses += 1;
                        continue;
                    }
                    // As in single-node, a device error or short read on a
                    // live controller fails only this read. The failed file is
                    // retired so that the next read opens it again; a failed
                    // retirement does not replace the device error.
                    self.state.note_read_error();
                    let _ = self.retire_files(&affected, false, deadline);
                    return Err(LocalDbError::with_kind(error.kind(), error.to_string()));
                }
                Err(other) => {
                    let error = self.ring_error(&other);
                    let _ = call.finish();
                    return Err(error);
                }
            }
        }
    }
}
