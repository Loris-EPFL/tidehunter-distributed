//! One read call: the byte gate, a ring, the submission and its completion.

use super::*;

/// The distinct positions of one call: the members themselves unless one
/// repeats.
type Unique<'m> = Cow<'m, [(usize, PhysicalValueAddress)]>;
/// The file slot and owner of every distinct position, inline for a small
/// batch.
type Slots<'s> = SmallVec<[(SlotRef<'s>, usize); 8]>;
/// The distinct file slots of one call, each with its owner.
type Distinct<'s> = SmallVec<[(&'s Arc<FileSlot>, usize); 4]>;

/// What one call keeps across its attempts.
struct Attempts {
    /// Taken before any ring.
    hold: Option<GateHold>,
    owners_touched: usize,
    /// Set when all members are of one owner: its ring reserve may be used.
    one_owner: Option<usize>,
    controller_losses: u8,
    start_retries: u8,
    retire_races: u32,
}

/// Whether two members name the same position of the same owner.
fn has_repeats(members: &[(usize, PhysicalValueAddress)]) -> bool {
    // Comparing each pair allocates nothing and is the cheaper way up to here.
    if members.len() <= 32 {
        return members
            .iter()
            .enumerate()
            .any(|(index, member)| members[..index].contains(member));
    }
    let mut seen = HashSet::with_capacity_and_hasher(members.len(), PositionHashBuilder);
    !members.iter().all(|member| seen.insert(member))
}

/// The distinct positions of `members` and, when one repeats, the index of
/// each member's position among them. Cross-caller coalescing is deliberately
/// absent.
fn distinct_positions(
    members: &[(usize, PhysicalValueAddress)],
) -> (Unique<'_>, Option<Vec<usize>>) {
    if !has_repeats(members) {
        return (Cow::Borrowed(members), None);
    }
    let mut unique = Vec::with_capacity(members.len());
    let mut index = HashMap::with_capacity_and_hasher(members.len(), PositionHashBuilder);
    let of_member = members
        .iter()
        .map(|&member| {
            *index.entry(member).or_insert_with(|| {
                unique.push(member);
                unique.len() - 1
            })
        })
        .collect();
    (Cow::Owned(unique), Some(of_member))
}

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
    let mut spans = SmallVec::<[(usize, u64, u32, u64, u64, u64); 8]>::with_capacity(unique.len());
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

/// The descriptors a failed completion may have used: the file it names, else
/// every file of the call.
fn affected_files(
    distinct: &Distinct<'_>,
    failed_fd: Option<RawFd>,
) -> SmallVec<[(Arc<FileSlot>, usize); 1]> {
    let owned = |&(slot, node): &(&Arc<FileSlot>, usize)| (Arc::clone(slot), node);
    let mut affected: SmallVec<[(Arc<FileSlot>, usize); 1]> = match failed_fd {
        Some(fd) => distinct
            .iter()
            .filter(|(slot, _)| slot.fd() == fd)
            .map(owned)
            .collect(),
        None => SmallVec::new(),
    };
    if affected.is_empty() {
        affected.extend(distinct.iter().map(owned));
    }
    affected
}

impl DirectReads {
    /// Fails when the authority is poisoned or the service stopped.
    pub(super) fn check_open(&self) -> Result<(), LocalDbError> {
        if self.state.failed.load(Ordering::Acquire) || self.state.stopped.load(Ordering::SeqCst) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        Ok(())
    }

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

    /// End a call whose ring returned `error`. `finish` hands a ring with
    /// operations in flight to the reaper.
    fn end_failed(&self, call: ActiveCall<'_, '_>, error: &LiveIoError) -> LocalDbError {
        let error = self.ring_error(error);
        let _ = call.finish();
        error
    }

    /// As `end_failed`, for a failure found while reaping: an enter that failed
    /// on the ring is the call's failure.
    fn end_failed_reap(&self, call: ActiveCall<'_, '_>, error: &LiveIoError) -> LocalDbError {
        if let Some(failure) = call.ring().submit_failure() {
            return call.fail_after_enter(&failure);
        }
        self.end_failed(call, error)
    }

    fn end_protocol(&self, call: ActiveCall<'_, '_>, message: &'static str) -> LocalDbError {
        let error = self.protocol_error(message);
        let _ = call.finish();
        error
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

    /// The deadline of the I/O of an attempt that starts at `now`: the earliest
    /// I/O timeout of its owners, within the call's deadline.
    fn io_deadline(&self, distinct: &Distinct<'_>, now: Instant, deadline: Instant) -> Instant {
        distinct
            .iter()
            .filter_map(|(_, node)| self.io_timeouts.get(*node).copied().flatten())
            .min()
            .map_or(deadline, |timeout| deadline.min(now + timeout))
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
        // Duplicate positions read once and expand in input order.
        let (unique, of_member) = distinct_positions(members);
        let mut attempts = self.admit(&unique, budget, deadline)?;
        let records = loop {
            if let Some(records) = self.attempt(&unique, &mut attempts, deadline)? {
                break records;
            }
        };
        Ok(match of_member {
            // Without repeats the records are the members, in order.
            None => Frames::from_vec(records),
            Some(of_member) => of_member
                .into_iter()
                .map(|index| records[index].clone())
                .collect(),
        })
    }

    /// Take from the byte gate what the call's ring does not hold. The ring
    /// holds its share; a page above the gate splits; one member above it runs
    /// there alone, as native reads a value of any size.
    fn admit(
        &self,
        unique: &[(usize, PhysicalValueAddress)],
        budget: usize,
        deadline: Instant,
    ) -> Result<Attempts, LocalDbError> {
        if self.wal_file_bytes == 0 {
            return Err(LocalDbError::new("live WAL file size is not set"));
        }
        let max_read = self.slab.max_bytes.max(MAX_MEMBER_BLOCK_BYTES) - LIVE_BLOCK_SIZE as usize;
        let mut held = held_bytes(unique, self.wal_file_bytes, max_read as u64)?;
        let total = held
            .iter()
            .fold(0usize, |total, &(_, bytes)| total.saturating_add(bytes));
        let owners_touched = held.len();
        let one_owner = (owners_touched == 1).then(|| held[0].0);
        let (free, limit) = byte_limits(budget, self.slab.pool.slots());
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
        let hold = if held.is_empty() {
            None
        } else {
            Some(self.state.hold_bytes(held, limit, deadline)?)
        };
        Ok(Attempts {
            hold,
            owners_touched,
            one_owner,
            controller_losses: 0,
            start_retries: 0,
            retire_races: 0,
        })
    }

    /// One submission of the call and its completion: the records in the order
    /// of `unique`, or `None` to try again.
    fn attempt(
        &self,
        unique: &[(usize, PhysicalValueAddress)],
        attempts: &mut Attempts,
        deadline: Instant,
    ) -> Result<Option<Vec<Bytes>>, LocalDbError> {
        self.check_open()?;
        let warm = self.warm_snapshots(unique);
        // A warm resolve cannot wait; the deadline of this attempt is checked
        // below, after the ring checkout.
        if warm.is_none() && Instant::now() >= deadline {
            return Err(deadline_error("remote read deadline expired"));
        }
        let resolved = self.member_slots(unique, warm.as_ref(), deadline)?;
        if resolved.len() != unique.len() {
            return Ok(None);
        }
        // One active reference per distinct file slot, not per member.
        let mut distinct = Distinct::new();
        for (slot, node) in &resolved {
            if !distinct.iter().any(|(known, _)| Arc::ptr_eq(known, slot)) {
                distinct.push((slot, *node));
            }
        }

        let (ring_slot, ring) = self.claim_ring(attempts.one_owner, deadline)?;
        // The one clock of this attempt until its first completion.
        let mut now = Instant::now();
        let io_deadline = self.io_deadline(&distinct, now, deadline);
        let mut call = ActiveCall::new(self, ring_slot, ring, &mut attempts.hold);
        // An expired call is no owner's lateness: nothing was asked.
        if now >= deadline {
            return Err(deadline_error("remote read deadline expired"));
        }
        self.slab.hooks.before_submit(&mut call);
        let plan = self.plan(call.ring(), unique, &resolved)?;
        call.blocks.admit(&self.slab.hooks, &plan);
        if !call.acquire_files(&distinct)? {
            attempts.retire_races += 1;
            if attempts.retire_races > MAX_RETIRE_RACES {
                return Err(LocalDbError::new("live read retirement did not settle"));
            }
            return Ok(None);
        }
        self.check_open()?;
        match call
            .ring_mut()
            .submit_planned_direct(REQUEST_ID, plan, io_deadline, now)
        {
            Ok(LiveSubmitOutcome::Submitted) => {
                self.state
                    .live_read_submissions
                    .fetch_add(attempts.owners_touched as u64, Ordering::Relaxed);
            }
            Ok(LiveSubmitOutcome::Full) | Err(LiveIoError::Full) => {
                attempts.start_retries += 1;
                if attempts.start_retries > MAX_START_RETRIES {
                    return Err(LocalDbError::new("live read ring has no free credit"));
                }
                return Ok(None);
            }
            Err(LiveIoError::Timeout) => {
                drop(call);
                self.state.note_read_timeout();
                return Err(deadline_error("remote read deadline expired"));
            }
            Err(other) => return Err(self.end_failed(call, &other)),
        }

        self.slab.hooks.submitted(&mut call, &mut now)?;
        let (call, completion) = self.await_completion(call, &distinct, io_deadline, now)?;
        if completion.id != REQUEST_ID {
            return Err(self.end_protocol(call, "unexpected live read completion id"));
        }
        match completion.result {
            Ok(LiveIoResult::Reads(records)) => {
                if records.len() != unique.len() {
                    return Err(self.end_protocol(call, "live read count mismatch"));
                }
                let release = call.finish();
                // Poison or fence wins the handoff race: withhold the result
                // even though the I/O completed.
                self.check_open()?;
                release?;
                Ok(Some(records))
            }
            Ok(LiveIoResult::Written | LiveIoResult::Flushed) => {
                Err(self.end_protocol(call, "unexpected live write completion"))
            }
            Err(LiveIoError::Timeout) => {
                let release = call.finish();
                self.state.note_read_timeout();
                release?;
                Err(deadline_error("remote read I/O deadline expired"))
            }
            Err(LiveIoError::Io(error)) => {
                let affected = affected_files(&distinct, completion.failed_fd);
                let lost = Self::lost_verdict(&affected, &error, io_deadline);
                let release = call.finish();
                // The retirement below waits for a control actor.
                drop(distinct);
                drop(resolved);
                drop(warm);
                release?;
                if lost {
                    if attempts.controller_losses >= MAX_CONTROLLER_LOSSES {
                        return Err(LocalDbError::with_kind(
                            io::ErrorKind::ConnectionAborted,
                            "live read lost its controller again within one request",
                        ));
                    }
                    self.retire_files(&affected, true, deadline)?;
                    attempts.controller_losses += 1;
                    return Ok(None);
                }
                // As in single-node, a device error or short read on a live
                // controller fails only this read. The failed file is retired
                // so that the next read opens it again; a failed retirement
                // does not replace the device error.
                self.state.note_read_error();
                let _ = self.retire_files(&affected, false, deadline);
                Err(LocalDbError::with_kind(error.kind(), error.to_string()))
            }
            Err(other) => Err(self.end_failed(call, &other)),
        }
    }

    /// The file slot of every distinct position: borrowed from `snapshots`,
    /// else from the control actors. Shorter than `unique` when a slot of a
    /// snapshot started to retire.
    fn member_slots<'s>(
        &self,
        unique: &[(usize, PhysicalValueAddress)],
        snapshots: Option<&'s Snapshots>,
        deadline: Instant,
    ) -> Result<Slots<'s>, LocalDbError> {
        let mut resolved = Slots::with_capacity(unique.len());
        match snapshots {
            Some(snapshots) => {
                for (node, position) in unique {
                    let held = snapshots
                        .iter()
                        .find(|(known, _)| known == node)
                        .and_then(|(_, snapshot)| snapshot.lookup(self.wal_file_bytes, position));
                    // A slot started to retire since the check of the snapshot.
                    let Some(slot) = held else { break };
                    resolved.push((SlotRef::Snapshot(slot), *node));
                }
            }
            None => resolved.extend(
                self.resolve_all(unique, deadline)?
                    .into_iter()
                    .zip(unique)
                    .map(|(slot, (node, _))| (SlotRef::Resolved(slot), *node)),
            ),
        }
        Ok(resolved)
    }

    /// A ring of the pool, checked out until the call returns it.
    fn claim_ring(
        &self,
        one_owner: Option<usize>,
        deadline: Instant,
    ) -> Result<(usize, Box<ReadRing>), LocalDbError> {
        let hint = RING_HINT.with(Cell::get);
        let ring_slot = match self
            .slab
            .pool
            .checkout(hint, one_owner, deadline, || self.check_open().is_err())
        {
            Claim::Ring(slot) => slot,
            // No shared ring: each owner's part may use its reserve.
            Claim::Split => return Err(LocalDbError::new(SPLIT)),
            Claim::Stopped => {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            Claim::TimedOut => return Err(deadline_error("remote read deadline expired")),
        };
        RING_HINT.with(|cell| cell.set(ring_slot));
        match self.slab.take_ring(ring_slot) {
            Ok(ring) => Ok((ring_slot, ring)),
            Err(error) => {
                self.slab.pool.release(ring_slot);
                Err(error)
            }
        }
    }

    /// The ring plan of the member ranges, in the order of `unique`.
    fn plan(
        &self,
        ring: &LiveIo,
        unique: &[(usize, PhysicalValueAddress)],
        resolved: &Slots<'_>,
    ) -> Result<ReadPlan, LocalDbError> {
        let mut ranges = SmallVec::<[(RawFd, u64, u64, usize); 8]>::new();
        for ((_, position), (slot, _)) in unique.iter().zip(resolved) {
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
        ring.plan_read_request_direct(&ranges)
            .map_err(|error| match error {
                LiveIoError::Invalid(message) => LocalDbError::with_kind(
                    io::ErrorKind::InvalidData,
                    format!("live read plan: {message}"),
                ),
                other => LocalDbError::new(format!("live read plan: {other}")),
            })
    }

    /// Wait until `io_deadline` for the completion of a submitted call. On an
    /// error the call has ended: its ring is returned, dropped or with the
    /// reaper.
    fn await_completion<'a, 'f>(
        &self,
        mut call: ActiveCall<'a, 'f>,
        distinct: &Distinct<'_>,
        io_deadline: Instant,
        mut now: Instant,
    ) -> Result<(ActiveCall<'a, 'f>, LiveCompletion), LocalDbError> {
        let mut completion = None;
        loop {
            if now >= io_deadline {
                if let Err(error) = call
                    .ring_mut()
                    .progress_with(|done| completion = Some(done))
                {
                    return Err(self.end_failed_reap(call, &error));
                }
                if completion.is_some() {
                    break;
                }
                // A failed enter is this ring's failure, not a late owner.
                if let Some(error) = call.ring().submit_failure() {
                    return Err(call.fail_after_enter(&error));
                }
                // Entries the kernel never took asked nothing of an owner. With
                // none in flight the ring drops here: no blame, and the reaper
                // has nothing to wait for.
                if call.ring_mut().abandon_unsubmitted() {
                    self.state.note_read_error();
                    let _ = call.finish();
                    return Err(deadline_error("remote read I/O deadline expired"));
                }
                self.state.note_read_timeout();
                let late = self.late_owners(call.ring(), distinct, io_deadline);
                call.quarantine();
                return Err(
                    deadline_error("remote read I/O deadline expired").with_late_owners(late)
                );
            }
            // `progress` flushes queued entries and keeps a failure of that
            // enter on the ring.
            if let Some(error) = call.ring().submit_failure() {
                return Err(call.fail_after_enter(&error));
            }
            let pending = call.ring().outstanding();
            if pending == 0 {
                if let Err(error) = call
                    .ring_mut()
                    .progress_with(|done| completion = Some(done))
                {
                    return Err(self.end_failed_reap(call, &error));
                }
                if completion.is_some() {
                    break;
                }
                return Err(self.end_protocol(call, "live read completed without a result"));
            }
            let remaining = io_deadline.saturating_duration_since(now);
            if let Err(error) = call.ring_mut().submit_and_wait_reads(pending, remaining) {
                return Err(self.end_failed_reap(call, &error));
            }
            if let Err(error) = call
                .ring_mut()
                .progress_after_enter(|done| completion = Some(done))
            {
                return Err(self.end_failed_reap(call, &error));
            }
            if completion.is_some() {
                break;
            }
            now = Instant::now();
        }
        match completion {
            Some(completion) => Ok((call, completion)),
            None => Err(self.end_protocol(call, "live read produced no completion")),
        }
    }
}
