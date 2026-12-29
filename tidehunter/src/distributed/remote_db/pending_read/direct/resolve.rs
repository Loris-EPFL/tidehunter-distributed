//! Finding the file slot of every member of a call: from the snapshots, or by
//! asking the owner's control actor.

use super::*;

impl DirectReads {
    /// The grant snapshots that hold the slot of every member, so that the call
    /// borrows the slots instead of counting a reference on each. `None` sends
    /// the call to the resolve path, which holds no snapshot while it waits for
    /// a control actor.
    pub(super) fn warm_snapshots(
        &self,
        members: &[(usize, PhysicalValueAddress)],
    ) -> Option<Snapshots> {
        if self.state.serving_generation.load(Ordering::Acquire) != self.epoch {
            return None;
        }
        // The hook of `ask`, which consumes it, also covers this path.
        if self.slab.hooks.resolve_cold() {
            return None;
        }
        let mut snapshots = Snapshots::new();
        for (node, position) in members {
            let index = match snapshots.iter().position(|(known, _)| known == node) {
                Some(index) => index,
                None => {
                    // The snapshot checks of a resolve, once per owner.
                    let owner = self.owners.get(*node)?;
                    let snapshot = owner.snapshot.load();
                    if snapshot.authority != self.epoch
                        || snapshot.session != owner.session.load(Ordering::Acquire)
                        || snapshot.lost_pins != owner.pins.lost_sessions()
                    {
                        return None;
                    }
                    snapshots.push((*node, snapshot));
                    snapshots.len() - 1
                }
            };
            snapshots[index].1.lookup(self.wal_file_bytes, position)?;
        }
        Some(snapshots)
    }

    /// The attached file slot of a position from the owner's snapshot, or the
    /// question to its control actor. Does not wait for the answer. With
    /// `wait`, a full mailbox is waited on until `deadline`.
    fn ask(
        &self,
        node: usize,
        position: PhysicalValueAddress,
        deadline: Instant,
        wait: bool,
    ) -> Result<Asked, LocalDbError> {
        let owner = self
            .owners
            .get(node)
            .ok_or_else(|| LocalDbError::new("read owner index out of range"))?;
        if Instant::now() >= deadline {
            return Err(deadline_error("remote read deadline expired"));
        }
        if self.state.failed.load(Ordering::Acquire) || self.state.stopped.load(Ordering::SeqCst) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        if self.state.serving_generation.load(Ordering::Acquire) != self.epoch {
            return Err(LocalDbError::new("read authority changed"));
        }
        if !self.slab.hooks.take_resolve_cold() {
            let snapshot = owner.snapshot.load();
            if snapshot.authority == self.epoch
                && snapshot.session == owner.session.load(Ordering::Acquire)
                && snapshot.lost_pins == owner.pins.lost_sessions()
                && let Some(slot) = snapshot.lookup(self.wal_file_bytes, &position)
            {
                return Ok(Asked::Attached(Arc::clone(slot)));
            }
        }
        let (reply, responses) = mpsc::sync_channel(1);
        let command = ControlCommand::Resolve {
            position,
            deadline,
            reply,
        };
        let send_by = if wait { deadline } else { Instant::now() };
        match owner.send(command, send_by) {
            Ok(()) => {
                self.slab.hooks.resolve_sent();
                Ok(Asked::Reply(responses))
            }
            Err(ControlSendError::TimedOut) if !wait => Ok(Asked::Full),
            Err(ControlSendError::TimedOut) => Err(deadline_error("remote read deadline expired")),
            Err(ControlSendError::Closed) => Err(LocalDbError::new("read control actor stopped")),
        }
    }

    /// Wait for the slot that `asked` leads to, asking again while the slot
    /// retires, a pin waits or a lost connection is replaced. A temporary pin
    /// or capacity wait returns after one owner wake slice and retries within
    /// the deadline.
    fn answer(
        &self,
        node: usize,
        position: PhysicalValueAddress,
        deadline: Instant,
        mut asked: Asked,
    ) -> Result<Arc<FileSlot>, LocalDbError> {
        // A read that began before a pin session loss may finish: retirement
        // revokes the namespace (enable=0 drains target I/O and leaves a
        // durable tombstone) before the root commit and unlink, and the read
        // uses the descriptor its FileSlot opened. Each namespace gets a
        // distinct UUID, so a reused ID is a new device and the old
        // descriptor stays dead.
        let mut reconnect_retries = 0u8;
        loop {
            let responses = match asked {
                Asked::Attached(slot) => return Ok(slot),
                Asked::Reply(responses) => responses,
                Asked::Full => {
                    asked = self.ask(node, position, deadline, true)?;
                    continue;
                }
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(deadline_error("remote read deadline expired"));
            }
            match responses.recv_timeout(remaining) {
                Ok(Ok(Resolved::Slot(slot))) => {
                    if !slot.is_retiring() && !slot.controller_lost() {
                        return Ok(slot);
                    }
                }
                Ok(Ok(Resolved::Full { seen })) => {
                    // `ask` checked the index.
                    if self.slab.hooks.take_wake_before_blocked_wait() {
                        self.owners[node].wait.notify_all();
                    }
                    self.wait_owner_wake(&self.owners[node], seen, deadline)?;
                }
                Ok(Err(error)) => {
                    if !(error.kind() == io::ErrorKind::ConnectionAborted
                        && reconnect_retries < MAX_CONTROLLER_LOSSES
                        && Instant::now() < deadline)
                    {
                        let local = transport_error(error);
                        self.state.note_read_error();
                        // The owner, the controller pool or the session
                        // refused: only this read fails, and the next one asks
                        // again. A superseded epoch is not a read error: another
                        // coordinator fenced this one, which must stop serving,
                        // caches included.
                        if local.message() == crate::distributed::tcp::STALE_AUTHORITY {
                            super::super::record_first_failure(
                                &self.state.first_failure,
                                None,
                                None,
                                "read_control",
                                &local,
                            );
                            self.state.poison();
                        }
                        return Err(local);
                    }
                    reconnect_retries += 1;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(deadline_error("remote read deadline expired"));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(LocalDbError::new("read control actor stopped"));
                }
            }
            asked = self.ask(node, position, deadline, true)?;
        }
    }

    /// The file slot of every one of `members`. Members of one file share one
    /// question. Every owner is asked before any answer is waited for, so that
    /// the call takes as long as its slowest owner. A deadline names every
    /// owner that had time and did not answer.
    pub(super) fn resolve_all(
        &self,
        members: &[(usize, PhysicalValueAddress)],
        deadline: Instant,
    ) -> Result<SmallVec<[Arc<FileSlot>; 1]>, LocalDbError> {
        let file = |&(node, position): &(usize, PhysicalValueAddress)| {
            (
                node,
                position.segment_generation,
                position.partition,
                position.offset / self.wal_file_bytes,
            )
        };
        let mut files = SmallVec::<[(usize, PhysicalValueAddress); 1]>::new();
        let of_member: SmallVec<[usize; 1]> = members
            .iter()
            .map(|member| {
                files
                    .iter()
                    .position(|known| file(known) == file(member))
                    .unwrap_or_else(|| {
                        files.push(*member);
                        files.len() - 1
                    })
            })
            .collect();
        let sent = Instant::now();
        let mut asked = SmallVec::<[Asked; 1]>::with_capacity(files.len());
        for (node, position) in &files {
            // A full mailbox must not hold back the other owners.
            asked.push(self.ask(*node, *position, deadline, false)?);
        }
        let mut slots = SmallVec::<[Arc<FileSlot>; 1]>::with_capacity(files.len());
        let mut asked = asked.into_iter();
        for (node, position) in &files {
            let Some(question) = asked.next() else { break };
            match self.answer(*node, *position, deadline, question) {
                Ok(slot) => slots.push(slot),
                Err(error)
                    if error.kind() == io::ErrorKind::TimedOut
                        && had_time(sent, deadline, self.timeout) =>
                {
                    let mut late = SmallVec::<[usize; 4]>::new();
                    late.push(*node);
                    for ((other, _), question) in files[slots.len() + 1..].iter().zip(asked) {
                        let silent = match question {
                            Asked::Reply(responses) => {
                                matches!(responses.try_recv(), Err(mpsc::TryRecvError::Empty))
                            }
                            // Never asked: late if it still takes no question.
                            Asked::Full => self.owners[*other].mailbox.is_full(),
                            Asked::Attached(_) => false,
                        };
                        if silent && !late.contains(other) {
                            late.push(*other);
                        }
                    }
                    return Err(error.with_late_owners(late));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(of_member.iter().map(|&at| Arc::clone(&slots[at])).collect())
    }

    /// Wait for owner control progress, a pin release or a cold snapshot
    /// publication, bounded by the call deadline and one recheck slice for
    /// the pin-full path where a reader's plain release does not notify the
    /// control actor.
    fn wait_owner_wake(
        &self,
        owner: &OwnerControl,
        seen: u64,
        deadline: Instant,
    ) -> Result<(), LocalDbError> {
        let now = Instant::now();
        if now >= deadline {
            return Err(deadline_error("remote read deadline expired"));
        }
        let until = deadline.min(now + OWNER_WAKE_SLICE);
        let slept = owner.wait.wait_changed(seen, until);
        self.slab.hooks.blocked_wait(slept);
        Ok(())
    }

    /// Tell every owner of the files of a failed read to retire them; with
    /// `lost`, only the files on a lost controller. The actor processes owner
    /// state under its own client lock.
    pub(super) fn retire_files(
        &self,
        resolved: &[(Arc<FileSlot>, usize)],
        lost: bool,
        deadline: Instant,
    ) -> Result<(), LocalDbError> {
        if resolved.is_empty() {
            return Ok(());
        }
        let mut owners_done: SmallVec<[usize; 2]> = SmallVec::new();
        for (slot, node) in resolved {
            if lost && !slot.lease().is_some_and(|lease| lease.controller_lost()) {
                continue;
            }
            if owners_done.contains(node) {
                continue;
            }
            owners_done.push(*node);
            let files: Vec<Arc<FileSlot>> = resolved
                .iter()
                .filter(|(other, other_node)| {
                    *other_node == *node
                        && (!lost || other.lease().is_some_and(|lease| lease.controller_lost()))
                })
                .map(|(other, _)| Arc::clone(other))
                .collect();
            let Some(owner) = self.owners.get(*node) else {
                continue;
            };
            let (reply, responses) = mpsc::sync_channel(1);
            let command = ControlCommand::RetireFailed { files, lost, reply };
            match owner.send(command, deadline) {
                Ok(()) => {}
                Err(ControlSendError::TimedOut) => {
                    return Err(deadline_error("remote read deadline expired"));
                }
                Err(_) => {
                    return Err(LocalDbError::new("read control actor stopped"));
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(deadline_error("remote read deadline expired"));
            }
            match responses.recv_timeout(remaining) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(transport_error(error)),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(deadline_error("remote read deadline expired"));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(LocalDbError::new("read control actor stopped"));
                }
            }
        }
        Ok(())
    }
}
