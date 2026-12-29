use super::*;

impl Client {
    /// Replace only the transport session, so every live field of this client
    /// (the writer state, the flights, the pools and the counters) survives.
    ///
    /// The handshake is a `SessionProbe`, answered inline by the reactor: a
    /// stalled owner storage path cannot delay it through the control queue or
    /// the owner-wide flush barrier. The connect is capped by this attempt's
    /// share of the time to the earlier of `ceiling` and the live lease
    /// deadline, so that a connect that gets no answer leaves the retry its
    /// share. The lease's `ensure_writable` checks stay at the steps that own
    /// them.
    pub(in crate::distributed::tcp) fn rebuild_session(
        &mut self,
        ceiling: Instant,
        attempts_left: u32,
    ) -> Result<(), TcpError> {
        let now = Instant::now();
        let left = self.resume_bound(ceiling).saturating_duration_since(now);
        let deadline = now + left / attempts_left;
        let route = self.route.clone();
        let mut fresh = crate::distributed::tcp::connect_shared::connect_probe(
            &route.endpoint,
            &route.tls,
            route.config.clone(),
            route.expected.clone(),
            &route.shape,
            crate::distributed::tcp::connect_shared::SessionSetup {
                deadline,
                timeout: route.timeout,
                progress: None,
            },
        )?;
        fresh.route = route;
        let status = fresh.connected_status().clone();
        let partition = self.expected.partition;
        let expected_incarnation = self.connected_status.as_ref().map(|old| old.incarnation);
        if let Some(incarnation) = expected_incarnation
            && status.incarnation != incarnation
        {
            return Err(TcpError::with_kind(
                io::ErrorKind::PermissionDenied,
                format!("owner {partition} restarted; reopen required"),
            ));
        }
        if let Some(epoch) = self.leased_epoch()
            && status.active_epoch != Some(epoch)
        {
            return Err(TcpError::with_kind(
                io::ErrorKind::PermissionDenied,
                format!("owner {partition} is fenced at another authority epoch; reopen required"),
            ));
        }
        // A dirty or unhealthy incarnation may have lost frames, so its
        // adopted prefix proves nothing about the bytes this coordinator holds.
        if !status.healthy || !status.recovery_clean {
            return Err(TcpError::with_kind(
                io::ErrorKind::PermissionDenied,
                format!("owner {partition} is not recovery-clean; reopen required"),
            ));
        }
        // Swap, not assign: the old session must be dropped, not leaked, and
        // only the transport fields move.
        std::mem::swap(&mut self.stream, &mut fresh.stream);
        std::mem::swap(&mut self.reactor, &mut fresh.reactor);
        self.broken = false;
        self.connected_status = Some(status);
        self.connect_profile = fresh.connect_profile;
        drop(fresh);
        Ok(())
    }

    fn leased_epoch(&self) -> Option<u64> {
        self.live_leased
            .current
            .as_ref()
            .or(self.live_leased.closing.as_ref())
            .map(|extent| extent.lease.extent.segment.epoch)
    }

    /// Recover the successor of a prelease the break dropped, before a close
    /// retires the extent the owner preleased from.
    ///
    /// The owner answers a repeated prelease from the reservation it already
    /// made (`PartitionLog::repeated_prelease`), so re-issuing the same
    /// `after` request returns the same grant; if the first request never
    /// reached it, the same request creates the successor. Both outcomes are
    /// the one the original request would have produced. A closing resume must
    /// own that grant before it declares the close, because the owner promotes
    /// the successor to its open extent when it applies the close.
    pub(super) fn reharvest_dropped_prelease(&mut self, deadline: Instant) -> Result<(), TcpError> {
        if !self.live_writer_closing || self.live_leased.next.is_some() {
            return Ok(());
        }
        let remaining = self.remaining_resume(deadline)?;
        let bound = Instant::now() + remaining;
        let previous = self.timeout;
        self.timeout = previous.min(remaining);
        let result = self.submit_leased_adoption(true).and_then(|()| {
            // A prelease takes a lifecycle budget whatever the session
            // timeout is; the resume's bound still ends the wait.
            self.bound_control_reply(bound);
            self.wait_leased_adoption()
        });
        self.timeout = previous;
        result?;
        self.remaining_resume(deadline)?;
        if self.live_leased.next.is_none() {
            return Err(TcpError::new(
                "live write resume cannot close: the preleased successor was not recovered",
            ));
        }
        Ok(())
    }

    /// Probe the closing extent first, then the current one: a rollover closes
    /// before the new extent is written. Each probe is one bounded exchange,
    /// except a close this coordinator already sent and never validated: that
    /// declaration is re-issued, because the owner answers a closed extent
    /// only with its stored summary.
    pub(super) fn probe_leased_extents(&mut self, deadline: Instant) -> Result<(), TcpError> {
        for target in [PendingTarget::Closing, PendingTarget::Current] {
            let Some((epoch, token, through)) = self.extent_adoption(target) else {
                continue;
            };
            self.live_leased.hooks.resume_target(target);
            if self
                .live_leased
                .pending_close
                .as_ref()
                .is_some_and(|pending| pending.target == target && pending.token == token)
            {
                self.await_owner_close(target, epoch, token, deadline)?;
                continue;
            }
            let pending = PendingAdoption {
                through,
                close: false,
                target,
            };
            // The read-only probe is capped by the episode ceiling, not the
            // lease deadline, so a slow but alive owner is waited out.
            let reply = self.within_probe_budget(deadline, |client| {
                client.probe_live_extent(epoch, token, through)
            })?;
            self.check_leased_adoption(pending, &reply)?;
            if reply.adoption.closed {
                // The owner applied the close whose reply died with the old
                // session: the extent is complete, so retire it with the
                // harvest path's own bookkeeping.
                self.retire_closed(target)?;
            }
            if let Some(extent) = self.extent_mut(target) {
                // The owner's frontier is the only truth: a declaration whose
                // reply died with the old session must not be claimed done.
                extent.declared_through = extent.adopted.end;
            }
        }
        Ok(())
    }

    fn extent_mut(&mut self, target: PendingTarget) -> Option<&mut super::Extent> {
        match target {
            PendingTarget::Closing => self.live_leased.closing.as_mut(),
            PendingTarget::Current | PendingTarget::Prelease => self.live_leased.current.as_mut(),
        }
    }

    /// `(epoch, token, adopted end)` of the extent a probe names, or `None`
    /// when that extent is not open.
    fn extent_adoption(&self, target: PendingTarget) -> Option<(u64, [u8; 16], u64)> {
        self.live_leased.hooks.before_probe();
        let extent = match target {
            PendingTarget::Closing => self.live_leased.closing.as_ref(),
            PendingTarget::Current | PendingTarget::Prelease => self.live_leased.current.as_ref(),
        }?;
        Some((
            extent.lease.extent.segment.epoch,
            extent.lease.extent.token,
            extent.adopted.end,
        ))
    }

    /// Hand a dead queue to the database's reaper. `LiveIo::shutdown` is
    /// unbounded and a lost command can stay outstanding until the kernel
    /// keep-alive fires, so the worker thread never drains it.
    pub(super) fn detach_live_queue(&mut self) -> Result<(), TcpError> {
        // At most one queue per client waits for the shutdown drain. Parking a
        // second would overwrite the first, and the overwritten queue's `Drop`
        // calls the unbounded `LiveIo::shutdown` on this thread, which aborts
        // when the drain times out. A parked queue is already a fail-stop, so
        // refuse before anything is taken.
        if self.live_leased.undrained.is_some() {
            return Err(TcpError::new(
                "live write queue is already parked for the shutdown drain",
            ));
        }
        let Some(mut queue) = self.live_writer.take() else {
            self.live_leased.detached_nqn = None;
            return Ok(());
        };
        // The resume evicts only this queue's controller: a rollover can put
        // `closing` in another subsystem, whose controller stays healthy.
        self.live_leased.detached_nqn = Some(queue.target.nqn.clone());
        self.live_leased.hooks.wake_registered(false);
        // No flight in the deque is owed a CQE by any queue any more.
        self.live_leased.queue_detached = true;
        match self.resume_reaper.as_ref() {
            // A full or stopped reaper must not make the worker wait for DMA, so
            // the queue is parked for the shutdown drain instead of dropped.
            Some(reaper) => {
                let parked = match reaper.try_send(Some(queue)) {
                    Ok(()) => None,
                    Err(std::sync::mpsc::TrySendError::Full(queue)) => queue,
                    Err(std::sync::mpsc::TrySendError::Disconnected(queue)) => queue,
                };
                match parked {
                    Some(queue) => {
                        // A full or stopped reaper is a capacity condition, not
                        // a break: a transient class would let the episode
                        // reconnect and report success with this queue still
                        // parked, so the worker must fail-stop here. The parked
                        // queue goes to the shutdown drain off this thread and
                        // is never replaced.
                        debug_assert!(self.live_leased.undrained.is_none());
                        self.live_leased.undrained = Some(queue);
                        Err(TcpError::new(
                            "live resume reaper cannot retire the detached queue",
                        ))
                    }
                    None => Ok(()),
                }
            }
            // Fixture path: a local-file queue owns no kernel controller, so its
            // drain completes without waiting.
            None => queue.drain_failed().map_err(|error| {
                TcpError::with_kind(
                    io::ErrorKind::ConnectionAborted,
                    format!("detached live queue drain failed: {error}"),
                )
            }),
        }
    }

    /// Evict the pool entry of every subsystem an open extent writes, so the
    /// resume opens a fresh controller instead of the cached lease and
    /// namespace of the one that just failed.
    ///
    /// Runs once per data break, after the dead queue was detached and before
    /// any open, under the worker's own client borrow. The pool takes its
    /// existing state lock; this adds no lock and touches no per-frame path. A
    /// failed teardown fails the resume, and the writer fail-stops.
    pub(super) fn evict_lost_controllers(&mut self, ceiling: Instant) -> Result<(), TcpError> {
        let Some(pool) = self.live_pool.clone() else {
            return Ok(());
        };
        // The teardown gets its own connect window, capped by the live bound so
        // it never outlives the budget the resume promised.
        let deadline = self.resume_bound(ceiling);
        let teardown = crate::distributed::tcp::controller_teardown_deadline(
            self.live_config
                .as_ref()
                .map_or(0, |config| config.connect_timeout_ms),
        )
        .min(deadline);
        let nqns: Vec<String> = match self.live_leased.detached_nqn.take() {
            // Exactly the subsystem whose queue broke. A rollover can put
            // `closing` in another subsystem, and its controller is healthy.
            Some(nqn) => vec![nqn],
            // No queue was detached (the break was an open failure): the
            // extents name the subsystems being bound.
            None => {
                let mut nqns = Vec::new();
                for extent in [
                    self.live_leased.current.as_ref(),
                    self.live_leased.closing.as_ref(),
                ]
                .into_iter()
                .flatten()
                {
                    let nqn = &extent.lease.binding.nqn;
                    if !nqns.contains(nqn) {
                        nqns.push(nqn.clone());
                    }
                }
                nqns
            }
        };
        for nqn in nqns {
            pool.evict_lost(&nqn, teardown).map_err(|error| {
                TcpError::with_kind(
                    io::ErrorKind::Other,
                    format!("live write resume cannot evict the lost controller: {error}"),
                )
            })?;
        }
        Ok(())
    }

    /// A kept queue keeps its deadlines: the break consumed the budget the
    /// frame was granted, so the outstanding work gets one more window. This is
    /// the caller-visible cost of a resume (at most `2 x io_timeout_ms`).
    pub(super) fn retime_leased_work(&mut self) {
        let Some(timeout_ms) = self.live_config.as_ref().map(|config| config.io_timeout_ms) else {
            return;
        };
        let window = self.live_leased.hooks.retime_window(timeout_ms);
        let now = Instant::now();
        if let Some(deadline) = now.checked_add(window) {
            for slot in self.live_leased.slots.iter_mut() {
                if !slot.completed {
                    slot.deadline = deadline;
                }
            }
            for write in &mut self.live_leased.packed.inflight {
                write.deadline = deadline;
            }
        }
    }

    /// Declare each extent's released prefix. A kept queue still owns the CQE
    /// of every uncompleted flight, and a data break reaches here only with no
    /// flight left, so this settles no slot itself.
    pub(super) fn declare_resumed_adoption(&mut self, deadline: Instant) -> Result<(), TcpError> {
        self.live_leased.hooks.fail_declaration()?;
        for target in [PendingTarget::Closing, PendingTarget::Current] {
            // A target with nothing to declare still needs the budget: a lapse
            // or a spent budget fails the step.
            self.remaining_resume(deadline)?;
            let Some((_, token, _)) = self.extent_adoption(target) else {
                continue;
            };
            // A closing extent is closed at its whole written prefix: the close
            // is what moves the owner's open extent to the current one, so the
            // current extent's own declaration is accepted. It is idempotent:
            // when the owner already applied the close, the reply is the closed
            // summary and the extent is retired here. A close states the whole
            // written prefix, so a slot still in flight (submitted above
            // `written_end`) keeps the grant open; the worker closes it once
            // its last slot is released.
            let close =
                target == PendingTarget::Closing && !self.live_leased.slots.has_token(token);
            let Some(extent) = self.extent_mut(target) else {
                continue;
            };
            let through = extent.written_end;
            let (epoch, token, declared) = (
                extent.lease.extent.segment.epoch,
                extent.lease.extent.token,
                extent.declared_through,
            );
            let declare = if close { extent.cursor() } else { through };
            // `declared_through` is the owner's validated frontier (the probe
            // set it), so a skip below it proves the same prefix the request
            // would have. A close never skips: nothing else retires the extent.
            if declare > declared || close {
                let pending = PendingAdoption {
                    through: declare,
                    close,
                    target,
                };
                // A close owes an answer the resume may have to recover: the
                // owner may have applied it before the reply was lost, and it
                // then answers only from its stored adoption. Record the exact
                // declaration so the next probe can re-issue it.
                if close {
                    self.live_leased.pending_close = Some(PendingClose {
                        target,
                        epoch,
                        token,
                        through: declare,
                    });
                }
                let exchange = self.within_resume_budget(deadline, |client| {
                    client.adopt_live_extent(epoch, token, declare, close)
                });
                match exchange {
                    Ok(reply) => {
                        self.check_leased_adoption(pending, &reply)?;
                        if close {
                            self.recycle_closing()?;
                        } else {
                            let Some(extent) = self.extent_mut(target) else {
                                continue;
                            };
                            extent.declared_through = extent.declared_through.max(declare);
                        }
                    }
                    // The owner is still finishing a close this coordinator
                    // started before the break. It is not refused, it is in
                    // flight: re-probe until the closed summary arrives, and
                    // fail when the episode budget is spent.
                    Err(error) if close && error.kind() == io::ErrorKind::WouldBlock => {
                        self.live_leased.hooks.close_in_progress();
                        self.await_owner_close(target, epoch, token, deadline)?;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    /// Wait for a close the owner is still executing, by re-issuing the same
    /// declaration. The owner answers a repeated close from its stored
    /// adoption once the close finished, and the typed retry-later refusal
    /// while it runs.
    ///
    /// The owner never notifies the coordinator when the close finishes. Each
    /// round is one bounded exchange and a short backed-off wait;
    /// `remaining_resume` bounds the whole wait with the episode budget and
    /// rechecks the lease before every round, so a lapse or a spent budget
    /// still fails the resume. The closed summary is read with the same rule
    /// as any other: its frontier must equal this coordinator's whole written
    /// prefix.
    fn await_owner_close(
        &mut self,
        target: PendingTarget,
        epoch: u64,
        token: [u8; 16],
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let mut wait = CLOSE_REPROBE_FIRST;
        loop {
            self.remaining_resume(deadline)?;
            let recorded = self
                .live_leased
                .pending_close
                .as_ref()
                .is_some_and(|pending| pending.target == target && pending.token == token);
            if recorded {
                if self.reissue_pending_close_once(target, deadline)? {
                    return Ok(());
                }
                self.live_leased.hooks.close_reprobed();
            } else {
                // No declaration to replay: probe the frontier as the earlier
                // resume did. A closed reply for an extent this coordinator
                // did not close stays a mismatch below.
                let through = match target {
                    PendingTarget::Closing => self.live_leased.closing.as_ref(),
                    PendingTarget::Current | PendingTarget::Prelease => {
                        self.live_leased.current.as_ref()
                    }
                }
                .ok_or_else(|| TcpError::new("extent being closed is missing"))?
                .adopted
                .end;
                let reply = self.within_resume_budget(deadline, |client| {
                    client.probe_live_extent(epoch, token, through)
                })?;
                self.check_leased_adoption(
                    PendingAdoption {
                        through,
                        close: false,
                        target,
                    },
                    &reply,
                )?;
                if reply.adoption.closed {
                    // The closed-reply rule has already compared its frontier
                    // with the written prefix.
                    self.retire_closed(target)?;
                    return Ok(());
                }
                self.live_leased.hooks.close_reprobed();
            }
            // Nothing carries a completion: the coordinator waits for the
            // owner's progress for one short slice, then tries again. The
            // exchange consumed part of the budget, so the sleep is bounded by
            // what is left after it and never passes the episode deadline;
            // that check also re-reads the lease after the exchange.
            let remaining = self.remaining_resume(deadline)?;
            std::thread::sleep(wait.min(remaining));
            wait = wait.saturating_mul(2).min(CLOSE_REPROBE_MAX);
        }
    }

    /// Re-issue the recorded close once. `Ok(true)` when the owner answered
    /// the closed summary and the extent is retired; `Ok(false)` when the
    /// owner is still executing that close and answered the typed
    /// retry-later refusal.
    ///
    /// The declaration is replayed exactly as sent. The owner deduplicates it
    /// against the close it already applied and changes nothing on disk.
    fn reissue_pending_close_once(
        &mut self,
        target: PendingTarget,
        deadline: Instant,
    ) -> Result<bool, TcpError> {
        let Some(close) = self
            .live_leased
            .pending_close
            .as_ref()
            .filter(|pending| pending.target == target)
            .cloned()
        else {
            return Err(TcpError::new("no close is pending for the extent"));
        };
        let PendingClose {
            epoch,
            token,
            through,
            ..
        } = close;
        let pending = PendingAdoption {
            through,
            close: true,
            target,
        };
        let exchange = self.within_resume_budget(deadline, |client| {
            client.adopt_live_extent(epoch, token, through, true)
        });
        match exchange {
            Ok(reply) => {
                self.check_leased_adoption(pending, &reply)?;
                self.retire_closed(target)?;
                Ok(true)
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Retire the extent a closed reply names. The close adopted its whole
    /// written prefix, so the same bookkeeping runs for either target.
    fn retire_closed(&mut self, target: PendingTarget) -> Result<(), TcpError> {
        match target {
            PendingTarget::Closing => self.recycle_closing(),
            PendingTarget::Current => self.recycle_current(),
            PendingTarget::Prelease => Err(TcpError::new(
                "a preleased extent cannot be closed by this resume",
            )),
        }
    }
}
