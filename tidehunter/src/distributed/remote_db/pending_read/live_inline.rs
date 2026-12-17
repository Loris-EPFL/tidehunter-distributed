//! Scalar cached-grant reads borrow the existing lane, never its worker queue.
use super::*;
use crate::distributed::tcp::live_read::{
    InlineBeginError, InlineHandle, InlineProgressError, InlineReapRole,
};
use crate::lock_metrics::{self, LockClass};

#[cfg(test)]
mod test_support;

impl ReadService {
    /// Declines an inline read to the lane. Every admission refusal and every
    /// lost-controller verdict takes this path, never the read's own line.
    #[cold]
    #[inline(never)]
    fn live_inline_fallback(
        &self,
        node: usize,
        counter: fn(&ReadDiagnostics) -> &AtomicU64,
        reason: &'static str,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Option<Vec<Bytes>>, LocalDbError> {
        // Relaxed: diagnostics do not publish admission or completion state.
        counter(&self.state.diagnostics).fetch_add(1, Ordering::Relaxed);
        counter(&self.state.owner_diagnostics[node].1).fetch_add(1, Ordering::Relaxed);
        if let Some(trace) = trace {
            trace.event(reason);
        }
        Ok(None)
    }

    pub(super) fn read_live_inline(
        &self,
        node: usize,
        position: &VersionPosition,
        extra_bytes: usize,
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Option<Vec<Bytes>>, LocalDbError> {
        let bytes = self
            .plan_member(position)?
            .charge
            .checked_add(extra_bytes)
            .and_then(|n| n.checked_add(512))
            .ok_or_else(|| LocalDbError::new("read budget overflow"))?;
        if bytes > self.max_bytes() {
            return Err(LocalDbError::new(BYTE_BUDGET));
        }
        let fallback = |counter, reason| self.live_inline_fallback(node, counter, reason, trace);
        // A decline after lane selection refunds the round-robin slot that
        // selection claimed, so the lane route consumes that same slot.
        let declined = |counter: fn(&ReadDiagnostics) -> &AtomicU64, reason| {
            // Relaxed: round robin is only a fairness hint, not ownership.
            self.next[node].fetch_sub(1, Ordering::Relaxed);
            self.live_inline_fallback(node, counter, reason, trace)
        };
        // A lane in a control turn can keep its driver for the controller
        // teardown bound. Decline before touching the owner registry when no
        // lane of this owner is free: a caller that waited there would hold a
        // lock every other read of the owner needs, for the whole hold.
        let Some(lanes) = self.lanes.get(node) else {
            return Err(LocalDbError::new("read reactor stopped"));
        };
        {
            // Acquire: pair with the Release store of the holder's guard.
            let lanes = lock_metrics::rwlock_read(LockClass::ReadLanes, lanes);
            if !lanes.is_empty() && lanes.iter().all(|lane| lane.control_turn.held()) {
                return fallback(
                    |d| &d.live_inline_fallback_busy,
                    "live_inline_fallback_busy",
                );
            }
            if let Some(work) = self.state.lane_work.get(node)
                && !lanes.is_empty()
            {
                let max_inline = lanes
                    .len()
                    .saturating_mul(self.state.max_inline_reads_per_lane);
                let inline_load: usize = lanes
                    .iter()
                    .map(|lane| lane.scheduling.inline_count())
                    .sum();
                let lane_work_active = lanes.iter().any(|lane| lane.scheduling.has_lane_work());
                let high = max_inline != 0
                    && inline_load.saturating_mul(4) >= max_inline.saturating_mul(3);
                if high {
                    work.lane_bias.store(true, Ordering::Release);
                } else if work.lane_bias.load(Ordering::Acquire)
                    && !lane_work_active
                    && inline_load == 0
                {
                    work.lane_bias.store(false, Ordering::Release);
                }
                if work.lane_bias.load(Ordering::Acquire) && (high || lane_work_active) {
                    return fallback(
                        |d| &d.live_inline_fallback_busy,
                        "live_inline_fallback_busy",
                    );
                }
            }
        }
        let Some(registry) = self.state.flights.get(node) else {
            return Err(LocalDbError::new("read reactor stopped"));
        };
        if registry.find(node, position, false).is_some() {
            return fallback(
                |d| &d.live_inline_fallback_coalesced,
                "live_inline_fallback_coalesced",
            );
        }
        // The slot credit is claimed with a CAS; every refusal below releases
        // it through the guard until the published flight takes ownership.
        let Some(slot) = registry.claim_slot(node, position, &self.state.flight_ready) else {
            return fallback(
                |d| &d.live_inline_fallback_credit,
                "live_inline_fallback_credit",
            );
        };
        let mut claimed = FlightSlotClaim::new(&self.state, node, slot);
        let (lane, reservation, lane_credit, admission, inline_count, owner_saturated) = {
            // Acquire: pair with close/poison and admission-pause publication.
            if self.failed() || self.state.stopped.load(Ordering::Acquire) {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            // Acquire: observe drains published before worker handoff.
            if self.state.live_drains.load(Ordering::Acquire) != 0 {
                return fallback(
                    |d| &d.live_inline_fallback_drain,
                    "live_inline_fallback_drain",
                );
            }
            // SeqCst: the pause sets its flag and then reads both counters, so
            // one side of this handshake always observes the other.
            if self.state.admission_paused.load(Ordering::SeqCst) {
                return fallback(
                    |d| &d.live_inline_fallback_paused,
                    "live_inline_fallback_paused",
                );
            }
            let Some(lane_set) = self.lanes.get(node) else {
                return Err(LocalDbError::new("read reactor stopped"));
            };
            let lanes = lock_metrics::rwlock_read(LockClass::ReadLanes, lane_set);
            // Claim the round-robin slot when a lane is selected, under the
            // registry lock, so concurrent callers spread over the lanes. A
            // read that declines after the claim refunds the slot (`declined`
            // below) before the lane route consumes it: one slot per read.
            // Two slots per declined read would make a sequential caller probe
            // one lane inline while the worker opened its grant on the other,
            // and the inline route would never find a ready grant
            // (`fallback_grant` on every read).
            // Relaxed: round robin is only a fairness hint, not ownership.
            let next = self.next[node].load(Ordering::Relaxed);
            let limit = self.state.max_inline_reads_per_lane;
            let max_inline = lanes.len().saturating_mul(limit);
            let inline_load: usize = lanes
                .iter()
                .map(|lane| lane.scheduling.inline_count())
                .sum::<usize>()
                .saturating_add(1);
            let owner_saturated =
                max_inline != 0 && inline_load.saturating_mul(4) >= max_inline.saturating_mul(3);
            let mut selected = None;
            // First try lanes whose ring token is free; if none is free,
            // select a capacity-admitted lane as before and let the real
            // acquisition after reservation decide whether to decline ring.
            for prefer_free_token in [true, false] {
                for offset in 0..lanes.len() {
                    let lane = &lanes[next.wrapping_add(offset) % lanes.len()];
                    // A lane in a control turn would block this caller on a
                    // driver its hold can keep for the whole teardown bound:
                    // try the next lane. Acquire, as in the pre-registry check.
                    if lane.control_turn.held() {
                        continue;
                    }
                    if prefer_free_token && !CacheOwner::token_available(lane) {
                        continue;
                    }
                    // One atomic admission: no lane-worker request is admitted
                    // while an inline flight runs, and no inline flight is
                    // admitted past `limit`.
                    let Some(inline_count) = lane.scheduling.try_admit_inline(limit) else {
                        continue;
                    };
                    // AcqRel: publish inline ownership before the reservation is
                    // released at the end of the read.
                    lane.outstanding.fetch_add(1, Ordering::AcqRel);
                    let reservation = InlineLaneReservation(lane.scheduling.clone());
                    let lane_credit = LaneCredit {
                        outstanding: lane.outstanding.clone(),
                        work: None,
                        inline: false,
                    };
                    // A control turn can start between the check above and the
                    // admission; drop this candidate and try the next lane
                    // rather than waiting on the held driver.
                    if lane.control_turn.held() {
                        drop(lane_credit);
                        drop(reservation);
                        continue;
                    }
                    // Relaxed, as above: the claim is a fairness hint.
                    self.next[node].fetch_add(1, Ordering::Relaxed);
                    selected = Some((lane.clone(), reservation, lane_credit, inline_count));
                    break;
                }
                if selected.is_some() {
                    break;
                }
            }
            drop(lanes);
            let Some((lane, reservation, lane_credit, inline_count)) = selected else {
                return fallback(
                    |d| &d.live_inline_fallback_busy,
                    "live_inline_fallback_busy",
                );
            };
            // Both guards exist before any refusal can return, so every early
            // exit releases the lane's reservation and outstanding count.
            let Some(admission) = self
                .state
                .reserve(1, bytes, self.max_requests, self.max_bytes())
            else {
                return declined(
                    |d| &d.live_inline_fallback_credit,
                    "live_inline_fallback_credit",
                );
            };
            // SeqCst: the reverse of the pause handshake; a reservation that
            // lands after the flag is set is refused and released on drop.
            if self.state.admission_paused.load(Ordering::SeqCst) {
                return declined(
                    |d| &d.live_inline_fallback_paused,
                    "live_inline_fallback_paused",
                );
            }
            if self.failed() || self.state.stopped.load(Ordering::Acquire) {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            (
                lane,
                reservation,
                lane_credit,
                admission,
                inline_count,
                owner_saturated,
            )
        };
        // Re-check under the registry: a control turn can start between the
        // selection above and this lock, and waiting for it here would hold
        // the owner's registry for its whole duration. Acquire, as before.
        if lane.control_turn.held() {
            return declined(
                |d| &d.live_inline_fallback_busy,
                "live_inline_fallback_busy",
            );
        }
        let saturated = owner_saturated || inline_count >= self.state.max_inline_reads_per_lane;
        let inline_count = inline_count as u64;
        for diagnostics in [
            &self.state.diagnostics,
            &self.state.owner_diagnostics[node].1,
        ] {
            // Relaxed: an operator high-water mark. Read first, so the common
            // case is a load, not a contended RMW on a shared line.
            if diagnostics.live_inline_max_per_lane.load(Ordering::Relaxed) < inline_count {
                diagnostics
                    .live_inline_max_per_lane
                    .fetch_max(inline_count, Ordering::Relaxed);
            }
        }
        // Lane work and inline flights are exclusive, and the client lock is
        // not taken at all: the counters and the transport timeout were
        // captured at lane build. Lane selection probed the other lanes' free
        // ring tokens before choosing this one; a lost race against a peer
        // inline turn parks on the driver condition until that turn returns
        // the cache or the deadline passes. A worker or control owner makes
        // this decline at once.
        let mut owner = match CacheOwner::try_acquire_inline(&lane) {
            Some(owner) => owner,
            None if saturated => {
                // At the inline cap, extra callers belong on the lane worker,
                // which batches submissions and completions; parking here
                // would hold a capped slot and add one token handoff per read.
                return declined(
                    |d| &d.live_inline_fallback_ring,
                    "live_inline_fallback_ring",
                );
            }
            None => match CacheOwner::acquire_inline_until(&lane, deadline) {
                Some(owner) => owner,
                None => {
                    return declined(
                        |d| &d.live_inline_fallback_ring,
                        "live_inline_fallback_ring",
                    );
                }
            },
        };
        let Some(cache) = owner.cache() else {
            return declined(
                |d| &d.live_inline_fallback_ring,
                "live_inline_fallback_ring",
            );
        };
        let counters = cache.lane_counters().cloned();
        // The flight timer starts at transport submission and never outlives
        // the caller's absolute deadline; time in admission is not I/O time.
        let io_deadline = cache.lane_io_timeout().map_or(deadline, |io_timeout| {
            deadline.min(Instant::now() + io_timeout)
        });
        // The registry slot is reserved before submission, so a second reader
        // of this position declines at `find` instead of starting its own
        // flight.
        let flight = Arc::new(ReadFlight {
            node,
            positions: smallvec::smallvec![*position],
            slot,
            inline: AtomicBool::new(true),
            inline_handback: AtomicBool::new(false),
            completion: FlightCompletion::new(),
            // The cache owns the deadline; this mirror reports it to waiters.
            io_deadline: IoDeadline::with(Some(io_deadline)),
            // Published only now: every earlier refusal refunded the
            // reservation silently, so it could not signal progress.
            _credit: admission.into_credit(),
        });
        registry.insert(&flight);
        // The flight is visible to a second reader of the same position, which
        // then declines at `find`; the published flight owns the credit.
        claimed.publish();
        let begun = cache.begin_inline(position, io_deadline, trace);
        // The token covers only submission: return the cache before waiting.
        drop(owner);
        let handle = match begun {
            Ok(handle) => handle,
            Err(error) => {
                drop(flight);
                drop(lane_credit);
                drop(reservation);
                return match error {
                    InlineBeginError::Busy => declined(
                        |d| &d.live_inline_fallback_busy,
                        "live_inline_fallback_busy",
                    ),
                    InlineBeginError::Grant => declined(
                        |d| &d.live_inline_fallback_grant,
                        "live_inline_fallback_grant",
                    ),
                    InlineBeginError::Credit => declined(
                        |d| &d.live_inline_fallback_credit,
                        "live_inline_fallback_credit",
                    ),
                    InlineBeginError::Io(error)
                        if error.kind() == std::io::ErrorKind::ConnectionAborted =>
                    {
                        declined(
                            |d| &d.live_inline_fallback_grant,
                            "live_inline_fallback_controller_lost",
                        )
                    }
                    InlineBeginError::Io(error) => {
                        // The I/O was attempted: it is an inline read even
                        // when the submission deadline had already passed.
                        self.record_inline_route(node, slot, lane.index, trace);
                        self.inline_transport_error(node, position, error)
                    }
                };
            }
        };
        self.record_inline_route(node, slot, lane.index, trace);
        self.state.flight_ready[slot].begin();
        // Poison wakes this flight through the fixed slot array. The previous
        // owner cleared its entry; install this one before any wait.
        *lock_metrics::mutex_lock(LockClass::ReadInlineWaker, &self.state.inline_wakers[slot]) =
            Arc::downgrade(&handle.flight);
        #[cfg(test)]
        if let Some((entered, resume)) = self.state.inline_pause.lock().take() {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        let _poison = PoisonOnPanic(&self.state);
        let sampled = self.state.diagnostics.select();
        let started = sampled.then(Instant::now);
        let result = self.wait_inline_flight(&lane, node, &handle, counters.as_ref(), trace);
        if let Some(started) = started {
            let ns = elapsed(started);
            let failed = result.is_err();
            self.state.diagnostics.inline_flight_complete(
                node * self.state.read_lanes + lane.index,
                ns,
                failed,
            );
            self.state.owner_diagnostics[node]
                .1
                .inline_flight_complete(lane.index, ns, failed);
        }
        #[cfg(test)]
        if let Some((entered, resume)) = self.state.inline_retirement_pause.lock().take() {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        // Lane work never joins this flight (`FlightRegistry::find` with
        // `lane_only`), and the producer is the flight's only consumer here.
        // Retire the signal before the lane credit is released: a caller that
        // misses the unregistered flight must observe a released lane, not
        // transient backpressure from this producer's retired I/O. The slot
        // credit returns when the last flight `Arc` drops.
        *lock_metrics::mutex_lock(LockClass::ReadInlineWaker, &self.state.inline_wakers[slot]) =
            Weak::new();
        if let Some(trace) = trace {
            trace.event(if result.is_err() {
                "flight_error"
            } else {
                "flight_completed"
            });
        }
        drop(lane_credit);
        drop(reservation);
        drop(flight);
        self.state.retire_flight_and_notify(slot);
        match result {
            Ok(frames) => {
                if frames.len() != 1 {
                    return Err(LocalDbError::new("inline member read returned no value"));
                }
                Ok(Some(frames))
            }
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionAborted => {
                // The cached grant's controller was verifiably deleted. This
                // route never sets up a controller, so decline the member: the
                // caller submits it through the lane, which reconnects and
                // retries the idempotent read inside its own budget.
                self.live_inline_fallback(
                    node,
                    |d| &d.live_inline_fallback_grant,
                    "live_inline_fallback_controller_lost",
                    trace,
                )
            }
            Err(error) => self.inline_transport_error(node, position, error),
        }
    }

    /// Count one inline route and record its flight. An I/O attempt counts
    /// even when its submission deadline had already passed.
    ///
    /// The read already claimed its owner's round-robin slot at lane
    /// selection; reaching this point keeps the claim.
    fn record_inline_route(
        &self,
        node: usize,
        slot: usize,
        lane_index: usize,
        trace: Option<&ReadTraceChild>,
    ) {
        if let Some(trace) = trace {
            trace.classify_members(std::iter::empty());
            trace.lane(lane_index, slot);
            trace.event("live_inline_admitted");
        }
        // Relaxed: these counters only describe the chosen route.
        // `live_read_submissions` counts this inline live read as one remote
        // value request.
        self.state
            .live_read_submissions
            .fetch_add(1, Ordering::Relaxed);
        self.state
            .diagnostics
            .live_inline
            .fetch_add(1, Ordering::Relaxed);
        self.state.owner_diagnostics[node]
            .1
            .live_inline
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Map a submission-time inline error exactly as the exclusive path did.
    fn inline_transport_error(
        &self,
        node: usize,
        position: &VersionPosition,
        error: crate::distributed::tcp::TcpError,
    ) -> Result<Option<Vec<Bytes>>, LocalDbError> {
        let mapped = super::transport_error(error);
        if mapped.kind() == std::io::ErrorKind::TimedOut {
            // A deadline is transient and the read is idempotent. The flight,
            // if any, owns its buffer until the terminal CQE, so no retry can
            // touch it; the caller gets a typed timeout.
            self.state.note_read_timeout(node);
            return Err(mapped);
        }
        if mapped.kind() != std::io::ErrorKind::ConnectionAborted
            && !super::member_read_is_retired(&mapped)
        {
            super::super::record_first_failure(
                &self.state.first_failure,
                Some(position.address.partition),
                Some(position.batch),
                "live_inline_read",
                &mapped,
            );
            self.state.poison();
        }
        Err(mapped)
    }

    /// Wait for one inline flight, reaping the grant ring while this caller is
    /// the leader. Leadership is handed to one pending flight on exit, so an
    /// outstanding CQE always has a reaper.
    fn wait_inline_flight(
        &self,
        lane: &Lane,
        node: usize,
        handle: &InlineHandle,
        counters: Option<
            &std::sync::Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>,
        >,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Vec<Bytes>, crate::distributed::tcp::TcpError> {
        let mut local_error = None;
        loop {
            // Sample the wake epoch before the authority check. A poison or a
            // stop publishes its state and then bumps this epoch, so either
            // this check or the pre-wait check below observes the change. The
            // leader registers as a poll sleeper between the two.
            let observed = handle.flight.wake_epoch();
            // Both are atomics: a leader woken by its own CQE leaves here
            // without taking the cache that `finish_inline` takes next.
            if handle.flight.is_done() {
                break;
            }
            if self.failed() || self.state.stopped.load(Ordering::Acquire) {
                local_error = Some(crate::distributed::tcp::TcpError::with_kind(
                    std::io::ErrorKind::Other,
                    "read authority is poisoned or closed",
                ));
                break;
            }
            let now = Instant::now();
            if now >= handle.deadline {
                break;
            }
            // A peer or the lane worker owns the ring for one turn. Park on
            // the driver condition until it returns the cache or the flight
            // deadline passes: the predicate and the return are ordered by
            // the driver mutex, so no wake is lost.
            let mut owner = match CacheOwner::try_acquire_inline(lane) {
                Some(owner) => owner,
                None => {
                    let Some(owner) = CacheOwner::acquire_inline_wait_until(lane, handle.deadline)
                    else {
                        break;
                    };
                    owner
                }
            };
            let Some(cache) = owner.cache() else {
                local_error = Some(crate::distributed::tcp::TcpError::with_kind(
                    std::io::ErrorKind::Other,
                    "inline live cache disappeared",
                ));
                break;
            };
            match cache.claim_inline_leader(handle) {
                InlineReapRole::Follower => {
                    // Relaxed: operator counter; the contention has no state
                    // effect.
                    for diagnostics in [
                        &self.state.diagnostics,
                        &self.state.owner_diagnostics[node].1,
                    ] {
                        diagnostics
                            .live_inline_reap_contentions
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    // Sample the epoch while owning the cache. A leader hands
                    // its turn to this flight and wakes it under the same
                    // ownership, so a waiter that carries this value never
                    // sleeps through a handoff that has already happened.
                    let observed = handle.flight.wake_epoch();
                    let bound = cache.inline_wait_bound(handle, now);
                    let until = (now + bound).min(handle.deadline);
                    drop(owner);
                    // Test-only pause in the claim-to-wait window, where a
                    // handoff wake can land.
                    #[cfg(test)]
                    if let Some((entered, resume)) = self.state.inline_follower_pause.lock().take()
                    {
                        entered.send(()).unwrap();
                        resume.recv().unwrap();
                    }
                    let _ = handle.flight.wait_until_from(until, observed);
                }
                InlineReapRole::Leader => {
                    // Test-only pause after leadership is claimed. Drop the
                    // cache so another reader can still submit while the
                    // leader is parked; leadership stays with this flight.
                    #[cfg(test)]
                    if let Some((entered, resume)) = self.state.inline_leader_pause.lock().take() {
                        drop(owner);
                        entered.send(()).unwrap();
                        resume.recv().unwrap();
                        continue;
                    }
                    match cache.inline_progress(handle, counters.map(|c| &**c)) {
                        Ok(()) => {}
                        // A completed request failed; every flight already
                        // carries the mapped error.
                        Err(InlineProgressError::Flights(error)) => {
                            local_error = Some(error);
                            break;
                        }
                        // The ring itself failed: classify the grant and
                        // publish the error to every flight of it.
                        Err(InlineProgressError::Ring(error)) => {
                            local_error = Some(cache.fail_inline_grant(handle, error));
                            break;
                        }
                    }
                    if handle.flight.is_done() {
                        break;
                    }
                    let now = Instant::now();
                    if now >= handle.deadline {
                        break;
                    }
                    let polled = cache.inline_grant_polled(handle);
                    let fd = if polled {
                        None
                    } else {
                        cache.inline_grant_fd(handle)
                    };
                    let waker = cache.inline_waker_fd();
                    // Computed for both branches: the polled pass ignores it,
                    // and the bound is one minimum over the grant's flights.
                    let bound = cache.inline_wait_bound(handle, now);
                    drop(owner);
                    if polled {
                        // A polled ring has no completion eventfd. Its reaping
                        // pass already entered the kernel with
                        // `GETEVENTS, min_complete=0`, which polls the device
                        // once and returns. Do not ask that enter to wait:
                        // the kernel routes an IOPOLL enter to
                        // `io_iopoll_check(ctx, min_complete)` and ignores the
                        // `EXT_ARG` timeout, so a stuck operation would hold
                        // this leader past its deadline. The next pass
                        // re-checks the deadline and the authority state.
                        std::hint::spin_loop();
                    } else {
                        let Some(fd) = fd else {
                            local_error = Some(crate::distributed::tcp::TcpError::with_kind(
                                std::io::ErrorKind::Other,
                                "inline live grant disappeared",
                            ));
                            break;
                        };
                        // Register before the final epoch and result check, so
                        // a wake that misses the count is still seen by the
                        // check. `wake` writes the eventfd only for a
                        // registered sleeper.
                        handle.flight.begin_poll_wait();
                        if handle.flight.is_done() || handle.flight.wake_epoch() != observed {
                            handle.flight.end_poll_wait();
                            continue;
                        }
                        let waited =
                            crate::distributed::tcp::live_read::inline_wait_ready(fd, waker, bound);
                        handle.flight.end_poll_wait();
                        if let Err(error) = waited {
                            local_error = Some(error);
                            break;
                        }
                    }
                }
            }
        }
        // Finishing needs the cache briefly (result, leadership handoff).
        // Try without parking first, then park event-driven until the deadline;
        // after the deadline a blocking acquire is the fail-safe that cannot
        // leave the flight registered forever.
        let mut owner = match CacheOwner::try_acquire_inline(lane) {
            Some(owner) => owner,
            None if Instant::now() >= handle.deadline => CacheOwner::acquire_inline(lane),
            None => match CacheOwner::acquire_inline_until(lane, handle.deadline) {
                Some(owner) => owner,
                None => CacheOwner::acquire_inline(lane),
            },
        };
        let finished = owner.cache().map(|cache| cache.finish_inline(handle));
        drop(owner);
        let (result, handed) = finished.unwrap_or((None, false));
        if handed {
            // Relaxed: operator counter; the handoff is published by the
            // flight signal itself.
            for diagnostics in [
                &self.state.diagnostics,
                &self.state.owner_diagnostics[node].1,
            ] {
                diagnostics
                    .live_inline_reap_handoffs
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        if let Some(trace) = trace
            && handed
        {
            trace.event("live_inline_reap_handoff");
        }
        match result {
            Some(result) => result,
            None => Err(local_error.unwrap_or_else(|| {
                crate::distributed::tcp::TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "remote read I/O deadline expired",
                )
            })),
        }
    }
}
