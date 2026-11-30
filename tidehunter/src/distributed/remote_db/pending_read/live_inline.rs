//! Scalar cached-grant reads borrow the existing lane, never its worker queue.
use super::*;
use crate::distributed::tcp::live_read::{
    InlineBeginError, InlineHandle, InlineProgressError, InlineReapRole,
};

#[cfg(test)]
pub(in crate::distributed::remote_db) struct BenchIdleLiveLane(mpsc::SyncSender<()>);

#[cfg(test)]
impl Drop for BenchIdleLiveLane {
    fn drop(&mut self) {
        let _ = self.0.try_send(());
    }
}

#[cfg(test)]
pub(in crate::distributed::remote_db) struct BenchHeldCompletion(Option<mpsc::SyncSender<()>>);

#[cfg(test)]
impl BenchHeldCompletion {
    /// Let the held terminal completion publish. Every exit path releases it,
    /// so a failing assertion cannot strand the lane worker.
    pub(in crate::distributed::remote_db) fn release(mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.try_send(());
        }
    }
}

#[cfg(test)]
impl Drop for BenchHeldCompletion {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.try_send(());
        }
    }
}

#[cfg(test)]
impl ReadService {
    /// Hold the next terminal completion after its result is stored and before
    /// its slot retires. Returns the notice it sends and the release handle.
    pub(in crate::distributed::remote_db) fn bench_hold_completion(
        &self,
    ) -> (mpsc::Receiver<()>, BenchHeldCompletion) {
        let (entered, held) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        *self.state.completion_pause.lock() = Some((entered, resume));
        (held, BenchHeldCompletion(Some(release)))
    }

    /// Park one lane's worker outside the driver lock before installing a
    /// cached fixture grant. `lane` is the lane's global index
    /// (`owner * read_lanes + lane`), so 0 is the first lane of the first
    /// owner.
    pub(in crate::distributed::remote_db) fn bench_park_live_lane(
        &self,
        lane: usize,
    ) -> BenchIdleLiveLane {
        let (entered, waiting) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        let parked = BenchIdleLiveLane(release);
        *self.state.reactor_pause[lane].lock() = Some((entered, resume));
        waiting.recv_timeout(self.timeout).unwrap();
        parked
    }

    /// Pause the next control turn of one lane after it publishes its hold.
    /// Returns the notice it sends and the release handle.
    pub(in crate::distributed::remote_db) fn bench_pause_control_turn(
        &self,
        node: usize,
        lane: usize,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let lanes = self.lanes[node].read();
        lanes[lane].control_turn.pause()
    }

    /// Whether one lane has published a control turn (it is inside, or about
    /// to take its driver for, a close, a drain or an eviction).
    pub(in crate::distributed::remote_db) fn bench_control_turn_held(
        &self,
        node: usize,
        lane: usize,
    ) -> bool {
        let lanes = self.lanes[node].read();
        lanes[lane].control_turn.held()
    }

    pub(in crate::distributed::remote_db) fn bench_install_owner_local(
        &self,
        node: &crate::distributed::tcp::StorageNode,
        position: VersionPosition,
    ) {
        let lanes = self.lanes[0].read();
        let mut driver = lanes[0].driver.lock();
        crate::distributed::tcp::live_read::tests::install_owner_local(
            driver.live_cache.as_mut().unwrap(),
            node,
            position,
        );
    }

    /// Register the fixture namespace of the permanent per-owner export that
    /// serves `position`, so the lane's `open_permanent` connects the owner's
    /// WAL file instead of a kernel controller. The lane must be parked so its
    /// cache is in the driver.
    pub(in crate::distributed::remote_db) fn bench_register_permanent_local(
        &self,
        node: usize,
        position: VersionPosition,
        path: &std::path::Path,
    ) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[node];
        let driver = lane.driver.lock();
        assert!(
            driver.live_cache.is_some(),
            "the parked lane owns its cache"
        );
        let client = lane.client.lock();
        crate::distributed::tcp::live_read::tests::register_permanent_local(
            &client, &position, path,
        );
        drop(client);
    }

    /// Install the owner's local WAL grant for `position` with a pooled
    /// controller lease and register its fixture namespace. The lane must be
    /// parked so its cache is in the driver.
    pub(in crate::distributed::remote_db) fn bench_install_owner_local_leased(
        &self,
        node: &crate::distributed::tcp::StorageNode,
        position: VersionPosition,
    ) -> bool {
        self.bench_install_owner_local_leased_on(
            node,
            0,
            position,
            crate::distributed::tcp::live_read::tests::OWNER_LOCAL_PIN,
        )
    }

    /// [`Self::bench_install_owner_local_leased`] on one lane of owner 0, with
    /// an explicit owner pin token: the inventory keeps one pin per token, so
    /// two lanes of one owner need two. The lane must be parked.
    pub(in crate::distributed::remote_db) fn bench_install_owner_local_leased_on(
        &self,
        node: &crate::distributed::tcp::StorageNode,
        lane: usize,
        position: VersionPosition,
        token: [u8; 16],
    ) -> bool {
        let lanes = self.lanes[0].read();
        let lane = &lanes[lane];
        let mut driver = lane.driver.lock();
        let client = lane.client.lock();
        let cache = driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache");
        crate::distributed::tcp::live_read::tests::install_owner_local_leased(
            cache, &client, node, position, token,
        )
    }

    /// Arm the next completion of the cached grant's inline queue as a short
    /// read of a controller the probe reports gone. The lane must be parked.
    pub(in crate::distributed::remote_db) fn bench_arm_inline_short_read_loss(
        &self,
        node: usize,
        position: &VersionPosition,
    ) -> bool {
        let lanes = self.lanes[0].read();
        let lane = &lanes[node];
        let mut driver = lane.driver.lock();
        let cache = driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache");
        crate::distributed::tcp::live_read::tests::arm_inline_short_read_loss(cache, position)
    }

    /// Arm the next grant this lane opens so its read completes short, with
    /// `lost` as the controller probe's verdict.
    pub(in crate::distributed::remote_db) fn bench_arm_short_read_after_open(
        &self,
        node: usize,
        lost: bool,
    ) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[node];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .arm_short_read_after_open(lost);
    }

    /// Hold the completion of the given inline request ids in the cached
    /// grant's ring, so a test can observe an outstanding flight with no CQE
    /// harvested. The lane must be parked so its cache is in the driver.
    pub(in crate::distributed::remote_db) fn bench_hold_inline_completions(&self, ids: &[u64]) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .hold_inline_completions(ids);
    }

    /// The id the next inline submission of lane 0 takes.
    pub(in crate::distributed::remote_db) fn bench_next_inline_id(&self) -> u64 {
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .next_inline_id()
    }

    /// Release completions held by `bench_hold_inline_completions` and wake
    /// the lane, so a leader sleeping on the ring event observes the release.
    /// A held completion was already retired in the kernel, so the release
    /// itself makes no descriptor readable.
    pub(in crate::distributed::remote_db) fn bench_release_inline_held(&self) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .release_inline_held();
    }

    /// Park the next inline waiter that claims the follower role, after the
    /// driver lock is released. Returns (entered, resume). The epoch of the
    /// role claim is taken before this point.
    pub(in crate::distributed::remote_db) fn bench_pause_inline_follower(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, parked) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.state.inline_follower_pause.lock() = Some((entered, released));
        (parked, resume)
    }

    /// Override the follower wake slice of lane 0's cache.
    pub(in crate::distributed::remote_db) fn bench_set_inline_wake_slice(&self, slice: Duration) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .set_inline_wake_slice(Some(slice));
    }

    /// Arm a submission barrier for the next inline flights of lane 0, so a
    /// test can hold exactly `count` flights in flight at once. The lane must
    /// be parked so its cache is in the driver.
    pub(in crate::distributed::remote_db) fn bench_arm_inline_barrier(
        &self,
        count: usize,
    ) -> std::sync::Arc<std::sync::Barrier> {
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(count));
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .set_inline_submit_barrier(Some(std::sync::Arc::clone(&barrier)));
        barrier
    }
}

impl ReadService {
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
        // A lane in a control turn can keep its driver for the controller
        // teardown bound. Decline before touching the owner registry when no
        // lane of this owner is free: a caller that waited there would hold a
        // lock every other read of the owner needs, for the whole hold.
        let Some(lanes) = self.lanes.get(node) else {
            return Err(LocalDbError::new("read reactor stopped"));
        };
        {
            // Acquire: pair with the Release store of the holder's guard.
            let lanes = lanes.read();
            if !lanes.is_empty() && lanes.iter().all(|lane| lane.control_turn.held()) {
                return fallback(
                    |d| &d.live_inline_fallback_busy,
                    "live_inline_fallback_busy",
                );
            }
        }
        let Some(registry) = self.state.flights.get(node) else {
            return Err(LocalDbError::new("read reactor stopped"));
        };
        let mut flights = registry.lock();
        if flights.find(node, position).is_some() {
            return fallback(
                |d| &d.live_inline_fallback_coalesced,
                "live_inline_fallback_coalesced",
            );
        }
        let Some(slot) = flights.available_slot(&self.state.flight_ready) else {
            return fallback(
                |d| &d.live_inline_fallback_credit,
                "live_inline_fallback_credit",
            );
        };
        if !flights.reserve_entries(1, &self.state.flight_ready) {
            return fallback(
                |d| &d.live_inline_fallback_credit,
                "live_inline_fallback_credit",
            );
        }
        let (lane, reservation, lane_credit, admission, inline_count) = {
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
            let lanes = lane_set.read();
            // Relaxed: round robin is only a fairness hint, not ownership.
            let next = self.next[node].fetch_add(1, Ordering::Relaxed);
            let limit = self.state.max_inline_reads_per_lane;
            let mut selected = None;
            for offset in 0..lanes.len() {
                let lane = &lanes[next.wrapping_add(offset) % lanes.len()];
                // A lane in a control turn would block this caller on a driver
                // its hold can keep for the whole teardown bound: try the next
                // lane. Acquire, as in the pre-registry check.
                if lane.control_turn.held() {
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
                selected = Some((lane.clone(), inline_count));
                break;
            }
            drop(lanes);
            let Some((lane, inline_count)) = selected else {
                return fallback(
                    |d| &d.live_inline_fallback_busy,
                    "live_inline_fallback_busy",
                );
            };
            // Both guards exist before any refusal can return, so every early
            // exit releases the lane's reservation and outstanding count.
            let reservation = InlineLaneReservation(lane.scheduling.clone());
            let lane_credit = LaneCredit {
                outstanding: lane.outstanding.clone(),
                work: None,
            };
            let Some(admission) = self
                .state
                .reserve(1, bytes, self.max_requests, self.max_bytes())
            else {
                return fallback(
                    |d| &d.live_inline_fallback_credit,
                    "live_inline_fallback_credit",
                );
            };
            // SeqCst: the reverse of the pause handshake; a reservation that
            // lands after the flag is set is refused and released on drop.
            if self.state.admission_paused.load(Ordering::SeqCst) {
                return fallback(
                    |d| &d.live_inline_fallback_paused,
                    "live_inline_fallback_paused",
                );
            }
            if self.failed() || self.state.stopped.load(Ordering::Acquire) {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            (lane, reservation, lane_credit, admission, inline_count)
        };
        // Re-check under the registry: a control turn can start between the
        // selection above and this lock, and waiting for it here would hold
        // the owner's registry for its whole duration. Acquire, as before.
        if lane.control_turn.held() {
            return fallback(
                |d| &d.live_inline_fallback_busy,
                "live_inline_fallback_busy",
            );
        }
        // Relaxed: operator counters; the value is the deepest concurrent
        // inline occupancy this lane served.
        for diagnostics in [
            &self.state.diagnostics,
            &self.state.owner_diagnostics[node].1,
        ] {
            diagnostics
                .live_inline_max_per_lane
                .fetch_max(inline_count as u64, Ordering::Relaxed);
        }
        // Lane work and inline flights are exclusive, so only another inline
        // caller can hold the driver lock, and only across a short
        // submission or a drain. The client lock is not taken at all: the
        // counters and the transport timeout were captured at lane build.
        let mut driver = lane.driver.lock();
        let Some(cache) = driver.live_cache.as_mut() else {
            return fallback(
                |d| &d.live_inline_fallback_busy,
                "live_inline_fallback_busy",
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
            positions: vec![*position],
            slot,
            inline: true,
            completion: FlightCompletion::new(),
            // The cache owns the deadline; this mirror reports it to waiters.
            io_deadline: Mutex::new(Some(io_deadline)),
            // Published only now: every earlier refusal refunded the
            // reservation silently, so it could not signal progress.
            _credit: admission.into_credit(),
        });
        flights.insert(&flight);
        // No I/O under the registry lock: the flight is visible to a second
        // reader of the same position, which then declines at `find`.
        drop(flights);
        let begun = cache.begin_inline(position, io_deadline, trace);
        drop(driver);
        let handle = match begun {
            Ok(handle) => handle,
            Err(error) => {
                let mut flights = registry.lock();
                flights.clear_slot(slot);
                drop(flights);
                drop(flight);
                drop(lane_credit);
                drop(reservation);
                return match error {
                    InlineBeginError::Busy => fallback(
                        |d| &d.live_inline_fallback_busy,
                        "live_inline_fallback_busy",
                    ),
                    InlineBeginError::Grant => fallback(
                        |d| &d.live_inline_fallback_grant,
                        "live_inline_fallback_grant",
                    ),
                    InlineBeginError::Credit => fallback(
                        |d| &d.live_inline_fallback_credit,
                        "live_inline_fallback_credit",
                    ),
                    InlineBeginError::Io(error)
                        if error.kind() == std::io::ErrorKind::ConnectionAborted =>
                    {
                        self.live_inline_fallback(
                            node,
                            |d| &d.live_inline_fallback_grant,
                            "live_inline_fallback_controller_lost",
                            trace,
                        )
                    }
                    InlineBeginError::Io(error) => {
                        // The I/O was attempted: it is an inline read even
                        // when the submission deadline had already passed.
                        self.record_inline_route(node, slot, lane.index, trace);
                        self.inline_transport_error(node, error)
                    }
                };
            }
        };
        self.record_inline_route(node, slot, lane.index, trace);
        self.state.flight_ready[slot].begin();
        // Poison wakes this flight through the fixed slot array. The previous
        // owner cleared its entry; install this one before any wait.
        *self.state.inline_wakers[slot].lock() = Arc::downgrade(&handle.flight);
        #[cfg(test)]
        if let Some((entered, resume)) = self.state.inline_pause.lock().take() {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        #[cfg(test)]
        if let Some(barrier) = handle.barrier.clone() {
            barrier.wait();
        }
        let _poison = PoisonOnPanic(&self.state);
        let sampled = self.state.diagnostics.select();
        let started = sampled.then(Instant::now);
        let result = self.wait_inline_flight(&lane, node, &handle, counters.as_ref(), trace);
        if let Some(started) = started {
            let ns = elapsed(started);
            for diagnostics in [
                &self.state.diagnostics,
                &self.state.owner_diagnostics[node].1,
            ] {
                diagnostics.inline_complete(ns);
                // Relaxed: live timing annotations are statistics, not handoff.
                diagnostics.nvme_completed.fetch_add(1, Ordering::Relaxed);
                diagnostics.nvme_flight_ns.fetch_add(ns, Ordering::Relaxed);
                diagnostics
                    .nvme_flight_count
                    .fetch_add(1, Ordering::Relaxed);
                diagnostics
                    .nvme_flight_max_ns
                    .fetch_max(ns, Ordering::Relaxed);
                if result.is_err() {
                    diagnostics.errors.fetch_add(1, Ordering::Relaxed);
                    diagnostics
                        .failed_owner_profile_not_applicable
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        #[cfg(test)]
        if let Some((entered, resume)) = self.state.inline_retirement_pause.lock().take() {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        // Lane work never joins this flight (`FlightRegistry::find_lane`), and
        // every upgrade of the registry's weak flight happens under this lock,
        // so the producer is the flight's only consumer here. Hold the lock
        // through the lane release: a caller that misses the unregistered
        // flight must observe a released lane, not transient backpressure from
        // this producer's retired I/O.
        *self.state.inline_wakers[slot].lock() = Weak::new();
        let mut flights = registry.lock();
        flights.clear_slot(slot);
        if let Some(trace) = trace {
            trace.event(if result.is_err() {
                "flight_error"
            } else {
                "flight_completed"
            });
        }
        drop(lane_credit);
        drop(reservation);
        drop(flights);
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
            Err(error) => self.inline_transport_error(node, error),
        }
    }

    /// Count one inline route and record its flight. An I/O attempt counts
    /// even when its submission deadline had already passed.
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
                None,
                None,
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
            if self.failed() || self.state.stopped.load(Ordering::Acquire) {
                local_error = Some(crate::distributed::tcp::TcpError::with_kind(
                    std::io::ErrorKind::Other,
                    "read authority is poisoned or closed",
                ));
                break;
            }
            let mut driver = lane.driver.lock();
            let Some(cache) = driver.live_cache.as_mut() else {
                // The lane worker owns the cache for one control turn and
                // restores it when no flight is active. Wait for it instead
                // of failing a live flight; the caller's deadline still
                // bounds this wait.
                drop(driver);
                if Instant::now() >= handle.deadline {
                    break;
                }
                std::thread::yield_now();
                continue;
            };
            // A wake that spent itself on the role or authority recheck must
            // not leave the eventfd readable and spin this loop.
            cache.drain_inline_waker();
            if handle.flight.is_done() {
                break;
            }
            let now = Instant::now();
            if now >= handle.deadline {
                break;
            }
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
                    // Sample the epoch under the driver lock. A leader hands
                    // its turn to this flight and wakes it under the same
                    // lock, so a waiter that carries this value never sleeps
                    // through a handoff that has already happened.
                    let observed = handle.flight.wake_epoch();
                    let bound = cache.inline_wait_bound(handle, now);
                    let until = (now + bound).min(handle.deadline);
                    drop(driver);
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
                    // driver so another reader can still submit while the
                    // leader is parked; leadership stays with this flight.
                    #[cfg(test)]
                    if let Some((entered, resume)) = self.state.inline_leader_pause.lock().take() {
                        drop(driver);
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
                    let bound = cache.inline_wait_bound(handle, now);
                    if cache.inline_grant_polled(handle) {
                        // A polled ring has no completion eventfd. Spin in
                        // this loop: each iteration reacquires the driver for
                        // one non-blocking progress call, so another inline
                        // caller can submit or reap between attempts instead
                        // of waiting behind a 10 ms in-lock spin.
                        drop(driver);
                        std::hint::spin_loop();
                    } else {
                        let Some(fd) = cache.inline_grant_fd(handle) else {
                            local_error = Some(crate::distributed::tcp::TcpError::with_kind(
                                std::io::ErrorKind::Other,
                                "inline live grant disappeared",
                            ));
                            break;
                        };
                        let waker = cache.inline_waker_fd();
                        drop(driver);
                        if let Err(error) =
                            crate::distributed::tcp::live_read::inline_wait_ready(fd, waker, bound)
                        {
                            local_error = Some(error);
                            break;
                        }
                    }
                }
            }
        }
        let (result, handed) = {
            let mut driver = lane.driver.lock();
            match driver.live_cache.as_mut() {
                Some(cache) => cache.finish_inline(handle),
                None => (None, false),
            }
        };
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
