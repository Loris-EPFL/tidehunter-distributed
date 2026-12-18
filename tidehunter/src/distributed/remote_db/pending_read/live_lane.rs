//! Live NVMe-oF lane worker: many requests in flight per lane.
//!
//! Owner: the worker and an idle scalar caller borrow `LiveReadCache` under
//! the lane's existing driver mutex, then its client mutex. The worker alone
//! moves an active cache out while sleeping; outstanding flight credits keep
//! callers out until it restores the cache. Both locks are free during sleep.
//! Input: a bounded `sync_channel` of `max_requests`; every entry holds a
//! global flight credit. The caller offers into it directly and the owner
//! reactor retries what a full inbox refused, so the reactor is not in the
//! admission path of an unloaded lane.
//! Exit: however the worker stops, it closes its inbox and completes every
//! request it holds or that is still in the channel, so no caller is left
//! waiting for it (`LaneInbox::close`). Only submitted device I/O has a
//! deadline; time in the inbox or parked for grant credit never expires.
//! A stop wakes an idle worker through its inbox (`LiveLaneCommand::Wake`),
//! so shutdown never waits for the grant-release timeout.
//!
//! Requests are admitted in arrival order while the cache has room, finish in
//! any order, and each caller reads its own result slot, so per-caller result
//! order does not depend on completion order. The thread blocks on the channel
//! only when nothing is queued and nothing is in flight. With requests in
//! flight it waits in `LiveReadCache::wait`: an interrupt ring sleeps in
//! `poll(2)` for CQ readiness or the waker; a polled ring reaps in a bounded
//! IOPOLL spin because its CQEs post only inside an `io_uring_enter`.
use super::*;
use crate::distributed::tcp::live_read::{
    LiveReadDone, LiveReadRequest, LiveReadSubmitError, LiveReadToken, LiveReadWaker,
};
use crate::lock_metrics::{self, LockClass};
use std::sync::OnceLock;

/// Pre-park spin before a blocking inbox receive.
///
/// `std::sync::mpsc::recv_timeout` parks immediately even when the sender
/// already queued a message: the measured wake p50 is about 4 µs, while a
/// `try_recv` hit is about 0.45 µs. A short bounded spin turns the common
/// "offer then sleep" race into a `try_recv`; the chunk counter keeps the
/// elapsed clock off the hot loop (same shape as `LEASED_WAIT_SPIN_CHUNK` in
/// `tcp/live_client.rs`).
const INBOX_SPIN_BUDGET: Duration = Duration::from_micros(1);
const INBOX_SPIN_CHUNK: u32 = 64;

/// Idle time after which cached file grants are released.
pub(super) const IDLE_GRANT_RELEASE: Duration = Duration::from_secs(1);
/// Longest sleep with requests in flight; the cache also stops at retry times.
const MAX_POLL_WAIT: Duration = Duration::from_secs(1);
/// How often the worker rechecks that inline flights released the lane. Lane
/// work cannot be admitted while an inline flight runs, so this wait delays
/// only control work, never a queued lane read.
const INLINE_HOLD_POLL: Duration = Duration::from_micros(100);
/// Longest a stopping worker keeps the cache reachable for inline callers.
/// Their own deadline or the poison wake bounds them well below it; a caller
/// that never retires is a fail-stop, because dropping the cache would free
/// DMA it still owns.
const INLINE_SHUTDOWN_BOUND: Duration = Duration::from_secs(35);

/// The waker a producer uses after queueing a request on this lane.
pub(super) type LaneWaker = Arc<OnceLock<LiveReadWaker>>;

/// Set in a lane's `depth` once its worker takes no more requests. The rest
/// of `depth` counts requests a producer (a caller offering directly, or the
/// owner reactor) has counted and not yet uncounted or handed to the worker.
/// Producers update `depth` with read-modify-writes, so the atomic's
/// modification order puts each count either before the close (the worker
/// waits for that request) or after it (the producer sees this bit and fails
/// the request itself).
pub(super) const LANE_CLOSED: usize = 1 << (usize::BITS - 1);
/// How long a closing worker waits for one racing request at a time.
const CLOSE_POLL: Duration = Duration::from_micros(100);

struct LaneInbox<'a> {
    state: &'a State,
    receiver: mpsc::Receiver<LiveLaneCommand>,
    depth: Arc<AtomicUsize>,
    /// Received, not yet admitted by the cache, oldest first. Bounded by
    /// `max_requests`: each request holds a global flight credit.
    waiting: VecDeque<Request>,
    flying: HashMap<LiveReadToken, Request>,
    #[cfg(test)]
    drains: Vec<mpsc::SyncSender<Result<(), String>>>,
    evictions: Vec<Arc<RetirementEviction>>,
    done: Vec<LiveReadDone>,
    disconnected: bool,
    release_pin: bool,
}
impl LaneInbox<'_> {
    fn intake(&mut self, command: LiveLaneCommand) {
        match command {
            LiveLaneCommand::Request(request) => {
                self.depth.fetch_sub(1, Ordering::Relaxed);
                if let Some(trace) = &request.trace {
                    trace.event("live_worker_dequeued");
                }
                if self.state.failed.load(Ordering::Acquire) {
                    request.complete_nvme(Err(LocalDbError::new("read authority is poisoned")));
                } else {
                    self.waiting.push_back(request);
                }
            }
            #[cfg(test)]
            LiveLaneCommand::Drain(reply) => self.drains.push(reply),
            LiveLaneCommand::EvictRetirement(request) => self.evictions.push(request),
            // A stop wake carries nothing: the loop rechecks the authority
            // state before it waits again.
            LiveLaneCommand::Wake => {}
            LiveLaneCommand::ReleasePin => self.release_pin = true,
        }
    }
    /// Take what is already queued without waiting; at most one channel's worth.
    fn drain_channel(&mut self, bound: usize) {
        for _ in 0..bound {
            match self.receiver.try_recv() {
                Ok(command) => self.intake(command),
                Err(mpsc::TryRecvError::Empty) => return,
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.disconnected = true;
                    return;
                }
            }
        }
    }
    /// Wait up to `timeout` for the next command. Returns false on timeout.
    ///
    /// A bounded non-blocking spin runs first: an offer that races the wait
    /// is then received without paying the park/wake round trip. Only after
    /// the budget expires does this call park for the remaining time.
    fn wait_one(&mut self, timeout: Duration) -> bool {
        let started = Instant::now();
        let mut spins = 0u32;
        loop {
            match self.receiver.try_recv() {
                Ok(command) => {
                    #[cfg(test)]
                    self.state.idle_spin_hits.fetch_add(1, Ordering::Relaxed);
                    self.intake(command);
                    return true;
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.disconnected = true;
                    return true;
                }
                Err(mpsc::TryRecvError::Empty) => {}
            }
            if spins == INBOX_SPIN_CHUNK {
                if started.elapsed() >= INBOX_SPIN_BUDGET {
                    break;
                }
                spins = 0;
            }
            spins += 1;
            std::hint::spin_loop();
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        #[cfg(test)]
        self.state.idle_parks.fetch_add(1, Ordering::Relaxed);
        match self.receiver.recv_timeout(remaining) {
            Ok(command) => {
                self.intake(command);
                true
            }
            Err(mpsc::RecvTimeoutError::Timeout) => false,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                self.disconnected = true;
                true
            }
        }
    }
    /// Complete every request the cache returned. Returns whether any did.
    ///
    /// One poll can complete several flights. Publish every result first, then
    /// retire the whole batch with one wake per distinct caller collection and
    /// one admission wake. A result is published before the batch wakes, so
    /// batching never delays a deadline.
    fn deliver(&mut self) -> bool {
        if self.done.is_empty() {
            return false;
        }
        let mut signals = SmallVec::new();
        for finished in self.done.drain(..) {
            let Some(request) = self.flying.remove(&finished.token) else {
                // A token the cache returned that this lane never admitted.
                self.state.poison();
                continue;
            };
            if finished.retries > 0 {
                request
                    ._credit
                    .state
                    .note_read_retries(request.flight.node, finished.retries);
            }
            let slot = request.publish_completion(
                finished.result.map_err(super::transport_error),
                finished.open_controller_loss,
            );
            self.state.retire_flight(slot, &mut signals);
        }
        self.state.notify_completion_batch(signals);
        true
    }
    /// Fail every request still held: the lane is stopping.
    fn fail_all(&mut self, message: &str) {
        let state = self.state;
        let mut signals = SmallVec::new();
        let mut completed = 0u64;
        for (_, request) in self.flying.drain() {
            let slot = request.publish_completion(Err(LocalDbError::new(message)), false);
            state.retire_flight(slot, &mut signals);
            completed += 1;
        }
        for request in self.waiting.drain(..) {
            let slot = request.publish_completion(Err(LocalDbError::new(message)), false);
            state.retire_flight(slot, &mut signals);
            completed += 1;
        }
        // The lane exit path calls this even when it holds nothing. A batch
        // with no completed flight must not bump the counter or the
        // generation: that would inflate wake-ups per completion.
        if completed != 0 {
            state.notify_completion_batch(signals);
        }
    }
    /// Fail the requests not yet submitted; they own no device I/O.
    fn fail_waiting(&mut self, message: &str) {
        let state = self.state;
        let mut signals = SmallVec::new();
        let mut completed = 0u64;
        for request in self.waiting.drain(..) {
            let slot = request.publish_completion(Err(LocalDbError::new(message)), false);
            state.retire_flight(slot, &mut signals);
            completed += 1;
        }
        if completed != 0 {
            state.notify_completion_batch(signals);
        }
    }
    /// Stop taking requests and complete every request already counted.
    ///
    /// A count that precedes the close belongs to a producer (a caller or the
    /// owner reactor) that has not yet sent or uncounted that request. Its
    /// next, non-blocking step either sends the request, which is received
    /// here, or finds the inbox full and uncounts it, so the wait is bounded
    /// by that step. Each received
    /// request is completed by `intake` (poisoned) or queued in `waiting` for
    /// `fail_waiting`. Drain commands left in the channel are dropped with it, as
    /// before; their callers see the reply channel close.
    fn close(&mut self) {
        // Relaxed: see `LANE_CLOSED`; only the modification order matters.
        self.depth.fetch_or(LANE_CLOSED, Ordering::Relaxed);
        while !self.disconnected && self.depth.load(Ordering::Relaxed) & !LANE_CLOSED != 0 {
            self.wait_one(CLOSE_POLL);
        }
    }
}

impl Drop for LaneInbox<'_> {
    /// Every exit path, including early returns and unwinding, completes the
    /// requests the worker holds or could still receive.
    fn drop(&mut self) {
        self.close();
        self.fail_all("live read lane stopped");
    }
}

/// Create and publish one lane's read waker before any caller can reach the
/// lane.
///
/// This is the lane's startup cache turn. `ReadService::from_clients` runs it
/// on the constructing thread while the lane is still private, so it cannot
/// race an inline probe for the lending slot. It never builds a cache: the
/// lane's one cache exists from construction, and this turn takes that cache
/// and returns it to the slot.
pub(super) fn start(lane: &Lane) -> Result<(), crate::distributed::tcp::TcpError> {
    let mut owner = CacheOwner::acquire(lane);
    let Some(cache) = owner.cache() else {
        return Err(crate::distributed::tcp::TcpError::with_kind(
            std::io::ErrorKind::Other,
            "live read lane cache missing at start",
        ));
    };
    let waker = cache.waker()?;
    // A repeated start (tests call it on an open lane) keeps the first waker.
    let _ = lane.inbox.waker.set(waker);
    Ok(())
}

/// Open this lane's live exports and pre-connect its subsystem grants before
/// the lane is published. Construction runs this synchronously, so the lane's
/// first inline probe cannot race a startup cache turn and finds a ready
/// cache in the lending slot.
pub(super) fn prefetch_live_exports(
    lane: &Lane,
    epoch: u64,
    state: &State,
) -> Result<(), crate::distributed::tcp::TcpError> {
    let mut owner = CacheOwner::acquire(lane);
    let mut client = lock_metrics::mutex_lock(LockClass::ReadClient, &lane.client);
    if !client.live_nvme_configured() {
        return Ok(());
    }
    // Current exports stay best-effort: a failure is counted and the lane
    // still serves current-generation reads.
    let exports = client.open_live_exports(epoch);
    if exports.is_err() {
        state
            .diagnostics
            .live_exports_prefetch_failures
            .fetch_add(1, Ordering::Relaxed);
    }
    // The archive open is the single barrier: no old-generation read may be
    // served before it succeeds, so its failure fails the open.
    if client.has_archive_plan() {
        client.open_live_archive(epoch)?;
    }
    if let Some(cache) = owner.cache() {
        let timeout = cache.lane_connect_timeout_ms();
        let deadline = Instant::now() + Duration::from_millis(timeout);
        if exports.is_ok() {
            cache.prefetch_current_grants(&mut client, epoch, deadline);
        }
        cache.prefetch_archive_grants(&mut client, epoch, deadline)?;
    }
    if exports.is_ok() {
        state
            .diagnostics
            .live_exports_prefetched
            .fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

pub(super) fn run(
    state: Arc<State>,
    lane: Lane,
    receiver: mpsc::Receiver<LiveLaneCommand>,
    depth: Arc<AtomicUsize>,
    epoch: u64,
    max_requests: usize,
) {
    let _poison = PoisonOnPanic(&state);
    // Built first so that its `Drop` completes queued requests on every exit,
    // including the early return below; it is dropped before `_poison`.
    let mut inbox = LaneInbox {
        state: &state,
        receiver,
        depth,
        waiting: VecDeque::new(),
        flying: HashMap::new(),
        #[cfg(test)]
        drains: Vec::new(),
        evictions: Vec::new(),
        done: Vec::new(),
        disconnected: false,
        release_pin: false,
    };
    #[cfg(test)]
    let node = lane.driver.lock().node;
    // The lane's startup prefetch ran in `from_clients`; the worker has no
    // startup turn and never creates a cache.
    // The lane worker's ring-owner token, kept across loop iterations that
    // still have flights in flight. It is returned to the lane whenever the
    // worker is idle or waiting on its inbox.
    let mut sleeping_owner: Option<CacheOwner<'_>> = None;
    let mut pin_pending = state.pin_read_lanes;
    'lane: loop {
        if inbox.waiting.is_empty() && inbox.flying.is_empty() {
            // `stopped`: the service's lanes and this worker's own lane keep
            // an inbox sender, so the channel never disconnects. A stopping
            // authority therefore sets this flag and sends one `Wake` per
            // lane (`stop_actor`), which interrupts this wait at once. A
            // stopped read is reported as closed whether or not it completed,
            // so failing at exit loses nothing.
            if inbox.disconnected
                || state.failed.load(Ordering::Acquire)
                || state.stopped.load(Ordering::Acquire)
            {
                break;
            }
            #[cfg(test)]
            state.idle_wait_enters.enter(lane.index);
            #[cfg(test)]
            state.idle_wait_enters.park(lane.index);
            let woken = inbox.wait_one(IDLE_GRANT_RELEASE);
            #[cfg(test)]
            state.idle_wait_enters.unpark(lane.index);
            if !woken && !lane.scheduling.has_inline() {
                // Release: publish the hold before the cache is taken, so a
                // caller of this owner declines the inline route on this lane
                // instead of queueing behind the grant close.
                let _control = lane.control_turn.enter();
                if let Some(mut owner) = CacheOwner::try_acquire(&lane) {
                    // An inline flight admitted between the idle check above
                    // and this turn reaps its own completion through the
                    // cache. Closing here would strand that completion until
                    // the worker returned the cache, which is the whole read
                    // deadline. Return it and retry the close on the next idle
                    // interval, after the flight retires.
                    if lane.scheduling.has_inline() {
                        drop(owner);
                        continue;
                    }
                    let Some(cache) = owner.cache() else {
                        continue;
                    };
                    // Past the reuse window, give up the pins no grant serves
                    // too: an idle lane must not defer the owner's retirement
                    // or terminal authority without bound. The window restarts
                    // at every admitted read, inline ones included.
                    let release = cache.pin_idle_due();
                    let mut client = lock_metrics::mutex_lock(LockClass::ReadClient, &lane.client);
                    let closed = cache.close(&mut client);
                    if closed.is_ok() && release {
                        // A release failure is ambiguous, not a broken lane:
                        // the token stays queued for the next release and the
                        // owning session releases it at close. Poisoning here
                        // would turn one owner-side release error into a dead
                        // read authority for every later read.
                        let _ = cache.release_pins(&mut client);
                        // One release per window, not on every idle tick.
                        cache.start_pin_window();
                    }
                    drop(client);
                    drop(owner);
                    if closed.is_err() {
                        state.poison();
                    }
                }
                // If an inline turn owns the cache, skip this close: the next
                // idle interval retries it after that turn returns the buffer
                // and their flights retire.
            }
        }
        #[cfg(test)]
        if let Some((entered, resume)) = state.reactor_pause[lane.index].lock().take() {
            // Reuse the per-lane test hook before taking the cache.
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        let fresh = sleeping_owner.is_none();
        // An inline flight keeps the cache for its own turns. Taking it out
        // would strand that flight's CQEs, so wait for the flights to retire;
        // lane admission is already refused meanwhile.
        if fresh && lane.scheduling.has_inline() {
            while lane.scheduling.has_inline()
                && !state.failed.load(Ordering::Acquire)
                && !state.stopped.load(Ordering::Acquire)
            {
                thread::sleep(INLINE_HOLD_POLL);
            }
            continue;
        }
        let mut owner = match sleeping_owner.take() {
            Some(owner) => owner,
            None => CacheOwner::acquire(&lane),
        };
        if fresh && lane.scheduling.has_inline() {
            // A flight was admitted while this worker waited for the cache:
            // give it back and let that flight finish its turns.
            drop(owner);
            while lane.scheduling.has_inline()
                && !state.failed.load(Ordering::Acquire)
                && !state.stopped.load(Ordering::Acquire)
            {
                thread::sleep(INLINE_HOLD_POLL);
            }
            continue;
        }
        let pin_device;
        let mut poll_error = None;
        let mut delivered = false;
        let mut in_flight = 0;
        {
            let Some(cache) = owner.cache() else {
                // The worker owns the cache here; a missing cache is an
                // invariant break, not an I/O failure.
                super::super::record_first_failure(
                    &state.first_failure,
                    None,
                    None,
                    "live_read_cache_missing",
                    &"live lane cache missing while the worker still owns it",
                );
                state.poison();
                break 'lane;
            };
            inbox.drain_channel(max_requests);
            let lane_release = std::mem::take(&mut inbox.release_pin);
            let global_release = cache.owner_pins().release_requested();
            if (lane_release || global_release) && cache.release_one_idle_slot(None) {
                let _ = cache.owner_pins().take_release_request();
            }
            #[cfg(test)]
            {
                if !inbox.drains.is_empty() {
                    let mut client = lane.client.lock();
                    // A test drains to stop the lanes for a reopen or a
                    // retirement, exactly as `ReadService::stop` does: the
                    // retained lane pins must go too, or the owner's Seal
                    // refuses while they exist.
                    let result = cache
                        .shutdown(&mut client, epoch, &mut inbox.done)
                        .map_err(|error| error.to_string());
                    drop(client);
                    if result.is_err() {
                        state.poison();
                    }
                    inbox.deliver();
                    for reply in inbox.drains.drain(..) {
                        // Release: CQ retirement, grant close and pin release
                        // precede drain completion.
                        state.live_drains.fetch_sub(1, Ordering::Release);
                        let _ = reply.send(result.clone());
                    }
                }
            }
            if !inbox.evictions.is_empty() {
                let mut client = lane.client.lock();
                for request in inbox.evictions.drain(..) {
                    let released = cache
                        .evict_retirement_files(&mut client, request.generation, &request.files)
                        .unwrap_or(false);
                    let _ = request.reply.try_send(released);
                }
            }
            let mut client = lock_metrics::mutex_lock(LockClass::ReadClient, &lane.client);
            // Queue every waiting request's SQEs, then let `poll` post the
            // whole lane batch in one ring enter instead of one per request.
            cache.set_defer_submissions(true);
            while let Some(mut request) = inbox.waiting.pop_front() {
                // Time spent in the inbox is not I/O time and never expires a
                // request: the cache bounds each member from its device submission.
                if state.failed.load(Ordering::Acquire) {
                    request.complete_nvme(Err(LocalDbError::new("read authority is poisoned")));
                    continue;
                }
                let live = LiveReadRequest {
                    positions: std::mem::take(&mut request.positions),
                    deadline: request.deadline,
                    trace: request.trace.clone(),
                };
                match cache.submit(&mut client, epoch, live) {
                    Ok(token) => {
                        if let Some(trace) = &request.trace {
                            trace.event("live_lane_admitted");
                        }
                        inbox.flying.insert(token, request);
                    }
                    Err(LiveReadSubmitError::Full(live)) => {
                        // The lane is at its request limit: keep order, retry after a poll.
                        request.positions = live.positions;
                        inbox.waiting.push_front(request);
                        break;
                    }
                }
            }
            cache.set_defer_submissions(false);
            // Harvest CQEs, start parked members, and collect requests that
            // failed admission (they come back from poll with their error).
            let polled = cache.poll(&mut client, epoch, &mut inbox.done);
            pin_device = if pin_pending {
                cache.namespace_device().map(|device| {
                    pin_pending = false;
                    ReadLanePlacement {
                        device,
                        counters: client.read_lane_pin_counters(),
                    }
                })
            } else {
                None
            };
            drop(client);
            if let Err(error) = polled {
                poll_error = Some(error);
            } else {
                delivered = inbox.deliver();
                // Callers time out against the device I/O each request has
                // outstanding, not against time its members wait for grant credit.
                for (token, request) in &mut inbox.flying {
                    request.set_io_deadline(cache.io_deadline(*token));
                }
                in_flight = cache.in_flight();
            }
        }
        if let Some(error) = poll_error {
            super::super::record_first_failure(
                &state.first_failure,
                None,
                None,
                "live_read_poll",
                &error,
            );
            state.poison();
            break 'lane;
        }
        if in_flight == 0 {
            drop(owner);
            pin_live_read_lane(pin_device, lane.index);
            if !inbox.waiting.is_empty() {
                inbox.wait_one(Duration::from_micros(100));
            }
            continue;
        }
        // Only active flights keep the ring-owner token. Their global credits
        // and lane outstanding count prevent inline admission.
        pin_live_read_lane(pin_device, lane.index);
        if !delivered {
            // Sleeps until a CQE is ready, the actor wakes us, or a deadline.
            let Some(cache) = owner.cache() else {
                super::super::record_first_failure(
                    &state.first_failure,
                    None,
                    None,
                    "live_read_cache_missing",
                    &"live lane cache missing while the worker still owns it",
                );
                state.poison();
                break 'lane;
            };
            if let Err(error) = cache.wait(MAX_POLL_WAIT) {
                // Shutdown below still drains every DMA buffer after a lost wake.
                super::super::record_first_failure(
                    &state.first_failure,
                    None,
                    None,
                    "live_read_wait",
                    &error,
                );
                state.poison();
                sleeping_owner = Some(owner);
                break 'lane;
            }
        }
        sleeping_owner = Some(owner);
    }
    // Fail queued and unsubmitted requests now, before the locks and the I/O
    // shutdown below; only submitted requests wait for that shutdown. The
    // inbox's `Drop` repeats this on the early returns.
    inbox.close();
    inbox.fail_waiting("live read lane stopped");
    // No new admission may race the final drain. Flights admitted before this
    // point still hold the lane; wait for them below.
    lane.scheduling.close_inline();
    // The final drain keeps the lane's control turn, so a caller of another
    // lane declines instead of queueing here. The cache must be reachable to
    // inline flights until they retire: give back anything this worker owns.
    let _control = lane.control_turn.enter();
    if lane.scheduling.has_inline() {
        drop(sleeping_owner.take());
        #[cfg(test)]
        state.worker_shutdown_waiting[node].store(true, Ordering::Release);
        let until = Instant::now() + INLINE_SHUTDOWN_BOUND;
        while lane.scheduling.has_inline() {
            if Instant::now() >= until {
                eprintln!(
                    "live read lane: inline flights did not retire within the shutdown bound"
                );
                // Never drop a ring that may still own DMA.
                std::process::abort();
            }
            thread::sleep(INLINE_HOLD_POLL);
        }
        #[cfg(test)]
        state.worker_shutdown_waiting[node].store(false, Ordering::Release);
    }
    let mut owner = match sleeping_owner.take() {
        Some(owner) => owner,
        None => CacheOwner::acquire(&lane),
    };
    let Some(cache) = owner.cache() else {
        super::super::record_first_failure(
            &state.first_failure,
            None,
            None,
            "live_read_cache_missing",
            &"live lane cache missing while the worker still owns it",
        );
        state.poison();
        return;
    };
    let mut client = lane.client.lock();
    if cache.shutdown(&mut client, epoch, &mut inbox.done).is_err() {
        state.poison();
    }
    let unreleased = cache.take_unreleased();
    // The lending slot is a leaf lock: returning the cache here never waits on
    // the client lock this worker already holds.
    drop(owner);
    // Poison publication never waits for idle connection pins. This existing
    // bounded lane worker retires them after dropping its I/O and grant leases.
    if state.failed.load(Ordering::Acquire)
        && let Err(error) = client.drain_poisoned_live_pool()
    {
        super::super::record_first_failure(
            &state.first_failure,
            None,
            None,
            "live_poison_pool_drain",
            &error,
        );
        eprintln!(
            "live poison controller cleanup failed; pins retained until the session closes: {error}"
        );
    }
    drop(client);
    inbox.deliver();
    inbox.fail_all("live read lane stopped");
    if !unreleased.is_empty() {
        // The client owns the control session, whose close releases its owner
        // pins. `ReadService::stop` drains this list, which drops the client;
        // until then the session stays open for a later release attempt.
        state
            .live_unreleased
            .lock()
            .push((Arc::clone(&lane.client), unreleased));
        state.poison();
    }
}

#[cfg(test)]
mod tests;
