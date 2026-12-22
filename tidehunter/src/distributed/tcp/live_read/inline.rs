//! The inline (exclusive-lane) read path.
//!
//! Split out of `live_read.rs` to hold that file under its length ratchet;
//! the methods stay inherent on `LiveReadCache` with unchanged visibility.

use super::*;
use crate::lock_metrics::{self, LockClass};
use minibytes::Bytes;

#[cfg(test)]
mod test_support;

/// One inline read failure. A lost controller is retried inside the same call;
/// every other class keeps its existing verdict and poisons the caller.
#[cfg(test)]
enum InlineFailure {
    Transient(TcpError),
    LostController(TcpError),
}

#[cfg(test)]
impl From<TcpError> for InlineFailure {
    fn from(error: TcpError) -> Self {
        Self::Transient(error)
    }
}

/// Whether this failed inline read lost its controller.
///
/// True only for a short namespace read, `EIO`/`EBADF` or the typed cause from
/// a grant whose pinned controller is verifiably not live. A live controller
/// keeps every one of those fatal. The grant is marked broken but **not**
/// poisoning, and its dead lease is evicted, so the lane retry opens a new
/// controller. A failed eviction keeps this verdict: the reconnect is still
/// possible, so a verifiably lost controller never becomes a media verdict.
#[allow(
    clippy::too_many_arguments,
    reason = "the lane context is four read-only handles captured at build time"
)]
fn inline_controller_lost(
    grant: &mut Grant,
    pool: Option<&Arc<LiveControllerPool>>,
    connect_timeout_ms: u64,
    counters: Option<&Arc<LiveNvmeCounters>>,
    error: &LiveIoError,
    deadline: Instant,
    trace: Option<&ReadTraceChild>,
    control_turn: Option<&super::ControlTurn>,
) -> bool {
    let LiveIoError::Io(error) = error else {
        return false;
    };
    if !read_controller_lost(error, deadline, || grant_controller_lost(grant)) {
        return false;
    }
    let Some(lease) = grant.lease.as_ref() else {
        return false;
    };
    // One String and no Arc clone: only the lost-controller error path.
    let nqn = lease.binding().nqn.clone();
    grant.broken = true;
    grant.lost = true;
    // Best effort: a failed teardown must not turn a verifiably lost controller
    // into a media verdict. The member is declined to the lane, whose retry
    // reconnects; the next connect reconciles an unconfirmed intent.
    if let Some(pool) = pool {
        let teardown = crate::distributed::tcp::controller_teardown_deadline(connect_timeout_ms);
        // Release: publish the hold before the teardown starts, so a caller on
        // another lane of this owner declines instead of queueing behind a
        // driver this eviction can keep for the whole teardown bound. The
        // guard clears it on every exit path, panic included.
        let _control = control_turn.map(super::ControlTurn::enter);
        let _ = pool.evict_lost(&nqn, teardown);
    }
    if let Some(counters) = counters {
        counters.record_read_controller_resume();
    }
    if let Some(trace) = trace {
        trace.event("live_member_requeued_lost_controller");
    }
    true
}

/// The exclusive-path wrapper: it reads the same lane context from the client.
#[cfg(test)]
fn inline_controller_lost_client(
    grant: &mut Grant,
    client: &Client,
    error: &LiveIoError,
    deadline: Instant,
    trace: Option<&ReadTraceChild>,
) -> bool {
    inline_controller_lost(
        grant,
        client.live_pool.as_ref(),
        client
            .live_config
            .as_ref()
            .map_or(0, |config| config.connect_timeout_ms),
        client.live_counters.as_ref(),
        error,
        deadline,
        trace,
        None,
    )
}

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl LiveReadCache {
    /// Only an exclusive idle lane may borrow its cached grant. No control
    /// exchange, controller setup, eviction or pin release runs on this path.
    #[cfg(test)]
    pub(crate) fn inline_ready(&self, position: &PhysicalValueAddress) -> bool {
        self.requests.is_empty()
            && !self.owner_pins.has_unreleased()
            && !self.owner_pins.session_lost()
            && self.grants.iter().all(|grant| grant.outstanding() == 0)
            && self.find_grant(position).is_some()
    }

    #[cfg(test)]
    pub(crate) fn inline_credit(&self, position: &PhysicalValueAddress) -> bool {
        let Some((index, _)) = self.find_grant(position) else {
            return false;
        };
        let grant = &self.grants[index];
        let offset = position.offset % grant.scope.file_bytes();
        let len = position.len as usize;
        if offset
            .checked_add(len as u64)
            .is_none_or(|end| end > grant.scope.file_bytes())
        {
            return false;
        }
        let Some(slot) = grant.scope.slot(position) else {
            return false;
        };
        let Some(io) = self.inline_io() else {
            return false;
        };
        let (slots, bytes) = io.credit();
        let ranges = [(offset, len)];
        io.plan_read_request_at(slot, &ranges)
            .is_ok_and(|plan| plan.slots() <= slots && plan.bytes() <= bytes)
    }

    /// Read one member under the lane's exclusive driver/client ownership.
    /// The cached grant retains the file pin through every terminal CQE,
    /// including deadline and wait failures.
    ///
    /// The caller poisons on any error **except** a retired-member failure,
    /// which is the one error a re-resolve repairs: it is returned kind-preserved
    /// as `NotFound` and becomes a typed eviction if the retry also fails
    /// (`pending_read::member_read_is_retired` is the single rule both sides
    /// use). Today no source on this path produces that kind — a cached grant
    /// reads an already-open namespace, so an unlinked inode stays readable, and
    /// lane failures arrive as I/O or loop errors — so the exemption is
    /// defensive, not a fix for an observed fail-stop.
    ///
    /// Why skipping the poison is safe. The ring owns the in-flight DMA buffer
    /// until the terminal CQE (deadline and wait failures included), and the
    /// cached grant's pin is released only after it. Poison is the read
    /// service's fail-stop, not the buffer-lifetime mechanism, so exempting a
    /// retired member can neither free nor reuse an in-flight buffer.
    ///
    /// The exemption stays bounded. A deadline is reported as `TimedOut` and
    /// never poisons: nothing was submitted or the terminal CQE retired, and
    /// the caller may retry the idempotent read. A ring failure is `Other` and
    /// still poisons. Today `NotFound` can only come from geometry/resolve or
    /// a completed reply; if a `NotFound` ever arrives from the I/O layer
    /// itself, narrow the exemption to the geometry and resolve stages.
    ///
    /// # Lost controller
    ///
    /// This path never sets up a controller. When the cached grant's controller
    /// was verifiably deleted, it evicts the dead lease, marks the grant broken
    /// without poisoning its subsystem, and returns a `ConnectionAborted`
    /// class. The caller declines the inline route, and the lane retries the
    /// idempotent read and reconnects inside its own budget. The decline is
    /// counted as a resume, never as a data-plane error: the read is not lost.
    #[cfg(test)]
    pub(crate) fn read_inline_cached(
        &mut self,
        client: &Client,
        position: &PhysicalValueAddress,
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Vec<Bytes>, TcpError> {
        match self.read_inline_cached_inner(client, position, deadline, trace) {
            Ok(bytes) => Ok(bytes),
            Err(InlineFailure::Transient(error)) => {
                if let Some(counters) = &client.live_counters {
                    counters.record_error();
                }
                Err(error)
            }
            // An intentional decline to the lane, which retries the idempotent
            // read: not a terminal error, and the caller never sees it as one.
            Err(InlineFailure::LostController(error)) => Err(TcpError::with_kind(
                std::io::ErrorKind::ConnectionAborted,
                error.to_string(),
            )),
        }
    }

    #[cfg(test)]
    fn read_inline_cached_inner(
        &mut self,
        client: &Client,
        position: &PhysicalValueAddress,
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Vec<Bytes>, InlineFailure> {
        self.sync_client_session(client);
        let (index, _) = self
            .find_grant(position)
            .ok_or_else(|| TcpError::new("inline live grant disappeared"))?;
        let config = client
            .live_config
            .as_ref()
            .ok_or_else(|| TcpError::new("live NVMe is not configured"))?;
        let deadline = deadline.min(Instant::now() + Duration::from_millis(config.io_timeout_ms));
        self.clock += 1;
        self.grants[index].last_used = self.clock;
        let (slot, ranges) = {
            let _validation =
                LiveReadTiming::start(&client.live_counters, LiveTimingStage::Validation);
            let scope = &self.grants[index].scope;
            let range = member_range(scope, position)?;
            (scope.slot(position), [range])
        };
        let slot = slot.ok_or_else(|| {
            InlineFailure::Transient(TcpError::new("inline live namespace not attached"))
        })?;
        let flight = self.next_flight;
        self.next_flight += 1;
        let _io = LiveReadTiming::start(&client.live_counters, LiveTimingStage::ReadIo);
        let result = {
            let Some(io) = self.inline_io_mut() else {
                return Err(InlineFailure::Transient(TcpError::new(
                    "inline ring unavailable",
                )));
            };
            match io.plan_read_request_at(slot, &ranges) {
                Ok(plan) => io.submit_planned_reads_traced_deferred(flight, plan, deadline, trace),
                Err(error) => Err(error),
            }
        };
        match result.map_err(live_error)? {
            LiveSubmitOutcome::Submitted => {}
            LiveSubmitOutcome::Full => {
                return Err(InlineFailure::Transient(TcpError::new(
                    "inline live credit disappeared",
                )));
            }
        }
        if let Some(counters) = &client.live_counters {
            counters.record_grant_hit();
            let operations = self.inline_io().map_or(0, ring_outstanding);
            counters.record_lane_inflight(1, operations as u64);
        }
        // Past the deadline, retain ownership until the terminal CQE.
        // LiveIo bounds both polled waits and terminal retirement.
        let bound = deadline + DRAIN_BOUND;
        #[cfg(test)]
        if let Some((entered, resume)) = self.inline_submitted_pause.take() {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        while Instant::now() < bound {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let timeout = if remaining.is_zero() {
                Duration::from_millis(100)
            } else {
                remaining
            };
            let Some(io) = self.inline_io_mut() else {
                return Err(InlineFailure::Transient(TcpError::new(
                    "inline ring unavailable",
                )));
            };
            let waited = io.wait(timeout);
            if let Err(error) = waited {
                let lost = inline_controller_lost_client(
                    &mut self.grants[index],
                    client,
                    &error,
                    deadline,
                    trace,
                );
                if !lost {
                    self.grants[index].broken = true;
                }
                let mapped = self.fail_inline_ring(error);
                return Err(if lost {
                    InlineFailure::LostController(mapped)
                } else {
                    InlineFailure::Transient(mapped)
                });
            }
            let progress = match self.inline_io_mut() {
                Some(io) => io.progress(),
                None => {
                    return Err(InlineFailure::Transient(TcpError::new(
                        "inline ring unavailable",
                    )));
                }
            };
            let completions = match progress {
                Ok(completions) => completions,
                Err(error) => {
                    let lost = inline_controller_lost_client(
                        &mut self.grants[index],
                        client,
                        &error,
                        deadline,
                        trace,
                    );
                    if !lost {
                        self.grants[index].broken = true;
                    }
                    let mapped = self.fail_inline_ring(error);
                    return Err(if lost {
                        InlineFailure::LostController(mapped)
                    } else {
                        InlineFailure::Transient(mapped)
                    });
                }
            };
            self.fold_stats(client.live_counters.as_deref());
            if let Some(completion) = completions.into_iter().next() {
                let _delivery = client
                    .live_counters
                    .as_ref()
                    .map(|counters| LiveReadTiming {
                        counters: counters.clone(),
                        stage: LiveTimingStage::Delivery,
                        started: completion.completed_at,
                    });
                if completion.id != flight {
                    return Err(InlineFailure::Transient(TcpError::new(
                        "unexpected inline live completion",
                    )));
                }
                let result = match completion.result {
                    Ok(result) => result,
                    Err(error) => {
                        let io_error = matches!(
                            error,
                            crate::distributed::nvmeof::live_io::LiveIoError::Io(_)
                        );
                        let lost = io_error
                            && inline_controller_lost_client(
                                &mut self.grants[index],
                                client,
                                &error,
                                deadline,
                                trace,
                            );
                        if io_error && !lost {
                            self.grants[index].broken = true;
                            let key = (
                                self.grants[index].scope.generation,
                                self.grants[index].scope.subsystem,
                            );
                            self.failed_subsystems.insert(key);
                        }
                        return Err(if lost {
                            InlineFailure::LostController(live_error(error))
                        } else {
                            InlineFailure::Transient(live_error(error))
                        });
                    }
                };
                let LiveIoResult::Reads(mut records) = result else {
                    return Err(InlineFailure::Transient(TcpError::new(
                        "unexpected live write completion",
                    )));
                };
                if records.len() != 1 {
                    return Err(InlineFailure::Transient(TcpError::new(
                        "live read count mismatch",
                    )));
                }
                let bytes = records.pop().ok_or_else(|| {
                    InlineFailure::Transient(TcpError::new("missing live read result"))
                })?;
                if let Some(trace) = trace {
                    trace.event("live_member_completed");
                }
                return Ok(vec![bytes]);
            }
        }
        self.grants[index].broken = true;
        let key = (
            self.grants[index].scope.generation,
            self.grants[index].scope.subsystem,
        );
        self.failed_subsystems.insert(key);
        let _ = self.fail_inline_ring(LiveIoError::Timeout);
        Err(InlineFailure::Transient(TcpError::new(
            "inline live read did not retire",
        )))
    }
}

// ---------------------------------------------------------------------------
// Multi-flight inline reads (A3).
//
// A lane admits up to `max_inline_reads_per_lane` inline flights, all on the
// same cached grant cache. Submission is a short critical section: reserve the
// ring's slots and bytes and push the SQE under the lane's driver lock, then
// release it. Completion uses one leader per grant: the leader drains every
// available CQE and routes each by its user_data to the owning flight's
// signal. A caller that is not the leader waits on its own flight signal. When
// a leader leaves with flights still pending it transfers leadership to one
// pending flight, so an outstanding CQE always has a reaper.
// ---------------------------------------------------------------------------

use std::sync::atomic::{AtomicBool, Ordering};

/// Why an inline flight could not start. Each variant maps to one existing
/// fallback counter, so the route stays observable.
#[derive(Debug)]
pub(crate) enum InlineBeginError {
    /// The cache is not in a state that can start inline I/O (lane work,
    /// unreleased pins, or a missing cache).
    Busy,
    /// No cached grant covers the position, or its geometry does not.
    Grant,
    /// The grant ring has no free SQE slot or byte credit.
    Credit,
    /// The submission itself failed. A `TimedOut` here is retry-safe.
    Io(TcpError),
}

/// Which role a waiter holds on its grant's reap turn.
pub(crate) enum InlineReapRole {
    Leader,
    Follower,
}

/// Inline request ids occupy the top half of the ring's id space, so they can
/// never collide with a lane request's `LiveReadToken` on a shared ring. A
/// timed-out inline read keeps its id until its CQE, and a lane request must
/// never inherit it.
const INLINE_REQUEST_BASE: u64 = 1 << 63;

/// The longest a waiter sleeps before it rechecks poison and leadership. A
/// poison has no direct reference to the flight signals, so waiters poll this
/// bound; it is a liveness floor, never a latency premise.
pub(crate) const INLINE_WAKE_SLICE: Duration = Duration::from_millis(10);

/// One caller's inline flight on a cached grant.
pub(crate) struct InlineFlight {
    id: u64,
    deadline: Instant,
    /// Member frames this one ring request returns.
    members: usize,
    /// Grants this flight reads from; retirement keeps every one until the
    /// flight's terminal CQE.
    grants: SmallVec<[u64; 4]>,
    done: AtomicBool,
    /// Bumped by a leadership handoff or a poison wake, so a waiter that
    /// rechecks its role never sleeps through the change.
    wake_epoch: std::sync::atomic::AtomicU64,
    /// Callers of this flight blocked in `poll(2)` on the lane eventfd. A wake
    /// writes the eventfd only when this count is nonzero: a waiter that is
    /// not in the poll rechecks the epoch before it sleeps again.
    poll_sleepers: std::sync::atomic::AtomicUsize,
    /// The lane's eventfd, so a wake also interrupts a leader blocked in
    /// `poll(2)` on the ring.
    waker: Option<LiveReadWaker>,
    /// Set once, right after the submitting `io_uring_enter` returns. The
    /// inline I/O stage ends when this flight's CQE is harvested.
    submitted: std::sync::OnceLock<Instant>,
    result: parking_lot::Mutex<Option<Result<Vec<Bytes>, TcpError>>>,
    signal: parking_lot::Mutex<()>,
    changed: parking_lot::Condvar,
}
impl InlineFlight {
    fn new(
        id: u64,
        deadline: Instant,
        waker: Option<LiveReadWaker>,
        members: usize,
        grants: SmallVec<[u64; 4]>,
    ) -> Self {
        Self {
            id,
            deadline,
            members,
            grants,
            done: AtomicBool::new(false),
            wake_epoch: std::sync::atomic::AtomicU64::new(0),
            poll_sleepers: std::sync::atomic::AtomicUsize::new(0),
            waker,
            submitted: std::sync::OnceLock::new(),
            result: parking_lot::Mutex::new(None),
            signal: parking_lot::Mutex::new(()),
            changed: parking_lot::Condvar::new(),
        }
    }
    pub(crate) fn id(&self) -> u64 {
        self.id
    }
    pub(crate) fn members(&self) -> usize {
        self.members
    }
    pub(crate) fn grants(&self) -> &[u64] {
        &self.grants
    }
    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }
    /// Publish one terminal result and wake the one owner.
    fn complete(&self, result: Result<Vec<Bytes>, TcpError>) {
        *self.result.lock() = Some(result);
        // Release: the result is written before the owner observes `done`.
        self.done.store(true, Ordering::Release);
        let _guard = lock_metrics::mutex_lock(LockClass::ReadInlineSignal, &self.signal);
        self.changed.notify_all();
    }
    pub(crate) fn is_done(&self) -> bool {
        // Acquire: pairs with `complete`'s Release store.
        self.done.load(Ordering::Acquire)
    }
    /// Wake the owner so it rechecks its reap role or the authority state.
    ///
    /// No lost wake-up: the sleeper raises [`Self::poll_sleepers`] (SeqCst)
    /// before its final epoch and result check, and this call publishes the
    /// epoch (SeqCst) before it reads that count (SeqCst). If the read misses
    /// the sleeper, the sleeper's later epoch load is ordered after this
    /// publish, so it observes the change and does not sleep. A sleeper this
    /// call does observe gets the eventfd write that ends its `poll(2)`.
    pub(crate) fn wake(&self) {
        // SeqCst: the publish that pairs with the sleeper's count and epoch
        // reads; see the method comment for the ordering argument.
        self.wake_epoch.fetch_add(1, Ordering::SeqCst);
        // SeqCst: read the sleeper count after publishing. A stale nonzero
        // value only costs one eventfd write.
        if self.poll_sleepers.load(Ordering::SeqCst) != 0
            && let Some(waker) = &self.waker
        {
            // A failed wake only costs one wait slice; the ring still drains.
            let _ = waker.wake();
        }
        let _guard = lock_metrics::mutex_lock(LockClass::ReadInlineSignal, &self.signal);
        self.changed.notify_all();
    }
    fn take(&self) -> Option<Result<Vec<Bytes>, TcpError>> {
        self.result.lock().take()
    }
    /// The wake counter, sampled under the lane driver lock at the role
    /// claim. A leader handoff wakes its successor under that lock, so a
    /// waiter that carries this value never sleeps through a handoff.
    pub(crate) fn wake_epoch(&self) -> u64 {
        // SeqCst: pairs with `wake`'s publish and its sleeper-count read.
        self.wake_epoch.load(Ordering::SeqCst)
    }
    /// Register this caller as about to block in `poll(2)` on the eventfd.
    /// It must be followed by the epoch and result checks and then the poll.
    pub(crate) fn begin_poll_wait(&self) {
        // SeqCst: see `wake`; this increment is the sleeper side of the
        // handshake.
        self.poll_sleepers.fetch_add(1, Ordering::SeqCst);
    }
    pub(crate) fn end_poll_wait(&self) {
        // SeqCst: a stale nonzero count only costs one extra eventfd write.
        self.poll_sleepers.fetch_sub(1, Ordering::SeqCst);
    }
    /// Record the instant the submitting `io_uring_enter` returned.
    pub(crate) fn mark_submitted(&self, at: Instant) {
        let _ = self.submitted.set(at);
    }
    /// The submission instant, when the request reached the ring.
    pub(crate) fn submitted_at(&self) -> Option<Instant> {
        self.submitted.get().copied()
    }
    /// Wait until the flight is done, the epoch moves away from `observed`, or
    /// `until` passes. False means the caller must recheck its role or the
    /// authority state; the flight may still be outstanding.
    pub(crate) fn wait_until_from(&self, until: Instant, observed: u64) -> bool {
        let mut guard = lock_metrics::mutex_lock_parking(LockClass::ReadInlineSignal, &self.signal);
        while !self.is_done() {
            // A role change or poison woke this flight: recheck, do not sleep.
            if self.wake_epoch() != observed {
                return false;
            }
            if Instant::now() >= until {
                return false;
            }
            let _ = self.changed.wait_until(&mut guard, until);
        }
        true
    }
}

/// Why one reap call did not produce its result.
pub(crate) enum InlineProgressError {
    /// The ring's progress call failed; the grant still needs classification.
    Ring(LiveIoError),
    /// A completed request failed and every flight already carries the
    /// mapped error.
    Flights(TcpError),
}

/// Per-grant reap turn and pending flights. Both are reached only under the
/// lane's driver lock, so no separate lock guards the map.
pub(crate) struct InlineGrant {
    /// At most one lane's K inline flights; K is 8 by default, so the common
    /// case adds no heap allocation beyond the flight itself.
    flights: SmallVec<[Arc<InlineFlight>; 8]>,
    leader: Option<u64>,
}
impl InlineGrant {
    pub(crate) fn new() -> Self {
        Self {
            flights: SmallVec::new(),
            leader: None,
        }
    }
    fn find(&self, id: u64) -> Option<&Arc<InlineFlight>> {
        self.flights.iter().find(|flight| flight.id == id)
    }
    fn remove(&mut self, id: u64) -> Option<Arc<InlineFlight>> {
        let index = self.flights.iter().position(|flight| flight.id == id)?;
        Some(self.flights.swap_remove(index))
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.flights.is_empty()
    }
    pub(crate) fn flights(&self) -> &[Arc<InlineFlight>] {
        &self.flights
    }
}

/// A started inline flight. The caller owns the `Arc`; the cache keeps one
/// strong reference in the grant until `finish_inline`.
pub(crate) struct InlineHandle {
    pub(crate) grant_index: usize,
    pub(crate) grant_id: u64,
    pub(crate) flight: Arc<InlineFlight>,
    pub(crate) deadline: Instant,
}

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl LiveReadCache {
    /// Record this lane's counters and transport timeout. Called once when the
    /// lane is built, so an inline submission needs neither the client lock
    /// nor a per-read clone.
    pub(crate) fn set_lane_context(
        &mut self,
        counters: Option<Arc<LiveNvmeCounters>>,
        io_timeout: Option<Duration>,
        pool: Option<Arc<LiveControllerPool>>,
        connect_timeout_ms: u64,
    ) -> Result<(), TcpError> {
        self.pool_wake = match &pool {
            Some(pool) => Some(pool.register_waiter().map_err(TcpError::component)?),
            None => None,
        };
        self.lane_counters = counters;
        self.lane_io_timeout = io_timeout;
        self.lane_pool = pool;
        self.lane_connect_timeout_ms = connect_timeout_ms;
        Ok(())
    }

    /// Share the lane's control hold, so a caller on another lane sees an
    /// inline leader's eviction and a worker's close or final drain.
    pub(crate) fn set_control_turn(&mut self, control_turn: super::ControlTurn) {
        self.control_turn = control_turn;
    }

    /// The ring inline flights use: the dedicated polled ring when the lane
    /// has one, otherwise the lane's shared ring (lane work and inline work are
    /// exclusive, so an interrupt ring is safe to share).
    pub(crate) fn inline_io(&self) -> Option<&LiveIo> {
        self.inline_ring.as_ref().or(self.ring.as_ref())
    }

    pub(crate) fn inline_io_mut(&mut self) -> Option<&mut LiveIo> {
        if self.inline_ring.is_some() {
            self.inline_ring.as_mut()
        } else {
            self.ring.as_mut()
        }
    }

    /// Counters captured at lane construction.
    pub(crate) fn lane_counters(&self) -> Option<&Arc<LiveNvmeCounters>> {
        self.lane_counters.as_ref()
    }

    /// Transport I/O timeout captured at lane construction.
    pub(crate) fn lane_io_timeout(&self) -> Option<Duration> {
        self.lane_io_timeout
    }

    pub(crate) fn lane_connect_timeout_ms(&self) -> u64 {
        self.lane_connect_timeout_ms
    }

    /// Test-only: the id the next inline submission takes.
    #[cfg(test)]
    pub(crate) fn next_inline_id(&self) -> u64 {
        INLINE_REQUEST_BASE | self.next_flight
    }

    /// Test-only: hold these inline request ids' completions in every cached
    /// grant ring. See `LiveIo::hold_completions`.
    #[cfg(test)]
    pub(crate) fn hold_inline_completions(&mut self, ids: &[u64]) {
        if let Some(io) = self.inline_io_mut() {
            io.hold_completions(ids);
        }
    }

    /// Test-only: release completions held by `hold_inline_completions` and
    /// wake the lane. The held completion retired in the kernel, so its
    /// release makes no descriptor readable; the wake makes a leader that is
    /// already sleeping on the ring observe it.
    #[cfg(test)]
    pub(crate) fn release_inline_held(&mut self) {
        if let Some(io) = self.inline_io_mut() {
            io.release_held();
        }
        if let Some(waker) = &self.waker {
            // A failed wake only costs one wait slice; the ring still drains.
            let _ = waker.wake();
        }
    }

    /// Start one inline flight on the cached grant that covers `position`.
    ///
    /// The ring credit check and the SQE push happen in one critical section,
    /// so two submitters cannot both observe the last credit and over-admit.
    pub(crate) fn begin_inline(
        &mut self,
        position: &PhysicalValueAddress,
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<InlineHandle, InlineBeginError> {
        if !self.requests.is_empty()
            || self.owner_pins.has_unreleased()
            || self.owner_pins.session_lost()
        {
            return Err(InlineBeginError::Busy);
        }
        let (index, _) = self.find_grant(position).ok_or(InlineBeginError::Grant)?;
        let scope = &self.grants[index].scope;
        let offset = position.offset % scope.file_bytes();
        let len = position.len as usize;
        if offset
            .checked_add(len as u64)
            .is_none_or(|end| end > scope.file_bytes())
        {
            return Err(InlineBeginError::Grant);
        }
        let slot = scope.slot(position).ok_or(InlineBeginError::Grant)?;
        // A position the grant does not cover is a decline, exactly as the
        // former charge check declined it: an inline read never poisons the
        // authority for a stale or foreign geometry.
        let ranges = match member_range(scope, position) {
            Ok(range) => [range],
            Err(_) => return Err(InlineBeginError::Credit),
        };
        let (slots, bytes) = self.inline_io().map_or((0, 0), LiveIo::credit);
        // One plan for the credit check and the submission: the ranges are
        // validated, merged and charged once.
        let plan = self
            .inline_io()
            .ok_or(InlineBeginError::Grant)?
            .plan_read_request_at(slot, &ranges);
        let plan = match plan {
            Ok(plan) if plan.slots() <= slots && plan.bytes() <= bytes => plan,
            _ => return Err(InlineBeginError::Credit),
        };
        let id = INLINE_REQUEST_BASE | self.next_flight;
        let next = self
            .next_flight
            .checked_add(1)
            .ok_or(InlineBeginError::Busy)?;
        let grant_id = self.grants[index].id;
        let flight = Arc::new(InlineFlight::new(
            id,
            deadline,
            self.waker.clone(),
            1,
            smallvec::smallvec![grant_id],
        ));
        // Register before submission: this ring may be reaped by another
        // flight's leader as soon as the SQE is flushed.
        self.inline_grants
            .entry(grant_id)
            .or_insert_with(InlineGrant::new)
            .flights
            .push(Arc::clone(&flight));
        self.track_inline_pending(id, flight.grants());
        self.next_flight = next;
        let result = self
            .inline_io_mut()
            .ok_or(InlineBeginError::Grant)?
            .submit_planned_reads_inline(id, Some(slot), plan, deadline, trace);
        match result {
            Ok(LiveSubmitOutcome::Submitted) => {
                // A polled ring queued the SQE: the leader's first reap enter
                // posts it and stamps the flight with that instant, so the
                // stage still starts at the submit syscall. An interrupt ring
                // posted it in this call, so its stage starts now.
                if !self.inline_io().is_some_and(LiveIo::polled) {
                    flight.mark_submitted(Instant::now());
                }
                if let Some(counters) = &self.lane_counters {
                    let inline_flights = self
                        .inline_grants
                        .values()
                        .map(|state| state.flights.len() as u64)
                        .sum();
                    let operations = self.inline_io().map_or(0, ring_outstanding);
                    counters.record_grant_hit();
                    counters.record_lane_inflight(inline_flights, operations as u64);
                }
                // An inline read never wakes the worker: only the cache stamp
                // keeps the idle pin window honest for it.
                self.start_pin_window();
                Ok(InlineHandle {
                    grant_index: index,
                    grant_id,
                    flight,
                    deadline,
                })
            }
            Ok(LiveSubmitOutcome::Full) => {
                self.forget_inline_flight(grant_id, id);
                Err(InlineBeginError::Credit)
            }
            Err(error) => {
                self.forget_inline_flight(grant_id, id);
                Err(InlineBeginError::Io(live_error(error)))
            }
        }
    }

    /// Start one batched inline flight covering `positions`, all read through
    /// the shared lane ring in one plan and one `io_uring_enter`. Any position
    /// that misses a cached attached grant declines the whole batch to the
    /// lane, so the caller falls back with no wait.
    pub(crate) fn begin_inline_batch(
        &mut self,
        positions: &[PhysicalValueAddress],
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<InlineHandle, InlineBeginError> {
        if positions.is_empty()
            || !self.requests.is_empty()
            || self.owner_pins.has_unreleased()
            || self.owner_pins.session_lost()
        {
            return Err(InlineBeginError::Busy);
        }
        let mut ranges = SmallVec::<[(usize, u64, usize); 8]>::new();
        let mut grants = SmallVec::<[u64; 4]>::new();
        let mut first_grant_index = None;
        for position in positions {
            let (index, _) = self.find_grant(position).ok_or(InlineBeginError::Grant)?;
            let scope = &self.grants[index].scope;
            let slot = scope.slot(position).ok_or(InlineBeginError::Grant)?;
            let (offset, len) =
                member_range(scope, position).map_err(|_| InlineBeginError::Grant)?;
            let grant_id = self.grants[index].id;
            if first_grant_index.is_none() {
                first_grant_index = Some(index);
            }
            if !grants.contains(&grant_id) {
                grants.push(grant_id);
            }
            ranges.push((slot.0 as usize + 1, offset, len));
        }
        let index = first_grant_index.ok_or(InlineBeginError::Grant)?;
        let (slots, bytes) = self.inline_io().map_or((0, 0), LiveIo::credit);
        let plan = self
            .inline_io()
            .ok_or(InlineBeginError::Grant)?
            .plan_read_request_files(&ranges)
            .map_err(|_| InlineBeginError::Credit)?;
        if plan.slots() > slots || plan.bytes() > bytes {
            return Err(InlineBeginError::Credit);
        }
        let id = INLINE_REQUEST_BASE | self.next_flight;
        let next = self
            .next_flight
            .checked_add(1)
            .ok_or(InlineBeginError::Busy)?;
        let grant_id = self.grants[index].id;
        let flight = Arc::new(InlineFlight::new(
            id,
            deadline,
            self.waker.clone(),
            positions.len(),
            grants,
        ));
        self.inline_grants
            .entry(grant_id)
            .or_insert_with(InlineGrant::new)
            .flights
            .push(Arc::clone(&flight));
        self.track_inline_pending(id, flight.grants());
        self.next_flight = next;
        let result = self
            .inline_io_mut()
            .ok_or(InlineBeginError::Grant)?
            .submit_planned_reads_inline(id, None, plan, deadline, trace);
        match result {
            Ok(LiveSubmitOutcome::Submitted) => {
                if !self.inline_io().is_some_and(LiveIo::polled) {
                    flight.mark_submitted(Instant::now());
                }
                if let Some(counters) = &self.lane_counters {
                    let inline_flights: u64 = self
                        .inline_grants
                        .values()
                        .map(|state| state.flights.len() as u64)
                        .sum();
                    let operations = self.inline_io().map_or(0, ring_outstanding);
                    counters.record_grant_hit();
                    counters.record_lane_inflight(inline_flights, operations as u64);
                }
                self.start_pin_window();
                Ok(InlineHandle {
                    grant_index: index,
                    grant_id,
                    flight,
                    deadline,
                })
            }
            Ok(LiveSubmitOutcome::Full) => {
                self.forget_inline_flight(grant_id, id);
                Err(InlineBeginError::Credit)
            }
            Err(error) => {
                self.forget_inline_flight(grant_id, id);
                Err(InlineBeginError::Io(live_error(error)))
            }
        }
    }

    /// Record one inline request that now owns a ring operation against every
    /// grant in `grants`. The count stays until its terminal CQE retires,
    /// not when a caller abandons the flight.
    pub(super) fn track_inline_pending(&mut self, id: u64, grants: &[u64]) {
        let mut stored = SmallVec::<[u64; 4]>::new();
        stored.extend_from_slice(grants);
        for grant_id in &stored {
            if let Some(grant) = self.grants.iter_mut().find(|grant| grant.id == *grant_id) {
                grant.inline_ops += 1;
            }
        }
        self.inline_pending_ids.insert(id);
        self.inline_pending_grants.insert(id, stored);
    }

    /// Retire one inline request's pending grant references when its terminal
    /// CQE is harvested or its submission never reached the ring.
    pub(super) fn release_inline_pending(&mut self, id: u64) -> bool {
        let Some(grants) = self.inline_pending_grants.remove(&id) else {
            self.inline_pending_ids.remove(&id);
            return false;
        };
        self.inline_pending_ids.remove(&id);
        for grant_id in grants {
            if let Some(grant) = self.grants.iter_mut().find(|grant| grant.id == grant_id) {
                grant.inline_ops = grant.inline_ops.saturating_sub(1);
            }
        }
        true
    }

    /// Release every pending inline id after both rings were drained and
    /// dropped, so no stale grant count survives a ring replacement.
    pub(super) fn clear_inline_pending(&mut self) {
        let ids: Vec<u64> = self.inline_pending_grants.keys().copied().collect();
        for id in ids {
            self.release_inline_pending(id);
        }
        self.inline_pending_ids.clear();
        self.inline_pending_grants.clear();
    }

    /// Drop a flight record that never reached (or never will reach) the ring.
    fn forget_inline_flight(&mut self, grant_id: u64, id: u64) {
        self.release_inline_pending(id);
        if let Some(grant) = self.inline_grants.get_mut(&grant_id) {
            grant.remove(id);
            if grant.flights.is_empty() {
                self.inline_grants.remove(&grant_id);
            }
        }
    }

    fn inline_grant_index(&self, handle: &InlineHandle) -> Option<usize> {
        if self
            .grants
            .get(handle.grant_index)
            .is_some_and(|grant| grant.id == handle.grant_id)
        {
            return Some(handle.grant_index);
        }
        self.grants
            .iter()
            .position(|grant| grant.id == handle.grant_id)
    }

    /// Take the grant's reap turn, or report that another caller holds it.
    pub(crate) fn claim_inline_leader(&mut self, handle: &InlineHandle) -> InlineReapRole {
        let Some(state) = self.inline_grants.get_mut(&handle.grant_id) else {
            return InlineReapRole::Leader;
        };
        match state.leader {
            None => {
                state.leader = Some(handle.flight.id());
                InlineReapRole::Leader
            }
            Some(leader) if leader == handle.flight.id() => InlineReapRole::Leader,
            Some(_) => InlineReapRole::Follower,
        }
    }

    /// Drain every available CQE on the flight's grant and route it.
    ///
    /// `Err` means the ring failed. Every flight on the grant is then given a
    /// copy of the error before it returns, so no waiter is left without one.
    ///
    /// This call holds the lane for the whole inline-active epoch: the lane
    /// worker waits while any inline flight is registered and never polls.
    /// Reap the abandoned residue of every *other* grant here, or a CQE left
    /// by a deadline would keep its ring slot, buffer and owner pin until the
    /// last inline flight of the lane ends.
    pub(crate) fn inline_progress(
        &mut self,
        handle: &InlineHandle,
        counters: Option<&LiveNvmeCounters>,
    ) -> Result<(), InlineProgressError> {
        if self.inline_grant_index(handle).is_none() {
            return Err(InlineProgressError::Ring(LiveIoError::Invalid(
                "inline live grant disappeared",
            )));
        }
        self.reap_inline_residue(counters);
        let Some(io) = self.inline_io_mut() else {
            return Err(InlineProgressError::Ring(LiveIoError::Invalid(
                "inline ring disappeared",
            )));
        };
        let result = io.progress();
        let submitted_at = io.take_submission_instant();
        self.fold_stats(counters);
        if let Some(at) = submitted_at {
            // This enter posted every SQE queued for the shared inline ring.
            // The driver lock is held, so no flight was pushed after that
            // enter: every flight still unmarked was submitted by it, and its
            // I/O stage starts at the submit syscall, not at earlier queuing.
            for state in self.inline_grants.values() {
                for flight in &state.flights {
                    flight.mark_submitted(at);
                }
            }
        }
        let completions = result.map_err(InlineProgressError::Ring)?;
        let mut failure: Option<TcpError> = None;
        for completion in completions {
            let id = completion.id;
            self.release_inline_pending(id);
            let owner = self.inline_grants.iter().find_map(|(&grant_id, state)| {
                state.find(id).cloned().map(|flight| (grant_id, flight))
            });
            let Some((grant_id, flight)) = owner else {
                continue;
            };
            let outcome = match completion.result {
                Ok(LiveIoResult::Reads(records)) => {
                    if records.len() == flight.members() {
                        Ok(records.into_iter().collect::<Vec<_>>())
                    } else {
                        Err(LiveIoError::Invalid("live read count mismatch"))
                    }
                }
                Ok(LiveIoResult::Written | LiveIoResult::Flushed) => {
                    Err(LiveIoError::Invalid("unexpected inline live completion"))
                }
                Err(error) => Err(error),
            };
            self.record_inline_io(&flight, counters);
            match outcome {
                Ok(frames) => flight.complete(Ok(frames)),
                Err(error) => {
                    let index = self.grants.iter().position(|grant| grant.id == grant_id);
                    let Some(index) = index else {
                        flight.complete(Err(live_error(error)));
                        continue;
                    };
                    let mapped = self.fail_inline_grant_flights(
                        index,
                        grant_id,
                        &error,
                        flight.deadline(),
                        None,
                    );
                    failure.get_or_insert(mapped);
                }
            }
        }
        match failure {
            Some(error) => Err(InlineProgressError::Flights(error)),
            None => Ok(()),
        }
    }

    /// Record one inline flight's I/O stage: from its submitting enter to the
    /// harvest of its CQE, the interval `read_io` covers on the lane route.
    /// Flights whose CQE never arrives record no sample.
    fn record_inline_io(&self, flight: &InlineFlight, counters: Option<&LiveNvmeCounters>) {
        let Some(counters) = counters else {
            return;
        };
        let Some(submitted) = flight.submitted_at() else {
            return;
        };
        let ns = submitted.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        counters.record_timing(LiveTimingStage::ReadIoInline, ns, 1);
    }

    /// Classify and publish one grant failure to every flight of the grant.
    /// A verifiably lost controller evicts the dead lease, marks the grant
    /// lost rather than poisoning its subsystem, and gives every flight a
    /// `ConnectionAborted` class so its caller declines to the lane.
    fn fail_inline_grant_flights(
        &mut self,
        index: usize,
        grant_id: u64,
        error: &LiveIoError,
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> TcpError {
        let lost = inline_controller_lost(
            &mut self.grants[index],
            self.lane_pool.as_ref(),
            self.lane_connect_timeout_ms,
            self.lane_counters.as_ref(),
            error,
            deadline,
            trace,
            Some(&self.control_turn),
        );
        let mut mapped = match error {
            LiveIoError::Timeout => TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "live read I/O deadline expired",
            ),
            other => TcpError::component(other),
        };
        if lost {
            mapped = TcpError::with_kind(std::io::ErrorKind::ConnectionAborted, mapped.to_string());
        }
        let subsystem = (
            self.grants[index].scope.generation,
            self.grants[index].scope.subsystem,
        );
        if !lost {
            self.grants[index].broken = true;
            self.failed_subsystems.insert(subsystem);
        }
        if let Some(state) = self.inline_grants.get_mut(&grant_id) {
            for flight in &state.flights {
                if !flight.is_done() {
                    flight.complete(Err(TcpError::with_kind(mapped.kind(), mapped.to_string())));
                }
            }
            state.leader = None;
        }
        mapped
    }

    /// Fail every flight of one grant and retire the broken ring. Used when
    /// the ring's own progress call fails; a completion-level failure only
    /// marks the grant, because the ring may still retire its CQEs.
    pub(crate) fn fail_inline_grant(
        &mut self,
        handle: &InlineHandle,
        error: LiveIoError,
    ) -> TcpError {
        let lost = if let Some(index) = self.inline_grant_index(handle) {
            inline_controller_lost(
                &mut self.grants[index],
                self.lane_pool.as_ref(),
                self.lane_connect_timeout_ms,
                self.lane_counters.as_ref(),
                &error,
                handle.deadline,
                None,
                Some(&self.control_turn),
            )
        } else {
            false
        };
        let mapped = match &error {
            LiveIoError::Timeout => TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "live read I/O deadline expired",
            ),
            other => TcpError::component(other),
        };
        let mapped = if lost {
            TcpError::with_kind(std::io::ErrorKind::ConnectionAborted, mapped.to_string())
        } else {
            mapped
        };
        self.fail_inline_ring_mapped(error, Some(mapped))
    }

    #[cfg(test)]
    fn fail_inline_ring(&mut self, error: LiveIoError) -> TcpError {
        self.fail_inline_ring_mapped(error, None)
    }

    fn fail_inline_ring_mapped(
        &mut self,
        error: LiveIoError,
        mapped_override: Option<TcpError>,
    ) -> TcpError {
        let mapped = mapped_override.unwrap_or_else(|| live_error(error));
        let copy = || TcpError::with_kind(mapped.kind(), mapped.to_string());
        let counters = self.lane_counters.clone();
        self.fold_stats(counters.as_deref());
        let mut drained: SmallVec<[u64; 8]> = SmallVec::new();
        if let Some(io) = &mut self.inline_ring {
            drained.extend(drain_failed_io(io, "inline ring"));
        }
        if let Some(io) = &mut self.ring {
            drained.extend(drain_failed_io(io, "lane ring"));
        }
        for id in drained {
            self.release_inline_pending(id);
        }
        self.clear_inline_pending();
        self.inline_ring = None;
        self.ring = None;
        self.ring_polled = None;
        self.ring_recorded = LiveIoStats::default();
        self.inline_ring_recorded = LiveIoStats::default();
        self.ring_epoch = self.ring_epoch.wrapping_add(1);
        let pins = &self.owner_pins;
        for grant in &mut self.grants {
            let scope = &grant.scope;
            for (index, slot) in scope.slots.iter().enumerate() {
                if slot.is_some() {
                    let file = scope
                        .subsystem
                        .saturating_mul(scope.files_per_subsystem)
                        .saturating_add(index as u64);
                    pins.detach((grant.authority, scope.partition, scope.generation, file));
                }
            }
            grant.scope.slots.fill(None);
            grant.broken = true;
            grant.inline_ops = 0;
        }
        for state in self.inline_grants.values_mut() {
            for flight in &state.flights {
                if !flight.is_done() {
                    flight.complete(Err(copy()));
                }
            }
            state.leader = None;
        }
        mapped
    }

    /// Hand the reap turn to one pending flight, or clear it when none is
    /// pending. Returns the flight that was woken, for its owner to observe.
    pub(crate) fn release_inline_leader(
        &mut self,
        handle: &InlineHandle,
    ) -> Option<Arc<InlineFlight>> {
        let state = self.inline_grants.get_mut(&handle.grant_id)?;
        if state.leader != Some(handle.flight.id()) {
            return None;
        }
        let target = state
            .flights
            .iter()
            .find(|flight| flight.id() != handle.flight.id() && !flight.is_done())
            .cloned();
        state.leader = target.as_ref().map(|flight| flight.id());
        target
    }

    /// Remove the flight record. Returns its terminal result when one was
    /// routed, plus whether the reap turn was handed to another flight.
    ///
    /// The request id is not removed here. `fail_inline_grant_flights` can
    /// complete a flight whose SQE is still in the ring; only the code that
    /// actually harvests the CQE (`inline_progress`, the residue reaper,
    /// `poll`) or drains the ring may release the id, so the late completion
    /// is discarded instead of poisoning the lane.
    pub(crate) fn finish_inline(
        &mut self,
        handle: &InlineHandle,
    ) -> (Option<Result<Vec<Bytes>, TcpError>>, bool) {
        let result = handle.flight.take();
        let target = self.release_inline_leader(handle);
        let handed = target.is_some();
        if let Some(target) = target {
            target.wake();
        }
        if let Some(grant) = self.inline_grants.get_mut(&handle.grant_id) {
            grant.remove(handle.flight.id());
            if grant.flights.is_empty() {
                self.inline_grants.remove(&handle.grant_id);
            }
        }
        (result, handed)
    }

    /// Earlier deadline of the flight and every other pending flight on its
    /// grant. The leader never sleeps past it.
    pub(crate) fn inline_wait_deadline(&self, handle: &InlineHandle) -> Instant {
        self.inline_grants
            .get(&handle.grant_id)
            .map_or(handle.deadline, |state| {
                state
                    .flights
                    .iter()
                    .map(|flight| flight.deadline())
                    .min()
                    .unwrap_or(handle.deadline)
            })
    }

    /// Test-only: override the follower wake slice.
    #[cfg(test)]
    pub(crate) fn set_inline_wake_slice(&mut self, slice: Option<Duration>) {
        self.inline_wake_slice = slice;
    }

    /// Wait bound for one leader sleep: the earliest pending deadline, capped
    /// so poison and shutdown are observed.
    pub(crate) fn inline_wait_bound(&self, handle: &InlineHandle, now: Instant) -> Duration {
        #[cfg(test)]
        let slice = self.inline_wake_slice.unwrap_or(INLINE_WAKE_SLICE);
        #[cfg(not(test))]
        let slice = INLINE_WAKE_SLICE;
        self.inline_wait_deadline(handle)
            .min(handle.deadline)
            .saturating_duration_since(now)
            .min(slice)
    }

    /// Polled rings have no completion eventfd: the leader spins in
    /// `wait_inline_flight`'s outer loop, which reacquires the driver for each
    /// non-blocking progress call.
    pub(crate) fn inline_grant_polled(&self, _handle: &InlineHandle) -> bool {
        self.inline_io().is_some_and(LiveIo::polled)
    }

    /// The lane's eventfd, if its worker created one. A leader polls it with
    /// the ring, so a poison or handoff wake interrupts the wait.
    pub(crate) fn inline_waker_fd(&self) -> Option<std::os::fd::RawFd> {
        self.waker.as_ref().map(|waker| waker.0.as_raw_fd())
    }

    pub(crate) fn inline_grant_fd(&self, _handle: &InlineHandle) -> Option<std::os::fd::RawFd> {
        self.inline_io().map(LiveIo::ring_fd)
    }

    /// Discard completions of inline reads whose owner already returned. The
    /// ring still owns their buffers until these CQEs arrive.
    ///
    /// A grant with a live inline flight is skipped: that flight's leader
    /// drains its own ring and routes the completion to the flight. An
    /// abandoned flight on another grant must not wait for it, or its ring
    /// slot, buffer and owner pin stay charged until every inline flight of
    /// the lane ends (and an overdue request can abort the process).
    pub(crate) fn reap_inline_residue(&mut self, counters: Option<&LiveNvmeCounters>) {
        if self.inline_pending_ids.is_empty() {
            return;
        }
        // A live inline flight owns the shared ring's reap turn; its leader
        // routes every completion, including abandoned ids. With no live
        // flight, the dedicated polled inline ring (or an idle shared ring
        // with no lane request) can discard abandoned completions.
        if self.inline_grants.values().any(|state| !state.is_empty()) {
            return;
        }
        let result = if let Some(io) = &mut self.inline_ring {
            if ring_outstanding(io) == 0 {
                return;
            }
            io.progress()
        } else if self.requests.is_empty() {
            let Some(io) = &mut self.ring else {
                return;
            };
            if ring_outstanding(io) == 0 {
                return;
            }
            io.progress()
        } else {
            return;
        };
        self.fold_stats(counters);
        if let Ok(completions) = result {
            for completion in completions {
                self.release_inline_pending(completion.id);
            }
        }
    }
}

#[cfg(test)]
mod tests;
