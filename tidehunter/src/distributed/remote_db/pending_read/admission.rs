//! Coordinator admission credit: one lock-free request and byte budget.
//!
//! Design order: lock-free at a proven hot spot. The 2-owner campaign measured
//! the global `retained` mutex and its per-completion `notify_all` as the
//! thundering herd of the busy read path, so the pair of counters is reserved
//! by compare-and-exchange and a caller parks only while the pair is
//! exhausted.
//!
//! Invariants:
//! 1. `requests` never exceeds its limit and `bytes` never exceeds its limit.
//!    Both are reserved against the limit and released by the last owner of
//!    one `Credit`. A release below zero is accounting drift and fails closed.
//! 2. A release adds to `generation` before it reads `waiters`, and a waiter
//!    registers in `waiters` before it reads `generation`. This is a
//!    store-then-load pattern on both sides (Dekker), so every one of those
//!    four accesses is `SeqCst`: the two stores and two loads form one total
//!    order, and at least one side observes the other. Weaker orderings let
//!    both sides miss each other and strand a parked reader.
//! 3. A waiter parks only while its observed generation is current.
//! 4. A poisoned or closed authority wakes every registered waiter.
use super::*;

/// Bounded compare-and-exchange attempts for one pair reservation. A retry
/// loses only a race with another reservation, so the bound keeps one call
/// inside the caller's deadline. Exhausting it is backpressure, not failure.
const MAX_RESERVE_ATTEMPTS: usize = 64;

/// The one global read memory and request budget.
///
/// The budget stays global whatever the owner count: it charges coordinator
/// memory, not per-owner work. Owners get their own flight registries and
/// submission handles, never their own byte budget.
pub(super) struct Admission {
    requests: AtomicUsize,
    bytes: AtomicUsize,
    /// Registered waiters. A producer locks `park` and wakes only when this is
    /// nonzero.
    waiters: AtomicUsize,
    /// Progress counter. Every reservation release, completion retirement and
    /// poison adds to it before it decides whether to wake.
    generation: AtomicU64,
    /// Held only around a park and around a wake of registered waiters. This
    /// is the predicate lock of the park protocol, not an admission lock: a
    /// successful reservation takes only the counters.
    park: Mutex<()>,
    changed: parking_lot::Condvar,
}

impl Admission {
    pub(super) fn new() -> Self {
        Self {
            requests: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            waiters: AtomicUsize::new(0),
            generation: AtomicU64::new(0),
            park: Mutex::new(()),
            changed: parking_lot::Condvar::new(),
        }
    }

    /// Reserve `requests` request credits and `bytes` bytes together.
    ///
    /// Returns false when the pair does not fit now. A false result is real
    /// load: the counters were checked against their limits, not a snapshot.
    fn try_reserve(
        &self,
        requests: usize,
        bytes: usize,
        max_requests: usize,
        max_bytes: usize,
    ) -> bool {
        if requests > max_requests || bytes > max_bytes {
            return false;
        }
        // Reserve the byte budget first. It is the larger shared limit, so a
        // refused byte reservation holds no request credit to roll back.
        // SeqCst: the test-only admission pause sets `admission_paused` and
        // then reads both counters; one side of that handshake must observe
        // the other, and only a total order over the flag and the counters
        // gives that on every architecture.
        if !cas_add(&self.bytes, bytes, max_bytes) {
            return false;
        }
        if !cas_add(&self.requests, requests, max_requests) {
            // Return the byte reservation without a wake. This reservation
            // never published availability, so no waiter made progress; a
            // wake here would make the refusing caller retry at once.
            let _ = subtract(&self.bytes, bytes);
            return false;
        }
        true
    }

    /// Subtract a released pair. False means accounting drift: one counter
    /// would have gone below zero.
    fn subtract(&self, requests: usize, bytes: usize) -> bool {
        // AcqRel: the release must be visible to `ensure_idle` and to the
        // pause handshake that read the counters with Acquire.
        let bytes_ok = subtract(&self.bytes, bytes);
        let requests_ok = subtract(&self.requests, requests);
        bytes_ok && requests_ok
    }

    /// Publish admission progress and wake registered waiters.
    ///
    /// `SeqCst` on the store and the load is required: the waiter performs the
    /// mirrored store-then-load, so a weaker order lets both sides miss each
    /// other. With `SeqCst` the generation add happens before the waiters read
    /// in one total order, so a waiter that registers after this read also
    /// observes the new generation.
    fn note_progress(&self) -> bool {
        self.generation.fetch_add(1, Ordering::SeqCst);
        if self.waiters.load(Ordering::SeqCst) == 0 {
            return false;
        }
        let _park = self.park.lock();
        self.changed.notify_all();
        true
    }

    /// Publish progress and wake every waiter, registered or about to park.
    /// Used only by poison, close and the test pause release.
    fn note_progress_and_wake_all(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        let _park = self.park.lock();
        self.changed.notify_all();
    }
}

/// One registered waiter. Registration precedes the generation read, so a
/// producer that misses the registration cannot also miss the generation.
struct AdmissionWaiter<'a>(&'a Admission);

impl<'a> AdmissionWaiter<'a> {
    fn register(admission: &'a Admission) -> Self {
        // SeqCst: one store of the producer/waiter handshake (see invariant 2).
        // The waiter's following generation load must not move before it.
        admission.waiters.fetch_add(1, Ordering::SeqCst);
        Self(admission)
    }
}

impl Drop for AdmissionWaiter<'_> {
    fn drop(&mut self) {
        // AcqRel: the waiter has already left the handshake; this only keeps
        // the count exact for a producer that is about to read it.
        self.0.waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One reserved request credit and byte charge.
///
/// The last owner of this credit releases the reservation. Consumers keep it
/// until they no longer hold the completed payload, so the charge covers the
/// retained result too.
pub(super) struct Credit {
    // Read by the flight and request holders in the parent module.
    pub(super) state: Arc<State>,
    pub(super) bytes: usize,
    pub(super) requests: usize,
}

/// A reserved pair that has not been published as an admission yet.
///
/// A refusal drops it silently: the pair is returned, no availability was
/// published, and no waiter made progress. Only [`Self::into_credit`]
/// publishes the charge; that credit signals progress when its last owner
/// drops it.
pub(super) struct Reservation {
    state: Arc<State>,
    requests: usize,
    bytes: usize,
    committed: bool,
}

impl Reservation {
    /// Publish this reservation as the charge of an admitted read.
    pub(super) fn into_credit(mut self) -> Arc<Credit> {
        self.committed = true;
        Arc::new(Credit {
            state: Arc::clone(&self.state),
            requests: self.requests,
            bytes: self.bytes,
        })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        if !self.state.admission.subtract(self.requests, self.bytes) {
            self.state
                .fail_accounting_drift("read admission credit refunded below zero");
        }
    }
}

impl Drop for Credit {
    fn drop(&mut self) {
        if !self.state.admission.subtract(self.requests, self.bytes) {
            self.state
                .fail_accounting_drift("read admission credit released below zero");
        }
        self.state.note_admission_progress();
    }
}

/// Add `amount` to `counter` when the result stays within `limit`.
fn cas_add(counter: &AtomicUsize, amount: usize, limit: usize) -> bool {
    if amount == 0 {
        return true;
    }
    let mut current = counter.load(Ordering::Relaxed);
    for _ in 0..MAX_RESERVE_ATTEMPTS {
        let Some(next) = current.checked_add(amount) else {
            return false;
        };
        if next > limit {
            return false;
        }
        // SeqCst: see `try_reserve`; the failure load is only a retry hint.
        match counter.compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(actual) => current = actual,
        }
    }
    false
}

/// Subtract `amount` from `counter`, refusing to go below zero.
fn subtract(counter: &AtomicUsize, amount: usize) -> bool {
    if amount == 0 {
        return true;
    }
    // AcqRel: publish the release to readers that check for idle state.
    counter
        .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |current| {
            current.checked_sub(amount)
        })
        .is_ok()
}

impl State {
    /// Reserve one request credit and its byte charge together.
    ///
    /// A refused reservation is backpressure, not failure: the caller retries
    /// against the same deadline. Every exit path that discards the returned
    /// reservation refunds it silently, so a refusal never signals progress.
    pub(super) fn reserve(
        self: &Arc<Self>,
        requests: usize,
        bytes: usize,
        max_requests: usize,
        max_bytes: usize,
    ) -> Option<Reservation> {
        if !self
            .admission
            .try_reserve(requests, bytes, max_requests, max_bytes)
        {
            return None;
        }
        Some(Reservation {
            state: Arc::clone(self),
            requests,
            bytes,
            committed: false,
        })
    }

    /// One admission wake, emitted only when a waiter is registered.
    /// Returns whether a wake was emitted.
    pub(super) fn note_admission_progress(&self) -> bool {
        let woke = self.admission.note_progress();
        if woke {
            // Relaxed: a diagnostic count; the wake publishes progress.
            self.diagnostics
                .admission_wakes
                .fetch_add(1, Ordering::Relaxed);
        }
        woke
    }

    /// Wake every admission waiter. Poison, close and the test pause use it.
    pub(super) fn wake_all_admission_waiters(&self) {
        self.admission.note_progress_and_wake_all();
        // Relaxed: a diagnostic count.
        self.diagnostics
            .admission_wakes
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Request credits reserved now. Acquire pairs with the release.
    pub(super) fn retained_requests(&self) -> usize {
        self.admission.requests.load(Ordering::Acquire)
    }

    /// Byte charges reserved now. Acquire pairs with the release.
    pub(super) fn retained_bytes(&self) -> usize {
        self.admission.bytes.load(Ordering::Acquire)
    }

    /// Both reserved counts with SeqCst loads, for the admission-pause
    /// handshake only.
    ///
    /// The pauser sets `admission_paused` and then reads these counts, while
    /// an admission reserves with SeqCst and rechecks the flag with SeqCst.
    /// A total order over the flag and both counters is required, so Acquire
    /// loads are not enough here.
    #[cfg(test)]
    pub(super) fn retained_counts_seqcst(&self) -> (usize, usize) {
        (
            self.admission.requests.load(Ordering::SeqCst),
            self.admission.bytes.load(Ordering::SeqCst),
        )
    }

    /// Current admission progress counter.
    ///
    /// `SeqCst`: this load is the waiter's half of the progress handshake
    /// (see invariant 2), so it must take part in the same total order as the
    /// producer's generation add and waiters load.
    pub(super) fn admission_generation(&self) -> u64 {
        self.admission.generation.load(Ordering::SeqCst)
    }

    /// Registered admission waiters (test observation only).
    #[cfg(test)]
    pub(super) fn admission_waiters(&self) -> usize {
        self.admission.waiters.load(Ordering::Acquire)
    }

    /// Accounting drift fails closed: a reservation was released twice or the
    /// counters were corrupted, so no later admission can trust the budget.
    pub(super) fn fail_accounting_drift(&self, message: &'static str) {
        super::record_first_failure(&self.first_failure, None, None, "read_credit", &message);
        self.poison();
    }

    /// Wait until admission progress after `observed`.
    ///
    /// `None` waits without a load deadline: a native read never fails because
    /// of load, because every held credit is released by its read's
    /// completion, failure or per-I/O timeout.
    pub(super) fn wait_admission(
        &self,
        observed: u64,
        deadline: Option<Instant>,
    ) -> Result<(), LocalDbError> {
        // Fast path: the progress is already visible, so no registration and
        // no park is needed.
        if self.admission_generation() != observed {
            return self.admission_wait_result();
        }
        let _waiter = AdmissionWaiter::register(&self.admission);
        loop {
            if self.failed.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire) {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                // A spent admission budget is a deadline the caller may retry.
                return Err(deadline_error("remote read admission deadline expired"));
            }
            if self.admission_generation() != observed {
                return self.admission_wait_result();
            }
            // The predicate lock of the park protocol. A producer adds to the
            // generation before it takes this lock, so the recheck below
            // either observes the release or the producer observes this
            // registered waiter.
            let mut park = self.admission.park.lock();
            if self.failed.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire) {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            if self.admission_generation() != observed {
                return self.admission_wait_result();
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(deadline_error("remote read admission deadline expired"));
            }
            // One-shot test pause: the waiter has passed every check and is
            // about to block, so a test can observe the parked wait instead of
            // sampling a timing bound.
            #[cfg(test)]
            if let Some((entered, resume)) = self.admission_wait_pause.lock().take() {
                let _ = entered.send((self.retained_requests(), self.admission_generation()));
                let _ = resume.recv();
            }
            // Relaxed: a diagnostic count of parks, not of progress.
            self.diagnostics
                .admission_parks
                .fetch_add(1, Ordering::Relaxed);
            match deadline {
                Some(deadline) => {
                    let _ = self.admission.changed.wait_until(&mut park, deadline);
                }
                None => self.admission.changed.wait(&mut park),
            }
        }
    }

    /// End a wait whose observed progress is visible.
    ///
    /// A poison or close that raced the progress must surface as that failure,
    /// not as a successful wait. Acquire pairs with the poison and stop stores.
    fn admission_wait_result(&self) -> Result<(), LocalDbError> {
        if self.failed.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        Ok(())
    }
}
