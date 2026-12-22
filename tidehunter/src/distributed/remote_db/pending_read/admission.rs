//! Coordinator admission credit: one lock-free request and byte budget with a
//! per-owner byte share.
//!
//! Design order: lock-free at a proven hot spot. The 2-owner campaign measured
//! the global `retained` mutex and its per-completion `notify_all` as the
//! thundering herd of the busy read path, so the request count and the byte
//! charge share one packed word: one compare-and-exchange reserves both and
//! one `fetch_sub` releases both. A caller parks only while the pair is
//! exhausted.
//!
//! The global byte cap stays the hard cap of coordinator read memory. The
//! per-owner share is a fairness reservation on top of it: a page wave of one
//! owner is admitted while that owner's own charge stays inside its share, so
//! the bytes retained by other owners cannot split it into more waves. An
//! owner that retains nothing may take up to the whole remaining global
//! budget, so one page wider than the share still goes in one wave when the
//! global budget allows it.
//!
//! Invariants:
//! 1. The request field never exceeds its limit and the byte field never
//!    exceeds its limit. Both are reserved together against both limits and
//!    released together by the last owner of one `Credit`. A release below
//!    zero is accounting drift and fails closed.
//! 2. The sum of `owner_bytes` never exceeds the global byte field: an owner
//!    charge is taken only after the global charge that it is part of, and
//!    released before it. The sum may be smaller, because a reservation
//!    without an owner (the caller-inline route) charges only the global pair.
//! 3. An owner charge is admitted when its own share has room, or when that
//!    owner holds nothing and the global charge succeeded. The second clause is
//!    the progress rule: the global cap already bounds it, so it can never
//!    overrun the hard cap.
//! 4. A release adds to `generation` before it reads `waiters`, and a waiter
//!    registers in `waiters` before it reads `generation`. This is a
//!    store-then-load pattern on both sides (Dekker), so every one of those
//!    four accesses is `SeqCst`: the two stores and two loads form one total
//!    order, and at least one side observes the other. Weaker orderings let
//!    both sides miss each other and strand a parked reader. The generation
//!    add is therefore unconditional; see `Admission::note_progress`.
//! 5. A waiter parks only while its observed generation is current.
//! 6. A poisoned or closed authority wakes every registered waiter.
use super::*;
use smallvec::SmallVec;
use tidehunter_sync_core::CacheLine;

#[cfg(test)]
mod test_support;

/// Fixed upper bound for each admission compare-and-exchange loop. A CAS
/// failure means another updater committed a different word; the bound keeps
/// one admission call short even under release churn. Exhaustion is retryable
/// backpressure. Global CAS exhaustion commits nothing and does not bump the
/// generation (which would self-wake a caller and bypass its park/deadline
/// path); the successful updates that caused failures either hold their credit
/// or advance the generation when released. Owner CAS exhaustion happens
/// after the global pair was committed and visible, so releasing it must
/// publish progress before returning.
const MAX_ADMISSION_CAS_ATTEMPTS: usize = 256;

#[cfg(test)]
std::thread_local! {
    static CAS_ATTEMPTS_GLOBAL: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static CAS_ATTEMPTS_OWNER: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

fn global_cas_attempts() -> usize {
    #[cfg(test)]
    {
        CAS_ATTEMPTS_GLOBAL.with(|limit| limit.get().unwrap_or(MAX_ADMISSION_CAS_ATTEMPTS))
    }
    #[cfg(not(test))]
    {
        MAX_ADMISSION_CAS_ATTEMPTS
    }
}

fn owner_cas_attempts() -> usize {
    #[cfg(test)]
    {
        CAS_ATTEMPTS_OWNER.with(|limit| limit.get().unwrap_or(MAX_ADMISSION_CAS_ATTEMPTS))
    }
    #[cfg(not(test))]
    {
        MAX_ADMISSION_CAS_ATTEMPTS
    }
}

/// Run `f` with test-only CAS attempt limits, restored on exit.
#[cfg(test)]
pub(super) fn with_cas_attempt_limits<T>(
    global: Option<usize>,
    owner: Option<usize>,
    f: impl FnOnce() -> T,
) -> T {
    struct Reset(Option<usize>, Option<usize>);
    impl Drop for Reset {
        fn drop(&mut self) {
            CAS_ATTEMPTS_GLOBAL.with(|limit| limit.set(self.0));
            CAS_ATTEMPTS_OWNER.with(|limit| limit.set(self.1));
        }
    }
    let previous_global = CAS_ATTEMPTS_GLOBAL.with(|limit| limit.replace(global));
    let previous_owner = CAS_ATTEMPTS_OWNER.with(|limit| limit.replace(owner));
    let _reset = Reset(previous_global, previous_owner);
    f()
}

/// Width of the request field in the packed global word. The byte field takes
/// the remaining bits; the configured byte cap is at most 256 MiB and
/// practical concurrent additions stay far below the 1 TiB byte field. The
/// flight-slot metadata bound keeps the request count far below the 16M
/// request field.
const REQUEST_BITS: u32 = 24;
const REQUEST_MASK: u64 = (1 << REQUEST_BITS) - 1;
pub(super) const REQUEST_LIMIT: usize = REQUEST_MASK as usize;
const BYTE_BITS: u32 = 64 - REQUEST_BITS;
const BYTE_MASK: u64 = (1 << BYTE_BITS) - 1;
pub(super) const BYTE_LIMIT: usize = BYTE_MASK as usize;

/// The one global read memory and request budget, plus one byte counter per
/// owner.
///
/// The global budget stays global whatever the owner count: it charges
/// coordinator memory, not per-owner work. The owner counters are the fairness
/// reservation that keeps one page wave from being split by others' retained
/// bytes.
pub(super) struct Admission {
    /// The oldest ticket waiting for each owner's share, then for the global
    /// budget; `u64::MAX` when nobody waits. See [`Turn`].
    turns: Box<[AtomicU64]>,
    tickets: AtomicU64,
    /// Reserved request count in the low 24 bits and byte charge in the high
    /// 40 bits. One compare-and-exchange loop reserves the pair only when both
    /// limits fit; the release is one `fetch_sub`, so both limits share one
    /// read-modify-write and an uncommitted charge is never visible.
    retained: CacheLine<AtomicU64>,
    /// Packed request and byte charge held per owner, indexed by the owner's
    /// node index. A reservation without an owner never touches these. The
    /// budget, the waiter count and the progress counter are each written by a
    /// different side of the park protocol, so each has its own line.
    owner_usage: Box<[CacheLine<AtomicU64>]>,
    /// Registered waiters. A producer locks `park` and wakes only when this is
    /// nonzero.
    waiters: CacheLine<AtomicUsize>,
    /// Progress counter. Every reservation release, completion retirement and
    /// poison adds to it before it decides whether to wake.
    generation: CacheLine<AtomicU64>,
    /// Held only around a park and around a wake of registered waiters. This
    /// is the predicate lock of the park protocol, not an admission lock: a
    /// successful reservation takes only the counters.
    park: Mutex<()>,
    changed: parking_lot::Condvar,
}

/// Result of one global compare-and-exchange loop.
enum PairReserve {
    /// The pair was committed against a word that fits both limits.
    Reserved,
    /// The committed word itself refused the pair.
    Refused,
    /// The bounded loop exhausted its attempts against concurrent updates;
    /// the caller reports retryable pressure and publishes progress.
    Contended,
}

/// Why a reservation was refused.
///
/// Both classes are load, not failure: the caller retries against its own
/// deadline. They are counted apart because a global shortage is real total
/// pressure while an owner refusal is a larger wave than that owner's share.
#[derive(Debug)]
pub(super) enum ReserveRefusal {
    /// The global byte cap or the request cap refused the reservation.
    Global,
    /// The owner's own share refused it while that owner retained bytes.
    Owner,
}

impl Admission {
    pub(super) fn new(owners: usize) -> Self {
        Self {
            retained: CacheLine(AtomicU64::new(0)),
            turns: (0..=owners.max(1))
                .map(|_| AtomicU64::new(u64::MAX))
                .collect(),
            tickets: AtomicU64::new(0),
            owner_usage: (0..owners.max(1))
                .map(|_| CacheLine(AtomicU64::new(0)))
                .collect(),
            waiters: CacheLine(AtomicUsize::new(0)),
            generation: CacheLine(AtomicU64::new(0)),
            park: Mutex::new(()),
            changed: parking_lot::Condvar::new(),
        }
    }

    /// One packed word from a request count and a byte charge.
    fn packed(requests: usize, bytes: usize) -> u64 {
        ((bytes as u64) << REQUEST_BITS) | requests as u64
    }

    /// Request count of one packed word.
    fn packed_requests(packed: u64) -> usize {
        (packed & REQUEST_MASK) as usize
    }

    /// Byte charge of one packed word.
    fn packed_bytes(packed: u64) -> usize {
        (packed >> REQUEST_BITS) as usize
    }

    /// Reserve `requests` request credits and `bytes` bytes together, and
    /// attribute the bytes to `owner` when one is named.
    ///
    /// Returns the refusal class when the reservation does not fit now. A
    /// refusal is real load: the counters were checked against their limits,
    /// not a snapshot.
    fn try_reserve(
        &self,
        requests: usize,
        bytes: usize,
        max_requests: usize,
        max_bytes: usize,
        owner: Option<usize>,
    ) -> Result<(), ReserveRefusal> {
        if requests > max_requests || bytes > max_bytes {
            return Err(ReserveRefusal::Global);
        }
        // Clamp to the packed field width, so neither field can overflow even
        // when a caller passes an unclamped limit.
        let request_limit = max_requests.min(REQUEST_LIMIT);
        let byte_limit = max_bytes.min(BYTE_LIMIT);
        if requests > request_limit || bytes > byte_limit {
            return Err(ReserveRefusal::Global);
        }
        let current = self.retained.load(Ordering::SeqCst);
        let global_requests = Self::packed_requests(current).checked_add(requests);
        let global_bytes = Self::packed_bytes(current).checked_add(bytes);
        if global_requests.is_none_or(|next| next > request_limit)
            || global_bytes.is_none_or(|next| next > byte_limit)
        {
            return Err(ReserveRefusal::Global);
        }
        let owner_counter = match owner {
            Some(owner) => match self.owner_usage.get(owner) {
                Some(counter) => Some(counter),
                None => return Err(ReserveRefusal::Global),
            },
            None => None,
        };
        let owners = self.owner_usage.len();
        let share_requests = max_requests.div_ceil(owners);
        let share_bytes = max_bytes / owners;
        if let Some(counter) = owner_counter {
            let current = counter.load(Ordering::Acquire);
            if current != 0 {
                let next_requests = Self::packed_requests(current).checked_add(requests);
                let next_bytes = Self::packed_bytes(current).checked_add(bytes);
                if next_requests.is_none_or(|next| next > share_requests)
                    || next_bytes.is_none_or(|next| next > share_bytes)
                {
                    return Err(ReserveRefusal::Owner);
                }
            }
        }
        // One compare-exchange loop reserves both global limits only when both
        // committed limits fit, so a refused reservation holds no owner charge
        // to roll back and no transient charge can refuse another caller.
        match self.reserve_pair(requests, bytes, request_limit, byte_limit) {
            PairReserve::Reserved => {}
            PairReserve::Refused => return Err(ReserveRefusal::Global),
            PairReserve::Contended => {
                // No capacity changed: do not publish a spurious generation
                // bump. The caller's wait_admission parks with its deadline
                // intact and wakes on a real release or poison/stop.
                return Err(ReserveRefusal::Global);
            }
        }
        if let Some(counter) = owner_counter {
            match add_owner(counter, requests, bytes, share_requests, share_bytes) {
                OwnerCharge::Charged => {}
                OwnerCharge::Refused => {
                    // The global charge was committed even though this owner's
                    // share was full; publish its release so a caller refused
                    // against that transient charge retries instead of parking
                    // on an unchanged generation.
                    let _ = self.release_pair(requests, bytes);
                    self.note_progress();
                    return Err(ReserveRefusal::Owner);
                }
                OwnerCharge::Contended => {
                    // The global pair was already committed and visible before
                    // the owner CAS exhausted, so releasing it changes capacity
                    // observed by concurrent callers; publish that release so
                    // none parks on the unchanged generation.
                    let _ = self.release_pair(requests, bytes);
                    self.note_progress();
                    return Err(ReserveRefusal::Owner);
                }
            }
        }
        Ok(())
    }

    /// Add a request count and a byte charge to the packed word in an explicit
    /// bounded compare-and-exchange loop that only commits a pair inside both
    /// limits.
    ///
    /// `SeqCst`: the test-only admission pause sets `admission_paused` and
    /// then reads the word; one side of that handshake must observe the other,
    /// and only a total order over the flag and the word gives that on every
    /// architecture. A refused comparison runs against a committed word, so
    /// its refusal never depends on another caller's temporary charge.
    fn reserve_pair(
        &self,
        requests: usize,
        bytes: usize,
        request_limit: usize,
        byte_limit: usize,
    ) -> PairReserve {
        if requests == 0 && bytes == 0 {
            return PairReserve::Reserved;
        }
        let mut current = self.retained.load(Ordering::SeqCst);
        for _ in 0..global_cas_attempts() {
            let next_requests = match Self::packed_requests(current).checked_add(requests) {
                Some(next) if next <= request_limit => next,
                _ => return PairReserve::Refused,
            };
            let next_bytes = match Self::packed_bytes(current).checked_add(bytes) {
                Some(next) if next <= byte_limit => next,
                _ => return PairReserve::Refused,
            };
            let next = Self::packed(next_requests, next_bytes);
            match self.retained.compare_exchange_weak(
                current,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return PairReserve::Reserved,
                Err(actual) => current = actual,
            }
        }
        PairReserve::Contended
    }

    /// Release a request count and a byte charge from the packed word in one
    /// `fetch_sub`. False means accounting drift: one field would have gone
    /// below zero.
    ///
    /// A drift is detected from the word the subtraction replaced. The
    /// underflowed remainder it leaves is never used again, because the
    /// caller fails the authority closed.
    fn release_pair(&self, requests: usize, bytes: usize) -> bool {
        if requests == 0 && bytes == 0 {
            return true;
        }
        // AcqRel: publish the release to readers that check for idle state.
        let previous = self
            .retained
            .fetch_sub(Self::packed(requests, bytes), Ordering::AcqRel);
        Self::packed_requests(previous) >= requests && Self::packed_bytes(previous) >= bytes
    }

    /// Subtract a released pair and its owner attribution. False means
    /// accounting drift: one counter would have gone below zero.
    fn subtract(&self, requests: usize, bytes: usize, owner: Option<usize>) -> bool {
        let owner_ok = match owner.and_then(|owner| self.owner_usage.get(owner)) {
            // Release the owner charge before the global charge it is part of,
            // so the sum of owner charges never exceeds the global charge.
            Some(counter) => subtract_owner(counter, requests, bytes),
            None => true,
        };
        let pair_ok = self.release_pair(requests, bytes);
        owner_ok && pair_ok
    }

    /// Bytes charged to `owner` now. Acquire pairs with the release.
    #[cfg(test)]
    fn retained_owner_bytes(&self, owner: usize) -> usize {
        self.owner_usage.get(owner).map_or(0, |counter| {
            Self::packed_bytes(counter.load(Ordering::Acquire))
        })
    }

    /// Request credits reserved now. Acquire pairs with the release.
    fn retained_requests(&self) -> usize {
        Self::packed_requests(self.retained.load(Ordering::Acquire))
    }

    /// Byte charges reserved now. Acquire pairs with the release.
    #[cfg(test)]
    fn retained_bytes(&self) -> usize {
        Self::packed_bytes(self.retained.load(Ordering::Acquire))
    }

    /// Publish admission progress and wake registered waiters.
    ///
    /// `SeqCst` on the store and the load is required: the waiter performs the
    /// mirrored store-then-load, so a weaker order lets both sides miss each
    /// other. With `SeqCst` the generation add happens before the waiters read
    /// in one total order, so a waiter that registers after this read also
    /// observes the new generation.
    ///
    /// The add is not conditional on `waiters != 0`. A waiter registers after
    /// its own reservation was refused, so a release that lands between that
    /// refusal and the registration must still be visible through the
    /// generation. Skipping the add because the waiters read saw zero would
    /// hide it, and that reader would park until the next release. The add is
    /// one read-modify-write on a line that only parked waiters read.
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
/// A call's place among the calls waiting for the budget, ordered by when
/// each was first refused. Dropping it frees the turns it holds.
pub(super) struct Turn<'a> {
    state: &'a State,
    ticket: Option<u64>,
    claimed: SmallVec<[usize; 3]>,
}

impl<'a> Turn<'a> {
    pub(super) fn new(state: &'a State) -> Self {
        Self {
            state,
            ticket: None,
            claimed: SmallVec::new(),
        }
    }

    fn claim(&mut self, index: usize) {
        let admission = &self.state.admission;
        let Some(held) = admission.turns.get(index) else {
            return;
        };
        // Relaxed: tickets only order the waiters.
        let ticket = *self
            .ticket
            .get_or_insert_with(|| admission.tickets.fetch_add(1, Ordering::Relaxed));
        // Relaxed: see `reserve_in_turn`.
        held.fetch_min(ticket, Ordering::Relaxed);
        if !self.claimed.contains(&index) {
            self.claimed.push(index);
        }
    }

    /// Free the turns held and wake the calls behind them.
    pub(super) fn release(&mut self) {
        let Some(ticket) = self.ticket else {
            return;
        };
        let mut freed = false;
        for index in self.claimed.drain(..) {
            // Relaxed: the generation bump below publishes the release.
            freed |= self.state.admission.turns[index]
                .compare_exchange(ticket, u64::MAX, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok();
        }
        if freed {
            self.state.note_admission_progress();
        }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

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
#[cfg(test)]
pub(super) struct Credit {
    // Read by the flight and request holders in the parent module.
    pub(super) state: Arc<State>,
    pub(super) bytes: usize,
    pub(super) requests: usize,
    /// Owner attributed by a lane or batch reservation; `None` for the
    /// caller-inline route, which charges only the global pair.
    owner: Option<usize>,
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
    owner: Option<usize>,
    committed: bool,
}

impl Reservation {
    /// Publish this reservation as the charge of an admitted read.
    #[cfg(test)]
    pub(super) fn into_credit(mut self) -> Arc<Credit> {
        self.committed = true;
        Arc::new(Credit {
            state: Arc::clone(&self.state),
            requests: self.requests,
            bytes: self.bytes,
            owner: self.owner,
        })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        if !self
            .state
            .admission
            .subtract(self.requests, self.bytes, self.owner)
        {
            self.state
                .fail_accounting_drift("read admission credit refunded below zero");
        } else {
            // The pair was visible to concurrent checkers while it was held;
            // publish its release before any refused caller can park.
            self.state.note_admission_progress();
        }
    }
}

#[cfg(test)]
impl Drop for Credit {
    fn drop(&mut self) {
        if !self
            .state
            .admission
            .subtract(self.requests, self.bytes, self.owner)
        {
            self.state
                .fail_accounting_drift("read admission credit released below zero");
        }
        self.state.note_admission_progress();
    }
}

/// Subtract an owner's packed request and byte charge, refusing underflow.
fn subtract_owner(counter: &AtomicU64, requests: usize, bytes: usize) -> bool {
    if requests == 0 && bytes == 0 {
        return true;
    }
    let previous = counter.fetch_sub(
        ((bytes as u64) << REQUEST_BITS) | requests as u64,
        Ordering::AcqRel,
    );
    (previous & REQUEST_MASK) as usize >= requests && (previous >> REQUEST_BITS) as usize >= bytes
}

/// Outcome of one owner-charge compare-and-exchange loop.
enum OwnerCharge {
    Charged,
    Refused,
    Contended,
}

/// Add requests and bytes to one owner's packed share counter. Both limits
/// are hard shares, including for an owner that currently holds nothing.
fn add_owner(
    counter: &AtomicU64,
    requests: usize,
    bytes: usize,
    request_limit: usize,
    byte_limit: usize,
) -> OwnerCharge {
    if requests == 0 && bytes == 0 {
        return OwnerCharge::Charged;
    }
    let request_limit = request_limit.min(REQUEST_LIMIT);
    let byte_limit = byte_limit.min(BYTE_LIMIT);
    let mut current = counter.load(Ordering::SeqCst);
    for _ in 0..owner_cas_attempts() {
        let current_requests = (current & REQUEST_MASK) as usize;
        let current_bytes = (current >> REQUEST_BITS) as usize;
        let request_limit = if current == 0 {
            REQUEST_LIMIT
        } else {
            request_limit
        };
        let byte_limit = if current == 0 { BYTE_LIMIT } else { byte_limit };
        let Some(next_requests) = current_requests
            .checked_add(requests)
            .filter(|next| *next <= request_limit)
        else {
            return OwnerCharge::Refused;
        };
        let Some(next_bytes) = current_bytes
            .checked_add(bytes)
            .filter(|next| *next <= byte_limit)
        else {
            return OwnerCharge::Refused;
        };
        let next = ((next_bytes as u64) << REQUEST_BITS) | next_requests as u64;
        match counter.compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return OwnerCharge::Charged,
            Err(actual) => current = actual,
        }
    }
    OwnerCharge::Contended
}

impl State {
    /// Reserve one request credit and its byte charge together.
    ///
    /// A refused reservation is backpressure, not failure: the caller retries
    /// against the same deadline. Every exit path that discards the returned
    /// reservation refunds it silently, so a refusal never signals progress.
    #[cfg(test)]
    pub(super) fn reserve(
        self: &Arc<Self>,
        requests: usize,
        bytes: usize,
        max_requests: usize,
        max_bytes: usize,
    ) -> Option<Reservation> {
        self.try_reserve(None, requests, bytes, max_requests, max_bytes)
            .ok()
    }

    /// Reserve a pair and attribute its bytes to `owner`.
    ///
    /// The lane and batch submission path names its owner, so a page wave is
    /// charged to the owner's share. The caller-inline route reserves without
    /// an owner and charges the global pair only.
    pub(super) fn reserve_for_owner(
        self: &Arc<Self>,
        owner: usize,
        requests: usize,
        bytes: usize,
        max_requests: usize,
        max_bytes: usize,
    ) -> Result<Reservation, ReserveRefusal> {
        self.try_reserve(Some(owner), requests, bytes, max_requests, max_bytes)
    }

    fn try_reserve(
        self: &Arc<Self>,
        owner: Option<usize>,
        requests: usize,
        bytes: usize,
        max_requests: usize,
        max_bytes: usize,
    ) -> Result<Reservation, ReserveRefusal> {
        self.admission
            .try_reserve(requests, bytes, max_requests, max_bytes, owner)?;
        Ok(Reservation {
            state: Arc::clone(self),
            requests,
            bytes,
            owner,
            committed: false,
        })
    }

    /// [`Self::reserve_for_owner`] that lets older waiters go first. A refusal
    /// takes the turn of the budget that refused, unless an older call holds
    /// it; while a turn is held, younger calls are refused there, so a request
    /// that needs the whole budget gets it once the reads in flight end.
    pub(super) fn reserve_in_turn(
        self: &Arc<Self>,
        turn: &mut Turn<'_>,
        owner: usize,
        requests: usize,
        bytes: usize,
        max_requests: usize,
        max_bytes: usize,
    ) -> Result<Reservation, ReserveRefusal> {
        let global = self.admission.turns.len() - 1;
        let own = turn.ticket.unwrap_or(u64::MAX);
        // Relaxed: a turn orders waiters only, the budget words decide
        // capacity. A released turn is visible to a waiter that observed the
        // generation bump which follows it.
        for (index, refusal) in [
            (owner, ReserveRefusal::Owner),
            (global, ReserveRefusal::Global),
        ] {
            if self
                .admission
                .turns
                .get(index)
                .is_some_and(|held| held.load(Ordering::Relaxed) < own)
            {
                turn.claim(index);
                return Err(refusal);
            }
        }
        self.reserve_for_owner(owner, requests, bytes, max_requests, max_bytes)
            .inspect_err(|refusal| {
                turn.claim(match refusal {
                    ReserveRefusal::Owner => owner,
                    ReserveRefusal::Global => global,
                });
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
        self.admission.retained_requests()
    }

    /// Byte charges reserved now. Acquire pairs with the release.
    #[cfg(test)]
    pub(super) fn retained_bytes(&self) -> usize {
        self.admission.retained_bytes()
    }

    /// Bytes charged to `owner` now. Acquire pairs with the release.
    #[cfg(test)]
    pub(super) fn retained_owner_bytes(&self, owner: usize) -> usize {
        self.admission.retained_owner_bytes(owner)
    }

    /// Current admission progress counter.
    ///
    /// `SeqCst`: this load is the waiter's half of the progress handshake
    /// (see invariant 2), so it must take part in the same total order as the
    /// producer's generation add and waiters load.
    pub(super) fn admission_generation(&self) -> u64 {
        self.admission.generation.load(Ordering::SeqCst)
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
            return self.admission_wait_result(deadline);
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
                return self.admission_wait_result(deadline);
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
                return self.admission_wait_result(deadline);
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
    /// not as a successful wait; a progress wake after the deadline must still
    /// report the spent admission deadline instead of retrying forever.
    /// Acquire pairs with the poison and stop stores.
    fn admission_wait_result(&self, deadline: Option<Instant>) -> Result<(), LocalDbError> {
        if self.failed.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(deadline_error("remote read admission deadline expired"));
        }
        Ok(())
    }
}
