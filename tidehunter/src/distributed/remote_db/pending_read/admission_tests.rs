//! Admission credit and per-owner flight registry coverage.
//!
//! These are unit tests of the in-module types: the credit reservation races,
//! the park protocol, the per-owner registries and the owner submission handle.
//! They need no owner connection and no fixture file, so they are deterministic
//! and cheap. A wait that must happen follows an observed counter or signal;
//! no test uses a sleep as a premise.

use super::admission::with_cas_attempt_limits;
use super::*;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use std::sync::Barrier;

/// The one patience bound of this module: how long a test waits for progress
/// that must happen.
const WAIT: Duration = Duration::from_secs(10);

#[cfg(test)]
impl State {
    /// A state with `owners` registries of `slots_per_owner` flight slots and
    /// no lanes or reactors. Only admission, registry and signal behaviour
    /// uses it.
    pub(super) fn for_test(owners: usize, slots_per_owner: usize) -> Arc<Self> {
        let owners = owners.max(1);
        let slots_per_owner = slots_per_owner.max(1);
        Arc::new(Self {
            failed: AtomicBool::new(false),
            first_failure: Arc::new(std::sync::OnceLock::new()),
            live_inline_reads: false,
            max_inline_reads_per_lane:
                crate::distributed::remote_db::RemoteDatabaseConfig::DEFAULT_MAX_INLINE_READS_PER_LANE,
            read_lanes: 1,
            pin_read_lanes: false,
            serving_generation: Arc::new(AtomicU64::new(1)),
            live_drains: AtomicUsize::new(0),
            live_unreleased: Mutex::new(Vec::new()),
            live_pool: Mutex::new(None),
            stopped: AtomicBool::new(false),
            admission: super::admission::Admission::new(owners),
            admission_paused: AtomicBool::new(false),
            admission_wait_pause: Mutex::new(None),
            flight_ready: (0..slots_per_owner * owners)
                .map(|_| FlightSignal::new())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            inline_wakers: (0..slots_per_owner * owners)
                .map(|_| Mutex::new(Weak::new()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            live_read_submissions: AtomicU64::new(0),
            diagnostics: ReadDiagnostics::with_lanes(owners),
            trace: Arc::new(ReadTrace::default()),
            owner_diagnostics: (0..owners)
                .map(|owner| (owner as u32, ReadDiagnostics::with_lanes(1)))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            flights: (0..owners)
                .map(|owner| FlightRegistry::new(owner * slots_per_owner, slots_per_owner))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            lane_work: (0..owners)
                .map(|_| Arc::new(LaneWorkWait::new()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            lane_bias_limit: 1,
            coalesced_members: AtomicU64::new(0),
            flight_metadata_bytes: 0,
            inline_leader_pause: Mutex::new(None),
            inline_follower_pause: Mutex::new(None),
            worker_shutdown_waiting: (0..owners)
                .map(|_| AtomicBool::new(false))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            inline_retirement_pause: Mutex::new(None),
            inline_pause: Mutex::new(None),
            completion_pause: Mutex::new(None),
            reactor_pause: (0..owners)
                .map(|_| Mutex::new(None))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            idle_wait_enters: super::test_support::IdleWaitEnters::new(owners),
            idle_spin_hits: AtomicU64::new(0),
            idle_parks: AtomicU64::new(0),
        })
    }
}

pub(super) fn position(partition: u32, offset: u64) -> VersionPosition {
    VersionPosition {
        batch: BatchVersion {
            epoch: 1,
            sequence: offset,
        },
        operation_index: 0,
        payload_crc: 0,
        address: PhysicalValueAddress {
            partition,
            segment_generation: 1,
            offset,
            len: 8,
        },
    }
}

/// Reserve and release from many threads at once. The pair never shows more
/// than the configured limit, every reservation is released, and an oversized
/// single reservation is refused.
#[test]
fn reserve_and_release_races_keep_one_budget() {
    const THREADS: usize = 8;
    const MAX_REQUESTS: usize = 8;
    const UNIT: usize = 4096;
    let max_bytes = MAX_REQUESTS * UNIT;
    let state = State::for_test(1, 8);
    let saw_oversized = state
        .reserve(1, max_bytes + 1, MAX_REQUESTS, max_bytes)
        .is_none();
    assert!(saw_oversized, "a charge above the byte budget is refused");
    let saw_too_many = state
        .reserve(MAX_REQUESTS + 1, 1, MAX_REQUESTS, max_bytes)
        .is_none();
    assert!(
        saw_too_many,
        "a request count above the request budget is refused"
    );

    for _ in 0..64 {
        let held = state
            .reserve(1, UNIT, MAX_REQUESTS, max_bytes)
            .expect("the budget is empty at the start of a round")
            .into_credit();
        assert_eq!(
            state.retained_requests(),
            1,
            "one reservation is charged once"
        );
        assert_eq!(
            state.retained_bytes(),
            UNIT,
            "one reservation charges its bytes"
        );
        drop(held);
        assert_eq!(
            state.retained_requests(),
            0,
            "the last owner releases the request credit"
        );
        assert_eq!(
            state.retained_bytes(),
            0,
            "the last owner releases the byte charge"
        );
    }

    // Two barriers make the held state observable: every thread reserves and
    // waits for the count check, and the main thread asserts before it releases
    // the threads to drop their credits.
    let reserved = Barrier::new(THREADS + 1);
    let release = Barrier::new(THREADS + 1);
    let observed_max = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(THREADS);
        for _ in 0..THREADS {
            handles.push(scope.spawn(|| {
                let credit = loop {
                    observed_max.fetch_max(state.retained_bytes(), Ordering::Relaxed);
                    if let Some(credit) = state.reserve(1, UNIT, MAX_REQUESTS, max_bytes) {
                        break credit.into_credit();
                    }
                };
                observed_max.fetch_max(state.retained_bytes(), Ordering::Relaxed);
                reserved.wait();
                release.wait();
                drop(credit);
            }));
        }
        reserved.wait();
        assert_eq!(
            state.retained_requests(),
            THREADS,
            "every thread holds exactly one credit"
        );
        assert_eq!(
            state.retained_bytes(),
            THREADS * UNIT,
            "the live byte charge equals the held credits"
        );
        assert!(
            state.reserve(1, UNIT, MAX_REQUESTS, max_bytes).is_none(),
            "a full budget refuses one more reservation"
        );
        release.wait();
        for handle in handles {
            handle.join().expect("a reservation thread does not panic");
        }
    });
    assert!(
        observed_max.load(Ordering::Relaxed) <= max_bytes,
        "the observed live charge never exceeds the byte budget"
    );
    assert_eq!(
        state.retained_requests(),
        0,
        "all credits released after the threads exited"
    );
}

/// One completion wakes every registered waiter exactly once, and no waiter
/// misses the wake.
#[test]
fn one_progress_wake_reaches_sixty_four_waiters() {
    const WAITERS: usize = 64;
    let state = State::for_test(1, WAITERS);
    let observed = state.admission_generation();
    let deadline = Instant::now() + WAIT;
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(WAITERS);
        for _ in 0..WAITERS {
            handles.push(scope.spawn(|| state.wait_admission(observed, Some(deadline))));
        }
        // Progress, not time: wait until every thread has registered.
        while state.admission_waiters() < WAITERS {
            assert!(
                Instant::now() < deadline,
                "every waiter registers within the test bound"
            );
            std::thread::yield_now();
        }
        assert!(
            state.note_admission_progress(),
            "one wake is emitted for the registered waiters"
        );
        for handle in handles {
            handle
                .join()
                .expect("a waiter thread does not panic")
                .expect("admission progress ends the park with success");
        }
    });
    assert_eq!(
        state.admission_waiters(),
        0,
        "every waiter unregisters on return"
    );
    assert_eq!(
        state.diagnostics.admission_wakes.load(Ordering::Relaxed),
        1,
        "one progress report emits one wake"
    );
}

/// Many waiters and a producer race the register/release handshake with no
/// deadline. Every waiter must finish every round: a lost wake-up would strand
/// a parked reader forever.
///
/// The producer bumps until every waiter reports completion, so the loop is
/// progress-bound rather than time-bound. A fixed bump budget turns a stranded
/// reader into a failure instead of a hung test, and the safety wake reports
/// it as `lost`.
#[test]
fn waiters_and_progress_race_without_stranding_a_reader() {
    const WAITERS: usize = 16;
    const ROUNDS: usize = 64;
    let state = State::for_test(1, 8);
    let done = AtomicUsize::new(0);
    let lost = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..WAITERS {
            scope.spawn(|| {
                for _ in 0..ROUNDS {
                    let observed = state.admission_generation();
                    if state.wait_admission(observed, None).is_err() {
                        // Only the safety wake stops a wait with `None`; a
                        // correct handshake never reaches it.
                        return;
                    }
                }
                done.fetch_add(1, Ordering::AcqRel);
            });
        }
        // One bump per waiter round plus alignment slack. A correct handshake
        // needs at most one bump per wait, so the budget cannot expire.
        let mut budget = WAITERS * ROUNDS * 8 + 1024;
        while done.load(Ordering::Acquire) < WAITERS {
            if budget == 0 {
                lost.store(true, Ordering::Release);
                // Release every stranded waiter so the scope can join.
                state.poison();
                break;
            }
            state.note_admission_progress();
            budget -= 1;
            std::thread::yield_now();
        }
    });
    assert!(
        !lost.load(Ordering::Acquire),
        "the producer never exhausted its wake budget: no waiter was stranded"
    );
    assert_eq!(
        done.load(Ordering::Acquire),
        WAITERS,
        "every waiter finished every round"
    );
    assert_eq!(
        state.admission_waiters(),
        0,
        "every waiter unregisters on return"
    );
}

/// Poison wakes every registered waiter, and each reports the typed failure
/// instead of returning success.
#[test]
fn poison_wakes_every_waiter() {
    const WAITERS: usize = 64;
    let state = State::for_test(1, WAITERS);
    let observed = state.admission_generation();
    let deadline = Instant::now() + WAIT;
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(WAITERS);
        for _ in 0..WAITERS {
            handles.push(scope.spawn(|| state.wait_admission(observed, Some(deadline))));
        }
        while state.admission_waiters() < WAITERS {
            assert!(
                Instant::now() < deadline,
                "every waiter registers within the test bound"
            );
            std::thread::yield_now();
        }
        state.poison();
        for handle in handles {
            let error = handle
                .join()
                .expect("a waiter thread does not panic")
                .expect_err("poison ends every park with an error");
            assert!(
                error.message().contains("poisoned"),
                "the waiter reports the poison: {error}"
            );
        }
    });
    assert_eq!(
        state.admission_waiters(),
        0,
        "every waiter unregisters on return"
    );
}

pub(super) fn flight_for(
    state: &Arc<State>,
    node: usize,
    slot: usize,
    positions: Vec<VersionPosition>,
) -> Arc<ReadFlight> {
    let credit = state
        .reserve(0, 0, usize::MAX, usize::MAX)
        .expect("a zero charge always reserves")
        .into_credit();
    Arc::new(ReadFlight {
        node,
        positions: SmallVec::from_vec(positions),
        slot,
        inline: AtomicBool::new(false),
        inline_handback: AtomicBool::new(false),
        completion: FlightCompletion::new(),
        io_deadline: IoDeadline::new(),
        _credit: credit,
    })
}

/// A position names one owner: the same position coalesces inside its owner's
/// registry and never across two owners. Slots are claimed first, so the
/// fingerprint index can place each flight in its probe window.
#[test]
fn coalescing_is_exact_per_owner() {
    let state = State::for_test(2, 8);
    let shared = position(7, 4096);
    let other = position(7, 8192);
    let slot = |node: usize, position: &VersionPosition| {
        state.flights[node]
            .claim_slot(node, position, &state.flight_ready)
            .expect("a free slot is claimable")
    };
    let first_slot = slot(0, &shared);
    let first = flight_for(&state, 0, first_slot, vec![shared]);
    let second_slot = slot(1, &shared);
    let second = flight_for(&state, 1, second_slot, vec![shared]);
    let third_slot = slot(0, &other);
    let third = flight_for(&state, 0, third_slot, vec![other]);
    state.flights[0].insert(&first);
    state.flights[1].insert(&second);
    state.flights[0].insert(&third);

    let (found, member) = state.flights[0]
        .find(0, &shared, false)
        .expect("owner 0 serves its own flight");
    assert!(
        Arc::ptr_eq(&found, &first),
        "owner 0 returns its own flight for the shared position"
    );
    assert_eq!(member, 0, "the member index is exact");
    let (found, _) = state.flights[1]
        .find(1, &shared, false)
        .expect("owner 1 serves its own flight");
    assert!(
        Arc::ptr_eq(&found, &second),
        "owner 1 returns its own flight, not owner 0's"
    );
    assert!(
        state.flights[1].find(0, &shared, false).is_none(),
        "owner 1 never answers for owner 0"
    );
    assert!(
        state.flights[0].find(0, &other, false).is_some(),
        "a second position in one owner stays addressable"
    );
    // Slots are per owner: owner 1's global slot maps into owner 1's
    // registry, never into owner 0's.
    assert!(
        (8..16).contains(&second.slot),
        "owner 1's slot {} lies in its global range",
        second.slot
    );
    assert_eq!(
        state.flights[1].local(second.slot),
        Some(second.slot - 8),
        "owner 1's registry maps its global slot to its local slot"
    );
    assert_eq!(
        state.flights[0].local(second.slot),
        None,
        "owner 0's registry does not own owner 1's slot"
    );
}

/// A cleared owner handle is stale: it fails closed and never reaches another
/// owner's reactor, and a reopened service uses a new handle.
#[test]
fn a_stale_owner_handle_fails_after_close() {
    let (first, _first_rx) = mpsc::sync_channel::<ReadCommand>(1);
    let (second, _second_rx) = mpsc::sync_channel::<ReadCommand>(1);
    let handles = vec![ReactorHandle::new(first), ReactorHandle::new(second)].into_boxed_slice();
    assert!(
        handles[0].sender().is_some(),
        "an open owner handle submits"
    );
    handles[0].clear();
    assert!(
        handles[0].sender().is_none(),
        "a cleared owner handle is stale and must fail"
    );
    assert!(
        handles[1].sender().is_some(),
        "closing one owner leaves every other owner usable"
    );
    // Reopen: the new service owns a fresh handle; the stale one stays closed.
    let (reopened, _reopened_rx) = mpsc::sync_channel::<ReadCommand>(1);
    let reopened = ReactorHandle::new(reopened);
    assert!(
        reopened.sender().is_some(),
        "a reopened service submits through its new handle"
    );
    assert!(
        handles[0].sender().is_none(),
        "the stale handle never becomes usable again"
    );
}

/// Concurrent byte reservations never commit more than the budget under
/// fixed contention.
///
/// Every thread starts at one barrier and performs a fixed number of
/// reserve/release attempts, so the test has no rendezvous, no sleep and no
/// wall-clock bound. Each reservation asks for three units of a budget that
/// holds eight, so successes and refusals both occur on the compare-exchange
/// pair. A compare-exchange commits only a pair that fits the committed word,
/// so the live byte and request counters never exceed their limits; the state
/// counters are sampled after every attempt while the charge is live, and each
/// sample must stay within the budget.
#[test]
fn byte_budget_is_never_over_reserved_under_contention() {
    const THREADS: usize = 8;
    const ATTEMPTS: usize = 1000;
    const UNIT: usize = 8192;
    const CHARGE: usize = 3 * UNIT;
    let max_bytes = THREADS * UNIT;
    let state = State::for_test(1, THREADS);
    let observed_bytes = AtomicUsize::new(0);
    let observed_requests = AtomicUsize::new(0);
    let admitted = AtomicUsize::new(0);
    // Live credits the test itself holds. The engine releases a credit's bytes
    // before its request slot, so a paired read of the two counters can show a
    // larger request count than the byte charge supports; the credit count is
    // the consistent measure of concurrent reservations.
    let live = AtomicUsize::new(0);
    let observed_live = AtomicUsize::new(0);
    let start = Barrier::new(THREADS);
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                start.wait();
                for _ in 0..ATTEMPTS {
                    let Some(reservation) = state.reserve(1, CHARGE, THREADS, max_bytes) else {
                        // A refusal is load: the committed word did not fit
                        // the reservation.
                        continue;
                    };
                    let credit = reservation.into_credit();
                    admitted.fetch_add(1, Ordering::Relaxed);
                    let held = live.fetch_add(1, Ordering::AcqRel) + 1;
                    observed_live.fetch_max(held, Ordering::Relaxed);
                    observed_bytes.fetch_max(state.retained_bytes(), Ordering::Relaxed);
                    observed_requests.fetch_max(state.retained_requests(), Ordering::Relaxed);
                    live.fetch_sub(1, Ordering::AcqRel);
                    drop(credit);
                }
            });
        }
    });
    assert!(
        admitted.load(Ordering::Relaxed) > 0,
        "the contended pair must admit at least one reservation"
    );
    assert!(
        observed_live.load(Ordering::Relaxed) <= 2,
        "a three-of-eight charge holds at most two credits at once, saw {}",
        observed_live.load(Ordering::Relaxed)
    );
    assert!(
        observed_bytes.load(Ordering::Relaxed) >= CHARGE,
        "the live byte counter reflects the held credits"
    );
    assert!(
        observed_bytes.load(Ordering::Relaxed) <= max_bytes,
        "the live byte counter never exceeded the budget: {} > {max_bytes}",
        observed_bytes.load(Ordering::Relaxed)
    );
    assert!(
        observed_requests.load(Ordering::Relaxed) <= THREADS,
        "the live request counter never exceeded its limit: {} > {THREADS}",
        observed_requests.load(Ordering::Relaxed)
    );
    assert_eq!(
        state.retained_bytes(),
        0,
        "every byte reservation is released"
    );
    assert_eq!(
        state.retained_requests(),
        0,
        "every request credit is released"
    );
}

/// Two owners against one tight budget: each owner is admitted up to its own
/// byte share, a share overflow is refused as owner pressure, and the global
/// cap still refuses every reservation that would exceed it.
#[test]
fn an_owner_is_admitted_up_to_its_share_under_one_budget() {
    const UNIT: usize = 4096;
    let state = State::for_test(2, 8);
    let max_requests = 64;
    let max_bytes = 8 * UNIT;
    let unit = |units: usize, owner: usize| {
        state.reserve_for_owner(owner, units, units * UNIT, max_requests, max_bytes)
    };

    // Owner 0 fills exactly its share of four units.
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(unit(1, 0).expect("an owner is admitted up to its share"));
    }
    assert_eq!(
        state.retained_owner_bytes(0),
        4 * UNIT,
        "owner 0 holds exactly its share"
    );
    assert!(
        matches!(unit(1, 0), Err(ReserveRefusal::Owner)),
        "one unit above the owner share is refused as owner pressure"
    );
    assert_eq!(
        state.retained_bytes(),
        4 * UNIT,
        "the refused owner reservation leaves the global charge unchanged"
    );

    // Owner 1 has its own share inside the remaining global budget.
    for _ in 0..3 {
        held.push(unit(1, 1).expect("owner 1 has its own share"));
    }
    assert!(
        matches!(unit(2, 1), Err(ReserveRefusal::Global)),
        "a reservation that would exceed the global cap is refused as global pressure"
    );
    held.push(unit(1, 1).expect("the last unit fits the share and the cap"));
    assert_eq!(
        state.retained_bytes(),
        max_bytes,
        "the global cap is exactly reached, never exceeded"
    );
    assert!(
        matches!(unit(1, 0), Err(ReserveRefusal::Global)),
        "a full global budget refuses even an owner that is under no share pressure"
    );
    drop(held);
    assert_eq!(
        (state.retained_bytes(), state.retained_requests()),
        (0, 0),
        "every credit releases both its owner charge and the global pair"
    );
    assert_eq!(
        (state.retained_owner_bytes(0), state.retained_owner_bytes(1)),
        (0, 0),
        "every owner charge is released with its credit"
    );
}

/// The progress rule: an owner that holds nothing may take more than its share
/// in one reservation, bounded by the global cap, so one wide page goes in one
/// wave. The next reservation for that owner is back under the share rule.
#[test]
fn an_empty_owner_may_exceed_its_share_once() {
    const UNIT: usize = 4096;
    let state = State::for_test(2, 8);
    let max_requests = 64;
    let max_bytes = 8 * UNIT;
    let wide = state
        .reserve_for_owner(0, 1, 5 * UNIT, max_requests, max_bytes)
        .expect("an empty owner may take more than its share");
    assert_eq!(
        state.retained_owner_bytes(0),
        5 * UNIT,
        "the wide page is charged to its owner"
    );
    assert!(
        matches!(
            state.reserve_for_owner(0, 1, UNIT, max_requests, max_bytes),
            Err(ReserveRefusal::Owner)
        ),
        "the owner is back under its share rule while it retains bytes"
    );
    assert_eq!(
        state.retained_bytes(),
        5 * UNIT,
        "the refused reservation holds nothing"
    );
    drop(wide);
    assert_eq!(
        state.retained_owner_bytes(0),
        0,
        "dropping the wide page releases its owner charge"
    );
    assert!(
        state
            .reserve_for_owner(0, 1, 5 * UNIT, max_requests, max_bytes)
            .is_ok(),
        "the progress rule applies again once the owner holds nothing"
    );
}

/// Both owners reserve and release concurrently under a tight budget: the
/// global charge never exceeds the cap and neither owner's charge exceeds its
/// share. Each thread holds one unit at a time, so the held charge is bounded
/// by the thread count and the wait for a unit follows observed releases.
#[test]
fn two_owners_never_exceed_the_cap_or_their_share() {
    const THREADS: usize = 8;
    const ROUNDS: usize = 64;
    const UNIT: usize = 4096;
    const MAX_REQUESTS: usize = 64;
    const SHARE_UNITS: usize = 4;
    // A thread that cannot reserve for this many attempts is not waiting on a
    // release but is starved by an accounting bug.
    const ATTEMPT_BOUND: usize = 1_000_000;
    let max_bytes = 2 * SHARE_UNITS * UNIT;
    let state = State::for_test(2, 8);
    let observed_bytes = AtomicUsize::new(0);
    let observed_owner = [AtomicUsize::new(0), AtomicUsize::new(0)];
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let state = &state;
            let observed_bytes = &observed_bytes;
            let observed_owner = &observed_owner;
            scope.spawn(move || {
                let owner = thread % 2;
                for round in 0..ROUNDS {
                    let mut attempts = 0;
                    let reservation = loop {
                        match state.reserve_for_owner(owner, 1, UNIT, MAX_REQUESTS, max_bytes) {
                            Ok(reservation) => break reservation,
                            Err(_) => {
                                attempts += 1;
                                assert!(
                                    attempts < ATTEMPT_BOUND,
                                    "thread {thread} round {round} was starved of a released unit"
                                );
                                observed_bytes.fetch_max(state.retained_bytes(), Ordering::Relaxed);
                                observed_owner[owner].fetch_max(
                                    state.retained_owner_bytes(owner),
                                    Ordering::Relaxed,
                                );
                                std::thread::yield_now();
                            }
                        }
                    };
                    let credit = reservation.into_credit();
                    observed_bytes.fetch_max(state.retained_bytes(), Ordering::Relaxed);
                    observed_owner[owner]
                        .fetch_max(state.retained_owner_bytes(owner), Ordering::Relaxed);
                    drop(credit);
                }
            });
        }
    });
    assert!(
        observed_bytes.load(Ordering::Relaxed) <= max_bytes,
        "the observed global charge never exceeded the cap"
    );
    for (owner, observed) in observed_owner.iter().enumerate() {
        assert!(
            observed.load(Ordering::Relaxed) <= SHARE_UNITS * UNIT,
            "owner {owner} never exceeded its share: {} > {}",
            observed.load(Ordering::Relaxed),
            SHARE_UNITS * UNIT
        );
    }
    assert_eq!(
        state.retained_bytes(),
        0,
        "every concurrent credit released its charge"
    );
    assert_eq!(
        (state.retained_owner_bytes(0), state.retained_owner_bytes(1)),
        (0, 0),
        "every concurrent credit released its owner charge"
    );
}

/// Per-owner flight slots are not divided by the owner count: each owner may
/// use the configured global request bound, while metadata remains inside the
/// pending-read byte budget.
#[test]
fn flight_slots_are_not_divided_across_owners() {
    let (owner_slots, total_slots, metadata) =
        ReadService::flight_slot_layout(256, 64 * 1024 * 1024, 5).expect("the layout fits");
    assert_eq!(
        owner_slots, 256,
        "one owner may use the full configured request bound"
    );
    assert_eq!(
        total_slots,
        256 * 5,
        "each owner's registry reserves its own slot allowance"
    );
    assert!(
        metadata < 64 * 1024 * 1024,
        "the five owner registries stay inside the pending byte budget: {metadata}"
    );
    assert!(
        ReadService::flight_slot_layout(1, ReadService::MIN_FLIGHT_BYTES, 5).is_err(),
        "five owner registries must still fail closed when the byte budget cannot hold them"
    );
}

/// Concurrent reservations of a free budget all succeed: contention alone is
/// never a refusal, and the limit is reached only when the committed credits
/// actually fill it.
///
/// 128 contending callers exceed the 64-attempt bound of the old
/// compare-exchange loop, so that implementation could refuse a free budget
/// and fail this test.
#[test]
fn contention_never_refuses_a_free_admission_budget() {
    const THREADS: usize = 128;
    const ROUNDS: usize = 4;
    let state = State::for_test(1, THREADS);
    for _ in 0..ROUNDS {
        let barrier = Barrier::new(THREADS);
        let admitted = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    barrier.wait();
                    let reservation = state
                        .reserve(1, 4096, THREADS, THREADS * 4096)
                        .expect("a free request budget admits every concurrent caller");
                    admitted.fetch_add(1, Ordering::Relaxed);
                    drop(reservation);
                });
            }
        });
        assert_eq!(
            admitted.load(Ordering::Relaxed),
            THREADS,
            "every caller admitted exactly once"
        );
    }
    assert_eq!(state.retained_requests(), 0, "all credits were released");

    // While the single request credit is held, every contender is refused;
    // after its release, one reservation is admitted again.
    const HELD_BYTES: usize = 4096;
    let held = state
        .reserve(1, HELD_BYTES, 1, HELD_BYTES)
        .expect("the empty budget admits one credit")
        .into_credit();
    let contended = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                assert!(
                    state.reserve(1, HELD_BYTES, 1, HELD_BYTES).is_none(),
                    "a full request budget refuses every contender"
                );
                contended.fetch_add(1, Ordering::Relaxed);
            });
        }
    });
    assert_eq!(
        contended.load(Ordering::Relaxed),
        THREADS,
        "every contender observed the reached limit"
    );
    drop(held);
    assert!(
        state.reserve(1, HELD_BYTES, 1, HELD_BYTES).is_some(),
        "the released credit admits a new reservation"
    );
}

/// A progress wake on the fast path must still report a spent deadline
/// instead of returning success and retrying past it.
#[test]
fn fast_progress_wake_observes_a_spent_deadline() {
    let state = State::for_test(1, 8);
    let observed = state.admission_generation();
    assert!(
        !state.note_admission_progress(),
        "no waiter is registered, so the progress bump publishes without a park wake"
    );
    let error = state
        .wait_admission(observed, Some(Instant::now()))
        .expect_err("the fast path must report the spent admission deadline");
    assert!(
        error.message().contains("admission deadline expired"),
        "unexpected error for a spent deadline: {}",
        error.message()
    );
}

/// A global CAS exhaustion commits nothing and must not bump the generation;
/// the caller parks with its deadline instead of self-waking.
#[test]
fn global_cas_exhaustion_does_not_advance_generation() {
    let state = State::for_test(1, 8);
    let observed = state.admission_generation();
    let result = with_cas_attempt_limits(Some(0), None, || {
        state.reserve_for_owner(0, 1, 4096, 8, 8 * 4096)
    });
    assert!(
        matches!(result, Err(ReserveRefusal::Global)),
        "exhausting the global CAS is global backpressure"
    );
    assert_eq!(
        state.retained_bytes(),
        0,
        "an exhausted global CAS committed nothing"
    );
    assert_eq!(
        state.retained_requests(),
        0,
        "an exhausted global CAS committed no request credit"
    );
    assert_eq!(
        state.admission_generation(),
        observed,
        "an exhausted global CAS does not publish a spurious progress bump"
    );
}

/// An owner CAS exhaustion happens after the global pair was committed and
/// visible; releasing it must publish progress so a concurrent waiter does
/// not park on the unchanged generation.
#[test]
fn owner_cas_exhaustion_releases_global_pair_and_publishes_progress() {
    let state = State::for_test(1, 8);
    let observed = state.admission_generation();
    let result = with_cas_attempt_limits(None, Some(0), || {
        state.reserve_for_owner(0, 1, 4096, 8, 8 * 4096)
    });
    assert!(
        matches!(result, Err(ReserveRefusal::Owner)),
        "exhausting the owner CAS is owner backpressure"
    );
    assert_eq!(
        state.retained_bytes(),
        0,
        "the committed global pair is released on owner CAS exhaustion"
    );
    assert_eq!(
        state.retained_requests(),
        0,
        "the committed request credit is released on owner CAS exhaustion"
    );
    assert_eq!(
        state.retained_owner_bytes(0),
        0,
        "no owner charge was committed on exhaustion"
    );
    assert_eq!(
        state.admission_generation(),
        observed + 1,
        "releasing the visible global pair publishes one progress bump"
    );
}

/// A release that lands between a reader's refused reservation and its
/// registration is not lost.
///
/// This is the interleaving that forbids skipping the generation add when no
/// waiter is registered: the producer's waiters load runs before the
/// registration, so only the unconditional add can make its release visible.
/// The reader performs the same three steps in the same order: observe, be
/// refused, then register and re-read.
#[test]
fn a_release_before_registration_is_not_lost() {
    const MAX_REQUESTS: usize = 1;
    const MAX_BYTES: usize = 4096;
    // A short deadline turns a lost wake-up into a fast failure, not a hang.
    const FAILURE_BOUND: Duration = Duration::from_secs(2);
    let state = State::for_test(1, 8);
    let held = state
        .reserve(MAX_REQUESTS, MAX_BYTES, MAX_REQUESTS, MAX_BYTES)
        .expect("the first read holds the whole budget")
        .into_credit();
    let observed = state.admission_generation();
    assert!(
        state
            .reserve(MAX_REQUESTS, MAX_BYTES, MAX_REQUESTS, MAX_BYTES)
            .is_none(),
        "the second read is refused while the first holds the budget"
    );
    // The release runs before the reader registers, as it does when the
    // producer's waiters load runs between the refusal and the registration.
    drop(held);
    state
        .wait_admission(observed, Some(Instant::now() + FAILURE_BOUND))
        .expect("the release after the observed generation ends the wait");
    assert_eq!(
        state.admission_waiters(),
        0,
        "the reader leaves the wait unregistered"
    );
    assert_eq!(state.retained_bytes(), 0, "the release returned every byte");
}

/// An uncommitted reservation that is refused after its charge was taken
/// publishes its release, so a concurrent checker cannot park on an unchanged
/// generation.
#[test]
fn a_refused_reservation_release_advances_the_generation() {
    let state = State::for_test(1, 4);
    let observed = state.admission_generation();
    let reservation = state
        .reserve(1, 4096, 4, 4 * 4096)
        .expect("a free budget reserves one credit");
    assert_eq!(state.retained_bytes(), 4096);
    drop(reservation);
    assert_ne!(
        state.admission_generation(),
        observed,
        "refusing the uncommitted reservation advanced the generation"
    );
    assert_eq!(
        (state.retained_requests(), state.retained_bytes()),
        (0, 0),
        "the refused reservation returned both packed fields"
    );
}

/// The packed word keeps both limits: a full request budget refuses a
/// reservation that would fit the bytes, and the byte budget refuses one that
/// would fit the count.
#[test]
fn each_packed_field_refuses_on_its_own() {
    let state = State::for_test(1, 8);
    let requests = state
        .reserve(2, 0, 2, 1 << 20)
        .expect("two request credits fit");
    assert!(
        state.reserve(1, 0, 2, 1 << 20).is_none(),
        "the count limit refuses a third credit while bytes are free"
    );
    assert_eq!(
        state.retained_requests(),
        2,
        "the refused reservation holds no request credit"
    );
    assert_eq!(state.retained_bytes(), 0);
    drop(requests);
    assert_eq!(state.retained_requests(), 0, "every credit is released");

    let bytes = state
        .reserve(0, 4096, 2, 4096)
        .expect("one charge fits the byte limit");
    assert!(
        state.reserve(0, 1, 2, 4096).is_none(),
        "the byte limit refuses one more byte while the count is free"
    );
    drop(bytes);
    assert_eq!(
        (state.retained_requests(), state.retained_bytes()),
        (0, 0),
        "both fields return to zero"
    );
}

/// A charge wider than one packed field is refused, never truncated into the
/// other field.
#[test]
fn a_charge_wider_than_the_packed_field_is_refused() {
    let state = State::for_test(1, 8);
    let wide = state
        .reserve(1, super::admission::BYTE_LIMIT, usize::MAX, usize::MAX)
        .expect("a field-wide byte charge fits exactly");
    assert_eq!(state.retained_bytes(), super::admission::BYTE_LIMIT);
    drop(wide);
    assert!(
        state
            .reserve(1, super::admission::BYTE_LIMIT + 1, usize::MAX, usize::MAX)
            .is_none(),
        "one byte above the byte field is refused"
    );
    assert!(
        state
            .reserve(
                super::admission::REQUEST_LIMIT + 1,
                0,
                usize::MAX,
                usize::MAX
            )
            .is_none(),
        "one request above the request field is refused"
    );
    assert_eq!(
        (state.retained_requests(), state.retained_bytes()),
        (0, 0),
        "a refused charge leaves both fields untouched"
    );
}

/// The fingerprint index hashes deterministically and spreads, and a claimed
/// slot in a position's window resolves to its flight. A slot outside the
/// window is a coalescing miss, never an error.
#[test]
fn the_fingerprint_index_hashes_deterministically_and_spreads() {
    let first = FlightRegistry::new(0, 256);
    let second = FlightRegistry::new(0, 256);
    let mut used = std::collections::HashSet::new();
    for offset in 0..256u64 {
        let position = position(3, offset * 8);
        let fingerprint = first.fingerprint(3, &position);
        assert_eq!(
            fingerprint,
            second.fingerprint(3, &position),
            "two registries hash one position to the same key"
        );
        assert_ne!(fingerprint, 0, "zero is the table's no-key value");
        used.insert(first.index.window_start(fingerprint));
    }
    assert!(
        used.len() > 128,
        "256 distinct positions spread over the index: {} starts used",
        used.len()
    );

    // One fresh registry per position: an empty table always has a free slot
    // in the position's own window, so the flight is indexable.
    for offset in 0..8u64 {
        let state = State::for_test(1, 64);
        let position = position(3, offset * 8);
        let slot = state.flights[0]
            .claim_slot(0, &position, &state.flight_ready)
            .expect("a free slot is claimable");
        let flight = flight_for(&state, 0, slot, vec![position]);
        state.flights[0].insert(&flight);
        let (found, member) = state.flights[0]
            .find(0, &position, false)
            .expect("an inserted position resolves");
        assert!(
            Arc::ptr_eq(&found, &flight),
            "the claimed slot resolves to its own flight"
        );
        assert_eq!(member, 0, "the member index is exact");
    }
}
