//! The flight wait's no-lost-wake contract: a completion published before the
//! waiter takes the subscription lock, or while it is parked, must be observed,
//! and the deadline must still end a wait nobody completes.
use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;

/// A completion published before the wait is seen by the recheck under the
/// subscription lock: the wait returns true instead of sleeping until its
/// deadline. No notify can arrive (the completion is already published), so a
/// parked wait could only end in a deadline timeout.
#[test]
fn a_completion_published_before_the_wait_does_not_park_the_waiter() {
    let signal = FlightSignal::new();
    signal.begin();
    signal.retire_into(&mut SmallVec::new());
    let started = Instant::now();
    let ready = signal.wait_until(Instant::now() + Duration::from_millis(500));
    let elapsed = started.elapsed();
    assert!(
        ready,
        "the wait must observe the completion published before it parked"
    );
    assert!(
        elapsed < Duration::from_millis(100),
        "the wait parked although the completion was already published: {elapsed:?}"
    );
}

/// A completion that lands after the waiter parked reaches it and wakes it. The retirer waits for the observed park counter, never a fixed
/// sleep, so the test proves the wake path and not a timing coincidence.
#[test]
fn a_completion_that_lands_after_the_park_wakes_the_waiter() {
    let signal = FlightSignal::new();
    signal.begin();
    let parked = std::thread::scope(|scope| {
        scope.spawn(|| {
            let bound = Instant::now() + PROGRESS_CAP;
            while signal.waiters.load(Ordering::Acquire) == 0 {
                assert!(
                    Instant::now() < bound,
                    "the waiter never parked, so the wake path was not exercised"
                );
                std::hint::spin_loop();
            }
            signal.retire_into(&mut SmallVec::new());
        });
        signal.wait_until(Instant::now() + PROGRESS_CAP)
    });
    assert!(parked, "the parked wait must be woken by the retirement");
}

/// A wait nobody completes still ends at its deadline, and reports the expiry.
#[test]
fn wait_until_reports_deadline_expiry_without_a_completion() {
    let signal = FlightSignal::new();
    signal.begin();
    let deadline = Instant::now() + Duration::from_millis(2);
    let started = Instant::now();
    let ready = signal.wait_until(deadline);
    let elapsed = started.elapsed();
    assert!(!ready, "an uncompleted wait must report its expiry");
    assert!(
        elapsed >= Duration::from_millis(2),
        "the wait must not expire before its deadline: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "the wait must stop at its deadline, not sleep past it: {elapsed:?}"
    );
}

/// An already expired deadline returns at once: the spin budget collapses to
/// the remaining time, which is nothing.
#[test]
fn wait_until_with_an_expired_deadline_returns_immediately() {
    let signal = FlightSignal::new();
    signal.begin();
    let started = Instant::now();
    let ready = signal.wait_until(Instant::now() - Duration::from_millis(1));
    let elapsed = started.elapsed();
    assert!(!ready, "an expired deadline must not report readiness");
    assert!(
        elapsed < Duration::from_millis(50),
        "an expired deadline must not spin or sleep: {elapsed:?}"
    );
}

/// The flight deadline cell publishes and clears one monotonic value, so a
/// waiter reads the same instant the transport submitted.
#[test]
fn io_deadline_round_trips_and_clears() {
    let cell = IoDeadline::new();
    assert_eq!(cell.load(), None, "a fresh flight has no transport I/O");
    let at = Instant::now() + Duration::from_millis(250);
    cell.store(Some(at));
    let loaded = cell.load().expect("a published deadline reads back");
    let skew = if loaded > at {
        loaded - at
    } else {
        at - loaded
    };
    assert!(
        skew < Duration::from_micros(1),
        "the cell must preserve the deadline: stored {at:?}, read {loaded:?}"
    );
    let cleared = IoDeadline::with(None);
    assert_eq!(
        cleared.load(),
        None,
        "an unsubmitted flight keeps no deadline"
    );
    cell.store(None);
    assert_eq!(cell.load(), None, "clearing the deadline reads as absent");
}

/// A deadline that predates the cell's anchor saturates to it and stays in the
/// past, so an expired deadline can never read back as a future one.
#[test]
fn a_deadline_before_the_anchor_stays_expired() {
    let cell = IoDeadline::new();
    cell.store(Some(Instant::now() - Duration::from_secs(1)));
    let loaded = cell.load().expect("the deadline was stored");
    assert!(
        Instant::now() >= loaded,
        "an expired deadline must not become a future one: read {loaded:?}"
    );
}

/// In-process cost of item 6: one publish plus one read of the flight
/// deadline, as the atomic cell and as the `parking_lot::Mutex<Option<Instant>>`
/// it replaced. Ignored: it prints numbers instead of asserting a threshold.
///
/// Run with `cargo test -p tidehunter --features experimental-distributed,test-utils
/// --lib -- --exact distributed::remote_db::pending_read::flight_wait_tests::bench_io_deadline_versus_mutex
/// --ignored --nocapture`.
///
/// Limits: uncontended single thread, dev profile. The wait loops call this
/// once per flying request per worker iteration (`live_lane.rs`) and once per
/// wait-loop iteration (`pending_read.rs`), so the numbers bound the per-call
/// saving, not an end-to-end read.
#[test]
#[ignore]
fn bench_io_deadline_versus_mutex() {
    const N: u64 = 2_000_000;
    let at = Some(Instant::now() + Duration::from_millis(5));
    let atomic = IoDeadline::new();
    let started = Instant::now();
    for _ in 0..N {
        atomic.store(at);
        assert!(atomic.load().is_some(), "a published deadline reads back");
    }
    let atomic_ns = started.elapsed().as_nanos() as f64 / N as f64;
    let mutex = parking_lot::Mutex::new(None);
    let started = Instant::now();
    for _ in 0..N {
        *mutex.lock() = at;
        assert!(
            mutex.lock().is_some(),
            "a published deadline reads back through the lock"
        );
    }
    let mutex_ns = started.elapsed().as_nanos() as f64 / N as f64;
    println!(
        "flight deadline cell: atomic store+load {atomic_ns:.1} ns, mutex store+load {mutex_ns:.1} ns"
    );
}

/// The subscription lock is one class for every flight: a caller that finds it
/// busy counts its contention, its blocking wait, and - because a contended
/// acquisition is always timed - a hold sample. The holder releases it only
/// after the waiter's contention counter moved (observed progress, no sleep).
#[test]
fn a_busy_subscription_lock_records_a_contended_acquisition() {
    use crate::lock_metrics::{self, LockClass};

    let signal = FlightSignal::new();
    signal.begin();
    let class = LockClass::ReadFlightSignal;
    let before = lock_metrics::snapshot().values(class);
    let hold = lock_metrics::mutex_lock(class, &signal.wait_lock);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let batch = Arc::new(BatchSignal::new());
            let _subscribed = signal.subscribe(&batch);
        });
        let bound = Instant::now() + PROGRESS_CAP;
        while lock_metrics::snapshot().values(class)[1] == before[1] {
            assert!(
                Instant::now() < bound,
                "the waiter never counted its contention, before {before:?}"
            );
            std::hint::spin_loop();
        }
        drop(hold);
    });
    let after = lock_metrics::snapshot().values(class);
    assert!(
        after[1] > before[1],
        "a blocked subscriber recorded no contention, before {before:?} after {after:?}"
    );
    assert!(
        after[2] > before[2],
        "a blocked subscriber recorded no wait, before {before:?} after {after:?}"
    );
    assert!(
        after[4] > before[4],
        "a contended acquisition armed no hold sample, before {before:?} after {after:?}"
    );
}

/// A batch notify that races the waiter's park is never lost.
///
/// The notifier and the waiter meet at a barrier, so the notify can land
/// before or after `park_timeout`. `park_timeout` consumes an `unpark` token,
/// so either order ends the park; only a lost wake would leave the waiter
/// asleep for the full (deliberately long) timeout.
#[test]
fn a_batch_notify_racing_the_park_is_never_lost() {
    for _ in 0..64 {
        let signal = Arc::new(BatchSignal::new());
        let go = Arc::new(std::sync::Barrier::new(2));
        let notifier = {
            let signal = Arc::clone(&signal);
            let go = Arc::clone(&go);
            std::thread::spawn(move || {
                go.wait();
                signal.notify();
            })
        };
        go.wait();
        let started = Instant::now();
        std::thread::park_timeout(Duration::from_secs(10));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a notify that raced the park was lost"
        );
        notifier.join().expect("the notifier does not panic");
    }
}
