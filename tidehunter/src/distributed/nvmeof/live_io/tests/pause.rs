//! Time limits across a gap in which the process did not run.

use super::*;
use crate::distributed::{STOOD_STILL, restarted_limit};

fn submit(io: &mut LiveIo, id: u64, deadline: Instant) {
    assert_eq!(
        io.submit_write(id, 0, &[9; 4096], deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
}

fn finish(io: &mut LiveIo) -> LiveCompletion {
    let by = Instant::now() + PROGRESS_CAP;
    loop {
        if let Some(completion) = io.progress().pop() {
            return completion;
        }
        assert!(Instant::now() < by, "the write did not complete");
        io.wait(Duration::from_millis(10)).unwrap();
    }
}

/// A write that completed while the process stood still is a success, however
/// long that was: neither its deadline nor the drain bound counted the gap.
#[test]
fn a_write_outstanding_across_a_stall_succeeds() {
    let (_dir, mut io) = fixture();
    submit(&mut io, 1, Instant::now() + Duration::from_secs(10));
    io.stand_still(4 * DRAIN_TIMEOUT);
    let now = Instant::now();
    io.look(now);
    // Aborts the test process if the stall counts against the drain bound.
    io.enforce_drain_bound(now);
    assert!(matches!(finish(&mut io).result, Ok(LiveIoResult::Written)));
    assert_eq!(io.stats().timeouts, 0);
    assert!(io.stalled() >= 4 * DRAIN_TIMEOUT);
}

/// A thread that sleeps for a completion as long as it asked to did not stand
/// still; only what it slept beyond that did.
#[test]
fn a_sleep_that_was_asked_for_is_no_stall() {
    let (_dir, mut io) = fixture();
    submit(&mut io, 1, Instant::now() + Duration::from_secs(10));
    let sleep = 2 * STOOD_STILL;
    let now = Instant::now();
    let asleep = now.checked_sub(sleep).expect("an uptime");
    io.stand_still(sleep);
    io.slept(asleep, sleep, now);
    io.look(now);
    assert_eq!(io.stalled(), Duration::ZERO);
    assert!(matches!(finish(&mut io).result, Ok(LiveIoResult::Written)));
}

/// The process can stand still between its last look and a sleep: that time
/// counts, however short the sleep is.
#[test]
fn a_stall_before_a_sleep_counts() {
    let (_dir, mut io) = fixture();
    submit(&mut io, 1, Instant::now() + Duration::from_secs(10));
    io.stand_still(DRAIN_TIMEOUT);
    let now = Instant::now();
    io.slept(now, Duration::from_millis(1), now);
    assert!(io.stalled() >= DRAIN_TIMEOUT);
    assert!(matches!(finish(&mut io).result, Ok(LiveIoResult::Written)));
}

/// Without a stall a late write stays unknown: the deadline still judges the
/// device.
#[test]
fn a_late_write_without_a_stall_is_unknown() {
    let (_dir, mut io) = fixture();
    submit(&mut io, 1, Instant::now() + Duration::from_secs(10));
    io.requests.get_mut(&1).unwrap().deadline = Instant::now();
    assert!(matches!(
        finish(&mut io).result,
        Err(LiveIoError::UnknownWrite)
    ));
    assert_eq!(io.stalled(), Duration::ZERO);
}

/// The process can stand still between computing a deadline and submitting: the
/// write is submitted and judged from then.
#[test]
fn a_write_submitted_past_its_deadline_gets_a_new_limit() {
    let (_dir, mut io) = fixture();
    let passed = Instant::now().checked_sub(STOOD_STILL).expect("an uptime");
    submit(&mut io, 1, passed);
    assert!(matches!(finish(&mut io).result, Ok(LiveIoResult::Written)));
}

/// A wait that returns long after its deadline gets its limit again; one that
/// returns at its deadline does not.
#[test]
fn a_wait_that_slept_through_its_deadline_starts_again() {
    let limit = Duration::from_secs(30);
    let now = Instant::now();
    let slept = now.checked_sub(2 * STOOD_STILL).expect("an uptime");
    let again = restarted_limit(slept, limit).expect("a new limit");
    assert!(again >= now + limit);
    assert_eq!(restarted_limit(now, limit), None);
}
