//! Counted tests of the §5.5 seal predicate. They never time a decision.
use super::seal_now;

/// The latency floor and the zero-deadline rule: with nothing in flight the
/// stage always seals, and `max_wait_us == 0` never reads the clock.
#[test]
fn seal_predicate_keeps_the_latency_floor_and_never_waits_without_a_deadline() {
    assert!(
        seal_now(0, 1, 0, false, 0),
        "an empty device must seal at once"
    );
    assert!(
        seal_now(0, 4, 10, false, 9_999_999),
        "the latency floor outranks a pending deadline"
    );
    assert!(seal_now(2, 2, 0, true, 0), "a full frame seals at the cap");
    assert!(
        !seal_now(2, 2, 0, false, u64::MAX),
        "zero max_wait_us must not turn the counter into a deadline"
    );
}

/// The device has room below `K_target`; a non-zero deadline bounds the wait
/// at the cap.
#[test]
fn seal_predicate_uses_room_below_k_target_and_a_configured_deadline() {
    assert!(seal_now(2, 3, 0, false, 0), "room below K_target must seal");
    assert!(
        !seal_now(3, 3, 0, false, 0),
        "at K_target an unfull frame waits"
    );
    assert!(!seal_now(2, 2, 10, false, 9), "the deadline has not passed");
    assert!(seal_now(2, 2, 10, false, 10), "the deadline has passed");
}
