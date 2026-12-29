//! Counted tests of the seal predicate. They never time a decision.
use super::window::seal_now;

/// Below the limit every assembled frame is sent; at the limit only a full one.
#[test]
fn a_frame_is_sent_below_the_limit_and_a_full_one_always() {
    for limit in [1usize, 2, 30] {
        for in_flight in 0..limit {
            assert!(
                seal_now(in_flight, limit, false),
                "{in_flight} of {limit} must seal"
            );
        }
        assert!(!seal_now(limit, limit, false), "limit {limit} holds");
        assert!(
            seal_now(limit, limit, true),
            "a full frame seals at {limit}"
        );
    }
}
