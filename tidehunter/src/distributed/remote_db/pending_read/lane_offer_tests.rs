//! Direct lane-inbox hand-off: what a caller's offer into its selected lane
//! does at the boundary.
//!
//! These are unit tests of `LaneInbox::offer`, the hand-off shared by a caller
//! and the owner reactor. They need no owner connection: each request carries
//! its own flight and credits, and a refusal completes it through the same
//! publication path the lane worker uses.
//!
//! Negative-control ledger (the production line whose removal makes the test
//! fail):
//!
//! | Test | Removed line | Effect |
//! |---|---|---|
//! | `an_empty_lane_takes_the_request_in_one_hand_off` | the `Ok(())` arm of `LaneInbox::offer` | no request reaches the lane |
//! | `a_full_lane_returns_the_newest_request_for_the_reactor` | the `Full` arm's `fetch_sub` | the depth over-counts and the close never completes |
//! | `a_closed_lane_fails_the_offer_in_place` | the `LANE_CLOSED` check in `LaneInbox::offer` | the request is sent into a stopped worker |
//! | `a_lane_lost_after_the_count_releases_it_and_fails_the_request` | the `Disconnected` arm's `fetch_sub` | the count leaks and a closing worker never finishes its wait |

use super::admission_tests::{flight_for, position};
use super::*;
use std::sync::Arc;
use std::time::Duration;

/// The one patience bound of this module: a deadline that a test must never
/// reach, so a stranded request fails instead of hanging.
const WAIT: Duration = Duration::from_secs(10);

/// A lane inbox of `capacity` entries with no worker behind it, so a test
/// controls exactly what the producer sees.
fn inbox(capacity: usize) -> (Arc<LaneInbox>, mpsc::Receiver<LiveLaneCommand>) {
    let (sender, receiver) = mpsc::sync_channel(capacity);
    let inbox = Arc::new(LaneInbox {
        sender,
        depth: Arc::new(AtomicUsize::new(0)),
        waker: live_lane::LaneWaker::default(),
    });
    (inbox, receiver)
}

/// One lane request for `lane`, on flight slot `slot` of the one test owner.
fn request(state: &Arc<State>, lane: usize, slot: usize) -> Request {
    let flight = flight_for(state, 0, slot, vec![position(0, slot as u64)]);
    Request {
        lane,
        positions: vec![position(0, slot as u64)],
        deadline: Instant::now() + WAIT,
        io_deadline: None,
        submitted: Instant::now(),
        sampled: false,
        trace: None,
        _credit: Arc::clone(&flight._credit),
        flight,
        _lane_credit: LaneCredit {
            outstanding: Arc::new(AtomicUsize::new(0)),
            work: None,
            inline: false,
        },
    }
}

/// An empty inbox accepts the request in one step and counts it once, so a
/// lane route needs no second channel.
#[test]
fn an_empty_lane_takes_the_request_in_one_hand_off() {
    let state = State::for_test(1, 2);
    let (lane, receiver) = inbox(2);
    assert!(
        lane.offer(request(&state, 0, 0), &state, 0).is_none(),
        "an empty inbox must take the request"
    );
    assert_eq!(
        lane.depth.load(Ordering::Relaxed),
        1,
        "one accepted request is counted once, so the close waits for it"
    );
    match receiver.try_recv() {
        Ok(LiveLaneCommand::Request(queued)) => assert_eq!(
            queued.lane, 0,
            "the inbox must hold the offered request, not another lane's"
        ),
        _ => panic!("an accepted offer must be the only queued command"),
    }
}

/// A full inbox returns the newest request so its caller can use the owner
/// reactor, and it neither counts nor reorders the requests already queued.
#[test]
fn a_full_lane_returns_the_newest_request_for_the_reactor() {
    let state = State::for_test(1, 2);
    let (lane, receiver) = inbox(1);
    assert!(
        lane.offer(request(&state, 0, 0), &state, 0).is_none(),
        "the empty inbox must take the first request"
    );
    let refused = lane
        .offer(request(&state, 1, 1), &state, 0)
        .expect("a full inbox must hand the request back");
    assert_eq!(
        refused.lane, 1,
        "the refused request is the newest one, not a queued request"
    );
    assert_eq!(
        lane.depth.load(Ordering::Relaxed),
        1,
        "a refused request leaves the queued count unchanged"
    );
    assert_eq!(
        state.diagnostics.live_lane_full.load(Ordering::Relaxed),
        1,
        "one refusal is counted once for the service"
    );
    assert_eq!(
        state.owner_diagnostics[0]
            .1
            .live_lane_full
            .load(Ordering::Relaxed),
        1,
        "one refusal is counted once for its owner"
    );
    match receiver.try_recv() {
        Ok(LiveLaneCommand::Request(queued)) => assert_eq!(
            queued.lane, 0,
            "the queued request keeps its place when a later one is refused"
        ),
        _ => panic!("the first request must still be queued"),
    }
}

/// A worker that disappears between a producer's count and its send releases
/// the count and fails the request, so a closing worker's wait is bounded by
/// that one non-blocking step. This is the interleaving where the close lands
/// after the count: the producer already passed the `LANE_CLOSED` check.
#[test]
fn a_lane_lost_after_the_count_releases_it_and_fails_the_request() {
    let state = State::for_test(1, 1);
    let (lane, receiver) = inbox(1);
    // The worker exited and dropped its receiver after this producer counted.
    drop(receiver);
    let request = request(&state, 0, 0);
    let flight = Arc::clone(&request.flight);
    assert!(
        lane.offer(request, &state, 0).is_none(),
        "a lane with no receiver must take nothing"
    );
    assert_eq!(
        lane.depth.load(Ordering::Relaxed) & !live_lane::LANE_CLOSED,
        0,
        "a request the channel refused must not stay counted"
    );
    let result = flight.completion.result.lock();
    let message = match result.as_ref() {
        Some(Err(error)) if error.kind() != std::io::ErrorKind::TimedOut => error.to_string(),
        _ => panic!(
            "a vanished worker must publish a non-timeout error, not leave the request waiting"
        ),
    };
    drop(result);
    assert!(
        message.contains("live read worker stopped"),
        "the request reports the vanished worker, not another cause: {message}"
    );
}

/// A lane that closed before the offer fails the request in place: no count
/// is left behind, the caller observes the terminal error, and the authority
/// is poisoned as it is for any failed read completion.
#[test]
fn a_closed_lane_fails_the_offer_in_place() {
    let state = State::for_test(1, 1);
    let (lane, receiver) = inbox(1);
    // The worker publishes this before its final drain.
    lane.depth
        .fetch_or(live_lane::LANE_CLOSED, Ordering::Relaxed);
    let refused = request(&state, 0, 0);
    let flight = Arc::clone(&refused.flight);
    assert!(
        lane.offer(refused, &state, 0).is_none(),
        "a closed lane must take nothing"
    );
    assert_eq!(
        lane.depth.load(Ordering::Relaxed) & !live_lane::LANE_CLOSED,
        0,
        "a request failed here must not stay counted"
    );
    assert!(
        matches!(
            flight.completion.result.lock().as_ref(),
            Some(Err(error)) if error.kind() != std::io::ErrorKind::TimedOut
        ),
        "a closed lane must publish an error, not leave the request waiting"
    );
    assert!(
        state.failed.load(Ordering::Acquire),
        "a request failed by a closing lane must poison the authority"
    );
    assert!(
        receiver.try_recv().is_err(),
        "the closed lane must receive no command"
    );
}
