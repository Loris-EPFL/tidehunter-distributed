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

/// A handback offer never completes its request on a full, closed or
/// disconnected inbox: the handback caller owns the non-poisoning decline or
/// retries a transiently full inbox.
#[test]
fn a_handback_offer_returns_the_request_without_poisoning() {
    let state = State::for_test(1, 4);
    let (lane, receiver) = inbox(1);
    assert!(
        lane.offer(request(&state, 0, 0), &state, 0).is_none(),
        "the first request fills the one-slot inbox"
    );
    let full_flight = {
        let offered = request(&state, 0, 1);
        let flight = Arc::clone(&offered.flight);
        match lane.offer_handback(offered, &state, 0) {
            HandbackOffer::Full(returned) => {
                assert_eq!(
                    returned.flight.slot, 1,
                    "the full offer returns its own request"
                );
            }
            _ => panic!("a full inbox must return the request to the handback caller"),
        }
        flight
    };
    assert!(
        !state.failed.load(Ordering::Acquire),
        "a full handback offer must not poison the authority"
    );
    assert!(
        full_flight.completion.result.lock().is_none(),
        "a full handback offer must leave completion to the caller"
    );
    assert_eq!(
        lane.depth.load(Ordering::Relaxed) & !live_lane::LANE_CLOSED,
        1,
        "the full handback does not change the queued count"
    );

    lane.depth
        .fetch_or(live_lane::LANE_CLOSED, Ordering::Relaxed);
    let closed_flight = {
        let offered = request(&state, 0, 2);
        let flight = Arc::clone(&offered.flight);
        match lane.offer_handback(offered, &state, 0) {
            HandbackOffer::Closed(returned) => {
                assert_eq!(
                    returned.flight.slot, 2,
                    "the closed offer returns its own request"
                );
            }
            _ => panic!("a closed inbox must return the request to the handback caller"),
        }
        flight
    };
    assert!(
        !state.failed.load(Ordering::Acquire),
        "a closed handback offer must not poison the authority"
    );
    assert!(
        closed_flight.completion.result.lock().is_none(),
        "a closed handback offer must leave completion to the caller"
    );
    assert_eq!(
        lane.depth.load(Ordering::Relaxed) & !live_lane::LANE_CLOSED,
        1,
        "the closed handback does not change the queued count"
    );

    lane.depth
        .fetch_and(!live_lane::LANE_CLOSED, Ordering::Relaxed);
    assert!(
        receiver.try_recv().is_ok(),
        "the queued request is drained before the worker disappears"
    );
    lane.depth.fetch_sub(1, Ordering::Relaxed);
    drop(receiver);
    let disconnected_flight = {
        let offered = request(&state, 0, 3);
        let flight = Arc::clone(&offered.flight);
        match lane.offer_handback(offered, &state, 0) {
            HandbackOffer::Disconnected(returned) => {
                assert_eq!(
                    returned.flight.slot, 3,
                    "the disconnected offer returns its own request"
                );
            }
            _ => panic!("a disconnected inbox must return the request to the handback caller"),
        }
        flight
    };
    assert!(
        !state.failed.load(Ordering::Acquire),
        "a disconnected handback offer must not poison the authority"
    );
    assert!(
        disconnected_flight.completion.result.lock().is_none(),
        "a disconnected handback offer must leave completion to the caller"
    );
    assert_eq!(
        lane.depth.load(Ordering::Relaxed) & !live_lane::LANE_CLOSED,
        0,
        "the disconnected handback does not keep a queued count"
    );
}

/// The poison exemption is carried by the explicit handback-decline flag, not
/// by `inline`: a handback decline stays healthy, while a lane completion of a
/// formerly inline flight poisons like any other lane connection abort.
#[test]
fn a_handback_decline_is_exempt_but_a_lane_completion_abort_poisons() {
    let decline_state = State::for_test(1, 1);
    let declined = request(&decline_state, 0, 0);
    declined
        .flight
        .inline_handback
        .store(true, Ordering::Release);
    declined.complete_nvme(Err(LocalDbError::with_kind(
        std::io::ErrorKind::ConnectionAborted,
        "inline handback declined",
    )));
    assert!(
        !decline_state.failed.load(Ordering::Acquire),
        "a handback decline completion must not poison the authority"
    );

    let lane_state = State::for_test(1, 1);
    let lane_completion = request(&lane_state, 0, 0);
    lane_completion.flight.inline.store(true, Ordering::Release);
    lane_completion.complete_nvme(Err(LocalDbError::with_kind(
        std::io::ErrorKind::ConnectionAborted,
        "lane route connection abort",
    )));
    assert!(
        lane_state.failed.load(Ordering::Acquire),
        "a lane completion ConnectionAborted must poison even if the flight began inline"
    );
}

/// An exhausted definitive controller rejection on admission/open is a typed
/// retryable error: its ConnectionReset must not poison the authority.
#[test]
fn a_definitive_connect_reset_does_not_poison() {
    let state = State::for_test(1, 1);
    let request = request(&state, 0, 0);
    let flight_slot = request.publish_completion(
        Err(LocalDbError::with_kind(
            std::io::ErrorKind::ConnectionReset,
            "exhausted definitive controller connect rejection",
        )),
        true,
    );
    state.retire_flight(flight_slot, &mut SmallVec::new());
    assert!(
        !state.failed.load(Ordering::Acquire),
        "an exhausted connect rejection returns the typed transient error without poisoning"
    );
}

/// A generic ConnectionReset from a control exchange is not an exhausted
/// definitive controller rejection: it still poisons the read authority.
#[test]
fn a_plain_control_reset_still_poisons() {
    let state = State::for_test(1, 1);
    let request = request(&state, 0, 0);
    let flight_slot = request.publish_completion(
        Err(LocalDbError::with_kind(
            std::io::ErrorKind::ConnectionReset,
            "owner control session reset",
        )),
        false,
    );
    state.retire_flight(flight_slot, &mut SmallVec::new());
    assert!(
        state.failed.load(Ordering::Acquire),
        "a plain control-session reset must still poison the authority"
    );
}

/// An exhausted controller reconnect on admission/open is a typed retryable
/// error: its ConnectionAborted must not poison the authority.
#[test]
fn an_open_controller_loss_abort_does_not_poison() {
    let state = State::for_test(1, 1);
    let request = request(&state, 0, 0);
    let flight_slot = request.publish_completion(
        Err(LocalDbError::with_kind(
            std::io::ErrorKind::ConnectionAborted,
            "exhausted namespace-open controller reconnect",
        )),
        true,
    );
    state.retire_flight(flight_slot, &mut SmallVec::new());
    assert!(
        !state.failed.load(Ordering::Acquire),
        "an exhausted open reconnect returns the typed transient error without poisoning"
    );
}

/// Waiting lane work gets priority over new inline admissions on that lane;
/// a sibling lane of the same owner keeps admitting inline reads, and dropping
/// the priority guard restores inline admission on the waiting lane.
#[test]
fn waiting_lane_work_blocks_new_inline_admission() {
    let wait = Arc::new(LaneWorkWait::new());
    let scheduling = Arc::new(LaneScheduling::new_shared(Arc::clone(&wait)));
    let sibling = Arc::new(LaneScheduling::new_shared(Arc::clone(&wait)));
    assert_eq!(
        scheduling.try_admit_inline(4),
        Some(1),
        "the first inline flight admits"
    );
    let priority = LaneWorkPriority::new(Arc::clone(&scheduling));
    assert!(
        scheduling.try_admit_inline(4).is_none(),
        "new inline admission is refused while lane work waits"
    );
    assert_eq!(
        scheduling.inline_count(),
        1,
        "the refused inline attempt leaves the existing flight counted"
    );
    assert_eq!(
        sibling.try_admit_inline(4),
        Some(1),
        "a sibling lane of the same owner keeps admitting inline reads"
    );
    drop(priority);
    assert_eq!(
        scheduling.try_admit_inline(4),
        Some(2),
        "inline admission resumes after the lane-work wait ends"
    );
    scheduling.release_inline();
    scheduling.release_inline();
    sibling.release_inline();
    assert_eq!(scheduling.inline_count(), 0);
    assert_eq!(sibling.inline_count(), 0);
}

/// Inline-to-lane conversion is wait-free: it succeeds while another inline
/// flight still holds the lane, and it refuses only a closed lane.
#[test]
fn an_inline_to_lane_swap_is_atomic_under_peer_inline_contention() {
    let scheduling = Arc::new(LaneScheduling::new());
    assert_eq!(
        scheduling.try_admit_inline(4),
        Some(1),
        "the peer inline flight admits"
    );
    assert_eq!(
        scheduling.try_admit_inline(4),
        Some(2),
        "the handback caller's inline flight admits"
    );
    assert!(
        scheduling.swap_inline_for_lane_work(),
        "the swap succeeds while the peer inline flight remains"
    );
    assert_eq!(
        scheduling.inline_count(),
        1,
        "the swap removes only the caller's inline reservation"
    );
    assert!(
        scheduling.try_admit_inline(4).is_none(),
        "lane work admitted by the swap blocks new inline flights"
    );
    scheduling.release_inline();
    assert_eq!(scheduling.inline_count(), 0);
    scheduling.release_lane_work();
}
