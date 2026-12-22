//! Unit coverage of the lane inbox's bounded pre-park spin.

use super::*;

fn inbox<'a>(state: &'a State, receiver: mpsc::Receiver<LiveLaneCommand>) -> LaneInbox<'a> {
    LaneInbox {
        state,
        receiver,
        depth: Arc::new(AtomicUsize::new(0)),
        waiting: VecDeque::new(),
        flying: HashMap::new(),
        #[cfg(test)]
        drains: Vec::new(),
        evictions: Vec::new(),
        done: Vec::new(),
        disconnected: false,
        release_pin: false,
    }
}

/// A command already queued when the wait starts is received by the spin, not
/// by a park: the spin counter moves and the park counter does not.
#[test]
fn a_queued_command_is_received_by_the_spin_without_parking() {
    let state = State::for_test(1, 1);
    let (sender, receiver) = mpsc::sync_channel(1);
    sender
        .send(LiveLaneCommand::Wake)
        .expect("the probe channel accepts one command");
    let mut inbox = inbox(&state, receiver);
    let hits = state.idle_spin_hits.load(Ordering::Acquire);
    let parks = state.idle_parks.load(Ordering::Acquire);
    assert!(
        inbox.wait_one(Duration::from_millis(100)),
        "the queued command must be received"
    );
    assert_eq!(
        state.idle_spin_hits.load(Ordering::Acquire),
        hits + 1,
        "the command is received by the spin path"
    );
    assert_eq!(
        state.idle_parks.load(Ordering::Acquire),
        parks,
        "a queued command never parks"
    );
}

/// An empty wait exhausts the spin and then parks; the timeout is reported.
#[test]
fn an_empty_wait_still_parks_after_the_spin() {
    let state = State::for_test(1, 1);
    let (_sender, receiver) = mpsc::sync_channel(1);
    let mut inbox = inbox(&state, receiver);
    let parks = state.idle_parks.load(Ordering::Acquire);
    assert!(
        !inbox.wait_one(Duration::from_millis(20)),
        "an empty wait times out"
    );
    assert!(
        state.idle_parks.load(Ordering::Acquire) > parks,
        "the idle path parks after the spin"
    );
}

/// The owner pin set's full-set callback sends `ReleasePin`; an idle lane's
/// bounded wait receives it immediately and marks its lane-local release so
/// the worker detaches one idle slot before parking again.
#[test]
fn a_release_pin_command_wakes_an_idle_lane_without_parking() {
    let state = State::for_test(1, 1);
    let (sender, receiver) = mpsc::sync_channel(1);
    sender
        .send(LiveLaneCommand::ReleasePin)
        .expect("the probe channel accepts one release command");
    let mut inbox = inbox(&state, receiver);
    let parks = state.idle_parks.load(Ordering::Acquire);
    assert!(
        inbox.wait_one(Duration::from_millis(100)),
        "the release command must wake the idle wait"
    );
    assert!(
        inbox.release_pin,
        "the ReleasePin command requests one lane-local slot release"
    );
    assert_eq!(
        state.idle_parks.load(Ordering::Acquire),
        parks,
        "a queued ReleasePin is received without parking"
    );
}
