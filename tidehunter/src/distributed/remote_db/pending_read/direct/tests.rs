use super::*;
use std::sync::mpsc;

pub(in super::super) mod fail_start;

/// The hand-off of a blocked answer: the actor sends the generation it read
/// after its own notification, and a later notification ends the reader's wait,
/// whether it comes before or after the reader starts to wait.
#[test]
fn a_notification_after_the_answer_ends_the_wait() {
    let wait = std::sync::Arc::new(WaitNotify::new());
    let (answer, answered) = mpsc::sync_channel(1);
    let actor = {
        let wait = std::sync::Arc::clone(&wait);
        std::thread::spawn(move || {
            wait.notify_all();
            answer.send(wait.generation()).expect("the reader listens");
            wait.notify_all();
        })
    };
    let seen = answered.recv().expect("the actor answers");
    let timed_out = wait.wait_changed(seen, Instant::now() + Duration::from_secs(10));
    assert!(
        !timed_out,
        "the notification after the answer was lost at generation {seen}"
    );
    actor.join().expect("actor");
}

#[test]
fn one_owner_notification_wakes_every_waiter() {
    let wait = std::sync::Arc::new(WaitNotify::new());
    let observed = wait.generation();
    let (entered, ready) = mpsc::channel();
    let mut receivers = Vec::new();
    for _ in 0..2 {
        let wait = std::sync::Arc::clone(&wait);
        let entered = entered.clone();
        let (done, finished) = mpsc::sync_channel(1);
        receivers.push(finished);
        std::thread::spawn(move || {
            entered.send(()).expect("waiter reports entry");
            wait.wait_changed(observed, Instant::now() + Duration::from_secs(10));
            let _ = done.send(wait.generation());
        });
    }
    ready.recv().expect("first waiter enters");
    ready.recv().expect("second waiter enters");
    wait.notify_all();
    for receiver in receivers {
        let generation = receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("waiter wakes after one notification");
        assert_ne!(
            generation, observed,
            "the wake changes the observed generation"
        );
    }
}
