use super::*;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;

fn noop() -> ControlCommand {
    ControlCommand::Hook(HookCommand::Noop)
}

/// Fills a mailbox of one, lets a second sender wait for room, and returns the
/// channel that reports how its send ended.
fn waiting_sender(
    mailbox: &std::sync::Arc<Mailbox>,
) -> mpsc::Receiver<Result<(), ControlSendError>> {
    let far = Instant::now() + Duration::from_secs(120);
    mailbox.send(noop(), far).expect("an empty mailbox");
    let (done, ended) = mpsc::sync_channel(1);
    let mailbox = std::sync::Arc::clone(mailbox);
    std::thread::spawn(move || done.send(mailbox.send(noop(), far)));
    // Long enough for the sender to wait; were it late, the test would still
    // pass.
    std::thread::sleep(Duration::from_millis(50));
    ended
}

/// The send of a full mailbox ends when the actor takes a command, not when its
/// deadline passes.
#[test]
fn a_taken_command_wakes_the_sender_to_a_full_mailbox() {
    let mailbox = std::sync::Arc::new(Mailbox::new(1));
    let ended = waiting_sender(&mailbox);
    assert!(mailbox.next_or_park(&AtomicBool::new(false)).is_some());
    let sent = ended
        .recv_timeout(Duration::from_secs(30))
        .expect("the sender wakes");
    assert_eq!(sent, Ok(()));
}

#[test]
fn closing_a_full_mailbox_wakes_its_sender() {
    let mailbox = std::sync::Arc::new(Mailbox::new(1));
    let ended = waiting_sender(&mailbox);
    mailbox.close();
    let sent = ended
        .recv_timeout(Duration::from_secs(30))
        .expect("the sender wakes");
    assert_eq!(sent, Err(ControlSendError::Closed));
}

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
