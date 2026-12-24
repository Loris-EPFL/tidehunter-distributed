use super::*;
use std::sync::mpsc;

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
