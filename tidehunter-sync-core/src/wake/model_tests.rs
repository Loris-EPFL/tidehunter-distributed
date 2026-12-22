//! Shuttle model of the owner worker's wait.
//!
//! The model is the engine's wait reduced to its producers: a READY queue entry
//! (the parked flag handshake, then `unpark`), a control sender (send, then
//! `unpark`) and a close (drop the sender, then `unpark`). The worker first
//! makes an unrelated park that can consume a producer's token. It runs with
//! and without the entry: without it, only the channel check keeps a control.
//!
//! Invariant: the worker sees every entry, the control and the close; a lost
//! wake shows as a deadlock. `shuttle` executes every atomic operation as `SeqCst`,
//! so the model proves that no interleaving loses a wake, not the memory
//! orderings.

use super::check_park_check;
use shuttle::sync::Arc;
use shuttle::sync::atomic::{AtomicBool, Ordering};
use shuttle::sync::mpsc::{self, Receiver, TryRecvError};
use shuttle::thread;

const ITERATIONS: usize = 20_000;

/// One control, or `None` when the channel is empty.
fn control(receiver: &Receiver<()>) -> Option<Result<(), TryRecvError>> {
    match receiver.try_recv() {
        Err(TryRecvError::Empty) => None,
        other => Some(other),
    }
}

type Wait = fn(&Receiver<()>) -> Option<Result<(), TryRecvError>>;

fn check_then_park(receiver: &Receiver<()>) -> Option<Result<(), TryRecvError>> {
    check_park_check(|| control(receiver), thread::park)
}

/// The injected bug: park without looking at the channel first.
fn park_only(receiver: &Receiver<()>) -> Option<Result<(), TryRecvError>> {
    thread::park();
    control(receiver)
}

fn model(wait: Wait, with_entry: bool) {
    let parked = Arc::new(AtomicBool::new(false));
    let entry = Arc::new(AtomicBool::new(false));
    let (sender, receiver) = mpsc::sync_channel(1);
    let worker = thread::current();

    let ready = with_entry.then(|| {
        let (parked, entry, worker) = (Arc::clone(&parked), Arc::clone(&entry), worker.clone());
        thread::spawn(move || {
            entry.store(true, Ordering::SeqCst);
            if parked.swap(false, Ordering::SeqCst) {
                worker.unpark();
            }
        })
    });
    let controls = thread::spawn(move || {
        assert!(sender.send(()).is_ok(), "the worker holds the receiver");
        worker.unpark();
        drop(sender);
        worker.unpark();
    });

    // An earlier, unrelated park: it returns once any producer unparked.
    thread::park();
    let (mut seen_entry, mut seen_control, mut closed) = (false, false, false);
    while !(closed && (seen_entry || !with_entry)) {
        parked.store(true, Ordering::SeqCst);
        seen_entry = entry.load(Ordering::SeqCst);
        if !seen_entry {
            if closed {
                thread::park();
            } else {
                match wait(&receiver) {
                    Some(Ok(())) => seen_control = true,
                    Some(Err(TryRecvError::Disconnected)) => closed = true,
                    Some(Err(TryRecvError::Empty)) | None => {}
                }
            }
        } else if !closed {
            match control(&receiver) {
                Some(Ok(())) => seen_control = true,
                Some(Err(TryRecvError::Disconnected)) => closed = true,
                Some(Err(TryRecvError::Empty)) | None => thread::yield_now(),
            }
        }
        parked.store(false, Ordering::SeqCst);
    }
    assert!(seen_control, "the control arrived before the close");
    if let Some(ready) = ready {
        assert!(ready.join().is_ok(), "ready producer panicked");
    }
    assert!(controls.join().is_ok(), "control producer panicked");
}

#[test]
fn no_interleaving_loses_a_wake() {
    for with_entry in [false, true] {
        shuttle::check_random(move || model(check_then_park, with_entry), ITERATIONS);
    }
}

#[test]
#[should_panic(expected = "deadlock")]
fn parking_without_the_check_loses_a_control() {
    shuttle::check_random(|| model(park_only, false), ITERATIONS);
}
