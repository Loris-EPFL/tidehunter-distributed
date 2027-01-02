//! The worker's parking handshake with producers that wake only the place the
//! worker published.
//!
//! With `shuttle` it explores interleavings (every atomic is `SeqCst` there);
//! without it the same source runs on real threads, so Miri checks the
//! orderings. A lost wake shows as a deadlock.
#![allow(clippy::mutex_atomic, reason = "`written` waits on the mutex")]

use super::{ParkedAt, WaitAt};
use crate::sync::{Arc, AtomicBool, Condvar, Mutex, Ordering, PoisonError};
#[cfg(feature = "shuttle")]
use shuttle::thread;
#[cfg(not(feature = "shuttle"))]
use std::thread;

const PRODUCERS: usize = 2;

#[derive(Default)]
struct Shared {
    /// READY entries of the owner queue.
    entries: [AtomicBool; PRODUCERS],
    parked: ParkedAt,
    /// The eventfd: it keeps a write until a wait consumes it.
    event: Mutex<bool>,
    written: Condvar,
}

impl Shared {
    fn ready(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.load(Ordering::SeqCst))
    }
}

type Wake = fn(&Shared, &thread::Thread, WaitAt);

fn wake_published(shared: &Shared, worker: &thread::Thread, at: WaitAt) {
    match at {
        WaitAt::Thread => worker.unpark(),
        WaitAt::Io => {
            *shared.event.lock().unwrap_or_else(PoisonError::into_inner) = true;
            shared.written.notify_all();
        }
    }
}

/// The worker alternates its two waits, from `first`, until it saw every entry.
fn model(wake: Wake, ready: fn(&Shared) -> bool, first: WaitAt) {
    let shared = Arc::new(Shared::default());
    let worker = thread::current();
    let producers: Vec<_> = (0..PRODUCERS)
        .map(|index| {
            let shared = Arc::clone(&shared);
            let worker = worker.clone();
            thread::spawn(move || {
                shared.entries[index].store(true, Ordering::SeqCst);
                if let Some(at) = shared.parked.claim() {
                    wake(&shared, &worker, at);
                }
            })
        })
        .collect();
    let mut at = first;
    let mut seen = 0;
    loop {
        for entry in &shared.entries {
            seen += usize::from(entry.swap(false, Ordering::SeqCst));
        }
        if seen == PRODUCERS {
            break;
        }
        if shared.parked.publish(at, || ready(&shared)) {
            match at {
                WaitAt::Thread => thread::park(),
                WaitAt::Io => {
                    let mut written = shared.event.lock().unwrap_or_else(PoisonError::into_inner);
                    while !*written {
                        written = shared
                            .written
                            .wait(written)
                            .unwrap_or_else(PoisonError::into_inner);
                    }
                    *written = false;
                }
            }
            shared.parked.clear();
        }
        at = match at {
            WaitAt::Thread => WaitAt::Io,
            WaitAt::Io => WaitAt::Thread,
        };
    }
    for producer in producers {
        assert!(producer.join().is_ok(), "a producer panicked");
    }
}

#[cfg(feature = "shuttle")]
const ITERATIONS: usize = 20_000;

#[test]
fn a_wake_reaches_the_place_the_worker_published() {
    for first in [WaitAt::Thread, WaitAt::Io] {
        #[cfg(feature = "shuttle")]
        shuttle::check_random(
            move || model(wake_published, Shared::ready, first),
            ITERATIONS,
        );
        #[cfg(not(feature = "shuttle"))]
        for _ in 0..if cfg!(miri) { 32 } else { 500 } {
            model(wake_published, Shared::ready, first);
        }
    }
}

/// The injected bug: every wake goes to the thread park.
#[cfg(feature = "shuttle")]
#[test]
#[should_panic(expected = "deadlock")]
fn a_wake_to_the_other_place_is_lost() {
    shuttle::check_random(
        || model(|_, worker, _| worker.unpark(), Shared::ready, WaitAt::Io),
        ITERATIONS,
    );
}

/// The injected bug: the worker does not look again after it published.
#[cfg(feature = "shuttle")]
#[test]
#[should_panic(expected = "deadlock")]
fn parking_without_looking_again_loses_an_entry() {
    shuttle::check_random(
        || model(wake_published, |_| false, WaitAt::Thread),
        ITERATIONS,
    );
}
