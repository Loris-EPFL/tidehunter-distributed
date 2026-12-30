//! A worker's wait whose channel sends are not what wakes it.
//!
//! Producers publish (a channel send, a queue entry, or dropping the sender)
//! and then wake the worker. A queue entry's producer wakes only the place the
//! worker published in [`ParkedAt`]; a control sender does not know it and
//! wakes both. A thread park uses [`check_park_check`].

use crate::sync::{AtomicUsize, Ordering};

const AWAKE: usize = 0;

/// Where a parked worker waits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WaitAt {
    /// A thread park: `unpark` ends it.
    Thread,
    /// An I/O wait that polls the worker's eventfd: a write to it ends it.
    Io,
}

/// The flag of the worker's parking handshake, a Dekker pair. The producer
/// stores its work and then [`claim`](Self::claim)s; the worker stores where it
/// will wait and then looks for work ([`publish`](Self::publish)). Both stores
/// and both loads, the work's included, must be `SeqCst`: with `Release` and
/// `Acquire` each side's load may run before its own store is visible, both
/// sides then miss each other and the worker sleeps with work queued.
#[derive(Default)]
pub struct ParkedAt(AtomicUsize);

impl ParkedAt {
    /// The worker's half. `false` when `ready` finds work: do not wait.
    #[must_use]
    pub fn publish(&self, at: WaitAt, ready: impl FnOnce() -> bool) -> bool {
        self.0.store(at as usize + 1, Ordering::SeqCst);
        let wait = !ready();
        if !wait {
            self.clear();
        }
        wait
    }

    /// The worker is awake again. A producer that still reads the old place
    /// only sends a spare wake, so this store does not need `SeqCst`; it keeps
    /// one order on the flag.
    pub fn clear(&self) {
        self.0.store(AWAKE, Ordering::SeqCst);
    }

    /// The producer's half, after it stored its work with `SeqCst`: the place
    /// to wake. `None` when the worker does not wait, or another producer took
    /// this wake.
    #[must_use]
    pub fn claim(&self) -> Option<WaitAt> {
        // The load keeps the awake case free of a write to the shared line.
        if self.0.load(Ordering::SeqCst) == AWAKE {
            return None;
        }
        match self.0.swap(AWAKE, Ordering::SeqCst) {
            AWAKE => None,
            at if at == WaitAt::Thread as usize + 1 => Some(WaitAt::Thread),
            _ => Some(WaitAt::Io),
        }
    }
}

/// Returns what `check` finds, parking once only when it finds nothing. The
/// check right before the park keeps a message whose wake token an earlier park
/// consumed from being stranded. `None` after a wake or a timeout that brought
/// nothing: the caller's loop checks again.
pub fn check_park_check<T>(mut check: impl FnMut() -> Option<T>, park: impl FnOnce()) -> Option<T> {
    check().or_else(|| {
        park();
        check()
    })
}

#[cfg(all(test, feature = "shuttle"))]
mod model_tests;

#[cfg(all(test, not(feature = "loom")))]
mod parked_tests;
