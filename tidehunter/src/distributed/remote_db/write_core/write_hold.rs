//! Test support: one write of a database stays unconfirmed while others go on.

use parking_lot::{Condvar, Mutex};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[derive(Default)]
struct State {
    held: bool,
    released: bool,
}

#[derive(Default)]
struct Hold {
    state: Mutex<State>,
    changed: Condvar,
}

/// Per database: the hold armed for its next write.
#[derive(Default)]
pub(crate) struct HoldSlot {
    /// Set while a hold waits in `next`, so that other writes take no lock. A
    /// hint only: `next` publishes the hold, so Relaxed is enough.
    armed: AtomicBool,
    next: Mutex<Option<Arc<Hold>>>,
}

impl HoldSlot {
    pub(crate) fn arm(&self) -> WriteHold {
        let hold = Arc::new(Hold::default());
        let mut next = self.next.lock();
        *next = Some(Arc::clone(&hold));
        self.armed.store(true, Ordering::Relaxed);
        WriteHold(hold)
    }

    /// A submitted write takes the armed hold and waits for its release before
    /// it applies its batch or learns its outcome.
    pub(super) fn park(&self) {
        if !self.armed.load(Ordering::Relaxed) {
            return;
        }
        let mut next = self.next.lock();
        self.armed.store(false, Ordering::Relaxed);
        let Some(hold) = next.take() else {
            return;
        };
        drop(next);
        let mut state = hold.state.lock();
        state.held = true;
        hold.changed.notify_all();
        hold.changed.wait_while(&mut state, |state| !state.released);
    }
}

/// Releases the held write when dropped.
#[must_use = "dropping the hold releases it"]
pub struct WriteHold(Arc<Hold>);

impl WriteHold {
    /// Waits until a write is held; `false` after `timeout`.
    pub fn wait_held(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.0.state.lock();
        while !state.held {
            if self.0.changed.wait_until(&mut state, deadline).timed_out() {
                return state.held;
            }
        }
        true
    }
}

impl Drop for WriteHold {
    fn drop(&mut self) {
        self.0.state.lock().released = true;
        self.0.changed.notify_all();
    }
}
