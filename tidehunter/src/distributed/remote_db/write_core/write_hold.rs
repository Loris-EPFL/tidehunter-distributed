//! Test support: one write of a database stays unconfirmed while others go on.

use parking_lot::{Condvar, Mutex};
use std::sync::Arc;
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
pub(crate) struct HoldSlot(Mutex<Option<Arc<Hold>>>);

impl HoldSlot {
    pub(crate) fn arm(&self) -> WriteHold {
        let hold = Arc::new(Hold::default());
        *self.0.lock() = Some(Arc::clone(&hold));
        WriteHold(hold)
    }

    /// A submitted write takes the armed hold and waits for its release before
    /// it applies its batch or learns its outcome.
    pub(super) fn park(&self) {
        let Some(hold) = self.0.lock().take() else {
            return;
        };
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
