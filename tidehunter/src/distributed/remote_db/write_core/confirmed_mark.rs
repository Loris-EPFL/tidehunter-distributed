//! The record of the highest confirmed version that a fail-stop leaves for the
//! next open: written once, and waited for before an error reaches a caller.
//! An application that exits on its first error still leaves it behind.

use super::super::durable_cut;
use crate::distributed::restarted_limit;
use crate::distributed::types::BatchVersion;
use parking_lot::{Condvar, Mutex};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long a fail-stop and the errors it causes wait for the record. A disk
/// that hangs must not hold every writer.
const WAIT: Duration = Duration::from_secs(2);

#[derive(Default)]
pub(super) struct ConfirmedMark {
    state: Mutex<State>,
    finished: Condvar,
}

#[derive(Clone, Copy, Default)]
enum State {
    #[default]
    Unclaimed,
    /// One caller records; the others wait until this time.
    Writing(Instant),
    /// On disk, or there is nothing to record.
    Recorded,
    Failed,
}

impl ConfirmedMark {
    pub(super) fn unclaimed(&self) -> bool {
        matches!(*self.state.lock(), State::Unclaimed)
    }

    /// True for the one caller that has to record: it calls [`Self::write`] or
    /// [`Self::finish`].
    pub(super) fn claim(&self) -> bool {
        let mut state = self.state.lock();
        if !matches!(*state, State::Unclaimed) {
            return false;
        }
        *state = State::Writing(Instant::now() + WAIT);
        true
    }

    /// Writes `version` on a thread of its own, so that no caller waits longer
    /// than [`WAIT`] for the disk.
    pub(super) fn write(
        self: &Arc<Self>,
        path: PathBuf,
        version: BatchVersion,
        before: impl Fn() + Clone + Send + 'static,
    ) {
        let mark = Arc::clone(self);
        let write = move || {
            before();
            let written = durable_cut::mark_confirmed(&path, version);
            if let Err(error) = &written {
                eprintln!("cannot record the confirmed versions at the fail-stop: {error}");
            }
            mark.finish(written.is_ok());
        };
        let thread = std::thread::Builder::new().name("wal-confirmed-mark".to_owned());
        if thread.spawn(write.clone()).is_err() {
            write();
        }
    }

    pub(super) fn finish(&self, recorded: bool) {
        *self.state.lock() = if recorded {
            State::Recorded
        } else {
            State::Failed
        };
        self.finished.notify_all();
    }

    /// Waits for the record of the caller that claimed it. False when it is not
    /// on disk: the write failed, or it did not end in time. All callers share
    /// one bound, so a later error does not wait again.
    pub(super) fn wait(&self) -> bool {
        let mut state = self.state.lock();
        let State::Writing(mut deadline) = *state else {
            return matches!(*state, State::Recorded);
        };
        while matches!(*state, State::Writing(_)) {
            if Instant::now() >= deadline {
                return false;
            }
            if self.finished.wait_until(&mut state, deadline).timed_out()
                // A process that stood still spent none of the wait.
                && let Some(again) = restarted_limit(deadline, WAIT)
            {
                deadline = again;
            }
        }
        matches!(*state, State::Recorded)
    }
}
