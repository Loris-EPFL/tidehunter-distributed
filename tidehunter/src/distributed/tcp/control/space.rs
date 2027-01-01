//! The one background thread of a database that gives back the disk blocks its
//! sealed generations no longer need (`storage::SealedSpace`). It runs beside
//! the control actor, holds neither the lifecycle gate nor the inventory while
//! it works, and is repeated after every fence, so a crash only delays it.

use super::*;
use std::io;

impl ControlContext {
    /// Sweeps the sealed generations below `authority`. One sweep runs at a
    /// time: while one does, the next fence leaves the work to the one after.
    pub(super) fn spawn_space_sweep(&self, authority: u64) {
        let mut sweep = self.space_sweep.lock();
        if sweep.as_ref().is_some_and(|handle| !handle.is_finished()) {
            return;
        }
        if let Some(handle) = sweep.take()
            && handle.join().is_err()
        {
            self.poison_readers();
        }
        let inventory = self.inventory.clone();
        let stop = self.space_sweep_stop.clone();
        let mut before_generation = self.hooks.before_sweep_generation();
        // Optional work: after a failed spawn a later fence does it.
        *sweep = thread::Builder::new()
            .name("wal-space-sweep".into())
            .spawn(move || {
                let sealed = inventory.lock().sealed_space(authority);
                for generation in sealed {
                    // Relaxed: it only ends the sweep early; the join orders
                    // the rest.
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    before_generation.run();
                    match generation.give_back(&stop) {
                        Ok(()) => {}
                        // The file system cannot punch holes: the files stay
                        // as they are.
                        Err(error) if cannot_punch(&error) => break,
                        Err(error) => eprintln!(
                            "warning: cannot give back the space of generation {}: {error}",
                            generation.generation
                        ),
                    }
                }
            })
            .ok();
    }

    /// Waits for the sweep that runs, if any.
    pub(in crate::distributed::tcp) fn join_space_sweep(&self) {
        let handle = self.space_sweep.lock().take();
        if let Some(handle) = handle
            && handle.join().is_err()
        {
            self.poison_readers();
        }
    }

    /// Ends the sweep at shutdown: it must not outlive the partition lock.
    pub(in crate::distributed::tcp) fn stop_space_sweep(&self) {
        // Relaxed: a request the sweep may see late; the join orders the rest.
        self.space_sweep_stop.store(true, Ordering::Relaxed);
        self.join_space_sweep();
    }
}

fn cannot_punch(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::Unsupported || error.raw_os_error() == Some(libc::EOPNOTSUPP)
}
