//! The one thread per database that retires a write queue a resume detached.
//!
//! `LiveIo::shutdown` has no bound: a command lost with the controller can stay
//! outstanding until the kernel keep-alive fires, and `Drop for LiveIo` aborts
//! the process when DMA is still owned. A resume therefore moves the dead queue
//! here instead of draining it on the worker thread, exactly as the fail-stop
//! path already moves it outside the client mutex.

use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread::{self, JoinHandle};

use super::LiveWriteQueue;

/// One detached-queue retirer. Capacity is one queue per owner worker; a full
/// channel makes the resume fail instead of growing memory.
///
/// `None` on the channel is the stop: the clients that hold senders outlive the
/// database's `Drop`, so a closed channel alone would never end the thread.
pub(crate) struct ResumeReaper {
    sender: Option<SyncSender<Option<LiveWriteQueue>>>,
    thread: Option<JoinHandle<()>>,
}

impl ResumeReaper {
    pub(crate) fn start(capacity: usize) -> std::io::Result<Self> {
        let (sender, receiver): (
            SyncSender<Option<LiveWriteQueue>>,
            Receiver<Option<LiveWriteQueue>>,
        ) = sync_channel(capacity.max(1));
        let thread = thread::Builder::new()
            .name("live-resume-reaper".to_owned())
            .spawn(move || {
                let mut stopping = false;
                let mut next = receiver.recv().ok();
                // Ends at the stop, after every queue already sent was drained,
                // or when the last sender is gone.
                while let Some(message) = next {
                    match message {
                        Some(mut queue) => {
                            // A failed drain keeps the queue's own fail-stop
                            // `Drop` responsible for its DMA; report the cause.
                            if let Err(error) = queue.drain_failed() {
                                eprintln!("detached live write queue drain failed: {error}");
                            }
                        }
                        None => stopping = true,
                    }
                    next = if stopping {
                        receiver.try_recv().ok()
                    } else {
                        receiver.recv().ok()
                    };
                }
            })?;
        Ok(Self {
            sender: Some(sender),
            thread: Some(thread),
        })
    }

    /// The handle a write worker's client hands a detached queue to. `None`
    /// after the reaper stopped accepting work.
    pub(crate) fn sender(&self) -> Option<SyncSender<Option<LiveWriteQueue>>> {
        self.sender.clone()
    }

    /// Stop after the queues already sent, then join. Idempotent.
    pub(crate) fn finish(&mut self) {
        if let Some(sender) = self.sender.take() {
            // Fails only when the thread is already gone.
            let _ = sender.send(None);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for ResumeReaper {
    fn drop(&mut self) {
        self.finish();
    }
}
