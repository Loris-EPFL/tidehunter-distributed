//! Cold periodic memory-gauge reporter for one paper-benchmark database.
//!
//! The engine exposes one gated walk per database; this module owns the
//! paper-benchmark process's single reporter thread for that database. The
//! thread holds only a `Weak` database handle, sleeps between intervals, and
//! is stopped and joined on `Drop` or explicit `stop`.

use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub(crate) struct MemoryGaugeReporter {
    stop: Option<SyncSender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl MemoryGaugeReporter {
    /// Start one cold reporter when `interval_secs > 0`. Zero disables the
    /// reporter and spawns no thread.
    pub(crate) fn start<F>(interval_secs: u64, refresh: F) -> Option<Self>
    where
        F: Fn() + Send + 'static,
    {
        if interval_secs == 0 {
            return None;
        }
        let interval = Duration::from_secs(interval_secs);
        let (stop, receiver) = mpsc::sync_channel(1);
        let handle = thread::Builder::new()
            .name("memory-gauge-reporter".to_owned())
            .spawn(move || {
                loop {
                    match receiver.recv_timeout(interval) {
                        Ok(()) | Err(RecvTimeoutError::Disconnected) => break,
                        Err(RecvTimeoutError::Timeout) => refresh(),
                    }
                }
            })
            .ok()?;
        Some(Self {
            stop: Some(stop),
            handle: Some(handle),
        })
    }

    pub(crate) fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.try_send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for MemoryGaugeReporter {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
#[path = "memory_reporter_tests.rs"]
mod tests;
