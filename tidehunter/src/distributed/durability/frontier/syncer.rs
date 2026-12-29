//! The syncer thread of one frontier.

use super::{Frontier, FrontierError};
use std::io;
use std::sync::Arc;
use std::thread::JoinHandle;

/// Clears the syncer state when the thread ends, including by panic.
struct SyncerExit<'a>(&'a Frontier);

impl Drop for SyncerExit<'_> {
    fn drop(&mut self) {
        let mut st = self.0.state.lock();
        st.syncer_exited = true;
        st.syncer_running = false;
        if std::thread::panicking() {
            st.failure
                .get_or_insert_with(|| "syncer thread panicked".to_owned());
        }
        // Under the state lock: `wait_synced`/`wait_flush` check
        // `syncer_exited` under it and then park, and a parking_lot notify
        // issued outside it can be dropped in that window.
        self.0.wake_all();
    }
}

/// The one background syncer thread of an owner WAL.
///
/// Thread role: flush (slow disk work; never runs on network or request threads).
/// Shutdown: [`Syncer::shutdown`] or drop stops the frontier, drains with one final
/// fsync of the appended frontier, and joins the thread.
pub struct Syncer {
    frontier: Arc<Frontier>,
    thread: Option<JoinHandle<()>>,
}

impl Syncer {
    /// Start the syncer of `frontier`. `sync(end)` must make every WAL byte below `end`
    /// durable (fsync of the data and of any namespace change that locates it) before it
    /// returns `Ok`. It may make more durable. It runs without any frontier lock.
    /// An `Err` fails the frontier permanently. It must also take the barrier demand
    /// ([`Frontier::take_barrier_demand`]): a demand left queued starts another round
    /// at once, also while the frontier stops.
    pub fn spawn(
        name: &str,
        frontier: Arc<Frontier>,
        mut sync: impl FnMut(u64) -> io::Result<u64> + Send + 'static,
    ) -> io::Result<Self> {
        {
            let mut st = frontier.state.lock();
            if st.syncer_running || st.syncer_exited {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "frontier already has a syncer",
                ));
            }
            st.syncer_running = true;
        }
        let worker = Arc::clone(&frontier);
        let spawned = std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                let _exit = SyncerExit(&worker);
                // Terminates when `next_capture` returns None (stop or failure).
                while let Some(capture) = worker.next_capture() {
                    match sync(capture.end) {
                        Ok(end) => worker.finish_sync(&capture, end),
                        Err(error) => {
                            worker.fail_sync(format!("fsync through {}: {error}", capture.end));
                            return;
                        }
                    }
                }
            });
        match spawned {
            Ok(thread) => Ok(Self {
                frontier,
                thread: Some(thread),
            }),
            Err(error) => {
                frontier.state.lock().syncer_running = false;
                Err(error)
            }
        }
    }

    /// Stop, drain, and join. `Err(Failed)` if the frontier failed.
    pub fn shutdown(mut self) -> Result<(), FrontierError> {
        self.stop_and_join();
        if self.frontier.state.lock().failure.is_some() {
            Err(FrontierError::Failed)
        } else {
            Ok(())
        }
    }

    fn stop_and_join(&mut self) {
        self.frontier.stop();
        if let Some(thread) = self.thread.take() {
            // A panicked syncer already failed the frontier through `SyncerExit`.
            let _ = thread.join();
        }
    }
}

impl Drop for Syncer {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}
