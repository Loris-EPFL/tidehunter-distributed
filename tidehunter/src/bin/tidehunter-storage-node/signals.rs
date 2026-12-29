//! SIGTERM and SIGINT as requests to stop serving.

use std::io;
use std::mem::MaybeUninit;
use std::sync::Arc;
use std::thread;
use tidehunter::distributed::tcp::ServeShutdown;

/// SIGTERM and SIGINT, blocked so that only [`StopSignals::stop_on_delivery`]
/// takes them.
pub(crate) struct StopSignals(libc::sigset_t);

impl StopSignals {
    /// Blocks the signals in the calling thread. Threads created afterwards
    /// inherit the mask, so call this before any thread exists: the default
    /// action of either signal would end the process while its targets are
    /// still published.
    pub(crate) fn block() -> io::Result<Self> {
        let mut set = MaybeUninit::<libc::sigset_t>::zeroed();
        // SAFETY: `set` is writable, aligned storage for one `sigset_t`.
        if unsafe { libc::sigemptyset(set.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the storage was zeroed, which is a valid `sigset_t`, and
        // `sigemptyset` initialized it.
        let mut set = unsafe { set.assume_init() };
        for signal in [libc::SIGTERM, libc::SIGINT] {
            // SAFETY: `set` is initialized and the call keeps no pointer to it.
            if unsafe { libc::sigaddset(&mut set, signal) } != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        // SAFETY: `set` is initialized, a null old set is allowed, and the call
        // keeps no pointer.
        let error = unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()) };
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error));
        }
        Ok(Self(set))
    }

    /// Stops `shutdown` when the first of the signals arrives. Later ones stay
    /// pending, so they cannot cut short a stop in progress.
    pub(crate) fn stop_on_delivery(self, shutdown: Arc<ServeShutdown>) -> io::Result<()> {
        thread::Builder::new()
            .name("stop-signals".into())
            .spawn(move || {
                let mut signal = 0;
                // SAFETY: the set is initialized and `signal` is writable; both
                // outlive the call, which keeps neither pointer.
                let error = unsafe { libc::sigwait(&self.0, &mut signal) };
                if error != 0 {
                    // Without this thread no signal could stop the node.
                    let error = io::Error::from_raw_os_error(error);
                    eprintln!("tidehunter-storage-node: waiting for signals: {error}");
                }
                shutdown.stop();
            })?;
        Ok(())
    }
}
