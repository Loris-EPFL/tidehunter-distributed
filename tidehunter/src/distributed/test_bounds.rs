//! Waiting bounds shared by the distributed tests.

use std::time::Duration;

/// Raise this process's open-file soft limit to its hard limit, once.
///
/// One distributed fixture holds several hundred descriptors (one owner
/// process image per partition, its WAL files, sockets and wake fds). A test
/// binary runs several fixtures at once, so the peak is several thousand: the
/// shell default (often 1024 or 2048) is below it, and an open that runs out
/// of descriptors fails an unrelated test. The hard limit is the environment's
/// own maximum, never a production default; when it cannot be raised the suite
/// runs exactly as before.
#[cfg(test)]
pub(crate) fn raise_open_file_limit() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit writes the two fields of one `rlimit` through a
        // valid pointer; its return value reports failure without a partial
        // write.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0
            || limit.rlim_cur >= limit.rlim_max
        {
            return;
        }
        limit.rlim_cur = limit.rlim_max;
        // SAFETY: setrlimit reads the fully initialized `rlimit`; a refused
        // raise leaves the process at its current limit.
        let _ = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) };
    });
}

/// Safety cap for a wait that follows another thread's or owner's progress: a
/// handshake, a counter poll or a channel receive. The test passes when the
/// awaited event occurs, never because time passed, so the cap is large enough
/// that only a dead peer, not machine load, can reach it. It is not a timing
/// measurement; floors that prove a negative keep their own short sleeps.
pub(crate) const PROGRESS_CAP: Duration = Duration::from_secs(60);

/// The same cap for a whole child test-binary run, which the crash-model tests
/// spawn and poll with `try_wait`.
pub(crate) const CHILD_RUN_CAP: Duration = Duration::from_secs(600);
