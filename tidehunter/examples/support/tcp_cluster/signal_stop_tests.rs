//! The owner stop condition: one shutdown, owned by its first request.

use super::{ShutdownSignal, block_shutdown_signals, request_shutdown};
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn the_first_stop_request_owns_shutdown_and_a_later_signal_is_ignored() {
    let shutdown = AtomicBool::new(false);
    assert!(
        request_shutdown(&shutdown, "sigterm"),
        "the first stop request must start the shutdown"
    );
    assert!(
        shutdown.load(Ordering::Acquire),
        "a started shutdown must be visible to the serving loop"
    );
    assert!(
        !request_shutdown(&shutdown, "sigint"),
        "a second signal during teardown must not restart the shutdown"
    );
    assert!(
        shutdown.load(Ordering::Acquire),
        "a second signal must leave the shutdown in progress"
    );
}

#[test]
fn only_sigterm_and_sigint_are_graceful_stop_signals() {
    assert_eq!(
        ShutdownSignal::from_raw(libc::SIGTERM),
        Some(ShutdownSignal::Terminate),
        "SIGTERM must stop the owner gracefully"
    );
    assert_eq!(
        ShutdownSignal::from_raw(libc::SIGINT),
        Some(ShutdownSignal::Interrupt),
        "SIGINT must stop the owner gracefully"
    );
    assert_eq!(
        ShutdownSignal::from_raw(libc::SIGHUP),
        None,
        "an unrelated signal must not be reported as a graceful stop"
    );
}

#[test]
fn blocking_shutdown_signals_masks_sigterm_and_sigint() {
    let mut previous = std::mem::MaybeUninit::<libc::sigset_t>::zeroed();
    // SAFETY: zeroed storage is a valid `sigset_t`; a null `set` only queries
    // and `pthread_sigmask` rewrites the words it reports without retaining the
    // pointer.
    let queried =
        unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, std::ptr::null(), previous.as_mut_ptr()) };
    assert_eq!(
        queried, 0,
        "querying the test thread signal mask must succeed"
    );
    // SAFETY: zeroed storage is valid and the successful query initialized the
    // words it writes.
    let previous = unsafe { previous.assume_init() };

    block_shutdown_signals().expect("blocking the owner stop signals must succeed");

    let mut current = std::mem::MaybeUninit::<libc::sigset_t>::zeroed();
    // SAFETY: zeroed storage is a valid `sigset_t`; a null `set` only queries
    // and `pthread_sigmask` rewrites the words it reports without retaining the
    // pointer.
    let queried =
        unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, std::ptr::null(), current.as_mut_ptr()) };
    assert_eq!(
        queried, 0,
        "querying the blocked thread signal mask must succeed"
    );
    // SAFETY: zeroed storage is valid and the successful query initialized the
    // words it writes.
    let current = unsafe { current.assume_init() };
    for signal in [libc::SIGTERM, libc::SIGINT] {
        // SAFETY: `current` is an initialized signal set; `sigismember` only
        // reads it and retains no pointer.
        let member = unsafe { libc::sigismember(&current, signal) };
        assert_eq!(
            member, 1,
            "signal {signal} must be blocked so only the monitor consumes it"
        );
    }

    // libtest reuses worker threads across tests, so leave this thread as found.
    // SAFETY: `previous` is an initialized signal set valid for this call, and
    // the old-set pointer is null, so `pthread_sigmask` does not write.
    let restored =
        unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &previous, std::ptr::null_mut()) };
    assert_eq!(
        restored, 0,
        "restoring the test thread signal mask must succeed"
    );
}
