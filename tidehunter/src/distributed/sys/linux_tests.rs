use super::super::{eventfd, signal_eventfd};
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const BOUND: Duration = Duration::from_secs(5);

/// A cooperative ring with one armed poll on `fd`.
fn armed_ring(fd: &OwnedFd) -> Ring {
    let mut ring = Ring::new(2, false, true).expect("ring");
    // SAFETY: the entry names no buffer and `fd` outlives the ring.
    assert!(unsafe { ring.push(&[(Sqe::PollAdd { fd: fd.as_raw_fd() }, 7)]) });
    ring.submit(false).expect("submit the poll");
    ring
}

/// Spin without a syscall: a syscall of this thread would post the completion.
fn spin_until(flag: &AtomicBool) {
    let deadline = Instant::now() + BOUND;
    while !flag.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "the other thread made no progress"
        );
        std::hint::spin_loop();
    }
}

#[test]
fn a_peek_sees_a_completion_that_waits_for_the_submitter() {
    let fd = eventfd().expect("eventfd");
    let armed = AtomicBool::new(false);
    let signaled = AtomicBool::new(false);
    std::thread::scope(|scope| {
        // Started first: the spawn is itself a syscall of the submitter.
        scope.spawn(|| {
            spin_until(&armed);
            signal_eventfd(fd.as_raw_fd()).expect("signal");
            signaled.store(true, Ordering::Release);
        });
        let mut ring = armed_ring(&fd);
        armed.store(true, Ordering::Release);
        spin_until(&signaled);
        assert!(
            ring.completion_ready(),
            "the peek missed a finished poll: {:?}",
            ring.features()
        );
        assert_eq!(ring.next_completion().map(|(data, _)| data), Some(7));
    });
}

#[test]
fn a_wake_from_another_thread_ends_the_submitters_wait() {
    let fd = eventfd().expect("eventfd");
    let mut ring = armed_ring(&fd);
    std::thread::scope(|scope| {
        scope.spawn(|| signal_eventfd(fd.as_raw_fd()).expect("signal"));
        ring.submit_and_wait_timeout(BOUND)
            .expect("the wake ends the wait");
        assert_eq!(ring.next_completion().map(|(data, _)| data), Some(7));
    });
}
