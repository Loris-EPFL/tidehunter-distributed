use super::*;

fn signal_wake(fd: std::os::fd::RawFd) {
    let value = 1u64;
    // SAFETY: value is readable for eight bytes and fd is an open eventfd.
    let written = unsafe { libc::write(fd, (&value as *const u64).cast(), 8) };
    assert_eq!(
        written,
        8,
        "the test wrote the wake eventfd: {}",
        std::io::Error::last_os_error()
    );
}

fn take_wake(fd: std::os::fd::RawFd) -> Option<u64> {
    let mut value = 0u64;
    // SAFETY: value is writable for eight bytes and fd is an open eventfd.
    let read = unsafe { libc::read(fd, (&mut value as *mut u64).cast(), 8) };
    if read < 0 {
        let error = std::io::Error::last_os_error();
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::WouldBlock,
            "the test read the wake eventfd: {error}"
        );
        None
    } else {
        Some(value)
    }
}

#[test]
fn the_wake_poll_ends_the_enter_and_is_not_a_frame_cqe() {
    let (_dir, mut io) = fixture();
    let wake = crate::distributed::sys::eventfd().expect("a wake eventfd");
    io.register_worker_wake(wake.as_raw_fd())
        .expect("the ring watches the wake");
    // A held write leaves no frame CQE in the ring, so only the wake can end
    // the enter below.
    io.hold_completions(&[1]);
    io.submit_write(
        1,
        0,
        &[0x5a; 4096],
        Instant::now() + Duration::from_secs(10),
    )
    .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    while io.hooks.held_completions.is_empty() {
        assert!(Instant::now() < deadline, "the write CQE was not held");
        let _ = io.wait(Duration::from_millis(10));
        let _ = io.progress().unwrap();
    }
    assert!(
        io.operations.is_empty(),
        "the held write still owns a ring operation"
    );
    signal_wake(wake.as_raw_fd());
    assert!(
        !io.hooks.held_completions.is_empty(),
        "premise: the frame CQE is still held when the wake is signalled"
    );
    assert!(
        io.wait(PROGRESS_CAP).unwrap(),
        "the wake CQE did not end the enter before its hang guard"
    );
    let completions = io.progress().unwrap();
    assert!(
        completions.is_empty(),
        "the wake was delivered as {} frame completions",
        completions.len()
    );
    assert_eq!(
        io.wake_poll_completions(),
        1,
        "the wake poll CQE was not reaped exactly once"
    );
    assert_eq!(
        take_wake(wake.as_raw_fd()),
        None,
        "the wake handler did not drain the eventfd once"
    );
    io.release_held();
    let completions = io.progress().unwrap();
    assert_eq!(
        completions.len(),
        1,
        "the held write did not retire after the wake"
    );
    io.clear_worker_wake();
    assert!(io.shutdown().unwrap().is_empty());
}

/// A seeded alternation of silence, a data CQE, a wake and both: the one-shot
/// poll must be re-armed after every wake, so no signal is lost across 1000
/// steps.
#[test]
fn the_wake_poll_loses_no_wake_across_a_thousand_alternations() {
    let (_dir, mut io) = fixture();
    let wake = crate::distributed::sys::eventfd().expect("a wake eventfd");
    io.register_worker_wake(wake.as_raw_fd())
        .expect("the ring watches the wake");
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut signals = 0u64;
    let mut writes = 0u64;
    let mut completed = 0u64;
    for step in 0..1000u64 {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let id = step + 1;
        let offset = (step % 2) * 4096;
        match seed % 4 {
            0 => {
                assert!(
                    !io.wait(Duration::from_millis(2)).unwrap(),
                    "the silent ring returned a completion at step {step}"
                );
            }
            1 => {
                io.submit_write(
                    id,
                    offset,
                    &[step as u8; 4096],
                    Instant::now() + Duration::from_secs(10),
                )
                .unwrap();
                writes += 1;
                assert!(
                    io.wait(PROGRESS_CAP).unwrap(),
                    "the write CQE did not end the wait at step {step}"
                );
            }
            2 => {
                signal_wake(wake.as_raw_fd());
                signals += 1;
                assert!(
                    io.wait(PROGRESS_CAP).unwrap(),
                    "the wake CQE did not end the wait at step {step}"
                );
            }
            _ => {
                if seed & 8 == 0 {
                    io.submit_write(
                        id,
                        offset,
                        &[step as u8; 4096],
                        Instant::now() + Duration::from_secs(10),
                    )
                    .unwrap();
                    writes += 1;
                    signal_wake(wake.as_raw_fd());
                    signals += 1;
                } else {
                    signal_wake(wake.as_raw_fd());
                    signals += 1;
                    io.submit_write(
                        id,
                        offset,
                        &[step as u8; 4096],
                        Instant::now() + Duration::from_secs(10),
                    )
                    .unwrap();
                    writes += 1;
                }
                assert!(
                    io.wait(PROGRESS_CAP).unwrap(),
                    "the write and wake CQEs did not end the wait at step {step}"
                );
            }
        }
        completed += io.progress().unwrap().len() as u64;
        // A wake and a write can be posted together; the wake CQE may end the
        // wait first, and either CQE may still be in flight. Retire both before
        // the step is counted; a lost wake then trips the deadline.
        let deadline = Instant::now() + PROGRESS_CAP;
        while completed < writes || io.wake_poll_completions() < signals {
            assert!(
                Instant::now() < deadline,
                "step {step}: a write or wake completion did not retire"
            );
            let _ = io.wait(Duration::from_millis(100));
            completed += io.progress().unwrap().len() as u64;
        }
        assert_eq!(
            io.wake_poll_completions(),
            signals,
            "step {step}: a wake signal was lost"
        );
        assert_eq!(
            completed, writes,
            "step {step}: a write completion was lost"
        );
    }
    io.clear_worker_wake();
    assert!(io.shutdown().unwrap().is_empty());
}
