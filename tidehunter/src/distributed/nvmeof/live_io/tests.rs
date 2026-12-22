#![cfg(target_os = "linux")]

use super::*;
use std::fs::OpenOptions;
use std::os::fd::AsRawFd;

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
    assert!(
        io.wake_poll_active(),
        "the ring refused the wake poll on this host"
    );
    // A held write leaves no frame CQE in the ring, so only the wake can end
    // the enter below.
    io.hold_completions(&[1]);
    io.submit_write(
        1,
        0,
        &[0x5a; 4096],
        LiveWriteSync::None,
        Instant::now() + Duration::from_secs(10),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while io.held_completions.is_empty() {
        assert!(Instant::now() < deadline, "the write CQE was not held");
        let _ = io.wait(Duration::from_millis(10));
        let _ = io.progress().unwrap();
    }
    assert!(
        io.operations.is_empty(),
        "the held write still owns a ring operation"
    );
    signal_wake(wake.as_raw_fd());
    let started = Instant::now();
    assert!(
        io.wait(Duration::from_secs(5)).unwrap(),
        "the wake CQE did not end the enter"
    );
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "the wake entered through the clamp: waited {:?}",
        started.elapsed()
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
    assert!(!io.wake_poll_active(), "the wake poll stayed active");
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
                    LiveWriteSync::None,
                    Instant::now() + Duration::from_secs(10),
                )
                .unwrap();
                writes += 1;
                assert!(
                    io.wait(Duration::from_secs(5)).unwrap(),
                    "the write CQE did not end the wait at step {step}"
                );
            }
            2 => {
                signal_wake(wake.as_raw_fd());
                signals += 1;
                assert!(
                    io.wait(Duration::from_secs(5)).unwrap(),
                    "the wake CQE did not end the wait at step {step}"
                );
            }
            _ => {
                if seed & 8 == 0 {
                    io.submit_write(
                        id,
                        offset,
                        &[step as u8; 4096],
                        LiveWriteSync::None,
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
                        LiveWriteSync::None,
                        Instant::now() + Duration::from_secs(10),
                    )
                    .unwrap();
                    writes += 1;
                }
                assert!(
                    io.wait(Duration::from_secs(5)).unwrap(),
                    "the write and wake CQEs did not end the wait at step {step}"
                );
            }
        }
        completed += io.progress().unwrap().len() as u64;
        // A wake and a write can be posted together; the wake CQE may end the
        // wait first, and either CQE may still be in flight. Retire both before
        // the step is counted; a lost wake then trips the deadline.
        let deadline = Instant::now() + Duration::from_secs(5);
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

fn fixture() -> (tempdir::TempDir, LiveIo) {
    fixture_limits(8192, 4, 4 * (4096 + 4095))
}

#[test]
fn polled_ring_reads_or_reports_unsupported() {
    fn unsupported(error: LiveIoError) {
        let LiveIoError::Io(error) = error else {
            panic!("polled read failed without an OS unsupported error: {error}");
        };
        assert!(
            matches!(
                error.raw_os_error(),
                Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS)
            ),
            "unexpected polled I/O error: {error}"
        );
        eprintln!("local filesystem or kernel rejects polled I/O: {error}");
    }

    let (_dir, mut interrupt) = fixture();
    let expected = write_pattern(&mut interrupt, 0, 17);
    let mut polled = match LiveIo::new(
        interrupt.namespace.as_ref().unwrap().clone(),
        4,
        65536,
        true,
    ) {
        Ok(io) => io,
        Err(error) => {
            unsupported(error);
            return;
        }
    };
    let timeout = Duration::from_millis(10);
    let before_wait = (polled.stats.submit_ns, polled.stats.submissions);
    let started = Instant::now();
    assert!(!polled.wait(timeout).unwrap());
    assert!(started.elapsed() >= timeout);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "polled wait exceeded its bound"
    );
    assert_eq!(
        (polled.stats.submit_ns, polled.stats.submissions),
        before_wait
    );
    assert_eq!(
        polled
            .submit_reads(1, &[(20, 64)], Instant::now() + Duration::from_secs(10))
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert!(polled.wait(Duration::from_secs(10)).unwrap());
    let mut completions = polled.progress().unwrap();
    assert_eq!(
        completions.len(),
        1,
        "the polled CQE retires exactly one completion"
    );
    let completed = completions.remove(0);
    match completed.result {
        Ok(LiveIoResult::Reads(records)) => {
            assert_eq!(records.len(), 1);
            assert_eq!(&records[0][..], &expected[20..84]);
        }
        Err(error) => unsupported(error),
        Ok(LiveIoResult::Written | LiveIoResult::Flushed) => {
            panic!("polled read returned a write completion")
        }
    }
    assert_eq!(polled.outstanding(), 0);
    assert!(polled.shutdown().unwrap().is_empty());
}

#[test]
fn polled_ring_writes_or_reports_unsupported() {
    let (_dir, interrupt) = fixture();
    let mut polled = match LiveIo::new(
        interrupt.namespace.as_ref().unwrap().clone(),
        4,
        65536,
        true,
    ) {
        Ok(io) => io,
        Err(LiveIoError::Io(error)) => {
            assert_iopoll_unsupported(error.raw_os_error());
            return;
        }
        Err(error) => panic!("polled write ring setup failed: {error}"),
    };
    let expected = vec![0xa5; 4096];
    for (id, sync) in [(1, LiveWriteSync::None), (2, LiveWriteSync::Data)] {
        assert_eq!(
            polled
                .submit_write(
                    id,
                    0,
                    &expected,
                    sync,
                    Instant::now() + Duration::from_secs(10)
                )
                .unwrap(),
            LiveSubmitOutcome::Submitted
        );
        assert!(polled.wait(Duration::from_secs(10)).unwrap());
        let mut completions = polled.progress().unwrap();
        assert_eq!(
            completions.len(),
            1,
            "the polled write retires exactly one completion"
        );
        let completed = completions.remove(0);
        assert_eq!(completed.id, id);
        match completed.result {
            Ok(LiveIoResult::Written) => {}
            Err(LiveIoError::UnknownWrite) => {
                assert_iopoll_unsupported(polled.last_write_errno());
                assert_eq!(polled.outstanding(), 0);
                assert!(polled.shutdown().unwrap().is_empty());
                return;
            }
            result => panic!("unexpected polled write completion: {result:?}"),
        }
    }
    let mut actual = vec![0; 4096];
    std::os::unix::fs::FileExt::read_exact_at(
        &std::fs::File::open(_dir.path().join("wal")).unwrap(),
        &mut actual,
        0,
    )
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(polled.stats().completed_write_ops, 2);
    assert!(polled.shutdown().unwrap().is_empty());
}

fn assert_iopoll_unsupported(errno: Option<i32>) {
    assert!(
        matches!(errno, Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS)),
        "unexpected polled I/O errno: {errno:?}"
    );
    eprintln!("local filesystem or kernel rejects polled I/O: errno={errno:?}");
}

#[test]
fn owned_write_buffer_recycles_on_drop_success_and_failed_cqe() {
    let (_dir, mut io) = fixture_limits(8192, 2, 8191);
    let initial = io.credit();
    let pointer = {
        let mut buffer = io.write_buffer(4096).unwrap();
        assert_eq!(buffer.as_ptr() as usize % 4096, 0);
        buffer.fill(0xa5);
        buffer.as_ptr()
    };
    assert_eq!(io.credit(), initial);
    assert_eq!(io.write_pool.created_buffers(), 1);
    assert_eq!(io.write_pool.free_buffers(), 1);
    let deadline = Instant::now() + Duration::from_secs(10);
    // A device verdict other than `EIO`: `EIO` alone starts a page rewrite.
    for (id, result) in [(1, None), (2, Some(-libc::EINVAL)), (3, Some(2048))] {
        if let Some(result) = result {
            io.override_next_completion_result(result);
        }
        let mut buffer = io.write_buffer(4096).unwrap();
        assert_eq!(buffer.as_ptr(), pointer);
        for (index, byte) in buffer.iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        assert_eq!(
            buffer
                .submit_write_buffer(&mut io, id, 0, LiveWriteSync::Data, deadline)
                .unwrap(),
            LiveSubmitOutcome::Submitted
        );
        assert_eq!(io.credit(), (1, 0));
        assert!(matches!(io.write_buffer(4096), Err(LiveIoError::Full)));
        let result = completion(&mut io).result;
        if id == 1 {
            assert!(matches!(result, Ok(LiveIoResult::Written)));
        } else {
            assert!(matches!(result, Err(LiveIoError::UnknownWrite)));
        }
        assert_eq!(io.credit(), initial);
        assert_eq!(io.write_pool.free_buffers(), 1);
        assert_eq!(io.write_pool.created_buffers(), 1);
    }
    io.submit_reads(4, &[(0, 4096)], deadline).unwrap();
    let LiveIoResult::Reads(records) = completion(&mut io).result.unwrap() else {
        panic!("expected read result");
    };
    assert!(
        records[0]
            .iter()
            .enumerate()
            .all(|(index, byte)| *byte == (index % 251) as u8)
    );
    assert_eq!(io.credit(), initial);
}

#[test]
fn owned_write_buffer_rejects_unaligned_geometry_and_restores_credit() {
    let (_dir, mut io) = fixture();
    let initial = io.credit();
    assert!(matches!(
        io.write_buffer(4095),
        Err(LiveIoError::Invalid(_))
    ));
    assert!(matches!(
        io.write_buffer(4097),
        Err(LiveIoError::Invalid(_))
    ));
    let deadline = Instant::now() + Duration::from_secs(10);
    let buffer = io.write_buffer(4096).unwrap();
    assert!(matches!(
        buffer.submit_write_buffer(&mut io, 1, 1, LiveWriteSync::None, deadline),
        Err(LiveIoError::Invalid(_))
    ));
    assert_eq!(io.credit(), initial);
    assert_eq!(io.write_pool.free_buffers(), 1);
    assert!(io.operations.is_empty());
    assert!(io.requests.is_empty());
}

#[test]
fn write_pool_configuration_is_fixed_at_open() {
    let (_dir, mut io) = fixture_limits(8192, 2, 2 * (4096 + 4095));
    assert!(matches!(
        io.configure_write_pool(3, 4096),
        Err(LiveIoError::Invalid(_))
    ));
    assert!(matches!(
        io.configure_write_pool(1, 4095),
        Err(LiveIoError::Invalid(_))
    ));
    io.configure_write_pool(1, 4096).unwrap();
    assert!(matches!(
        io.configure_write_pool(2, 4096),
        Err(LiveIoError::Invalid(_))
    ));
    assert!(io.shutdown().unwrap().is_empty());
}

#[test]
fn write_pool_capacity_is_bounded_and_reports_full_without_blocking() {
    let (_dir, mut io) = fixture_limits(8192, 4, 4 * (4096 + 4095));
    io.configure_write_pool(2, 4096).unwrap();
    let first = io.write_buffer(4096).unwrap();
    let second = io.write_buffer(4096).unwrap();
    // The configured capacity bounds the loans, not the ring budget: a third
    // request reports Full at once and creates no buffer.
    assert!(matches!(io.write_buffer(4096), Err(LiveIoError::Full)));
    assert_eq!(io.write_pool.created_buffers(), 2);
    assert_eq!(io.write_pool.free_buffers(), 0);
    drop(first);
    assert_eq!(io.write_pool.free_buffers(), 1);
    let third = io.write_buffer(4096).unwrap();
    assert_eq!(io.write_pool.created_buffers(), 2);
    drop((second, third));
    assert_eq!(io.write_pool.free_buffers(), 2);
    assert!(io.shutdown().unwrap().is_empty());
}

#[test]
fn owned_write_buffer_returns_to_the_pool_only_after_its_cqe() {
    let (_dir, mut io) = fixture_limits(8192, 2, 2 * (4096 + 4095));
    io.configure_write_pool(1, 4096).unwrap();
    let mut buffer = io.write_buffer(4096).unwrap();
    let pointer = buffer.as_ptr();
    buffer.fill(0x3c);
    assert_eq!(
        io.write_pool.free_buffers(),
        0,
        "a filling buffer is not free"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        buffer
            .submit_write_buffer(&mut io, 1, 0, LiveWriteSync::Data, deadline)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    // Submitted: the device may DMA from the allocation, so the pool reports
    // exhaustion instead of handing the same bytes out again.
    assert_eq!(io.write_pool.free_buffers(), 0);
    assert!(matches!(io.write_buffer(4096), Err(LiveIoError::Full)));
    // The CQE harvest is the only transition back to the free list.
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Written)
    ));
    assert_eq!(io.write_pool.free_buffers(), 1);
    let reused = io.write_buffer(4096).unwrap();
    assert_eq!(reused.as_ptr(), pointer, "the completed buffer is reused");
    drop(reused);
    assert!(io.shutdown().unwrap().is_empty());
}

#[test]
fn write_buffer_filled_on_another_thread_writes_the_same_bytes() {
    let (dir, mut io) = fixture_limits(8192, 2, 2 * (4096 + 4095));
    io.configure_write_pool(1, 4096).unwrap();
    let expected: Vec<u8> = (0..4096).map(|index| (index % 251) as u8).collect();
    let pattern = expected.clone();
    let (to_filler, filler) = std::sync::mpsc::sync_channel::<LiveWriteBuffer>(1);
    let (to_queue, filled) = std::sync::mpsc::sync_channel::<LiveWriteBuffer>(1);
    let buffer = io.write_buffer(4096).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let mut buffer = filler.recv().unwrap();
            buffer.copy_from_slice(&pattern);
            to_queue.send(buffer).unwrap();
        });
        to_filler.send(buffer).unwrap();
        let buffer = filled.recv().unwrap();
        assert_eq!(
            buffer
                .submit_write_buffer(&mut io, 1, 0, LiveWriteSync::Data, deadline)
                .unwrap(),
            LiveSubmitOutcome::Submitted
        );
    });
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Written)
    ));
    let mut actual = vec![0; 4096];
    std::os::unix::fs::FileExt::read_exact_at(
        &std::fs::File::open(dir.path().join("wal")).unwrap(),
        &mut actual,
        0,
    )
    .unwrap();
    assert_eq!(
        actual, expected,
        "the bytes filled on the filler thread were written"
    );
}

#[test]
fn failed_write_buffer_submission_returns_the_buffer_exactly_once() {
    let (_dir, mut io) = fixture_limits(8192, 2, 2 * (4096 + 4095));
    io.configure_write_pool(2, 4096).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    // A refused geometry never names the buffer in an SQE.
    let buffer = io.write_buffer(4096).unwrap();
    assert!(matches!(
        buffer.submit_write_buffer(&mut io, 1, 1, LiveWriteSync::None, deadline),
        Err(LiveIoError::Invalid(_))
    ));
    assert_eq!(io.write_pool.free_buffers(), 1);
    assert_eq!(io.write_pool.created_buffers(), 1);
    // A duplicate request id is refused after admission: the second buffer
    // returns, the first stays in flight.
    let first = io.write_buffer(4096).unwrap();
    assert_eq!(
        first
            .submit_write_buffer(&mut io, 2, 0, LiveWriteSync::None, deadline)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let second = io.write_buffer(4096).unwrap();
    assert!(matches!(
        second.submit_write_buffer(&mut io, 2, 4096, LiveWriteSync::None, deadline),
        Err(LiveIoError::Invalid(_))
    ));
    assert_eq!(
        io.write_pool.free_buffers(),
        1,
        "only the refused buffer returned"
    );
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Written)
    ));
    assert_eq!(io.write_pool.free_buffers(), 2);
    assert!(io.shutdown().unwrap().is_empty());
}

#[test]
fn write_buffer_cannot_be_submitted_to_another_queue() {
    let (_dir_a, mut a) = fixture_limits(8192, 2, 2 * (4096 + 4095));
    let (_dir_b, mut b) = fixture_limits(8192, 2, 2 * (4096 + 4095));
    let (_dir_c, mut c) = fixture_limits(16384, 2, 2 * (8192 + 4095));
    a.configure_write_pool(1, 4096).unwrap();
    // B uses the same frame size, so its pool would silently accept A's
    // allocation; C uses a larger one, so it would discard it.
    b.configure_write_pool(1, 4096).unwrap();
    c.configure_write_pool(1, 8192).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    for other in [&mut b, &mut c] {
        let buffer = a.write_buffer(4096).unwrap();
        assert!(matches!(
            buffer.submit_write_buffer(&mut *other, 1, 0, LiveWriteSync::None, deadline),
            Err(LiveIoError::Invalid(_))
        ));
        assert_eq!(a.write_pool.free_buffers(), 1, "queue A regained its slot");
        assert_eq!(a.write_pool.created_buffers(), 1);
        assert_eq!(other.write_pool.created_buffers(), 0);
        assert_eq!(other.write_pool.free_buffers(), 0);
        assert!(other.operations.is_empty());
    }
    // The refused allocation is still the one queue A hands out and writes.
    let buffer = a.write_buffer(4096).unwrap();
    assert_eq!(
        buffer
            .submit_write_buffer(&mut a, 2, 0, LiveWriteSync::None, deadline)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert!(matches!(
        completion(&mut a).result,
        Ok(LiveIoResult::Written)
    ));
    assert_eq!(a.write_pool.free_buffers(), 1);
    assert!(a.shutdown().unwrap().is_empty());
    assert!(b.shutdown().unwrap().is_empty());
    assert!(c.shutdown().unwrap().is_empty());
}

#[test]
fn shutdown_with_in_flight_write_buffers_waits_for_every_completion() {
    let (_dir, mut io) = fixture_limits(8192, 2, 2 * (4096 + 4095));
    io.configure_write_pool(2, 4096).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    for id in 1..=2u64 {
        let mut buffer = io.write_buffer(4096).unwrap();
        buffer.fill(id as u8);
        assert_eq!(
            buffer
                .submit_write_buffer(&mut io, id, (id - 1) * 4096, LiveWriteSync::Data, deadline)
                .unwrap(),
            LiveSubmitOutcome::Submitted
        );
    }
    assert_eq!(io.write_pool.free_buffers(), 0);
    let mut completed = io.shutdown().unwrap();
    completed.sort_by_key(|completion| completion.id);
    assert_eq!(completed.len(), 2, "shutdown drained both frames");
    assert!(
        completed
            .iter()
            .all(|completion| matches!(completion.result, Ok(LiveIoResult::Written)))
    );
    assert_eq!(
        io.write_pool.free_buffers(),
        2,
        "every DMA buffer returned after the drain"
    );
    assert_eq!(io.operations.len(), 0);
}
fn fixture_limits(bytes: u64, slots: usize, budget: usize) -> (tempdir::TempDir, LiveIo) {
    let dir = tempdir::TempDir::new("live-namespace").unwrap();
    let path = dir.path().join("wal");
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.set_len(bytes).unwrap();
    let namespace =
        LiveNamespace::open_local_file(&path, bytes, 4096, LiveNamespaceAccess::ReadWrite).unwrap();
    let io = LiveIo::new(namespace, slots, budget, false).unwrap();
    (dir, io)
}
fn completion(io: &mut LiveIo) -> LiveCompletion {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(c) = io.progress().unwrap().pop() {
            return c;
        }
        assert!(
            Instant::now() < deadline,
            "local file operation did not retire"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn attached_files_read_the_selected_namespace_and_reject_wrong_block_size() {
    let (dir, mut io) = fixture();
    let mut slots = Vec::new();
    for (index, value) in [11u8, 22].into_iter().enumerate() {
        let path = dir.path().join(format!("attached-{index}"));
        std::fs::write(&path, [value; 8192]).unwrap();
        let namespace = Arc::new(
            LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadShared)
                .unwrap(),
        );
        slots.push(io.attach(namespace).unwrap());
    }
    // The ring's file table covers the base namespace and every attachment,
    // in index order. On this host registration succeeds; a kernel that
    // refuses it leaves the count zero and the reads below still pass on plain
    // descriptors, so the assertion is on the index mapping, not on the probe.
    if io.stats().file_ring_registered {
        assert!(
            io.fixed_table && io.own_registered,
            "the fixed file table and own namespace slot are registered"
        );
        assert!(
            io.slot_registered
                .iter()
                .take(slots.len())
                .all(|&used| used),
            "every attached descriptor fills its file table slot"
        );
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    for (index, value) in [11u8, 22].into_iter().enumerate() {
        let plan = io.plan_read_request_at(slots[index], &[(17, 13)]).unwrap();
        io.submit_planned_reads_at(index as u64, slots[index], plan, deadline, None)
            .unwrap();
        let LiveIoResult::Reads(records) = completion(&mut io).result.unwrap() else {
            panic!("expected reads")
        };
        assert_eq!(&records[0][..], &[value; 13]);
    }
    let path = dir.path().join("attached-0");
    let different = Arc::new(
        LiveNamespace::open_local_file(&path, 8192, 512, LiveNamespaceAccess::ReadShared).unwrap(),
    );
    assert!(matches!(
        io.attach(different),
        Err(LiveIoError::Invalid(
            "attached namespace block size differs"
        ))
    ));
    let namespace =
        LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadShared).unwrap();
    let mut readonly = LiveIo::new(namespace, 2, 16384, false).unwrap();
    assert!(matches!(
        readonly.submit_write(3, 0, &[0; 4096], LiveWriteSync::None, deadline),
        Err(LiveIoError::Invalid("namespace is read only"))
    ));
    assert!(matches!(
        readonly.write_buffer(4096),
        Err(LiveIoError::Invalid("namespace is read only"))
    ));
    assert_eq!(io.attached.len(), 2);
    io.shutdown().unwrap();
    assert!(matches!(
        io.attach(Arc::new(
            LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadShared)
                .unwrap()
        )),
        Err(LiveIoError::Invalid("queue closed"))
    ));
}
#[test]
fn scalar_plans_and_member_metadata_stay_inline() {
    let (_dir, mut io) = fixture();
    let plan = io
        .plan_reads(io.namespace.as_ref().unwrap().bytes, &[(20, 8)])
        .unwrap();
    assert!(!plan.spilled());
    assert_eq!(plan.len(), 1);
    assert!(!plan[0].members.spilled());
    let plan = io.plan_read_request(&[(20, 8)]).unwrap();
    assert_eq!((plan.slots(), plan.bytes()), (1, 8191));
    let deadline = Instant::now() + Duration::from_secs(10);
    io.submit_write(1, 0, &[7; 4096], LiveWriteSync::Data, deadline)
        .unwrap();
    assert_eq!(io.requests[&1].records.capacity(), 0);
    assert!(!io.operations.values().next().unwrap().members.spilled());
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Written)
    ));
    io.submit_reads(2, &[(20, 8)], deadline).unwrap();
    assert!(!io.operations.values().next().unwrap().members.spilled());
    let LiveIoResult::Reads(records) = completion(&mut io).result.unwrap() else {
        panic!("expected reads")
    };
    assert_eq!(&records[0][..], &[7; 8]);
}
#[test]
fn local_file_exact_write_and_ordered_ranged_reads() {
    let (_dir, mut io) = fixture();
    let data: Vec<u8> = (0..4096).map(|n| (n % 251) as u8).collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_write(1, 0, &data, LiveWriteSync::Data, deadline)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Written)
    ));
    assert_eq!(
        io.submit_reads(2, &[(300, 30), (0, 10), (4090, 6)], deadline)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let LiveIoResult::Reads(records) = completion(&mut io).result.unwrap() else {
        panic!("expected reads")
    };
    let records: Vec<Vec<u8>> = records.iter().map(|record| record[..].to_vec()).collect();
    assert_eq!(
        records,
        vec![
            data[300..330].to_vec(),
            data[..10].to_vec(),
            data[4090..].to_vec()
        ]
    );
    assert_eq!(io.stats().copy_bytes_avoided, 46);
    assert_eq!(io.stats().completions, 2);
    assert_eq!(io.stats().data_sync_writes, 1);
    assert_eq!(io.stats().merged_members, 2);
    assert_eq!(io.stats().read_sqes_saved, 2);
    assert_eq!(io.stats().barrier_count, 0);
    assert!(io.shutdown().unwrap().is_empty());
}

/// A read whose SQEs were accepted and whose CQE reports success is a
/// success even when the queue observes it after the deadline. The deadline
/// bounds how long a caller waits for an outstanding I/O, not whether data
/// that arrived is usable. The hook moves the deadline to the insertion time,
/// so the CQE is necessarily observed overdue without a sleep or device delay.
#[test]
fn a_successful_read_observed_after_its_deadline_is_still_success() {
    let (_dir, mut io) = fixture();
    let data = write_pattern(&mut io, 0, 3);
    io.expire_after_submit();
    assert_eq!(
        io.submit_reads(7, &[(10, 20)], Instant::now() + Duration::from_secs(10))
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let completed = completion(&mut io);
    let LiveIoResult::Reads(mut records) = completed
        .result
        .expect("a terminal success stays a success after its deadline")
    else {
        panic!("expected a read completion");
    };
    assert_eq!(&records.pop().unwrap()[..], &data[10..30]);
    assert_eq!(io.stats().timeouts, 0, "a late success is not a timeout");
    assert!(io.shutdown().unwrap().is_empty());
}
fn write_pattern(io: &mut LiveIo, offset: u64, seed: u8) -> Vec<u8> {
    let data: Vec<u8> = (0..4096).map(|n| (n % 250) as u8 ^ seed).collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_write(
            900 + u64::from(seed),
            offset,
            &data,
            LiveWriteSync::None,
            deadline
        )
        .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert!(matches!(completion(io).result, Ok(LiveIoResult::Written)));
    data
}
fn read_member(io: &mut LiveIo, id: u64, offset: u64, len: usize) -> Bytes {
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_reads(id, &[(offset, len)], deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let completed = completion(io);
    assert_eq!(completed.id, id);
    let LiveIoResult::Reads(mut records) = completed.result.unwrap() else {
        panic!("expected reads")
    };
    records.pop().unwrap()
}
#[test]
fn member_slice_pins_its_block_until_every_slice_drops_then_recycles() {
    let (_dir, mut io) = fixture();
    let first = write_pattern(&mut io, 0, 1);
    let second = write_pattern(&mut io, 4096, 2);
    let slice = read_member(&mut io, 1, 10, 20);
    let part = slice.slice(0..5);
    assert_eq!(&slice[..], &first[10..30]);
    // The block is lent: outside the byte budget and not in the pool.
    io.reclaim();
    assert_eq!((io.pool.len(), io.allocated_bytes), (0, 0));
    // A later read must not reuse or overwrite the lent block.
    let other = read_member(&mut io, 2, 4096 + 10, 20);
    assert_eq!(&other[..], &second[10..30]);
    assert_eq!(&slice[..], &first[10..30]);
    drop(other);
    drop(slice);
    io.reclaim();
    // Another slice still references the first block.
    assert_eq!(io.pool.len(), 1);
    assert_eq!(&part[..], &first[10..15]);
    drop(part);
    io.reclaim();
    assert_eq!(io.pool.len(), 2);
    assert_eq!(io.allocated_bytes, 2 * (4096 + 4095));
    assert_eq!(io.stats().copy_bytes_avoided, 40);
    // A recycled block serves the next read without a new allocation.
    let again = read_member(&mut io, 3, 20, 4);
    assert_eq!(&again[..], &first[20..24]);
    assert_eq!(io.allocated_bytes, 4096 + 4095);
    assert!(io.shutdown().unwrap().is_empty());
}
#[test]
fn blocks_returned_together_never_queue_more_bytes_than_the_budget() {
    let block = 4096 + 4095;
    let dir = tempdir::TempDir::new("live-return-budget").unwrap();
    let path = dir.path().join("wal");
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.set_len(8192).unwrap();
    let namespace =
        LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadWrite).unwrap();
    // Eight slots (so the channel could hold eight blocks) but a budget of two.
    let mut io = LiveIo::new(namespace, 8, 2 * block, false).unwrap();
    let data = write_pattern(&mut io, 0, 9);
    // Lent blocks leave the budget, so all eight reads succeed and stay retained.
    let retained: Vec<Bytes> = (0..8)
        .map(|n| read_member(&mut io, 20 + n, n * 4, 4))
        .collect();
    for (n, slice) in retained.iter().enumerate() {
        assert_eq!(&slice[..], &data[n * 4..n * 4 + 4]);
    }
    // Dropping them together offers eight blocks; only the budget is queued.
    drop(retained);
    let queued = io.lane.queued_bytes.load(Ordering::Relaxed);
    assert!(queued <= 2 * block, "queued {queued} > budget");
    assert_eq!(queued, 2 * block);
    io.reclaim();
    assert_eq!(io.lane.queued_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(io.pool.len(), 2);
    assert!(io.allocated_bytes <= 2 * block);
    assert!(io.shutdown().unwrap().is_empty());
}
#[test]
fn retained_slices_neither_starve_the_queue_nor_dangle_after_it_drops() {
    let (_dir, mut io) = fixture();
    let data = write_pattern(&mut io, 0, 3);
    // The budget holds four blocks; lent blocks leave it.
    let retained: Vec<Bytes> = (0..8)
        .map(|n| read_member(&mut io, 10 + n, n * 4, 4))
        .collect();
    assert_eq!(io.allocated_bytes, 0);
    assert!(io.shutdown().unwrap().is_empty());
    drop(io);
    for (n, slice) in retained.iter().enumerate() {
        assert_eq!(&slice[..], &data[n * 4..n * 4 + 4]);
    }
    drop(retained);
}
#[test]
fn requests_run_in_flight_together_and_complete_independently() {
    let (_dir, mut io) = fixture();
    let first = write_pattern(&mut io, 0, 4);
    let second = write_pattern(&mut io, 4096, 5);
    let deadline = Instant::now() + Duration::from_secs(10);
    for (id, offset) in [(1, 0), (2, 4096), (3, 100)] {
        assert_eq!(
            io.submit_reads(id, &[(offset, 8)], deadline).unwrap(),
            LiveSubmitOutcome::Submitted
        );
    }
    // Submission starts the I/O; none of it waits for a progress call.
    assert_eq!(io.stats().submissions, 3 + 2);
    assert_eq!(io.outstanding(), 3);
    let mut done = Vec::new();
    let patience = Instant::now() + Duration::from_secs(10);
    while done.len() < 3 {
        assert!(Instant::now() < patience, "reads did not retire");
        done.extend(io.progress().unwrap());
    }
    done.sort_by_key(|c| c.id);
    let expected = [&first[..8], &second[..8], &first[100..108]];
    for (completion, want) in done.into_iter().zip(expected) {
        let LiveIoResult::Reads(records) = completion.result.unwrap() else {
            panic!("expected reads")
        };
        assert_eq!(&records[0][..], want);
    }
}
#[test]
fn truncated_local_file_short_read_retires_without_retry() {
    let (dir, mut io) = fixture();
    OpenOptions::new()
        .write(true)
        .open(dir.path().join("wal"))
        .unwrap()
        .set_len(4096)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_reads(1, &[(0, 8192)], deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let result = completion(&mut io);
    assert_eq!(result.id, 1);
    assert!(
        matches!(&result.result, Err(LiveIoError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof)
    );
    let stats = io.stats();
    assert_eq!(stats.read_operations, 1);
    assert_eq!(stats.submissions, 1);
    assert_eq!(stats.completions, 1);
    assert_eq!(stats.errors, 1);
    assert!(io.shutdown().unwrap().is_empty());
}
#[test]
fn failed_partial_preparation_restores_buffer_capacity() {
    let (_dir, mut io) = fixture_limits(16384, 4, 4 * (4096 + 4095));
    io.fail_buffer_after = Some(1);
    let deadline = Instant::now() + Duration::from_secs(10);
    assert!(io.submit_reads(1, &[(0, 1), (8192, 1)], deadline).is_err());
    assert_eq!(io.pool.len(), 1);
    assert_eq!(
        io.submit_reads(2, &[(0, 1)], deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Reads(_))
    ));
    assert_eq!(io.stats().submissions, 1);
    assert_eq!(io.stats().completions, 1);
    assert!(io.shutdown().unwrap().is_empty());
}
#[test]
fn rejects_bad_ranges_and_cancelled_write_is_unknown_after_retirement() {
    let (_dir, mut io) = fixture();
    let deadline = Instant::now() + Duration::from_secs(10);
    assert!(
        io.submit_write(1, 1, &[0; 4096], LiveWriteSync::None, deadline)
            .is_err()
    );
    assert!(
        io.submit_write(1, 0, &[0; 17], LiveWriteSync::None, deadline)
            .is_err()
    );
    assert!(io.submit_reads(1, &[(8190, 4)], deadline).is_err());
    assert!(io.submit_reads(1, &[(0, 0)], deadline).is_err());
    assert_eq!(
        io.submit_write(2, 0, &[7; 4096], LiveWriteSync::None, deadline)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    io.cancel(2);
    assert!(matches!(
        completion(&mut io).result,
        Err(LiveIoError::UnknownWrite)
    ));
    assert_eq!(io.stats().completions, 1);
    assert_eq!(io.stats().cancellations, 1);
}
#[test]
fn wait_times_out_idle_and_submits_without_harvesting() {
    let (_dir, mut io) = fixture();
    let timeout = Duration::from_millis(10);
    let started = Instant::now();
    assert!(!io.wait(timeout).unwrap());
    assert!(started.elapsed() >= timeout);
    let deadline = Instant::now() + Duration::from_secs(10);
    // Internal submit keeps SQEs queued, unlike the eager public read API.
    let reads = io
        .plan_reads(io.namespace.as_ref().unwrap().bytes, &[(20, 4), (40, 4)])
        .unwrap();
    assert_eq!(
        io.submit(0, reads, None, deadline, None).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert_eq!(io.stats().submissions, 0);
    assert!(io.wait(Duration::from_secs(10)).unwrap());
    assert_eq!(io.stats().submissions, 1);
    assert_eq!(io.stats().completions, 0);
    assert_eq!(io.outstanding(), 1);
    assert!(io.queued.is_empty());
    assert!(io.operations.values().all(|op| op.submitted.is_some()));
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Reads(_))
    ));
    assert_eq!(io.stats().completions, 1);
    // Also exercise the eager public API without a preceding progress.
    io.submit_reads(2, &[(0, 1)], deadline).unwrap();
    assert!(io.wait(Duration::from_secs(10)).unwrap());
    assert_eq!(completion(&mut io).id, 2);
}

/// The inline read leaves its SQE queued and its waiting enter posts the SQE
/// and waits for the CQE in one `io_uring_enter`. A separate submit enter first
/// would be two enters for one read.
#[test]
fn deferred_read_wait_carries_its_submission_in_one_enter() {
    let (_dir, mut io) = fixture();
    let expected = write_pattern(&mut io, 0, 21);
    let before = io.stats();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = io.plan_read_request(&[(20, 16)]).unwrap();
    assert_eq!(
        io.submit_planned_reads_traced_deferred(1, plan, deadline, None)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert_eq!(
        (io.stats().enters, io.stats().submissions),
        (before.enters, before.submissions),
        "a deferred submission leaves the SQE queued without an enter"
    );
    assert!(io.wait(Duration::from_secs(10)).unwrap());
    assert_eq!(
        io.stats().enters - before.enters,
        1,
        "one enter posts the SQE and waits for its CQE"
    );
    assert_eq!(io.stats().submissions - before.submissions, 1);
    assert_eq!(io.stats().submit_calls - before.submit_calls, 1);
    let mut completions = io.progress().unwrap();
    assert_eq!(completions.len(), 1, "the read retires exactly once");
    let LiveIoResult::Reads(records) = completions.remove(0).result.unwrap() else {
        panic!("expected a read completion")
    };
    assert_eq!(&records[0][..], &expected[20..36]);
    assert_eq!(
        io.stats().enters - before.enters,
        1,
        "harvesting a posted CQE enters nothing"
    );
    assert!(io.shutdown().unwrap().is_empty());
}

/// A zero-timeout wait that carries a submission reports a timeout as
/// `Ok(false)`, never as a submission error: the SQE was consumed and the
/// request stays open.
#[test]
fn deferred_read_wait_timeout_is_not_a_submission_error() {
    let (_dir, mut io) = fixture();
    let _ = write_pattern(&mut io, 0, 22);
    let before = io.stats();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = io.plan_read_request(&[(0, 8)]).unwrap();
    io.submit_planned_reads_traced_deferred(1, plan, deadline, None)
        .unwrap();
    assert!(io.wait(Duration::ZERO).is_ok());
    assert_eq!(io.stats().enters - before.enters, 1);
    assert_eq!(io.stats().submissions - before.submissions, 1);
    assert_eq!(io.stats().errors, before.errors);
    assert_eq!(io.stats().timeouts, before.timeouts);
    let drained = io.shutdown().unwrap();
    assert_eq!(
        drained
            .iter()
            .filter(|completion| completion.result.is_err())
            .count(),
        0,
        "a wait timeout is not a verdict on the read"
    );
}

/// An enter that the kernel refuses while it carries a submission is a
/// submission error. The queued SQE stays queued and the request keeps that
/// error, rather than the failure passing as a wait timeout.
#[test]
fn refused_merged_enter_is_a_submission_error() {
    let (_dir, mut io) = fixture();
    let _ = write_pattern(&mut io, 0, 23);
    let before = io.stats();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = io.plan_read_request(&[(0, 8)]).unwrap();
    io.submit_planned_reads_traced_deferred(7, plan, deadline, None)
        .unwrap();
    io.override_enter_result(libc::EIO);
    let error = io
        .wait(Duration::from_secs(10))
        .expect_err("a refused submit must not pass as a wait timeout");
    assert!(
        matches!(&error, LiveIoError::Io(error) if error.raw_os_error() == Some(libc::EIO)),
        "unexpected error: {error:?}"
    );
    assert_eq!(io.stats().errors, before.errors + 1);
    assert_eq!(
        io.stats().timeouts,
        before.timeouts,
        "a refused submit is not a deadline expiry"
    );
    assert_eq!(io.stats().enters - before.enters, 1);
    assert_eq!(
        io.stats().submissions,
        before.submissions,
        "the refused enter consumed no SQE"
    );
    // The next progress call still submits the queued SQE, and the request
    // reports the submission error it was marked with.
    let drained = io.shutdown().unwrap();
    assert_eq!(drained.len(), 1, "the queued read still retires");
    assert!(
        matches!(&drained[0].result, Err(LiveIoError::Io(_))),
        "the request keeps its submission error: {:?}",
        drained[0].result
    );
}

#[test]
fn merged_reads_preserve_order_duplicates_touching_and_gaps() {
    let (_dir, mut io) = fixture_limits(16384, 4, 4 * (4096 + 4095));
    let first = write_pattern(&mut io, 0, 1);
    let second = write_pattern(&mut io, 4096, 2);
    let fourth = write_pattern(&mut io, 12288, 3);
    // Out of order, duplicate, overlapping, touching and separated by a gap.
    let ranges = [(4098, 6), (20, 8), (4090, 12), (20, 8), (12290, 4)];
    let plan = io.plan_read_request(&ranges).unwrap();
    let (sqes, bytes) = (plan.slots(), plan.bytes());
    assert_eq!((sqes, bytes), (2, 8192 + 4095 + 4096 + 4095));
    let upper: usize = ranges
        .iter()
        .map(|&(o, n)| io.read_charge(o, n).unwrap())
        .sum();
    assert!(bytes < upper);
    let before = io.stats();
    io.submit_reads(1, &ranges, Instant::now() + Duration::from_secs(10))
        .unwrap();
    assert_eq!(io.outstanding(), 2);
    assert_eq!(io.used_bytes, bytes);
    assert_eq!(io.credit(), (2, io.max_bytes - bytes));
    let LiveIoResult::Reads(records) = completion(&mut io).result.unwrap() else {
        panic!("reads")
    };
    let crossing: Vec<u8> = first[4090..].iter().chain(&second[..6]).copied().collect();
    let expected: [&[u8]; 5] = [
        &second[2..8],
        &first[20..28],
        &crossing,
        &first[20..28],
        &fourth[2..6],
    ];
    for (record, expected) in records.iter().zip(expected) {
        assert_eq!(&record[..], expected);
    }
    let after = io.stats();
    assert_eq!(after.read_operations - before.read_operations, 2);
    assert_eq!(
        after.completed_read_bytes - before.completed_read_bytes,
        12288
    );
    assert_eq!(after.merged_members - before.merged_members, 3);
    assert_eq!(after.read_sqes_saved - before.read_sqes_saved, 3);
    assert_eq!(after.copy_bytes_avoided - before.copy_bytes_avoided, 38);
    assert_eq!(io.credit(), io.capacity());
    assert_eq!(io.allocated_bytes, 0);
    // The duplicate slices share their block, not separate return entries.
    let retained = records[1].clone();
    drop(records);
    io.reclaim();
    assert_eq!(io.pool.len(), 1);
    assert_eq!(io.allocated_bytes, 4096 + 4095);
    drop(retained);
    io.reclaim();
    assert_eq!(io.pool.len(), 2);
    assert_eq!(io.allocated_bytes, bytes);
}

#[test]
fn thirty_three_same_block_members_split_at_thirty_two() {
    let (_dir, mut io) = fixture_limits(8192, 2, 2 * (4096 + 4095));
    let data = write_pattern(&mut io, 0, 4);
    let ranges: Vec<_> = (0..33).map(|index| (index * 7, 3)).collect();
    assert_eq!(
        {
            let plan = io.plan_read_request(&ranges).unwrap();
            (plan.slots(), plan.bytes())
        },
        (2, 2 * (4096 + 4095))
    );
    io.submit_reads(1, &ranges, Instant::now() + Duration::from_secs(10))
        .unwrap();
    assert_eq!(io.outstanding(), 2);
    let LiveIoResult::Reads(records) = completion(&mut io).result.unwrap() else {
        panic!("reads")
    };
    assert_eq!(records.len(), 33);
    for (index, record) in records.iter().enumerate() {
        assert_eq!(&record[..], &data[index * 7..index * 7 + 3]);
    }
    assert_eq!(io.stats().read_operations, 2);
    assert_eq!(io.stats().read_sqes_saved, 31);
    assert_eq!(io.used_bytes, 0);
}

#[test]
fn merged_range_never_exceeds_byte_budget() {
    let (_dir, mut io) = fixture_limits(8192, 2, 4096 + 4095);
    let ranges = [(0, 1), (4096, 1)];
    let plan = io
        .plan_reads(io.namespace.as_ref().unwrap().bytes, &ranges)
        .unwrap();
    assert_eq!(plan.len(), 2);
    assert!(plan.iter().all(|read| read.len + 4095 <= io.max_bytes));
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_reads(1, &ranges, deadline).unwrap(),
        LiveSubmitOutcome::Full
    );
    assert_eq!(
        io.submit_reads(2, &[(0, 8192)], deadline).unwrap(),
        LiveSubmitOutcome::Full
    );
    assert_eq!(io.outstanding(), 0);
    assert_eq!(io.used_bytes, 0);
    assert_eq!(io.allocated_bytes, 0);
    assert_eq!(
        io.submit_reads(3, &[(0, 1), (20, 1)], deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert_eq!(io.outstanding(), 1);
    assert_eq!(io.used_bytes, 8191);
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Reads(_))
    ));
    io.reclaim();
    assert_eq!(io.allocated_bytes, 8191);
}

#[test]
fn failed_merged_read_fails_request_and_restores_credit() {
    let (dir, mut io) = fixture();
    OpenOptions::new()
        .write(true)
        .open(dir.path().join("wal"))
        .unwrap()
        .set_len(4096)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    io.submit_reads(1, &[(0, 8), (4096, 8), (4096, 8)], deadline)
        .unwrap();
    assert_eq!(io.outstanding(), 1);
    assert_eq!(io.used_bytes, 8192 + 4095);
    let completed = completion(&mut io);
    assert!(
        matches!(&completed.result, Err(LiveIoError::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof)
    );
    assert_eq!(io.credit(), io.capacity());
    assert!(io.requests.is_empty());
    assert_eq!(io.pool.len(), 1);
    assert_eq!(io.allocated_bytes, 8192 + 4095);
    assert_eq!(io.stats().copy_bytes_avoided, 0);
    assert_eq!(io.stats().errors, 1);
    assert_eq!(io.stats().completions, 1);
    assert_eq!(io.lane.queued_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(&read_member(&mut io, 2, 0, 8)[..], &[0; 8]);
    assert_eq!(io.credit(), io.capacity());
}

#[test]
fn failed_merged_sqe_discards_successful_sibling_and_returns_both_blocks() {
    let (dir, mut io) = fixture_limits(16384, 4, 4 * 8191);
    OpenOptions::new()
        .write(true)
        .open(dir.path().join("wal"))
        .unwrap()
        .set_len(12288)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    io.submit_reads(1, &[(0, 8), (8192, 8), (12288, 8)], deadline)
        .unwrap();
    assert_eq!(io.outstanding(), 2);
    assert!(matches!(
        completion(&mut io).result,
        Err(LiveIoError::Io(_))
    ));
    io.reclaim();
    assert_eq!(io.credit(), io.capacity());
    assert!(io.requests.is_empty());
    assert_eq!(io.pool.len(), 2);
    assert_eq!(io.allocated_bytes, 4096 + 4095 + 8192 + 4095);
    assert_eq!(io.lane.queued_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(io.stats().completions, 2);
    assert_eq!(io.stats().errors, 1);
}

#[test]
fn merged_requests_use_exact_credit_and_cancel_only_after_retirement() {
    let (_dir, mut io) = fixture_limits(8192, 2, 2 * 8191);
    let deadline = Instant::now() + Duration::from_secs(10);
    io.submit_reads(1, &[(0, 8), (20, 8)], deadline).unwrap();
    assert_eq!(io.credit(), (1, 8191));
    io.submit_reads(2, &[(4096, 8), (4116, 8)], deadline)
        .unwrap();
    assert_eq!(io.credit(), (0, 0));
    assert_eq!(
        io.submit_reads(3, &[(0, 1)], deadline).unwrap(),
        LiveSubmitOutcome::Full
    );
    io.cancel(1);
    io.cancel(2);
    assert_eq!(io.credit(), (0, 0));
    let mut done = Vec::new();
    for _ in 0..100 {
        io.wait(Duration::from_millis(100)).unwrap();
        done.extend(io.progress().unwrap());
        if done.len() == 2 {
            break;
        }
    }
    assert_eq!(done.len(), 2);
    assert!(
        done.iter()
            .all(|c| matches!(c.result, Err(LiveIoError::Cancelled)))
    );
    assert_eq!(io.credit(), io.capacity());
    assert_eq!(io.pool.len(), 2);
    assert_eq!(io.allocated_bytes, 2 * 8191);
    assert_eq!(io.stats().copy_bytes_avoided, 0);
}

#[test]
fn namespace_flush_uses_one_slot_without_a_buffer_and_retires_unknown_outcomes() {
    let (_dir, mut io) = fixture();
    let deadline = Instant::now() + Duration::from_secs(10);
    let before = io.credit();
    let allocated = io.allocated_bytes;
    let id = io.submit_flush(100, deadline).unwrap();
    assert_eq!(id, 100);
    assert_eq!(io.credit().0, before.0 - 1);
    assert_eq!(io.credit().1, before.1);
    assert_eq!(io.allocated_bytes, allocated);
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Flushed)
    ));
    assert_eq!(io.credit(), before);
    assert_eq!(io.stats().barrier_count, 1);
    assert_eq!(io.stats().completed_write_ops, 0);
    assert_eq!(io.stats().completed_read_ops, 0);
    for (id, expire, cancel) in [(101, false, false), (102, true, false), (103, false, true)] {
        if !expire && !cancel {
            io.override_completion_result(id, -libc::EIO);
        }
        io.submit_flush(id, deadline).unwrap();
        if expire {
            io.requests.get_mut(&id).unwrap().deadline = Instant::now();
        }
        if cancel {
            io.cancel(id);
        }
        assert!(matches!(
            completion(&mut io).result,
            Err(LiveIoError::UnknownWrite)
        ));
        assert_eq!(io.credit(), before);
        assert_eq!(io.allocated_bytes, allocated);
    }
}

#[test]
fn failed_and_expired_data_sync_writes_remain_unknown() {
    let (_dir, mut io) = fixture();
    let deadline = Instant::now() + Duration::from_secs(10);
    io.submit_write(1, 0, &[9; 4096], LiveWriteSync::Data, deadline)
        .unwrap();
    // Force expiry after admission but before harvesting a terminal CQE.
    io.requests.get_mut(&1).unwrap().deadline = Instant::now();
    assert!(matches!(
        completion(&mut io).result,
        Err(LiveIoError::UnknownWrite)
    ));
    assert_eq!(io.stats().timeouts, 1);
    assert_eq!(io.stats().data_sync_writes, 1);
    assert_eq!(io.credit(), io.capacity());
    let (dir, mut failed) = fixture();
    // A read-only file descriptor forces a real failing write CQE.
    let namespace = Arc::get_mut(failed.namespace.as_mut().unwrap()).unwrap();
    namespace.file = std::fs::File::open(dir.path().join("wal")).unwrap();
    // A registered table names the descriptor it was built from, so refresh it
    // after the swap; production never swaps a namespace descriptor.
    let fd = std::os::fd::AsRawFd::as_raw_fd(&namespace.file);
    if failed
        .ring
        .register_files_update(0, &[fd])
        .is_ok_and(|updated| updated == 1)
    {
        failed.own_registered = true;
    }
    failed
        .submit_write(2, 0, &[9; 4096], LiveWriteSync::Data, deadline)
        .unwrap();
    assert!(matches!(
        completion(&mut failed).result,
        Err(LiveIoError::UnknownWrite)
    ));
    assert_eq!(failed.stats().errors, 1);
    assert_eq!(failed.credit(), failed.capacity());
    assert_eq!(failed.allocated_bytes, 8191);
}

#[test]
fn terminal_write_result_override_is_one_shot_and_keeps_unknown_outcomes() {
    let (_dir, mut io) = fixture();
    let deadline = Instant::now() + Duration::from_secs(10);
    // `EIO` alone starts a page rewrite; a short count and another errno are
    // terminal.
    for (id, result) in [(1, 2048), (2, -libc::EINVAL)] {
        io.override_next_completion_result(result);
        io.submit_write(id, 0, &[7; 4096], LiveWriteSync::Data, deadline)
            .unwrap();
        assert_eq!(io.outstanding(), 1);
        assert!(matches!(
            completion(&mut io).result,
            Err(LiveIoError::UnknownWrite)
        ));
        assert!(io.next_completion_result.is_none());
        assert_eq!(io.credit(), io.capacity());
        assert_eq!(io.allocated_bytes, 8191);
    }
    io.submit_write(3, 0, &[8; 4096], LiveWriteSync::Data, deadline)
        .unwrap();
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Written)
    ));
    assert_eq!(io.stats().errors, 2);
    assert_eq!(io.stats().failed_write_ops, 1);
    assert_eq!(io.stats().short_write_ops, 1);
    assert_eq!(io.stats().short_write_bytes, 2048);
    assert_eq!(io.stats().completed_write_ops, 1);
    assert_eq!(io.stats().completions, 3);
}

/// Unit test of `MemberBuffer` alone: a member slice is a refcounted view of a
/// lent read block, and the block cannot return to its queue, and so cannot be
/// reused for another read, while any slice lives. The lane-level statement is
/// `a_retained_read_is_never_overwritten_and_its_block_returns_after_the_drop`.
#[test]
fn a_lent_block_returns_only_after_its_last_member_slice_is_dropped() {
    let (sender, returns) = mpsc::sync_channel(4);
    let lane = Arc::new(ReturnLane {
        sender,
        queued_bytes: AtomicUsize::new(0),
        max_bytes: 1 << 20,
    });
    let mut buffer = Buffer::new(4096, 512);
    buffer.slice_mut()[..8].copy_from_slice(b"member-A");
    buffer.slice_mut()[8..16].copy_from_slice(b"member-B");
    let whole = Bytes::from_owner(MemberBuffer {
        buffer: Some(buffer),
        lane,
    });
    let first = whole.slice(0..8);
    let second = whole.slice(8..16);
    drop(whole);
    assert!(returns.try_recv().is_err(), "returned with slices alive");
    drop(second);
    assert!(returns.try_recv().is_err(), "returned with one slice alive");
    assert_eq!(&first[..], b"member-A", "a live slice changed");
    drop(first);
    assert!(returns.try_recv().is_ok(), "the block was never returned");
}

/// The lane half of the frame-ownership contract documented on
/// `ReadRequest::finish_member`, on a real `LiveIo` with a budget of exactly
/// one block: read A and keep it, read B through the same lane while A is
/// held, then drop A and read C.
///
/// * Lending released A's charge (`allocated_bytes` is 0 and `credit` is
///   unchanged), so B is admitted and gets a fresh block rather than A's:
///   different pointers, A's bytes
///   unchanged. A broken lend (block pooled at completion) would hand B A's
///   block and overwrite it, and fail here.
/// * The block is in the pool only after A's last slice drops: while A is held
///   the pool is empty after `reclaim`, afterwards it holds exactly A's block,
///   and C reads into that same block (pointer equality).
/// * The budget bounds only the pool, not caller-held memory: B's block is
///   dropped last and, the one-block budget being full, is freed instead of
///   pooled.
#[test]
fn a_retained_read_is_never_overwritten_and_its_block_returns_after_the_drop() {
    let block = 4096 + 4095;
    let (_dir, mut io) = fixture_limits(8192, 2, block);
    let first = write_pattern(&mut io, 0, 1);
    let second = write_pattern(&mut io, 4096, 2);
    let initial = io.credit();

    let a = read_member(&mut io, 1, 0, 64);
    let a_ptr = a.as_ptr();
    assert_eq!(&a[..], &first[..64]);
    // Lent: the block left the byte budget and is not in the pool.
    io.reclaim();
    assert_eq!((io.pool.len(), io.allocated_bytes), (0, 0));
    assert_eq!(io.credit(), initial, "a retained A holds in-flight credit");

    let b = read_member(&mut io, 2, 4096, 64);
    assert_eq!(&b[..], &second[..64]);
    assert_ne!(a_ptr, b.as_ptr(), "B was read into A's block");
    assert_eq!(&a[..], &first[..64], "reading B changed the retained A");
    assert_ne!(&a[..], &b[..]);
    io.reclaim();
    assert_eq!(io.pool.len(), 0, "a block was pooled while it was retained");

    drop(a);
    io.reclaim();
    assert_eq!(io.pool.len(), 1, "A's block did not return after the drop");
    assert_eq!(io.pool[0].slice().as_ptr(), a_ptr);

    drop(b);
    io.reclaim();
    assert_eq!(io.pool.len(), 1, "a block beyond the budget was pooled");

    let c = read_member(&mut io, 3, 0, 64);
    assert_eq!(c.as_ptr(), a_ptr, "C did not reuse the returned block");
    assert_eq!(&c[..], &first[..64]);
    drop(c);
    assert!(io.shutdown().unwrap().is_empty());
}

/// A plan carries exactly the credit and the blocks that submission uses.
///
/// The lane path plans before it checks ring credit and then submits that same
/// plan, so the ranges are validated, sorted and merged once per request.
#[test]
fn a_planned_read_carries_the_credit_and_submits_its_blocks() {
    let (_dir, mut io) = fixture_limits(16384, 4, 4 * (4096 + 4095));
    let first = write_pattern(&mut io, 0, 1);
    let second = write_pattern(&mut io, 4096, 2);
    // The two blocks touch, so they merge into one SQE with two members.
    let ranges = [(20, 8), (4100, 8)];
    let plan = io.plan_read_request(&ranges).unwrap();
    assert_eq!(plan.slots(), 1, "touching blocks share one SQE");
    assert_eq!(
        plan.bytes(),
        2 * 4096 + 4095,
        "the merged block charges its span plus alignment slack"
    );
    let (slots, bytes) = (plan.slots(), plan.bytes());
    io.submit_planned_reads_traced(1, plan, Instant::now() + Duration::from_secs(10), None)
        .unwrap();
    assert_eq!(
        io.outstanding(),
        slots,
        "the plan submits exactly its blocks"
    );
    assert_eq!(io.used_bytes, bytes, "the plan charges exactly its blocks");
    let LiveIoResult::Reads(records) = completion(&mut io).result.unwrap() else {
        panic!("expected reads")
    };
    assert_eq!(records.len(), 2, "one member per range, in request order");
    assert_eq!(&records[0][..], &first[20..28]);
    assert_eq!(&records[1][..], &second[4..12]);
}

/// Deferred lane-worker read submissions queue their SQEs and share one ring
/// enter, so a batch of scalar requests costs one kernel submission.
#[test]
fn deferred_planned_reads_share_one_ring_enter() {
    let (_dir, mut io) = fixture_limits(16384, 4, 4 * (4096 + 4095));
    let _first = write_pattern(&mut io, 0, 1);
    let _second = write_pattern(&mut io, 4096, 2);
    let deadline = Instant::now() + Duration::from_secs(10);
    let first_plan = io.plan_read_request(&[(20, 8)]).unwrap();
    let second_plan = io.plan_read_request(&[(4100, 8)]).unwrap();
    let before = io.stats();
    io.submit_planned_reads_traced_or_deferred(1, first_plan, deadline, None, true)
        .unwrap();
    io.submit_planned_reads_traced_or_deferred(2, second_plan, deadline, None, true)
        .unwrap();
    assert_eq!(
        io.stats().enters,
        before.enters,
        "deferred submissions made no kernel enter"
    );
    let mut completed = io.progress().unwrap().len();
    let after = io.stats();
    assert_eq!(
        after.enters,
        before.enters + 1,
        "the two deferred reads shared one ring enter"
    );
    assert_eq!(
        after.submissions,
        before.submissions + 2,
        "both planned reads were posted by the shared enter"
    );
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    while completed < 2 {
        assert!(
            Instant::now() < wait_deadline,
            "deferred reads did not retire"
        );
        completed += io.progress().unwrap().len();
        if completed < 2 {
            let _ = io.wait(Duration::from_millis(10)).unwrap();
        }
    }
}

/// S3: each write CQE keeps its own errno.
///
/// A pass can reap several write CQEs, and the queue-level `last_write_errno`
/// then names the latest write only. Here a failed frame and a successful
/// frame are held, a later successful write clears the queue-level record,
/// and both held completions are delivered together: the failed frame must
/// still carry its own errno.
#[test]
fn a_failed_frame_keeps_its_own_errno_after_a_later_success() {
    fn wait_until(io: &mut LiveIo, mut ready: impl FnMut(&LiveIo) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready(io) {
            assert!(
                Instant::now() < deadline,
                "the local-file queue did not reach the expected state"
            );
            io.wait(Duration::from_millis(10)).unwrap();
            let _ = io.progress().unwrap();
        }
    }

    let (_dir, mut io) = fixture_limits(16384, 4, 4 * (4096 + 4095));
    let deadline = Instant::now() + Duration::from_secs(10);
    io.hold_completions(&[1, 2]);
    // A device verdict other than `EIO`: `EIO` alone starts a page rewrite.
    io.override_completion_result(1, -libc::EINVAL);
    io.submit_write(1, 0, &[7; 4096], LiveWriteSync::None, deadline)
        .unwrap();
    io.submit_write(2, 4096, &[9; 4096], LiveWriteSync::None, deadline)
        .unwrap();
    wait_until(&mut io, |io| io.held_completions.len() == 2);
    // A later successful CQE clears the queue-level errno. The two held
    // completions still name their own outcomes.
    io.submit_write(3, 8192, &[5; 4096], LiveWriteSync::None, deadline)
        .unwrap();
    wait_until(&mut io, |io| {
        io.stats().completed_write_ops == 2 && io.held_completions.len() == 2
    });
    assert_eq!(
        io.last_write_errno(),
        None,
        "the later success must clear the queue-level errno before the held batch is delivered"
    );
    io.release_held();
    let completions = io.progress().unwrap();
    assert_eq!(
        completions.len(),
        2,
        "both held write CQEs must be delivered in one pass"
    );
    let failed = completions
        .iter()
        .find(|completion| completion.id == 1)
        .expect("the failed frame is delivered");
    assert!(
        matches!(failed.result, Err(LiveIoError::UnknownWrite)),
        "a failed write CQE is an unknown write: {:?}",
        failed.result
    );
    assert_eq!(
        failed.errno,
        Some(libc::EINVAL),
        "the failed frame lost its own errno to the later success"
    );
    let succeeded = completions
        .iter()
        .find(|completion| completion.id == 2)
        .expect("the successful frame is delivered");
    assert!(
        matches!(succeeded.result, Ok(LiveIoResult::Written)),
        "the second frame succeeded: {:?}",
        succeeded.result
    );
    assert_eq!(succeeded.errno, None, "a successful frame names no errno");
}

/// nvmet buffered namespaces can fail a partially cached read with `EIO`
/// (see `RETRY_PAGE`): the operation re-reads its range one page per
/// command and returns the stored bytes.
#[test]
fn read_eio_is_resubmitted_and_returns_the_data() {
    let (_dir, mut io) = fixture();
    let expected = write_pattern(&mut io, 0, 23);
    let deadline = Instant::now() + Duration::from_secs(10);
    io.override_completion_result(7, -libc::EIO);
    assert_eq!(
        io.submit_reads(7, &[(0, 4096)], deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let done = completion(&mut io);
    let Ok(LiveIoResult::Reads(records)) = done.result else {
        panic!("a retried read must succeed: {:?}", done.result);
    };
    assert_eq!(records[0].as_ref(), &expected[..], "retried read bytes");
    let stats = io.stats();
    assert_eq!(
        (
            stats.read_eio_retries,
            stats.read_eio_exhausted,
            stats.errors
        ),
        (1, 0, 0),
        "one retry, nothing exhausted, no terminal error"
    );
    assert_eq!(io.credit(), io.capacity(), "credit returns after the retry");
}

/// A read that keeps failing gives up after the bound with the existing error.
#[test]
fn persistent_read_eio_fails_after_the_bound() {
    let (_dir, mut io) = fixture();
    write_pattern(&mut io, 0, 29);
    let deadline = Instant::now() + Duration::from_secs(10);
    let allocated = io.allocated_bytes;
    io.override_read_eio_exhausted(8);
    io.submit_reads(8, &[(0, 4096)], deadline).unwrap();
    let done = completion(&mut io);
    let Err(LiveIoError::Io(error)) = done.result else {
        panic!("an exhausted read must fail with EIO: {:?}", done.result);
    };
    assert_eq!(error.raw_os_error(), Some(libc::EIO), "error class");
    let stats = io.stats();
    assert_eq!(
        (stats.read_eio_retries, stats.read_eio_exhausted),
        (1, 1),
        "one re-read started, and its failed page ended it"
    );
    assert_eq!(io.credit(), io.capacity(), "credit returns after failure");
    assert_eq!(
        io.allocated_bytes, allocated,
        "the read block returned to the pool"
    );
}

/// nvmet buffered namespaces can fail a partly dirty write with `EIO` (see
/// `RETRY_PAGE`): the operation rewrites its range one page per command, from
/// the same buffer at the same offsets, and the CQE reports success.
#[test]
fn write_eio_is_rewritten_in_place() {
    let (dir, mut io) = fixture();
    let data: Vec<u8> = (0..4096).map(|n| (n % 251) as u8 ^ 0x5a).collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    io.override_completion_result(9, -libc::EIO);
    io.submit_write(9, 0, &data, LiveWriteSync::None, deadline)
        .unwrap();
    let done = completion(&mut io);
    assert!(
        matches!(done.result, Ok(LiveIoResult::Written)),
        "a rewritten write must succeed: {:?}",
        done.result
    );
    assert_eq!(done.errno, None, "a healed write names no errno");
    assert_eq!(
        io.retried_writes(),
        &[(0, data.clone())],
        "one page command rewrote the frame at its own offset"
    );
    let stats = io.stats();
    assert_eq!(
        (
            stats.write_eio_retries,
            stats.write_eio_exhausted,
            stats.failed_write_ops,
            stats.errors,
            stats.completed_write_ops,
            stats.read_eio_retries,
        ),
        (1, 0, 0, 0, 1, 0),
        "one rewrite, nothing exhausted, one completed operation"
    );
    assert!(
        io.progress().unwrap().is_empty(),
        "the request completed once"
    );
    let stored = std::fs::read(dir.path().join("wal")).unwrap();
    assert_eq!(
        &stored[..4096],
        &data[..],
        "the device holds the requested bytes"
    );
    assert_eq!(io.credit(), io.capacity(), "credit returns after the retry");
}

/// A rewrite spanning several pages issues one command per page, in order,
/// from the same buffer, and completes once.
#[test]
fn a_multi_page_write_eio_is_rewritten_page_by_page() {
    let (dir, mut io) = fixture();
    let mut data: Vec<u8> = (0..4096).map(|n| (n % 251) as u8 ^ 0x11).collect();
    data.extend((0..4096).map(|n| (n % 253) as u8 ^ 0x22));
    let deadline = Instant::now() + Duration::from_secs(10);
    io.override_completion_result(10, -libc::EIO);
    io.submit_write(10, 0, &data, LiveWriteSync::None, deadline)
        .unwrap();
    let done = completion(&mut io);
    assert!(
        matches!(done.result, Ok(LiveIoResult::Written)),
        "a paged rewrite must succeed: {:?}",
        done.result
    );
    assert_eq!(
        io.retried_writes(),
        &[(0, data[..4096].to_vec()), (4096, data[4096..].to_vec())],
        "both pages in order at their own offsets"
    );
    let stats = io.stats();
    assert_eq!(
        (
            stats.write_eio_retries,
            stats.write_eio_exhausted,
            stats.errors,
            stats.completed_write_ops,
            stats.completed_write_bytes,
        ),
        (1, 0, 0, 1, 8192),
        "one rewrite, nothing exhausted, the range counted once"
    );
    let stored = std::fs::read(dir.path().join("wal")).unwrap();
    assert_eq!(&stored[..8192], &data[..], "both pages on the device");
}

/// A page command that fails ends the rewrite with the existing unknown-write
/// verdict, whatever its errno, and the frame is not retried again.
#[test]
fn a_failed_page_rewrite_ends_the_write_retry() {
    let (_dir, mut io) = fixture();
    let deadline = Instant::now() + Duration::from_secs(10);
    io.override_write_eio_exhausted(11);
    io.submit_write(11, 0, &[3; 4096], LiveWriteSync::None, deadline)
        .unwrap();
    let done = completion(&mut io);
    assert!(
        matches!(done.result, Err(LiveIoError::UnknownWrite)),
        "a failed page command is an unknown write: {:?}",
        done.result
    );
    let stats = io.stats();
    assert_eq!(
        (
            stats.write_eio_retries,
            stats.write_eio_exhausted,
            stats.failed_write_ops,
            stats.completed_write_ops,
        ),
        (1, 1, 1, 0),
        "one rewrite started, its failed page ended it, no completion"
    );
    assert_eq!(io.credit(), io.capacity(), "credit returns after failure");
}

/// Only `EIO` starts a rewrite. Another errno keeps the existing verdict.
#[test]
fn another_write_errno_is_not_retried() {
    let (_dir, mut io) = fixture();
    let deadline = Instant::now() + Duration::from_secs(10);
    io.override_completion_result(12, -libc::ENOSPC);
    io.submit_write(12, 0, &[4; 4096], LiveWriteSync::None, deadline)
        .unwrap();
    let done = completion(&mut io);
    assert!(
        matches!(done.result, Err(LiveIoError::UnknownWrite)),
        "a rejected write is an unknown write: {:?}",
        done.result
    );
    assert_eq!(done.errno, Some(libc::ENOSPC), "the errno is preserved");
    assert_eq!(
        (io.stats().write_eio_retries, io.stats().failed_write_ops),
        (0, 1),
        "the write failed once and was not retried"
    );
}

/// A rewrite never outlives the request: an `EIO` past the deadline is
/// terminal.
#[test]
fn a_write_eio_after_its_deadline_is_not_retried() {
    let (_dir, mut io) = fixture();
    io.expire_after_submit();
    io.override_completion_result(13, -libc::EIO);
    io.submit_write(
        13,
        0,
        &[5; 4096],
        LiveWriteSync::None,
        Instant::now() + Duration::from_secs(10),
    )
    .unwrap();
    let done = completion(&mut io);
    assert!(
        matches!(done.result, Err(LiveIoError::UnknownWrite)),
        "a late failed write is an unknown write: {:?}",
        done.result
    );
    let stats = io.stats();
    assert_eq!(
        (
            stats.write_eio_retries,
            stats.write_eio_exhausted,
            stats.timeouts,
        ),
        (0, 0, 1),
        "no rewrite past the deadline, and the deadline is counted"
    );
}

/// A cancelled write is never rewritten: the outcome is already unknown.
#[test]
fn a_cancelled_write_eio_is_not_retried() {
    let (_dir, mut io) = fixture();
    io.submit_write(
        14,
        0,
        &[6; 4096],
        LiveWriteSync::None,
        Instant::now() + Duration::from_secs(10),
    )
    .unwrap();
    io.cancel(14);
    io.override_completion_result(14, -libc::EIO);
    let done = completion(&mut io);
    assert!(
        matches!(done.result, Err(LiveIoError::UnknownWrite)),
        "a cancelled write is an unknown write: {:?}",
        done.result
    );
    let stats = io.stats();
    assert_eq!(
        (
            stats.write_eio_retries,
            stats.write_eio_exhausted,
            stats.cancellations,
        ),
        (0, 0, 1),
        "no rewrite after a cancel, and the cancel is counted"
    );
}

/// An abandoned queue issues no new write command: a write CQE after
/// `begin_shutdown` is terminal, because the reaper drains the queue while a
/// resume may already rewrite the same bytes on a new queue.
#[test]
fn a_write_eio_after_shutdown_is_not_retried() {
    let (_dir, mut io) = fixture();
    let deadline = Instant::now() + Duration::from_secs(10);
    io.override_completion_result(16, -libc::EIO);
    io.submit_write(16, 0, &[7; 4096], LiveWriteSync::None, deadline)
        .unwrap();
    io.begin_shutdown();
    let done = completion(&mut io);
    assert!(
        matches!(done.result, Err(LiveIoError::UnknownWrite)),
        "an abandoned write is an unknown write: {:?}",
        done.result
    );
    assert!(
        io.retried_writes().is_empty(),
        "an abandoned queue started a write command"
    );
    let stats = io.stats();
    assert_eq!(
        (stats.write_eio_retries, stats.write_eio_exhausted),
        (0, 0),
        "no rewrite starts after shutdown"
    );
    assert_eq!(stats.failed_write_ops, 1, "the failed CQE is terminal");
}

/// A flush has no retry: its outcome is the existing unknown-write class.
#[test]
fn a_flush_eio_is_not_retried() {
    let (_dir, mut io) = fixture();
    io.override_completion_result(15, -libc::EIO);
    io.submit_flush(15, Instant::now() + Duration::from_secs(10))
        .unwrap();
    let done = completion(&mut io);
    assert!(
        matches!(done.result, Err(LiveIoError::UnknownWrite)),
        "a failed flush is an unknown write: {:?}",
        done.result
    );
    assert_eq!(
        (io.stats().write_eio_retries, io.stats().write_eio_exhausted),
        (0, 0),
        "a flush is never rewritten"
    );
}

/// A re-read spanning several pages issues one command per page, in order,
/// into the same buffer, and returns the whole range.
#[test]
fn a_multi_page_read_eio_is_re_read_page_by_page() {
    let (_dir, mut io) = fixture();
    let mut expected = write_pattern(&mut io, 0, 37);
    expected.extend(write_pattern(&mut io, 4096, 41));
    let deadline = Instant::now() + Duration::from_secs(10);
    io.override_completion_result(12, -libc::EIO);
    io.submit_reads(12, &[(0, 8192)], deadline).unwrap();
    let done = completion(&mut io);
    let Ok(LiveIoResult::Reads(records)) = done.result else {
        panic!("a paged re-read must succeed: {:?}", done.result);
    };
    assert_eq!(records[0].as_ref(), &expected[..], "both pages in order");
    let stats = io.stats();
    assert_eq!(
        (
            stats.read_eio_retries,
            stats.read_eio_exhausted,
            stats.errors
        ),
        (1, 0, 0),
        "one re-read, no failed page, no terminal error"
    );
}

/// A private read ring submits members from two plain-descriptor namespaces
/// in one enter and returns them in member order.
#[test]
fn direct_read_ring_reads_two_namespaces_in_one_submit_and_wait() {
    let dir = tempdir::TempDir::new("direct-read-ring").unwrap();
    let first_path = dir.path().join("first");
    let second_path = dir.path().join("second");
    std::fs::write(&first_path, vec![0x31u8; 8192]).unwrap();
    std::fs::write(&second_path, vec![0x72u8; 8192]).unwrap();
    let first =
        LiveNamespace::open_local_file(&first_path, 8192, 4096, LiveNamespaceAccess::ReadShared)
            .unwrap();
    let second =
        LiveNamespace::open_local_file(&second_path, 8192, 4096, LiveNamespaceAccess::ReadShared)
            .unwrap();
    let mut ring = LiveIo::new_read_ring(4096, 8, 128 * 1024, false).unwrap();
    let plan = ring
        .plan_read_request_direct(&[
            (first.file.as_raw_fd(), 8192, 17, 13),
            (second.file.as_raw_fd(), 8192, 4096 + 5, 20),
        ])
        .unwrap();
    assert_eq!(plan.slots(), 2, "two namespaces need two SQEs");
    let deadline = Instant::now() + Duration::from_secs(5);
    assert_eq!(
        ring.submit_planned_direct(7, plan, deadline, None).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert!(
        ring.submit_and_wait_reads(2, Duration::from_secs(5))
            .unwrap(),
        "both members complete in one wait"
    );
    let completions = ring.progress().unwrap();
    assert_eq!(completions.len(), 1, "one request completion");
    let done = &completions[0];
    assert_eq!(done.id, 7);
    let Ok(LiveIoResult::Reads(records)) = &done.result else {
        panic!("expected reads: {:?}", done.result);
    };
    assert_eq!(records.len(), 2);
    assert_eq!(&records[0][..], &vec![0x31u8; 13][..]);
    assert_eq!(&records[1][..], &vec![0x72u8; 20][..]);
    assert_eq!(
        ring.stats().submit_calls,
        1,
        "one submit-and-wait enter submitted both SQEs"
    );
    ring.shutdown().unwrap();
}

/// A direct request spanning two files reports the descriptor whose CQE
/// failed, so a multi-owner page does not quarantine a healthy file.
#[test]
fn direct_read_completion_names_the_failed_descriptor() {
    let dir = tempdir::TempDir::new("direct-failed-fd").unwrap();
    let good_path = dir.path().join("good");
    let bad_path = dir.path().join("bad");
    std::fs::write(&good_path, vec![0x33u8; 4096]).unwrap();
    std::fs::write(&bad_path, vec![0x44u8; 4096]).unwrap();
    let good =
        LiveNamespace::open_local_file(&good_path, 4096, 4096, LiveNamespaceAccess::ReadShared)
            .unwrap();
    // Keep the descriptor open in write-only mode: the read fails with
    // EBADF without releasing the fd number for another thread to reuse.
    let bad_file = std::fs::OpenOptions::new()
        .write(true)
        .open(&bad_path)
        .unwrap();
    let bad_fd = bad_file.as_raw_fd();
    let mut ring = LiveIo::new_read_ring(4096, 4, 128 * 1024, false).unwrap();
    let plan = ring
        .plan_read_request_direct(&[
            (good.file.as_raw_fd(), 4096, 0, 512),
            (bad_fd, 4096, 0, 512),
        ])
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    ring.submit_planned_direct(9, plan, deadline, None).unwrap();
    let _ = ring.submit_and_wait_reads(2, Duration::from_secs(5));
    let completions = ring.progress().unwrap();
    let completion = completions.first().expect("the request completes");
    assert!(
        completion.result.is_err(),
        "the closed descriptor reports an error"
    );
    assert_eq!(
        completion.failed_fd,
        Some(bad_fd),
        "the completion names the failing file, not the healthy one"
    );
    drop(completions);
    drop(bad_file);
    ring.shutdown().unwrap();
}

/// Small idle blocks stay in the read ring cache, while a block larger than
/// the retention cap is dropped after its slices release it.
#[test]
fn direct_read_ring_bounds_its_retained_buffer_cache() {
    let dir = tempdir::TempDir::new("direct-retain").unwrap();
    let path = dir.path().join("namespace");
    let bytes = 256 * 1024;
    std::fs::write(&path, vec![0x5au8; bytes]).unwrap();
    let namespace =
        LiveNamespace::open_local_file(&path, bytes as u64, 4096, LiveNamespaceAccess::ReadShared)
            .unwrap();
    let mut ring = LiveIo::new_read_ring(4096, 4, 256 * 1024, false).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let small = ring
        .plan_read_request_direct(&[(namespace.file.as_raw_fd(), bytes as u64, 64, 512)])
        .unwrap();
    ring.submit_planned_direct(1, small, deadline, None)
        .unwrap();
    assert!(
        ring.submit_and_wait_reads(1, Duration::from_secs(5))
            .unwrap()
    );
    let completions = ring.progress().unwrap();
    let Ok(LiveIoResult::Reads(records)) = &completions[0].result else {
        panic!("expected reads");
    };
    assert_eq!(&records[0][..], &vec![0x5au8; 512][..]);
    drop(completions);
    // The lent block returns through the channel on the next reclaim.
    ring.reclaim();
    assert!(ring.retained_bytes() <= READ_RING_RETAIN_BYTES);
    assert_eq!(ring.pool.len(), 1, "the small block is cached");

    let large_len = 128 * 1024;
    let large = ring
        .plan_read_request_direct(&[(namespace.file.as_raw_fd(), bytes as u64, 0, large_len)])
        .unwrap();
    ring.submit_planned_direct(2, large, deadline, None)
        .unwrap();
    assert!(
        ring.submit_and_wait_reads(1, Duration::from_secs(5))
            .unwrap()
    );
    let completions = ring.progress().unwrap();
    let Ok(LiveIoResult::Reads(records)) = &completions[0].result else {
        panic!("expected reads");
    };
    assert_eq!(records[0].len(), large_len);
    drop(completions);
    assert!(
        ring.pending_return_bytes() <= READ_RING_RETAIN_BYTES,
        "a dropped large result bounds the return channel to the retain cap: {}",
        ring.pending_return_bytes()
    );
    ring.reclaim();
    assert!(
        ring.retained_bytes() <= READ_RING_RETAIN_BYTES,
        "the large block is not retained"
    );
    assert!(
        ring.allocated_bytes <= READ_RING_RETAIN_BYTES + 4095 + 1,
        "allocated bytes stay near the retained cap: {}",
        ring.allocated_bytes
    );
    ring.shutdown().unwrap();
}

#[test]
fn direct_read_ring_retries_an_eagain_submit() {
    let dir = tempdir::TempDir::new("direct-eagain").unwrap();
    let path = dir.path().join("namespace");
    let expected = vec![0x5au8; 8192];
    std::fs::write(&path, &expected).unwrap();
    let namespace =
        LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadShared)
            .unwrap();
    let mut ring = LiveIo::new_read_ring(4096, 4, 128 * 1024, false).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = ring
        .plan_read_request_direct(&[(namespace.file.as_raw_fd(), 8192, 0, 512)])
        .unwrap();
    ring.submit_planned_direct(1, plan, deadline, None)
        .unwrap();
    ring.override_enter_result(libc::EAGAIN);
    assert!(
        !ring
            .submit_and_wait_reads(1, Duration::from_millis(10))
            .unwrap(),
        "an EAGAIN enter is a transient wait, not fatal"
    );
    assert_eq!(
        ring.stats().errors,
        0,
        "EAGAIN does not mark the ring failed"
    );
    assert!(
        ring.submit_and_wait_reads(1, Duration::from_secs(5))
            .unwrap()
    );
    let mut completion = None;
    let wait_until = Instant::now() + Duration::from_secs(10);
    while completion.is_none() {
        if let Some(done) = ring.progress().unwrap().pop() {
            completion = Some(done);
            break;
        }
        assert!(Instant::now() < wait_until, "EAGAIN retry did not submit");
        let _ = ring
            .submit_and_wait_reads(1, Duration::from_millis(10))
            .unwrap();
    }
    let done = completion.expect("completion");
    let Ok(LiveIoResult::Reads(records)) = done.result else {
        panic!("EAGAIN retry must complete the read");
    };
    assert_eq!(records[0].as_ref(), &expected[..512]);
    ring.shutdown().unwrap();
}

/// A direct read uses the existing EIO page retry and returns the whole range.
#[test]
fn direct_read_ring_retries_a_merged_range_after_eio() {
    let dir = tempdir::TempDir::new("direct-eio").unwrap();
    let path = dir.path().join("namespace");
    let mut expected = vec![0x11u8; 8192];
    expected.extend(vec![0x22u8; 8192]);
    std::fs::write(&path, &expected).unwrap();
    let namespace =
        LiveNamespace::open_local_file(&path, 16384, 4096, LiveNamespaceAccess::ReadShared)
            .unwrap();
    let mut ring = LiveIo::new_read_ring(4096, 4, 128 * 1024, false).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = ring
        .plan_read_request_direct(&[(namespace.file.as_raw_fd(), 16384, 0, 16384)])
        .unwrap();
    ring.override_completion_result(3, -libc::EIO);
    ring.submit_planned_direct(3, plan, deadline, None).unwrap();
    assert!(
        ring.submit_and_wait_reads(1, Duration::from_secs(5))
            .unwrap()
    );
    let mut done = None;
    let wait_until = Instant::now() + Duration::from_secs(10);
    while done.is_none() {
        let mut completions = ring.progress().unwrap();
        if !completions.is_empty() {
            done = completions.pop();
            break;
        }
        assert!(Instant::now() < wait_until, "EIO retry did not retire");
        let _ = ring
            .submit_and_wait_reads(1, Duration::from_millis(10))
            .unwrap();
    }
    let done = done.unwrap();
    let Ok(LiveIoResult::Reads(records)) = done.result else {
        panic!("page retry must succeed");
    };
    assert_eq!(records[0].as_ref(), &expected[..]);
    assert_eq!(ring.stats().read_eio_retries, 1);
    ring.shutdown().unwrap();
}

/// The one-page commands of a re-read never cross a page boundary.
#[test]
fn re_read_pages_stop_at_page_boundaries() {
    let retry = Retry {
        target: FileTarget {
            file: 0,
            fixed_file: false,
        },
        offset: 4096 + 512,
        len: 9000,
        data_sync: false,
        paged: Some(0),
    };
    assert_eq!(retry.next_page(0), (0, 3584), "first page ends at 8192");
    assert_eq!(retry.next_page(3584), (3584, 4096), "a whole middle page");
    assert_eq!(retry.next_page(7680), (7680, 1320), "the tail of the range");
}
