use super::*;

#[test]
fn a_replaced_namespace_takes_the_next_writes() {
    let wake = crate::distributed::sys::eventfd().expect("a wake eventfd");
    let (dir, mut io) = fixture();
    let second = dir.path().join("next");
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&second)
        .unwrap()
        .set_len(8192)
        .unwrap();
    let next = Arc::new(
        LiveNamespace::open_local_file(&second, 8192, 4096, LiveNamespaceAccess::ReadWrite)
            .unwrap(),
    );
    let first_data = write_pattern(&mut io, 0, 3);

    // Not harvested yet, so the write is still in flight.
    io.submit_write(7, 4096, &[1; 4096], Instant::now() + PROGRESS_CAP)
        .unwrap();
    assert!(
        io.replace_namespace(Arc::clone(&next)).is_err(),
        "a queue with a write in flight keeps its namespace"
    );
    completion(&mut io);

    // Registering queues a wake poll that no enter has taken yet.
    io.register_worker_wake(wake.as_raw_fd()).unwrap();
    io.replace_namespace(next).unwrap();
    let next_data = write_pattern(&mut io, 0, 5);
    assert_eq!(
        std::fs::read(dir.path().join("wal")).unwrap()[..4096],
        first_data
    );
    assert_eq!(std::fs::read(second).unwrap()[..4096], next_data);
}

#[test]
fn owned_write_buffer_recycles_on_drop_success_and_failed_cqe() {
    let (_dir, mut io) = fixture_limits(8192, 2, 8191);
    io.configure_write_pool(2, 4096).unwrap();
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
                .submit_write_buffer(&mut io, id, 0, deadline)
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
    assert!(
        matches!(io.write_buffer(4096), Err(LiveIoError::Invalid(_))),
        "a queue without a configured pool has no write buffers"
    );
    io.configure_write_pool(1, 4096).unwrap();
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
        buffer.submit_write_buffer(&mut io, 1, 1, deadline),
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
        buffer.submit_write_buffer(&mut io, 1, 0, deadline).unwrap(),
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
            buffer.submit_write_buffer(&mut io, 1, 0, deadline).unwrap(),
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
        buffer.submit_write_buffer(&mut io, 1, 1, deadline),
        Err(LiveIoError::Invalid(_))
    ));
    assert_eq!(io.write_pool.free_buffers(), 1);
    assert_eq!(io.write_pool.created_buffers(), 1);
    // A duplicate request id is refused after admission: the second buffer
    // returns, the first stays in flight.
    let first = io.write_buffer(4096).unwrap();
    assert_eq!(
        first.submit_write_buffer(&mut io, 2, 0, deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let second = io.write_buffer(4096).unwrap();
    assert!(matches!(
        second.submit_write_buffer(&mut io, 2, 4096, deadline),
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
            buffer.submit_write_buffer(&mut *other, 1, 0, deadline),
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
        buffer.submit_write_buffer(&mut a, 2, 0, deadline).unwrap(),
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
                .submit_write_buffer(&mut io, id, (id - 1) * 4096, deadline)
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
