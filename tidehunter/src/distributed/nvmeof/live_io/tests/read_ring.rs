use super::*;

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
    let mut ring = LiveIo::new_read_ring(4096, 8, 128 * 1024).unwrap();
    let plan = ring
        .plan_read_request_direct(&[
            (first.file.as_raw_fd(), 8192, 17, 13),
            (second.file.as_raw_fd(), 8192, 4096 + 5, 20),
        ])
        .unwrap();
    assert_eq!(plan.slots(), 2, "two namespaces need two SQEs");
    let deadline = Instant::now() + PROGRESS_CAP;
    assert_eq!(
        ring.submit_planned_direct(7, plan, deadline, Instant::now())
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert!(
        ring.submit_and_wait_reads(2, PROGRESS_CAP).unwrap(),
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
    let mut ring = LiveIo::new_read_ring(4096, 4, 128 * 1024).unwrap();
    let plan = ring
        .plan_read_request_direct(&[
            (good.file.as_raw_fd(), 4096, 0, 512),
            (bad_fd, 4096, 0, 512),
        ])
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    ring.submit_planned_direct(9, plan, deadline, Instant::now())
        .unwrap();
    let _ = ring.submit_and_wait_reads(2, PROGRESS_CAP);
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
    let mut ring = LiveIo::new_read_ring(4096, 4, 256 * 1024).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let small = ring
        .plan_read_request_direct(&[(namespace.file.as_raw_fd(), bytes as u64, 64, 512)])
        .unwrap();
    ring.submit_planned_direct(1, small, deadline, Instant::now())
        .unwrap();
    assert!(ring.submit_and_wait_reads(1, PROGRESS_CAP).unwrap());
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
    ring.submit_planned_direct(2, large, deadline, Instant::now())
        .unwrap();
    assert!(ring.submit_and_wait_reads(1, PROGRESS_CAP).unwrap());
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
        LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadShared).unwrap();
    let mut ring = LiveIo::new_read_ring(4096, 4, 128 * 1024).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = ring
        .plan_read_request_direct(&[(namespace.file.as_raw_fd(), 8192, 0, 512)])
        .unwrap();
    ring.submit_planned_direct(1, plan, deadline, Instant::now())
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
    assert!(ring.submit_and_wait_reads(1, PROGRESS_CAP).unwrap());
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
    let mut ring = LiveIo::new_read_ring(4096, 4, 128 * 1024).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = ring
        .plan_read_request_direct(&[(namespace.file.as_raw_fd(), 16384, 0, 16384)])
        .unwrap();
    ring.override_completion_result(3, -libc::EIO);
    ring.submit_planned_direct(3, plan, deadline, Instant::now())
        .unwrap();
    assert!(ring.submit_and_wait_reads(1, PROGRESS_CAP).unwrap());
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
