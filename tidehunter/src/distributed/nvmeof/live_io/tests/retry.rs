use super::*;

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
    io.submit_write(9, 0, &data, deadline).unwrap();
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
    assert!(io.progress().is_empty(), "the request completed once");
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
    io.submit_write(10, 0, &data, deadline).unwrap();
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
    io.submit_write(11, 0, &[3; 4096], deadline).unwrap();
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
    io.submit_write(12, 0, &[4; 4096], deadline).unwrap();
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
    io.submit_write(13, 0, &[5; 4096], Instant::now() + Duration::from_secs(10))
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
    io.submit_write(14, 0, &[6; 4096], Instant::now() + Duration::from_secs(10))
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
    io.submit_write(16, 0, &[7; 4096], deadline).unwrap();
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
        paged: Some(0),
        piece: 0,
    };
    assert_eq!(retry.next_page(0), (0, 3584), "first page ends at 8192");
    assert_eq!(retry.next_page(3584), (3584, 4096), "a whole middle page");
    assert_eq!(retry.next_page(7680), (7680, 1320), "the tail of the range");
}

/// A fixture whose 4 MiB file holds a byte pattern, and the pattern.
fn large_fixture() -> (tempdir::TempDir, LiveIo, Vec<u8>) {
    let (dir, io) = fixture_limits(4 << 20, 4, 8 << 20);
    let data: Vec<u8> = (0..4_u32 << 20).map(|n| (n % 251) as u8).collect();
    std::fs::write(dir.path().join("wal"), &data).unwrap();
    (dir, io, data)
}

/// A large read of a partly cached range is read again in large pieces, halved
/// only around the uncached pages, not page by page.
#[test]
fn a_partly_cached_large_read_is_read_again_in_pieces() {
    let (_dir, mut io, data) = large_fixture();
    // An unaligned start and length; cold pages at both ends and inside.
    let (start, len) = (12 << 10, 3 << 20);
    io.hooks.cold_pages = vec![12 << 10, (1 << 20) + 4096, (3 << 20) + 8192];
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_reads(21, &[(start as u64, len)], deadline)
            .unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let done = completion(&mut io);
    let Ok(LiveIoResult::Reads(records)) = done.result else {
        panic!("the read must succeed: {:?}", done.result);
    };
    assert_eq!(records[0].as_ref(), &data[start..start + len]);
    assert!(
        io.hooks.commands_seen < 60,
        "{} commands for 768 pages",
        io.hooks.commands_seen
    );
    let stats = io.stats();
    assert_eq!(
        (stats.read_eio_retries, stats.read_eio_exhausted),
        (1, 0),
        "one re-read, nothing exhausted"
    );
    assert_eq!(io.credit(), io.capacity());
}

/// A two-page read is read again page by page at once: the failed command is
/// not repeated.
#[test]
fn a_two_page_read_goes_straight_to_pages() {
    let (_dir, mut io, data) = large_fixture();
    io.hooks.cold_pages = vec![4096];
    let deadline = Instant::now() + Duration::from_secs(10);
    io.submit_reads(23, &[(0, 8192)], deadline).unwrap();
    let done = completion(&mut io);
    let Ok(LiveIoResult::Reads(records)) = done.result else {
        panic!("the read must succeed: {:?}", done.result);
    };
    assert_eq!(records[0].as_ref(), &data[..8192]);
    assert_eq!(io.hooks.commands_seen, 3, "the read and its two pages");
}

/// A page that fails alone ends the read: the halving stops at one page.
#[test]
fn a_page_that_keeps_failing_ends_a_large_read() {
    let (_dir, mut io, _data) = large_fixture();
    io.hooks.dead_page = Some((2 << 20) + 4096);
    let deadline = Instant::now() + Duration::from_secs(10);
    io.submit_reads(22, &[(0, 3 << 20)], deadline).unwrap();
    let done = completion(&mut io);
    let Err(LiveIoError::Io(error)) = done.result else {
        panic!("a dead page must fail the read: {:?}", done.result);
    };
    assert_eq!(error.raw_os_error(), Some(libc::EIO));
    let stats = io.stats();
    assert_eq!((stats.read_eio_retries, stats.read_eio_exhausted), (1, 1));
    assert!(io.hooks.commands_seen < 60, "{}", io.hooks.commands_seen);
    assert_eq!(io.credit(), io.capacity());
}
