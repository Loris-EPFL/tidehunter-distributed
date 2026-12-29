use super::*;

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
fn failed_and_expired_writes_remain_unknown() {
    let (_dir, mut io) = fixture();
    let deadline = Instant::now() + Duration::from_secs(10);
    io.submit_write(1, 0, &[9; 4096], deadline).unwrap();
    // Force expiry after admission but before harvesting a terminal CQE.
    io.requests.get_mut(&1).unwrap().deadline = Instant::now();
    assert!(matches!(
        completion(&mut io).result,
        Err(LiveIoError::UnknownWrite)
    ));
    assert_eq!(io.stats().timeouts, 1);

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
    failed.submit_write(2, 0, &[9; 4096], deadline).unwrap();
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
        io.submit_write(id, 0, &[7; 4096], deadline).unwrap();
        assert_eq!(io.outstanding(), 1);
        assert!(matches!(
            completion(&mut io).result,
            Err(LiveIoError::UnknownWrite)
        ));
        assert!(io.hooks.next_completion_result.is_none());
        assert_eq!(io.credit(), io.capacity());
        assert_eq!(io.allocated_bytes, 8191);
    }
    io.submit_write(3, 0, &[8; 4096], deadline).unwrap();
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
    io.submit_planned_reads(1, plan, Instant::now() + Duration::from_secs(10))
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
    io.submit_planned_reads_or_deferred(1, first_plan, deadline, true)
        .unwrap();
    io.submit_planned_reads_or_deferred(2, second_plan, deadline, true)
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
    let wait_deadline = Instant::now() + PROGRESS_CAP;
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
        let deadline = Instant::now() + PROGRESS_CAP;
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
    io.submit_write(1, 0, &[7; 4096], deadline).unwrap();
    io.submit_write(2, 4096, &[9; 4096], deadline).unwrap();
    wait_until(&mut io, |io| io.hooks.held_completions.len() == 2);
    // A later successful CQE clears the queue-level errno. The two held
    // completions still name their own outcomes.
    io.submit_write(3, 8192, &[5; 4096], deadline).unwrap();
    wait_until(&mut io, |io| {
        io.stats().completed_write_ops == 2 && io.hooks.held_completions.len() == 2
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
