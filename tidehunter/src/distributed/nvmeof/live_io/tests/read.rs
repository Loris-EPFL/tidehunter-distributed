use super::*;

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
        io.submit_planned_reads_at(index as u64, slots[index], plan, deadline)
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
    let mut readonly = LiveIo::new(namespace, 2, 16384).unwrap();
    assert!(matches!(
        readonly.submit_write(3, 0, &[0; 4096], deadline),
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
    io.submit_write(1, 0, &[7; 4096], deadline).unwrap();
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
        io.submit_write(1, 0, &data, deadline).unwrap(),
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
    let mut io = LiveIo::new(namespace, 8, 2 * block).unwrap();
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
    io.hooks.fail_buffer_after = Some(1);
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
    assert!(io.submit_write(1, 1, &[0; 4096], deadline).is_err());
    assert!(io.submit_write(1, 0, &[0; 17], deadline).is_err());
    assert!(io.submit_reads(1, &[(8190, 4)], deadline).is_err());
    assert!(io.submit_reads(1, &[(0, 0)], deadline).is_err());
    assert_eq!(
        io.submit_write(2, 0, &[7; 4096], deadline).unwrap(),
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
