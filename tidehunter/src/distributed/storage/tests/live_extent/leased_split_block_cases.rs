use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;

#[test]
fn leased_split_block_reads_keep_a_high_water_buffer_and_exact_receipts() {
    let (_temp, config, log) = split_block_fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = extent.start;
    let mut high_water = 0;
    let mut digest = 0;
    let mut receipts = Vec::new();
    for (sequence, size) in [5000, 64, 14000, 64, 5000].into_iter().enumerate() {
        let (group, frame) = encoded(
            &config,
            vec![sized_batch(&config, sequence as u64, size)],
            end,
        );
        let receipt = expected(&config, &group, end, frame.len())[0];
        write(&extent, end, &frame);
        end += frame.len() as u64;
        high_water = high_water.max(frame.len());
        digest = chain(digest, &frame);
        receipts.push(receipt);
        let adopted = log
            .adopt_live_extent(authority(&config), extent.token, end, false)
            .unwrap()
            .0;
        assert_eq!(adopted.receipt_count, sequence as u64 + 1);
        assert_eq!(adopted.receipt_digest, digest);
        assert_eq!(adopted.adopted_end, end);
        let gate = {
            let state = log.state.lock();
            Arc::clone(&state.open_live_extent.as_ref().unwrap().round)
        };
        assert_eq!(gate.lock().buffer.len(), high_water);
    }
    assert_eq!(log.receipt_page(0, receipts.len()).unwrap(), receipts);
}

#[test]
fn leased_split_block_reads_reject_short_declarations_and_corrupt_suffixes() {
    for defect in ["short", "torn", "value", "padding"] {
        let (_temp, config, log) = split_block_fixture();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let (first, prefix) = encoded(&config, vec![sized_batch(&config, 0, 64)], extent.start);
        write(&extent, extent.start, &prefix);
        let (_, mut suffix) = encoded(
            &config,
            vec![sized_batch(&config, 1, 5000)],
            extent.start + prefix.len() as u64,
        );
        assert!(suffix.len() > 4096);
        let end = prefix.len() as u64 + suffix.len() as u64;
        match defect {
            "value" => suffix[4096] ^= 1,
            "padding" => *suffix.last_mut().unwrap() ^= 1,
            _ => {}
        }
        write(
            &extent,
            prefix.len() as u64,
            if defect == "torn" {
                &suffix[..4096]
            } else {
                &suffix
            },
        );
        let through = if defect == "short" { end - 4096 } else { end };
        assert!(
            matches!(
                log.adopt_live_extent(authority(&config), extent.token, through, false),
                Err(StorageError::IncompleteLiveFrame),
            ),
            "{defect}"
        );
        assert_eq!(log.appended_frontier(), prefix.len() as u64, "{defect}");
        assert_eq!(
            log.receipt_page(0, 1).unwrap(),
            expected(&config, &first, extent.start, prefix.len()),
            "{defect}",
        );
        assert_eq!(
            log.state
                .lock()
                .open_live_extent
                .as_ref()
                .unwrap()
                .adoption
                .receipt_count,
            1,
        );
    }
}

#[test]
fn prelease_requires_open_extent_and_is_single() {
    let (_temp, config, log) = fixture();
    assert!(matches!(
        log.prelease_live_extent(authority(&config), [1; 16]),
        Err(StorageError::Invalid(
            "prelease requires the open live extent"
        ))
    ));
    let first = log.lease_live_extent(authority(&config)).unwrap().0;
    assert!(matches!(
        log.prelease_live_extent(authority(&config), [1; 16]),
        Err(StorageError::Invalid(
            "prelease requires the open live extent"
        ))
    ));
    let next = log
        .prelease_live_extent(authority(&config), first.token)
        .unwrap()
        .0;
    assert_eq!(next.start, first.end);
    assert!(matches!(
        log.prelease_live_extent(authority(&config), first.token),
        Err(StorageError::Invalid("live extent already preleased"))
    ));
    assert!(
        !log.can_release_live_segment(next.segment.file_index)
            .unwrap()
    );
}

#[test]
fn close_promotes_preleased_extent() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap().0;
    let next = log
        .prelease_live_extent(authority(&config), first.token)
        .unwrap()
        .0;
    skip(&first, first.start);
    log.adopt_live_extent(authority(&config), first.token, first.start, true)
        .unwrap();
    let state = log.state.lock();
    assert_eq!(
        state.open_live_extent.as_ref().unwrap().extent.token,
        next.token
    );
    assert!(state.next_live_extent.is_none());
}

#[test]
fn leased_recovery_with_empty_preleased_extent_keeps_all_frames() {
    let (temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], first.start);
    write(&first, first.start, &frame);
    log.persist_appended().unwrap();
    log.prelease_live_extent(authority(&config), first.token)
        .unwrap();
    drop(log);
    let recovered =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Ok(())
        })
        .unwrap();
    assert_eq!(recovered.receipt_count(), 1);
    assert_eq!(recovered.appended_frontier(), frame.len() as u64);
    let receipt = recovered.receipt_page(0, 1).unwrap()[0];
    assert_eq!(
        recovered.read_batch(receipt).unwrap().mutations(),
        batch(&config, 0).mutations()
    );
}

#[test]
fn leased_recovery_after_crash_between_skip_marker_and_first_frame_of_next_extent() {
    for next_written in [false, true] {
        let (temp, config, log) = fixture();
        let first = log.lease_live_extent(authority(&config)).unwrap().0;
        let next = log
            .prelease_live_extent(authority(&config), first.token)
            .unwrap()
            .0;
        let (_, frame) = encoded(&config, vec![batch(&config, 0)], first.start);
        write(&first, first.start, &frame);
        log.persist_appended().unwrap();
        skip(&first, first.start + frame.len() as u64);
        if next_written {
            let (_, frame) = encoded(&config, vec![batch(&config, 1)], next.start);
            write(&next, next.start, &frame);
        }
        // No close metadata is needed: these are also the bytes at a crash
        // during the background close, before it publishes the next extent.
        drop(log);
        let recovered = PartitionLog::recover_live_sealed(
            &temp.path().join("stream"),
            &config,
            metrics(),
            || Ok(()),
        )
        .unwrap();
        assert_eq!(recovered.receipt_count(), if next_written { 2 } else { 1 });
        for (sequence, receipt) in recovered
            .receipt_page(0, 2)
            .unwrap()
            .into_iter()
            .enumerate()
        {
            assert_eq!(
                recovered.read_batch(receipt).unwrap().mutations(),
                batch(&config, sequence as u64).mutations()
            );
        }
    }
}

#[test]
fn seal_with_open_and_preleased_extents_adopts_across_the_skip_marker() {
    let (temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap().0;
    let next = log
        .prelease_live_extent(authority(&config), first.token)
        .unwrap()
        .0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], first.start);
    write(&first, first.start, &frame);
    skip(&first, first.start + frame.len() as u64);
    let (_, frame) = encoded(&config, vec![batch(&config, 1)], next.start);
    write(&next, next.start, &frame);
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
    assert_eq!(log.receipt_count(), 2);
    assert_eq!(log.synced_frontier(), next.start + frame.len() as u64);
    assert!(log.state.lock().next_live_extent.is_none());
    let receipts = log.receipt_page(0, 16).unwrap();
    drop(log);
    let recovered =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Ok(())
        })
        .unwrap();
    for receipt in receipts {
        assert_eq!(recovered.read_batch(receipt).unwrap().id(), receipt.id());
    }
}

/// A seal retires the syncer before it drains frames that were written but
/// whose adoption was never queued (the crashed-coordinator shape). The seal
/// must adopt them, and its own persist must be the covering barrier: the
/// retired frontier must not reject the frame.
#[test]
fn seal_after_a_retired_syncer_adopts_a_written_unadopted_frame() {
    let (temp, config, log) = fixture();
    let frontier = log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], extent.start);
    write(&extent, extent.start, &frame);
    // inventory::seal_epoch retires the syncer before seal_live_epoch, so the
    // frontier is already stopping when the seal drains the unadopted frame.
    frontier.stop();
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
    let end = extent.start + frame.len() as u64;
    assert_eq!(log.receipt_count(), 1);
    assert_eq!(
        log.synced_frontier(),
        end,
        "the seal persist covers the frame it adopted"
    );
    let receipt = log.receipt_page(0, 1).unwrap().remove(0);
    drop(log);
    let recovered =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Ok(())
        })
        .unwrap();
    assert_eq!(
        recovered.read_batch(receipt).unwrap().mutations(),
        batch(&config, 0).mutations(),
        "the adopted frame survives the seal and reopen"
    );
}

/// A seal whose persist cannot cover the frame it adopted must fail instead of
/// reporting success. Recovery then replays the frame.
#[test]
fn seal_fails_when_its_persist_cannot_cover_an_adopted_frame() {
    let (temp, config, log) = fixture();
    let frontier = log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], extent.start);
    write(&extent, extent.start, &frame);
    frontier.stop();
    log.fail_next_appended_persist();
    let result = log.seal_live_epoch(authority(&config), || Ok(()));
    assert!(
        matches!(result, Err(StorageError::Unknown(WalError::Io(_)))),
        "the seal must report Err(Unknown(Io)) but returned {result:?}"
    );
    assert!(
        log.appended_persist_failure_consumed(),
        "the injected appended persist failure fired"
    );
    assert!(matches!(log.state.lock().poison, Some(WriterPoison::Fatal)));
    drop(log);
    let recovered =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Ok(())
        })
        .unwrap();
    assert_eq!(
        recovered.receipt_count(),
        1,
        "recovery replays the frame the failed seal adopted"
    );
}

#[test]
fn seal_rejects_live_frames_beyond_a_torn_extent_tail() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap().0;
    let next = log
        .prelease_live_extent(authority(&config), first.token)
        .unwrap()
        .0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], first.start);
    write(&first, first.start, &frame);
    // No valid skip bridges the unwritten old tail into the next frame.
    let (_, frame) = encoded(&config, vec![batch(&config, 1)], next.start);
    write(&next, next.start, &frame);
    assert!(matches!(
        log.seal_live_epoch(authority(&config), || Ok(())),
        Err(StorageError::Invalid(
            "live frames beyond a torn extent tail"
        ))
    ));
    assert!(matches!(log.state.lock().poison, Some(WriterPoison::Fatal)));
}

#[test]
fn owner_read_of_preleased_extent_frame_while_old_extent_closes() {
    {
        let (_temp, config, log) = fixture();
        log.attach_frontier(&DurabilityConfig::default()).unwrap();
        let log = Arc::new(log);
        let first = log.lease_live_extent(authority(&config)).unwrap().0;
        let next = log
            .prelease_live_extent(authority(&config), first.token)
            .unwrap()
            .0;
        let (_, frame) = encoded(&config, vec![batch(&config, 0)], first.start);
        write(&first, first.start, &frame);
        let first_end = first.start + frame.len() as u64;
        skip(&first, first_end);
        let (group, frame) = encoded(&config, vec![batch(&config, 1)], next.start);
        write(&next, next.start, &frame);
        let next_end = next.start + frame.len() as u64;
        let receipt = expected(&config, &group, next.start, frame.len())[0];
        let reference = group.batches()[0]
            .record_reference(receipt.address(), 0)
            .unwrap();
        let (entered, resume) = log.pause_live(LivePausePoint::CloseSuffix);
        let closer = log.clone();
        let auth = authority(&config);
        let close = std::thread::spawn(move || {
            closer.adopt_live_extent(auth, first.token, first_end, true)
        });
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        assert!(log.state.lock().open_live_extent.as_ref().unwrap().closing);

        let plan = log.plan_record_read(&reference).unwrap();
        let mut bytes = vec![0; plan.member.len];
        plan.member
            .file
            .read_exact_at(&mut bytes, plan.member.offset)
            .unwrap();
        assert_eq!(
            CompleteBatch::decode_record(&shape(), &reference, bytes.into()).unwrap(),
            group.batches()[0].mutations()[0]
        );
        drop(plan);
        assert!(log.resolve_live_record(&reference).is_ok());

        let mut invalid = reference;
        invalid.batch_address.len += 8;
        assert!(matches!(
            log.plan_record_read(&invalid),
            Err(StorageError::Invalid(
                "WAL member differs from the reference"
            ))
        ));
        resume.send(()).unwrap();
        close.join().unwrap().unwrap();
        log.adopt_live_extent(authority(&config), next.token, next_end, false)
            .unwrap();
        log.persist_appended().unwrap();
        assert_eq!(
            log.read_record(&reference).unwrap(),
            group.batches()[0].mutations()[0]
        );
    }
}

#[test]
fn position_crash_cuts_with_interleaved_adoption_recover() {
    // Root write, root file sync, rename, before data, after data, after root.
    for phase in 1..=6 {
        let (temp, config, log) = fixture();
        let log = Arc::new(log);
        log.attach_frontier(&DurabilityConfig::default()).unwrap();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let (first, bytes) = encoded(&config, vec![batch(&config, 0)], 0);
        let cut = bytes.len() as u64;
        write(&extent, 0, &bytes);
        log.self_adopt_live_extent().unwrap();
        let (second, bytes) = encoded(&config, vec![batch(&config, 1)], cut);
        write(&extent, cut, &bytes);

        let (entered, release) = log.pause_live(LivePausePoint::PositionBeforeData);
        let proof_log = log.clone();
        let proof = std::thread::spawn(move || proof_log.persist_wal_through(cut));
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        // Adoption moves beyond the captured cut while the proof has no lock.
        let adopted = log.self_adopt_live_extent();
        log.fail_wal_root.store(phase, Ordering::Release);
        release.send(()).unwrap();
        adopted.unwrap();
        assert!(proof.join().unwrap().is_err(), "phase {phase}");
        drop(log);
        let recovered = PartitionLog::recover_live_sealed(
            &temp.path().join("stream"),
            &config,
            metrics(),
            // This direct-file fixture has no exported writable target.
            || Ok(()),
        )
        .unwrap();
        for (n, group, offset) in [(0, first, 0), (1, second, cut)] {
            let receipt = expected(&config, &group, offset, bytes.len())[0];
            let reference = group.batches()[0]
                .record_reference(receipt.address(), 0)
                .unwrap();
            assert_eq!(
                recovered.read_record(&reference).unwrap(),
                batch(&config, n).mutations()[0]
            );
        }
    }
}

#[test]
fn position_proof_covers_completed_leased_bytes_before_owner_adoption() {
    for read_kind in 0..3 {
        let (_temp, config, log) = fixture();
        let log = Arc::new(log);
        log.attach_frontier(&DurabilityConfig::default()).unwrap();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let (group, bytes) = encoded(&config, vec![batch(&config, 0)], 0);
        write(&extent, 0, &bytes);
        let through = bytes.len() as u64;

        assert!(
            through > log.appended_frontier(),
            "the requested leased cut must exceed the owner's adopted frontier"
        );
        assert!(log.persist_wal_through(through).unwrap() >= through);
        assert_eq!(log.position_frontier_for_test(), through);
        assert!(
            log.appended_frontier() < through,
            "proof must not require adoption"
        );
        assert!(log.synced_frontier() < through);
        assert_eq!(log.receipt_count(), 0);
        let receipt = expected(&config, &group, extent.start, bytes.len())[0];
        let reference = group.batches()[0]
            .record_reference(receipt.address(), 0)
            .unwrap();
        match read_kind {
            0 => assert_eq!(
                log.read_record(&reference).unwrap(),
                batch(&config, 0).mutations()[0]
            ),
            1 => assert_eq!(
                log.read_batch(receipt).unwrap().mutations(),
                batch(&config, 0).mutations()
            ),
            _ => assert_eq!(
                log.resolve_live_batch(receipt).unwrap().len,
                receipt.address().len
            ),
        }
        // Existing lookup still discovers and validates/adopts the frame;
        // the durable position root is not a substitute for that authority.
        assert_eq!(log.receipt_count(), 1);
    }
}

#[test]
fn position_root_does_not_authorize_an_above_cut_read() {
    let (_temp, config, log) = fixture();
    let log = Arc::new(log);
    log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, first) = encoded(&config, vec![batch(&config, 0)], 0);
    write(&extent, 0, &first);
    let cut = first.len() as u64;
    assert_eq!(log.persist_wal_through(cut).unwrap(), cut);
    let (second, bytes) = encoded(&config, vec![batch(&config, 1)], cut);
    write(&extent, cut, &bytes);
    let receipt = expected(&config, &second, cut, bytes.len())[0];
    assert!(receipt.address().offset + u64::from(receipt.address().len) > cut);
    let reference = second.batches()[0]
        .record_reference(receipt.address(), 0)
        .unwrap();
    let record_read = log.read_record(&reference);
    let batch_read = log.read_batch(receipt);
    let lease_read = log.resolve_live_batch(receipt);

    // Native already permits complete, validated page-cache reads.
    assert_eq!(
        batch_read.unwrap().mutations(),
        batch(&config, 1).mutations()
    );
    assert_eq!(lease_read.unwrap().len, receipt.address().len);
    assert_eq!(record_read.unwrap(), batch(&config, 1).mutations()[0]);

    assert_eq!(
        log.receipt_count(),
        2,
        "existing lookup must adopt/validate"
    );
    assert_eq!(log.position_frontier_for_test(), cut);
    assert_eq!(log.synced_frontier(), 0);
}

#[test]
fn leased_prelease_completes_and_opportunistic_scan_waits_during_validation() {
    let (_temp, config, log) = adoption_fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![sized_batch(&config, 0, 600 * 1024)], 0);
    write(&extent, 0, &frame);
    write(
        &extent,
        frame.len() as u64,
        &encoded(
            &config,
            vec![sized_batch(&config, 1, 600 * 1024)],
            frame.len() as u64,
        )
        .1,
    );
    let through = 2 * frame.len() as u64;
    let (entered, resume) = log.pause_live(LivePausePoint::ValidateUnlocked);
    let adopter = log.clone();
    let auth = authority(&config);
    let token = extent.token;
    let adopt = std::thread::spawn(move || adopter.adopt_live_extent(auth, token, through, false));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    // Capacity one, one result per worker; dropping the receiver ends the send.
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let grant_log = log.clone();
    let grant = std::thread::spawn(move || {
        tx.send(grant_log.prelease_live_extent(auth, token))
            .unwrap();
    });
    let granted = rx.recv_timeout(PROGRESS_CAP);
    if granted.is_err() {
        resume.send(()).unwrap();
        grant.join().unwrap();
        adopt.join().unwrap().unwrap();
        panic!("prelease waited for unlocked adoption validation");
    }
    assert_eq!(granted.unwrap().unwrap().0.start, extent.end);
    grant.join().unwrap();
    let (snapshot, resume_snapshot) = log.pause_live(LivePausePoint::ScanSnapshot);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let scanner = log.clone();
    let scan = std::thread::spawn(move || {
        let result = scanner.self_adopt_live_extent();
        tx.send((result, scanner.receipt_count())).unwrap();
    });
    snapshot.recv_timeout(PROGRESS_CAP).unwrap();
    resume_snapshot.send(()).unwrap();
    assert!(matches!(
        rx.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));
    resume.send(()).unwrap();
    let (result, count) = rx.recv_timeout(PROGRESS_CAP).unwrap();
    result.unwrap();
    assert_eq!(count, 2);
    scan.join().unwrap();
    assert_eq!(adopt.join().unwrap().unwrap().0.receipt_count, 2);
}

#[test]
fn leased_round_publication_matches_frame_by_frame_authority() {
    let (_temp, config, log) = adoption_fixture();
    let other_temp = tempdir::TempDir::new("live-serial-adoption").unwrap();
    let serial = PartitionLog::create_live(
        &other_temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let other = serial.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    let mut receipts = Vec::new();
    let mut serial_summary = None;
    for sequence in 0..12 {
        let (group, frame) = encoded(
            &config,
            vec![sized_batch(&config, sequence, 64 * 1024)],
            end,
        );
        receipts.extend(expected(&config, &group, end, frame.len()));
        write(&extent, end, &frame);
        write(&other, end, &frame);
        end += frame.len() as u64;
        serial_summary = Some(
            serial
                .adopt_live_extent(authority(&config), other.token, end, false)
                .unwrap()
                .0,
        );
    }
    let adopted = log
        .adopt_live_extent(authority(&config), extent.token, end, false)
        .unwrap()
        .0;
    let serial_summary = serial_summary.unwrap();
    assert_eq!(adopted.adopted_end, serial_summary.adopted_end);
    assert_eq!(adopted.receipt_count, serial_summary.receipt_count);
    assert_eq!(adopted.receipt_digest, serial_summary.receipt_digest);
    assert_eq!(log.receipt_page(0, 16).unwrap(), receipts);
    assert_eq!(serial.receipt_page(0, 16).unwrap(), receipts);
    log.persist_many(&receipts).unwrap();
    serial.persist_many(&receipts).unwrap();
    for receipt in receipts {
        assert_eq!(
            log.read_batch(receipt).unwrap().mutations(),
            serial.read_batch(receipt).unwrap().mutations()
        );
        assert_eq!(
            log.record_reference(receipt, 0).unwrap(),
            serial.record_reference(receipt, 0).unwrap()
        );
    }
    let diagnostics = log.live_test_diagnostics().adoption;
    assert_eq!(diagnostics.frames, 12);
    assert_eq!(diagnostics.rounds, 1);
    assert_eq!(diagnostics.bytes, end);
}

#[test]
fn leased_round_validation_publishes_only_the_prefix_before_corruption() {
    for entry_defect in [false, true] {
        for opportunistic in [false, true] {
            let (_temp, config, log) = adoption_fixture();
            let extent = log.lease_live_extent(authority(&config)).unwrap().0;
            let mut end = 0;
            let mut corrupt_start = 0;
            let mut prefix = Vec::new();
            let mut digest = 0;
            // Frame 7 fails after seven valid frames of the same round.
            for sequence in 0..12 {
                let (group, mut frame) = encoded(
                    &config,
                    vec![sized_batch(&config, sequence, 64 * 1024)],
                    end,
                );
                if sequence < 7 {
                    digest = chain(digest, &frame);
                    prefix.extend(expected(&config, &group, end, frame.len()));
                }
                if sequence == 7 {
                    corrupt_start = end;
                    if entry_defect {
                        // A value byte of the first record: the frame CRC does
                        // not cover entry bytes, so only the record CRC can
                        // reject it. Batch header 12, record header 8.
                        frame[group.batch_offsets()[0] as usize + 12 + 8 + 32] ^= 1;
                    } else {
                        frame[4] ^= 1;
                    }
                }
                write(&extent, end, &frame);
                end += frame.len() as u64;
            }
            let result = if opportunistic {
                log.self_adopt_live_extent()
            } else {
                log.adopt_live_extent(authority(&config), extent.token, end, false)
                    .map(|_| ())
            };
            if opportunistic {
                result.unwrap();
                assert!(log.state.lock().poison.is_none());
            } else {
                assert!(matches!(result, Err(StorageError::IncompleteLiveFrame)));
                assert!(matches!(
                    log.state.lock().poison,
                    Some(WriterPoison::IncompleteLiveFrame)
                ));
            }
            assert_eq!(log.receipt_count(), 7);
            assert_eq!(log.appended_frontier(), corrupt_start);
            assert_eq!(
                log.state
                    .lock()
                    .open_live_extent
                    .as_ref()
                    .unwrap()
                    .adoption
                    .adopted_end,
                corrupt_start
            );
            assert_eq!(log.receipt_page(0, 16).unwrap(), prefix);
            assert_eq!(
                log.state
                    .lock()
                    .open_live_extent
                    .as_ref()
                    .unwrap()
                    .adoption
                    .receipt_digest,
                digest,
            );
            for sequence in 7..12 {
                assert!(log.lookup(batch(&config, sequence).id()).unwrap().is_none());
            }
            let diagnostics = log.live_test_diagnostics().adoption;
            assert_eq!(diagnostics.rounds, 1);
        }
    }
}

#[test]
fn leased_concurrent_declared_adopters_share_one_round_and_publish_once() {
    let (_temp, config, log) = adoption_fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    for sequence in 0..4 {
        let (_, frame) = encoded(
            &config,
            vec![sized_batch(&config, sequence, 600 * 1024)],
            end,
        );
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }
    let gate = Arc::clone(&log.state.lock().open_live_extent.as_ref().unwrap().round);
    let active = Arc::clone(&gate.lock().active);
    let maximum = Arc::clone(&gate.lock().maximum_active);
    let (entered, resume) = log.pause_live(LivePausePoint::ValidateUnlocked);
    let auth = authority(&config);
    let token = extent.token;
    let first_log = log.clone();
    let first = std::thread::spawn(move || first_log.adopt_live_extent(auth, token, end, false));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    assert_eq!(active.load(Ordering::Relaxed), 1);
    assert!(gate.try_lock().is_none());
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let second_barrier = barrier.clone();
    let second_log = log.clone();
    let second = std::thread::spawn(move || {
        second_barrier.wait();
        second_log.adopt_live_extent(auth, token, end, false)
    });
    barrier.wait();
    resume.send(()).unwrap();
    assert_eq!(
        first.join().unwrap().unwrap().0,
        second.join().unwrap().unwrap().0
    );
    assert_eq!(maximum.load(Ordering::Relaxed), 1);
    assert_eq!(active.load(Ordering::Relaxed), 0);
    assert_eq!(log.receipt_count(), 4);
    assert_eq!(log.live_test_diagnostics().adoption.frames, 4);
}

#[test]
fn leased_close_during_validation_discards_the_stale_round() {
    let (_temp, config, log) = fixture();
    let log = Arc::new(log);
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let adopted = frame.len() as u64;
    write(&extent, 0, &frame);
    skip(&extent, adopted);
    log.adopt_live_extent(authority(&config), extent.token, adopted, false)
        .unwrap();
    let (entered, resume) = log.pause_live(LivePausePoint::ValidatedBeforePublish);
    let adopter = log.clone();
    let token = extent.token;
    let auth = authority(&config);
    let adopt = std::thread::spawn(move || adopter.adopt_live_extent(auth, token, 8192, false));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    let (closing, close_resume) = log.pause_live(LivePausePoint::CloseSuffix);
    let closer = log.clone();
    let close = std::thread::spawn(move || {
        closer.close_live_extent(
            token,
            adopted,
            &mut crate::distributed::tcp::AdoptProfile::default(),
        )
    });
    closing.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(matches!(
        log.lease_live_extent(auth),
        Err(StorageError::Invalid(_))
    ));
    assert!(matches!(
        log.prelease_live_extent(auth, token),
        Err(StorageError::Invalid(_))
    ));
    close_resume.send(()).unwrap();
    assert!(close.join().unwrap().unwrap().closed);
    assert_eq!(log.lease_live_extent(auth).unwrap().0.start, extent.end);
    resume.send(()).unwrap();
    assert!(matches!(
        adopt.join().unwrap(),
        Err(StorageError::Invalid("closed live extent"))
    ));
    assert_eq!(log.receipt_count(), 1);
    assert!(log.state.lock().poison.is_none());
}

#[test]
fn leased_seal_during_validation_discards_the_stale_round() {
    let (_temp, config, log) = fixture();
    let log = Arc::new(log);
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    for sequence in 0..2 {
        let (_, frame) = encoded(&config, vec![batch(&config, sequence)], end);
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }
    let (entered, resume) = log.pause_live(LivePausePoint::ValidatedBeforePublish);
    let adopter = log.clone();
    let token = extent.token;
    let auth = authority(&config);
    let adopt = std::thread::spawn(move || adopter.adopt_live_extent(auth, token, end, false));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    let (sealing, resume_seal) = log.pause_live(LivePausePoint::ScanSnapshot);
    let sealer = log.clone();
    let seal = std::thread::spawn(move || sealer.seal_live_epoch(auth, || Ok(())));
    sealing.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(log.state.lock().is_sealing());
    resume.send(()).unwrap();
    assert!(matches!(
        adopt.join().unwrap(),
        Err(StorageError::Invalid("live stream is sealing"))
    ));
    // The invalidated declared round publishes nothing. Seal then takes the
    // gate itself and adopts the complete immutable bytes under its old rules.
    assert_eq!(log.receipt_count(), 0);
    assert_eq!(log.live_test_diagnostics().adoption.frames, 0);
    resume_seal.send(()).unwrap();
    seal.join().unwrap().unwrap();
    assert_eq!(log.receipt_count(), 2);
    assert!(log.state.lock().sealed);
}

#[test]
fn leased_crash_after_validation_before_publication_recovers_acknowledged_bytes() {
    let (temp, config, log) = adoption_fixture();
    log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    let mut receipts = Vec::new();
    for sequence in 0..3 {
        let (group, frame) = encoded(
            &config,
            vec![sized_batch(&config, sequence, 600 * 1024)],
            end,
        );
        receipts.extend(expected(&config, &group, end, frame.len()));
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }

    let (entered, resume) = log.pause_live(LivePausePoint::ValidatedBeforePublish);
    let adopter = log.clone();
    let token = extent.token;
    let auth = authority(&config);
    let adopt = std::thread::spawn(move || adopter.adopt_live_extent(auth, token, end, false));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    assert_eq!(log.receipt_count(), 0);
    let image = temp.path().join("crash-image");
    fs::create_dir(&image).unwrap();
    for entry in fs::read_dir(temp.path().join("stream")).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), image.join(entry.file_name())).unwrap();
        }
    }
    resume.send(()).unwrap();
    adopt.join().unwrap().unwrap();
    let recovered =
        PartitionLog::recover_live_sealed(&image, &config, metrics(), || Ok(())).unwrap();
    assert_eq!(recovered.receipt_page(0, 16).unwrap(), receipts);
    assert_eq!(recovered.appended_frontier(), end);
    for (sequence, receipt) in receipts.into_iter().enumerate() {
        assert_eq!(
            recovered.read_batch(receipt).unwrap().mutations(),
            sized_batch(&config, sequence as u64, 600 * 1024).mutations()
        );
    }
}
