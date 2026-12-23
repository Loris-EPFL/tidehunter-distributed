use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;

#[test]
fn leased_declared_invalid_frames_poison_only_the_unvalidated_suffix() {
    for defect in ["middle", "crc", "epoch", "database", "version"] {
        let (_temp, config, log) = fixture();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let (_, first) = encoded(&config, vec![batch(&config, 0)], 0);
        let first_end = first.len() as u64;
        write(&extent, 0, &first);
        // The frame does not store its epoch or database: its CRC covers them.
        let mut stream = log_stream(&config);
        let item = match defect {
            "epoch" => {
                stream.epoch += 1;
                batch(&config, 1)
            }
            "database" => {
                stream.database = [99; 16];
                batch(&config, 1)
            }
            "version" => batch(&config, 0),
            _ => batch(&config, 1),
        };
        let group = CompleteGroup::new(
            &shape(),
            vec![item],
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        let mut frame = vec![0; group.len()];
        group.encode_into(&stream, first_end, &mut frame).unwrap();
        if defect == "crc" {
            frame[100] ^= 1;
        }
        write(&extent, first_end, &frame);
        let end = first_end + frame.len() as u64;
        let through = if defect == "middle" {
            first_end + frame.len() as u64 / 2
        } else {
            end
        };
        assert!(
            matches!(
                log.adopt_live_extent(authority(&config), extent.token, through, false),
                Err(StorageError::IncompleteLiveFrame)
            ),
            "{defect}"
        );
        assert_eq!(log.receipt_count(), 1, "{defect}");
        assert_eq!(log.appended_frontier(), first_end);
        assert!(matches!(
            log.state.lock().poison,
            Some(WriterPoison::IncompleteLiveFrame)
        ));
        assert_eq!(log.persist_appended().unwrap(), first_end);
        assert!(matches!(
            log.lease_live_extent(authority(&config)),
            Err(StorageError::Poisoned)
        ));
    }
}

/// Adoption and the recovery scan apply one version check to one window: a
/// repeated version cuts the same prefix live and after a crash, and SEAL
/// counts the batches a graceful seal counts.
#[test]
fn leased_repeated_version_cuts_the_same_prefix_live_and_after_reopen() {
    let seal_count = |temp: &tempdir::TempDir| {
        read_metadata::<SealedEnd>(&temp.path().join("stream").join(SEAL))
            .unwrap()
            .frame_count
    };
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    for n in 0..3 {
        let (_, frame) = encoded(&config, vec![batch(&config, n)], end);
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }
    log.adopt_live_extent(authority(&config), extent.token, end, false)
        .unwrap();
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
    assert_eq!(seal_count(&temp), 3);

    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    // Version 0 again, with other members.
    let repeated = CompleteBatch::new(
        &shape(),
        id_for(&config, 0),
        batch(&config, 0).version(),
        batch(&config, 3).mutations().to_vec(),
        config.batch_limits,
    )
    .unwrap();
    let mut end = 0;
    for item in (0..3).map(|n| batch(&config, n)).chain([repeated]) {
        let (_, frame) = encoded(&config, vec![item], end);
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }
    assert!(matches!(
        log.adopt_live_extent(authority(&config), extent.token, end, false),
        Err(StorageError::IncompleteLiveFrame)
    ));
    let version = batch(&config, 0).version();
    let first = log.lookup_version(version).unwrap();
    assert_eq!(log.receipt_count(), 3);
    drop(log);
    let recovered =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Ok(())
        })
        .unwrap();
    assert_eq!(recovered.receipt_count(), 3);
    assert_eq!(recovered.lookup_version(version).unwrap(), first);
    assert_eq!(seal_count(&temp), 3);
}

/// A replay page of a crashed stream leases exactly the stored member frames,
/// for a suffix beyond the persisted root position and below it.
#[test]
fn leased_recovered_replay_page_leases_the_stored_frames() {
    for persisted in [false, true] {
        let (temp, config, log) = fixture();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let items = [batch(&config, 0), batch(&config, 1), batch(&config, 2)];
        let mut end = 0;
        for item in &items {
            let (_, frame) = encoded(&config, vec![item.clone()], end);
            write(&extent, end, &frame);
            end += frame.len() as u64;
        }
        log.adopt_live_extent(authority(&config), extent.token, end, false)
            .unwrap();
        if persisted {
            log.persist_appended().unwrap();
        }
        drop(log);
        let recovered = Arc::new(
            PartitionLog::recover_live_sealed(
                &temp.path().join("stream"),
                &config,
                metrics(),
                || Ok(()),
            )
            .unwrap(),
        );
        let page = recovered.replay_page(0, 16, 1 << 20, 0).unwrap();
        let mut leased = Vec::new();
        for decoded in &page.groups {
            for &receipt in &decoded.receipts {
                let lease = recovered
                    .lease_replayed_batch(receipt, decoded.frame_end)
                    .unwrap();
                assert_eq!(lease.len, receipt.address().len, "persisted={persisted}");
                let mut bytes = vec![0; lease.len as usize];
                lease
                    ._plan
                    .member
                    .file
                    .read_exact_at(&mut bytes, lease.offset)
                    .unwrap();
                leased.push(bytes);
            }
        }
        assert_eq!(
            leased,
            items
                .iter()
                .map(|item| item.encoded().to_vec())
                .collect::<Vec<_>>(),
            "persisted={persisted}"
        );
    }
}

/// A write admitted before the fence can reach the file after the SEAL: every
/// reopen reads up to the sealed end only, also when the synced prefix ends
/// above the SEAL.
#[test]
fn leased_frame_behind_the_seal_is_not_recovered() {
    for synced_above in [false, true] {
        let (temp, config, log) = fixture();
        let path = temp.path().join("stream");
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let (_, first) = encoded(&config, vec![batch(&config, 0)], 0);
        write(&extent, 0, &first);
        log.adopt_live_extent(authority(&config), extent.token, first.len() as u64, false)
            .unwrap();
        log.persist_appended().unwrap();
        if synced_above {
            let through = extent.end;
            assert_eq!(log.persist_wal_through(through).unwrap(), through);
        }
        log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
        drop(log);
        let (_, late) = encoded(&config, vec![batch(&config, 1)], first.len() as u64);
        write(&extent, first.len() as u64, &late);
        for open in 0..2 {
            let recovered =
                PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(())).unwrap();
            assert_eq!(
                recovered.receipt_count(),
                1,
                "synced_above={synced_above} open={open}"
            );
        }
    }
}

#[test]
fn leased_close_validates_skip_and_suffix_and_releases_tracker() {
    for full in [false, true] {
        let temp = tempdir::TempDir::new("live-close-full").unwrap();
        let mut config = live_config();
        config.batch_limits.max_encoded_bytes = 16 * 1024 - 8;
        config.group_limits.max_encoded_bytes = 16 * 1024 - 8;
        config.fragment_bytes = 16 * 1024;
        config.wal_file_bytes = 32 * 1024;
        let log = PartitionLog::create_live(
            &temp.path().join("stream"),
            config.clone(),
            &shape(),
            metrics(),
        )
        .unwrap();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let item = if full {
            // A frame that fills the extent: no close marker fits or is needed.
            let empty = sized_batch(&config, 0, 0).encoded().len();
            sized_batch(&config, 0, config.fragment_bytes as usize - 8 - empty)
        } else {
            batch(&config, 0)
        };
        let (_, frame) = encoded(&config, vec![item], 0);
        write(&extent, 0, &frame);
        let through = frame.len() as u64;
        assert_eq!(through == extent.end, full);
        if !full {
            skip(&extent, through);
        }
        let (closed, profile) = log
            .adopt_live_extent(authority(&config), extent.token, through, true)
            .unwrap();
        assert_eq!(profile.frames, 1);
        assert_eq!(profile.close_scan_bytes, extent.end - through);
        assert!(profile.adopt_ns >= profile.close_scan_ns);
        assert!(closed.closed);
        assert_eq!(closed.adopted_end, through);
        assert_eq!(
            log.adopt_live_extent(authority(&config), extent.token, through, true)
                .unwrap()
                .0,
            closed
        );
        let next = log.lease_live_extent(authority(&config)).unwrap().0;
        assert_eq!(next.start, extent.end);
        assert_eq!(next.end, extent.end + config.fragment_bytes);
        let (_, frame) = encoded(&config, vec![batch(&config, 10)], next.start);
        write(&next, next.start, &frame);
        let next_end = next.start + frame.len() as u64;
        skip(&next, next_end);
        log.adopt_live_extent(authority(&config), next.token, next_end, true)
            .unwrap();
        // A third extent enters the next file. This cannot finish if the held
        // external guard did not unblock the native fragment tracker.
        let third = log.lease_live_extent(authority(&config)).unwrap().0;
        assert_eq!(third.start, 2 * config.fragment_bytes);
        assert_eq!(third.segment.file_index, 1);
    }
}

#[test]
fn leased_close_rejects_missing_marker_and_nonzero_suffix() {
    for nonzero in [false, true] {
        let (_temp, config, log) = fixture();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
        let through = frame.len() as u64;
        write(&extent, 0, &frame);
        if nonzero {
            skip(&extent, through);
            write(&extent, 12288, &[1]);
        }
        assert!(matches!(
            log.adopt_live_extent(authority(&config), extent.token, through, true),
            Err(StorageError::IncompleteLiveFrame)
        ));
        assert_eq!(log.receipt_count(), 1);
        assert_eq!(log.persist_appended().unwrap(), through);
    }
}

#[test]
fn leased_self_adoption_stops_at_torn_frame_and_flush_discovers_complete_frames() {
    let (_temp, config, log) = fixture();
    let frontier = log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (group, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let receipt = expected(&config, &group, 0, frame.len())[0];
    let reference = group.batches()[0]
        .record_reference(receipt.address(), 0)
        .unwrap();
    write(&extent, 0, &frame[..100]);
    log.self_adopt_live_extent().unwrap();
    assert_eq!(log.receipt_count(), 0);
    assert!(log.state.lock().poison.is_none());
    write(&extent, 0, &frame);

    assert_eq!(
        log.read_record(&reference).unwrap(),
        batch(&config, 0).mutations()[0]
    );

    let first_end = frame.len() as u64;
    assert_eq!(frontier.appended(), first_end);
    assert_eq!(log.synced_frontier(), 0);
    let (_, second) = encoded(&config, vec![batch(&config, 1)], first_end);
    write(&extent, first_end, &second);
    // Flush discovers complete frames which no explicit adoption reported.
    assert_eq!(
        log.persist_appended().unwrap(),
        first_end + second.len() as u64
    );
    assert_eq!(log.receipt_count(), 2);
    assert_eq!(
        log.read_record(&reference).unwrap(),
        batch(&config, 0).mutations()[0]
    );
}

#[test]
fn leased_mode_excludes_rpc_append() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (group, _) = encoded(&config, vec![batch(&config, 0)], 0);
    assert!(matches!(
        log.append_group(authority(&config), &group),
        Err(StorageError::Invalid(_))
    ));
    skip(&extent, 0);
    log.adopt_live_extent(authority(&config), extent.token, 0, true)
        .unwrap();
    assert!(matches!(
        log.append_group(authority(&config), &group),
        Err(StorageError::Invalid(_))
    ));
}

#[test]
fn leased_sealed_recovery_accepts_gap_free_frames_and_stops_at_first_torn_frame() {
    for torn in [None, Some(0u64), Some(1), Some(2)] {
        let (temp, config, log) = fixture();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let mut end = 0;
        for n in 0..3 {
            let (_, mut frame) = encoded(&config, vec![batch(&config, n)], end);
            if torn == Some(n) {
                frame[100..].fill(0);
            }
            write(&extent, end, &frame);
            end += frame.len() as u64;
        }
        drop(log);
        let recovered = PartitionLog::recover_live_sealed(
            &temp.path().join("stream"),
            &config,
            metrics(),
            || Ok(()),
        )
        .unwrap();
        let count = torn.unwrap_or(3) as usize;
        assert_eq!(recovered.receipt_count(), count);
        for n in 0..count {
            assert_eq!(
                recovered.receipt_page(n, 1).unwrap()[0].version().sequence,
                n as u64
            );
        }
    }
}

#[test]
fn leased_recovery_crosses_skip_and_retains_fatal_root_corruption() {
    for rooted_defect in [false, true] {
        let (temp, config, log) = fixture();
        let first = log.lease_live_extent(authority(&config)).unwrap().0;
        let mut end = 0;
        for n in 0..2 {
            let (_, frame) = encoded(&config, vec![batch(&config, n)], end);
            write(&first, end, &frame);
            end += frame.len() as u64;
        }
        skip(&first, end);
        log.adopt_live_extent(authority(&config), first.token, end, true)
            .unwrap();
        let second = log.lease_live_extent(authority(&config)).unwrap().0;
        let (_, frame) = encoded(&config, vec![batch(&config, 2)], second.start);
        write(&second, second.start, &frame);
        if rooted_defect {
            log.persist_appended().unwrap();
            write(&first, 100, &[99]);
        }
        drop(log);
        let result = PartitionLog::recover_live_sealed(
            &temp.path().join("stream"),
            &config,
            metrics(),
            || Ok(()),
        );
        if rooted_defect {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap().receipt_count(), 3);
        }
    }
}

/// Owner continuity on the live path: a scan stopped by a damaged frame reports a
/// hole when a later fragment still starts with a valid frame.
#[test]
fn leased_recovery_reports_a_hole_only_below_a_later_valid_frame() {
    for damaged in [false, true] {
        let (temp, config, log) = fixture();
        let first = log.lease_live_extent(authority(&config)).unwrap().0;
        let mut end = 0;
        let mut second_frame = 0;
        for n in 0..2 {
            let (_, frame) = encoded(&config, vec![batch(&config, n)], end);
            write(&first, end, &frame);
            second_frame = end;
            end += frame.len() as u64;
        }
        skip(&first, end);
        log.adopt_live_extent(authority(&config), first.token, end, true)
            .unwrap();
        let second = log.lease_live_extent(authority(&config)).unwrap().0;
        let (_, frame) = encoded(&config, vec![batch(&config, 2)], second.start);
        write(&second, second.start, &frame);
        if damaged {
            // Unsynced (no persistence barrier ran), so recovery tolerates it.
            write(&first, second_frame + 40, &[0x5a; 16]);
        }
        drop(log);
        let recovered = PartitionLog::recover_live_sealed(
            &temp.path().join("stream"),
            &config,
            metrics(),
            || Ok(()),
        )
        .unwrap();
        assert_eq!(recovered.recovery_found_hole(), damaged);
        assert_eq!(recovered.receipt_count(), if damaged { 1 } else { 3 });
    }
}

/// An I/O error while probing a later fragment leaves continuity unknown: recovery
/// fails instead of reporting no hole. The hook replaces the result of each probe
/// read (open, header, body) with EIO, so the production classifier decides; without
/// the fault the same bytes recover with the hole.
#[test]
fn leased_recovery_probe_io_error_fails_instead_of_reading_as_clean() {
    use crate::distributed::storage::wal_replay::{RecoveryRead, inject_read_fault};
    for read in [
        RecoveryRead::ProbeOpen,
        RecoveryRead::ProbeHeader,
        RecoveryRead::ProbeBody,
    ] {
        let (temp, config, probe) = two_fragment_stream(true);
        let path = temp.path().join("stream");
        inject_read_fault(read, probe);
        assert_recovery_fails_with_eio(&path, &config, &format!("{read:?}"));
        let recovered =
            PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(())).unwrap();
        assert!(recovered.recovery_found_hole(), "{read:?}");
        assert_eq!(recovered.receipt_count(), 1);
    }
}

/// An I/O error on the main scan's header read at a skip marker fails recovery. It
/// must not fall through to a decode that reads the marker as an invalid frame
/// and reports the end of the WAL.
#[test]
fn leased_recovery_scan_header_io_error_at_a_skip_marker_fails() {
    use crate::distributed::storage::wal_replay::{RecoveryRead, inject_read_fault};
    let (temp, config, _) = two_fragment_stream(false);
    let path = temp.path().join("stream");
    inject_read_fault(RecoveryRead::ScanHeader, 4096);
    assert_recovery_fails_with_eio(&path, &config, "ScanHeader at the skip marker");
    let recovered =
        PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(())).unwrap();
    assert!(!recovered.recovery_found_hole());
    assert_eq!(recovered.receipt_count(), 3);
}

#[test]
fn leased_seal_adopts_and_persists_complete_frames_after_revocation() {
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    write(&extent, 0, &frame);
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
    assert_eq!(log.receipt_count(), 1);
    assert_eq!(log.synced_frontier(), frame.len() as u64);
    drop(log);
    let recovered =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Ok(())
        })
        .unwrap();
    assert_eq!(recovered.receipt_count(), 1);
}

#[test]
fn leased_metadata_pressure_finishes_declared_range() {
    let temp = tempdir::TempDir::new("live-lease-pressure").unwrap();
    let mut config = live_config();
    config.max_batches = 2;
    config.fragment_bytes = 16 * 1024;
    config.wal_file_bytes = 32 * 1024;
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    for n in 0..4 {
        let (_, frame) = encoded(&config, vec![batch(&config, n)], end);
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }
    let synced_before = log.synced_frontier();
    let adopted = log
        .adopt_live_extent(authority(&config), extent.token, end, false)
        .unwrap()
        .0;
    assert_eq!(adopted.receipt_count, 4);
    assert_eq!(adopted.adopted_end, end);
    // OnDisk history persisted a pressure spill (synced ≥ 8192); WAL-replay
    // history (the only mode) adopts the whole range without a spill.
    assert_eq!(log.synced_frontier(), synced_before);
    assert_eq!(log.receipt_count(), 4);
}

#[test]
fn leased_namespace_and_witness_are_durable_before_export_authority() {
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    // Inspection is the power-loss ordering oracle: a process crash alone
    // cannot simulate loss of an unsynced directory entry or file witness.
    assert_eq!(
        log.state.lock().namespace_synced_file.unwrap().as_u64(),
        extent.segment.file_index
    );
    assert_eq!(log.stats().namespace_syncs, 1);
    assert_eq!(log.stats().inventory_witnesses, 1);
    assert_eq!(log.synced_frontier(), 0);
    assert_eq!(log.receipt_count(), 0);
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], extent.start);
    let file = OpenOptions::new()
        .write(true)
        .open(&extent.segment.path)
        .unwrap();
    file.write_all_at(&frame, extent.start % extent.segment.bytes)
        .unwrap();
    file.sync_data().unwrap();
    drop(file);
    drop(log);
    let path = temp.path().join("stream");
    let recovered =
        PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(())).unwrap();
    assert_eq!(recovered.receipt_count(), 1);
    assert!(matches!(
        recovered.lease_live_extent(authority(&config)),
        Err(StorageError::Sealed)
    ));
    assert!(PartitionLog::create_live(&path, config, &shape(), metrics()).is_err());
}

#[test]
fn leased_namespace_or_witness_failure_never_grants_an_extent() {
    for witness in [false, true] {
        let (_temp, config, log) = fixture();
        if witness {
            log.fail_next_inventory_witness(false);
        } else {
            log.fail_next_namespace_persist();
        }
        assert!(matches!(
            log.lease_live_extent(authority(&config)),
            Err(StorageError::Unknown(_))
        ));
        assert!(matches!(log.state.lock().poison, Some(WriterPoison::Fatal)));
        assert_eq!(log.receipt_count(), 0);
        assert!(matches!(
            log.lease_live_extent(authority(&config)),
            Err(StorageError::Poisoned)
        ));
    }
}

#[test]
fn leased_recovery_refuses_uncertain_revocation_before_opening_wal() {
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], extent.start);
    write(&extent, extent.start, &frame);
    drop(log);
    let result =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Err(StorageError::Invalid("uncertain target drain"))
        });
    assert!(matches!(
        result,
        Err(StorageError::Invalid("uncertain target drain"))
    ));
    // A failed revocation did not adopt or seal any bytes.
    assert!(!temp.path().join("stream").join(SEAL).exists());
    let recovered =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Ok(())
        })
        .unwrap();
    assert_eq!(recovered.receipt_count(), 1);
}

#[test]
fn leased_namespace_persistence_exposes_no_transient_poison_and_preserves_terminal_poison() {
    for terminal in [false, true] {
        let (_temp, config, log) = fixture();
        let log = Arc::new(log);
        let (entered, resume) = log.pause_next_persist();
        let worker = log.clone();
        let lease = std::thread::spawn(move || worker.lease_live_extent(authority(&config)));
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        // The syncer validates state before acquiring persistence ownership.
        // A temporarily marked Fatal here would permanently fail its frontier.
        assert!(log.state.lock().poison.is_none());
        assert_eq!(log.persist_appended().unwrap(), 0);
        if terminal {
            log.poison_writer();
        }
        resume.send(()).unwrap();
        let result = lease.join().unwrap();
        if terminal {
            assert!(matches!(result, Err(StorageError::Poisoned)));
            assert!(matches!(log.state.lock().poison, Some(WriterPoison::Fatal)));
        } else {
            assert!(result.is_ok());
            assert!(log.state.lock().poison.is_none());
        }
    }
}

#[test]
fn leased_large_fragment_skip_does_not_charge_an_unadoptable_gap_as_metadata_pressure() {
    {
        let temp = tempdir::TempDir::new("live-lease-large-skip").unwrap();
        let mut config = live_config();
        config.fragment_bytes = 128 * 1024 * 1024;
        config.wal_file_bytes = 2 * config.fragment_bytes;
        let path = temp.path().join("stream");
        let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
        let first = log.lease_live_extent(authority(&config)).unwrap().0;
        let (_, frame) = encoded(&config, vec![batch(&config, 0)], first.start);
        write(&first, first.start, &frame);
        let first_end = first.start + frame.len() as u64;
        skip(&first, first_end);
        log.adopt_live_extent(authority(&config), first.token, first_end, false)
            .unwrap();
        log.adopt_live_extent(authority(&config), first.token, first_end, true)
            .unwrap();
        let next = log.lease_live_extent(authority(&config)).unwrap().0;
        assert_eq!(next.start, first.end);
        assert_eq!(next.start, 128 * 1024 * 1024);
        let mut end = next.start;
        for n in 1..=2 {
            let (_, frame) = encoded(&config, vec![batch(&config, n)], end);
            write(&next, end, &frame);
            end += frame.len() as u64;
            let adoption = log
                .adopt_live_extent(authority(&config), next.token, end, false)
                .unwrap()
                .0;
            assert_eq!(adoption.adopted_end, end);
            assert_eq!(adoption.receipt_count, n);
            assert!(log.state.lock().poison.is_none());
        }
        // Once the bridging frame exists, subsequent pressure can root it.
        assert_eq!(log.receipt_count(), 3);
        log.persist_appended().unwrap();
        drop(log);
        let recovered =
            PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(())).unwrap();
        assert_eq!(recovered.receipt_count(), 3);
    }
}

#[test]
fn leased_bytes_changed_after_the_round_read_never_publish_a_different_tail_crc() {
    for declared in [false, true] {
        let (temp, config, log) = fixture();
        let log = Arc::new(log);
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
        let through = frame.len() as u64;
        let mut unfinished = frame.clone();
        unfinished[4] ^= 1;
        write(&extent, 0, &unfinished);
        let (entered, resume) = log.pause_live(LivePausePoint::RoundRead);
        let worker = log.clone();
        let token = extent.token;
        let auth = authority(&config);
        let scan = std::thread::spawn(move || {
            if declared {
                worker
                    .adopt_live_extent(auth, token, through, false)
                    .map(|_| ())
            } else {
                worker.self_adopt_live_extent()
            }
        });
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        write(&extent, 0, &frame);
        resume.send(()).unwrap();
        let result = scan.join().unwrap();
        assert_eq!(log.receipt_count(), 0);
        assert_eq!(log.appended_frontier(), 0);
        if declared {
            assert!(matches!(result, Err(StorageError::IncompleteLiveFrame)));
        } else {
            result.unwrap();
            assert!(log.state.lock().poison.is_none());
            log.self_adopt_live_extent().unwrap();
            log.persist_appended().unwrap();
            let tail = log.state.lock().live_tail.unwrap();
            assert_eq!(
                tail.crc,
                u32::from_be_bytes(frame[4..8].try_into().unwrap())
            );
        }
        drop(log);
        let recovered = PartitionLog::recover_live_sealed(
            &temp.path().join("stream"),
            &config,
            metrics(),
            || Ok(()),
        )
        .unwrap();
        assert_eq!(recovered.receipt_count(), 1);
    }
}

#[test]
fn leased_stale_opportunistic_scan_tolerates_close_and_two_rollovers() {
    for rollovers in 0..=2 {
        let (_temp, config, log) = fixture();
        let log = Arc::new(log);
        let frontier = log.attach_frontier(&DurabilityConfig::default()).unwrap();
        let first = log.lease_live_extent(authority(&config)).unwrap().0;
        let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
        let through = frame.len() as u64;
        write(&first, 0, &frame);
        log.adopt_live_extent(authority(&config), first.token, through, false)
            .unwrap();
        skip(&first, through);
        let (entered, resume) = log.pause_live(LivePausePoint::ScanSnapshot);
        let worker = log.clone();
        let scan = std::thread::spawn(move || worker.sync_for_frontier());
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        log.adopt_live_extent(authority(&config), first.token, through, true)
            .unwrap();
        for _ in 0..rollovers {
            let next = log.lease_live_extent(authority(&config)).unwrap().0;
            skip(&next, next.start);
            log.adopt_live_extent(authority(&config), next.token, next.start, true)
                .unwrap();
        }
        if rollovers != 0 {
            log.lease_live_extent(authority(&config)).unwrap();
        }
        resume.send(()).unwrap();
        scan.join().unwrap().unwrap();
        assert!(frontier.request_sync().is_ok());
        assert!(log.state.lock().poison.is_none());
        assert_eq!(log.synced_frontier(), through);
    }
}

#[test]
fn leased_whole_batch_reads_keep_the_synchronous_owner_barrier() {
    let (_temp, config, log) = fixture();
    log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (group, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let receipt = expected(&config, &group, 0, frame.len())[0];
    write(&extent, 0, &frame);

    assert_eq!(log.read_batch(receipt).unwrap().id(), receipt.id());

    log.persist_appended().unwrap();
    assert_eq!(log.read_batch(receipt).unwrap().id(), receipt.id());
}

#[test]
fn leased_large_close_releases_state_and_excludes_other_extent_mutations() {
    let temp = tempdir::TempDir::new("live-close-unlocked").unwrap();
    let mut config = live_config();
    config.fragment_bytes = 128 * 1024 * 1024;
    config.wal_file_bytes = 2 * config.fragment_bytes;
    let log = Arc::new(
        PartitionLog::create_live(
            &temp.path().join("stream"),
            config.clone(),
            &shape(),
            metrics(),
        )
        .unwrap(),
    );
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let through = frame.len() as u64;
    write(&extent, 0, &frame);
    skip(&extent, through);
    log.adopt_live_extent(authority(&config), extent.token, through, false)
        .unwrap();
    let (entered, resume) = log.pause_live(LivePausePoint::CloseSuffix);
    let worker = log.clone();
    let auth = authority(&config);
    let token = extent.token;
    let close = std::thread::spawn(move || worker.adopt_live_extent(auth, token, through, true));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    // Capacity one; the stats reader owns the send and closes it on exit.
    let (sent, received) = std::sync::mpsc::sync_channel(1);
    let reader = log.clone();
    let stats = std::thread::spawn(move || sent.send(reader.stats().appended_groups).unwrap());
    assert_eq!(received.recv_timeout(PROGRESS_CAP).unwrap(), 1);
    stats.join().unwrap();
    assert!(matches!(
        log.lease_live_extent(authority(&config)),
        Err(StorageError::Invalid(_))
    ));
    assert!(matches!(
        log.adopt_live_extent(authority(&config), token, 8192, false),
        Err(StorageError::LiveCloseInProgress)
    ));
    assert!(matches!(
        log.adopt_live_extent(authority(&config), token, through, true),
        Err(StorageError::LiveCloseInProgress)
    ));
    log.self_adopt_live_extent().unwrap();
    assert!(log.state.lock().poison.is_none());
    resume.send(()).unwrap();
    assert!(close.join().unwrap().unwrap().0.closed);
    assert_eq!(
        log.lease_live_extent(authority(&config)).unwrap().0.start,
        extent.end
    );
}

#[test]
fn leased_close_rejects_a_valid_unadopted_frame_at_the_marker_cursor() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, first) = encoded(&config, vec![batch(&config, 0)], 0);
    write(&extent, 0, &first);
    // A frame where the close marker belongs: the next page boundary.
    let (_, second) = encoded(&config, vec![batch(&config, 1)], 4096);
    write(&extent, 4096, &second);
    let through = first.len() as u64;
    assert!(matches!(
        log.adopt_live_extent(authority(&config), extent.token, through, true),
        Err(StorageError::IncompleteLiveFrame)
    ));
    assert_eq!(log.receipt_count(), 1);
    assert_eq!(log.persist_appended().unwrap(), through);
}

#[test]
fn leased_crash_after_reference_publication_recovers_the_same_complete_prefix() {
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (group, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let receipts = expected(&config, &group, 0, frame.len());
    write(&extent, 0, &frame);
    // Release publishes the one-shot crash injection to the adopting thread;
    // its AcqRel swap consumes this flag once before frontier publication.
    log.fail_after_live_publish.store(true, Ordering::Release);
    assert!(matches!(
        log.adopt_live_extent(authority(&config), extent.token, frame.len() as u64, false),
        Err(StorageError::Unknown(_))
    ));
    assert_eq!(log.receipt_count(), 1);
    assert_eq!(log.appended_frontier(), 0);
    drop(log);
    let recovered =
        PartitionLog::recover_live_sealed(&temp.path().join("stream"), &config, metrics(), || {
            Ok(())
        })
        .unwrap();
    assert_eq!(recovered.receipt_page(0, 1).unwrap(), receipts);
}

#[test]
fn leased_concurrent_reader_and_control_match_independent_canonical_receipt_digest() {
    for _ in 0..8 {
        let (_temp, config, log) = fixture();
        let log = Arc::new(log);
        log.attach_frontier(&DurabilityConfig::default()).unwrap();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let mut receipts = Vec::new();
        let mut crcs = Vec::new();
        let mut reference = None;
        let mut end = 0;
        for n in 0..3 {
            let (group, frame) = encoded(&config, vec![batch(&config, n)], end);
            write(&extent, end, &frame);
            crcs.push(frame_crc(&frame));
            let receipt = expected(&config, &group, end, frame.len())[0];
            end += frame.len() as u64;
            reference = Some(
                group.batches()[0]
                    .record_reference(receipt.address(), 0)
                    .unwrap(),
            );
            receipts.push(receipt);
        }
        let mut independent = 0;
        for crc in crcs {
            // The chain recomputed here, not by the production function.
            let mut hash = crc32fast::Hasher::new_with_initial(independent);
            hash.update(&crc.to_le_bytes());
            independent = hash.finalize();
        }
        let barrier = std::sync::Barrier::new(3);
        std::thread::scope(|scope| {
            let read = scope.spawn(|| {
                barrier.wait();
                log.read_record(&reference.unwrap())
            });
            let adopt = scope.spawn(|| {
                barrier.wait();
                log.adopt_live_extent(authority(&config), extent.token, end, false)
            });
            barrier.wait();
            read.join().unwrap().unwrap();
            let adoption = adopt.join().unwrap().unwrap().0;
            assert_eq!(adoption.receipt_count, 3);
            assert_eq!(adoption.receipt_digest, independent);
        });
        assert_eq!(log.receipt_count(), 3);
        assert_eq!(log.receipt_page(0, 3).unwrap(), receipts);
    }
}

#[test]
fn leased_seal_and_flush_scan_past_a_concurrent_adopter() {
    for operation in 0..2 {
        let (temp, config, log) = fixture();
        let log = Arc::new(log);
        log.attach_frontier(&DurabilityConfig::default()).unwrap();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let mut reference = None;
        let mut end = 0;
        for n in 0..2 {
            let (group, frame) = encoded(&config, vec![batch(&config, n)], end);
            write(&extent, end, &frame);
            let receipt = expected(&config, &group, end, frame.len())[0];
            end += frame.len() as u64;
            reference = Some(
                group.batches()[0]
                    .record_reference(receipt.address(), 0)
                    .unwrap(),
            );
        }
        let (snapshot, resume_snapshot) = log.pause_live(LivePausePoint::ScanSnapshot);
        let target = log.clone();
        let auth = authority(&config);
        let complete = std::thread::spawn(move || match operation {
            0 => target.seal_live_epoch(auth, || Ok(())),
            _ => target.persist_appended().map(|_| ()),
        });
        snapshot.recv_timeout(PROGRESS_CAP).unwrap();
        let (between, resume_reader) = log.pause_live(LivePausePoint::AfterFrame);
        let reader = log.clone();
        let read = std::thread::spawn(move || reader.read_record(&reference.unwrap()));
        between.recv_timeout(PROGRESS_CAP).unwrap();
        // The hook runs after the completed round releases its gate.
        assert_eq!(log.appended_frontier(), end);
        resume_snapshot.send(()).unwrap();
        let result = complete.join().unwrap();
        result.unwrap();
        assert_eq!(log.receipt_count(), 2);
        assert_eq!(log.appended_frontier(), end);
        assert_eq!(log.synced_frontier(), end);
        resume_reader.send(()).unwrap();
        read.join().unwrap().unwrap();
        drop(log);
        let recovered = PartitionLog::recover_live_sealed(
            &temp.path().join("stream"),
            &config,
            metrics(),
            || Ok(()),
        )
        .unwrap();
        assert_eq!(recovered.receipt_count(), 2);
    }
}

#[test]
fn leased_seal_refuses_an_unlocked_close_without_poisoning_it() {
    let (_temp, config, log) = fixture();
    let log = Arc::new(log);
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let through = frame.len() as u64;
    write(&extent, 0, &frame);
    skip(&extent, through);
    let (entered, resume) = log.pause_live(LivePausePoint::CloseSuffix);
    let closer = log.clone();
    let auth = authority(&config);
    let token = extent.token;
    let close = std::thread::spawn(move || closer.adopt_live_extent(auth, token, through, true));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(matches!(
        log.seal_live_epoch(authority(&config), || {
            panic!("revocation must not run while close owns the extent")
        }),
        Err(StorageError::Invalid("live extent is closing"))
    ));
    assert!(log.state.lock().poison.is_none());
    assert!(!log.state.lock().is_sealing());
    resume.send(()).unwrap();
    assert!(close.join().unwrap().unwrap().0.closed);
    log.persist_appended().unwrap();
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
}

/// A close this owner is still executing is a typed, retryable refusal, not a
/// poisoned stream: the second request changes nothing, a probe at the frontier
/// is still answered, and a retry after the close completed returns its summary.
#[test]
fn leased_close_in_progress_is_typed_and_retryable() {
    let (_temp, config, log) = fixture();
    let log = Arc::new(log);
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let through = frame.len() as u64;
    write(&extent, 0, &frame);
    skip(&extent, through);
    log.adopt_live_extent(authority(&config), extent.token, through, false)
        .unwrap();
    let (entered, resume) = log.pause_live(LivePausePoint::CloseSuffix);
    let worker = log.clone();
    let auth = authority(&config);
    let token = extent.token;
    let close = std::thread::spawn(move || worker.adopt_live_extent(auth, token, through, true));
    entered
        .recv_timeout(PROGRESS_CAP)
        .expect("the close reached its suffix scan");
    // The close dropped the state lock: its frontier is readable, its outcome is
    // not. Both a repeated close and a probe past the frontier are the same
    // typed refusal, and neither poisons the stream.
    assert!(matches!(
        log.adopt_live_extent(authority(&config), token, through, true),
        Err(StorageError::LiveCloseInProgress)
    ));
    assert!(matches!(
        log.adopt_live_extent(authority(&config), token, 8192, false),
        Err(StorageError::LiveCloseInProgress)
    ));
    let summary = log
        .adopt_live_extent(authority(&config), token, through, false)
        .unwrap()
        .0;
    assert_eq!(
        summary.adopted_end, through,
        "the frontier is still readable"
    );
    assert!(!summary.closed, "the close has not finished");
    assert!(
        log.state.lock().poison.is_none(),
        "an in-progress close is not a poison"
    );
    resume.send(()).unwrap();
    let closed = close.join().unwrap().unwrap().0;
    assert!(closed.closed);
    // A coordinator whose reply was lost retries the close and is answered from
    // the closed summary.
    let retried = log
        .adopt_live_extent(authority(&config), token, through, true)
        .unwrap()
        .0;
    assert!(retried.closed, "the retry reads the completed close");
    assert_eq!(retried.adopted_end, through);
    assert!(
        log.state.lock().poison.is_none(),
        "the retried close changes nothing"
    );
}

/// A repeated prelease is answered with the reservation it already holds, and
/// only when the request names that same grant: `after` is still the open
/// extent, under this request's fenced epoch and generation. The repeat is
/// read-only: it takes no allocation and grants nothing.
#[test]
fn leased_repeated_prelease_answers_only_the_same_reservation() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap().0;
    let after = first.token;
    let (reserved, profile) = log
        .prelease_live_extent(authority(&config), after)
        .expect("the owner reserves the successor");
    assert_eq!(
        reserved.start, first.end,
        "the reservation continues the open extent"
    );
    let position = log.state.lock().writer.as_ref().unwrap().position();
    let (again, same) = log
        .repeated_prelease(authority(&config), after)
        .expect("the repeated prelease names its own reservation");
    assert_eq!(again, reserved, "the repeat answers the same extent");
    assert_eq!(
        (same.reserve_ns, same.namespace_sync_ns),
        (profile.reserve_ns, profile.namespace_sync_ns),
        "the repeat answers the same timings"
    );
    assert_eq!(
        log.state.lock().writer.as_ref().unwrap().position(),
        position,
        "the repeat allocates nothing"
    );
    assert_eq!(
        log.state
            .lock()
            .next_live_extent
            .as_ref()
            .map(|next| next.extent.token),
        Some(reserved.token),
        "the repeat grants no second reservation"
    );
    // A different `after` is not this reservation, and the ordinary path refuses.
    assert!(
        log.repeated_prelease(authority(&config), reserved.token)
            .is_none(),
        "another after names no reservation"
    );
    assert!(matches!(
        log.prelease_live_extent(authority(&config), reserved.token),
        Err(StorageError::Invalid(
            "prelease requires the open live extent"
        ))
    ));
    // A reservation made under another generation is not this grant.
    log.state
        .lock()
        .next_live_extent
        .as_mut()
        .expect("the reservation exists")
        .extent
        .segment
        .generation += 1;
    assert!(
        log.repeated_prelease(authority(&config), after).is_none(),
        "another generation names no reservation"
    );
    assert!(matches!(
        log.prelease_live_extent(authority(&config), after),
        Err(StorageError::Invalid("live extent already preleased"))
    ));
}

/// Native geometry (`native_default`): one 128 MiB fragment per leased extent
/// and 10 GiB owner WAL files. A 32 x 64 KiB put batch frame is about 2 MiB, so
/// one extent holds tens of frames and several fit before any switch.
fn native_geometry() -> PartitionConfig {
    let mut config = live_config();
    config.batch_limits = BatchLimits {
        max_operations: 32,
        max_encoded_bytes: 2_200_000,
    };
    config.group_limits = GroupLimits {
        max_batches: 1,
        // The group carries its member's CRC header and alignment bytes.
        max_encoded_bytes: 2_210_000,
    };
    config.fragment_bytes = 128 * 1024 * 1024;
    config.wal_file_bytes = 10 * 1024 * 1024 * 1024;
    config
}

/// One frame of a 32 x 64 KiB `put_batch`: the campaign's write unit.
fn batch_64k(config: &PartitionConfig, sequence: u64) -> CompleteBatch {
    let mutations = (0..32)
        .map(|slot| Mutation::Put {
            keyspace: KeySpace(0),
            key: u32::try_from(slot)
                .expect("32 slots fit u32")
                .to_be_bytes()
                .to_vec()
                .into(),
            value: vec![sequence as u8; 64 * 1024].into(),
        })
        .collect();
    CompleteBatch::new(
        &shape(),
        id_for(config, sequence),
        BatchVersion {
            epoch: config.inventory.epoch,
            sequence,
        },
        mutations,
        config.batch_limits,
    )
    .expect("the 32 x 64 KiB batch fits its limits")
}

#[test]
fn leased_native_geometry_adopts_several_64k_batch_frames_in_one_extent() {
    let temp = tempdir::TempDir::new("live-native-geometry").unwrap();
    let config = native_geometry();
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    assert_eq!(
        extent.end - extent.start,
        config.fragment_bytes,
        "a fresh extent is one whole native fragment"
    );
    let (_, frame) = encoded(&config, vec![batch_64k(&config, 0)], 0);
    let frame_bytes = frame.len() as u64;
    assert!(
        (2 * 1024 * 1024..3 * 1024 * 1024).contains(&frame_bytes),
        "one 32 x 64 KiB frame is about 2 MiB, got {frame_bytes}"
    );
    assert!(
        config.fragment_bytes / frame_bytes >= 60,
        "a native fragment holds {frame_bytes}-byte frames, got {}",
        config.fragment_bytes / frame_bytes
    );
    for sequence in 0..3 {
        let at = sequence * frame_bytes;
        let (_, frame) = encoded(&config, vec![batch_64k(&config, sequence)], at);
        assert_eq!(frame.len() as u64, frame_bytes);
        write(&extent, at, &frame);
    }
    let through = 3 * frame_bytes;
    let (adoption, _) = log
        .adopt_live_extent(authority(&config), extent.token, through, false)
        .unwrap();
    assert_eq!(
        adoption.adopted_end, through,
        "three frames stay in one extent"
    );
    assert_eq!(adoption.receipt_count, 3);
    assert!(log.state.lock().poison.is_none());
    // The close after the last frame scans the remaining ~122 MiB tail.
    skip(&extent, through);
    let (closed, profile) = log
        .adopt_live_extent(authority(&config), extent.token, through, true)
        .unwrap();
    assert!(closed.closed);
    assert_eq!(profile.close_scan_bytes, extent.end - through);
    let next = log.lease_live_extent(authority(&config)).unwrap().0;
    assert_eq!(
        next.start, extent.end,
        "the switch lands at the fragment end"
    );
}

#[test]
fn leased_native_geometry_close_rejects_a_crash_style_tail() {
    for damage in ["partial_frame", "deep_byte"] {
        let temp = tempdir::TempDir::new("live-native-crash-tail").unwrap();
        let config = native_geometry();
        let log = PartitionLog::create_live(
            &temp.path().join("stream"),
            config.clone(),
            &shape(),
            metrics(),
        )
        .unwrap();
        let extent = log.lease_live_extent(authority(&config)).unwrap().0;
        let frame_bytes = encoded(&config, vec![batch_64k(&config, 0)], 0).1.len() as u64;
        for sequence in 0..2 {
            let at = sequence * frame_bytes;
            let (_, frame) = encoded(&config, vec![batch_64k(&config, sequence)], at);
            write(&extent, at, &frame);
        }
        let through = 2 * frame_bytes;
        if damage == "partial_frame" {
            // A crash lands mid-frame: no marker, and the next frame header
            // already sits in the page cache.
            let (_, torn) = encoded(&config, vec![batch_64k(&config, 2)], through);
            write(&extent, through, &torn[..8192]);
        } else {
            // The marker is present, but a stray byte lies far into the tail.
            skip(&extent, through);
            write(&extent, through + 64 * 1024 * 1024, &[1]);
        }
        let result = log.adopt_live_extent(authority(&config), extent.token, through, true);
        assert!(
            matches!(&result, Err(StorageError::IncompleteLiveFrame)),
            "{damage}: the close must refuse a nonzero tail, got {:?}",
            result.as_ref().err()
        );
        assert_eq!(log.receipt_count(), 2, "{damage}");
        assert!(
            matches!(
                log.state.lock().poison,
                Some(WriterPoison::IncompleteLiveFrame)
            ),
            "{damage}"
        );
    }
}

#[test]
fn repeated_prelease_waits_for_the_namespace_witness() {
    for fail_witness in [false, true] {
        let (_temp, config, log) = fixture();
        let log = std::sync::Arc::new(log);
        let auth = authority(&config);
        let first = log.lease_live_extent(auth).unwrap().0;
        close_for_preparation(&log, &config, &first, 0);
        let current = log.lease_live_extent(auth).unwrap().0;
        assert_eq!(current.start, config.fragment_bytes);
        assert_eq!(current.end, config.wal_file_bytes);
        let (syncing, release_sync) = log.pause_next_persist();
        if fail_witness {
            log.fail_next_inventory_witness(false);
        }
        let owner = log.clone();
        let (first_tx, first_rx) = std::sync::mpsc::sync_channel(1);
        let first_thread = std::thread::spawn(move || {
            first_tx
                .send(owner.prelease_live_extent_or_repeated(auth, current.token))
                .unwrap();
        });
        syncing
            .recv_timeout(PROGRESS_CAP)
            .expect("the first prelease reaches its namespace sync");
        let (waiting, release_wait) = log.pause_live(LivePausePoint::LeaseWaitingForPersistence);
        let owner = log.clone();
        let (second_tx, second_rx) = std::sync::mpsc::sync_channel(1);
        let second_thread = std::thread::spawn(move || {
            second_tx
                .send(owner.prelease_live_extent_or_repeated(auth, current.token))
                .unwrap();
        });
        waiting
            .recv_timeout(PROGRESS_CAP)
            .expect("the repeated prelease waits for the namespace witness");
        assert!(
            matches!(
                second_rx.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ),
            "the repeat must not return before the namespace witness is durable, fail={fail_witness}"
        );
        release_wait.send(()).unwrap();
        release_sync.send(()).unwrap();
        let first = first_rx
            .recv_timeout(PROGRESS_CAP)
            .expect("the first prelease finishes");
        let second = second_rx
            .recv_timeout(PROGRESS_CAP)
            .expect("the repeated prelease finishes");
        first_thread.join().unwrap();
        second_thread.join().unwrap();
        if fail_witness {
            assert!(matches!(first, Err(StorageError::Unknown(_))));
            assert!(matches!(second, Err(StorageError::Poisoned)));
        } else {
            let (first, _first_profile, first_granted) =
                first.expect("the first prelease succeeds");
            let (second, _second_profile, second_granted) = second.expect("the repeat succeeds");
            assert!(first_granted, "the first request creates the reservation");
            assert!(!second_granted, "the repeat answers that reservation");
            assert_eq!(first, second, "both requests receive the same extent");
        }
    }
}

#[test]
fn repeated_prelease_waits_during_unlocked_preparation() {
    let (_temp, config, log) = fixture();
    let log = std::sync::Arc::new(log);
    let auth = authority(&config);
    let first = log.lease_live_extent(auth).unwrap().0;
    close_for_preparation(&log, &config, &first, 0);
    let current = log.lease_live_extent(auth).unwrap().0;
    let (preparing, release_preparing) = log.pause_live(LivePausePoint::LeasePreparingFile);
    let owner = log.clone();
    let (first_tx, first_rx) = std::sync::mpsc::sync_channel(1);
    let first_thread = std::thread::spawn(move || {
        first_tx
            .send(owner.prelease_live_extent_or_repeated(auth, current.token))
            .unwrap();
    });
    preparing
        .recv_timeout(PROGRESS_CAP)
        .expect("the first prelease enters the unlocked preparation");
    let (waiting, release_wait) = log.pause_live(LivePausePoint::LeaseWaitingForPersistence);
    let owner = log.clone();
    let (second_tx, second_rx) = std::sync::mpsc::sync_channel(1);
    let second_thread = std::thread::spawn(move || {
        second_tx
            .send(owner.prelease_live_extent_or_repeated(auth, current.token))
            .unwrap();
    });
    waiting
        .recv_timeout(PROGRESS_CAP)
        .expect("the repeated prelease waits behind the preparation");
    assert!(
        matches!(
            second_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ),
        "the repeat must not return during unlocked preparation"
    );
    release_wait.send(()).unwrap();
    release_preparing.send(()).unwrap();
    let first = first_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the first prelease finishes")
        .expect("the first prelease succeeds");
    let second = second_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the repeated prelease finishes")
        .expect("the repeated prelease succeeds");
    first_thread.join().unwrap();
    second_thread.join().unwrap();
    assert!(first.2, "the first request creates the reservation");
    assert!(!second.2, "the repeat answers that reservation");
    assert_eq!(first.0, second.0, "both requests receive the same extent");
}

/// The namespace witness of the next file is durable but the mapper has not
/// published that file, so the first request prepares it without the state lock.
/// The second request arrives after the mapper is ready and reserves the
/// successor first; the first request must answer that reservation.
#[test]
fn repeated_prelease_answers_a_successor_prepared_during_the_first_preparation() {
    let (_temp, config, log) = fixture();
    let log = std::sync::Arc::new(log);
    let auth = authority(&config);
    let first = log.lease_live_extent(auth).unwrap().0;
    close_for_preparation(&log, &config, &first, 0);
    let current = log.lease_live_extent(auth).unwrap().0;
    log.state.lock().namespace_synced_file = Some(crate::wal::position::WalFileId::from_u64(1));
    let (preparing, release_preparing) = log.pause_live(LivePausePoint::LeasePreparingFile);
    let owner = log.clone();
    let (first_tx, first_rx) = std::sync::mpsc::sync_channel(1);
    let first_thread = std::thread::spawn(move || {
        first_tx
            .send(owner.prelease_live_extent_or_repeated(auth, current.token))
            .unwrap();
    });
    preparing
        .recv_timeout(PROGRESS_CAP)
        .expect("the first prelease enters the unlocked preparation");
    let preparer = log
        .state
        .lock()
        .writer
        .as_ref()
        .expect("an open writer")
        .external_file_preparer();
    preparer
        .ensure(crate::wal::position::WalFileId::from_u64(1))
        .unwrap();
    let (second, _profile, second_granted) = log
        .prelease_live_extent_or_repeated(auth, current.token)
        .expect("the second prelease reserves the ready successor");
    assert!(second_granted, "the second request creates the reservation");
    release_preparing.send(()).unwrap();
    let (first, _profile, first_granted) = first_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the first prelease finishes")
        .expect("the first prelease answers the existing reservation");
    first_thread.join().unwrap();
    assert!(!first_granted, "the first request answers the reservation");
    assert_eq!(first, second, "both requests receive the same extent");
}
