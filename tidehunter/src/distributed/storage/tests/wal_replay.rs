use super::*;

fn create(path: &Path, config: &PartitionConfig) -> PartitionLog {
    PartitionLog::create_live(path, config.clone(), &shape(), metrics()).unwrap()
}

fn recover(path: &Path, config: &PartitionConfig) -> Result<PartitionLog, StorageError> {
    PartitionLog::recover_live_sealed(path, config, metrics(), || Ok(()))
}

fn window_config() -> PartitionConfig {
    let mut config = live_config();
    config.fragment_bytes = 64 * 1024;
    config.wal_file_bytes = 1024 * 1024;
    config
}

fn no_history(path: &Path) {
    assert!(path.join("partition-wal-root-v1").is_file());
    assert!(!path.join("storage-history-v2").exists());
    assert!(!path.join("storage-history-root-v2").exists());
}

#[test]
fn wal_replay_window_evicts_oldest_and_keeps_recent_retries() {
    let temp = tempdir::TempDir::new("wal-window").unwrap();
    let config = window_config();
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    for n in 0..=4096 {
        append_live_fixture(&log, &config, n);
    }
    assert_eq!(
        log.lookup_version(batch(&config, 0).version()).unwrap(),
        None
    );
    for n in 1..=4096 {
        let found = log.lookup_version(batch(&config, n).version()).unwrap();
        assert_eq!(
            found.map(|receipt| receipt.id()),
            Some(id_for(&config, n)),
            "batch {n} is inside the window"
        );
    }
    assert_eq!(log.receipt_count(), 4097);
    assert!(matches!(
        log.receipt_page(0, 1),
        Err(StorageError::Invalid(
            "receipt ordinal outside the replay window"
        ))
    ));
    assert_eq!(log.receipt_page(1, 1).unwrap()[0].id(), id_for(&config, 1));
    no_history(&path);
}

#[test]
fn wal_replay_restart_rebuilds_window_and_end_from_root_position() {
    let temp = tempdir::TempDir::new("wal-position-restart").unwrap();
    let config = live_config();
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    // Enough frames to leave the first fragment.
    for n in 0..40 {
        append_live_fixture(&log, &config, n);
    }
    let cut = log.appended_frontier();
    assert_eq!(log.persist_wal_through(cut).unwrap(), cut);
    let scan_from = log.state.lock().wal_root.as_ref().unwrap().scan_from;
    assert!(scan_from > 0);
    let tail = (40..48)
        .map(|n| append_live_fixture(&log, &config, n))
        .collect::<Vec<_>>();
    let end = log.appended_frontier();
    log.wal.persist_registered_files().unwrap();
    drop(log);
    let log = recover(&path, &config).unwrap();
    assert_eq!(log.state.lock().appended_end, end);
    for receipt in tail {
        assert_eq!(log.lookup(receipt.id()).unwrap(), Some(receipt));
    }
    assert_eq!(
        log.state.lock().wal_root.as_ref().unwrap().scan_from,
        scan_from
    );
    no_history(&path);
}

#[test]
fn wal_replay_restart_stops_at_torn_tail_beyond_position_and_fails_below_it() {
    for corrupt_synced in [false, true] {
        let temp = tempdir::TempDir::new("wal-torn-tail").unwrap();
        let config = live_config();
        let path = temp.path().join("stream");
        let log = create(&path, &config);
        for n in 0..12 {
            append_live_fixture(&log, &config, n);
        }
        log.persist_wal_through(log.appended_frontier()).unwrap();
        let synced_start = log.state.lock().wal_root.as_ref().unwrap().scan_from;
        let last = append_live_fixture(&log, &config, 12);
        // The only batch of the frame follows its 8-byte header.
        let tail_start = last.address().offset - 8;
        let corrupt = if corrupt_synced {
            synced_start
        } else {
            tail_start
        };
        let file = OpenOptions::new()
            .write(true)
            .open(path.join(format!("wal_{:016x}", corrupt / config.wal_file_bytes)))
            .unwrap();
        file.write_all_at(&[0xff], corrupt % config.wal_file_bytes + 8)
            .unwrap();
        file.sync_all().unwrap();
        drop(file);
        drop(log);
        let recovered = recover(&path, &config);
        if corrupt_synced {
            assert!(recovered.is_err());
        } else {
            let recovered = recovered.unwrap();
            assert_eq!(recovered.lookup(last.id()).unwrap(), None);
            assert!(recovered.state.lock().appended_end <= tail_start);
        }
    }
}

#[test]
fn wal_replay_missing_nonretired_file_below_scan_position_fails() {
    let temp = tempdir::TempDir::new("wal-missing-prefix").unwrap();
    let config = multi_file_config();
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    for n in 0..80 {
        append_live_fixture(&log, &config, n);
    }
    log.persist_wal_through(log.appended_frontier()).unwrap();
    assert!(log.state.lock().wal_root.as_ref().unwrap().scan_from > config.wal_file_bytes);
    drop(log);
    fs::remove_file(path.join("wal_0000000000000001")).unwrap();
    assert!(matches!(
        recover(&path, &config),
        Err(StorageError::Invalid("unexplained missing WAL file"))
    ));
}

#[test]
fn wal_replay_read_decodes_the_member_of_a_batch_outside_the_window() {
    let temp = tempdir::TempDir::new("wal-member-authority").unwrap();
    let config = window_config();
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    let first = append_live_fixture(&log, &config, 0);
    let reference = log.record_reference(first, 0).unwrap();
    for n in 1..5000 {
        append_live_fixture(&log, &config, n);
    }
    log.persist_appended().unwrap();
    assert_eq!(log.lookup(first.id()).unwrap(), None);
    assert_eq!(
        log.read_record(&reference).unwrap(),
        batch(&config, 0).mutations()[0]
    );
    let mut forged = reference;
    forged.batch_address.len += 8;
    assert!(matches!(
        log.read_record(&forged),
        Err(StorageError::Invalid(
            "WAL member differs from the reference"
        ))
    ));
    assert!(matches!(
        log.persist_through(first),
        Err(StorageError::Invalid("receipt outside the replay window"))
    ));
    no_history(&path);
}

#[test]
fn replay_page_walks_frames_and_fragments_in_order() {
    let temp = tempdir::TempDir::new("wal-replay-pages").unwrap();
    let config = live_config();
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    let mut receipts = Vec::new();
    for n in (0..40).step_by(2) {
        let group = vec![batch(&config, n), batch(&config, n + 1)];
        receipts.extend(append_frame(&log, authority(&config), group).unwrap());
    }
    assert!(receipts.last().unwrap().address().offset > config.fragment_bytes);
    log.persist_appended().unwrap();
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
    drop(log);
    let log = recover(&path, &config).unwrap();
    let mut cursor = 0;
    let mut replayed = Vec::new();
    let before_decodes = log.replay_decodes.load(Ordering::Relaxed);
    let mut pages = 0;
    let mut groups = 0;
    loop {
        let page = log.replay_page(cursor, 3, usize::MAX, 0).unwrap();
        pages += 1;
        groups += page.groups.len() as u64;
        replayed.extend(page.groups.into_iter().flat_map(|group| group.receipts));
        let Some(next) = page.next else {
            break;
        };
        assert!(next > cursor);
        cursor = next;
    }
    assert_eq!(replayed, receipts);
    assert!(log.replay_decodes.load(Ordering::Relaxed) - before_decodes <= groups + pages);
    let oversized = log.replay_page(0, 1, usize::MAX, 0).unwrap();
    assert_eq!(oversized.groups.len(), 1);
    assert_eq!(oversized.groups[0].receipts.len(), 2);
}

#[test]
fn replay_page_byte_budget_keeps_large_batch_paging_linear() {
    let temp = tempdir::TempDir::new("wal-replay-byte-pages").unwrap();
    let mut config = live_config();
    config.fragment_bytes = 1024 * 1024;
    config.wal_file_bytes = 2 * config.fragment_bytes;
    config.batch_limits.max_encoded_bytes = 70 * 1024;
    config.group_limits.max_encoded_bytes = 72 * 1024;
    let log = create(&temp.path().join("stream"), &config);
    let mut expected = Vec::new();
    for n in 0..12 {
        let batch = CompleteBatch::new(
            &shape(),
            id_for(&config, n).database,
            BatchVersion {
                epoch: config.inventory.epoch,
                sequence: n,
            },
            vec![Mutation::Put {
                keyspace: KeySpace(0),
                key: b"key1"[..].into(),
                value: vec![n as u8; 64 * 1024].into(),
            }],
            config.batch_limits,
        )
        .unwrap();
        expected.push(append_live_batch(&log, &config, batch));
    }
    assert!(expected.last().unwrap().address().offset < config.fragment_bytes);
    log.persist_appended().unwrap();
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
    let before_decodes = log.replay_decodes.load(Ordering::Relaxed);
    let mut pages = 0;
    let mut actual = Vec::new();
    let mut cursor = 0;
    loop {
        let page = log.replay_page(cursor, 256, 70 * 1024, 0).unwrap();
        assert_eq!(page.groups.len(), 1);
        assert_eq!(
            log.replay_next.load(Ordering::Relaxed),
            page.next.unwrap_or(u64::MAX)
        );
        pages += 1;
        actual.extend(page.groups.into_iter().flat_map(|group| group.receipts));
        let Some(next) = page.next else { break };
        assert!(next > cursor);
        cursor = next;
    }
    assert_eq!(actual, expected);
    assert_eq!(pages, expected.len() as u64);
    assert!(
        log.replay_decodes.load(Ordering::Relaxed) - before_decodes
            <= expected.len() as u64 + pages
    );
    // A page never splits a group, even when the first one exceeds its byte bound.
    assert_eq!(
        log.replay_page(0, 256, 0, 0).unwrap().groups[0].receipts,
        expected[..1]
    );
}

#[test]
fn replay_page_rejects_mid_frame_position_and_short_sealed_end() {
    let temp = tempdir::TempDir::new("wal-replay-boundaries").unwrap();
    let config = live_config();
    let log = create(&temp.path().join("stream"), &config);
    append_live_fixture(&log, &config, 0);
    assert!(matches!(
        log.replay_page(0, 3, usize::MAX, 0),
        Err(StorageError::Invalid(
            "replay requires sealed immutable epoch"
        ))
    ));
    log.persist_appended().unwrap();
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
    let end = log.state.lock().appended_end;
    assert!(matches!(
        log.replay_page(8, 3, usize::MAX, 0),
        Err(StorageError::Invalid(
            "replay position is not a frame boundary"
        ))
    ));
    assert!(matches!(
        log.replay_page(1, 3, usize::MAX, 0),
        Err(StorageError::Invalid(
            "replay position is not a frame boundary"
        ))
    ));
    assert!(matches!(
        log.replay_page(0, 3, usize::MAX, end + 1),
        Err(StorageError::Invalid(
            "sealed WAL ends below the required position"
        ))
    ));
    assert!(
        log.replay_page(end, 3, usize::MAX, end)
            .unwrap()
            .next
            .is_none()
    );
}

#[test]
fn retire_wal_files_records_root_before_unlink_and_survives_restart() {
    for cut in [false, true] {
        let temp = tempdir::TempDir::new("wal-root-retirement").unwrap();
        let config = multi_file_config();
        let path = temp.path().join("stream");
        let log = create(&path, &config);
        for n in 0..40 {
            append_live_fixture(&log, &config, n);
        }
        log.persist_appended().unwrap();
        log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
        log.fail_wal_retire.store(cut, Ordering::Release);
        assert_eq!(log.retire_wal_files(&[0]).is_err(), cut);
        assert_eq!(path.join("wal_0000000000000000").exists(), cut);
        drop(log);
        let recovered = recover(&path, &config).unwrap();
        assert!(!path.join("wal_0000000000000000").exists());
        assert!(recovered.is_retired(0).unwrap());
        recovered.retire_wal_files(&[0]).unwrap();
        no_history(&path);
    }
}

#[test]
fn wal_root_barrier_and_rename_crash_cuts_recover_the_synced_suffix() {
    for phase in 1..=3 {
        let temp = tempdir::TempDir::new("wal-root-crash-cut").unwrap();
        let config = live_config();
        let path = temp.path().join("stream");
        let log = create(&path, &config);
        for n in 0..12 {
            append_live_fixture(&log, &config, n);
        }
        let through = log.appended_frontier();
        log.fail_wal_root.store(phase, Ordering::Release);
        assert!(log.persist_wal_through(through).is_err());
        drop(log);
        let recovered = recover(&path, &config).unwrap();
        assert_eq!(recovered.state.lock().appended_end, through);
        assert_eq!(
            recovered
                .lookup(id_for(&config, 11))
                .unwrap()
                .unwrap()
                .version()
                .sequence,
            11
        );
    }
}

#[test]
fn wal_replay_persists_synced_end_without_advancing_scan_fragment() {
    let temp = tempdir::TempDir::new("wal-exact-sync-position").unwrap();
    let config = window_config();
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    append_live_fixture(&log, &config, 0);
    let first = log.appended_frontier();
    assert_eq!(log.persist_wal_through(first).unwrap(), first);
    let generation = log.state.lock().wal_root.as_ref().unwrap().generation;
    append_live_fixture(&log, &config, 1);
    let second = log.appended_frontier();
    assert_eq!(log.persist_wal_through(second).unwrap(), second);
    assert_eq!(log.persist_wal_through(first).unwrap(), second);
    {
        let state = log.state.lock();
        let root = state.wal_root.as_ref().unwrap();
        assert_eq!(root.scan_from, 0);
        assert_eq!(root.synced_end, second);
        assert_eq!(root.generation, generation + 1);
    }
    let allocated = log.state.lock().writer.as_ref().unwrap().position();
    assert!(matches!(
        log.persist_wal_through(allocated + 8),
        Err(StorageError::Invalid(
            "checkpoint position beyond allocated WAL"
        ))
    ));
    drop(log);
    let recovered = recover(&path, &config).unwrap();
    assert_eq!(
        recovered.state.lock().wal_root.as_ref().unwrap().synced_end,
        second
    );
}

#[test]
fn wal_replay_live_scan_stops_before_a_later_valid_fragment() {
    let temp = tempdir::TempDir::new("wal-live-stop").unwrap();
    // Two pages per fragment, so each extent's tail marker lets the scan cross
    // into the next one.
    let mut config = live_config();
    config.fragment_bytes = 8192;
    config.wal_file_bytes = 32 * 1024;
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let receipts = (0..3)
        .map(|n| {
            // Asking for a whole fragment puts each frame in its own extent.
            live_fixture_extent(&log, authority(&config), config.fragment_bytes).unwrap();
            append_live_fixture(&log, &config, n)
        })
        .collect::<Vec<_>>();
    let first_end = frame_end(receipts[0]);
    let file = OpenOptions::new()
        .write(true)
        .open(path.join("wal_0000000000000000"))
        .unwrap();
    // The whole second fragment: the second frame is lost, the third is not.
    file.write_all_at(&[0; 8192], 8192).unwrap();
    file.sync_all().unwrap();
    drop(file);
    drop(log);
    for _ in 0..2 {
        let log = PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(())).unwrap();
        assert_eq!(log.state.lock().appended_end, first_end);
        let page = log.replay_page(0, 3, usize::MAX, 0).unwrap();
        assert_eq!(
            page.groups
                .into_iter()
                .flat_map(|group| group.receipts)
                .collect::<Vec<_>>(),
            receipts[..1]
        );
        assert!(page.next.is_none());
    }
}

#[test]
fn position_proof_rejects_allocated_but_uncompleted_owner_rpc_bytes() {
    let temp = tempdir::TempDir::new("position-owner-frontier").unwrap();
    let config = window_config();
    let log = create(&temp.path().join("stream"), &config);
    let _allocation = {
        let state = log.state.lock();
        state
            .writer
            .as_ref()
            .unwrap()
            .reserve_external(4096)
            .unwrap()
    };
    assert!(matches!(
        log.persist_wal_through(64),
        Err(StorageError::Invalid(
            "checkpoint position beyond completed owner writes"
        ))
    ));
}

#[test]
fn position_root_can_advance_without_another_file_barrier() {
    let temp = tempdir::TempDir::new("position-root-only").unwrap();
    let config = live_config();
    let log = create(&temp.path().join("stream"), &config);
    // Enough frames to leave the first fragment.
    for n in 0..40 {
        append_live_fixture(&log, &config, n);
    }
    let through = log.state.lock().appended_end;
    log.persist_wal_through(through).unwrap();
    let mut root = WalRoot::clone(log.state.lock().wal_root.as_ref().unwrap());
    assert!(root.scan_from > 0);
    root.scan_from = 0; // A valid conservative replay root, with the same durable end.
    root.install(&log.path).unwrap();
    let generation = root.generation;
    log.state.lock().wal_root = Some(Arc::new(root));
    let mut profile = StorageWriteProfile::default();
    log.persist_wal_through_profiled(through, Some(&mut profile))
        .unwrap();
    assert_eq!(
        (profile.file_persist_calls, profile.namespace_persist_calls),
        (0, 0)
    );
    let root = log.state.lock().wal_root.clone().unwrap();
    assert!(root.scan_from > 0);
    assert_eq!(root.generation, generation + 1);
}

#[test]
fn position_recheck_rejects_a_direct_lifecycle_change_during_data_sync() {
    let temp = tempdir::TempDir::new("position-lifecycle-recheck").unwrap();
    let config = window_config();
    let log = Arc::new(create(&temp.path().join("stream"), &config));
    let receipt = append_live_fixture(&log, &config, 0);
    let through = receipt.address().offset + u64::from(receipt.address().len);
    let (entered, release) = log.pause_live(LivePausePoint::PositionBeforeRoot);
    let owner = log.clone();
    let proof = std::thread::spawn(move || owner.persist_wal_through(through));
    entered
        .recv_timeout(crate::distributed::test_bounds::PROGRESS_CAP)
        .unwrap();
    // A storage caller outside the node scheduler deliberately breaks the
    // lifecycle exclusion. The proof must fail, not silently install its cut.
    let sealed = log.seal_live_epoch(authority(&config), || Ok(()));
    release.send(()).unwrap();
    sealed.unwrap();
    assert!(matches!(
        proof.join().unwrap(),
        Err(StorageError::Invalid(
            "position proof lifecycle changed during sync"
        ))
    ));
}

/// Fail closed: after a Fatal poison the in-memory root may lag a durable
/// seal or retirement root, so a position proof must neither sync nor rewrite
/// the root from RAM. It returns the poison and the root bytes stay as-is.
#[test]
fn fatal_poison_refuses_position_persist_and_keeps_root_bytes() {
    let temp = tempdir::TempDir::new("position-fatal-poison").unwrap();
    let config = live_config();
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    let appended: Vec<_> = (0..8)
        .map(|n| append_live_fixture(&log, &config, n))
        .collect();
    let middle = appended[3].address();
    log.persist_wal_through(middle.offset + u64::from(middle.len))
        .unwrap();
    let root_path = path.join("partition-wal-root-v1");
    let before = std::fs::read(&root_path).unwrap();
    let generation = log.state.lock().wal_root.as_ref().unwrap().generation;
    log.state.lock().poison = Some(WriterPoison::Fatal);
    let through = log.state.lock().appended_end;
    assert!(matches!(
        log.persist_wal_through(through),
        Err(StorageError::Poisoned)
    ));
    assert_eq!(std::fs::read(&root_path).unwrap(), before);
    assert_eq!(
        log.state.lock().wal_root.as_ref().unwrap().generation,
        generation
    );
}

/// A root of an earlier format covers persistence groups that the frame
/// reader would drop as a torn tail, so the open refuses it and leaves it.
#[test]
fn a_root_of_an_earlier_format_is_refused_without_rewrite() {
    let temp = tempdir::TempDir::new("wal-root-format").unwrap();
    let config = live_config();
    let path = temp.path().join("stream");
    drop(PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap());
    let root = path.join(crate::distributed::storage::wal_replay::ROOT);
    let mut old = fs::read(&root).unwrap();
    old[..4].copy_from_slice(&2u32.to_le_bytes());
    let body = old.len() - 4;
    let crc = crc32fast::hash(&old[..body]);
    old[body..].copy_from_slice(&crc.to_le_bytes());
    fs::write(&root, &old).unwrap();
    let error = PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(()))
        .err()
        .expect("an older root must not open");
    assert!(
        error.to_string().contains("log frames (format 3)"),
        "the refusal names the format: {error}"
    );
    assert_eq!(fs::read(&root).unwrap(), old, "the refused root changed");
}
