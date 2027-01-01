//! Live fences: syncer retirement, adoption and lease control, and recovery.

use super::*;

#[test]
fn higher_live_fence_joins_only_the_old_syncer_and_keeps_noop_fences_safe() {
    {
        let temp = tempdir::TempDir::new("live-fence-syncer").unwrap();
        let (config, node) = open_live(temp.path());
        let leased = lease(&node, 1);
        let first = adopt_leased_frame(&node, &config, &leased, 0, leased.extent.start);
        let log = node.inventory.lock().active(1).unwrap();
        let old = Arc::downgrade(&log);
        let frontier = log.frontier().unwrap().clone();
        // An owner adoption without close requests no sync, so the owner
        // frontier stays behind until the fence below flushes it.
        assert!(
            frontier.synced() < frontier.appended(),
            "owner adoption left the frontier behind"
        );
        drop(log);
        for epoch in [1, 0] {
            let response = fence(&node, epoch);
            assert_eq!(response.is_ok(), epoch == 1);
            assert_eq!(node.control.shared.syncers.lock().len(), 1);
        }
        // A later real completion proves the no-op/rejected fences did not
        // stop the old frontier. Its next control must still be able to sync.
        let first_end = (first.address.offset + u64::from(first.address.len)).next_multiple_of(8);
        let second = adopt_leased_frame(&node, &config, &leased, 1, first_end);
        let Response::Status(StatusReply::Database(status)) = fence(&node, 2).unwrap() else {
            panic!("expected fenced status")
        };
        assert_eq!(status.active_epoch, Some(2));
        assert!(
            old.upgrade().is_none(),
            "old partition handle must be released"
        );
        assert_eq!(frontier.synced(), frontier.appended());
        assert!(node.control.shared.syncers.lock().is_empty());
        assert_recovered(&node, &config, &[first, second]);
        let leased = lease(&node, 2);
        adopt_leased_frame(&node, &config, &leased, 0, leased.extent.start);
        assert_eq!(node.control.shared.syncers.lock().len(), 1);
        shutdown(&node, 2);
    }
}

#[test]
fn recoverable_live_fence_releases_used_wal_after_an_incomplete_leased_frame() {
    let temp = tempdir::TempDir::new("live-recoverable-syncer").unwrap();
    let (config, node) = open_live(temp.path());
    let leased = lease(&node, 1);
    let receipt = adopt_leased_frame(&node, &config, &leased, 0, leased.extent.start);
    let log = node.inventory.lock().active(1).unwrap();
    let old = Arc::downgrade(&log);
    assert!(log.synced_frontier() < log.appended_frontier());
    let frontier = log.frontier().unwrap().clone();
    let (sync_entered, resume_sync) = log.pause_next_persist();
    drop(log);
    let incarnation = node.inventory.lock().incarnation();
    assert!(node.inventory.lock().status().unwrap().recovery_clean);
    // Close beyond the adopted end: the next frame was never written, so the
    // acknowledged frame stays unsynced behind an incomplete live frame.
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            1,
            Request::AdoptLiveExtent {
                epoch: 1,
                token: leased.extent.token,
                through: leased.extent.start + 2 * 4096,
                close: true,
            },
            4096,
            &completed,
        )
        .is_ok()
    );
    assert!(receive(&completions, 1).response.is_err());
    assert!(
        node.control_context
            .recoverable_live_failure
            .load(Ordering::Acquire)
    );
    assert!(frontier.synced() < frontier.appended());
    assert!(
        command(
            &node,
            2,
            Request::Fence {
                holder: Default::default(),
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
            1,
            &completed
        )
        .is_ok()
    );
    sync_entered.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(matches!(
        completions.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    resume_sync.send(()).unwrap();
    let Response::Status(StatusReply::Database(status)) =
        receive(&completions, 2).response.unwrap()
    else {
        panic!("expected recovered authority")
    };
    assert_eq!(frontier.synced(), frontier.appended());
    assert_eq!(status.active_epoch, Some(2));
    assert!(status.healthy);
    assert!(
        old.upgrade().is_none(),
        "syncer and allocation must release old WAL"
    );
    assert!(node.control.shared.syncers.lock().is_empty());
    assert!(!node.control_context.terminal.load(Ordering::Acquire));
    // The in-process recovery followed a persistence failure of this
    // incarnation: it cannot prove the owner kept every acknowledged write,
    // so the fence and every later status report it unclean.
    assert_eq!(status.incarnation, incarnation);
    assert!(!status.recovery_clean);
    assert_recovered(&node, &config, &[receipt]);
    shutdown(&node, 2);
}

/// Two requests of one stream can run at once. The one that meets a log the
/// other poisoned for an incomplete frame keeps that failure recoverable.
#[test]
fn a_second_request_on_an_incomplete_stream_keeps_the_failure_recoverable() {
    for prelease in [false, true] {
        let temp = tempdir::TempDir::new("live-incomplete-overlap").unwrap();
        let (_, node) = open_live(temp.path());
        let leased = lease(&node, 1);
        let token = leased.extent.token;
        let log = node.inventory.lock().active(1).unwrap();
        // The other request: it has poisoned the log and not yet reported.
        let first = log.adopt_live_extent(
            RequestAuthority { epoch: 1 },
            token,
            leased.extent.start + 2 * 4096,
            true,
        );
        assert!(first.is_err());
        drop(log);
        let request = if prelease {
            Request::PreleaseLiveExtent {
                epoch: 1,
                after: token,
            }
        } else {
            Request::AdoptLiveExtent {
                epoch: 1,
                token,
                through: leased.extent.start + 4096,
                close: false,
            }
        };
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(command(&node, 1, request, 4096, &completed).is_ok());
        assert!(receive(&completions, 1).response.is_err());
        assert!(
            node.control_context
                .recoverable_live_failure
                .load(Ordering::Acquire),
            "prelease {prelease}"
        );
    }
}

#[test]
fn live_fence_keeps_the_external_handle_guard_after_joining_the_syncer() {
    let temp = tempdir::TempDir::new("live-fence-external-handle").unwrap();
    let (config, node) = open_live(temp.path());
    let leased = lease(&node, 1);
    adopt_leased_frame(&node, &config, &leased, 0, leased.extent.start);
    let retained = node.inventory.lock().active(1).unwrap();
    let error = fence(&node, 2).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("old live stream still has outstanding handles")
    );
    assert!(node.control.shared.syncers.lock().is_empty());
    assert!(node.inventory.lock().status().is_err());
    assert_eq!(retained.synced_frontier(), retained.appended_frontier());
}
#[test]
fn leased_control_publishes_writable_binding_and_never_waits_for_adoption_sync() {
    {
        let temp = tempdir::TempDir::new("live-extent-control").unwrap();
        let (config, node) = open_live(temp.path());
        let (completed, completions) = mpsc::sync_channel(1);
        let request = Request::lease(1);
        assert!(is_stream_request(&request));
        let encoded = wire_codec(HARD_FRAME_LIMIT).serialize(&request).unwrap();
        let request: Request = wire_codec(HARD_FRAME_LIMIT).deserialize(&encoded).unwrap();
        assert!(matches!(request, Request::LeaseLiveExtent { epoch: 1, .. }));
        assert!(command(&node, 1, request, 4096, &completed).is_ok());
        let response = receive(&completions, 1).response.unwrap();
        let encoded = wire_codec(HARD_FRAME_LIMIT).serialize(&response).unwrap();
        let Response::LiveLeased(leased) =
            wire_codec(HARD_FRAME_LIMIT).deserialize(&encoded).unwrap()
        else {
            panic!("expected leased extent")
        };
        assert!(!leased.binding.readonly);
        assert_eq!(
            leased.extent.end - leased.extent.start,
            config.partition.fragment_bytes
        );
        let frame = live_frame(&node, &config, batch(&config, 1, 0), leased.extent.start);
        fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap()
            .write_all_at(&frame, leased.extent.start % leased.extent.segment.bytes)
            .unwrap();
        let log = node.log_for_test(1);
        let (entered, resume) = log.pause_next_persist();
        let request = Request::AdoptLiveExtent {
            epoch: 1,
            token: leased.extent.token,
            through: leased.extent.start + frame.len() as u64,
            close: false,
        };
        assert!(is_stream_request(&request));
        let encoded = wire_codec(HARD_FRAME_LIMIT).serialize(&request).unwrap();
        let request = wire_codec(HARD_FRAME_LIMIT).deserialize(&encoded).unwrap();
        assert!(command(&node, 2, request, 4096, &completed).is_ok());
        // This receive must finish even when the owner's barrier is paused.
        let response = receive(&completions, 2).response.unwrap();
        let encoded = wire_codec(HARD_FRAME_LIMIT).serialize(&response).unwrap();
        let Response::LiveAdopted(reply) =
            wire_codec(HARD_FRAME_LIMIT).deserialize(&encoded).unwrap()
        else {
            panic!("expected adoption proof")
        };
        assert_eq!(reply.adoption.receipt_count, 1);
        assert_eq!(reply.adoption.token, leased.extent.token);
        // Neither tier requests a sync per adoption: synchronous frames are
        // FUA- or flush-covered before acknowledgement.
        assert_eq!(log.frontier().unwrap().stats().flush_requests, 0);
        assert_eq!(log.stats().persistence_barriers, 0);
        let mut skip = [0; 4096];
        skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
        fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap()
            .write_all_at(
                &skip,
                crate::distributed::group::packed::page_ceil(frame.len() as u64),
            )
            .unwrap();
        let request = Request::AdoptLiveExtent {
            epoch: 1,
            token: leased.extent.token,
            through: frame.len() as u64,
            close: true,
        };
        assert!(command(&node, 3, request, 4096, &completed).is_ok());
        let Response::LiveAdopted(closed) = receive(&completions, 3).response.unwrap() else {
            panic!("expected close")
        };
        assert!(closed.adoption.closed);
        assert_eq!(closed.adoption.adopted_end, frame.len() as u64);
        // Extent close requests the fragment-boundary sync.
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        assert_eq!(log.frontier().unwrap().stats().flush_requests, 1);
        assert_eq!(log.synced_frontier(), 0);
        resume.send(()).unwrap();
        drop(log);
        shutdown(&node, 1);
    }
}
#[test]
fn leased_native_adoptions_defer_explicit_sync_until_extent_close() {
    let temp = tempdir::TempDir::new("live-native-adoption-policy").unwrap();
    let (config, node) = open_live(temp.path());
    let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(1)) else {
        panic!("expected native extent")
    };
    let log = node.log_for_test(1);
    let frontier = log.frontier().unwrap();
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&leased.extent.segment.path)
        .unwrap();
    let mut end = 0;
    for sequence in 0..3 {
        let frame = live_frame(&node, &config, batch(&config, 1, sequence), end);
        file.write_all_at(&frame, end).unwrap();
        end += frame.len() as u64;
        let Response::LiveAdopted(reply) = extent_exchange(
            &node,
            Request::AdoptLiveExtent {
                epoch: 1,
                token: leased.extent.token,
                through: end,
                close: false,
            },
        ) else {
            panic!("expected native adoption")
        };
        assert_eq!(reply.adoption.receipt_count, sequence + 1);
        assert_eq!(frontier.stats().flush_requests, 0);
        assert_eq!(frontier.stats().fsync_calls, 0);
        assert_eq!(log.stats().persistence_barriers, 0);
        assert_eq!(log.synced_frontier(), 0);
    }
    let mut marker = [0; 4096];
    marker[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
    file.write_all_at(&marker, crate::distributed::group::packed::page_ceil(end))
        .unwrap();
    let (entered, resume) = log.pause_next_persist();
    let Response::LiveAdopted(closed) = extent_exchange(
        &node,
        Request::AdoptLiveExtent {
            epoch: 1,
            token: leased.extent.token,
            through: end,
            close: true,
        },
    ) else {
        panic!("expected native close")
    };
    assert!(closed.adoption.closed);
    assert_eq!(frontier.stats().flush_requests, 1);
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    assert_eq!(log.stats().persistence_barriers, 0);
    resume.send(()).unwrap();
    frontier
        .wait_flush(end, Some(Instant::now() + PROGRESS_CAP))
        .unwrap();
    assert_eq!(frontier.stats().flush_requests, 1);
    assert_eq!(log.stats().persistence_barriers, 1);
    drop(log);
    shutdown(&node, 1);
}

#[test]
fn queued_live_fence_waits_for_unlocked_adoption_then_rejects_old_authority() {
    use crate::distributed::storage::LivePausePoint;

    {
        let temp = tempdir::TempDir::new("live-fence-adoption-round").unwrap();
        let (config, node) = open_live(temp.path());
        let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(1)) else {
            panic!("expected leased extent")
        };
        let frame = live_frame(&node, &config, batch(&config, 1, 0), leased.extent.start);
        fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap()
            .write_all_at(&frame, 0)
            .unwrap();
        let log = node.inventory.lock().active(1).unwrap();
        let (entered, resume) = log.pause_live(LivePausePoint::ValidateUnlocked);
        // No test-owned log Arc may survive the fence's recovery cut.
        drop(log);
        let (completed, completions) = mpsc::sync_channel(2);
        assert!(
            command(
                &node,
                1,
                Request::AdoptLiveExtent {
                    epoch: 1,
                    token: leased.extent.token,
                    through: frame.len() as u64,
                    close: false,
                },
                4096,
                &completed
            )
            .is_ok()
        );
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        assert!(
            command(
                &node,
                2,
                Request::Fence {
                    holder: Default::default(),
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                },
                1,
                &completed
            )
            .is_ok()
        );
        {
            let queue = node.control.shared.queue.lock();
            // Positive queue state: the accepted fence waits behind the
            // active one-frame round, rather than timing a sleeping thread.
            assert!(queue.active_appends >= 1);
            assert!(queue.work.iter().any(
                |work| work.id == 2 && matches!(work.request, Request::Fence { epoch: 2, .. })
            ));
        }
        assert!(matches!(
            completions.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        resume.send(()).unwrap();
        let Response::LiveAdopted(adopted) = receive(&completions, 1).response.unwrap() else {
            panic!("expected old-epoch adoption completion")
        };
        assert_eq!(adopted.adoption.receipt_count, 1);
        assert_eq!(adopted.adoption.adopted_end, frame.len() as u64);
        let Response::Status(StatusReply::Database(status)) =
            receive(&completions, 2).response.unwrap()
        else {
            panic!("expected higher-epoch fence")
        };
        assert_eq!(status.active_epoch, Some(2));
        let old = node
            .inventory
            .lock()
            .live_recovery_log(2, 1)
            .unwrap()
            .unwrap();
        let published = old.receipt_count();
        assert_eq!(published, 1);
        assert!(
            command(
                &node,
                3,
                Request::AdoptLiveExtent {
                    epoch: 1,
                    token: leased.extent.token,
                    through: frame.len() as u64,
                    close: false,
                },
                4096,
                &completed
            )
            .is_ok()
        );
        assert_eq!(
            receive(&completions, 3).response.err().unwrap().to_string(),
            "stale or sealed request authority"
        );
        assert_eq!(old.receipt_count(), published);
        assert_eq!(old.appended_frontier(), frame.len() as u64);
        // The fence retired the old epoch's preparer and started the new
        // epoch's first-file preparation.
        let active = node.inventory.lock().active(2).unwrap();
        {
            let slots = node.control.shared.preparers.lock();
            assert_eq!(slots.len(), 1);
            assert!(Arc::ptr_eq(&slots[0].log, &active));
        }
        drop(active);
        assert!(node.control.shared.syncers.lock().is_empty());
        drop(old);
        shutdown(&node, 2);
    }
}

#[test]
fn leased_fence_recovers_only_after_revocation_and_never_regrants_old_generation() {
    let temp = tempdir::TempDir::new("live-extent-fence").unwrap();
    let (config, node) = open_live(temp.path());
    let Response::LiveLeased(old) = extent_exchange(&node, Request::lease(1)) else {
        panic!("expected first extent")
    };
    let frame = live_frame(&node, &config, batch(&config, 1, 0), old.extent.start);
    fs::OpenOptions::new()
        .write(true)
        .open(&old.extent.segment.path)
        .unwrap()
        .write_all_at(&frame, 0)
        .unwrap();
    let Response::Status(StatusReply::Database(status)) = fence(&node, 2).unwrap() else {
        panic!("expected fenced authority")
    };
    assert_eq!(status.active_epoch, Some(2));
    let Response::LiveLeased(next) = extent_exchange(&node, Request::lease(2)) else {
        panic!("expected new epoch extent")
    };
    assert_ne!(
        next.extent.segment.generation,
        old.extent.segment.generation
    );
    assert_ne!(next.extent.segment.path, old.extent.segment.path);
    assert_ne!(next.binding.uuid, old.binding.uuid);
    shutdown(&node, 2);
}
#[test]
fn leased_pregrant_preparation_does_not_hold_inventory_ownership() {
    let temp = tempdir::TempDir::new("live-lease-unlocked-inventory").unwrap();
    let (_config, node) = open_live(temp.path());
    let log = node.log_for_test(1);
    log.set_unready_grants();
    let (entered, resume) =
        log.pause_live(crate::distributed::storage::LivePausePoint::LeasePreparingFile);
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(command(&node, 1, Request::lease(1), 4096, &completed).is_ok());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    // The lookup worker owns the capacity-one reply; dropping either end
    // unblocks shutdown. It must finish before the preparation is released.
    let (sent, received) = mpsc::sync_channel(1);
    let lookup = node.clone();
    let reader = thread::spawn(move || {
        let status = lookup.status().unwrap();
        let epoch = lookup
            .inventory
            .lock()
            .active(1)
            .unwrap()
            .config()
            .inventory
            .epoch;
        sent.send((status.active_epoch, epoch)).unwrap();
    });
    assert_eq!(received.recv_timeout(PROGRESS_CAP).unwrap(), (Some(1), 1));
    reader.join().unwrap();
    assert!(matches!(
        completions.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    resume.send(()).unwrap();
    assert!(matches!(
        receive(&completions, 1).response.unwrap(),
        Response::LiveLeased(_)
    ));
    drop(log);
    shutdown(&node, 1);
}
#[test]
fn leased_concurrent_requests_grant_one_extent_and_keep_its_writer_valid() {
    let temp = tempdir::TempDir::new("live-exclusive-lease").unwrap();
    let (config, node) = open_live(temp.path());
    let log = node.log_for_test(1);
    // Hold the first lease before it reserves; the second lease then waits
    // for persistence and finds the first extent open.
    log.set_unready_grants();
    let (entered, resume) =
        log.pause_live(crate::distributed::storage::LivePausePoint::LeasePreparingFile);
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(command(&node, 101, Request::lease(1), 4096, &completed).is_ok());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    let (second_done, second_result) = mpsc::sync_channel(1);
    assert!(command(&node, 102, Request::lease(1), 4096, &second_done).is_ok());
    assert!(matches!(
        second_result.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    resume.send(()).unwrap();
    let Response::LiveLeased(first) = receive(&completions, 101).response.unwrap() else {
        panic!("expected the sole granted extent")
    };
    let error = receive(&second_result, 102).response.err().unwrap();
    assert!(error.to_string().contains("live extent already open"));
    let frame = live_frame(&node, &config, batch(&config, 1, 0), first.extent.start);
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&first.extent.segment.path)
        .unwrap();
    file.write_all_at(&frame, first.extent.start % first.extent.segment.bytes)
        .unwrap();
    let first_end = first.extent.start + frame.len() as u64;
    let mut marker = [0; 4096];
    marker[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
    file.write_all_at(
        &marker,
        crate::distributed::group::packed::page_ceil(first_end) % first.extent.segment.bytes,
    )
    .unwrap();
    let Response::LiveAdopted(_) = extent_exchange(
        &node,
        Request::AdoptLiveExtent {
            epoch: 1,
            token: first.extent.token,
            through: first_end,
            close: true,
        },
    ) else {
        panic!("expected close")
    };
    let Response::LiveLeased(next) = extent_exchange(&node, Request::lease(1)) else {
        panic!("expected current writer's next extent")
    };
    assert_eq!(next.extent.start, first.extent.end);
    // Acquire observes any terminal failure published by either worker.
    assert!(!node.control_context.poison_pending.load(Ordering::Acquire));
    assert!(node.status().unwrap().healthy);
    let frame = live_frame(&node, &config, batch(&config, 1, 1), next.extent.start);
    fs::OpenOptions::new()
        .write(true)
        .open(&next.extent.segment.path)
        .unwrap()
        .write_all_at(&frame, next.extent.start % next.extent.segment.bytes)
        .unwrap();
    let Response::LiveAdopted(reply) = extent_exchange(
        &node,
        Request::AdoptLiveExtent {
            epoch: 1,
            token: next.extent.token,
            through: next.extent.start + frame.len() as u64,
            close: false,
        },
    ) else {
        panic!("current writer must remain valid")
    };
    assert_eq!(reply.adoption.receipt_count, 1);
    assert_eq!(log.receipt_count(), 2);
    drop(log);
    shutdown(&node, 1);
}
#[test]
fn a_write_held_at_the_target_lands_before_the_old_epoch_is_scanned() {
    // A command the target admitted before the fence still executes after
    // write protection; only disabling the namespace waits for it. Run
    // late, it lands behind the SEAL record and the owner cannot open the
    // stream again. The fixture models the kernel: the held command runs
    // when its namespace is disabled.
    for seal in [false, true] {
        let temp = tempdir::TempDir::new("live-held-write").unwrap();
        let configfs = temp.path().join("configfs");
        let state_dir = temp.path().join("target");
        fs::create_dir(&configfs).unwrap();
        fs::create_dir(&state_dir).unwrap();
        for directory in ["hosts", "ports", "subsystems"] {
            fs::create_dir(configfs.join(directory)).unwrap();
        }
        let mut config = config(&temp.path().join("node"));
        config.partition.fragment_bytes = 16 * 1024;
        config.partition.wal_file_bytes = 32 * 1024;
        config.live_target = Some(LiveTargetConfig {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            host_nqn: crate::distributed::tcp::host_identity::effective_host_nqn(
                &config.partition.inventory.database,
                config.partition.partition,
            ),
            port_id: 42,
            state_dir,
            commissioning_port_id: 43,
            commissioning_service: 4421,
        });
        let open = || {
            StorageNode::bench_open_live_fixture(config.clone(), metrics(), configfs.clone())
                .unwrap()
        };
        let node = open();
        fence(&node, 1).unwrap();
        let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(1)) else {
            panic!("expected the first extent")
        };
        let frame = live_frame(&node, &config, batch(&config, 1, 0), leased.extent.start);
        let file = fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap();
        let offset = leased.extent.start % leased.extent.segment.bytes;
        let held_end = leased.extent.start + frame.len() as u64;
        let held = Mutex::new(Some(frame));
        // The admitted command: it runs once, whoever gets to it first.
        let execute = Arc::new(move || {
            let command = held.lock().take();
            if let Some(frame) = command {
                file.write_all_at(&frame, offset).unwrap();
            }
        });
        let enable = configfs
            .join("subsystems")
            .join(&leased.binding.nqn)
            .join(format!("namespaces/{}/enable", leased.binding.nsid));
        let drain = execute.clone();
        node.with_live_target(|target| {
            target.set_configfs_hook(Box::new(move |_| {
                // A disabled namespace: the kernel call that disabled it
                // returned only after the admitted command ran.
                if fs::read_to_string(&enable).is_ok_and(|state| state.trim() == "0") {
                    drain();
                }
                Ok(())
            }));
        });
        if seal {
            assert!(matches!(
                extent_exchange(&node, Request::Seal { epoch: 1 }),
                Response::Sealed
            ));
        } else {
            fence(&node, 2).unwrap();
        }
        // A target that did not drain the command runs it now.
        execute();
        drop(node);
        let node = open();
        assert_eq!(
            node.sealed_log_for_test(1).appended_frontier(),
            held_end,
            "seal={seal}: the held write belongs to the sealed stream"
        );
    }
}

#[test]
fn a_refused_stale_shutdown_releases_no_pin() {
    let temp = tempdir::TempDir::new("live-stale-shutdown").unwrap();
    let (_config, node) = open_live(temp.path());
    let Response::LiveLeased(_) = extent_exchange(&node, Request::lease(1)) else {
        panic!("expected the first extent")
    };
    fence(&node, 2).unwrap();
    assert!(node.inventory.lock().pin_file_for_test([7; 16], 1, 1, 0));
    node.with_lifecycle(|inventory, slot| {
        let target = slot.as_mut().expect("live target installed");
        assert!(NodeInventory::shutdown_live_target(inventory, target, 1).is_err());
    });
    assert!(
        node.inventory.lock().live_pins.contains_key(&[7; 16]),
        "a fenced authority released the pins of the current one"
    );
    shutdown(&node, 2);
}

#[test]
fn a_fence_protects_and_drains_only_the_files_still_in_use() {
    // No writer is left on a file the allocator passed: neither the protect
    // nor the drain may grow with such files, also after an earlier fence that
    // protected and did not drain. Each still gets its sealed marker.
    const POSITION_FILE: u64 = 40;
    for protected_before in [false, true] {
        let temp = tempdir::TempDir::new("live-drain-bound").unwrap();
        let (config, node) = open_live(temp.path());
        let Response::LiveLeased(_) = extent_exchange(&node, Request::lease(1)) else {
            panic!("expected the first extent")
        };
        node.stop_file_preparers_for_test();
        let log = node.inventory.lock().active(1).unwrap();
        let file_bytes = config.partition.wal_file_bytes;
        let epoch_dir = config.root.join("epoch_0000000000000001");
        node.with_lifecycle(|inventory, slot| {
            let target = slot.as_mut().expect("live target installed");
            for file in 1..=POSITION_FILE {
                fs::write(
                    epoch_dir.join(format!("wal_{file:016x}")),
                    vec![0u8; file_bytes as usize],
                )
                .unwrap();
                NodeInventory::publish_permanent_segment(
                    inventory,
                    target,
                    &log.live_segment(file).unwrap(),
                    false,
                )
                .unwrap();
            }
            // Files 1..POSITION_FILE are passed; file 0 holds the open
            // extent and the allocator stands in file POSITION_FILE.
            log.set_live_position_for_test(POSITION_FILE * file_bytes, POSITION_FILE);
            if protected_before {
                NodeInventory::protect_undrained(inventory, slot, 1).unwrap();
            }
        });
        drop(log);
        fence(&node, 2).unwrap();
        assert_eq!(
            node.with_live_target(|target| target.hooks.drains),
            2,
            "protected_before={protected_before}"
        );
        let protected: Vec<u64> = node
            .inventory
            .lock()
            .live_binding_snapshot()
            .into_iter()
            .filter(|((epoch, _), _, writable)| *epoch == 1 && !writable)
            .map(|((_, file), _, _)| file)
            .collect();
        assert_eq!(
            protected,
            [0, POSITION_FILE],
            "protected_before={protected_before}"
        );
        for file in 0..=POSITION_FILE {
            let path = epoch_dir.join(format!("wal_{file:016x}"));
            let marked = node.with_live_target(|target| target.sealed_file(&path).unwrap());
            assert!(
                marked.is_some(),
                "protected_before={protected_before}: file {file} has no marker"
            );
        }
        shutdown(&node, 2);
    }
}

#[test]
fn leased_lost_reply_recovery_fences_an_unreported_written_prefix() {
    let temp = tempdir::TempDir::new("live-lost-lease-reply").unwrap();
    let (config, node) = open_live(temp.path());
    let Response::LiveLeased(granted) = extent_exchange(&node, Request::lease(1)) else {
        panic!("expected the sole extent")
    };
    // The fault harness retains the write address only. There is no lease
    // retry or adoption/control reply after these complete direct writes.
    let segment = granted.extent.segment;
    let start = granted.extent.start;
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&segment.path)
        .unwrap();
    let mut end = start;
    for sequence in 0..3 {
        let frame = live_frame(&node, &config, batch(&config, 1, sequence), end);
        file.write_all_at(&frame, end % segment.bytes).unwrap();
        end += frame.len() as u64;
    }
    // Real file data sync models the synchronous target's completed writes,
    // not a hardware FUA qualification or an owner frontier barrier.
    file.sync_data().unwrap();
    drop(file);
    assert_eq!(node.log_for_test(1).receipt_count(), 0);
    assert_eq!(node.log_for_test(1).synced_frontier(), 0);
    assert!(matches!(fence(&node, 2).unwrap(), Response::Status(_)));
    let recovered = node
        .inventory
        .lock()
        .live_recovery_log(2, 1)
        .unwrap()
        .unwrap();
    assert_eq!(recovered.receipt_count(), 3);
    assert_eq!(recovered.synced_frontier(), end);
    for (sequence, receipt) in recovered
        .receipt_page(0, 3)
        .unwrap()
        .into_iter()
        .enumerate()
    {
        assert_eq!(receipt.version().sequence, sequence as u64);
        assert_eq!(
            recovered.read_batch(receipt).unwrap().id(),
            batch(&config, 1, sequence as u64).id()
        );
    }
    drop(recovered);
    let Response::LiveLeased(next) = extent_exchange(&node, Request::lease(2)) else {
        panic!("expected a new stream, never a repeated old grant")
    };
    assert_ne!(next.extent.segment.generation, segment.generation);
    assert_ne!(next.extent.segment.path, segment.path);
    shutdown(&node, 2);
}
