//! Single controls: authority checks, pins, flush barriers, status and
//! protocol bounds.

use super::*;

/// The fence that recovers a failed stream clears the poison under the
/// live-control gate. A session release that read the poison before must not
/// end the recovered authority.
#[test]
fn a_stale_poison_read_does_not_end_a_recovered_authority() {
    let temp = tempdir::TempDir::new("control-stale-poison").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    let context = &node.control_context;
    context.poison_pending.store(true, Ordering::Release);
    // The fence finishes between the read and the gate.
    let cleared = context.poison_pending.clone();
    *context.hooks.before_poison_publication.lock() =
        Some(Box::new(move || cleared.store(false, Ordering::Release)));
    context.finish_poison_if_quiescent();
    assert!(!context.terminal.load(Ordering::Acquire));
}

/// A log whose syncer thread cannot start must not grant extents: nothing
/// would ever sync them.
#[test]
fn a_failed_syncer_spawn_poisons_the_log() {
    let temp = tempdir::TempDir::new("control-syncer-spawn").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    let log = node.inventory.lock().active(1).unwrap();
    node.control
        .shared
        .hooks
        .fail_syncer_spawn
        .store(true, Ordering::Release);
    assert!(node.control.shared.frontier_for(&log).is_err());
    assert!(
        log.lease_live_extent(crate::distributed::types::RequestAuthority { epoch: 1 })
            .is_err()
    );
    assert!(node.control_context.poison_pending.load(Ordering::Acquire));
}

/// A log whose seal thread cannot start grants nothing, since its files could
/// never retire. The node goes on serving, and the next lease starts it.
#[test]
fn a_failed_seal_thread_start_refuses_the_lease_until_it_starts() {
    let temp = tempdir::TempDir::new("control-sealer-spawn").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    node.control
        .shared
        .hooks
        .fail_sealer_spawn
        .store(true, Ordering::Release);
    let (completed, completions) = mpsc::sync_channel(1);
    let lease = |id| {
        let request = Request::LeaseLiveExtent {
            epoch: 1,
            request: rand::random(),
        };
        assert!(command(&node, id, request, 1, &completed).is_ok());
        receive(&completions, id).response
    };
    assert!(lease(1).is_err());
    assert!(!node.control_context.poison_pending.load(Ordering::Acquire));
    assert!(node.control.shared.preparers.lock().is_empty());
    assert!(matches!(lease(2).unwrap(), Response::LiveLeased(_)));
    assert_eq!(node.control.shared.preparers.lock().len(), 1);
}

#[test]
fn retirement_controls_require_current_authority_and_an_older_sealed_stream() {
    let temp = tempdir::TempDir::new("control-retirement-authority").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    let log = node.inventory.lock().active(1).unwrap();
    append_frame(
        &log,
        crate::distributed::types::RequestAuthority { epoch: 1 },
        vec![batch(&config, 1, 0)],
    )
    .unwrap();
    log.persist_appended().unwrap();
    drop(log);
    let (completed, completions) = mpsc::sync_channel(1);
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
    assert!(matches!(
        receive(&completions, 2).response.unwrap(),
        Response::Status(_)
    ));
    let barriers = node.flush_barriers_sent();
    assert!(
        command(
            &node,
            3,
            Request::RetirementFiles {
                authority_epoch: 2,
                epoch: 1,
                after: None,
                limit: 1
            },
            1,
            &completed,
        )
        .is_ok()
    );
    let Response::RetirementFiles(files) = receive(&completions, 3).response.unwrap() else {
        panic!("wrong retirement page response")
    };
    assert_eq!(files.len(), 1);
    assert_eq!(
        node.flush_barriers_sent(),
        barriers,
        "a file listing took the owner-wide flush barrier"
    );
    let proof = |file_start| crate::distributed::storage::RetireProof {
        file_start,
        inode: None,
        seal_generation: None,
    };
    let requests = [
        Request::RetirementFiles {
            authority_epoch: 1,
            epoch: 1,
            after: None,
            limit: 1,
        },
        Request::RetirementFiles {
            authority_epoch: 2,
            epoch: 2,
            after: None,
            limit: 1,
        },
        Request::RetirementFiles {
            authority_epoch: 2,
            epoch: 0,
            after: None,
            limit: 1,
        },
        Request::RetirementFiles {
            authority_epoch: 2,
            epoch: 1,
            after: None,
            limit: 257,
        },
        Request::RetireWalFiles {
            authority_epoch: 1,
            epoch: 1,
            files: files.iter().copied().map(proof).collect(),
            witness: None,
        },
        Request::RetireWalFiles {
            authority_epoch: 2,
            epoch: 2,
            files: files.iter().copied().map(proof).collect(),
            witness: None,
        },
        Request::RetireWalFiles {
            authority_epoch: 2,
            epoch: 1,
            files: vec![proof(files[0]); 257],
            witness: None,
        },
    ];
    for (index, request) in requests.into_iter().enumerate() {
        let id = index as u64 + 4;
        assert!(command(&node, id, request, 4096, &completed).is_ok());
        assert!(receive(&completions, id).response.is_err());
    }
    assert!(
        node.status().is_ok(),
        "rejected requests have no retirement effects"
    );
}

#[test]
fn live_resolution_rejects_foreign_address_and_stale_authority() {
    let temp = tempdir::TempDir::new("live-owner-reference").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    let (completed, completions) = mpsc::sync_channel(1);
    let log = node.inventory.lock().active(1).unwrap();
    let appended = append_frame(
        &log,
        crate::distributed::types::RequestAuthority { epoch: 1 },
        vec![batch(&config, 1, 0)],
    )
    .unwrap()[0];
    let reference = batch(&config, 1, 0)
        .record_reference(appended.address(), 0)
        .unwrap();
    let member = crate::distributed::storage::member_address_of_reference(&reference).unwrap();
    let foreign = crate::distributed::types::PhysicalValueAddress {
        partition: member.partition + 1,
        ..member
    };
    for (id, epoch, member) in [(2, 1, foreign), (3, 2, member)] {
        assert!(
            command(
                &node,
                id,
                Request::ResolveLiveRecords {
                    authority_epoch: epoch,
                    members: vec![member],
                },
                4096,
                &completed
            )
            .is_ok()
        );
        assert!(receive(&completions, id).response.is_err());
    }
    assert!(node.status().is_ok());
}

#[test]
fn unknown_live_pin_release_is_not_acknowledged() {
    let temp = tempdir::TempDir::new("live-unknown-pin").unwrap();
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config, metrics()).unwrap();
    node.inventory.lock().fence_to(1).unwrap();
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            1,
            Request::ReleaseLiveEpochPin {
                epoch: 1,
                token: [42; 16],
            },
            1,
            &completed
        )
        .is_ok()
    );
    assert!(receive(&completions, 1).response.is_err());
    assert!(node.status().is_ok());
}

/// A live pin release removes one inventory entry and moves no WAL byte: it
/// must not take the owner-wide flush barrier. A failed flusher answers a
/// barrier by stopping the control workers and poisoning the readers, so a
/// read lane's bookkeeping release must never reach the flusher.
///
/// The barrier decision precedes the handler, so an unknown token exercises
/// the scheduling this test guards without a live target or WAL file.
#[test]
fn a_live_pin_release_takes_no_owner_flush_barrier() {
    let temp = tempdir::TempDir::new("live-pin-release-barrier").unwrap();
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config, metrics()).unwrap();
    node.inventory.lock().fence_to(1).unwrap();
    let barriers = node.flush_barriers_sent();
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            1,
            Request::ReleaseLiveEpochPin {
                epoch: 1,
                token: [0x5b; 16],
            },
            1,
            &completed
        )
        .is_ok()
    );
    assert!(receive(&completions, 1).response.is_err());
    assert_eq!(
        node.flush_barriers_sent(),
        barriers,
        "a live pin release took the owner-wide flush barrier"
    );
}

/// Diagnostics report in-memory counters and snapshots, so a wedged owner
/// flush barrier must not delay or fail them. The syncer parks in a paused
/// persist; the diagnostics then reply without enqueueing a barrier.
#[test]
fn diagnostics_reply_while_the_owner_flush_barrier_is_blocked() {
    let temp = tempdir::TempDir::new("diagnostics-blocked-flush").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    let log = node.stream_log_for_test(1);
    let (persist_entered, persist_resume) = log.pause_next_persist();
    append_frame(
        &log,
        crate::distributed::types::RequestAuthority { epoch: 1 },
        vec![batch(&config, 1, 0)],
    )
    .unwrap();
    log.frontier().unwrap().request_sync().unwrap();
    persist_entered
        .recv_timeout(PROGRESS_CAP)
        .expect("the syncer parked in the pending persist");
    node.control
        .set_flush_barrier_cap_for_test(Duration::from_millis(200));
    let (completed, completions) = mpsc::sync_channel(8);
    let barriers = node.flush_barriers_sent();
    assert!(command(&node, 1, Request::LiveTargetStats, 1, &completed).is_ok());
    let response = receive(&completions, 1).response;
    assert!(
        response.is_ok(),
        "the counter read failed while the flusher was blocked"
    );
    assert_eq!(
        node.flush_barriers_sent(),
        barriers,
        "the counter read enqueued an owner flush barrier"
    );
    persist_resume.send(()).unwrap();
    drop(node);
}

/// The barrier before a fence writes back the unsynced tail, so its limit grows
/// with the bytes the fence reports, and a sync that stalls past it still fails
/// the fence.
#[test]
fn a_fence_barrier_waits_for_the_write_back_of_its_unsynced_bytes() {
    let temp = tempdir::TempDir::new("fence-barrier-write-back").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    let log = node.stream_log_for_test(1);
    let (persist_entered, persist_resume) = log.pause_next_persist();
    append_frame(
        &log,
        crate::distributed::types::RequestAuthority { epoch: 1 },
        vec![batch(&config, 1, 0)],
    )
    .unwrap();
    log.frontier().unwrap().request_sync().unwrap();
    persist_entered
        .recv_timeout(PROGRESS_CAP)
        .expect("the syncer parked in the pending persist");
    drop(log);
    node.control
        .set_flush_barrier_cap_for_test(Duration::from_millis(100));
    let fence = |unsynced_bytes| Request::Fence {
        epoch: 2,
        holder: Default::default(),
        starts: Vec::new(),
        unsynced_bytes,
    };
    let (completed, completions) = mpsc::sync_channel(8);
    assert!(command(&node, 1, fence(0), 4096, &completed).is_ok());
    let Err(error) = receive(&completions, 1).response else {
        panic!("a fence without bytes to write back outlasted the limit");
    };
    assert!(
        error.to_string().contains("did not answer a flush barrier"),
        "{error}"
    );
    // One byte adds a second: a sync that ends within it lets the fence pass.
    assert!(command(&node, 2, fence(1), 4096, &completed).is_ok());
    thread::sleep(Duration::from_millis(300));
    persist_resume.send(()).unwrap();
    assert!(matches!(
        receive(&completions, 2).response,
        Ok(Response::Status(_))
    ));
    live_fencing::shutdown(&node, 2);
}

/// A live pin release overlaps stream work. As an exclusive control it waited
/// for `active_appends == 0`, so an idle read lane's release at the queue front
/// blocked every later request behind a parked stream operation; that is the
/// 65 s `DurableProgress` queueing this test rules out.
#[test]
fn a_live_pin_release_does_not_wait_for_active_stream_work() {
    let temp = tempdir::TempDir::new("live-pin-release-stream").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    let log = node.inventory.lock().active(1).unwrap();
    append_frame(
        &log,
        crate::distributed::types::RequestAuthority { epoch: 1 },
        vec![batch(&config, 1, 0)],
    )
    .unwrap();
    // A durable-progress poll is a stream request: it holds the append ticket
    // for as long as it is parked here.
    let (entered, resume) = node.control.pause_next_stream_request();
    let (poll, poll_result) = mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let prover = node.clone();
        scope.spawn(move || {
            let response = live_fencing::extent_exchange(
                &prover,
                Request::DurableProgress {
                    authority_epoch: 1,
                    epoch: 1,
                    after: 0,
                    max_wait_ms: 0,
                    sync: false,
                },
            );
            poll.send(response).unwrap();
        });
        entered
            .recv_timeout(PROGRESS_CAP)
            .expect("the stream poll parked");
        // The parked poll holds the append ticket. The concurrent release must
        // still complete instead of queueing behind it.
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                &node,
                2,
                Request::ReleaseLiveEpochPin {
                    epoch: 1,
                    token: [0x5c; 16],
                },
                1,
                &completed
            )
            .is_ok()
        );
        assert!(
            receive(&completions, 2).response.is_err(),
            "the fixture token is unknown; the exchange itself completes"
        );
        resume.send(()).unwrap();
        poll_result
            .recv_timeout(PROGRESS_CAP)
            .expect("the parked poll completes after its release");
    });
}

#[test]
fn native_tier_controls_flush_the_appended_frontier_first() {
    let temp = tempdir::TempDir::new("control-native-tier").unwrap();
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    fence_live(&node, 1);
    let log = node.inventory.lock().active(1).unwrap();
    let (entered, release) = log.pause_next_persist();
    let (completed, completions) = mpsc::sync_channel(4);
    append_frame(
        &log,
        crate::distributed::types::RequestAuthority { epoch: 1 },
        vec![batch(&config, 1, 0)],
    )
    .unwrap();
    node.control.shared.frontier_for(&log).unwrap();
    assert!(log.synced_frontier() < log.appended_frontier());
    let (barrier_enqueued, barrier_rx) = mpsc::sync_channel(1);
    *node.control.shared.hooks.barrier_enqueued.lock() = Some(Box::new(move || {
        let _ = barrier_enqueued.try_send(());
    }));
    // A control flushes everything acknowledged before it runs; the held sync
    // therefore holds the control. SEAL keeps this log object, a fence would
    // recover a new one.
    assert!(command(&node, 2, Request::Seal { epoch: 1 }, 1, &completed).is_ok());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    barrier_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the seal reached the owner flush barrier");
    assert!(
        completions.try_recv().is_err(),
        "the seal completed while the syncer was still parked"
    );
    release.send(()).unwrap();
    receive(&completions, 2).response.unwrap();
    assert_eq!(log.synced_frontier(), log.appended_frontier());
}

#[test]
fn protocol_rejects_the_previous_version() {
    let mut preface = std::io::Cursor::new(Vec::new());
    write_transport_mode(&mut preface, &Transport::TcpTrusted).unwrap();
    let mut preface = preface.into_inner();
    assert_eq!(PROTOCOL, 69);
    preface[4..6].copy_from_slice(&u16::try_from(PROTOCOL - 1).unwrap().to_be_bytes());
    assert!(read_transport_mode(&mut &preface[..], &Transport::TcpTrusted).is_err());
}

/// Owner read resolution uses the negotiated transport limit directly.
/// `Status.max_reads` reports `TcpLimits::max_reads`, and one resolution
/// accepts exactly `min(max_reads, 256)` references and rejects one more.
#[test]
fn max_reads_and_live_resolution_follow_the_negotiated_limit() {
    let temp = tempdir::TempDir::new("max-reads-limit").unwrap();
    let defaults = config(&temp.path().join("base"));
    let wire = TcpLimits::default();
    assert_eq!(wire.max_reads, 256);
    let narrow = TcpLimits {
        max_reads: 64,
        ..TcpLimits::default()
    };
    for (name, limits, expected) in [("wire", wire, 256), ("narrow", narrow, 64)] {
        let mut config = defaults.clone();
        config.root = temp.path().join(name);
        let node = open_live_node(&mut config, &temp.path().join(format!("{name}-target")));
        let Response::Status(StatusReply::Database(status)) = node
            .handle(
                Request::Status {
                    protocol: PROTOCOL,
                    database: Some(node.database()),
                },
                limits,
            )
            .unwrap()
        else {
            panic!("{name}: status reply");
        };
        assert_eq!(status.max_reads, expected, "{name}");
        {
            fence_live(&node, 1);
            let log = node.inventory.lock().active(1).unwrap();
            let appended = append_frame(
                &log,
                crate::distributed::types::RequestAuthority { epoch: 1 },
                vec![batch(&config, 1, 0)],
            )
            .unwrap()[0];
            let reference = batch(&config, 1, 0)
                .record_reference(appended.address(), 0)
                .unwrap();
            let member =
                crate::distributed::storage::member_address_of_reference(&reference).unwrap();
            let over_bound = |count: usize| {
                matches!(
                    node.handle(
                        Request::ResolveLiveRecords {
                            authority_epoch: 1,
                            members: vec![member; count],
                        },
                        limits,
                    ),
                    Err(error) if error.to_string() == "live record count exceeds negotiated bound"
                )
            };
            let bound = expected.min(256);
            assert!(over_bound(0), "{name}: empty resolution");
            assert!(!over_bound(bound), "{name}: {bound} references");
            assert!(over_bound(bound + 1), "{name}: {} references", bound + 1);
        }
    }
}

/// Releasing a read pin drops in-memory file counters and appends no data, so
/// it must not join the owner-wide flush barrier. With the syncer parked the
/// flusher wedges on `wait_flush`, and a barrier timeout there turned the read
/// lane's idle close into a permanent read-authority poison (the copy_durable
/// failures this repairs). The barrier counter is the deterministic witness
/// that this excluded request enqueues no owner-wide flush.
#[test]
fn release_live_epoch_pin_takes_no_owner_wide_flush_barrier() {
    let temp = tempdir::TempDir::new("release-pin-no-flush").unwrap();
    let (_config, node) = live_fencing::open_live(temp.path());
    let token = [42; 16];
    let pin = crate::distributed::nvmeof::live_storage::LiveEpochPin {
        epoch: 1,
        session: 0,
        files: Vec::new(),
    };
    node.inventory.lock().live_pins.insert(token, pin);
    let barriers_before = node.flush_barriers_sent();
    let (completed, completions) = mpsc::sync_channel(1);
    let request = Request::ReleaseLiveEpochPin { epoch: 1, token };
    let admitted = command(&node, 1, request, 1, &completed);
    assert!(admitted.is_ok(), "the release request was not admitted");
    let completion = completions.recv_timeout(PROGRESS_CAP).unwrap();
    assert_eq!(completion.id, 1, "the completion is for the wrong request");
    let released = matches!(completion.response, Ok(Response::NvmeofEpochReleased));
    assert!(
        released,
        "the pin release did not reply NvmeofEpochReleased"
    );
    let barriers_after = node.flush_barriers_sent();
    assert_eq!(
        barriers_after, barriers_before,
        "release enqueued an owner-wide flush barrier"
    );
    let held = node.inventory.lock().live_pins.contains_key(&token);
    assert!(!held, "the released pin is still held");
    live_fencing::shutdown(&node, 1);
}

/// The status names the bytes the next fence may have to write back, which
/// sizes its deadline: the granted extents of the active stream.
#[test]
fn status_reports_the_unsynced_bytes_of_the_active_stream() {
    let temp = tempdir::TempDir::new("status-unsynced").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    assert_eq!(node.status().unwrap().unsynced_wal_bytes, 0);
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    assert_eq!(node.status().unwrap().unsynced_wal_bytes, leased.extent.end);
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: leased.extent.end,
            }
        ),
        Response::Status(StatusReply::Database(status)) if status.unsynced_wal_bytes == 0
    ));
    live_fencing::shutdown(&node, 2);
}

/// Two control sessions can request the same prelease after a break: the new
/// session retries while the old session's request still runs at the owner.
/// Both must receive the one reservation, never a refusal that stops writes.
#[test]
fn concurrent_prelease_sessions_share_one_reservation() {
    use crate::distributed::storage::LivePausePoint;
    let temp = tempdir::TempDir::new("concurrent-prelease").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let log = node.inventory.lock().active(1).expect("the active log");
    log.attach_frontier()
        .expect("the native frontier activates");
    // Start the first extent in file 0 so its successor starts in file 1.
    log.set_live_position_for_test(16 * 1024, 0);
    drop(log);
    let first = node
        .control_context
        .lease_live_published(
            1,
            LiveGrant::Lease {
                request: rand::random(),
            },
        )
        .expect("the open extent is granted");
    let log = node.inventory.lock().active(1).expect("the active log");
    let (entered, resume) = log.pause_live(LivePausePoint::LeasePreparingFile);
    drop(log);
    let (first_reply, second_reply) = std::thread::scope(|scope| {
        let context = &node.control_context;
        let token = first.extent.token;
        let worker = scope
            .spawn(move || context.lease_live_published(1, LiveGrant::Prelease { after: token }));
        entered
            .recv_timeout(PROGRESS_CAP)
            .expect("the first prelease prepares its file");
        let second = context
            .lease_live_published(1, LiveGrant::Prelease { after: token })
            .expect("the concurrent prelease makes the reservation");
        resume.send(()).expect("release the first prelease");
        let first_reply = worker
            .join()
            .expect("the first prelease thread finishes")
            .expect("the first prelease answers the existing reservation");
        (first_reply, second)
    });
    assert_eq!(
        first_reply.extent.token, second_reply.extent.token,
        "both sessions receive the one preleased extent"
    );
    assert_eq!(
        first_reply.extent.start, second_reply.extent.start,
        "both sessions receive the same successor start"
    );
    assert_eq!(
        first_reply.extent.end, second_reply.extent.end,
        "both sessions receive the same successor end"
    );
    live_fencing::shutdown(&node, 1);
}
