use super::super::progress_wait_tests::{fence_live, open_live_node};
use super::super::tests::{batch, config, metrics};
use super::*;
use crate::distributed::storage::RetirementOutcome;
use crate::distributed::storage::live_append::append_frame;
use crate::distributed::test_bounds::PROGRESS_CAP;

// Mirror the production ownership-preserving admission API without boxing.
#[allow(clippy::result_large_err)]
fn command(
    node: &StorageNode,
    id: u64,
    request: Request,
    charge: usize,
    completed: &mpsc::SyncSender<reactor::WorkCompletion>,
) -> Result<(), ControlWork> {
    match node.control.try_submit(ControlWork {
        id,
        session: 0,
        request,
        charge,
        limits: TcpLimits::default(),
        measured: true,
        queued: Some(Instant::now()),
        submitted: Some(Instant::now()),
        completed: completed.clone(),
        progress: None,
    }) {
        Submit::Accepted => Ok(()),
        Submit::Full(work) => Err(work),
        Submit::Stopped => panic!("control owner stopped in a test that expects a live owner"),
    }
}
fn receive(
    completions: &mpsc::Receiver<reactor::WorkCompletion>,
    id: u64,
) -> reactor::WorkCompletion {
    // The completion follows owner control progress.
    let completion = completions.recv_timeout(PROGRESS_CAP).unwrap();
    assert_eq!(completion.id, id);
    assert_eq!(completion.profile.control_queue_samples, 1);
    assert_eq!(completion.profile.control_execution_samples, 1);
    completion
}

fn open_node(config: &NodeConfig) -> Arc<StorageNode> {
    StorageNode::open(config.clone(), metrics()).unwrap()
}

/// A reply is the last effect of an admitted command, so its holder must see
/// the admission released on every completion path: a successful exclusive
/// control and a failed exclusive control. Final target teardown relies on
/// this. (The owner-RPC append hand-off paths were removed with the payload
/// route.)
#[test]
fn reply_follows_admission_release_on_every_completion_path() {
    {
        let temp = tempdir::TempDir::new("control-reply-after-release").unwrap();
        let config = config(&temp.path().join("node"));
        let node = StorageNode::open(config.clone(), metrics()).unwrap();
        node.inventory.lock().fence_to(1).unwrap();
        let (completed, completions) = mpsc::sync_channel(1);
        let requests = [
            (
                Request::Fence {
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                },
                true,
            ),
            // Epoch 2 is current now, so fencing back to 1 fails in the worker.
            (
                Request::Fence {
                    epoch: 1,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                },
                false,
            ),
        ];
        for (id, (request, succeeds)) in (1..).zip(requests) {
            assert!(command(&node, id, request, 4096, &completed).is_ok());
            assert_eq!(receive(&completions, id).response.is_ok(), succeeds);
            assert_eq!(node.control.pending_requests_for_test(), 0);
        }
    }
}

fn live_poll() -> Request {
    Request::DurableProgress {
        authority_epoch: 1,
        epoch: 1,
        after: 0,
        max_wait_ms: 0,
        sync: false,
    }
}

/// A queue holding `request` at its front while `retirements` file
/// retirements run.
fn queued_beside(request: Request, retirements: usize) -> Queue {
    let (completed, _) = mpsc::sync_channel(1);
    Queue {
        work: VecDeque::from([ControlWork {
            id: 1,
            session: 0,
            request,
            limits: TcpLimits::default(),
            measured: false,
            queued: None,
            submitted: None,
            charge: 1,
            completed,
            progress: None,
        }]),
        requests: 1,
        bytes: 1,
        stopped: false,
        flush_failed: false,
        active_appends: retirements,
        active_exports: 0,
        active_retirements: retirements,
        active_sealed_retirements: 0,
        active_gated: 0,
        gated: VecDeque::new(),
        control_active: false,
        active_control: None,
        last_blocker: None,
    }
}

/// While a file retirement runs, of the serving stream or of an older sealed
/// one, the active stream's work, read-only file pages and another retirement
/// start. Export creation, sealed replay pages and lifecycle controls wait.
#[test]
fn a_retirement_holds_back_only_exports_replay_pages_and_lifecycle_controls() {
    let retire = |epoch| Request::RetireWalFiles {
        authority_epoch: 3,
        epoch,
        files: Vec::new(),
        witness: None,
    };
    let replay = || Request::ReplayLiveWal {
        authority_epoch: 3,
        source_epoch: 1,
        from: live_wire::ReplayCursor::at(0),
        limit: 1,
        require_end: 0,
    };
    let beside = [
        Request::lease(3),
        Request::PreleaseLiveExtent {
            epoch: 3,
            after: [1; 16],
        },
        Request::AdoptLiveExtent {
            epoch: 3,
            token: [1; 16],
            through: 0,
            close: false,
        },
        Request::DurableProgress {
            authority_epoch: 3,
            epoch: 3,
            after: 0,
            max_wait_ms: 0,
            sync: false,
        },
        Request::RetirementFiles {
            authority_epoch: 3,
            epoch: 1,
            after: None,
            limit: 1,
        },
        retire(1),
        retire(3),
    ];
    for request in beside {
        let name = request_kind_name(&request);
        assert!(
            queued_beside(request, 1).runnable().is_some(),
            "{name} waited for a retirement"
        );
    }
    let held_back = [
        Request::OpenLiveExports { authority_epoch: 3 },
        replay(),
        Request::Fence {
            epoch: 4,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
        Request::Seal { epoch: 3 },
        Request::ShutdownLiveTarget { epoch: 3 },
    ];
    for request in held_back {
        let name = request_kind_name(&request);
        assert!(
            queued_beside(request, 1).runnable().is_none(),
            "{name} started beside a retirement"
        );
    }
    // With no retirement in flight an older stream's runs at once, and so does
    // a replay page.
    assert!(matches!(
        queued_beside(retire(1), 0).runnable(),
        Some(WorkClass::SealedRetirement)
    ));
    assert!(queued_beside(replay(), 0).runnable().is_some());
    // A resolve or pin release in flight goes to the gate before an older
    // stream's retirement; the serving stream's takes no gate.
    for (epoch, starts) in [(1, false), (3, true)] {
        let mut queue = queued_beside(retire(epoch), 0);
        queue.active_appends = 1;
        queue.active_gated = 1;
        assert_eq!(queue.runnable().is_some(), starts, "epoch {epoch}");
    }
}

/// An exclusive control leaves two stream requests runnable. The worker that
/// dequeues the first wakes another for the second, so the second completes
/// while the first is still paused.
#[test]
fn a_dequeue_wakes_a_worker_for_the_next_runnable_request() {
    let temp = tempdir::TempDir::new("control-chain-wake").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let status = Request::Status {
        protocol: PROTOCOL,
        database: Some(node.database()),
    };
    let (completed, completions) = mpsc::sync_channel(4);
    let (first_entered, release_first) = node.control.pause_next_stream_request();
    assert!(command(&node, 1, live_poll(), 4096, &completed).is_ok());
    first_entered.recv_timeout(PROGRESS_CAP).unwrap();
    // The status waits for the paused request; two stream requests wait behind it.
    assert!(command(&node, 2, status, 4096, &completed).is_ok());
    assert!(command(&node, 3, live_poll(), 4096, &completed).is_ok());
    assert!(command(&node, 4, live_poll(), 4096, &completed).is_ok());
    let (third_entered, release_third) = node.control.pause_next_stream_request();
    release_first.send(()).unwrap();
    receive(&completions, 1);
    receive(&completions, 2);
    third_entered.recv_timeout(PROGRESS_CAP).unwrap();
    // Requests 3 and 4 are on two workers. The one that reaches the hook first
    // is paused, whichever it is, and the other completes meanwhile.
    let other = completions.recv_timeout(PROGRESS_CAP).unwrap().id;
    assert!([3, 4].contains(&other), "request {other} completed");
    release_third.send(()).unwrap();
    receive(&completions, if other == 3 { 4 } else { 3 });
    live_fencing::shutdown(&node, 1);
}

/// Bursts of stream and exclusive requests. Each burst ends with no further
/// submit, so a lost wake would leave its last requests in the queue.
#[test]
fn every_burst_of_mixed_requests_completes_without_a_further_submit() {
    const BURST: u64 = 8;
    let temp = tempdir::TempDir::new("control-wake-bursts").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let database = node.database();
    let (completed, completions) = mpsc::sync_channel(BURST as usize);
    for burst in 0..500 {
        for slot in 0..BURST {
            let request = if (burst + slot) % 3 == 0 {
                Request::Status {
                    protocol: PROTOCOL,
                    database: Some(database),
                }
            } else {
                live_poll()
            };
            assert!(command(&node, slot + 1, request, 4096, &completed).is_ok());
        }
        for _ in 0..BURST {
            let completion = completions
                .recv_timeout(PROGRESS_CAP)
                .unwrap_or_else(|error| panic!("burst {burst}: {error}"));
            completion.response.unwrap();
        }
    }
    live_fencing::shutdown(&node, 1);
}

/// A published active stream is read while another thread holds the inventory;
/// a stale epoch and a sealed one still get the locked lookup's refusal.
#[test]
fn active_stream_lookup_takes_no_inventory_lock() {
    let temp = tempdir::TempDir::new("control-active-lookup").unwrap();
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config, metrics()).unwrap();
    node.inventory.lock().fence_to(1).unwrap();
    let held = node.inventory.lock();
    let (sender, receiver) = mpsc::sync_channel(1);
    let reader = node.clone();
    let thread = std::thread::spawn(move || {
        sender
            .send(reader.control_context.active_log(1).is_ok())
            .unwrap();
    });
    assert!(receiver.recv_timeout(PROGRESS_CAP).unwrap());
    drop(held);
    thread.join().unwrap();

    assert!(node.control_context.active_log(2).is_err());
    node.inventory.lock().seal(1).unwrap();
    assert!(
        node.control_context.active_log(1).is_err(),
        "a sealed epoch stayed published"
    );
}

/// The retired CheckpointPosition tag reaches the owner as a clear refusal,
/// not as a position proof or a flush barrier.
#[test]
fn retired_checkpoint_position_request_is_refused() {
    let temp = tempdir::TempDir::new("control-retired-position").unwrap();
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config, metrics()).unwrap();
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            1,
            Request::RetiredCheckpointPosition {
                authority_epoch: 1,
                epoch: 1,
                through: 0,
            },
            4096,
            &completed,
        )
        .is_ok()
    );
    let error = match receive(&completions, 1).response {
        Ok(_) => panic!("the retired request must fail"),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("CheckpointPosition protocol step is retired"),
        "{error}"
    );
}

#[test]
fn active_commands_retain_both_queue_bounds() {
    for bytes_full in [false, true] {
        let temp = tempdir::TempDir::new("control-bounds").unwrap();
        let config = config(&temp.path().join("node"));
        let node = open_node(&config);
        node.inventory.lock().fence_to(1).unwrap();
        // Hold the first command (an exclusive fence) at inventory acquisition,
        // so it stays admitted while the queue fills behind it.
        let inventory = node.inventory.lock();
        let (completed, completions) = mpsc::sync_channel(MAX_COMMANDS);
        let charge = if bytes_full { MAX_COMMAND_BYTES } else { 1 };
        assert!(
            command(
                &node,
                1,
                Request::Fence {
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                },
                charge,
                &completed
            )
            .is_ok()
        );
        let accepted = if bytes_full { 1 } else { MAX_COMMANDS };
        for id in 2..=accepted {
            assert!(command(&node, id as u64, Request::Stats, 1, &completed).is_ok());
        }
        let rejected = command(&node, 99, Request::Seal { epoch: 1 }, 1, &completed);
        assert!(rejected.is_err());
        let work = rejected.err().unwrap();
        assert_eq!(work.id, 99);
        assert!(matches!(work.request, Request::Seal { epoch: 1 }));
        drop(inventory);
        for id in 1..=accepted {
            assert!(receive(&completions, id as u64).response.is_ok());
        }
    }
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
    for (id, request) in [
        (1, Request::Stats),
        (2, Request::StatsDetailed),
        (3, Request::PartitionStats),
    ] {
        assert!(command(&node, id, request, 1, &completed).is_ok());
        let response = receive(&completions, id).response;
        assert!(
            response.is_ok(),
            "diagnostic {id} failed while the flusher was blocked"
        );
        assert_eq!(
            node.flush_barriers_sent(),
            barriers,
            "diagnostic {id} enqueued an owner flush barrier"
        );
    }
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

/// The owner's deferred-retirement counter crosses the `PartitionStats`
/// payload, so a coordinator sum sees the same count as the owner.
#[test]
fn partition_stats_exports_deferred_retirements() {
    let temp = tempdir::TempDir::new("partition-stats-deferred").unwrap();
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config, metrics()).unwrap();
    node.inventory.lock().file_maintenance.deferred_retirements = 7;
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(command(&node, 1, Request::PartitionStats, 1, &completed).is_ok());
    let response = receive(&completions, 1).response;
    let Response::PartitionStats(reply) = response.expect("partition stats reply") else {
        panic!("expected PartitionStats response");
    };
    assert_eq!(
        reply.partition.deferred_retirements, 7,
        "owner deferred retirement count must cross the stats reply"
    );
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
    assert_eq!(node.durability(), DurabilityConfig::default());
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
    *node.control.shared.barrier_enqueued.lock() = Some(Box::new(move || {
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
fn durability_cannot_change_after_the_first_stream_frontier() {
    let temp = tempdir::TempDir::new("control-durability-fixed").unwrap();
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config, metrics()).unwrap();
    node.inventory.lock().fence_to(1).unwrap();
    let log = node.inventory.lock().active(1).unwrap();
    // The first lease (or append) attaches the stream frontier and syncer.
    node.control.shared.frontier_for(&log).unwrap();
    let mut changed = DurabilityConfig::default();
    changed.max_pending_completions += 1;
    assert!(node.set_durability(changed).is_err());
    assert_eq!(node.durability(), DurabilityConfig::default());
}

pub(super) mod live_fencing {
    use super::*;
    use crate::distributed::group::CompleteGroup;
    use crate::distributed::nvmeof::live_storage::LiveWalSegment;
    use crate::distributed::nvmeof::live_target::{LiveFileIdentity, LiveTargetManager};
    use crate::distributed::nvmeof::{LiveTargetConfig, NvmeofTransport};
    use crate::distributed::storage::live_append::LiveGroupDescriptor;
    use std::os::unix::fs::FileExt;

    /// The owner's key shape, which live groups are built against. The
    /// control context no longer keeps a parsed copy (the owner-RPC append
    /// handler was its only user).
    fn append_shape(node: &StorageNode) -> crate::key_shape::KeyShape {
        crate::key_shape::KeyShape::from_yaml(&node.inventory.lock().config.shape_yaml).unwrap()
    }

    /// The live frame of `batch` at log offset `offset`. The frame CRC names
    /// the offset and the log of the batch's epoch.
    pub(in crate::distributed::tcp::control) fn live_frame(
        node: &StorageNode,
        config: &NodeConfig,
        batch: crate::distributed::codec::CompleteBatch,
        offset: u64,
    ) -> Vec<u8> {
        let mut stream = crate::distributed::storage::log_stream(&config.partition);
        stream.epoch = batch.version().epoch;
        let group = CompleteGroup::new(
            &append_shape(node),
            vec![batch],
            config.partition.batch_limits,
            config.partition.group_limits,
        )
        .unwrap();
        LiveGroupDescriptor::from_group(&group, &stream, offset)
            .unwrap()
            .1
    }

    // Exercise the actual WAL/control lifecycle with the existing journal-only
    // target fixture. This is not evidence of kernel namespace I/O drain.
    pub(in crate::distributed::tcp::control) fn open_live(
        root: &std::path::Path,
    ) -> (NodeConfig, Arc<StorageNode>) {
        open_live_with(root, config(&root.join("node")))
    }

    fn open_live_with(
        root: &std::path::Path,
        mut config: NodeConfig,
    ) -> (NodeConfig, Arc<StorageNode>) {
        // A complete 4 KiB live group stays below the native fragment trigger.
        config.partition.fragment_bytes = 16 * 1024;
        config.partition.wal_file_bytes = 32 * 1024;
        let node = StorageNode::open(config.clone(), metrics()).unwrap();
        node.set_durability(DurabilityConfig::default()).unwrap();
        let state_dir = root.join("target");
        let configfs = root.join("configfs");
        fs::create_dir(&state_dir).unwrap();
        fs::create_dir(&configfs).unwrap();
        for directory in ["hosts", "ports", "subsystems"] {
            fs::create_dir(configfs.join(directory)).unwrap();
        }
        let target = LiveTargetManager::open_fixture(
            LiveTargetConfig {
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
            },
            configfs,
        )
        .unwrap();
        node.install_live_target(target).unwrap();
        node.with_lifecycle(|inventory, slot| {
            NodeInventory::fence(inventory, slot, 1, &[], false, |_| Ok(()))
        })
        .unwrap();
        (config, node)
    }

    /// Lease the first live extent and return its whole WAL file.
    #[cfg(target_os = "linux")]
    fn leased_wal_file(node: &StorageNode) -> (fs::File, u64) {
        let Response::LiveLeased(leased) = extent_exchange(node, Request::lease(1)) else {
            panic!("expected lease")
        };
        let segment = &leased.extent.segment;
        (fs::File::open(&segment.path).unwrap(), segment.bytes)
    }

    // FIEMAP is Linux only.
    #[cfg(target_os = "linux")]
    #[test]
    fn default_owner_grants_fallocated_files_without_fill() {
        let temp = tempdir::TempDir::new("default-owner-prewrite").unwrap();
        // An owner launch that omits the key gets the default.
        let mut value = serde_yaml::to_value(config(&temp.path().join("node"))).unwrap();
        value.as_mapping_mut().unwrap().remove("wal_prewrite");
        let default = serde_yaml::from_value(value).unwrap();
        let (config, node) = open_live_with(temp.path(), default);
        assert!(config.wal_prewrite);
        // The fix: the default (knob-on) owner opens a fresh epoch fallocated,
        // with no whole-file zero fill at open.
        assert_eq!(
            node.wal_prewrite_stats(),
            (0, 0, 0),
            "a fresh epoch opens fallocated, no whole-file zero fill"
        );
        // Native leases expose fallocated extents without a data fill.
        let (file, _bytes) = leased_wal_file(&node);
        let extents = crate::wal::fiemap::extents(&file, config.partition.fragment_bytes);
        assert!(
            extents.iter().all(|&(_, _, unwritten)| unwritten),
            "the default owner's lease leaves the fragment unwritten, extents: {extents:?}"
        );
    }

    /// An explicit false prewrite does not change the lease fill: grants never
    /// fill a fragment.
    #[cfg(target_os = "linux")]
    #[test]
    fn explicit_false_owner_grants_the_fragment_unwritten() {
        let temp = tempdir::TempDir::new("native-owner-no-fill").unwrap();
        let mut native = config(&temp.path().join("node"));
        native.wal_prewrite = false;
        let (config, node) = open_live_with(temp.path(), native);
        let (file, _bytes) = leased_wal_file(&node);
        assert_eq!(
            node.wal_prewrite_stats(),
            (0, 0, 0),
            "a native-tier owner writes no fill bytes"
        );
        let extents = crate::wal::fiemap::extents(&file, config.partition.fragment_bytes);
        assert!(
            extents.iter().all(|&(_, _, unwritten)| unwritten),
            "native-tier fallocation stays unwritten, extents: {extents:?}"
        );
    }

    pub(in crate::distributed::tcp::control) fn wait_prepared(
        log: &crate::distributed::storage::PartitionLog,
        published: u64,
    ) {
        let deadline = Instant::now() + PROGRESS_CAP;
        loop {
            let stats = log.live_file_preparation_stats();
            if stats.live_files_prepared >= 1 && stats.live_files_published >= published {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "preparation did not finish: {stats:?}"
            );
            thread::yield_now();
        }
    }

    #[test]
    fn prepared_permanent_export_is_reused_and_identity_checked() {
        let temp = tempdir::TempDir::new("prepared-permanent").unwrap();
        let (_, node) = open_live(temp.path());
        let Response::LiveLeased(first) = extent_exchange(&node, Request::lease(1)) else {
            panic!("lease")
        };
        let log = node.inventory.lock().active(1).unwrap();
        wait_prepared(&log, 1);
        let segment = log.live_segment(1).unwrap();
        let (binding, created) = node
            .with_lifecycle(|inventory, slot| {
                NodeInventory::publish_permanent_segment(
                    inventory,
                    slot.as_mut().unwrap(),
                    &segment,
                    false,
                )
            })
            .unwrap();
        assert!(!created);
        let published = log.live_file_preparation_stats().live_files_published;
        // A worker that loses the race to an existing export must not report
        // that it published the binding before the grant.
        node.control_context.publish_prepared_file(
            &log,
            1,
            &AtomicBool::new(false),
            &AtomicBool::new(false),
        );
        assert_eq!(
            log.live_file_preparation_stats().live_files_published,
            published
        );
        let exports = node
            .with_live_target(|target| target.stats())
            .unwrap()
            .namespaces_exposed;
        let mut changed = segment.clone();
        changed.inode += 1;
        assert_eq!(
            node.with_lifecycle(|inventory, slot| {
                NodeInventory::publish_permanent_segment(
                    inventory,
                    slot.as_mut().unwrap(),
                    &changed,
                    false,
                )
            })
            .unwrap_err()
            .to_string(),
            "live segment identity or access changed"
        );
        let second = node
            .control_context
            .lease_live_published(
                1,
                LiveGrant::Prelease {
                    after: first.extent.token,
                },
                inventory::InlineExport::Prelease,
            )
            .unwrap();
        // Close both empty extents with their skip markers before crossing.
        for extent in [&first.extent, &second.extent] {
            let mut skip = [0; 4096];
            skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
            fs::OpenOptions::new()
                .write(true)
                .open(&extent.segment.path)
                .unwrap()
                .write_all_at(&skip, extent.start % extent.segment.bytes)
                .unwrap();
            extent_exchange(
                &node,
                Request::AdoptLiveExtent {
                    epoch: 1,
                    token: extent.token,
                    through: extent.start,
                    close: true,
                },
            );
        }
        let third = node
            .control_context
            .lease_live_published(
                1,
                LiveGrant::Lease {
                    request: rand::random(),
                },
                inventory::InlineExport::Lease,
            )
            .unwrap();
        assert_eq!(third.extent.segment.file_index, 1);
        assert_eq!(third.binding, binding);
        // Call the same grant handler directly to exclude a later preparation
        // from the export-count assertion.
        assert_eq!(
            node.with_live_target(|target| target.stats())
                .unwrap()
                .namespaces_exposed,
            exports
        );
        drop(log);
        shutdown(&node, 1);
    }

    #[test]
    fn prepared_never_granted_exports_survive_fence_and_seal() {
        for seal in [false, true] {
            let temp = tempdir::TempDir::new("prepared-retirement").unwrap();
            let (_, node) = open_live(temp.path());
            extent_exchange(&node, Request::lease(1));
            let log = node.inventory.lock().active(1).unwrap();
            wait_prepared(&log, 1);
            let owned = node
                .with_live_target(|target| target.stats())
                .unwrap()
                .owned_namespace_count;
            assert_eq!(owned, 2, "the epoch exported both live files");
            drop(log);
            if seal {
                shutdown(&node, 1);
                assert_eq!(node.control.preparer_count(), 0);
                assert_eq!(
                    node.with_live_target(|target| target.stats())
                        .unwrap()
                        .owned_namespace_count,
                    0
                );
            } else {
                fence(&node, 2).unwrap();
                // A permanent export lives as long as its file: the fence
                // write-protects it instead of removing it. The fenced epoch
                // prepares and exports its own first file, so the count grows
                // by exactly that one.
                let next = node.log_for_test(2);
                wait_prepared(&next, 1);
                drop(next);
                assert_eq!(node.control.preparer_count(), 1);
                assert_eq!(
                    node.with_live_target(|target| target.stats())
                        .unwrap()
                        .owned_namespace_count,
                    owned + FENCED_FIRST_FILE_EXPORT
                );
            }
        }
    }

    fn wait_gate_retry(node: &StorageNode) {
        let deadline = Instant::now() + PROGRESS_CAP;
        loop {
            // Acquire observes the worker's positive failed-lock signal.
            if node
                .control
                .shared
                .preparers
                .lock()
                .iter()
                .any(|slot| slot.waiting_for_gate.load(Ordering::Acquire))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "worker did not reach lifecycle gate retry"
            );
            thread::yield_now();
        }
    }

    #[test]
    fn final_target_shutdown_joins_a_preparer_parked_on_the_lifecycle_gate() {
        let temp = tempdir::TempDir::new("prepared-final-shutdown").unwrap();
        let (_, node) = open_live(temp.path());
        let log = node.inventory.lock().active(1).unwrap();
        log.lease_live_extent(RequestAuthority { epoch: 1 })
            .unwrap();
        let (entered, entry) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        *node.control.shared.before_target_shutdown.lock() = Some((entered, resume));
        let owner = node.clone();
        let shutdown = thread::spawn(move || owner.control.finish_live_target_shutdown());
        entry.recv_timeout(PROGRESS_CAP).unwrap();
        // Teardown owns the lifecycle gate before preparation begins, so the
        // worker cannot expose any capability after teardown starts.
        node.control.shared.trigger_file_preparation(&log);
        wait_gate_retry(&node);
        release.send(()).unwrap();
        let stats = shutdown.join().unwrap().unwrap();
        assert_eq!(node.control.preparer_count(), 0);
        assert_eq!(log.live_file_preparation_stats().live_files_published, 0);
        assert_eq!(stats.namespaces_exposed, 0);
        assert_eq!(stats.owned_namespace_count, 0);
    }

    #[test]
    fn final_target_shutdown_drains_preparers_after_a_join_error() {
        let temp = tempdir::TempDir::new("prepared-shutdown-error").unwrap();
        let (_, node) = open_live(temp.path());
        let log = node.inventory.lock().active(1).unwrap();
        log.lease_live_extent(RequestAuthority { epoch: 1 })
            .unwrap();
        let (entered, entry) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        *node.control.shared.before_target_shutdown.lock() = Some((entered, resume));
        let owner = node.clone();
        let shutdown = thread::spawn(move || owner.control.finish_live_target_shutdown());
        entry.recv_timeout(PROGRESS_CAP).unwrap();
        node.control.shared.trigger_file_preparation(&log);
        wait_gate_retry(&node);
        let remaining_stopping = {
            let mut slots = node.control.shared.preparers.lock();
            let stopping = slots[0].stopping.clone();
            let (trigger, _receiver) = mpsc::sync_channel(1);
            // Inject a failed earlier worker. The real parked worker must still
            // be stopped and joined before teardown returns that first error.
            slots.insert(
                0,
                PreparerSlot {
                    log: log.clone(),
                    trigger,
                    stopping: Arc::new(AtomicBool::new(false)),
                    waiting_for_gate: Arc::new(AtomicBool::new(false)),
                    worker: thread::spawn(|| panic!("injected preparer failure")),
                },
            );
            stopping
        };
        release.send(()).unwrap();
        let error = shutdown.join().unwrap().unwrap_err();
        assert_eq!(
            error.to_string(),
            "log file preparer panicked; restart required"
        );
        assert!(remaining_stopping.load(Ordering::Acquire));
        assert_eq!(node.control.preparer_count(), 0);
        assert_eq!(log.live_file_preparation_stats().live_files_published, 0);
        assert_eq!(
            node.with_live_target(|target| target.stats())
                .unwrap()
                .namespaces_exposed,
            0
        );
    }

    /// A grant whose export is paused inside a configfs mutation holds only
    /// the lifecycle gate: an inventory reader and a stream progress poll on
    /// another control worker complete while the export is still paused.
    #[test]
    fn foreground_work_proceeds_while_a_target_export_is_paused() {
        let temp = tempdir::TempDir::new("paused-target-export").unwrap();
        let (_, node) = open_live(temp.path());
        let (entered, paused) = mpsc::sync_channel(1);
        let (resume, resumed) = mpsc::sync_channel::<()>(1);
        let mut armed = true;
        node.with_live_target(|target| {
            target.set_configfs_hook(Box::new(move |_index| {
                if armed {
                    armed = false;
                    entered.send(()).map_err(io::Error::other)?;
                    // `resume` drops on test unwind, so this cannot hang.
                    resumed.recv().map_err(io::Error::other)?;
                }
                Ok(())
            }));
        });
        let leasing = {
            let node = node.clone();
            thread::spawn(move || extent_exchange(&node, Request::lease(1)))
        };
        paused.recv_timeout(PROGRESS_CAP).unwrap();
        // The export holds the lifecycle gate across its journal sync...
        assert!(node.control_context.lifecycle.try_lock().is_none());
        // ...and not the inventory.
        let inventory = node
            .inventory
            .try_lock_for(PROGRESS_CAP)
            .expect("inventory is held across a target export");
        assert!(inventory.active(1).is_ok());
        drop(inventory);
        let (completed, completions) = mpsc::sync_channel(1);
        let poll = Request::DurableProgress {
            authority_epoch: 1,
            epoch: 1,
            after: 0,
            max_wait_ms: 0,
            sync: false,
        };
        assert!(command(&node, 2, poll, 4096, &completed).is_ok());
        let response = receive(&completions, 2).response.unwrap();
        assert!(matches!(response, Response::DurableProgress(_)));
        assert!(
            node.control_context.lifecycle.try_lock().is_none(),
            "the stream poll must complete while the export is still paused"
        );
        resume.send(()).unwrap();
        let Response::LiveLeased(_) = leasing.join().unwrap() else {
            panic!("expected lease")
        };
        shutdown(&node, 1);
    }

    #[test]
    fn preparer_retirement_joins_while_the_lifecycle_gate_is_held() {
        for seal in [false, true] {
            let temp = tempdir::TempDir::new("prepared-try-lock").unwrap();
            let (_, node) = open_live(temp.path());
            let log = node.inventory.lock().active(1).unwrap();
            log.lease_live_extent(RequestAuthority { epoch: 1 })
                .unwrap();
            let lifecycle = node.control_context.lifecycle.lock();
            node.control.shared.trigger_file_preparation(&log);
            wait_prepared(&log, 0);
            wait_gate_retry(&node);
            // At this point the worker cannot acquire the gate. Retirement
            // holds the same gate in the real fence and seal paths.
            node.control.shared.retire_syncer(&log).unwrap();
            assert_eq!(node.control.preparer_count(), 0);
            assert_eq!(log.live_file_preparation_stats().live_files_published, 0);
            drop(lifecycle);
            drop(log);
            if seal {
                shutdown(&node, 1);
            } else {
                fence(&node, 2).unwrap();
            }
        }
    }

    #[test]
    fn preparer_export_failure_poison_fences() {
        let temp = tempdir::TempDir::new("prepared-publication-error").unwrap();
        let (config, node) = open_live(temp.path());
        let log = node.inventory.lock().active(1).unwrap();
        log.lease_live_extent(RequestAuthority { epoch: 1 })
            .unwrap();
        // A regular file where the export must create its subsystem makes
        // publication fail after the lease exists.
        let name = crate::distributed::nvmeof::live_storage::wal_export_name(
            crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM,
            config.partition.inventory.database,
            config.partition.partition,
            1,
            0,
        );
        fs::write(temp.path().join("configfs/subsystems").join(&name.nqn), b"").unwrap();
        node.control.shared.trigger_file_preparation(&log);
        wait_prepared(&log, 0);
        let deadline = Instant::now() + PROGRESS_CAP;
        while !node.control_context.poison_pending.load(Ordering::Acquire) {
            assert!(
                Instant::now() < deadline,
                "publication failure did not poison readers"
            );
            thread::yield_now();
        }
        node.control.shared.retire_syncer(&log).unwrap();
        assert!(node.control_context.poison_pending.load(Ordering::Acquire));
        assert!(
            log.lease_live_extent(RequestAuthority { epoch: 1 })
                .is_err()
        );
    }

    #[test]
    fn permanent_export_survives_read_pin_release_and_idle_reaping() {
        let temp = tempdir::TempDir::new("permanent-pin").unwrap();
        let (config, node) = open_live(temp.path());
        let batch = batch(&config, 1, 0);
        let log = node.inventory.lock().active(1).unwrap();
        let (preparing, resume) =
            log.pause_live(crate::distributed::storage::LivePausePoint::PrepareBeforePublish);
        let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(1)) else {
            panic!("expected lease")
        };
        preparing.recv_timeout(PROGRESS_CAP).unwrap();
        let frame = live_frame(&node, &config, batch.clone(), leased.extent.start);
        fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap()
            .write_all_at(&frame, leased.extent.start % leased.extent.segment.bytes)
            .unwrap();
        let mut skip = [0; 4096];
        skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
        fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap()
            .write_all_at(
                &skip,
                crate::distributed::group::packed::page_ceil(
                    leased.extent.start + frame.len() as u64,
                ) % leased.extent.segment.bytes,
            )
            .unwrap();
        extent_exchange(
            &node,
            Request::AdoptLiveExtent {
                epoch: 1,
                token: leased.extent.token,
                through: leased.extent.start + frame.len() as u64,
                close: true,
            },
        );
        let receipt = log.receipt_page(0, 1).unwrap()[0];
        let reference = batch.record_reference(receipt.address(), 0).unwrap();
        // Pin release must retain this exact permanent export both before and
        // after the preparer publishes the next WAL file.
        for prepared in [false, true] {
            if prepared {
                resume.send(()).unwrap();
                wait_prepared(&log, 1);
            }
            let lease = log.resolve_live_record(&reference).unwrap();
            let token = [7; 16];
            node.with_lifecycle(|inventory, slot| {
                inventory.live_pins.insert(
                    token,
                    crate::distributed::nvmeof::live_storage::LiveEpochPin {
                        epoch: 1,
                        session: 1,
                        files: vec![lease.into_read_pin()],
                    },
                );
                NodeInventory::release_live_pin(inventory, slot.as_mut(), 1, token).unwrap();
                assert!(!inventory.live_pins.contains_key(&token));
                let target = slot.as_mut().unwrap();
                assert_eq!(
                    target.stats().unwrap().owned_namespace_count,
                    if prepared { 2 } else { 1 }
                );
            });
        }
        shutdown(&node, 1);
    }

    #[test]
    fn open_live_exports_are_permanent_and_idempotent() {
        {
            let temp = tempdir::TempDir::new("open-live-exports").unwrap();
            let (_, node) = open_live(temp.path());
            let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(1)) else {
                panic!("expected lease")
            };
            let permanent = true;
            let expected_namespaces = 2;
            let pause =
                if permanent {
                    let log = node.inventory.lock().active(1).unwrap();
                    wait_prepared(&log, 1);
                    Some(log.pause_live(
                        crate::distributed::storage::LivePausePoint::PrepareBeforePublish,
                    ))
                } else {
                    None
                };
            if permanent {
                let mut current = leased.clone();
                for _ in 0..2 {
                    let mut skip = [0; 4096];
                    skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
                    fs::OpenOptions::new()
                        .write(true)
                        .open(&current.extent.segment.path)
                        .unwrap()
                        .write_all_at(&skip, current.extent.start % current.extent.segment.bytes)
                        .unwrap();
                    let Response::LiveAdopted(_) = extent_exchange(
                        &node,
                        Request::AdoptLiveExtent {
                            epoch: 1,
                            token: current.extent.token,
                            through: current.extent.start,
                            close: true,
                        },
                    ) else {
                        panic!("expected close")
                    };
                    let Response::LiveLeased(next) = extent_exchange(&node, Request::lease(1))
                    else {
                        panic!("expected next lease")
                    };
                    current = next;
                }
                assert_eq!(current.extent.segment.file_index, 1);
            }
            for _ in 0..2 {
                let Response::LiveExports(info) =
                    extent_exchange(&node, Request::OpenLiveExports { authority_epoch: 1 })
                else {
                    panic!("expected exports")
                };
                assert_eq!(info.exported_files, if permanent { 2 } else { 0 });
                assert_eq!(info.wal_file_bytes, 32768);
                let stats = node.with_live_target(|target| target.stats()).unwrap();
                assert_eq!(stats.namespaces_exposed, expected_namespaces);
                assert_eq!(stats.owned_namespace_count, expected_namespaces);
                assert!(leased.binding.permanent);
            }
            assert_eq!(
                node.with_live_target(|target| target.stats())
                    .unwrap()
                    .owned_namespace_count,
                expected_namespaces
            );
            if let Some((_, release)) = pause {
                let _ = release.send(());
            }
            shutdown(&node, 1);
        }
    }

    #[test]
    fn prepared_namespace_is_not_advertised_as_a_granted_file() {
        let temp = tempdir::TempDir::new("prepared-export-info").unwrap();
        let (_, node) = open_live(temp.path());
        extent_exchange(&node, Request::lease(1));
        let log = node.inventory.lock().active(1).unwrap();
        wait_prepared(&log, 1);
        let Response::LiveExports(info) =
            extent_exchange(&node, Request::OpenLiveExports { authority_epoch: 1 })
        else {
            panic!("exports")
        };
        // OpenLiveExports counts files up to the allocator position, not every
        // namespace. File 1 exists on the target but has never had a lease.
        assert_eq!(info.exported_files, 1);
        assert_eq!(
            node.with_live_target(|target| target.stats())
                .unwrap()
                .owned_namespace_count,
            2
        );
        drop(log);
        shutdown(&node, 1);
    }

    /// A fenced epoch starts with no file. The owner prepares the first file
    /// (allocation, permanent export) in the background after the fence, so
    /// the first lease does not run that work itself. This observes file
    /// preparation only: fragment materialization starts when the tier is
    /// frozen, so it may still be in flight when the lease lands.
    #[test]
    fn fence_prepares_the_first_live_file_in_the_background() {
        {
            let temp = tempdir::TempDir::new("fence-first-file").unwrap();
            let (config, node) = open_live(temp.path());
            assert!(matches!(fence(&node, 2).unwrap(), Response::Status(_)));
            let log = node.log_for_test(2);
            wait_prepared(&log, 1);
            let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(2)) else {
                panic!("expected lease")
            };
            assert_eq!(leased.extent.segment.file_index, 0);
            assert_eq!(config.partition.wal_file_bytes, 32 * 1024);
            drop(log);
            shutdown(&node, 2);
        }
    }

    /// The trigger skips an owner that is sealing (`terminal`) or has a
    /// pending poison, even while its inventory still answers `active`, and
    /// starts a preparer for a healthy owner: the third call is the positive
    /// control that the first two skip because of the guard. A failed fence
    /// must not prepare either: terminal publication may land between its
    /// reply and the trigger.
    #[test]
    fn fence_time_preparation_skips_a_terminal_or_poison_pending_owner() {
        let temp = tempdir::TempDir::new("fence-prepare-guard").unwrap();
        let (_, node) = open_live(temp.path());
        let context = &node.control_context;
        context.terminal.store(true, Ordering::Release);
        node.control.shared.prepare_fenced_epoch(1);
        assert_eq!(
            node.control.preparer_count(),
            0,
            "a terminal owner started a preparer"
        );
        context.terminal.store(false, Ordering::Release);
        context.poison_pending.store(true, Ordering::Release);
        node.control.shared.prepare_fenced_epoch(1);
        assert_eq!(
            node.control.preparer_count(),
            0,
            "a poison-pending owner started a preparer"
        );
        context.poison_pending.store(false, Ordering::Release);
        node.control.shared.prepare_fenced_epoch(1);
        assert_eq!(node.control.preparer_count(), 1);
        // A poisoned owner's fence fails, and the trigger after it prepares
        // nothing for the epoch it never fenced.
        node.control_context.poison_readers();
        assert!(fence(&node, 2).is_err());
        node.control.shared.prepare_fenced_epoch(2);
        assert_eq!(
            node.control.preparer_count(),
            1,
            "a poisoned owner prepared a first file for an unfenced epoch"
        );
    }

    /// The first read on a fresh lane sends `OpenLiveExports`. It must not wait
    /// for an in-flight adoption scan, and it must not run the owner-wide flush
    /// barrier: a read would stall for the whole scan and the flush otherwise.
    #[test]
    fn live_exports_are_served_while_an_adoption_is_parked() {
        use crate::distributed::storage::LivePausePoint;
        {
            let temp = tempdir::TempDir::new("exports-during-adoption").unwrap();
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
            let through = leased.extent.start + frame.len() as u64;
            let token = leased.extent.token;
            let log = node.log_for_test(1);
            let (entered, resume) = log.pause_live(LivePausePoint::ValidateUnlocked);
            let (adopted, adoption) = mpsc::sync_channel(1);
            let (exported, exports) = mpsc::sync_channel(1);
            std::thread::scope(|scope| {
                let adopter = node.clone();
                scope.spawn(move || {
                    let response = extent_exchange(
                        &adopter,
                        Request::AdoptLiveExtent {
                            epoch: 1,
                            token,
                            through,
                            close: false,
                        },
                    );
                    adopted.send(response).expect("test receiver dropped");
                });
                entered.recv_timeout(PROGRESS_CAP).unwrap();
                let barriers = node.flush_barriers_sent();
                let exporter = node.clone();
                scope.spawn(move || {
                    let response =
                        extent_exchange(&exporter, Request::OpenLiveExports { authority_epoch: 1 });
                    exported.send(response).expect("test receiver dropped");
                });
                let response = exports.recv_timeout(PROGRESS_CAP);
                resume.send(()).unwrap();
                let pending_adoption = adoption.recv_timeout(PROGRESS_CAP);
                let response = response.expect("the export waited for the parked adoption");
                let Response::LiveExports(info) = response else {
                    panic!("expected exports")
                };
                assert_eq!(info.wal_file_bytes, config.partition.wal_file_bytes);
                assert_eq!(info.exported_files, 1);
                assert_eq!(
                    node.flush_barriers_sent(),
                    barriers,
                    "the export ran the owner-wide flush barrier"
                );
                assert!(pending_adoption.is_ok());
            });
            drop(log);
            shutdown(&node, 1);
        }
    }

    /// An export in flight counts as stream work: a fence or seal waits for it
    /// instead of revoking the exports it is installing.
    #[test]
    fn a_fence_or_seal_waits_for_an_in_flight_live_export() {
        for seal in [false, true] {
            let temp = tempdir::TempDir::new("fence-during-export").unwrap();
            let (_, node) = open_live(temp.path());
            let (entered, parked) = mpsc::sync_channel(1);
            let (resume, released) = mpsc::sync_channel(1);
            *node.control_context.before_open_live_exports.lock() = Some(Box::new(move || {
                // Runs on an owner control thread, which must not panic: a
                // test that failed early dropped its ends, and that means
                // "do not park".
                if entered.send(()).is_ok() {
                    released.recv_timeout(PROGRESS_CAP).ok();
                }
            }));
            let (completed, completions) = mpsc::sync_channel(2);
            assert!(
                command(
                    &node,
                    1,
                    Request::OpenLiveExports { authority_epoch: 1 },
                    4096,
                    &completed,
                )
                .is_ok()
            );
            parked.recv_timeout(PROGRESS_CAP).unwrap();
            let barrier = if seal {
                Request::Seal { epoch: 1 }
            } else {
                Request::Fence {
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                }
            };
            assert!(command(&node, 2, barrier, 1, &completed).is_ok());
            {
                let queue = node.control.shared.queue.lock();
                // Positive queue state: the export holds the owner, and the
                // barrier waits behind it instead of racing its installation.
                assert_eq!(
                    queue.active_exports, 1,
                    "seal {seal}: the export left the owner before the barrier"
                );
                assert!(
                    queue.work.iter().any(|work| work.id == 2
                        && matches!(work.request, Request::Fence { .. } | Request::Seal { .. })),
                    "seal {seal}: the barrier started while an export was in flight"
                );
                assert!(
                    queue.runnable().is_none(),
                    "seal {seal}: the barrier was not held at the queue front"
                );
            }
            resume.send(()).unwrap();
            let Response::LiveExports(_) = receive(&completions, 1).response.unwrap() else {
                panic!("expected exports")
            };
            let response = receive(&completions, 2).response.unwrap();
            if seal {
                assert!(
                    matches!(response, Response::Sealed),
                    "seal 1: expected the seal reply, not an export"
                );
            } else {
                let Response::Status(StatusReply::Database(status)) = response else {
                    panic!("expected fence")
                };
                assert_eq!(status.active_epoch, Some(2));
            }
            shutdown(&node, if seal { 1 } else { 2 });
        }
    }

    /// A stream request that waits behind an exclusive control logs one slow
    /// line naming the control that gated the FIFO while it waited: the
    /// head-of-line blocker is the evidence a stalled owner FIFO is measured
    /// with. The fence is held with the existing before-fence hook, and the
    /// line is observed through the test log sink.
    #[test]
    fn a_slow_stream_request_names_its_head_of_line_blocker() {
        let temp = tempdir::TempDir::new("control-slow-blocker").unwrap();
        let (_, node) = open_live(temp.path());
        // Every request is slow at this threshold: the test observes the line,
        // not the production threshold.
        node.control.set_slow_request_threshold_ms_for_test(0);
        let (lines, captured) = mpsc::sync_channel(16);
        node.control
            .set_control_log_sink_for_test(Some(Arc::new(move |line: &str| {
                // A full channel means the test stopped reading: drop the line.
                let _ = lines.try_send(line.to_owned());
            })));
        // Hold the exclusive fence inside its handler.
        let (entered, parked) = mpsc::sync_channel(1);
        let (release, resumed) = mpsc::sync_channel(1);
        *node.control_context.before_fence.lock() = Some(Box::new(move || {
            // Runs on an owner control thread, which must not panic: a test
            // that failed early dropped its ends, and that means "do not park".
            if entered.send(()).is_ok() {
                let _ = resumed.recv_timeout(PROGRESS_CAP);
            }
        }));
        let (completed, completions) = mpsc::sync_channel(4);
        assert!(
            command(
                &node,
                1,
                Request::Fence {
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                },
                1,
                &completed
            )
            .is_ok()
        );
        parked.recv_timeout(PROGRESS_CAP).unwrap();
        // The stream request queues behind the held fence. It is served after
        // the fence, so it names the epoch the fence installed.
        assert!(
            command(
                &node,
                2,
                Request::DurableProgress {
                    authority_epoch: 2,
                    epoch: 2,
                    after: 0,
                    max_wait_ms: 0,
                    sync: false,
                },
                4096,
                &completed,
            )
            .is_ok()
        );
        {
            let queue = node.control.shared.queue.lock();
            assert!(
                queue.work.iter().any(|work| work.id == 2),
                "the stream request was not queued behind the fence"
            );
            assert!(
                queue.runnable().is_none(),
                "the stream request was not held at the queue front"
            );
        }
        release.send(()).unwrap();
        receive(&completions, 1).response.unwrap();
        receive(&completions, 2).response.unwrap();
        // The report runs inside `complete`, before the reply is delivered, so
        // both lines are captured once the two completions arrived.
        let lines = captured.try_iter().collect::<Vec<_>>();
        let slow = lines
            .iter()
            .find(|line| line.contains("request=durable_progress"))
            .unwrap_or_else(|| panic!("no slow line for the stream request: {lines:?}"));
        assert!(
            slow.contains("blocker=fence"),
            "the slow line must name the blocking control: {slow}"
        );
        assert!(
            slow.contains("queue_wait_ms=")
                && slow.contains("handle_ms=")
                && slow.contains("fifo_depth="),
            "the slow line must carry the wait, the handling and the depth: {slow}"
        );
        shutdown(&node, 2);
    }

    /// The other direction of the same exclusion: a serving retirement must
    /// not start while an export is installing bindings, because the export
    /// could republish a victim the retirement is about to tombstone.
    #[test]
    fn a_serving_retirement_waits_for_an_in_flight_live_export() {
        let temp = tempdir::TempDir::new("retirement-during-export").unwrap();
        let (_, node) = open_live(temp.path());
        let (entered, parked) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *node.control_context.before_open_live_exports.lock() = Some(Box::new(move || {
            if entered.send(()).is_ok() {
                released.recv_timeout(PROGRESS_CAP).ok();
            }
        }));
        let (completed, completions) = mpsc::sync_channel(3);
        assert!(
            command(
                &node,
                1,
                Request::OpenLiveExports { authority_epoch: 1 },
                4096,
                &completed,
            )
            .is_ok()
        );
        parked.recv_timeout(PROGRESS_CAP).unwrap();
        // No witness: this test asserts the scheduler's class gate, not a
        // retirement's durable effect. The handler refuses it by name, and only
        // after the export it must not overlap has finished.
        assert!(
            command(
                &node,
                2,
                Request::RetireWalFiles {
                    authority_epoch: 1,
                    epoch: 1,
                    files: Vec::new(),
                    witness: None,
                },
                1,
                &completed,
            )
            .is_ok()
        );
        {
            let queue = node.control.shared.queue.lock();
            assert_eq!(
                queue.active_exports, 1,
                "the export left before the retirement was queued"
            );
            assert!(
                queue.work.iter().any(|work| work.id == 2),
                "the retirement started while an export was in flight"
            );
            assert_eq!(queue.active_retirements, 0);
            assert!(
                queue.runnable().is_none(),
                "the retirement was not held at the queue front"
            );
        }
        resume.send(()).unwrap();
        let Response::LiveExports(_) = receive(&completions, 1).response.unwrap() else {
            panic!("expected exports")
        };
        assert!(
            receive(&completions, 2)
                .response
                .err()
                .unwrap()
                .to_string()
                .contains("requires an Exact witness"),
            "the retirement did not reach its handler after the export"
        );
        shutdown(&node, 1);
    }

    /// Retiring the files of older sealed streams stops none of the active
    /// stream's work, with two generations asked for; export creation still
    /// waits, and the second retirement does not overtake a gated request.
    /// An owner that ran it as an exclusive control held every adoption back
    /// for as long as the namespaces and files took to go.
    #[test]
    fn older_stream_retirements_do_not_hold_back_the_active_stream() {
        use crate::distributed::storage::{LivePausePoint, RetireProof};

        let temp = tempdir::TempDir::new("sealed-retirement-overlap").unwrap();
        let (config, node) = open_live(temp.path());
        leased_history(&node, &config, 1);
        let older = lease(&node, 2);
        adopt_leased_frame(&node, &config, &older, 0, older.extent.start);
        fence_prepared(&node, 3);
        let active = lease(&node, 3);

        let retire = |epoch| Request::RetireWalFiles {
            authority_epoch: 3,
            epoch,
            files: vec![RetireProof {
                file_start: 0,
                inode: None,
                seal_generation: None,
            }],
            witness: None,
        };
        // Held inside the handler, with the live-control and lifecycle gates.
        let (entered, resume) = node
            .sealed_log_for_test(1)
            .pause_live(LivePausePoint::RetirementPersistenceLocked);
        let (first_done, first) = mpsc::sync_channel(1);
        assert!(command(&node, 1, retire(1), 4096, &first_done).is_ok());
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        // Pin releases take the gate the retirement holds. Admitted to workers,
        // with a second retirement they would leave none for the adoption.
        let release = || Request::ReleaseLiveEpochPin {
            epoch: 3,
            token: [7; 16],
        };
        let (release_done, released) = mpsc::sync_channel(3);
        assert!(command(&node, 4, release(), 1, &release_done).is_ok());
        let (second_done, second) = mpsc::sync_channel(1);
        assert!(command(&node, 2, retire(2), 4096, &second_done).is_ok());
        for id in 5..7 {
            assert!(command(&node, id, release(), 1, &release_done).is_ok());
        }

        adopt_leased_frame(&node, &config, &active, 0, active.extent.start);
        let Response::DurableProgress(_) = extent_exchange(
            &node,
            Request::DurableProgress {
                authority_epoch: 3,
                epoch: 3,
                after: 0,
                max_wait_ms: 0,
                sync: false,
            },
        ) else {
            panic!("expected durable progress")
        };
        let Response::LiveLeased(_) = extent_exchange(
            &node,
            Request::PreleaseLiveExtent {
                epoch: 3,
                after: active.extent.token,
            },
        ) else {
            panic!("expected a prelease")
        };

        let (export_done, export) = mpsc::sync_channel(1);
        assert!(
            command(
                &node,
                3,
                Request::OpenLiveExports { authority_epoch: 3 },
                4096,
                &export_done,
            )
            .is_ok()
        );
        {
            let queue = node.control.shared.queue.lock();
            assert_eq!(queue.active_retirements, 1);
            assert_eq!(
                queue.gated.iter().map(|work| work.id).collect::<Vec<_>>(),
                [4, 2, 5, 6],
                "gated requests keep their arrival order"
            );
            assert!(
                queue.work.iter().any(|work| work.id == 3),
                "an export started beside a retirement"
            );
        }

        resume.send(()).unwrap();
        for (id, done) in [(1, first), (2, second)] {
            assert!(matches!(
                receive(&done, id).response.unwrap(),
                Response::Retired(RetirementOutcome::Completed)
            ));
        }
        assert!(matches!(
            receive(&export, 3).response.unwrap(),
            Response::LiveExports(_)
        ));
        // Served after the retirements: no pin has that token.
        for _ in 4..7 {
            let completion = released.recv_timeout(PROGRESS_CAP).unwrap();
            assert!(completion.response.is_err());
        }
        shutdown(&node, 3);
    }

    /// A resolve or pin release already on a worker reaches the live-control
    /// gate before an older stream's retirement that arrives after it.
    #[test]
    fn an_older_stream_retirement_starts_after_the_gated_requests_in_flight() {
        use crate::distributed::storage::RetireProof;

        let temp = tempdir::TempDir::new("sealed-retirement-after-release").unwrap();
        let (config, node) = open_live(temp.path());
        leased_history(&node, &config, 1);
        // Held on its worker, before it takes the gate.
        let (entered, resume) = node.control.pause_next_stream_request();
        let (release_done, released) = mpsc::sync_channel(1);
        let release = Request::ReleaseLiveEpochPin {
            epoch: 2,
            token: [7; 16],
        };
        assert!(command(&node, 1, release, 1, &release_done).is_ok());
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        let (retired_done, retired) = mpsc::sync_channel(1);
        let retire = Request::RetireWalFiles {
            authority_epoch: 2,
            epoch: 1,
            files: vec![RetireProof {
                file_start: 0,
                inode: None,
                seal_generation: None,
            }],
            witness: None,
        };
        assert!(command(&node, 2, retire, 4096, &retired_done).is_ok());
        {
            let queue = node.control.shared.queue.lock();
            assert!(
                queue.work.iter().any(|work| work.id == 2) && queue.runnable().is_none(),
                "the retirement started ahead of a pin release in flight"
            );
        }
        resume.send(()).unwrap();
        assert!(receive(&released, 1).response.is_err());
        assert!(matches!(
            receive(&retired, 2).response.unwrap(),
            Response::Retired(RetirementOutcome::Completed)
        ));
        shutdown(&node, 2);
    }

    /// Two sealed older streams, the retirement of the first held inside its
    /// handler, and behind it set aside in this order: a pin release, the
    /// second stream's retirement, another pin release (request ids 4, 2, 5
    /// behind 1). Returns what resumes the first and the one channel all
    /// replies go to, which has room for a duplicate.
    fn set_aside_behind_an_older_retirement(
        config: &NodeConfig,
        node: &StorageNode,
    ) -> (
        mpsc::SyncSender<()>,
        mpsc::SyncSender<reactor::WorkCompletion>,
        mpsc::Receiver<reactor::WorkCompletion>,
    ) {
        use crate::distributed::storage::{LivePausePoint, RetireProof};

        leased_history(node, config, 1);
        let older = lease(node, 2);
        adopt_leased_frame(node, config, &older, 0, older.extent.start);
        fence_prepared(node, 3);
        let retire = |epoch| Request::RetireWalFiles {
            authority_epoch: 3,
            epoch,
            files: vec![RetireProof {
                file_start: 0,
                inode: None,
                seal_generation: None,
            }],
            witness: None,
        };
        let release = || Request::ReleaseLiveEpochPin {
            epoch: 3,
            token: [7; 16],
        };
        let (entered, resume) = node
            .sealed_log_for_test(1)
            .pause_live(LivePausePoint::RetirementPersistenceLocked);
        let (done, completions) = mpsc::sync_channel(16);
        assert!(command(node, 1, retire(1), 4096, &done).is_ok());
        entered.recv_timeout(PROGRESS_CAP).unwrap();
        assert!(command(node, 4, release(), 1, &done).is_ok());
        assert!(command(node, 2, retire(2), 4096, &done).is_ok());
        assert!(command(node, 5, release(), 1, &done).is_ok());
        let gated: Vec<u64> = node
            .control
            .shared
            .queue
            .lock()
            .gated
            .iter()
            .map(|work| work.id)
            .collect();
        assert_eq!(gated, [4, 2, 5], "the requests behind the retirement");
        (resume, done, completions)
    }

    /// A fence that queues behind set-aside requests replies after all of
    /// them: they go back ahead of it, in the order they arrived.
    #[test]
    fn a_fence_behind_set_aside_requests_replies_after_them() {
        let temp = tempdir::TempDir::new("fence-behind-set-aside").unwrap();
        let (config, node) = open_live(temp.path());
        let (resume, done, completions) = set_aside_behind_an_older_retirement(&config, &node);
        let fence = Request::Fence {
            epoch: 4,
            starts: Vec::new(),
            unsynced_bytes: 0,
        };
        assert!(command(&node, 6, fence, 1, &done).is_ok());
        {
            let queue = node.control.shared.queue.lock();
            assert!(
                queue.work.iter().map(|work| work.id).eq([6]) && queue.runnable().is_none(),
                "the fence started beside an older stream's retirement"
            );
        }
        resume.send(()).unwrap();
        // Each of these starts only when the one before it has left, so the
        // order of the replies is the order of the queue.
        for (id, succeeds) in [(1, true), (4, false), (2, true), (5, false), (6, true)] {
            let response = receive(&completions, id).response;
            assert_eq!(response.is_ok(), succeeds, "request {id}");
        }
        wait_prepared(&node.log_for_test(4), 1);
        shutdown(&node, 4);
    }

    /// Dropping the control owner while requests are set aside answers each
    /// of them once: the worker that ends the retirement serves them before it
    /// stops.
    #[test]
    fn dropping_the_owner_answers_every_set_aside_request_once() {
        let temp = tempdir::TempDir::new("drop-with-set-aside").unwrap();
        let (config, node) = open_live(temp.path());
        let (resume, done, completions) = set_aside_behind_an_older_retirement(&config, &node);
        let shared = Arc::clone(&node.control.shared);
        let dropping = std::thread::spawn(move || drop(node));
        // The drop has told the workers to stop and now joins them.
        let deadline = Instant::now() + PROGRESS_CAP;
        while !shared.queue.lock().stopped {
            assert!(
                Instant::now() < deadline,
                "the drop never stopped the queue"
            );
            std::thread::yield_now();
        }
        resume.send(()).unwrap();
        dropping.join().unwrap();
        drop(shared);
        drop(done);
        let mut answered = Vec::new();
        loop {
            match completions.recv_timeout(PROGRESS_CAP) {
                Ok(completion) => answered.push(completion.id),
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    panic!("a request is still held after the drop: {answered:?}")
                }
            }
        }
        answered.sort_unstable();
        assert_eq!(answered, [1, 2, 4, 5], "each request once after the drop");
    }

    #[test]
    fn permanent_owner_resolves_active_record_resolution() {
        let temp = tempdir::TempDir::new("permanent-controls").unwrap();
        let (config, node) = open_live(temp.path());
        // A serving-generation member of a written frame resolves and pins;
        // a frame-less offset would be a NotFound, not a resolution.
        let leased = lease(&node, 1);
        let receipt = adopt_leased_frame(&node, &config, &leased, 0, 0);
        let batch = batch(&config, 1, 0);
        let descriptor = batch.record_descriptors()[0];
        let member =
            crate::distributed::types::OwnerPosition::member_address(receipt.address, descriptor)
                .expect("member address fits");
        let Response::LiveRecords(locations) = node
            .handle(
                Request::ResolveLiveRecords {
                    authority_epoch: 1,
                    members: vec![member],
                },
                TcpLimits::default(),
            )
            .expect("the serving generation resolves")
        else {
            panic!("expected live locations")
        };
        assert_ne!(
            locations.epoch_pin_token, [0; 16],
            "a successful resolution carries a pin"
        );
        extent_exchange(
            &node,
            Request::ReleaseLiveEpochPin {
                epoch: 1,
                token: locations.epoch_pin_token,
            },
        );
        shutdown(&node, 1);
    }

    /// Write one single-batch frame at `offset` of the open leased extent and
    /// adopt it without closing the extent; returns the adopted receipt.
    fn adopt_leased_frame(
        node: &StorageNode,
        config: &NodeConfig,
        leased: &LiveLeased,
        sequence: u64,
        offset: u64,
    ) -> Receipt {
        let epoch = leased.extent.segment.epoch;
        let frame = live_frame(node, config, batch(config, epoch, sequence), offset);
        fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap()
            .write_all_at(&frame, offset % leased.extent.segment.bytes)
            .unwrap();
        let Response::LiveAdopted(_) = extent_exchange(
            node,
            Request::AdoptLiveExtent {
                epoch,
                token: leased.extent.token,
                through: offset + frame.len() as u64,
                close: false,
            },
        ) else {
            panic!("expected adoption")
        };
        let log = node.inventory.lock().active(epoch).unwrap();
        let appended = log.receipt_page(log.receipt_count() - 1, 1).unwrap()[0];
        Receipt {
            id: appended.id(),
            version: appended.version(),
            address: appended.address(),
        }
    }

    fn lease(node: &StorageNode, epoch: u64) -> LiveLeased {
        let Response::LiveLeased(leased) = extent_exchange(node, Request::lease(epoch)) else {
            panic!("expected lease")
        };
        leased
    }

    pub(in crate::distributed::tcp::control) fn fence(
        node: &StorageNode,
        epoch: u64,
    ) -> Result<Response, TcpError> {
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                node,
                1,
                Request::Fence {
                    epoch,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                },
                1,
                &completed
            )
            .is_ok()
        );
        receive(&completions, 1).response
    }

    pub(in crate::distributed::tcp::control) fn shutdown(node: &StorageNode, epoch: u64) {
        let (completed, completions) = mpsc::sync_channel(1);
        for request in [
            Request::Seal { epoch },
            Request::ShutdownLiveTarget { epoch },
        ] {
            assert!(command(node, 1, request, 1, &completed).is_ok());
            let response = receive(&completions, 1).response.unwrap();
            if let Response::LiveTargetStats(stats) = response {
                assert!(stats.fixture_only);
                assert_eq!(stats.owned_namespace_count, 0);
            } else {
                assert!(matches!(response, Response::Sealed));
            }
        }
    }

    pub(in crate::distributed::tcp::control) fn leased_history(
        node: &StorageNode,
        config: &NodeConfig,
        extents: usize,
    ) -> LiveWalSegment {
        let Response::LiveLeased(mut leased) = extent_exchange(node, Request::lease(1)) else {
            panic!("expected leased extent")
        };
        let first = leased.extent.segment.clone();
        for sequence in 0..extents {
            let frame = live_frame(
                node,
                config,
                batch(config, 1, sequence as u64),
                leased.extent.start,
            );
            let file = fs::OpenOptions::new()
                .write(true)
                .open(&leased.extent.segment.path)
                .unwrap();
            let offset = leased.extent.start % leased.extent.segment.bytes;
            file.write_all_at(&frame, offset).unwrap();
            let mut skip = [0; 4096];
            skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
            file.write_all_at(
                &skip,
                crate::distributed::group::packed::page_ceil(offset + frame.len() as u64),
            )
            .unwrap();
            let Response::LiveAdopted(_) = extent_exchange(
                node,
                Request::AdoptLiveExtent {
                    epoch: 1,
                    token: leased.extent.token,
                    through: leased.extent.start + frame.len() as u64,
                    close: true,
                },
            ) else {
                panic!("expected adopted history")
            };
            if sequence + 1 < extents {
                let Response::LiveLeased(next) = extent_exchange(node, Request::lease(1)) else {
                    panic!("expected next lease")
                };
                leased = next;
            }
        }
        fence_prepared(node, 2);
        first
    }

    /// Exports the owner holds for a fenced epoch's first file, which the
    /// fence prepares and exports in the background. `owned_namespace_count`
    /// includes it until that epoch ends.
    const FENCED_FIRST_FILE_EXPORT: u64 = 1;

    /// Fence `epoch`, then wait until its first prepared file is published,
    /// so export counts do not depend on the background preparation's timing.
    fn fence_prepared(node: &StorageNode, epoch: u64) {
        fence(node, epoch).unwrap();
        let log = node.log_for_test(epoch);
        wait_prepared(&log, 1);
    }

    fn target_stats(node: &StorageNode) -> crate::distributed::nvmeof::LiveTargetStats {
        node.with_live_target(|target| target.stats()).unwrap()
    }

    #[test]
    fn trim_finishes_retired_tombstones_after_owner_restart() {
        use crate::distributed::storage::{RetireProof, RetirementOutcome};
        use crate::distributed::tcp::generation_control::TrimRequest;

        let temp = tempdir::TempDir::new("trim-retired-tombstones").unwrap();
        let root = temp.path();
        let configfs = root.join("configfs");
        let state_dir = root.join("target");
        fs::create_dir(&configfs).unwrap();
        fs::create_dir(&state_dir).unwrap();
        for directory in ["hosts", "ports", "subsystems"] {
            fs::create_dir(configfs.join(directory)).unwrap();
        }
        let mut config = config(&root.join("node"));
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
            state_dir: state_dir.clone(),
            commissioning_port_id: 43,
            commissioning_service: 4421,
        });
        let reopen = || {
            StorageNode::bench_open_live_fixture(config.clone(), metrics(), configfs.clone())
                .unwrap()
        };
        let node = reopen();
        fence(&node, 1).unwrap();
        leased_history(&node, &config, 12);
        let log = node.source_log_for_test(2, 1);
        let proofs: Vec<_> = log
            .wal_file_page(None, 256)
            .unwrap()
            .into_iter()
            .map(|file_start| RetireProof {
                file_start,
                inode: None,
                seal_generation: None,
            })
            .collect();
        // Stop after the retirement root and unlink, before target cleanup.
        assert_eq!(
            log.retire_sealed_stream_files(&proofs).unwrap(),
            RetirementOutcome::Completed
        );
        let pending = log.pending_file_retirements();
        let victim = pending
            .iter()
            .filter(|file| file.start != 0)
            .map(|file| log.wal_file_path(file.start))
            .find(|path| {
                node.with_live_target(|target| target.sealed_file(path).unwrap().is_some())
            })
            .expect("a tombstone beyond the first WAL file");
        assert!(
            pending
                .iter()
                .all(|file| !log.wal_file_path(file.start).exists())
        );
        let generation_path = victim.parent().unwrap();
        let sealed = state_dir.join("sealed");
        let (marker, marker_bytes) = fs::read_dir(&sealed)
            .unwrap()
            .find_map(|entry| {
                let path = entry.unwrap().path();
                let bytes = fs::read(&path).unwrap();
                let identity: LiveFileIdentity = serde_json::from_slice(&bytes[4..]).unwrap();
                (identity.path == victim).then_some((path, bytes))
            })
            .unwrap();
        drop(log);
        drop(node);

        let node = reopen();
        fence(&node, 3).unwrap();
        let trim = |authority_generation| {
            Request::TrimGeneration(TrimRequest {
                authority_generation,
                generation: 1,
            })
        };
        fs::write(&marker, b"bad").unwrap();
        let err = node.handle(trim(3), TcpLimits::default()).err().unwrap();
        assert!(
            err.to_string().contains("truncated sealed WAL marker"),
            "{err}"
        );
        assert!(generation_path.is_dir());
        assert_eq!(
            node.source_log_for_test(3, 1).pending_file_retirements(),
            pending
        );
        fs::write(&marker, marker_bytes).unwrap();
        drop(node);

        let node = reopen();
        fence(&node, 4).unwrap();
        assert!(
            matches!(node.handle(trim(4), TcpLimits::default()).unwrap(), Response::TrimGeneration(reply) if reply.generation == 1)
        );
        assert!(!generation_path.exists());
        assert!(!marker.exists());
        assert!(node.with_live_target(|target| target.sealed_file(&victim).unwrap().is_none()));
        shutdown(&node, 4);
    }

    /// The packed layout's extent tail must not stop the owner's replay page.
    ///
    /// The rehearsal's cycle-1 open failed with `replay source failed: owner
    /// replay page: Invalid("replay position is not a frame boundary")`. A
    /// packed extent ends its last frame inside a page, pads the page with
    /// zeros and places the tail marker at the next page boundary, so the
    /// replay scan reached a zero header inside a page. This drives the same
    /// request through the owner's control handler with real files: two packed
    /// extents, the fence that seals the stream, and one history page from 0
    /// across the rollover.
    #[test]
    fn a_history_page_crosses_a_packed_extent_tail_into_the_successor() {
        use crate::distributed::group::LiveFrame;
        let temp = tempdir::TempDir::new("packed-history-page").unwrap();
        let (config, node) = open_live(temp.path());
        let mut stream = crate::distributed::storage::log_stream(&config.partition);
        stream.epoch = 1;
        let mut sequence = 0u64;
        let mut end = 0;
        let mut leased = lease(&node, 1);
        for extent_index in 0..2 {
            let mut page = vec![0u8; 4096];
            let mut fill = 0usize;
            for _ in 0..2 {
                let frame = LiveFrame::new(
                    vec![batch(&config, 1, sequence)],
                    config.partition.group_limits,
                )
                .unwrap();
                frame
                    .encode_into_at(&stream, leased.extent.start, &mut page, fill)
                    .unwrap();
                fill += frame.len();
                sequence += 1;
            }
            assert!(
                fill < 4096,
                "premise: the extent's last frame ends inside a page"
            );
            let extent = &leased.extent;
            let file = fs::OpenOptions::new()
                .write(true)
                .open(&extent.segment.path)
                .unwrap();
            file.write_all_at(&page, extent.start % extent.segment.bytes)
                .unwrap();
            end = extent.start + fill as u64;
            let marker = crate::distributed::group::packed::page_ceil(end);
            if marker < extent.end {
                let mut skip = [0u8; 4096];
                skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
                file.write_all_at(&skip, marker % extent.segment.bytes)
                    .unwrap();
            }
            let token = extent.token;
            let Response::LiveAdopted(_) = extent_exchange(
                &node,
                Request::AdoptLiveExtent {
                    epoch: 1,
                    token,
                    through: end,
                    close: true,
                },
            ) else {
                panic!("expected adopted history")
            };
            if extent_index == 0 {
                let Response::LiveLeased(next) = extent_exchange(&node, Request::lease(1)) else {
                    panic!("expected next lease")
                };
                leased = next;
            }
        }
        // The fence seals epoch 1's stream; the history page below is the
        // owner's recovery read of that sealed stream.
        fence(&node, 2).unwrap();
        let Response::LiveRecovery(page) = extent_exchange(
            &node,
            Request::ReplayLiveWal {
                authority_epoch: 2,
                source_epoch: 1,
                from: live_wire::ReplayCursor::at(0),
                limit: 16,
                require_end: end,
            },
        ) else {
            panic!("expected WAL history page")
        };
        let versions: Vec<u64> = page
            .batches
            .iter()
            .map(|entry| entry.receipt.version.sequence)
            .collect();
        assert_eq!(
            versions,
            vec![0, 1, 2, 3],
            "the history page crosses the packed tail and returns both extents' frames"
        );
        assert!(page.next.is_none(), "the page covers the whole stream");
        shutdown(&node, 2);
    }

    #[test]
    fn retained_history_stays_readonly_and_lifecycle_revocation_allows_retirement() {
        for lifecycle in ["seal", "retire", "final"] {
            let temp = tempdir::TempDir::new("retained-history-lifecycle").unwrap();
            let (config, node) = open_live(temp.path());
            let segment = &leased_history(&node, &config, 1);
            assert!(target_stats(&node).owned_namespace_count > 0);
            node.with_lifecycle(|inventory, slot| {
                let target = slot.as_mut().unwrap();
                assert_eq!(
                    NodeInventory::publish_permanent_segment(inventory, target, segment, false)
                        .err()
                        .unwrap()
                        .to_string(),
                    "live segment identity or access changed"
                );
                let (binding, created) =
                    NodeInventory::publish_permanent_segment(inventory, target, segment, true)
                        .unwrap();
                assert!(!created, "a sealed page reused its existing export");
                assert!(binding.readonly, "a sealed page stayed read-only");
            });
            assert_eq!(
                fence(&node, 1).err().unwrap().to_string(),
                "fencing generation 1 already fenced or sealed (owner high-water 2)"
            );
            match lifecycle {
                "seal" => {
                    assert!(matches!(
                        extent_exchange(&node, Request::Seal { epoch: 2 }),
                        Response::Sealed
                    ));
                    assert!(target_stats(&node).owned_namespace_count > 0);
                    fence(&node, 3).unwrap();
                    assert!(matches!(
                        extent_exchange(
                            &node,
                            Request::RetireWalFiles {
                                authority_epoch: 3,
                                epoch: 1,
                                files: vec![crate::distributed::storage::RetireProof {
                                    file_start: 0,
                                    inode: None,
                                    seal_generation: None,
                                }],
                                witness: None,
                            }
                        ),
                        Response::Retired(RetirementOutcome::Completed)
                    ));
                    shutdown(&node, 3);
                }
                "retire" => {
                    assert!(matches!(
                        extent_exchange(
                            &node,
                            Request::RetireWalFiles {
                                authority_epoch: 2,
                                epoch: 1,
                                files: vec![crate::distributed::storage::RetireProof {
                                    file_start: 0,
                                    inode: None,
                                    seal_generation: None,
                                }],
                                witness: None,
                            }
                        ),
                        Response::Retired(RetirementOutcome::Completed)
                    ));
                    shutdown(&node, 2);
                }
                "final" => {
                    // Exercise final teardown directly, rather than letting
                    // the preceding Seal request do the only revocation.
                    let stats = node.control.finish_live_target_shutdown().unwrap();
                    assert_eq!(stats.owned_namespace_count, 0);
                }
                _ => unreachable!(),
            }
            assert_eq!(target_stats(&node).owned_namespace_count, 0);
            if lifecycle != "final" {
                assert!(!segment.path.exists(), "retirement must unlink the WAL");
            }
        }
    }

    fn assert_recovered(node: &StorageNode, config: &NodeConfig, receipts: &[Receipt]) {
        let log = node
            .inventory
            .lock()
            .live_recovery_log(2, 1)
            .unwrap()
            .unwrap();
        assert_eq!(log.receipt_count(), receipts.len());
        for (sequence, receipt) in receipts.iter().enumerate() {
            let reference = batch(config, 1, sequence as u64)
                .record_reference(receipt.address, 0)
                .unwrap();
            log.validate_durable_record_reference(&reference).unwrap();
            assert!(matches!(
                log.read_record(&reference).unwrap(),
                crate::distributed::codec::Mutation::Put { key, value, .. }
                    if key.as_ref() == b"key1"
                        && value.as_ref() == vec![sequence as u8; 32].as_slice()
            ));
        }
    }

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
            let first_end =
                (first.address.offset + u64::from(first.address.len)).next_multiple_of(8);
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

    pub(in crate::distributed::tcp::control) fn reopen_live(
        root: &std::path::Path,
        mut config: NodeConfig,
    ) -> Arc<StorageNode> {
        config.live_target = Some(LiveTargetConfig {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            host_nqn: crate::distributed::tcp::host_identity::effective_host_nqn(
                &config.partition.inventory.database,
                config.partition.partition,
            ),
            port_id: 42,
            state_dir: root.join("target"),
            commissioning_port_id: 43,
            commissioning_service: 4421,
        });
        crate::distributed::tcp::inventory::with_live_target_fixture(root.join("configfs"), || {
            StorageNode::open(config, metrics())
        })
        .unwrap()
    }

    pub(in crate::distributed::tcp::control) fn extent_exchange(
        node: &StorageNode,
        request: Request,
    ) -> Response {
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(command(node, 1, request, 4096, &completed).is_ok());
        receive(&completions, 1).response.unwrap()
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
                assert!(
                    queue.work.iter().any(|work| work.id == 2
                        && matches!(work.request, Request::Fence { epoch: 2, .. }))
                );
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
            node.set_durability(DurabilityConfig::default()).unwrap();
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
        // nor the drain may grow with such files, at a fence or at a lease
        // lapse. Each still gets its sealed marker.
        const POSITION_FILE: u64 = 40;
        for lapsed in [false, true] {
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
                if lapsed {
                    super::super::super::inventory::lease::protect_lapsed_epoch(inventory, slot, 1)
                        .unwrap();
                }
            });
            drop(log);
            fence(&node, 2).unwrap();
            assert_eq!(
                node.with_live_target(|target| target.drains),
                2,
                "lapsed={lapsed}"
            );
            let protected: Vec<u64> = node
                .inventory
                .lock()
                .live_binding_snapshot()
                .into_iter()
                .filter(|((epoch, _), _, writable)| *epoch == 1 && !writable)
                .map(|((_, file), _, _)| file)
                .collect();
            assert_eq!(protected, [0, POSITION_FILE], "lapsed={lapsed}");
            for file in 0..=POSITION_FILE {
                let path = epoch_dir.join(format!("wal_{file:016x}"));
                let marked = node.with_live_target(|target| target.sealed_file(&path).unwrap());
                assert!(
                    marked.is_some(),
                    "lapsed={lapsed}: file {file} has no marker"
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
}

#[test]
fn protocol_rejects_the_previous_version() {
    let mut preface = std::io::Cursor::new(Vec::new());
    write_transport_mode(&mut preface, &Transport::TcpTrusted).unwrap();
    let mut preface = preface.into_inner();
    assert_eq!(PROTOCOL, 61);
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

#[path = "control_tests/lifetime_export_tests.rs"]
mod lifetime_export_tests;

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

#[test]
fn open_live_archive_is_single_barrier_and_disables_old_subsystems() {
    let temp = tempdir::TempDir::new("archive-open-barrier").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    let old_nqn = leased.binding.nqn.clone();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    node.stop_file_preparers_for_test();
    let old_stats = node.with_live_target(|target| target.stats()).unwrap();
    assert!(
        old_stats.owned_namespace_count > 0,
        "old subsystem must exist before archive"
    );
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(ready.epoch, 2);
    assert!(!ready.archive_shards.is_empty());
    assert!(ready.entry_count > 0);
    assert!(
        ready
            .archive_shards
            .iter()
            .all(|shard| shard.nqn.contains("sub-arch-"))
    );
    for port in [42, 43] {
        assert!(
            !temp
                .path()
                .join(format!("configfs/ports/{port}/subsystems/{old_nqn}"))
                .exists(),
            "old subsystem must lose its port links before ArchiveReady"
        );
    }
    node.join_archive_revoker_for_test().unwrap();
    assert!(
        !temp
            .path()
            .join("configfs/subsystems")
            .join(&old_nqn)
            .exists(),
        "the deferred teardown must remove the old subsystem"
    );
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 1,
        },
    ) else {
        panic!("expected archive page");
    };
    assert_eq!(page.entries.len(), 1);
    assert!(page.entries[0].uuid != [0; 16]);
    let key = (page.entries[0].generation, page.entries[0].file_index);
    assert!(
        node.inventory
            .lock()
            .live_binding_snapshot_for(key)
            .is_some(),
        "archive namespace must be published in live_bindings"
    );
    let after_stats = node.with_live_target(|target| target.stats()).unwrap();
    assert!(after_stats.owned_namespace_count >= ready.entry_count);
    assert!(
        after_stats.owned_namespace_count < old_stats.owned_namespace_count + ready.entry_count,
        "after={} old={} entries={}",
        after_stats.owned_namespace_count,
        old_stats.owned_namespace_count,
        ready.entry_count
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn consecutive_archive_opens_replace_previous_archive() {
    let temp = tempdir::TempDir::new("archive-consecutive-opens").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let mut previous_archive: Option<String> = None;
    for epoch in 2..=4u64 {
        assert!(matches!(
            live_fencing::extent_exchange(
                &node,
                Request::Fence {
                    epoch,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                }
            ),
            Response::Status(_)
        ));
        node.stop_file_preparers_for_test();
        let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
            &node,
            Request::OpenLiveArchive {
                epoch,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        ) else {
            panic!("expected archive ready at epoch {epoch}");
        };
        assert_eq!(ready.epoch, epoch);
        assert!(!ready.archive_shards.is_empty());
        let archive_nqn = ready.archive_shards[0].nqn.clone();
        assert!(archive_nqn.contains("sub-arch-"));
        if let Some(old) = &previous_archive {
            assert!(
                !temp
                    .path()
                    .join("configfs/ports/42/subsystems")
                    .join(old)
                    .exists(),
                "epoch {epoch}: previous archive subsystem must be unpublished before ArchiveReady"
            );
            node.join_archive_revoker_for_test().unwrap();
            assert!(
                !temp.path().join("configfs/subsystems").join(old).exists(),
                "epoch {epoch}: previous archive subsystem must be removed after deferred teardown"
            );
        }
        assert!(
            temp.path()
                .join("configfs/subsystems")
                .join(&archive_nqn)
                .exists(),
            "epoch {epoch}: new archive subsystem must exist"
        );
        previous_archive = Some(archive_nqn);
    }
    live_fencing::shutdown(&node, 4);
}

#[test]
fn ack_archive_retirement_waits_for_deferred_archive_teardown() {
    let temp = tempdir::TempDir::new("archive-retire-wait").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        Ok(())
    });
    node.set_archive_revoker_for_test(handle);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
    let request_node = node.clone();
    let request = std::thread::spawn(move || {
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                &request_node,
                1,
                Request::AckArchiveRetirement {
                    epoch: 1,
                    request_id: 1,
                    identities: Vec::new(),
                    map_revision: 1,
                },
                4096,
                &completed,
            )
            .is_ok()
        );
        let completion = receive(&completions, 1);
        done_tx.send(completion.response).unwrap();
    });
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("archive revoker started");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !node.archive_revoker_taken_for_test() {
        assert!(
            std::time::Instant::now() < deadline,
            "AckArchiveRetirement did not take the archive revoker handle"
        );
        std::thread::yield_now();
    }
    assert!(
        done_rx.try_recv().is_err(),
        "AckArchiveRetirement completed before the deferred teardown finished"
    );
    release_tx.send(()).unwrap();
    let response = done_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("AckArchiveRetirement completed after the deferred teardown");
    assert!(
        response.is_err(),
        "AckArchiveRetirement without an open archive must return an error"
    );
    request.join().unwrap();
    live_fencing::shutdown(&node, 1);
}

fn staged_archive_nqns(node: &StorageNode) -> Vec<String> {
    node.with_live_target(|target| target.owned_archive_subsystem_nqns().unwrap())
}

#[test]
fn seal_stages_next_archive_shard_unpublished_and_open_reuses_it() {
    use std::os::unix::fs::MetadataExt;
    let temp = tempdir::TempDir::new("archive-stage-reuse").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    assert_eq!(staged.len(), 1, "seal must stage one archive shard");
    let staged_nqn = staged[0].clone();
    assert!(staged_nqn.contains("sub-arch-0000000000000002"));
    assert!(
        !temp
            .path()
            .join("configfs/ports/42/subsystems")
            .join(&staged_nqn)
            .exists(),
        "staged shard must be unpublished"
    );
    let ns_dir = temp
        .path()
        .join("configfs/subsystems")
        .join(&staged_nqn)
        .join("namespaces/1");
    let inode_before = fs::symlink_metadata(&ns_dir).unwrap().ino();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(ready.archive_shards[0].nqn, staged_nqn);
    assert!(
        temp.path()
            .join("configfs/ports/42/subsystems")
            .join(&staged_nqn)
            .exists(),
        "published shard must be public"
    );
    let inode_after = fs::symlink_metadata(&ns_dir).unwrap().ino();
    assert_eq!(
        inode_before, inode_after,
        "open must reuse the staged shard instead of rebuilding it"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn staged_archive_epoch_mismatch_falls_back_to_full_build() {
    let temp = tempdir::TempDir::new("archive-stage-epoch").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    assert_eq!(staged.len(), 1);
    let staged_nqn = staged[0].clone();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 3,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let archive_nqn = ready.archive_shards[0].nqn.clone();
    assert!(archive_nqn.contains("sub-arch-0000000000000003"));
    assert_ne!(archive_nqn, staged_nqn);
    assert!(
        temp.path()
            .join("configfs/ports/42/subsystems")
            .join(&archive_nqn)
            .exists()
    );
    assert!(
        !temp
            .path()
            .join("configfs/ports/42/subsystems")
            .join(&staged_nqn)
            .exists(),
        "stale staged shard must be unpublished"
    );
    node.join_archive_revoker_for_test().unwrap();
    assert!(
        !temp
            .path()
            .join("configfs/subsystems")
            .join(&staged_nqn)
            .exists(),
        "stale staged shard must be torn down"
    );
    live_fencing::shutdown(&node, 3);
}

#[test]
fn staged_archive_set_mismatch_falls_back_to_full_build() {
    let temp = tempdir::TempDir::new("archive-stage-set").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    assert_eq!(staged.len(), 1);
    let staged_nqn = staged[0].clone();
    let ns_root = temp
        .path()
        .join("configfs/subsystems")
        .join(&staged_nqn)
        .join("namespaces");
    let mut entries: Vec<_> = fs::read_dir(&ns_root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    fs::remove_dir_all(entries.pop().unwrap()).unwrap();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(ready.archive_shards[0].nqn, staged_nqn);
    let ns_count = fs::read_dir(&ns_root).unwrap().count();
    assert_eq!(
        ns_count, ready.entry_count as usize,
        "rebuilt shard must match the actual archive set"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn staging_failure_does_not_quarantine_the_owner() {
    let temp = tempdir::TempDir::new("archive-stage-failure").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    node.with_live_target(|target| target.revoke_subsystems(&staged).unwrap());
    node.with_live_target(|target| {
        target.set_configfs_hook(Box::new(|_| {
            Err(io::Error::other("injected staging failure"))
        }));
    });
    assert!(
        node.with_lifecycle(|inventory, slot| NodeInventory::stage_next_archive(
            inventory, slot, 2
        ))
        .is_err(),
        "the injected staging failure must reach the staging path"
    );
    node.with_live_target(|target| target.set_configfs_hook(Box::new(|_| Ok(()))));
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready after a staging failure");
    };
    assert_eq!(ready.epoch, 2);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn failed_deferred_teardown_refuses_retirement_and_retries() {
    let temp = tempdir::TempDir::new("archive-retire-fail").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    assert_eq!(staged.len(), 1, "seal must stage one archive shard");
    let staged_nqn = staged[0].clone();
    let handle = std::thread::spawn(move || {
        Err((vec![staged_nqn], TcpError::new("injected teardown failure")))
    });
    node.set_archive_revoker_for_test(handle);
    node.with_live_target(|target| {
        target.set_configfs_hook(Box::new(|_| {
            Err(io::Error::other("injected teardown failure"))
        }));
    });
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            1,
            Request::AckArchiveRetirement {
                epoch: 1,
                request_id: 1,
                identities: Vec::new(),
                map_revision: 1,
            },
            4096,
            &completed,
        )
        .is_ok()
    );
    let completion = receive(&completions, 1);
    let error = match completion.response {
        Ok(_) => panic!("retirement must refuse while the deferred teardown fails"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("injected teardown failure"),
        "retirement must report the teardown cause: {error}"
    );
    // Clear the hook: the next attempt retries the teardown, succeeds, and
    // reaches the normal archive-not-open path.
    node.with_live_target(|target| target.set_configfs_hook(Box::new(|_| Ok(()))));
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            2,
            Request::AckArchiveRetirement {
                epoch: 1,
                request_id: 1,
                identities: Vec::new(),
                map_revision: 1,
            },
            4096,
            &completed,
        )
        .is_ok()
    );
    let completion = receive(&completions, 2);
    let error = match completion.response {
        Ok(_) => panic!("no archive is open for epoch 1"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("archive snapshot is not open"),
        "the retry must reach the normal archive-not-open path: {error}"
    );
    assert!(
        !temp
            .path()
            .join("configfs/subsystems")
            .join(&staged[0])
            .exists(),
        "the retried teardown must remove the staged shard"
    );
    live_fencing::shutdown(&node, 1);
}

#[test]
fn back_to_back_archive_open_does_not_wait_for_earlier_teardown() {
    let temp = tempdir::TempDir::new("archive-open-back-to-back").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(_) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready at epoch 2");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 2 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 3,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    // Block an earlier revoker on a channel, then open epoch 3. The open must
    // return ArchiveReady without joining the blocked worker.
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        Ok(())
    });
    node.set_archive_revoker_for_test(handle);
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready at epoch 3");
    };
    assert_eq!(ready.epoch, 3);
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the earlier revoker started");
    assert!(
        !node.archive_revoker_taken_for_test(),
        "the earlier revoker must still be queued while ArchiveReady returned"
    );
    release_tx.send(()).unwrap();
    node.join_archive_revoker_for_test().unwrap();
    live_fencing::shutdown(&node, 3);
}

#[test]
fn open_archive_waits_for_stager_and_keeps_current_shard_published() {
    let temp = tempdir::TempDir::new("archive-open-stager-race").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    node.set_before_stage_shard_hook(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    }));
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the stager started");
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let open_node = node.clone();
    let (open_done_tx, open_done_rx) = mpsc::sync_channel(1);
    let open = std::thread::spawn(move || {
        assert!(matches!(
            live_fencing::extent_exchange(
                &open_node,
                Request::Fence {
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                }
            ),
            Response::Status(_)
        ));
        let response = live_fencing::extent_exchange(
            &open_node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        );
        open_done_tx.send(()).unwrap();
        response
    });
    // The open must wait for the stager before returning.
    assert!(
        matches!(
            open_done_rx.recv_timeout(std::time::Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "OpenLiveArchive must wait for the stager before returning"
    );
    release_tx.send(()).unwrap();
    let response = open.join().unwrap();
    let Response::LiveArchiveReady(ready) = response else {
        panic!("expected archive ready");
    };
    let archive_nqn = ready.archive_shards[0].nqn.clone();
    assert!(
        temp.path()
            .join("configfs/ports/42/subsystems")
            .join(&archive_nqn)
            .exists(),
        "the current archive shard must stay published"
    );
    node.join_archive_stager_for_test();
    assert!(
        temp.path()
            .join("configfs/ports/42/subsystems")
            .join(&archive_nqn)
            .exists(),
        "a late stager must not unpublish the current archive shard"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn same_epoch_archive_open_retries_after_partial_sweep_failure() {
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let setup = |temp: &tempdir::TempDir| {
        let (_, node) = live_fencing::open_live(temp.path());
        let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1))
        else {
            panic!("expected live lease");
        };
        // Publish the fenced epoch's export before fencing it, so the old
        // writable subsystem is always present for the archive sweep to tear
        // down regardless of preparer scheduling.
        let old = node.log_for_test(1);
        live_fencing::wait_prepared(&old, 1);
        drop(old);
        assert!(matches!(
            live_fencing::extent_exchange(
                &node,
                Request::Fence {
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                }
            ),
            Response::Status(_)
        ));
        let next = node.log_for_test(2);
        live_fencing::wait_prepared(&next, 1);
        drop(next);
        node.stop_file_preparers_for_test();
        node
    };
    // Count the configfs steps a successful open takes before its reply, on a
    // twin node; the deferred teardown runs after it.
    let twin_temp = tempdir::TempDir::new("archive-retry-twin").unwrap();
    let twin = setup(&twin_temp);
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count_hook = {
        let count = count.clone();
        Box::new(move |_| {
            if thread::current().name() != Some("archive-revoker") {
                count.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        })
    };
    twin.with_live_target(|target| target.set_configfs_hook(count_hook));
    let Response::LiveArchiveReady(twin_ready) = live_fencing::extent_exchange(
        &twin,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready on twin");
    };
    let total_steps = count.load(Ordering::Relaxed);
    assert!(total_steps > 0);
    live_fencing::shutdown(&twin, 2);

    // Fail the last of them, the removal of an old port link, which the reply
    // waits for: the open is refused. Then retry the same epoch.
    let temp = tempdir::TempDir::new("archive-retry").unwrap();
    let node = setup(&temp);
    let fail_step = total_steps - 1;
    let fail_hook = {
        let mut seen = 0usize;
        Box::new(move |_| {
            if thread::current().name() == Some("archive-revoker") {
                return Ok(());
            }
            let current = seen;
            seen += 1;
            if current == fail_step {
                Err(std::io::Error::other("injected sweep failure"))
            } else {
                Ok(())
            }
        })
    };
    node.with_live_target(|target| target.set_configfs_hook(fail_hook));
    assert!(
        archive_exchange_error(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        )
        .to_string()
        .contains("injected sweep failure"),
        "the injected failure must reach the sweep"
    );
    node.with_live_target(|target| target.set_configfs_hook(Box::new(|_| Ok(()))));
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready on retry");
    };
    assert_eq!(ready.epoch, 2);
    assert_eq!(ready.map_revision, twin_ready.map_revision);
    assert_eq!(ready.archive_shards, twin_ready.archive_shards);
    assert_eq!(ready.entry_count, twin_ready.entry_count);
    live_fencing::shutdown(&node, 2);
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
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: leased.extent.end,
            }
        ),
        Response::Status(StatusReply::Database(status)) if status.unsynced_wal_bytes == 0
    ));
    live_fencing::shutdown(&node, 2);
}

/// The teardown of old subsystems runs after ArchiveReady: a failure there does
/// not fail the open, is retried, and shows in the target's error count.
#[test]
fn a_failed_deferred_teardown_is_retried_and_counted() {
    let temp = tempdir::TempDir::new("archive-teardown-retry").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    node.stop_file_preparers_for_test();
    let errors = node
        .with_live_target(|target| target.stats())
        .unwrap()
        .errors;
    node.with_live_target(|target| {
        let mut failed = false;
        target.set_configfs_hook(Box::new(move |_| {
            if !failed && thread::current().name() == Some("archive-revoker") {
                failed = true;
                return Err(io::Error::other("injected teardown failure"));
            }
            Ok(())
        }));
    });
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        ),
        Response::LiveArchiveReady(_)
    ));
    node.join_archive_revoker_for_test()
        .expect("the retry finishes the teardown");
    let old = temp
        .path()
        .join("configfs/subsystems")
        .join(&leased.binding.nqn);
    assert!(!old.exists(), "the old subsystem was not torn down");
    assert_eq!(
        node.with_live_target(|target| target.stats())
            .unwrap()
            .errors,
        errors + 1
    );
    live_fencing::shutdown(&node, 2);
}

fn archive_exchange_error(node: &StorageNode, request: Request) -> TcpError {
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(command(node, 1, request, 4096, &completed).is_ok());
    match receive(&completions, 1).response {
        Err(error) => error,
        Ok(_) => panic!("expected an error reply"),
    }
}

#[test]
fn fence_on_a_non_live_owner_reports_zero_controllers() {
    let temp = tempdir::TempDir::new("fence-non-live-report").unwrap();
    let config = config(&temp.path().join("node"));
    let node = open_node(&config);
    let Response::Status(StatusReply::Database(status)) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 1,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let report = status
        .fence_prepare
        .expect("fence must carry a prepare report");
    assert_eq!(
        report.current_controllers, 0,
        "a non-live stream has no current controllers"
    );
    assert_eq!(
        report.archive_owner_files, 0,
        "a fresh non-live owner has no retained sealed files"
    );
}

#[test]
fn fence_prepare_report_carries_archive_and_budget_fields() {
    let temp = tempdir::TempDir::new("archive-fence-report").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(StatusReply::Database(status)) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let report = status
        .fence_prepare
        .expect("fence must carry a prepare report");
    let retained = node
        .inventory
        .lock()
        .retained_archive_segments(2, None)
        .unwrap()
        .len() as u64;
    assert!(retained > 0, "the leased file must be retained");
    assert_eq!(
        report.archive_owner_files, retained,
        "the report counts every retained sealed file"
    );
    assert_eq!(
        report.current_controllers, 1,
        "a fresh epoch reserves one shard"
    );
    assert_eq!(report.max_mr, u64::MAX, "a TCP target has no MR limit");
    assert_eq!(report.max_qp, u64::MAX, "a TCP target has no QP limit");
    assert_eq!(
        report.current_write_geometry, None,
        "no write geometry was reported before the first archive open"
    );
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let Response::Status(StatusReply::Database(status)) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 3,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let report = status
        .fence_prepare
        .expect("fence must carry a prepare report");
    assert_eq!(
        report.current_write_geometry,
        Some(geometry),
        "the next fence reports the write geometry from the archive open"
    );
    let retained_at_three = node
        .inventory
        .lock()
        .retained_archive_segments(3, None)
        .unwrap()
        .len() as u64;
    assert_eq!(
        report.archive_owner_files, retained_at_three,
        "the archived epoch-1 files and the sealed epoch-2 file are retained"
    );
    let old_nqns: std::collections::BTreeSet<String> = node
        .inventory
        .lock()
        .live_binding_snapshot()
        .into_iter()
        .filter(|((binding_epoch, _), _, _)| *binding_epoch < 3)
        .map(|(_, binding, _)| binding.nqn)
        .collect();
    assert!(
        ready
            .archive_shards
            .iter()
            .all(|shard| old_nqns.contains(&shard.nqn)),
        "the epoch-2 archive shard is old at epoch 3"
    );
    live_fencing::shutdown(&node, 3);
}

#[test]
fn budget_refusal_keeps_its_typed_class_across_the_wire() {
    let error = TcpError::with_kind(
        io::ErrorKind::OutOfMemory,
        "controller budget exhausted: archive geometry 4/0/128",
    );
    let wire = WireError::from(&error);
    assert_eq!(wire.code, 9, "OutOfMemory must have its own wire code");
    let encoded = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&Response::Error(wire))
        .unwrap();
    let Response::Error(decoded) = wire_codec(HARD_FRAME_LIMIT)
        .deserialize::<Response>(&encoded)
        .unwrap()
    else {
        panic!("expected an error response");
    };
    let decoded = TcpError::from(decoded);
    assert_eq!(
        decoded.kind(),
        io::ErrorKind::OutOfMemory,
        "the coordinator must see the typed budget class: {decoded}"
    );
    assert!(
        decoded.to_string().contains("controller budget exhausted"),
        "{decoded}"
    );
}

#[test]
fn archive_open_refuses_budget_exhaustion_before_configfs() {
    let temp = tempdir::TempDir::new("archive-budget").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    node.inventory.lock().set_archive_budget(
        crate::distributed::nvmeof::target_accounting::ArchiveBudget {
            max_mr: 100,
            max_qp: 10,
            reserve_mr: 0,
            reserve_qp: 1,
        },
    );
    let before = node.with_live_target(|target| target.stats().unwrap().owned_namespace_count);
    let geometry = LiveQueueGeometry::default();
    let error = archive_exchange_error(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    );
    assert_eq!(
        error.kind(),
        io::ErrorKind::OutOfMemory,
        "budget refusal must be typed: {error}"
    );
    assert!(
        error.to_string().contains("controller budget exhausted"),
        "{error}"
    );
    let after = node.with_live_target(|target| target.stats().unwrap().owned_namespace_count);
    assert_eq!(
        after, before,
        "budget refusal must not create archive configfs objects"
    );
    assert!(
        node.inventory
            .lock()
            .live_archive_page(2, 1, None, 1, 1024)
            .is_err(),
        "no archive snapshot may be installed"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn zombie_controller_cannot_write_after_fence_and_archive() {
    let temp = tempdir::TempDir::new("archive-zombie-write").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    let old_nqn = leased.binding.nqn.clone();
    let segment = leased.extent.segment.clone();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let snapshot = node
        .inventory
        .lock()
        .live_binding_snapshot_for((1, 0))
        .expect("old binding must remain");
    assert!(
        !snapshot.1 && snapshot.0.readonly,
        "the fence must write-protect the old binding before any archive decision"
    );
    let write_protect = temp
        .path()
        .join("configfs/subsystems")
        .join(&old_nqn)
        .join("namespaces/1/write_protect");
    assert_eq!(
        fs::read_to_string(&write_protect).unwrap().trim(),
        "1",
        "the old namespace must be write-protected"
    );
    let identity = crate::distributed::nvmeof::live_target::LiveFileIdentity {
        path: segment.path.clone(),
        device: segment.device,
        inode: segment.inode,
        bytes: segment.bytes,
        block_size: segment.block_size,
    };
    let name = crate::distributed::nvmeof::live_storage::wal_export_name(
        1024,
        segment.database,
        segment.partition,
        segment.epoch,
        segment.file_index,
    );
    let error = node
        .with_live_target(|target| target.export_permanent(&name, identity, false))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("fenced WAL cannot be exported writable again"),
        "a zombie controller must not regain a writable export: {error}"
    );
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert!(
        ready
            .archive_shards
            .iter()
            .all(|shard| shard.state
                == crate::distributed::tcp::live_wire::ArchiveShardState::Active),
        "the open archive shard is active"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_open_refuses_a_marked_truncated_sealed_file() {
    let temp = tempdir::TempDir::new("archive-marked-truncated").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let path = leased.extent.segment.path.clone();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(4096)
        .unwrap();
    let geometry = LiveQueueGeometry::default();
    let refusal = || {
        archive_exchange_error(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        )
        .to_string()
    };
    // The first open takes the listing of the fence, so the export check
    // refuses the file; a retry lists again and the listing refuses it.
    let error = refusal();
    assert!(
        error.contains("WAL backing file identity, size or allocation changed"),
        "a file truncated after the fence must be refused, not skipped: {error}"
    );
    let error = refusal();
    assert!(
        error.contains("marked sealed WAL file has invalid geometry"),
        "a marked truncated file must be refused, not skipped: {error}"
    );
}

#[test]
fn archive_open_crash_cuts_recover_and_retry_returns_same_snapshot() {
    let steps = {
        let temp = tempdir::TempDir::new("archive-crash-count").unwrap();
        let (config, node) = live_fencing::open_live(temp.path());
        let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1))
        else {
            panic!("expected live lease");
        };
        // The test rewrites WAL files: the preparer of the lease must not
        // export one of them meanwhile. Waiting first makes its publication
        // part of every run, so all runs take the same configfs steps.
        live_fencing::wait_prepared(&node.log_for_test(1), 1);
        node.stop_file_preparers_for_test();
        let epoch_dir = config.root.join("epoch_0000000000000001");
        let file_bytes = config.partition.wal_file_bytes as usize;
        fs::write(
            epoch_dir.join("wal_0000000000000001"),
            vec![0u8; file_bytes],
        )
        .unwrap();
        node.with_lifecycle(|inventory, slot| {
            NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
        })
        .unwrap();
        let Response::Status(_) = live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
        ) else {
            panic!("expected fence status");
        };
        live_fencing::wait_prepared(&node.log_for_test(2), 1);
        node.stop_file_preparers_for_test();
        let count = Arc::new(AtomicUsize::new(0));
        let counter = count.clone();
        node.with_live_target(|target| {
            target.set_configfs_hook(Box::new(move |_| {
                // The deferred teardown runs after the reply.
                if thread::current().name() != Some("archive-revoker") {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            }))
        });
        let geometry = LiveQueueGeometry::default();
        let Response::LiveArchiveReady(first) = live_fencing::extent_exchange(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        ) else {
            panic!("expected archive ready");
        };
        let Response::LiveArchiveReady(second) = live_fencing::extent_exchange(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        ) else {
            panic!("same-epoch retry must return the cached snapshot");
        };
        assert_eq!(
            second.map_revision, first.map_revision,
            "same-epoch retry must return the identical snapshot revision"
        );
        assert_eq!(
            second.entry_count, first.entry_count,
            "same-epoch retry must return the identical snapshot"
        );
        count.load(Ordering::Relaxed)
    };
    assert!(steps > 0, "archive open mutated no configfs object");
    for step in 0..steps {
        let temp = tempdir::TempDir::new("archive-crash").unwrap();
        let (config, node) = live_fencing::open_live(temp.path());
        let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1))
        else {
            panic!("expected live lease");
        };
        // The test rewrites WAL files: the preparer of the lease must not
        // export one of them meanwhile. Waiting first makes its publication
        // part of every run, so all runs take the same configfs steps.
        live_fencing::wait_prepared(&node.log_for_test(1), 1);
        node.stop_file_preparers_for_test();
        let epoch_dir = config.root.join("epoch_0000000000000001");
        let file_bytes = config.partition.wal_file_bytes as usize;
        fs::write(
            epoch_dir.join("wal_0000000000000001"),
            vec![0u8; file_bytes],
        )
        .unwrap();
        node.with_lifecycle(|inventory, slot| {
            NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
        })
        .unwrap();
        let Response::Status(_) = live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
        ) else {
            panic!("expected fence status");
        };
        live_fencing::wait_prepared(&node.log_for_test(2), 1);
        node.stop_file_preparers_for_test();
        let mut seen = 0usize;
        let mut crashed = false;
        node.with_live_target(|target| {
            target.set_configfs_hook(Box::new(move |_| {
                if thread::current().name() == Some("archive-revoker") {
                    return Ok(());
                }
                if crashed {
                    return Err(io::Error::other("configfs mutation after injected crash"));
                }
                let current = seen;
                seen += 1;
                if current == step {
                    crashed = true;
                    return Err(io::Error::other("injected crash"));
                }
                Ok(())
            }))
        });
        let geometry = LiveQueueGeometry::default();
        let error = archive_exchange_error(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        );
        assert!(
            error.to_string().contains("injected crash") || error.to_string().contains("Invalid"),
            "step {step} did not reach the injected crash: {error}"
        );
        node.inventory
            .lock()
            .save_live_target_marker()
            .expect("the target marker must persist for reopen");
        drop(node);
        let reopened = live_fencing::reopen_live(temp.path(), config);
        let subsystems = temp.path().join("configfs/subsystems");
        let owned: Vec<_> = fs::read_dir(&subsystems)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains("sub-"))
            .collect();
        assert!(
            owned.is_empty(),
            "partial archive subsystem remained after step {step}: {owned:?}"
        );
        let Response::Status(_) = live_fencing::extent_exchange(
            &reopened,
            Request::Fence {
                epoch: 3,
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
        ) else {
            panic!("reopened owner must fence the next epoch after step {step}");
        };
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                &reopened,
                1,
                Request::OpenLiveArchive {
                    epoch: 3,
                    geometry,
                    archive_shards: 1,
                    write_geometry: geometry,
                },
                4096,
                &completed,
            )
            .is_ok()
        );
        let response = receive(&completions, 1)
            .response
            .unwrap_or_else(|error| panic!("next-epoch retry after step {step} failed: {error}"));
        let Response::LiveArchiveReady(ready) = response else {
            panic!("next-epoch retry after step {step} must return ready");
        };
        assert_eq!(ready.epoch, 3);
        assert!(ready.entry_count > 0, "retry must rebuild the snapshot");
        live_fencing::shutdown(&reopened, 3);
    }
}

#[test]
fn a_fence_and_its_archive_open_list_and_stat_each_retained_file_once() {
    let temp = tempdir::TempDir::new("archive-one-listing").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    node.stop_file_preparers_for_test();
    // Three listing pages of 256 files.
    const FILES: u64 = 3 * 256;
    let epoch_dir = config.root.join("epoch_0000000000000001");
    let file_bytes = config.partition.wal_file_bytes as usize;
    for index in 0..FILES {
        fs::write(
            epoch_dir.join(format!("wal_{index:016x}")),
            vec![0u8; file_bytes],
        )
        .unwrap();
    }
    node.with_lifecycle(|inventory, slot| {
        NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
    })
    .unwrap();
    let listing_counts =
        || node.with_lifecycle(|inventory, _| inventory.sealed_log_for_test(1).listing_counts());
    let before = listing_counts();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let fenced = listing_counts();
    assert_eq!(
        (fenced.0 - before.0, fenced.1 - before.1),
        (1, FILES),
        "the fence report reads the directory once and stats each file once"
    );
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(ready.entry_count, FILES);
    assert_eq!(
        listing_counts(),
        fenced,
        "the archive open takes the listing of the fence"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn a_retirement_after_the_fence_drops_its_listing() {
    let temp = tempdir::TempDir::new("archive-listing-retired").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    node.stop_file_preparers_for_test();
    fs::write(
        config
            .root
            .join("epoch_0000000000000001/wal_0000000000000001"),
        vec![0u8; config.partition.wal_file_bytes as usize],
    )
    .unwrap();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let Response::Retired(_) = live_fencing::extent_exchange(
        &node,
        Request::RetireWalFiles {
            authority_epoch: 2,
            epoch: 1,
            files: vec![crate::distributed::storage::RetireProof {
                file_start: 0,
                inode: None,
                seal_generation: None,
            }],
            witness: None,
        },
    ) else {
        panic!("expected retirement");
    };
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(ready.entry_count, 1, "the retired file is not exported");
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_open_builds_multiple_shards_for_more_than_1024_files() {
    let temp = tempdir::TempDir::new("archive-multi-shard").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    // The test rewrites WAL files: the preparer of the lease must not export
    // one of them meanwhile.
    node.stop_file_preparers_for_test();
    let epoch_dir = config.root.join("epoch_0000000000000001");
    let file_bytes = config.partition.wal_file_bytes as usize;
    for index in 0..1025u64 {
        fs::write(
            epoch_dir.join(format!("wal_{index:016x}")),
            vec![0u8; file_bytes],
        )
        .unwrap();
    }
    node.with_lifecycle(|inventory, slot| {
        NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
    })
    .unwrap();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 2,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(
        ready.archive_shards.len(),
        2,
        "1025 files must use two archive shards"
    );
    assert_eq!(ready.entry_count, 1025, "every retained file is archived");
    assert_eq!(ready.archive_shards[0].allocated_namespaces, 1024);
    assert_eq!(ready.archive_shards[1].allocated_namespaces, 1);
    let mut after = None;
    let mut seen = 0u64;
    loop {
        let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
            &node,
            Request::LiveArchiveMapPage {
                epoch: 2,
                map_revision: ready.map_revision,
                after,
                limit: 256,
            },
        ) else {
            panic!("expected archive page");
        };
        seen += page.entries.len() as u64;
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, 1025, "every archived file is paged exactly once");
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_installs_root_revokes_namespace_and_deletes_empty_shard() {
    let temp = tempdir::TempDir::new("archive-retirement").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    let entries = page.entries;
    let victims: Vec<_> = entries
        .iter()
        .map(
            |entry| crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
                generation: entry.generation,
                file_index: entry.file_index,
            },
        )
        .collect();
    let proofs: Vec<_> = entries
        .iter()
        .map(|entry| crate::distributed::storage::RetireProof {
            file_start: entry.file_index * config.partition.wal_file_bytes,
            inode: None,
            seal_generation: None,
        })
        .collect();
    let pending_ids: Vec<_> = entries
        .iter()
        .map(|entry| (entry.generation, entry.file_index))
        .collect();
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert_eq!(accepted.request_id, 1);
    assert_eq!(
        accepted.state,
        crate::distributed::tcp::live_wire::ArchiveRetirementPhase::PendingDetach
    );
    assert!(accepted.durable_root, "the durable root must be installed");
    assert_eq!(accepted.pending_ids, pending_ids);
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert_eq!(status.retired.len(), entries.len());
    assert!(
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Retiring),
        "every victim must be Retiring: {:?}",
        status.retired
    );
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(acked.identities, pending_ids);
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed),
        "every victim must be Removed: {:?}",
        status.retired
    );
    assert_eq!(
        status.shards[0].live_namespaces, 0,
        "the retired namespaces must leave the shard empty"
    );
    for entry in &entries {
        let archive_ns = temp
            .path()
            .join("configfs/subsystems")
            .join(&entry.archive_nqn)
            .join(format!("namespaces/{}", entry.nsid));
        assert!(
            !archive_ns.exists(),
            "the retired archive namespace must be removed"
        );
    }
    let archive_nqn = entries[0].archive_nqn.clone();
    assert!(
        temp.path()
            .join("configfs/subsystems")
            .join(&archive_nqn)
            .exists(),
        "the archive shard subsystem must remain until DeleteArchiveShard"
    );
    let Response::ArchiveShardDeleted(deleted) = live_fencing::extent_exchange(
        &node,
        Request::DeleteArchiveShard {
            epoch: 2,
            shard: 0,
            request_id: 2,
        },
    ) else {
        panic!("expected archive shard deleted");
    };
    assert_eq!(deleted.shard, 0);
    assert!(
        !temp
            .path()
            .join("configfs/subsystems")
            .join(&archive_nqn)
            .exists(),
        "the empty archive shard subsystem must be deleted"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_carryover_survives_coordinator_restart() {
    let temp = tempdir::TempDir::new("archive-retirement-carryover").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    let entry = page.entries[0].clone();
    let victim = crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
        generation: entry.generation,
        file_index: entry.file_index,
    };
    let proof = crate::distributed::storage::RetireProof {
        file_start: entry.file_index * config.partition.wal_file_bytes,
        inode: None,
        seal_generation: None,
    };
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims: vec![victim],
            proofs: vec![proof],
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(2)) else {
        panic!("expected epoch-2 lease");
    };
    node.stop_file_preparers_for_test();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 3,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready at epoch 3");
    };
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 3,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.retired.iter().any(|retired| {
            retired.generation == entry.generation
                && retired.file_index == entry.file_index
                && retired.state
                    == crate::distributed::tcp::live_wire::ArchiveRetirementState::Retiring
        }),
        "the durable root must appear in carryover status: {:?}",
        status.retired
    );
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 3,
            request_id: 1,
            identities: vec![(entry.generation, entry.file_index)],
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(
        acked.identities,
        vec![(entry.generation, entry.file_index)],
        "the durable root must complete after coordinator restart"
    );
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 3,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.retired.iter().any(|retired| {
            retired.generation == entry.generation
                && retired.file_index == entry.file_index
                && retired.state
                    == crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed
        }),
        "the completed retirement must be a Removed tombstone: {:?}",
        status.retired
    );
    live_fencing::shutdown(&node, 3);
}

#[test]
fn archive_retirement_owner_restart_completes_cleanup() {
    let temp = tempdir::TempDir::new("archive-retirement-owner-restart").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    let entry = page.entries[0].clone();
    let victim = crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
        generation: entry.generation,
        file_index: entry.file_index,
    };
    let proof = crate::distributed::storage::RetireProof {
        file_start: entry.file_index * config.partition.wal_file_bytes,
        inode: None,
        seal_generation: None,
    };
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims: vec![victim],
            proofs: vec![proof],
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(2)) else {
        panic!("expected epoch-2 lease");
    };
    node.stop_file_preparers_for_test();
    let retired_path = config
        .root
        .join(format!("epoch_{:016x}", entry.generation))
        .join(format!("wal_{:016x}", entry.file_index));
    node.inventory
        .lock()
        .save_live_target_marker()
        .expect("the target marker must persist for reopen");
    drop(node);
    let reopened = live_fencing::reopen_live(temp.path(), config);
    let Response::Status(_) = live_fencing::extent_exchange(
        &reopened,
        Request::Fence {
            epoch: 3,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &reopened,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready after restart");
    };
    assert!(
        ready.entry_count > 0,
        "the epoch-2 file must remain archived after owner restart"
    );
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &reopened,
        Request::LiveArchiveRetirementStatus {
            epoch: 3,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        !status.retired.iter().any(|retired| {
            retired.generation == entry.generation && retired.file_index == entry.file_index
        }),
        "owner restart must complete cleanup before the next coordinator polls: {:?}",
        status.retired
    );
    assert!(
        !retired_path.exists(),
        "owner restart must unlink the retired archive file"
    );
    assert!(
        reopened
            .inventory
            .lock()
            .sealed_log_for_test(entry.generation)
            .pending_file_retirements()
            .is_empty(),
        "owner restart must clear cleanup_pending"
    );
    live_fencing::shutdown(&reopened, 3);
}

fn archive_retirement_fixture(
    name: &str,
) -> (
    tempdir::TempDir,
    NodeConfig,
    Arc<StorageNode>,
    Vec<crate::distributed::tcp::live_wire::LiveArchiveEntry>,
    crate::distributed::tcp::live_wire::LiveArchiveReady,
) {
    let temp = tempdir::TempDir::new(name).unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    (temp, config, node, page.entries, ready)
}

fn archive_retirement_victims(
    entries: &[crate::distributed::tcp::live_wire::LiveArchiveEntry],
    wal_file_bytes: u64,
) -> (
    Vec<crate::distributed::tcp::live_wire::ArchiveRetirementVictim>,
    Vec<crate::distributed::storage::RetireProof>,
) {
    let victims = entries
        .iter()
        .map(
            |entry| crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
                generation: entry.generation,
                file_index: entry.file_index,
            },
        )
        .collect();
    let proofs = entries
        .iter()
        .map(|entry| crate::distributed::storage::RetireProof {
            file_start: entry.file_index * wal_file_bytes,
            inode: None,
            seal_generation: None,
        })
        .collect();
    (victims, proofs)
}

#[test]
fn archive_retirement_crash_after_root_install_cleans_up_on_restart() {
    let (temp, config, node, entries, _ready) =
        archive_retirement_fixture("archive-retire-root-crash");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let log = node
        .inventory
        .lock()
        .sealed_log_for_test(entries[0].generation);
    log.arm_crash_cut(crate::distributed::storage::CrashCut::RetireAfterRoot);
    drop(log);
    let error = archive_exchange_error(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    );
    assert!(
        error
            .to_string()
            .contains("injected seal or retirement crash"),
        "the root install crash must be injected: {error}"
    );
    node.inventory
        .lock()
        .save_live_target_marker()
        .expect("the target marker must persist for reopen");
    drop(node);
    let reopened = live_fencing::reopen_live(temp.path(), config.clone());
    for entry in &entries {
        let path = config
            .root
            .join(format!("epoch_{:016x}", entry.generation))
            .join(format!("wal_{:016x}", entry.file_index));
        assert!(
            !path.exists(),
            "owner restart must unlink the retired archive file"
        );
    }
    assert!(
        !config.root.join("tcp-node-archive-retirement-v1").exists(),
        "owner restart must remove the archive retirement ledger"
    );
    assert!(
        reopened
            .inventory
            .lock()
            .sealed_log_for_test(entries[0].generation)
            .pending_file_retirements()
            .is_empty(),
        "owner restart must clear cleanup_pending"
    );
    let Response::Status(_) = live_fencing::extent_exchange(
        &reopened,
        Request::Fence {
            epoch: 3,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let geometry = LiveQueueGeometry::default();
    let retained = reopened
        .inventory
        .lock()
        .retained_archive_segments(3, None)
        .unwrap()
        .len();
    let archive_shards = u32::try_from(retained.div_ceil(1024)).unwrap();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &reopened,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(
        ready.entry_count, retained as u64,
        "the retired files must not be archived"
    );
    live_fencing::shutdown(&reopened, 3);
}

#[test]
fn archive_retirement_crash_after_revoke_retries_idempotently() {
    let (_temp, config, node, entries, ready) =
        archive_retirement_fixture("archive-retire-revoke-crash");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let pending_ids: Vec<_> = entries
        .iter()
        .map(|entry| (entry.generation, entry.file_index))
        .collect();
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let log = node
        .inventory
        .lock()
        .sealed_log_for_test(entries[0].generation);
    log.arm_crash_cut(crate::distributed::storage::CrashCut::BeforeUnlink);
    let error = archive_exchange_error(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    );
    assert!(
        error
            .to_string()
            .contains("injected seal or retirement crash"),
        "the unlink crash must be injected: {error}"
    );
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Retiring),
        "a failed ack must leave the victims Retiring: {:?}",
        status.retired
    );
    assert_eq!(
        status.shards[0].live_namespaces,
        entries.len() as u32,
        "a failed ack must not decrement live_namespaces"
    );
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(acked.identities, pending_ids);
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed),
        "the retry must complete the retirement: {:?}",
        status.retired
    );
    assert_eq!(status.shards[0].live_namespaces, 0);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_crash_after_unlink_retries_idempotently() {
    let (_temp, config, node, entries, ready) =
        archive_retirement_fixture("archive-retire-unlink-crash");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let pending_ids: Vec<_> = entries
        .iter()
        .map(|entry| (entry.generation, entry.file_index))
        .collect();
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let log = node
        .inventory
        .lock()
        .sealed_log_for_test(entries[0].generation);
    log.arm_crash_cut(crate::distributed::storage::CrashCut::AfterDirectorySync);
    let error = archive_exchange_error(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    );
    assert!(
        error
            .to_string()
            .contains("injected seal or retirement crash"),
        "the directory-sync crash must be injected: {error}"
    );
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(acked.identities, pending_ids);
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed),
        "the retry must complete the retirement: {:?}",
        status.retired
    );
    assert_eq!(status.shards[0].live_namespaces, 0);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_ack_is_idempotent_after_cleanup() {
    let (_temp, config, node, entries, ready) =
        archive_retirement_fixture("archive-retire-ack-idempotent");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let pending_ids: Vec<_> = entries
        .iter()
        .map(|entry| (entry.generation, entry.file_index))
        .collect();
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    for _ in 0..2 {
        let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
            &node,
            Request::AckArchiveRetirement {
                epoch: 2,
                request_id: 1,
                identities: pending_ids.clone(),
                map_revision: ready.map_revision,
            },
        ) else {
            panic!("expected archive retirement acked");
        };
        assert_eq!(acked.identities, pending_ids);
    }
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert_eq!(status.shards[0].live_namespaces, 0);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_tears_down_multiple_shards() {
    let temp = tempdir::TempDir::new("archive-retire-multi-shard").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    // The test rewrites WAL files: the preparer of the lease must not export
    // one of them meanwhile.
    node.stop_file_preparers_for_test();
    let epoch_dir = config.root.join("epoch_0000000000000001");
    let file_bytes = config.partition.wal_file_bytes as usize;
    for index in 0..1025u64 {
        fs::write(
            epoch_dir.join(format!("wal_{index:016x}")),
            vec![0u8; file_bytes],
        )
        .unwrap();
    }
    node.with_lifecycle(|inventory, slot| {
        NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
    })
    .unwrap();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 2,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let mut entries = Vec::new();
    let mut after = None;
    loop {
        let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
            &node,
            Request::LiveArchiveMapPage {
                epoch: 2,
                map_revision: ready.map_revision,
                after,
                limit: 256,
            },
        ) else {
            panic!("expected archive page");
        };
        entries.extend(page.entries);
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(entries.len(), 1025);
    for (chunk_index, chunk) in entries.chunks(256).enumerate() {
        let request_id = chunk_index as u64 + 1;
        let (victims, proofs) = archive_retirement_victims(chunk, config.partition.wal_file_bytes);
        let pending_ids: Vec<_> = chunk
            .iter()
            .map(|entry| (entry.generation, entry.file_index))
            .collect();
        let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
            &node,
            Request::RetireArchiveFiles {
                epoch: 2,
                request_id,
                victims,
                proofs,
            },
        ) else {
            panic!("expected archive retirement accepted");
        };
        assert!(accepted.durable_root, "the durable root must be installed");
        let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
            &node,
            Request::AckArchiveRetirement {
                epoch: 2,
                request_id,
                identities: pending_ids.clone(),
                map_revision: ready.map_revision,
            },
        ) else {
            panic!("expected archive retirement acked");
        };
        assert_eq!(acked.identities, pending_ids);
    }
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.shards.iter().all(|shard| shard.live_namespaces == 0),
        "every archive shard must be empty: {:?}",
        status.shards
    );
    for shard in 0..2u32 {
        let Response::ArchiveShardDeleted(deleted) = live_fencing::extent_exchange(
            &node,
            Request::DeleteArchiveShard {
                epoch: 2,
                shard,
                request_id: 10 + u64::from(shard),
            },
        ) else {
            panic!("expected archive shard deleted");
        };
        assert_eq!(deleted.shard, shard);
    }
    for shard in &ready.archive_shards {
        assert!(
            !temp
                .path()
                .join("configfs/subsystems")
                .join(&shard.nqn)
                .exists(),
            "the empty archive shard subsystem must be deleted"
        );
    }
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_ack_deduplicates_identities() {
    let temp = tempdir::TempDir::new("archive-retire-ack-dedup").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    // The test rewrites WAL files: the preparer of the lease must not export
    // one of them meanwhile.
    node.stop_file_preparers_for_test();
    let epoch_dir = config.root.join("epoch_0000000000000001");
    let file_bytes = config.partition.wal_file_bytes as usize;
    fs::write(
        epoch_dir.join("wal_0000000000000001"),
        vec![0u8; file_bytes],
    )
    .unwrap();
    node.with_lifecycle(|inventory, slot| {
        NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
    })
    .unwrap();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    assert!(
        page.entries.len() >= 2,
        "need at least two archived files to detect a double decrement"
    );
    let entry = page.entries[0].clone();
    let victim = crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
        generation: entry.generation,
        file_index: entry.file_index,
    };
    let proof = crate::distributed::storage::RetireProof {
        file_start: entry.file_index * config.partition.wal_file_bytes,
        inode: None,
        seal_generation: None,
    };
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims: vec![victim],
            proofs: vec![proof],
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let identity = (entry.generation, entry.file_index);
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: vec![identity, identity],
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(
        acked.identities,
        vec![identity],
        "duplicate identities must be deduplicated"
    );
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert_eq!(
        status.shards[0].live_namespaces,
        page.entries.len() as u32 - 1,
        "duplicate identities must decrement live_namespaces once"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_ack_refuses_never_archived_identity() {
    let (_temp, config, node, entries, ready) =
        archive_retirement_fixture("archive-retire-never-archived");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let pending_ids: Vec<_> = entries
        .iter()
        .map(|entry| (entry.generation, entry.file_index))
        .collect();
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let bogus = (entries[0].generation, entries[0].file_index + 1000);
    let mut identities = pending_ids.clone();
    identities.push(bogus);
    let error = archive_exchange_error(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities,
            map_revision: ready.map_revision,
        },
    );
    assert_eq!(
        error.kind(),
        io::ErrorKind::NotFound,
        "a never-archived identity must be a typed NotFound: {error}"
    );
    assert!(
        error.to_string().contains("no archive state left"),
        "the error must name the missing archive state: {error}"
    );
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(acked.identities, pending_ids);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_post_restart_stale_requests_return_not_found() {
    let temp = tempdir::TempDir::new("archive-retire-post-restart-not-found").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    let entry = page.entries[0].clone();
    let victim = crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
        generation: entry.generation,
        file_index: entry.file_index,
    };
    let proof = crate::distributed::storage::RetireProof {
        file_start: entry.file_index * config.partition.wal_file_bytes,
        inode: None,
        seal_generation: None,
    };
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims: vec![victim],
            proofs: vec![proof],
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(2)) else {
        panic!("expected epoch-2 lease");
    };
    node.stop_file_preparers_for_test();
    node.inventory
        .lock()
        .save_live_target_marker()
        .expect("the target marker must persist for reopen");
    drop(node);
    let reopened = live_fencing::reopen_live(temp.path(), config);
    let Response::Status(_) = live_fencing::extent_exchange(
        &reopened,
        Request::Fence {
            epoch: 3,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &reopened,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready after restart");
    };
    let identity = (entry.generation, entry.file_index);
    let ack_error = archive_exchange_error(
        &reopened,
        Request::AckArchiveRetirement {
            epoch: 3,
            request_id: 1,
            identities: vec![identity],
            map_revision: ready.map_revision,
        },
    );
    assert_eq!(
        ack_error.kind(),
        io::ErrorKind::NotFound,
        "a stale ack after owner restart must be NotFound: {ack_error}"
    );
    assert!(
        ack_error.to_string().contains("no archive state left"),
        "the stale ack error must name the missing archive state: {ack_error}"
    );
    let retire_error = archive_exchange_error(
        &reopened,
        Request::RetireArchiveFiles {
            epoch: 3,
            request_id: 2,
            victims: vec![victim],
            proofs: vec![proof],
        },
    );
    assert_eq!(
        retire_error.kind(),
        io::ErrorKind::NotFound,
        "a stale retirement request after owner restart must be NotFound: {retire_error}"
    );
    assert!(
        retire_error.to_string().contains("no archive state left"),
        "the stale retirement error must name the missing archive state: {retire_error}"
    );
    live_fencing::shutdown(&reopened, 3);
}

#[test]
fn archive_retirement_status_wait_replies_immediately_on_change() {
    let (_temp, config, node, entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-immediate");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::WaitLiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: false,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
            wait_after_revision: 0,
            max_wait_ms: 5_000,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert_eq!(
        status.status_revision,
        entries.len() as u64,
        "the wait must reply immediately with the new revision"
    );
    assert_eq!(
        status.retired.len(),
        entries.len(),
        "the reply must carry the retired entries"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_status_wait_replies_at_deadline() {
    let (_temp, _config, node, _entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-deadline");
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::WaitLiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: false,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
            wait_after_revision: 0,
            max_wait_ms: 50,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert_eq!(
        status.status_revision, 0,
        "the deadline reply must carry the unchanged revision"
    );
    assert!(
        status.retired.is_empty(),
        "no retirement happened before the deadline"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_status_wait_wakes_many_waiters() {
    let (_temp, config, node, entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-many");
    let waiters = 8u64;
    let mut channels = Vec::new();
    for id in 1..=waiters {
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                &node,
                id,
                Request::WaitLiveArchiveRetirementStatus {
                    epoch: 2,
                    include_carryover: false,
                    after_status_revision: None,
                    after_retired: None,
                    limit: 256,
                    wait_after_revision: 0,
                    max_wait_ms: 5_000,
                },
                4096,
                &completed,
            )
            .is_ok()
        );
        channels.push((id, completions));
    }
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let (retire_completed, retire_completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            waiters + 1,
            Request::RetireArchiveFiles {
                epoch: 2,
                request_id: 1,
                victims,
                proofs,
            },
            4096,
            &retire_completed,
        )
        .is_ok()
    );
    let retire = receive(&retire_completions, waiters + 1);
    assert!(
        matches!(retire.response, Ok(Response::RetireArchiveFilesAccepted(_))),
        "the retirement must be accepted"
    );
    for (id, completions) in channels {
        let completion = receive(&completions, id);
        let Response::LiveArchiveRetirementStatus(status) = completion
            .response
            .unwrap_or_else(|error| panic!("waiter {id} failed: {error}"))
        else {
            panic!("waiter {id} must receive a status reply");
        };
        assert_eq!(
            status.status_revision,
            entries.len() as u64,
            "waiter {id} must wake on the status change"
        );
        assert_eq!(
            status.retired.len(),
            entries.len(),
            "waiter {id} must carry the retired entries"
        );
    }
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_status_wait_released_on_fence() {
    let (_temp, _config, node, _entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-fence");
    let (waiter_completed, waiter_completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            1,
            Request::WaitLiveArchiveRetirementStatus {
                epoch: 2,
                include_carryover: false,
                after_status_revision: None,
                after_retired: None,
                limit: 256,
                wait_after_revision: 0,
                max_wait_ms: 5_000,
            },
            4096,
            &waiter_completed,
        )
        .is_ok()
    );
    let (fence_completed, fence_completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            2,
            Request::Fence {
                epoch: 3,
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
            4096,
            &fence_completed,
        )
        .is_ok()
    );
    let fence = receive(&fence_completions, 2);
    assert!(
        matches!(fence.response, Ok(Response::Status(_))),
        "the fence must succeed"
    );
    let waiter = waiter_completions
        .recv_timeout(Duration::from_secs(2))
        .expect("fence must release the parked waiter before its deadline");
    assert_eq!(waiter.id, 1);
    let error = match waiter.response {
        Err(error) => error,
        Ok(_) => panic!("fence must close the archive epoch"),
    };
    assert!(
        error
            .to_string()
            .contains("archive snapshot is not open for this epoch"),
        "fence must return the epoch error: {error}"
    );
    live_fencing::shutdown(&node, 3);
}

#[test]
fn archive_retirement_status_wait_refuses_past_bound() {
    let (_temp, _config, node, _entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-bound");
    let mut channels = Vec::new();
    for id in 1..=16u64 {
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                &node,
                id,
                Request::WaitLiveArchiveRetirementStatus {
                    epoch: 2,
                    include_carryover: false,
                    after_status_revision: None,
                    after_retired: None,
                    limit: 256,
                    wait_after_revision: 0,
                    max_wait_ms: 5_000,
                },
                4096,
                &completed,
            )
            .is_ok()
        );
        channels.push((id, completions));
    }
    // A control queued after the waiters confirms all 16 are parked before the
    // seventeenth wait is submitted.
    let Response::LiveArchiveRetirementStatus(_) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: false,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    let (refused_completed, refused_completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            17,
            Request::WaitLiveArchiveRetirementStatus {
                epoch: 2,
                include_carryover: false,
                after_status_revision: None,
                after_retired: None,
                limit: 256,
                wait_after_revision: 0,
                max_wait_ms: 5_000,
            },
            4096,
            &refused_completed,
        )
        .is_ok()
    );
    let refused = receive(&refused_completions, 17);
    let error = match refused.response {
        Err(error) => error,
        Ok(_) => panic!("a wait past the bound must be refused"),
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::WouldBlock,
        "a wait past the bound must be a typed WouldBlock: {error}"
    );
    assert!(
        error.to_string().contains("waiters are full"),
        "the refusal must name the waiter bound: {error}"
    );
    live_fencing::shutdown(&node, 2);
}

/// Two control sessions can request the same prelease after a break: the new
/// session retries while the old session's request still runs at the owner.
/// Both must receive the one reservation, never a refusal that stops writes.
#[test]
fn concurrent_prelease_sessions_share_one_reservation() {
    use crate::distributed::durability::DurabilityConfig;
    use crate::distributed::storage::LivePausePoint;
    let temp = tempdir::TempDir::new("concurrent-prelease").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let log = node.inventory.lock().active(1).expect("the active log");
    log.attach_frontier(&DurabilityConfig::default())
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
            inventory::InlineExport::Lease,
        )
        .expect("the open extent is granted");
    let log = node.inventory.lock().active(1).expect("the active log");
    let (entered, resume) = log.pause_live(LivePausePoint::LeaseWaitingForPersistence);
    drop(log);
    let (first_reply, second_reply) = std::thread::scope(|scope| {
        let context = &node.control_context;
        let token = first.extent.token;
        let worker = scope.spawn(move || {
            context.lease_live_published(
                1,
                LiveGrant::Prelease { after: token },
                inventory::InlineExport::Prelease,
            )
        });
        entered
            .recv_timeout(PROGRESS_CAP)
            .expect("the first prelease waits in the cold persistence path");
        let second = context
            .lease_live_published(
                1,
                LiveGrant::Prelease { after: token },
                inventory::InlineExport::Prelease,
            )
            .expect("the concurrent prelease answers the existing reservation");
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
