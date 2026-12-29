//! Admission bounds and the scheduling of the control queue.

use super::*;

/// A reply is the last effect of an admitted command, so its holder must see
/// the admission released on every completion path: a successful exclusive
/// control and a failed exclusive control. Final target teardown relies on
/// this.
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
                    holder: Default::default(),
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                },
                true,
            ),
            // Epoch 2 is current now, so fencing back to 1 fails in the worker.
            (
                Request::Fence {
                    epoch: 1,
                    holder: Default::default(),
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
            queued: None,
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
            holder: Default::default(),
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
                    holder: Default::default(),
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
            let status = Request::Status {
                protocol: PROTOCOL,
                database: Some(config.partition.inventory.database),
            };
            assert!(command(&node, id as u64, status, 1, &completed).is_ok());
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
