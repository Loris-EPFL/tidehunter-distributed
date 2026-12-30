//! What a slow or retiring request holds back, and what it does not.

use super::*;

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
    *node.control_context.hooks.before_fence.lock() = Some(Box::new(move || {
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
    *node.control_context.hooks.before_open_live_exports.lock() = Some(Box::new(move || {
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

/// A fence that queues behind set-aside requests replies after all of
/// them: they go back ahead of it, in the order they arrived.
#[test]
fn a_fence_behind_set_aside_requests_replies_after_them() {
    let temp = tempdir::TempDir::new("fence-behind-set-aside").unwrap();
    let (config, node) = open_live(temp.path());
    let (resume, done, completions) = set_aside_behind_an_older_retirement(&config, &node);
    let fence = Request::Fence {
        epoch: 4,
        holder: Default::default(),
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
