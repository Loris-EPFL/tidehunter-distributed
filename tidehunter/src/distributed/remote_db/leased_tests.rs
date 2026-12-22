//! Real TCP control and local-file io_uring tests for the leased owner worker.
use super::*;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::hybrid::loader::{AllocationView, allocation_capacity};
use crate::distributed::tcp::leased_tests::{Fixture, leased_latencies};
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::sync::atomic::{AtomicBool, Ordering};

mod failed_merged_frame;
mod sync_tier;
mod write_window;

pub(super) fn worker(fixture: &Fixture, client: Client) -> (ClientWorker, Arc<AtomicBool>) {
    worker_with_capacity(fixture, client, 16)
}

fn worker_with_capacity(
    fixture: &Fixture,
    client: Client,
    capacity: usize,
) -> (ClientWorker, Arc<AtomicBool>) {
    worker_with_failure_context(
        fixture,
        client,
        capacity,
        Arc::new(std::sync::OnceLock::new()),
    )
}

fn worker_with_failure_context(
    fixture: &Fixture,
    client: Client,
    capacity: usize,
    first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
) -> (ClientWorker, Arc<AtomicBool>) {
    let max_pending = capacity.max(crate::distributed::tcp::APPEND_COMMAND_WINDOW);
    let completion = write_core::test_completion::TestCompletion::new(max_pending);
    worker_with_completion(
        fixture,
        client,
        capacity,
        first_failure,
        (completion.clone(), completion),
        true,
        None,
        LeasedSealPolicy {
            mode: LeasedSealMode::Adaptive,
            ..LeasedSealPolicy::default()
        },
    )
}

/// The same worker with an explicit inbox spin budget, for the spin tests.
fn worker_with_spin(
    fixture: &Fixture,
    client: Client,
    capacity: usize,
    inbox_spin: Duration,
) -> (ClientWorker, Arc<AtomicBool>) {
    let max_pending = capacity.max(crate::distributed::tcp::APPEND_COMMAND_WINDOW);
    let completion = write_core::test_completion::TestCompletion::new(max_pending);
    worker_with_completion_spin(
        fixture,
        client,
        capacity,
        Arc::new(std::sync::OnceLock::new()),
        (completion.clone(), completion),
        true,
        None,
        LeasedSealPolicy {
            mode: LeasedSealMode::Adaptive,
            ..LeasedSealPolicy::default()
        },
        inbox_spin,
    )
}

/// `completion` is the test reply sink and the route the worker calls.
#[allow(
    clippy::too_many_arguments,
    reason = "test helper: each argument is one independent worker knob a test sets directly"
)]
fn worker_with_completion(
    fixture: &Fixture,
    client: Client,
    capacity: usize,
    first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
    completion: (
        Arc<write_core::test_completion::TestCompletion>,
        Arc<dyn write_core::completion::AppendCompletion>,
    ),
    leased_submit_redrain: bool,
    before_submit: Option<SubmitSeam>,
    seal: LeasedSealPolicy,
) -> (ClientWorker, Arc<AtomicBool>) {
    worker_with_completion_spin(
        fixture,
        client,
        capacity,
        first_failure,
        completion,
        leased_submit_redrain,
        before_submit,
        seal,
        Duration::ZERO,
    )
}

/// `worker_with_completion` with an explicit inbox spin budget.
#[allow(
    clippy::too_many_arguments,
    reason = "test helper: each argument is one independent worker knob a test sets directly"
)]
fn worker_with_completion_spin(
    fixture: &Fixture,
    client: Client,
    capacity: usize,
    first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
    completion: (
        Arc<write_core::test_completion::TestCompletion>,
        Arc<dyn write_core::completion::AppendCompletion>,
    ),
    leased_submit_redrain: bool,
    before_submit: Option<SubmitSeam>,
    seal: LeasedSealPolicy,
    inbox_spin: Duration,
) -> (ClientWorker, Arc<AtomicBool>) {
    let (sink, route) = completion;
    let failure = Arc::new(AtomicBool::new(false));
    let max_pending = capacity.max(crate::distributed::tcp::APPEND_COMMAND_WINDOW);
    let mut worker = ClientWorker::start(
        client,
        capacity,
        failure.clone(),
        WorkerDiagnostics {
            timeout: Duration::from_secs(5),
            write_profile_limit: 0,
            write_profile: Arc::new(Mutex::new(WriteProfileSnapshot::default())),
            write_timeline: Arc::new(WriteTimeline::default()),
            first_failure,
            partition: fixture.config.partition.partition,
            policy: WorkerPolicy::new(
                fixture.config.partition.clone(),
                max_pending,
                crate::distributed::tcp::APPEND_COMMAND_WINDOW,
                leased_submit_redrain,
                seal,
                inbox_spin,
            )
            .unwrap(),
            before_submit,
        },
        route,
        Arc::new(AllocationView::new(1)),
        0,
        fixture.config.partition.inventory.epoch,
        allocation_capacity(64 * 1024 * 1024, 4096, max_pending),
    )
    .unwrap();
    worker.test_completion = Some(sink);
    (worker, failure)
}

/// The opt-in inbox spin replaces a park with a re-check. A worker started with
/// a generous budget is still spinning when the batch lands, so the batch is
/// drained without a park and the hit is counted.
#[test]
fn a_worker_spinning_on_its_inbox_drains_a_batch_without_a_park() {
    let fixture = Fixture::new(DurabilityTier::Native, 128 * 1024);
    let client = fixture.writer();
    let (worker, failure) = worker_with_spin(&fixture, client, 16, Duration::from_secs(30));
    // Enqueue until one batch lands inside the worker's spin. The first batches
    // only drive it into the idle branch; with a 30 s budget one of them must
    // meet the spin, so a full loop means the spin itself is broken.
    for sequence in 0..50u64 {
        if fixture.metrics.snapshot().counts.leased_inbox_spin_hits >= 1 {
            break;
        }
        let reply = worker
            .enqueue(1, vec![fixture.batch(sequence)])
            .expect("queued");
        let receipts = reply
            .recv_timeout(Duration::from_secs(30))
            .expect("the spun worker answers")
            .expect("the write succeeds");
        assert_eq!(receipts.len(), 1);
    }
    let counts = fixture.metrics.snapshot().counts;
    assert!(
        counts.leased_inbox_spin_hits >= 1,
        "the spin drained an entry: hits {} skips {}",
        counts.leased_inbox_spin_hits,
        counts.leased_inbox_spin_skips
    );
    assert!(!failure.load(Ordering::Acquire));
}

/// Without a budget the worker parks as before, so neither spin counter moves.
#[test]
fn a_worker_without_a_spin_budget_records_no_spin() {
    let fixture = Fixture::new(DurabilityTier::Native, 128 * 1024);
    let client = fixture.writer();
    let (worker, failure) = worker_with_spin(&fixture, client, 16, Duration::ZERO);
    let reply = worker.enqueue(1, vec![fixture.batch(0)]).expect("queued");
    let receipts = reply
        .recv_timeout(Duration::from_secs(30))
        .expect("the parked worker answers")
        .expect("the write succeeds");
    assert_eq!(receipts.len(), 1);
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(counts.leased_inbox_spin_hits, 0);
    assert_eq!(counts.leased_inbox_spin_skips, 0);
    assert!(!failure.load(Ordering::Acquire));
}

/// A group that becomes READY after the top-of-turn drain but before the frame
/// is formed: with the pre-submit re-drain it joins that turn's frame; without
/// it, it waits for the next frame, as the single drain did before the re-drain
/// existed. The seam runs in exactly that window, in the turn that is about to
/// submit, because the frame submission now precedes the reply release (F1a).
#[test]
fn leased_submit_redrain_switch_selects_the_frame_of_a_late_ready_group() {
    for redrain in [true, false] {
        let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
        let mut client = fixture.writer();
        client.leased_test_set_window(1);
        client.leased_test_hold_completions(&[1]);
        let capacity = 16;
        let sink = write_core::test_completion::TestCompletion::new(
            capacity.max(crate::distributed::tcp::APPEND_COMMAND_WINDOW),
        );
        let seam = SubmitSeam::default();
        let (worker, failure) = worker_with_completion(
            &fixture,
            client,
            capacity,
            Arc::new(std::sync::OnceLock::new()),
            (sink.clone(), sink.clone()),
            redrain,
            Some(seam.clone()),
            LeasedSealPolicy {
                mode: LeasedSealMode::Adaptive,
                ..LeasedSealPolicy::default()
            },
        );
        let batches: Vec<_> = (0..3).map(|n| fixture.batch(n)).collect();
        let first = worker.enqueue(1, vec![batches[0].clone()]).unwrap();
        // Flight 1 carries batch 0; its completion is reaped and held.
        let deadline = Instant::now() + Duration::from_secs(5);
        while worker.client.lock().leased_test_reaped_writes() == 0 {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        let mut guard = worker.client.lock();
        // The next turn drains batch 1 and stops at ALLOCATED batch 2. The seam
        // then makes batch 2 READY before that turn forms its frame, so only the
        // re-drain can carry it into the frame.
        let second = worker.enqueue(1, vec![batches[1].clone()]).unwrap();
        let third = sink.register(&batches[2..]).unwrap();
        let late = batches[2].clone();
        let (owner_sequence, _) = worker.queue.reserve(|| late.version().sequence);
        let queue = Arc::clone(&worker.queue);
        seam.arm(move || {
            queue.ready(owner_sequence, late.version().sequence, late, false);
        });
        guard.leased_test_release_held();
        drop(guard);
        for (batch, reply) in batches.iter().zip([first, second, third]) {
            let receipts = reply
                .recv_timeout(Duration::from_secs(60))
                .expect("the released flight replies")
                .expect("the released flight succeeds");
            assert_eq!(receipts.len(), 1);
            assert_eq!(receipts[0].appended().version(), batch.version());
        }
        assert!(
            seam.take().is_none(),
            "the seam must run in exactly one submitting turn: redrain={redrain}"
        );
        assert_eq!(
            *worker.accounting.formed_groups.lock(),
            [[0], [1], [2]],
            "redrain={redrain}"
        );
        assert_eq!(
            fixture.metrics.snapshot().counts.leased_frames,
            if redrain { 2 } else { 3 },
            "redrain={redrain}"
        );
        drop(worker);
        // Acquire observes any fatal outcome the worker published.
        assert!(!failure.load(Ordering::Acquire));
    }
}

#[test]
fn leased_worker_group_flush_replies_and_control_closes_the_open_extent() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 64 * 1024);
    let mut client = fixture.writer();
    client.leased_test_group_flush();
    client.leased_test_set_window(4);
    client.leased_test_single_batch_groups();
    client.leased_test_hold_completions(&[1, 2, 3, 4]);
    let (worker, failure) = worker(&fixture, client);
    let guard = worker.client.lock();
    let replies: Vec<_> = (0..8)
        .map(|sequence| worker.enqueue(1, vec![fixture.batch(sequence)]).unwrap())
        .collect();
    drop(guard);
    let deadline = Instant::now() + Duration::from_secs(5);
    while fixture.metrics.snapshot().counts.max_leased_in_flight < 4 {
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    for reply in &replies {
        assert!(matches!(reply.try_recv(), Err(mpsc::TryRecvError::Empty)));
    }
    worker.client.lock().leased_test_release_held();
    for (sequence, reply) in replies.into_iter().enumerate() {
        let receipt = reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap()[0];
        assert_eq!(
            receipt.appended().version(),
            fixture.batch(sequence as u64).version()
        );
    }
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(counts.leased_frames, 8);
    assert!(counts.leased_flushes > 0);
    assert_eq!(counts.leased_flushes, counts.leased_flush_samples);
    assert_eq!(counts.fua_writes + counts.leased_flush_covered_frames, 8);
    let (written, extent_open, _) = worker.client.lock().leased_test_frontier();
    // Premise: the group flush leaves a durable prefix behind, and it leaves
    // the leased extent open. A close before the control would make the
    // closed-extent claim below true for the wrong reason.
    assert!(written > 0, "the group flush must leave a durable prefix");
    assert!(
        extent_open,
        "the group flush must leave the leased extent open"
    );
    worker
        .client
        .lock()
        .leased_test_restore_expected_partition();
    let (reply, status) = mpsc::sync_channel(1);
    worker
        .send(Command::Control(Box::new(move |client| {
            let _ = reply.send(client.status());
        })))
        .unwrap();
    let result = status
        .recv_timeout(Duration::from_secs(5))
        .expect("the control reply returns");
    if let Err(error) = result {
        panic!("the control reply completes: {error}");
    }
    // `Command::Control` closes the leased extent at dispatch; the open-extent
    // premise above attributes this close to the control.
    assert!(!worker.client.lock().leased_test_frontier().1);
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn full_local_controls_wake_on_ready_and_keep_each_owner_fence() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let (worker, failure) = worker_with_capacity(&fixture, fixture.writer_without_ahead(), 1);
    let first = fixture.batch(0);
    let second = fixture.batch(1);
    let completion = worker.test_completion.as_ref().unwrap();
    let first_reply = completion.register(std::slice::from_ref(&first)).unwrap();
    let second_reply = completion.register(std::slice::from_ref(&second)).unwrap();
    let guard = worker.client.lock();
    let (first_owner, _) = worker.queue.reserve(|| first.version().sequence);
    let (observed, observations) = mpsc::sync_channel(2);
    let first_observed = observed.clone();
    let metrics = Arc::clone(&fixture.metrics);
    worker
        .send(Command::Control(Box::new(move |_| {
            let _ = first_observed.send((1, metrics.snapshot().counts.leased_frames));
        })))
        .unwrap();
    let (second_owner, _) = worker.queue.reserve(|| second.version().sequence);
    worker.queue.ready(
        second_owner,
        second.version().sequence,
        second.clone(),
        false,
    );
    let (entered, parked) = mpsc::sync_channel(1);
    let sender = worker.sender.as_ref().unwrap();
    sender.observe_full_park(entered);
    drop(guard);
    parked.recv_timeout(Duration::from_secs(5)).unwrap();
    let guard = worker.client.lock();
    let metrics = Arc::clone(&fixture.metrics);
    worker
        .send(Command::Control(Box::new(move |_| {
            let _ = observed.send((2, metrics.snapshot().counts.leased_frames));
        })))
        .unwrap();
    assert!(matches!(
        observations.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    // The earlier ALLOCATED entry held the local control; the later control
    // fills the bounded channel. READY must wake without a channel permit.
    worker
        .queue
        .ready(first_owner, first.version().sequence, first.clone(), false);
    assert!(matches!(
        sender.try_send(Command::QueueReady),
        Err(mpsc::TrySendError::Full(_))
    ));
    signal_worker_wake(&worker.worker_wake).unwrap();
    drop(guard);
    let first_receipts = first_reply
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    let second_receipts = second_reply
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    assert_eq!(first_receipts[0].appended().id(), first.id());
    assert_eq!(second_receipts[0].appended().id(), second.id());
    assert_eq!(
        observations.recv_timeout(Duration::from_secs(5)).unwrap(),
        (1, 1)
    );
    assert_eq!(
        observations.recv_timeout(Duration::from_secs(5)).unwrap(),
        (2, 2)
    );
    assert!(second_receipts[0].appended().address().offset >= 16384);
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

/// PR #62 P2: a pending adoption with no leased flight, and full local
/// controls behind an earlier ALLOCATED owner entry. The worker must keep its
/// 1 ms adoption cadence: after the owner replies, no sender, READY entry or
/// eventfd signal wakes it, yet it still harvests the adoption.
#[test]
fn full_local_controls_keep_driving_pending_adoption() {
    use crate::distributed::storage::LivePausePoint;
    let fixture = Fixture::new(DurabilityTier::Native, 128 * 1024);
    let mut client = fixture.writer();
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &WriteTimeline::default(), 2)
        .unwrap();
    client.wait_leased_control(&mut Vec::new(), None).unwrap(); // Initial prelease.
    let (entered, release) = fixture
        .node
        .log_for_test(1)
        .pause_live(LivePausePoint::FrameProbe);
    client.submit_leased_adoption(true).unwrap();
    let (worker, failure) = worker_with_capacity(&fixture, client, 1);
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let guard = worker.client.lock();
    // The earlier allocation stays ALLOCATED, so the control behind its
    // owner-sequence fence fills the one-entry local control metadata.
    let (fence, _) = worker.queue.reserve(|| 1);
    let (reply, control) = mpsc::sync_channel(1);
    worker
        .send(Command::Control(Box::new(move |_| {
            let _ = reply.send(());
        })))
        .unwrap();
    let (parked_entered, parked) = mpsc::sync_channel(1);
    let sender = worker.sender.as_ref().unwrap();
    sender.observe_full_park(parked_entered);
    let before = fixture.metrics.snapshot().counts.adoption_async_samples;
    drop(guard);
    let parked_full = parked.recv_timeout(Duration::from_secs(5));
    let pending_when_parked = worker.client.lock().leased_adoption_pending();
    let released = release.send(());
    // Liveness guard only: the harvest needs one 1 ms worker turn.
    let deadline = Instant::now() + Duration::from_secs(5);
    let harvested = loop {
        if fixture.metrics.snapshot().counts.adoption_async_samples != before {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        thread::yield_now();
    };
    let pending_after = worker.client.lock().leased_adoption_pending();
    let control_fenced = matches!(control.try_recv(), Err(mpsc::TryRecvError::Empty));
    let drain_batch = fixture.batch(1);
    let completion = worker.test_completion.as_ref().unwrap();
    let drained = completion
        .register(std::slice::from_ref(&drain_batch))
        .unwrap();
    worker.queue.ready(
        fence,
        drain_batch.version().sequence,
        drain_batch.clone(),
        false,
    );
    let _ = sender.try_send(Command::QueueReady);
    parked_full.unwrap();
    released.unwrap();
    assert!(pending_when_parked);
    assert!(
        harvested,
        "full local controls stalled the pending adoption"
    );
    assert!(!pending_after);
    assert!(control_fenced, "the control must wait behind its fence");
    control.recv_timeout(Duration::from_secs(5)).unwrap();
    drained
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_merges_ready_appends_and_splits_receipts_in_order() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut writer = fixture.writer();
    writer.leased_test_set_window(1);
    let (worker, failure) = worker(&fixture, writer);
    let batches: Vec<_> = (0..3).map(|n| fixture.batch(n)).collect();
    let client = worker.client.lock();
    let replies: Vec<_> = batches
        .iter()
        .map(|batch| worker.enqueue(1, vec![batch.clone()]).unwrap())
        .collect();
    drop(client);
    for (batch, reply) in batches.iter().zip(replies) {
        let receipts = reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].appended().id(), batch.id());
        assert_eq!(receipts[0].appended().version(), batch.version());
    }
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!((counts.leased_frames, counts.fua_writes), (1, 1));
    let client = worker.client.clone();
    drop(worker);
    assert!(!client.lock().leased_test_frontier().1);
    // Acquire observes the worker's fatal-outcome publication, if any.
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_clean_shutdown_closes_owner_allocation_guard() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let (worker, failure) = worker(&fixture, fixture.writer_without_ahead());
    receive(worker.enqueue(1, vec![fixture.batch(0)]).unwrap()).unwrap();
    let client = worker.client.clone();
    drop(worker);
    assert!(!client.lock().leased_test_frontier().1);
    assert_eq!(fixture.metrics.snapshot().counts.leased_skip_markers, 1);
    // A second real allocation succeeds only if the first guard was released.
    let mut next = fixture.client();
    let extent = next.lease_live_extent(1).unwrap();
    assert_eq!(extent.extent.start, 16384);
    // Acquire observes the worker's fatal-outcome publication, if any.
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_unknown_write_poison_stops_queued_commands() {
    for result in [Some(-libc::EIO), Some(2048), None] {
        for control_first in [false, true] {
            let fixture = Fixture::new(DurabilityTier::Native, 16384);
            let mut client = fixture.writer();
            if let Some(result) = result {
                client.leased_test_fail_write(result);
            } else {
                client.leased_test_timeout_write();
            }
            let (worker, failure) = worker(&fixture, client);
            let guard = worker.client.lock();
            let first = worker.enqueue(1, vec![fixture.batch(0)]).unwrap();
            let (reply, stats) = mpsc::sync_channel(1);
            let stats_command = Command::Stats(reply);
            let (reply, control) = mpsc::sync_channel(1);
            let control_command = Command::Control(Box::new(move |_| {
                let _ = reply.send(());
            }));
            // Queued typed commands behind the failed first frame, in both
            // orders: neither order may be dispatched.
            let commands = if control_first {
                [control_command, stats_command]
            } else {
                [stats_command, control_command]
            };
            for command in commands {
                worker.send(command).unwrap();
            }
            let later = worker.enqueue(1, vec![fixture.batch(1)]).unwrap();
            drop(guard);
            assert!(first.recv_timeout(Duration::from_secs(5)).unwrap().is_err());
            let error = later
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap_err();
            assert_eq!(error.uncertain_version, Some(fixture.batch(1).version()));
            // The worker drops the queued commands, and their reply senders, when
            // its fail-stop break leaves the loop. Stop it before asserting the
            // disconnect; the deleted test also dropped the worker before it read
            // the queued replies.
            drop(worker);
            assert!(matches!(
                stats.recv_timeout(Duration::from_secs(5)),
                Err(mpsc::RecvTimeoutError::Disconnected)
            ));
            assert!(matches!(
                control.recv_timeout(Duration::from_secs(5)),
                Err(mpsc::RecvTimeoutError::Disconnected)
            ));
            // Acquire observes the worker's fatal-outcome publication.
            assert!(failure.load(Ordering::Acquire));
            assert_eq!(fixture.metrics.snapshot().counts.leased_frames, 0);
            assert_eq!(fixture.metrics.snapshot().counts.unknown_writes, 1);
        }
    }
}

#[test]
fn leased_worker_harvests_last_adoption_while_idle() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = fixture.writer();
    // One request per frame: this test covers the idle harvest, not coalescing.
    client.leased_test_coalesce_every_frame();
    let (worker, failure) = worker(&fixture, client);
    receive(worker.enqueue(1, vec![fixture.batch(0)]).unwrap()).unwrap();
    // Progress wait on adoption counters.
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        let (_, _, pending) = worker.client.lock().leased_test_frontier();
        if fixture.metrics.snapshot().counts.adoption_async_exchanges == 1 && !pending {
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(fixture.node.log_for_test(1).appended_frontier(), 4096);
    assert_eq!(fixture.metrics.snapshot().counts.adoption_async_samples, 1);
    // Acquire observes the worker's fatal-outcome publication, if any.
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_failed_adoption_and_digest_mismatch_poison_while_idle() {
    for bad_token in [false, true] {
        let fixture = Fixture::new(DurabilityTier::Native, 16384);
        let mut client = fixture.writer();
        client.leased_test_coalesce_every_frame();
        client.leased_test_corrupt_adoption(bad_token);
        let (worker, failure) = worker(&fixture, client);
        receive(worker.enqueue(1, vec![fixture.batch(0)]).unwrap()).unwrap();
        // Progress wait on worker exit.
        let deadline = Instant::now() + PROGRESS_CAP;
        // Failure publication precedes channel teardown. Join only after the
        // actual worker exit, so append rejection does not race receiver drop.
        while !failure.load(Ordering::Acquire)
            || !worker.thread.lock().as_ref().unwrap().is_finished()
        {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        worker.stop().unwrap();
        assert!(worker.enqueue(1, vec![fixture.batch(1)]).is_err());
        assert_eq!(fixture.metrics.snapshot().counts.leased_frames, 1);
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(counts.adoption_async_samples, 0);
        assert_eq!(counts.adoption_settle_samples, 0);
        drop(worker);
    }
}

#[test]
fn leased_measurement_gate_observations_keep_warm_extent() {
    let mut cold_restarts = Vec::new();
    for (ahead, timeline) in [(false, false), (false, true), (true, false), (true, true)] {
        let fixture = Fixture::new(DurabilityTier::Native, 128 * 1024);
        let mut client = if ahead {
            fixture.writer()
        } else {
            fixture.writer_without_ahead()
        };
        let warmup = client
            .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &WriteTimeline::default(), 2)
            .unwrap()[0];
        // Complete the warmup driver's prelease and adoption before the gate.
        for _ in 0..2 {
            client.submit_leased_adoption(true).unwrap();
            client.wait_leased_control(&mut Vec::new(), None).unwrap();
        }
        let (worker, failure) = worker(&fixture, client);
        // A typed observation command; generic `Control` would close the extent.
        receive(worker.stats().unwrap()).unwrap();
        assert!(worker.client.lock().leased_test_frontier().1);
        // The gate can arm the owner timeline before taking read observations.
        // Neither typed command should terminate the warm extents.
        let before = fixture.metrics.snapshot().counts;
        if timeline {
            worker.control_handle().owner_timeline_arm(64).unwrap();
        }
        // A typed observation command; generic `Control` would close the extent.
        receive(worker.stats().unwrap()).unwrap();
        let gate = fixture.metrics.snapshot().counts;
        let open = worker.client.lock().leased_test_frontier().1;
        let measured = receive(worker.enqueue(1, vec![fixture.batch(1)]).unwrap()).unwrap()[0];
        let first = fixture.metrics.snapshot().counts;
        eprintln!(
            "lease_ahead={ahead} timeline={timeline}: gate open={open}, skips={}, synchronous closes={}, first-put leases={}",
            gate.leased_skip_markers - before.leased_skip_markers,
            gate.adoption_sync_exchanges - before.adoption_sync_exchanges,
            first.lease_exchanges - gate.lease_exchanges,
        );
        if !open
            || first.lease_exchanges != before.lease_exchanges
            || gate.leased_skip_markers != before.leased_skip_markers
            || gate.adoption_sync_exchanges != before.adoption_sync_exchanges
        {
            cold_restarts.push((ahead, timeline));
        }
        let log = fixture.node.log_for_test(1);
        for (sequence, receipt) in [(0, warmup), (1, measured)] {
            let batch = fixture.batch(sequence);
            let reference = batch
                .record_reference(receipt.appended().address(), 0)
                .unwrap();
            assert_eq!(log.read_record(&reference).unwrap(), batch.mutations()[0]);
        }
        drop(worker);
        assert!(!failure.load(Ordering::Acquire));
        // The worker is gone, but the owner may still publish its frontier
        // root asynchronously. Copy the WAL and root like a crash snapshot: a
        // temporary root renamed away during the copy did not exist at that
        // point of the snapshot.
        let recovered_root = tempdir::TempDir::new("leased-gate-recovery").unwrap();
        let stream = fixture.config.root.join("epoch_0000000000000001");
        for entry in std::fs::read_dir(stream).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            match std::fs::copy(entry.path(), recovered_root.path().join(entry.file_name())) {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("crash snapshot copy failed: {error}"),
            }
        }
        let recovered = crate::distributed::storage::PartitionLog::recover_live_sealed(
            recovered_root.path(),
            &fixture.config.partition,
            Metrics::new_in_enabled(&prometheus::Registry::new(), false),
            // These copied inodes were never exposed by a live target.
            || Ok(()),
        )
        .unwrap();
        for (sequence, receipt) in [(0, warmup), (1, measured)] {
            let batch = fixture.batch(sequence);
            let reference = batch
                .record_reference(receipt.appended().address(), 0)
                .unwrap();
            assert_eq!(
                recovered.read_record(&reference).unwrap(),
                batch.mutations()[0]
            );
        }
    }
    assert!(
        cold_restarts.is_empty(),
        "gate discarded warm extents: {cold_restarts:?}"
    );
}

#[test]
fn leased_worker_control_closes_extent_but_stats_does_not() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let (worker, failure) = worker(&fixture, fixture.writer_without_ahead());
    receive(worker.enqueue(1, vec![fixture.batch(0)]).unwrap()).unwrap();
    receive(worker.stats().unwrap()).unwrap();
    assert!(worker.client.lock().leased_test_frontier().1);
    assert_eq!(fixture.metrics.snapshot().counts.leased_skip_markers, 0);
    worker.control(|client| client.stats()).unwrap();
    assert!(!worker.client.lock().leased_test_frontier().1);
    assert_eq!(fixture.metrics.snapshot().counts.leased_skip_markers, 1);
    let receipt = receive(worker.enqueue(1, vec![fixture.batch(1)]).unwrap()).unwrap()[0];
    assert!(receipt.appended().address().offset >= 16384);
    drop(worker);
    // Acquire observes the worker's fatal-outcome publication, if any.
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_queued_stats_then_control_closes_at_dispatch() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let (worker, failure) = worker(&fixture, fixture.writer_without_ahead());
    let guard = worker.client.lock();
    let append = worker.enqueue(1, vec![fixture.batch(0)]).unwrap();
    let (reply, stats) = mpsc::sync_channel(1);
    worker.send(Command::Stats(reply)).unwrap();
    let (reply, control) = mpsc::sync_channel(1);
    worker
        .send(Command::Control(Box::new(move |client| {
            let _ = reply.send(client.leased_test_frontier().1);
        })))
        .unwrap();
    drop(guard);
    receive(append).unwrap();
    assert!(stats.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
    assert!(!control.recv_timeout(Duration::from_secs(5)).unwrap());
    assert_eq!(fixture.metrics.snapshot().counts.leased_skip_markers, 1);
    drop(worker);
    // Acquire observes a fatal outcome, if any, before accepting the test result.
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_queued_stats_then_seal_closes_at_dispatch() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let (worker, failure) = worker(&fixture, fixture.writer_without_ahead());
    let guard = worker.client.lock();
    let append = worker.enqueue(1, vec![fixture.batch(0)]).unwrap();
    let (reply, stats) = mpsc::sync_channel(1);
    worker.send(Command::Stats(reply)).unwrap();
    let sealed = worker.seal(1).unwrap();
    drop(guard);
    receive(append).unwrap();
    assert!(stats.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
    assert!(sealed.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
    assert!(!worker.client.lock().leased_test_frontier().1);
    assert_eq!(fixture.metrics.snapshot().counts.leased_skip_markers, 1);
    drop(worker);
    // Acquire observes a fatal outcome, if any, before accepting the test result.
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_timeout_detaches_dma_before_blocking_drain() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = fixture.writer();
    client.leased_test_timeout_write();
    let (entered, draining) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    client.leased_test_pause_drain(entered, resume);
    let (worker, failure) = worker(&fixture, client);
    let reply = worker.enqueue(1, vec![fixture.batch(0)]).unwrap();
    // The worker's production timeout is deliberate; these waits follow its
    // terminal reply and drain handshake, so they outlast that timeout (TST-9).
    assert!(reply.recv_timeout(PROGRESS_CAP).unwrap().is_err());
    draining.recv_timeout(PROGRESS_CAP).unwrap();
    let mut guard = worker
        .client
        .try_lock_for(PROGRESS_CAP)
        .expect("terminal drain must not hold the client mutex");
    assert!(
        guard.take_failed_live_writer().is_none(),
        "worker must own the detached DMA queue"
    );
    guard.close_live_writer(&mut Vec::new(), None).unwrap();
    assert_eq!(fixture.metrics.snapshot().counts.leased_write_samples, 0);
    assert_eq!(fixture.metrics.snapshot().counts.adoption_sync_exchanges, 0);
    drop(guard);
    release.send(()).unwrap();
    drop(worker);
    // Acquire observes the failure delivered before the detached drain.
    assert!(failure.load(Ordering::Acquire));
    // The detached drain completes the timed-out write on its own thread:
    // follow its counter instead of assuming the completion already ran.
    let deadline = Instant::now() + PROGRESS_CAP;
    while fixture.metrics.snapshot().counts.completed_write_ops == 0 {
        assert!(
            Instant::now() < deadline,
            "the timed-out write never completed after the drain"
        );
        thread::sleep(Duration::from_millis(1));
    }
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(leased_latencies(&counts), [(0, 0); 5]);
    assert_eq!(counts.completed_write_ops, 1);
    assert_eq!(counts.completed_write_bytes, 4096);
    assert_eq!((counts.failed_write_ops, counts.short_write_ops), (0, 0));
}

#[test]
fn leased_worker_completes_flight_while_adoption_pending_without_timer_wait() {
    use crate::distributed::storage::LivePausePoint;
    let fixture = Fixture::new(DurabilityTier::Synchronous, 64 * 1024);
    let mut client = fixture.writer();
    client.leased_test_set_window(1);
    // An adoption per frame keeps one request pending for the whole test.
    client.leased_test_coalesce_every_frame();
    let (entered, release) = fixture
        .node
        .log_for_test(1)
        .pause_live(LivePausePoint::FrameProbe);
    let (worker, failure) = worker(&fixture, client);
    receive(worker.enqueue(1, vec![fixture.batch(0)]).unwrap()).unwrap();
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let before = worker.client.lock().leased_test_flight_adoption_waits();
    for sequence in 1..=20 {
        let batch = fixture.batch(sequence);
        let version = batch.version();
        let replies = receive(worker.enqueue(1, vec![batch]).unwrap()).unwrap();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].appended().version(), version);
    }
    let waits = worker.client.lock().leased_test_flight_adoption_waits() - before;
    // CQE waits may time out on slow local storage. Only the adoption timer
    // wait with a frame in flight identifies the acknowledgement-path bug.
    release.send(()).unwrap();
    drop(worker);
    assert_eq!(waits, 0, "adoption timer blocked an in-flight frame");
    // Acquire observes the worker's fatal-outcome publication, if any.
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_database_shutdown_detaches_failed_skip_without_waking_idle_worker() {
    use super::pipeline_tests::Fixture as DatabaseFixture;
    use crate::key_shape::KeyType;
    for (result, already_poisoned) in [
        (Some(-libc::EIO), false),
        (Some(2048), false),
        (None, false),
        (None, true),
    ] {
        let fixture = DatabaseFixture::new_with_root(
            tempdir::TempDir::new("leased-shutdown").unwrap(),
            1,
            4096,
            KeyShape::new_single(4, 1, KeyType::uniform(1)),
            8,
            |config| {
                // Leave room after one 4 KiB frame for shutdown to write a skip
                // marker. Keep one live flight and no cache or flush batching.
                config.storage.batch_limits.max_operations = 8;
                config.storage.batch_limits.max_encoded_bytes = 8192;
                config.storage.group_limits.max_encoded_bytes = 16376;
                config.storage.fragment_bytes = 16384;
                config.storage.wal_file_bytes = 32768;
                config.storage.max_reference_metadata_bytes = 64 * 1024 * 1024;
                config.timeout = Duration::from_secs(5);
                config.max_admitted_batches = 16;
                config.max_pending_batches = 16;
                config.max_pending_bytes = 4 * 1024 * 1024;
                config.owner_append_occupancy = 1;
                config.read_cache_bytes = 0;
                config.read_memory_allowance_bytes = 64 * 1024 * 1024;
                config.read_lanes = Some(1);
                config.max_pending_reads = 4;
                config.max_pending_read_bytes = 128 * 1024;
                config.live_nvme.leased_write_window = Some(1);
                config.live_nvme.leased_flush_min_frame_bytes = 0;
                config.live_nvme.max_inflight_requests = 4;
                config.live_nvme.max_inflight_bytes = 128 * 1024;
                config.live_nvme.connect_timeout_ms = 1000;
                config.live_nvme.io_timeout_ms = 1000;
            },
            |_| {},
        );
        let database = fixture.open();
        let client = database.core.clients[0].client.clone();
        // One request per frame: the wait below covers the shutdown close, not
        // the coalescing threshold.
        client.lock().leased_test_coalesce_every_frame();
        let operation = fixture.operation(0, 0);
        database
            .write_batch(
                operation,
                vec![Mutation::Put {
                    keyspace: KeySpace(0),
                    key: b"key1"[..].into(),
                    value: vec![0; 32].into(),
                }],
            )
            .unwrap();
        let metrics = database.core.live_metrics.as_ref().unwrap().clone();
        // Progress wait on adoption counters.
        let deadline = Instant::now() + PROGRESS_CAP;
        loop {
            if metrics.snapshot().counts.adoption_async_exchanges == 1
                && !client.lock().leased_adoption_pending()
            {
                break;
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        let before = metrics.snapshot().counts;
        if already_poisoned {
            // An existing authority failure is visible before shutdown starts;
            // begin_failure is atomic-only and does not wake the idle worker.
            database
                .core
                .begin_failure(&LocalDbError::new("injected existing failure"));
            assert!(
                database
                    .core
                    .shutdown_with(|_| panic!("poison cannot seal"))
                    .is_err()
            );
            let after = metrics.snapshot().counts;
            assert_eq!(leased_latencies(&after), leased_latencies(&before));
            assert_eq!(after.completed_write_ops, before.completed_write_ops);
            assert_eq!(after.leased_skip_markers, 0);
            assert_eq!(after.adoption_sync_exchanges, 0);
            assert_eq!(after.metadata_requests, before.metadata_requests);
            continue;
        }
        let (entered, draining) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        {
            let mut client = client.lock();
            if let Some(result) = result {
                client.leased_test_fail_write(result);
            } else {
                client.leased_test_timeout_write();
            }
            client.leased_test_pause_drain(entered, resume);
        }
        // Skip the ordinary checkpoint so shutdown itself initiates the first
        // failing marker write while the healthy owner worker is idle. As the
        // removed `healthy = false`, a non-write failure (read poison) is the
        // primary shutdown error; write poison stays clear, so the close is a
        // normal close rather than a poisoned DMA retirement.
        database.core.test_hooks.lock().skip_shutdown_checkpoint = true;
        database.core.reads.poison();
        thread::scope(|scope| {
            let shutdown = scope.spawn(|| {
                database
                    .core
                    .shutdown_with(|_| panic!("a failed close must not seal"))
            });
            draining.recv_timeout(PROGRESS_CAP).unwrap();
            let mut guard = client
                .try_lock_for(Duration::from_secs(1))
                .expect("shutdown drain must release the client mutex");
            assert!(guard.take_failed_live_writer().is_none());
            guard.close_live_writer(&mut Vec::new(), None).unwrap();
            assert_eq!(
                leased_latencies(&metrics.snapshot().counts),
                leased_latencies(&before)
            );
            drop(guard);
            release.send(()).unwrap();
            let error = shutdown.join().unwrap().unwrap_err();
            assert!(
                error.to_string().contains("live writer drain failed"),
                "{error}"
            );
        });
        // Acquire observes shutdown's poison before any subsequent worker pass.
        assert!(database.core.concurrent_failure.load(Ordering::Acquire));
        let after = metrics.snapshot().counts;
        assert_eq!(leased_latencies(&after), leased_latencies(&before));
        assert_eq!(
            after.completed_write_ops,
            before.completed_write_ops + u64::from(result.is_none())
        );
        assert_eq!(
            after.completed_write_bytes,
            before.completed_write_bytes + if result.is_none() { 4096 } else { 0 }
        );
        assert_eq!(
            after.failed_write_ops,
            u64::from(result.is_some_and(|n| n < 0))
        );
        assert_eq!(after.short_write_ops, u64::from(result == Some(2048)));
        assert_eq!(
            after.short_write_bytes,
            if result == Some(2048) { 2048 } else { 0 }
        );
        // A retry may find that the failed queue has already been taken; it must
        // neither strand DMA nor double-publish the eventual terminal outcome.
        assert!(
            database
                .core
                .shutdown_with(|_| panic!("poison cannot seal"))
                .is_err()
        );
        let retried = metrics.snapshot().counts;
        assert_eq!(leased_latencies(&retried), leased_latencies(&before));
        assert_eq!(retried.completed_write_ops, after.completed_write_ops);
        assert_eq!(retried.completed_write_bytes, after.completed_write_bytes);
        assert_eq!(retried.failed_write_ops, after.failed_write_ops);
        assert_eq!(retried.short_write_ops, after.short_write_ops);
        assert_eq!(retried.short_write_bytes, after.short_write_bytes);
    }
}

#[test]
fn leased_database_shutdown_drain_failure_closes_healthy_idle_controllers() {
    use super::pipeline_tests::{Fixture as DatabaseFixture, LIVE_HOST_NQN};
    use crate::distributed::nvmeof::NvmeofTransport;
    use crate::distributed::nvmeof::live_connect::{ControllerAdoption, LiveConnectTarget};
    use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
    use crate::key_shape::KeyType;
    let fixture = DatabaseFixture::new_with_root(
        tempdir::TempDir::new("leased-drain-idle").unwrap(),
        1,
        4096,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        8,
        |config| {
            config.storage.batch_limits.max_operations = 8;
            config.storage.batch_limits.max_encoded_bytes = 8192;
            config.storage.group_limits.max_encoded_bytes = 16376;
            config.storage.fragment_bytes = 16384;
            config.storage.wal_file_bytes = 32768;
            config.storage.max_reference_metadata_bytes = 64 * 1024 * 1024;
            config.timeout = Duration::from_secs(5);
            config.max_admitted_batches = 16;
            config.max_pending_batches = 16;
            config.max_pending_bytes = 4 * 1024 * 1024;
            config.owner_append_occupancy = 1;
            config.read_cache_bytes = 0;
            config.read_memory_allowance_bytes = 64 * 1024 * 1024;
            config.read_lanes = Some(1);
            config.max_pending_reads = 4;
            config.max_pending_read_bytes = 128 * 1024;
            config.live_nvme.leased_write_window = Some(1);
            config.live_nvme.leased_flush_min_frame_bytes = 0;
            config.live_nvme.max_inflight_requests = 4;
            config.live_nvme.max_inflight_bytes = 128 * 1024;
            config.live_nvme.connect_timeout_ms = 1000;
            config.live_nvme.io_timeout_ms = 1000;
        },
        |_| {},
    );
    let database = fixture.open();
    let client = database.core.clients[0].client.clone();
    client.lock().leased_test_coalesce_every_frame();
    let operation = fixture.operation(0, 0);
    database
        .write_batch(
            operation,
            vec![Mutation::Put {
                keyspace: KeySpace(0),
                key: b"key1"[..].into(),
                value: vec![0; 32].into(),
            }],
        )
        .unwrap();
    let metrics = database.core.live_metrics.as_ref().unwrap().clone();
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        if metrics.snapshot().counts.adoption_async_exchanges == 1
            && !client.lock().leased_adoption_pending()
        {
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    let pool = database.core.live_pool.as_ref().expect("live pool");
    let busy_key = pool
        .entry_keys()
        .into_iter()
        .next()
        .expect("the writer's controller is cached");
    let busy_lease = pool
        .hold_entry_lease(&busy_key)
        .expect("the writer's controller lease is cached");
    let healthy_target = LiveConnectTarget {
        nqn: "nqn.2026-01.test:healthy-idle".into(),
        uuid: [9; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    let healthy_path = fixture.temp.path().join("healthy-wal");
    std::fs::File::create(&healthy_path)
        .unwrap()
        .set_len(4096)
        .unwrap();
    pool.register_local_target(&healthy_target, LiveNamespaceAccess::ReadOnly, healthy_path)
        .unwrap();
    let (healthy_lease, _, _) = pool
        .acquire_file(
            &healthy_target,
            LIVE_HOST_NQN,
            [1; 16],
            LiveNamespaceAccess::ReadOnly,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
            (0, 1, 0),
        )
        .unwrap();
    drop(healthy_lease);
    assert!(
        pool.entry_keys().contains(&healthy_target.nqn),
        "the healthy idle controller is cached before shutdown"
    );
    let (entered, draining) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    {
        let mut client = client.lock();
        client.leased_test_fail_write(-libc::EIO);
        client.leased_test_pause_drain(entered, resume);
    }
    database.core.test_hooks.lock().skip_shutdown_checkpoint = true;
    database.core.reads.poison();
    thread::scope(|scope| {
        let shutdown = scope.spawn(|| {
            database
                .core
                .shutdown_with(|_| panic!("a failed close must not seal"))
        });
        draining.recv_timeout(PROGRESS_CAP).unwrap();
        let mut guard = client
            .try_lock_for(Duration::from_secs(1))
            .expect("shutdown drain must release the client mutex");
        assert!(guard.take_failed_live_writer().is_none());
        guard.close_live_writer(&mut Vec::new(), None).unwrap();
        drop(guard);
        release.send(()).unwrap();
        let error = shutdown.join().unwrap().unwrap_err();
        assert!(
            error.to_string().contains("live writer drain failed"),
            "{error}"
        );
    });
    let keys_after = pool.entry_keys();
    assert!(
        !keys_after.contains(&healthy_target.nqn),
        "the healthy idle controller is closed despite the failed writer drain"
    );
    assert!(
        keys_after.contains(&busy_key),
        "the failed writer's controller is retained for recovery"
    );
    assert!(
        pool.is_closing(),
        "the drain-failed shutdown closes the pool to new acquisitions"
    );
    drop(busy_lease);
}

/// Local-file io_uring profile, not a hardware NVMe-oF measurement.
#[test]
#[ignore = "allocates a 10 GiB WAL file; requires at least 11 GiB free"]
fn leased_rotation_profile_native_geometry() {
    use crate::distributed::codec::Mutation;
    use crate::key_shape::{KeyShape, KeySpace};

    let fixture = Fixture::native_geometry();
    println!(
        "leased_rotation_profile geometry: fragment_bytes={}, wal_file_bytes={}, puts=8192, group_batches=16, value_bytes=65536, route=local_file_fixture, client_deadline_seconds=60, owner_io_timeout_seconds=60",
        fixture.config.partition.fragment_bytes, fixture.config.partition.wal_file_bytes,
    );
    let shape = KeyShape::from_yaml(&fixture.config.shape_yaml).unwrap();
    let first_failure = Arc::new(std::sync::OnceLock::new());
    let (worker, failure) =
        worker_with_failure_context(&fixture, fixture.writer(), 16, first_failure.clone());
    let mut calls = Vec::with_capacity(8192);
    for first in (0..8192).step_by(16) {
        let batches: Vec<_> = (first..first + 16)
            .map(|sequence| {
                let original = fixture.batch(sequence);
                CompleteBatch::new(
                    &shape,
                    original.id(),
                    original.version(),
                    vec![Mutation::Put {
                        keyspace: KeySpace(0),
                        key: b"key1"[..].into(),
                        value: vec![sequence as u8; 64 * 1024].into(),
                    }],
                    fixture.config.partition.batch_limits,
                )
                .unwrap()
            })
            .collect();
        // Hold the client only while enqueueing, so the actor sees one ready
        // group of sixteen scalar puts. Capacity is exactly sixteen commands.
        let client = worker.client.lock();
        let replies: Vec<_> = batches
            .into_iter()
            .enumerate()
            .map(|(member, batch)| {
                let started = Instant::now();
                let reply = worker.enqueue(1, vec![batch]).unwrap_or_else(|error| {
                    panic!(
                        "profile enqueue failed: {error}; first_failure={:?}; counters={:#?}",
                        first_failure.get(),
                        fixture.metrics.snapshot().counts
                    )
                });
                (first + member as u64, started, reply)
            })
            .collect();
        drop(client);
        for (sequence, started, reply) in replies {
            let receipts = reply
                .recv_timeout(Duration::from_secs(30))
                .unwrap_or_else(|error| {
                    panic!(
                        "profile reply timed out: {error}; first_failure={:?}; counters={:#?}",
                        first_failure.get(),
                        fixture.metrics.snapshot().counts
                    )
                })
                .unwrap_or_else(|error| {
                    panic!(
                        "profile append failed: {error}; first_failure={:?}; counters={:#?}",
                        first_failure.get(),
                        fixture.metrics.snapshot().counts
                    )
                });
            assert_eq!(receipts.len(), 1);
            calls.push((sequence, started.elapsed().as_nanos()));
        }
    }
    // Capture put-path counters before shutdown adds a final close exchange.
    let settled = worker
        .client
        .lock()
        .settle_leased_extent(&mut Vec::new(), None);
    settled.unwrap_or_else(|error| {
        panic!(
            "profile settle failed: {error}; first_failure={:?}; counters={:#?}",
            first_failure.get(),
            fixture.metrics.snapshot().counts
        )
    });
    let counts = fixture.metrics.snapshot().counts;
    println!(
        "leased_rotation_profile extent_switch_samples={}",
        counts.extent_switch_samples
    );
    println!("leased_rotation_profile counters: {counts:#?}");
    let largest_close = worker.client.lock().leased_test_largest_close_profile();
    println!(
        "leased_rotation_profile largest_close: frames={}, adopt_ns={}",
        largest_close.frames, largest_close.adopt_ns,
    );
    calls.sort_unstable_by_key(|(_, ns)| std::cmp::Reverse(*ns));
    for (rank, (sequence, ns)) in calls.into_iter().take(20).enumerate() {
        println!(
            "leased_rotation_profile slow_call: rank={}, sequence={sequence}, api_ns={ns}",
            rank + 1
        );
    }
    assert_eq!(counts.leased_frames, 512);
    assert!(counts.extent_switch_samples >= 3);
    assert!(counts.lease_reserve_ns > 0);
    assert!(counts.extent_preleases >= counts.extent_switch_samples);
    // A debug owner can validate the old backlog more slowly than callers fill
    // the next extent. Report waits rather than changing the approved driver.
    assert_eq!(counts.adoption_sync_exchanges, 1);
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_closes_old_extent_and_preleases_while_appends_continue() {
    use crate::distributed::storage::LivePausePoint;
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = fixture.writer();
    // Per-frame adoption keeps the receipt count an exact frame count.
    client.leased_test_coalesce_every_frame();
    let (worker, failure) = worker(&fixture, client);
    receive(worker.enqueue(1, vec![fixture.batch(0)]).unwrap()).unwrap();
    // Progress wait on the prelease state.
    let deadline = Instant::now() + PROGRESS_CAP;
    while !worker.client.lock().leased_test_ahead_state().1 {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    for sequence in 1..4 {
        receive(worker.enqueue(1, vec![fixture.batch(sequence)]).unwrap()).unwrap();
    }
    let log = fixture.node.log_for_test(1);
    let (entered, resume) = log.pause_live(LivePausePoint::CloseSuffix);
    let before = fixture.metrics.snapshot().counts.adoption_sync_exchanges;
    receive(worker.enqueue(1, vec![fixture.batch(4)]).unwrap()).unwrap();
    // The pause handshake follows owner close progress.
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    // The old close holds no state lock or coordinator reply. New-extent data
    // reaches its CQE while that close is deliberately blocked.
    receive(worker.enqueue(1, vec![fixture.batch(5)]).unwrap()).unwrap();
    assert_eq!(
        fixture.metrics.snapshot().counts.adoption_sync_exchanges,
        before
    );
    assert!(worker.client.lock().leased_test_ahead_state().0);
    resume.send(()).unwrap();
    // Progress wait on the close/prelease state.
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        let client = worker.client.lock();
        let (closing, next) = client.leased_test_ahead_state();
        let pending = client.leased_test_frontier().2;
        drop(client);
        if !closing && next && !pending {
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(fixture.metrics.snapshot().counts.extent_preleases >= 2);
    assert_eq!(fixture.metrics.snapshot().counts.extent_switch_waits, 0);
    assert_eq!(log.receipt_count(), 6);
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_keeps_window_full_and_replies_in_admission_order() {
    for tier in [DurabilityTier::Native, DurabilityTier::Synchronous] {
        let fixture = Fixture::new(tier, 64 * 1024);
        let mut client = fixture.writer();
        client.leased_test_set_window(4);
        client.leased_test_single_batch_groups();
        client.leased_test_hold_completions(&[1, 2, 3, 4]);
        let (worker, failure) = worker(&fixture, client);
        let guard = worker.client.lock();
        let replies: Vec<_> = (0..8)
            .map(|n| worker.enqueue(1, vec![fixture.batch(n)]).unwrap())
            .collect();
        drop(guard);
        let deadline = Instant::now() + Duration::from_secs(5);
        while fixture.metrics.snapshot().counts.max_leased_in_flight < 4 {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        for reply in &replies {
            assert!(matches!(reply.try_recv(), Err(mpsc::TryRecvError::Empty)));
        }
        worker.client.lock().leased_test_release_held();
        for (sequence, reply) in replies.into_iter().enumerate() {
            let receipts = reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            assert_eq!(
                receipts[0].appended().version(),
                fixture.batch(sequence as u64).version()
            );
        }
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(counts.max_leased_in_flight, 4);
        assert_eq!(counts.leased_frames, 8);
        drop(worker);
        assert!(!failure.load(Ordering::Acquire));
    }
}

/// S6 gate: at a higher caller occupancy the policy keeps `K_target` frames
/// in flight, so one more READY cohort waits for a completion instead of
/// opening another frame. The transport window alone would admit four.
#[test]
fn leased_worker_caps_frames_in_flight_at_the_adaptive_target() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer();
    client.leased_test_set_window(4);
    client.leased_test_hold_completions(&[1, 2]);
    let capacity = 16;
    let sink = write_core::test_completion::TestCompletion::new(
        capacity.max(crate::distributed::tcp::APPEND_COMMAND_WINDOW),
    );
    let policy = LeasedSealPolicy {
        target_inflight: Some(2),
        max_wait_us: 0,
        min_batches_per_frame: 2.0,
        // The K_target floor under test is the §5.5 adaptive policy; the
        // engine default is now work-conserving.
        mode: LeasedSealMode::Adaptive,
    };
    let (worker, failure) = worker_with_completion(
        &fixture,
        client,
        capacity,
        Arc::new(std::sync::OnceLock::new()),
        (sink.clone(), sink.clone()),
        true,
        None,
        policy,
    );
    let mut replies = Vec::new();
    // Four READY groups form one frame: the device is busy and `K_target` is
    // at least two, so this frame seals at once. The client lock keeps the
    // worker from forming a frame before all four are READY.
    let guard = worker.client.lock();
    for sequence in 0..4 {
        replies.push(worker.enqueue(1, vec![fixture.batch(sequence)]).unwrap());
    }
    drop(guard);
    let deadline = Instant::now() + Duration::from_secs(5);
    while fixture
        .metrics
        .snapshot()
        .counts
        .leased_slots_in_flight_samples
        < 1
    {
        assert!(
            Instant::now() < deadline,
            "the first frame was never submitted: {:?}",
            fixture.metrics.snapshot().counts
        );
        thread::yield_now();
    }
    // Four more arrive with the first frame still in flight. `K_target` rises
    // to two, so one further frame seals and the device is full.
    for sequence in 4..8 {
        replies.push(worker.enqueue(1, vec![fixture.batch(sequence)]).unwrap());
    }
    while fixture.metrics.snapshot().counts.max_leased_in_flight < 2 {
        assert!(
            Instant::now() < deadline,
            "the adaptive target never admitted the second frame: {:?}",
            fixture.metrics.snapshot().counts
        );
        thread::yield_now();
    }
    // A third cohort must wait for a completion: at `K_target` an unfull
    // frame does not seal, so no third frame is in flight.
    for sequence in 8..12 {
        replies.push(worker.enqueue(1, vec![fixture.batch(sequence)]).unwrap());
    }
    worker.client.lock().leased_test_release_held();
    for (sequence, reply) in replies.into_iter().enumerate() {
        let receipts = reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(
            receipts[0].appended().version(),
            fixture.batch(sequence as u64).version(),
            "release order differs at batch {sequence}"
        );
    }
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.max_leased_in_flight, 2,
        "the adaptive target admitted more frames than its bound"
    );
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

/// S3 gate: the slot ring keeps K = 2 frames in flight with one submitter and
/// resumes submission as soon as the release walk frees a slot. This is the
/// in-process source of the campaign counters `max_leased_in_flight` and
/// `leased_slots_in_flight_mean = leased_slots_in_flight / samples`.
#[test]
fn leased_worker_reports_two_slot_window_and_seal_shape() {
    for tier in [DurabilityTier::Native, DurabilityTier::Synchronous] {
        let fixture = Fixture::new(tier, 64 * 1024);
        let mut client = fixture.writer();
        client.leased_test_set_window(2);
        client.leased_test_single_batch_groups();
        client.leased_test_hold_completions(&[1, 2]);
        let (worker, failure) = worker(&fixture, client);
        let guard = worker.client.lock();
        let replies: Vec<_> = (0..4)
            .map(|sequence| worker.enqueue(1, vec![fixture.batch(sequence)]).unwrap())
            .collect();
        drop(guard);
        let deadline = Instant::now() + Duration::from_secs(5);
        // Peak occupancy and its per-submission sample are two atomic updates;
        // wait until both name the submitted frames before comparing.
        while {
            let counts = fixture.metrics.snapshot().counts;
            !(counts.max_leased_in_flight >= 2 && counts.leased_slots_in_flight_samples >= 2)
        } {
            assert!(
                Instant::now() < deadline,
                "the two-slot window never filled: {:?}",
                fixture.metrics.snapshot().counts
            );
            thread::yield_now();
        }
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(
            counts.max_leased_in_flight, 2,
            "the window admitted more frames than its bound"
        );
        assert_eq!(
            counts.leased_slots_in_flight_samples, 2,
            "occupancy was not sampled once per submitted frame"
        );
        assert_eq!(
            counts.leased_slots_in_flight, 3,
            "inflight occupancy after each submit is 1, 2"
        );
        assert_eq!(counts.leased_frames, 0, "a frame released before its front");
        assert_eq!(
            counts.leased_seal_members, 2,
            "each single-group frame reports one member"
        );
        assert_eq!(counts.max_leased_seal_members, 1);
        worker.client.lock().leased_test_release_held();
        for (sequence, reply) in replies.into_iter().enumerate() {
            let receipts = reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            assert_eq!(
                receipts[0].appended().version(),
                fixture.batch(sequence as u64).version(),
                "release order differs at frame {sequence}"
            );
        }
        assert_eq!(fixture.metrics.snapshot().counts.leased_frames, 4);
        drop(worker);
        assert!(!failure.load(Ordering::Acquire));
    }
}

/// S2 decouples submit from harvest: with K = 4 and only the front frame's
/// completion held, the worker seals frames 2..4 while frame 1 is outstanding,
/// releases frames 2..4 on their own completions, and leaves the written
/// frontier at the held front until frame 1 completes.
#[test]
fn leased_window_submits_ahead_of_a_held_front_and_releases_later_completions() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer();
    client.leased_test_set_window(4);
    client.leased_test_single_batch_groups();
    client.leased_test_hold_completions(&[1]);
    let (worker, failure) = worker(&fixture, client);
    let guard = worker.client.lock();
    let mut replies: Vec<_> = (0..4)
        .map(|n| worker.enqueue(1, vec![fixture.batch(n)]).unwrap())
        .collect();
    drop(guard);
    let deadline = Instant::now() + Duration::from_secs(5);
    while {
        let counts = fixture.metrics.snapshot().counts;
        !(counts.max_leased_in_flight >= 4 && counts.leased_slots_in_flight_samples >= 4)
    } {
        assert!(
            Instant::now() < deadline,
            "the window never filled behind the held front: {:?}",
            fixture.metrics.snapshot().counts
        );
        thread::yield_now();
    }
    let held = fixture.metrics.snapshot().counts;
    assert_eq!(
        held.leased_slots_in_flight_samples, 4,
        "every frame was submitted once"
    );
    assert_eq!(
        held.leased_slots_in_flight, 10,
        "inflight occupancy after each submit is 1, 2, 3, 4"
    );
    assert!(
        matches!(replies[0].try_recv(), Err(mpsc::TryRecvError::Empty)),
        "the held front stays unreleased"
    );
    for (sequence, reply) in replies.iter_mut().enumerate().skip(1) {
        let receipts = reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(
            receipts[0].appended().version(),
            fixture.batch(sequence as u64).version(),
            "later completion {sequence} releases while the front is held"
        );
    }
    assert_eq!(fixture.metrics.snapshot().counts.leased_frames, 3);
    assert!(
        matches!(replies[0].try_recv(), Err(mpsc::TryRecvError::Empty)),
        "the held front is still unreleased after later completions"
    );
    assert!(
        worker
            .client
            .lock()
            .leased_test_extent_ends()
            .is_some_and(|(_, _, written, _)| written == 0),
        "the written frontier stays at the held front"
    );
    worker.client.lock().leased_test_release_held();
    let receipts = replies[0]
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    assert_eq!(
        receipts[0].appended().version(),
        fixture.batch(0).version(),
        "frame 1 releases after its completion"
    );
    assert_eq!(fixture.metrics.snapshot().counts.leased_frames, 4);
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

#[test]
fn leased_worker_without_window_reaches_credit_bound_and_preserves_admission_order() {
    for tier in [DurabilityTier::Native, DurabilityTier::Synchronous] {
        let fixture = Fixture::new(tier, 128 * 1024);
        let mut client = fixture.writer();
        client.leased_test_no_window(16);
        client.leased_test_single_batch_groups();
        assert_eq!(client.leased_write_window(), 16);
        client.leased_test_hold_completions(&(1..=16).collect::<Vec<_>>());
        let (worker, failure) = worker(&fixture, client);
        let guard = worker.client.lock();
        let replies: Vec<_> = (0..16)
            .map(|sequence| worker.enqueue(1, vec![fixture.batch(sequence)]).unwrap())
            .collect();
        drop(guard);
        // The event is the 16th leased flight becoming in flight; the bound
        // only fails a stalled worker, so it is generous against host load.
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let in_flight = fixture.metrics.snapshot().counts.max_leased_in_flight;
            if in_flight >= 16 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the credit bound is reached: max_leased_in_flight {in_flight} of 16"
            );
            thread::yield_now();
        }
        for reply in &replies {
            assert!(matches!(reply.try_recv(), Err(mpsc::TryRecvError::Empty)));
        }
        worker.client.lock().leased_test_release_held();
        let mut previous_end = 0;
        for (sequence, reply) in replies.into_iter().enumerate() {
            let receipts = reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            assert_eq!(receipts.len(), 1);
            assert_eq!(
                receipts[0].appended().version(),
                fixture.batch(sequence as u64).version()
            );
            let position = receipts[0].appended().address();
            assert!(position.offset >= previous_end);
            previous_end = position.offset + u64::from(position.len);
        }
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(counts.max_leased_in_flight, 16);
        assert_eq!(counts.leased_frames, 16);
        drop(worker);
        assert!(!failure.load(Ordering::Acquire));
    }
}

#[test]
fn leased_window_failed_middle_write_marks_every_flight_unknown() {
    for tier in [DurabilityTier::Native, DurabilityTier::Synchronous] {
        let fixture = Fixture::new(tier, 32768);
        let mut client = fixture.writer();
        client.leased_test_set_window(4);
        client.leased_test_single_batch_groups();
        client.leased_test_hold_completions(&[1, 2, 3, 4]);
        client.leased_test_fail_flight(2, -libc::EIO);
        let (worker, failure) = worker(&fixture, client);
        let guard = worker.client.lock();
        let replies: Vec<_> = (0..4)
            .map(|n| worker.enqueue(1, vec![fixture.batch(n)]).unwrap())
            .collect();
        drop(guard);
        let deadline = Instant::now() + Duration::from_secs(5);
        while fixture.metrics.snapshot().counts.max_leased_in_flight < 4 {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        worker.client.lock().leased_test_release_held();
        let mut confirmed_frames = 0u64;
        let mut middle_unknown = false;
        for (sequence, reply) in replies.into_iter().enumerate() {
            let result = reply.recv_timeout(Duration::from_secs(5)).unwrap();
            match result {
                Ok(receipts) => {
                    assert_ne!(sequence, 1, "the failed middle frame must not confirm");
                    assert_eq!(receipts.len(), 1);
                    assert_eq!(
                        receipts[0].appended().version(),
                        fixture.batch(sequence as u64).version()
                    );
                    confirmed_frames += 1;
                }
                Err(error) => {
                    assert!(error.to_string().contains("unknown"), "{error}");
                    if sequence == 1 {
                        middle_unknown = true;
                    }
                }
            }
        }
        assert!(middle_unknown, "the failed middle frame reports unknown");
        assert!(failure.load(Ordering::Acquire));
        let released_before_stop = fixture.metrics.snapshot().counts.leased_frames;
        assert!(confirmed_frames <= released_before_stop);
        let client = Arc::clone(&worker.client);
        drop(worker);
        assert!(
            client
                .lock()
                .submit_and_drain_leased_group(
                    1,
                    vec![fixture.batch(4)],
                    &WriteTimeline::default(),
                    2
                )
                .is_err()
        );
        assert_eq!(
            fixture.metrics.snapshot().counts.leased_frames,
            released_before_stop,
            "no frame releases after the failed submit"
        );
    }
}

#[test]
fn leased_worker_flushes_a_retained_prefix_to_admit_a_legal_large_frame() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = fixture.writer_without_ahead();
    // The production client resumes writes; shrink only the retained budget so
    // a 4 KiB prefix blocks the next legal 8 KiB frame.
    client.set_resume_writes(true, None);
    client.leased_test_set_resume_retention(10 * 1024);
    let (worker, failure) = worker(&fixture, client);
    receive(worker.enqueue(1, vec![fixture.batch(0)]).unwrap()).unwrap();
    // Normally this frame defers below both coalescing triggers. The deferral
    // must ask the worker for the flush that frees the retained prefix; before
    // that request this reply never arrived.
    receive(worker.enqueue(1, vec![fixture.big_batch(1)]).unwrap()).unwrap();
    assert!(!failure.load(Ordering::Acquire));
    assert_eq!(fixture.metrics.snapshot().counts.leased_frames, 2);
    drop(worker);
}
