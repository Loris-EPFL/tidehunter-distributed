use super::super::progress_wait::tests::{fence_live, open_live_node};
use super::super::tests::{batch, certificates, config, metrics};
use super::*;
use crate::distributed::durability::DurabilityConfig;
use crate::distributed::durability::frontier::FrontierError;
use crate::distributed::storage::LivePausePoint;
use crate::distributed::storage::live_append::append_frame;
use std::collections::HashMap;

impl StorageNode {
    /// The report a poll of stream `epoch` under `authority_epoch` would return
    /// now.
    pub(crate) fn durable_progress_for_test(
        &self,
        authority_epoch: u64,
        epoch: u64,
    ) -> Result<DurableProgressReport, TcpError> {
        let inventory = self.inventory.lock();
        let identity = PollIdentity {
            database: self.control_context.partition.inventory.database,
            partition: self.control_context.partition.partition,
            authority_epoch,
            epoch,
            incarnation: inventory.incarnation(),
        };
        let log = inventory.durable_progress_log(authority_epoch, epoch)?;
        drop(inventory);
        Ok(identity
            .report(log.map_or_else(LogDurableProgress::default, |log| log.durable_progress())))
    }
}

fn submit(
    node: &StorageNode,
    id: u64,
    request: Request,
    completed: &mpsc::SyncSender<reactor::WorkCompletion>,
) {
    let admitted = node.control.try_submit(control::ControlWork {
        id,
        session: 0,
        request,
        limits: TcpLimits::default(),
        queued: None,
        charge: 1,
        completed: completed.clone(),
        progress: None,
    });
    assert!(
        matches!(admitted, control::Submit::Accepted),
        "control queue rejected request {id}"
    );
}

/// Appends one batch to stream 1 with its frontier and syncer attached, as an
/// adopted leased frame does (the owner-RPC append was removed with the
/// payload route). Native tier: nothing waits for a sync.
fn append(node: &StorageNode, config: &NodeConfig, sequence: u64) {
    append_frame(
        &node.stream_log_for_test(1),
        crate::distributed::types::RequestAuthority { epoch: 1 },
        vec![batch(config, 1, sequence)],
    )
    .unwrap();
}

fn poll(authority_epoch: u64, epoch: u64, after: u64, max_wait_ms: u32, sync: bool) -> Request {
    Request::DurableProgress {
        authority_epoch,
        epoch,
        after,
        max_wait_ms,
        sync,
    }
}

/// With the test cap of `native_node`, a parked poll ends only by its condition, a
/// fence or shutdown: no reply depends on how fast the host runs.
const WAIT_MS: u32 = u32::MAX;
const LONG_CAP: Duration = Duration::from_secs(3600);
/// Only a hang reaches this bound.
const RECEIVE: Duration = Duration::from_secs(120);

fn receive(
    completions: &mpsc::Receiver<reactor::WorkCompletion>,
    id: u64,
) -> Result<Response, TcpError> {
    let completion = completions.recv_timeout(RECEIVE).unwrap();
    assert_eq!(completion.id, id);
    completion.response
}

fn report(response: Result<Response, TcpError>) -> DurableProgressReport {
    match response.unwrap() {
        Response::DurableProgress(report) => report,
        response => panic!("expected DurableProgress, received {}", response.as_ref()),
    }
}

fn version(sequence: u64) -> BatchVersion {
    BatchVersion { epoch: 1, sequence }
}

/// A native-tier node with active epoch 1. Native fragments are large, so a sync below
/// a fragment happens only on demand.
fn native_node(temp: &tempdir::TempDir) -> (NodeConfig, Arc<StorageNode>) {
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    node.set_durable_progress_cap_for_test(LONG_CAP);
    assert_eq!(node.durability(), DurabilityConfig::default());
    fence_live(&node, 1);
    (config, node)
}

#[test]
fn nudge_reports_the_captured_tail_only_after_its_sync() {
    let temp = tempdir::TempDir::new("progress-nudge").unwrap();
    let (config, node) = native_node(&temp);
    let log = node.log_for_test(1);
    let (completed, completions) = mpsc::sync_channel(8);
    append(&node, &config, 0);
    let before = node.durable_progress_for_test(1, 1).unwrap();
    assert_eq!(
        (
            before.appended,
            before.synced,
            before.generation,
            before.idle
        ),
        (Some(version(0)), None, 0, false)
    );

    let (entered, release) = log.pause_next_persist();
    submit(&node, 2, poll(1, 1, 0, WAIT_MS, true), &completed);
    // The syncer captured the tail at version 0 and holds before its file sync.
    entered.recv_timeout(RECEIVE).unwrap();
    append(&node, &config, 1);
    assert!(
        completions.try_recv().is_err(),
        "nudge replied before its sync"
    );
    assert_eq!(log.durable_progress().synced, None);
    release.send(()).unwrap();
    let after_sync = report(receive(&completions, 2));
    assert_eq!(
        (
            after_sync.database,
            after_sync.partition,
            after_sync.authority_epoch,
            after_sync.epoch
        ),
        (
            config.partition.inventory.database,
            config.partition.partition,
            1,
            1
        )
    );
    // The synced tail is the captured one, not the appended tail at reply time.
    assert_eq!(after_sync.synced, Some(version(0)));
    assert_eq!(after_sync.appended, Some(version(1)));
    assert!(after_sync.synced_end < after_sync.appended_end);
    assert!(!after_sync.idle);
    assert_eq!(after_sync.generation, 1);

    submit(&node, 4, poll(1, 1, 1, WAIT_MS, true), &completed);
    let caught_up = report(receive(&completions, 4));
    assert_eq!(
        (caught_up.synced, caught_up.appended, caught_up.generation),
        (Some(version(1)), Some(version(1)), 2)
    );
    assert!(caught_up.idle);
    assert_eq!(caught_up.synced_end, log.synced_frontier());
    assert_eq!(node.control.pending_requests_for_test(), 0);
}

#[test]
fn failed_sync_never_advances_the_synced_tail() {
    for failure in 0..2 {
        let temp = tempdir::TempDir::new("progress-failed-sync").unwrap();
        let (config, node) = native_node(&temp);
        let log = node.log_for_test(1);
        let (completed, completions) = mpsc::sync_channel(4);
        append(&node, &config, 0);
        match failure {
            0 => log.fail_next_persist(),
            _ => log.fail_next_namespace_persist(),
        }
        submit(&node, 2, poll(1, 1, 0, WAIT_MS, true), &completed);
        assert!(receive(&completions, 2).is_err(), "failure {failure}");
        let progress = log.durable_progress();
        assert_eq!((progress.synced, progress.generation), (None, 0));
        assert_eq!(progress.appended, Some(version(0)));
    }
}

#[test]
fn idle_owner_reports_at_once_without_fixing_its_tier() {
    let temp = tempdir::TempDir::new("progress-idle").unwrap();
    let (_config, node) = native_node(&temp);
    let (completed, completions) = mpsc::sync_channel(4);
    submit(&node, 1, poll(1, 1, 0, 0, false), &completed);
    let idle = report(receive(&completions, 1));
    assert!(idle.idle);
    assert_eq!(
        (idle.appended, idle.synced, idle.generation),
        (None, None, 0)
    );
    assert_eq!(idle.synced_end, idle.appended_end);
    // A nudge with nothing to sync answers at once and starts no frontier.
    submit(&node, 2, poll(1, 1, 0, WAIT_MS, true), &completed);
    assert!(report(receive(&completions, 2)).idle);
    node.set_durability(DurabilityConfig::default()).unwrap();
}

#[test]
fn stale_authority_and_unknown_epoch_fail_and_a_sealed_stream_reports_its_seal() {
    let temp = tempdir::TempDir::new("progress-authority").unwrap();
    let (config, node) = native_node(&temp);
    let (completed, completions) = mpsc::sync_channel(8);
    submit(&node, 1, poll(2, 1, 0, 0, false), &completed);
    assert!(receive(&completions, 1).is_err());
    submit(&node, 2, poll(1, 7, 0, 0, false), &completed);
    assert!(receive(&completions, 2).is_err());
    append(&node, &config, 0);
    // The current authority seals the stream; the fence keeps the sealed log.
    submit(&node, 3, Request::Seal { epoch: 1 }, &completed);
    receive(&completions, 3).unwrap();
    submit(
        &node,
        4,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
        &completed,
    );
    assert!(matches!(receive(&completions, 4), Ok(Response::Status(_))));
    submit(&node, 5, poll(1, 1, 0, 0, false), &completed);
    assert!(receive(&completions, 5).is_err());
    submit(&node, 6, poll(2, 1, 0, 0, false), &completed);
    let sealed = report(receive(&completions, 6));
    assert_eq!(
        (sealed.synced, sealed.appended, sealed.idle),
        (Some(version(0)), Some(version(0)), true)
    );
}

#[test]
fn parked_poll_wakes_on_a_sync_and_a_fence_answers_parked_polls() {
    let temp = tempdir::TempDir::new("progress-long-poll").unwrap();
    let (config, node) = native_node(&temp);
    let (completed, completions) = mpsc::sync_channel(8);
    append(&node, &config, 0);
    submit(&node, 2, poll(1, 1, 0, WAIT_MS, false), &completed);
    submit(&node, 3, poll(1, 1, 0, WAIT_MS, true), &completed);
    let mut replies = HashMap::new();
    for _ in 0..2 {
        let completion = completions.recv_timeout(RECEIVE).unwrap();
        replies.insert(completion.id, report(completion.response));
    }
    // The poll waits without a deadline, so only the sync could answer it.
    assert_eq!(replies[&2].generation, 1);
    assert_eq!(replies[&2].synced, Some(version(0)));
    assert_eq!(replies[&3].synced, Some(version(0)));

    submit(&node, 4, poll(1, 1, 1, WAIT_MS, false), &completed);
    submit(
        &node,
        5,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
        &completed,
    );
    let mut replies = HashMap::new();
    for _ in 0..2 {
        let completion = completions.recv_timeout(RECEIVE).unwrap();
        replies.insert(completion.id, completion.response);
    }
    assert!(replies[&4].is_err());
    assert!(matches!(replies[&5], Ok(Response::Status(_))));
}

#[test]
fn hub_answers_polls_beyond_its_waiter_bound_at_once() {
    let temp = tempdir::TempDir::new("progress-waiter-bound").unwrap();
    let (_config, node) = native_node(&temp);
    let polls = MAX_WAITERS as u64 + 1;
    let (completed, completions) = mpsc::sync_channel(2 * MAX_WAITERS + 4);
    for id in 1..=polls {
        submit(&node, id, poll(1, 1, 0, WAIT_MS, false), &completed);
    }
    // Generation 0 never exceeds `after`, so only the poll beyond the bound replies.
    let first = completions.recv_timeout(RECEIVE).unwrap();
    assert_eq!(report(first.response).generation, 0);
    submit(
        &node,
        polls + 1,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
        &completed,
    );
    let mut failed = 0;
    for _ in 0..MAX_WAITERS + 1 {
        let completion = completions.recv_timeout(RECEIVE).unwrap();
        if completion.id == polls + 1 {
            assert!(matches!(completion.response, Ok(Response::Status(_))));
        } else {
            assert!(completion.response.is_err());
            failed += 1;
        }
    }
    assert_eq!(failed, MAX_WAITERS);
    assert_eq!(node.control.pending_requests_for_test(), 0);
}

#[test]
fn status_and_fence_report_the_owner_state() {
    let temp = tempdir::TempDir::new("progress-tier").unwrap();
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config, metrics()).unwrap();
    node.set_durability(DurabilityConfig::default()).unwrap();
    let (completed, completions) = mpsc::sync_channel(2);
    let status = Request::Status {
        protocol: PROTOCOL,
        database: Some(node.database()),
    };
    submit(&node, 1, status, &completed);
    submit(
        &node,
        2,
        Request::Fence {
            epoch: 1,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
        &completed,
    );
    for id in 1..=2 {
        let Ok(Response::Status(StatusReply::Database(status))) = receive(&completions, id) else {
            panic!("expected a status reply")
        };
        assert_eq!(status.incarnation, node.inventory.lock().incarnation());
        assert!(status.recovery_clean);
    }
}

/// Every owner open is a new incarnation, so an owner process restart changes it on
/// the same boot. One incarnation reports one value.
#[test]
fn every_owner_open_is_a_new_incarnation() {
    let temp = tempdir::TempDir::new("progress-incarnation").unwrap();
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config.clone(), metrics()).unwrap();
    let first = node.inventory.lock().incarnation();
    assert_ne!(first, [0; 16]);
    assert_eq!(
        node.inventory.lock().fence_to(1).unwrap().incarnation,
        first
    );
    assert_eq!(node.status().unwrap().incarnation, first);
    drop(node);
    let reopened = StorageNode::open(config, metrics()).unwrap();
    let second = reopened.status().unwrap().incarnation;
    assert_ne!(second, [0; 16]);
    assert_ne!(second, first);
}

/// A failed syncer fsync can drop acknowledged dirty pages without a hole and without a
/// reboot. The incarnation never reports a clean recovery again. The status reply is
/// an in-memory snapshot: it answers and reports the unclean recovery without joining
/// the flush queue. The next lifecycle control's flush barrier meets the failed
/// frontier and stops the owner (no in-process fence), and only a restarted owner (a new
/// incarnation) is clean.
#[test]
fn failed_sync_is_unclean_until_the_owner_restarts() {
    let temp = tempdir::TempDir::new("progress-unclean").unwrap();
    let (mut config, node) = native_node(&temp);
    let incarnation = node.status().unwrap().incarnation;
    let log = node.log_for_test(1);
    let (completed, completions) = mpsc::sync_channel(4);
    append(&node, &config, 0);
    assert!(node.status().unwrap().recovery_clean);
    log.fail_next_persist();
    submit(&node, 2, poll(1, 1, 0, WAIT_MS, true), &completed);
    assert!(
        receive(&completions, 2).is_err(),
        "the failed barrier must answer the parked nudge"
    );
    drop(log);
    let status = node.status().unwrap();
    assert_eq!(status.incarnation, incarnation);
    assert!(!status.recovery_clean);
    // The status takes no owner-wide flush: it answers from the in-memory
    // snapshot and reports the unclean recovery.
    submit(
        &node,
        3,
        Request::Status {
            protocol: PROTOCOL,
            database: Some(node.database()),
        },
        &completed,
    );
    let Ok(Response::Status(StatusReply::Database(status))) = receive(&completions, 3) else {
        panic!("the status must answer from the in-memory snapshot");
    };
    assert!(!status.recovery_clean);
    // A lifecycle control still drains the flush queue: its barrier meets the
    // failed frontier and stops the owner.
    submit(
        &node,
        4,
        Request::Fence {
            epoch: 2,
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
        &completed,
    );
    assert!(receive(&completions, 4).is_err());
    assert!(
        node.control_context
            .persistence_failed
            .load(Ordering::Acquire)
    );
    drop(node);
    let reopened = open_live_node(&mut config, temp.path());
    let status = reopened.status().unwrap();
    assert_ne!(status.incarnation, incarnation);
    assert!(status.recovery_clean);
}

#[test]
fn client_polls_over_a_dedicated_connection() {
    let temp = tempdir::TempDir::new("progress-client").unwrap();
    let tls = certificates(temp.path());
    let mut config = config(&temp.path().join("node"));
    let node = open_live_node(&mut config, temp.path());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(ServeShutdown::new().unwrap());
    let server = node.clone();
    let stop = shutdown.clone();
    let server_tls = tls.clone();
    // A data timeout shorter than the parked poll below: the long-poll's own wait
    // must extend both the client and the server session deadline.
    let limits = TcpLimits {
        io_timeout: Duration::from_secs(2),
        ..TcpLimits::default()
    };
    let timeout = limits.io_timeout;
    let server_thread =
        thread::spawn(move || server.serve(listener, server_tls, limits, stop).unwrap());
    let shape = KeyShape::from_yaml(&config.shape_yaml).unwrap();
    let mut writer =
        Client::connect(&endpoint, &tls, timeout, config.partition.clone(), &shape).unwrap();
    let status = writer.fence_to(1, Vec::new()).unwrap();
    append(&node, &config, 0);
    // The nudge syncs the appended batch itself: it raises the barrier demand,
    // the serving round publishes it, and the reply covers the append.
    let mut progress =
        Client::connect(&endpoint, &tls, timeout, config.partition.clone(), &shape).unwrap();
    let synced = progress
        .durable_progress(1, 1, 0, DURABLE_PROGRESS_MAX_WAIT, true)
        .unwrap();
    assert_eq!(
        (synced.synced, synced.appended, synced.idle),
        (Some(version(0)), Some(version(0)), true)
    );
    assert_eq!(synced.incarnation, status.incarnation);
    // Parks past the data timeout, then replies at its deadline with the current report.
    let parked = progress
        .durable_progress(1, 1, synced.generation, Duration::from_secs(3), false)
        .unwrap();
    assert_eq!(parked, synced);
    assert!(
        progress
            .durable_progress(2, 1, 0, Duration::ZERO, false)
            .is_err()
    );
    drop(progress);
    drop(writer);
    shutdown.stop();
    server_thread.join().unwrap();
}

#[test]
fn leased_owner_reports_the_adopted_and_synced_prefix() {
    let fixture = live_client::leased_tests::Fixture::new(16384);
    let mut writer = fixture.writer();
    for sequence in 0..2 {
        writer
            .submit_and_drain_leased_group(1, vec![fixture.batch(sequence)])
            .unwrap();
    }
    // A plain connection on a live NVMe-oF owner answers a poll.
    let mut progress = fixture.client();
    let first = progress
        .durable_progress(1, 1, 0, Duration::ZERO, false)
        .unwrap();
    assert_eq!((first.authority_epoch, first.epoch), (1, 1));
    drop(progress);
    // The nudge raises a barrier demand; the syncer's round adopts the frames
    // the writer has not had adopted yet, syncs them, and installs the strict
    // root over them; with the long cap no deadline can answer it first.
    fixture.node.set_durable_progress_cap_for_test(LONG_CAP);
    let (completed, completions) = mpsc::sync_channel(1);
    submit(&fixture.node, 1, poll(1, 1, 0, WAIT_MS, true), &completed);
    let synced = report(receive(&completions, 1));
    assert_eq!(
        (synced.appended, synced.synced, synced.idle),
        (Some(version(1)), Some(version(1)), true)
    );
    // A later group: the bounded syncer may defer its root within the fragment,
    // and only a root install reports it. The nudge's raised demand runs a
    // barrier round, so the reply cannot park until the long cap.
    writer
        .submit_and_drain_leased_group(1, vec![fixture.batch(2)])
        .unwrap();
    submit(
        &fixture.node,
        2,
        poll(1, 1, synced.generation, WAIT_MS, true),
        &completed,
    );
    let rooted = report(receive(&completions, 2));
    assert_eq!(
        (rooted.appended, rooted.synced, rooted.idle),
        (Some(version(2)), Some(version(2)), true)
    );
    assert!(rooted.generation > synced.generation);
    writer.close_leased_extent(&mut Vec::new()).unwrap();
}

/// A nudge whose barrier outlives its capped wait: the hub answers at the cap
/// with the current report, while the syncer still holds the barrier. The reply
/// cannot be the barrier's: the barrier is held until the test releases it.
#[test]
fn nudge_whose_barrier_outlives_its_cap_replies_with_the_current_report() {
    let temp = tempdir::TempDir::new("progress-nudge-cap").unwrap();
    let (config, node) = native_node(&temp);
    let log = node.log_for_test(1);
    let (completed, completions) = mpsc::sync_channel(4);
    append(&node, &config, 0);
    let (entered, release) = log.pause_live(LivePausePoint::SyncerBeforePersist);
    // A short capped wait: the held barrier outlives it by construction.
    submit(&node, 2, poll(1, 1, 0, 500, true), &completed);
    entered
        .recv_timeout(RECEIVE)
        .expect("the nudge barrier reached the syncer");
    let capped = report(receive(&completions, 2));
    // The cap reply: the held barrier published nothing, so the report still
    // lags the appended tail.
    assert_eq!(
        capped.synced, None,
        "the cap reply must precede the barrier"
    );
    assert_eq!(capped.appended, Some(version(0)));
    assert_eq!(capped.generation, 0);
    assert!(!capped.idle);
    release.send(()).unwrap();
    assert_eq!(node.control.pending_requests_for_test(), 0);
}

/// The parked poll releases the control slot: a `status` request dequeues and
/// answers during the held barrier. Status takes no owner-wide flush; it
/// reports the in-memory snapshot, so the wedged syncer behind the held
/// barrier cannot delay it. Releasing the barrier answers the parked poll
/// with the synced target.
#[test]
fn parked_nudge_releases_the_control_slot_during_its_barrier() {
    let temp = tempdir::TempDir::new("progress-nudge-slot").unwrap();
    let (config, node) = native_node(&temp);
    let log = node.log_for_test(1);
    let (completed, completions) = mpsc::sync_channel(4);
    append(&node, &config, 0);
    let (entered, release) = log.pause_live(LivePausePoint::SyncerBeforePersist);
    submit(&node, 2, poll(1, 1, 0, WAIT_MS, true), &completed);
    entered
        .recv_timeout(RECEIVE)
        .expect("the nudge barrier reached the syncer");
    assert!(
        completions.try_recv().is_err(),
        "the nudge answered before the status"
    );
    submit(
        &node,
        3,
        Request::Status {
            protocol: PROTOCOL,
            database: Some(node.database()),
        },
        &completed,
    );
    let Ok(Response::Status(StatusReply::Database(status))) = receive(&completions, 3) else {
        panic!("the status must not wait for the held barrier");
    };
    assert!(status.recovery_clean);
    release.send(()).unwrap();
    let nudged = report(receive(&completions, 2));
    assert_eq!(nudged.synced, Some(version(0)));
    assert_eq!(nudged.generation, 1);
    assert_eq!(node.control.pending_requests_for_test(), 0);
}

/// A barrier failure after the nudge queued it: the syncer's round fails, the
/// frontier is poisoned, and the parked poll answers with the failed class. The
/// synced tail never advances, exactly as with the old inline barrier.
#[test]
fn queued_barrier_failure_answers_the_parked_poll() {
    let temp = tempdir::TempDir::new("progress-queued-failure").unwrap();
    let (config, node) = native_node(&temp);
    let log = node.log_for_test(1);
    let (completed, completions) = mpsc::sync_channel(4);
    append(&node, &config, 0);
    let (entered, release) = log.pause_live(LivePausePoint::SyncerBeforePersist);
    log.fail_next_persist();
    submit(&node, 2, poll(1, 1, 0, WAIT_MS, true), &completed);
    entered
        .recv_timeout(RECEIVE)
        .expect("the nudge barrier reached the syncer");
    assert!(
        completions.try_recv().is_err(),
        "the nudge answered before its barrier failed"
    );
    release.send(()).unwrap();
    assert!(
        receive(&completions, 2).is_err(),
        "the failed barrier must answer the parked poll with an error"
    );
    let progress = log.durable_progress();
    assert_eq!(
        (progress.synced, progress.generation),
        (None, 0),
        "a failed barrier must not advance the synced tail"
    );
    assert!(
        log.frontier()
            .is_some_and(|frontier| frontier.failure().is_some()),
        "the failed barrier must poison the frontier"
    );
}

/// A poll parked on a barrier the syncer can never run: with the syncer ended,
/// the hub answers it with the retryable stopped class instead of waiting for a
/// publication that cannot come.
#[test]
fn parked_nudge_on_an_ended_syncer_answers_with_the_stopped_class() {
    let temp = tempdir::TempDir::new("progress-syncer-ended").unwrap();
    let (config, node) = native_node(&temp);
    let log = node.stream_log_for_test(1);
    let frontier = log.frontier().unwrap().clone();
    // End the syncer: the stop drains and the thread exits. A `wait_flush` on
    // an unreachable target is the handshake: it returns Stopped exactly when
    // the syncer ended.
    frontier.stop();
    let unreachable = frontier.appended() + 1;
    assert_eq!(
        frontier.wait_flush(unreachable, None),
        Err(FrontierError::Stopped),
        "the syncer must end before the test parks its poll"
    );
    let (completed, _completions) = mpsc::sync_channel(1);
    let waiter = Waiter {
        id: 1,
        completed,
        identity: PollIdentity {
            database: config.partition.inventory.database,
            partition: config.partition.partition,
            authority_epoch: 1,
            epoch: 1,
            incarnation: node.inventory.lock().incarnation(),
        },
        log: Arc::downgrade(&log),
        wake: Wake::Synced(unreachable),
        deadline: std::time::Instant::now() + LONG_CAP,
        progress: None,
    };
    assert!(
        matches!(
            waiter.outcome(std::time::Instant::now()),
            Some(Err(error)) if error.to_string().contains("stopped")
        ),
        "the parked poll must answer with the stopped class"
    );
}

/// A nudge that raised its barrier demand never answers from the report while
/// the serving round is outstanding: only the frontier's served high-water
/// reaching the raise epoch completes it. The report alone cannot show a
/// round that has not run yet, and answering from it would miss bytes written
/// before the raise that the round has not adopted.
#[test]
fn barrier_wake_waits_for_the_served_round_not_the_report() {
    let temp = tempdir::TempDir::new("progress-barrier-wake").unwrap();
    let (config, node) = native_node(&temp);
    let log = node.log_for_test(1);
    // No syncer is spawned: the demand can only be served by the test itself,
    // so the assertions below are deterministic.
    let frontier = log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let (_, epoch) = frontier.request_barrier_sync().unwrap();
    let (completed, _completions) = mpsc::sync_channel(1);
    let waiter = Waiter {
        id: 1,
        completed,
        identity: PollIdentity {
            database: config.partition.inventory.database,
            partition: config.partition.partition,
            authority_epoch: 1,
            epoch: 1,
            incarnation: node.inventory.lock().incarnation(),
        },
        log: Arc::downgrade(&log),
        wake: Wake::Barrier(epoch),
        deadline: std::time::Instant::now() + LONG_CAP,
        progress: None,
    };
    assert!(
        waiter.outcome(std::time::Instant::now()).is_none(),
        "the nudge must not answer from the report before its round is served"
    );
    frontier.note_barrier_served(epoch);
    assert!(
        matches!(waiter.outcome(std::time::Instant::now()), Some(Ok(_))),
        "the served round must complete the nudge"
    );
}
