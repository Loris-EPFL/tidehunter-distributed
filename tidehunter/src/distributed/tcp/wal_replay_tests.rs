use super::*;

use crate::distributed::codec::Mutation;
use crate::key_shape::KeySpace;
use crate::distributed::tcp::live_client::leased_tests::Fixture;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::write_timeline::WriteTimeline;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Cap of a test wait that follows an observed signal, and of the shortened
/// replay-page control deadline (TST-9). The signal decides, the cap bounds: a
/// busy laptop can delay a thread hand-off, and a fixture page reads in
/// milliseconds, so five seconds bounds both without asserting any duration.
const WAIT_CAP: Duration = Duration::from_secs(5);

/// A test-only owner recovery deadline long enough for owner I/O on a loaded
/// check machine, while the local spill wait below exceeds it.
const SLOW_LOCAL_SPILL_TIMEOUT: Duration = Duration::from_secs(5);
/// The merge thread's local spill wait, longer than
/// `SLOW_LOCAL_SPILL_TIMEOUT` so a local hand-off must not charge the owner
/// deadline.
const SLOW_LOCAL_SPILL_WAIT: Duration = Duration::from_secs(6);
/// Client timeout for the barrier test's resumed page; the default 1 s is a
/// loaded-machine bound, not the barrier property under test.
const BARRIER_CLIENT_TIMEOUT_MS: u64 = 5_000;

// Partitions of the replay-page fixtures. The owner event capture is
// process-global and keyed by envelope id, and envelope ids restart per
// session, so each page test owns a partition and the event watch filters by
// it; a parallel run cannot pair another test's start and reply.
const PARTITION_WAIT: u32 = u32::MAX - 7;
const PARTITION_BARRIER: u32 = u32::MAX - 8;
const PARTITION_COMPLETES: u32 = u32::MAX - 9;
const PARTITION_FULL_QUEUE: u32 = u32::MAX - 10;
const PARTITION_SHUTDOWN: u32 = u32::MAX - 11;
const PARTITION_CONTROL: u32 = u32::MAX - 15;
const PARTITION_SPILL: u32 = u32::MAX - 16;
const PARTITION_EXPIRY: u32 = u32::MAX - 17;

/// A replay page holds every batch without its values: the descriptors, keys
/// and relocation kind the coordinator indexes from.
#[test]
fn replay_live_wal_page_carries_every_batch_without_values() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    let point = fixture.batch(1);
    let original = fixture.batch(2);
    let shape = KeyShape::from_yaml(&fixture.config.shape_yaml).unwrap();
    let relocated = CompleteBatch::new_relocated(
        &shape,
        original.id().database,
        original.version(),
        original.mutations().to_vec(),
        fixture.config.partition.batch_limits,
    )
    .unwrap();
    let batches = [fixture.batch(0), point, relocated];
    let receipts = client
        .submit_and_drain_leased_group(1, batches.to_vec(), &WriteTimeline::default(), 1)
        .unwrap();
    let last = receipts.last().unwrap().appended().address();
    let through = last.offset + u64::from(last.len);
    // The position sync must not settle or close the unadopted extent.
    let before = fixture.metrics.snapshot().counts.adoption_sync_exchanges;
    assert!(
        fixture
            .node
            .log_for_test(1)
            .persist_wal_through(through)
            .unwrap()
            >= through
    );
    assert_eq!(
        fixture.metrics.snapshot().counts.adoption_sync_exchanges,
        before
    );
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    client.fence_to(2, Vec::new()).unwrap();
    let page = client.replay_live_wal_page(2, 1, 0, 1, through).unwrap();
    assert_eq!(page.batches.len(), 3);
    for ((actual, receipt), (expected, expected_receipt)) in
        page.batches.iter().zip(batches.iter().zip(&receipts))
    {
        let len = u32::try_from(expected.encoded().len()).unwrap();
        let expected = ReplayBatch::decode(&shape, expected.replay_bytes(), len).unwrap();
        assert_eq!(actual, &expected);
        assert_eq!(receipt, expected_receipt);
    }
    assert_eq!(page.batches[2].0, ReplayBatch::Relocated);
}

/// A reply holds at most one TCP frame: a group frame of many small batches, and
/// a batch whose keys alone exceed the frame, arrive over several replies.
#[test]
fn replay_splits_a_page_that_exceeds_the_tcp_frame() {
    const FRAME: usize = 8192;
    let fixture = Fixture::small_frames(FRAME);
    let mut client = fixture.writer();
    let shape = KeyShape::from_yaml(&fixture.config.shape_yaml).unwrap();
    let deletes = |sequence: u64, keys: u32| {
        let original = fixture.batch(sequence);
        CompleteBatch::new(
            &shape,
            original.id().database,
            original.version(),
            (0..keys)
                .map(|key| Mutation::Delete {
                    keyspace: KeySpace(0),
                    key: key.to_be_bytes().to_vec().into(),
                })
                .collect(),
            fixture.config.partition.batch_limits,
        )
        .unwrap()
    };
    let small: Vec<_> = (0..200).map(|sequence| deletes(sequence, 1)).collect();
    let huge = deletes(200, 2000);
    assert!(huge.replay_bytes().len() > 2 * FRAME);
    let mut receipts = client
        .submit_and_drain_leased_group(1, small.clone(), &WriteTimeline::default(), 1)
        .unwrap();
    receipts.extend(
        client
            .submit_and_drain_leased_group(1, vec![huge.clone()], &WriteTimeline::default(), 1)
            .unwrap(),
    );
    let last = receipts.last().unwrap().appended().address();
    let through = last.offset + u64::from(last.len);
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    client.fence_to(2, Vec::new()).unwrap();

    let before = fixture.metrics.snapshot().counts.metadata_requests;
    let (mut replayed, mut from, mut pages) = (Vec::new(), 0, 0);
    loop {
        let page = client
            .replay_live_wal_page(2, 1, from, 128, through)
            .unwrap();
        pages += 1;
        replayed.extend(page.batches);
        let Some(next) = page.next else { break };
        from = next as u64;
    }
    let replies = fixture.metrics.snapshot().counts.metadata_requests - before;
    assert!(replies > pages + 2, "replies={replies} pages={pages}");
    let batches = small.iter().chain([&huge]);
    assert_eq!(replayed.len(), receipts.len());
    for ((actual, receipt), (expected, expected_receipt)) in
        replayed.iter().zip(batches.zip(&receipts))
    {
        let len = u32::try_from(expected.encoded().len()).unwrap();
        let expected = ReplayBatch::decode(&shape, expected.replay_bytes(), len).unwrap();
        assert_eq!(actual, &expected);
        assert_eq!(receipt, expected_receipt);
    }
}

/// One sealed recovery source on a real owner, plus what a page reader needs.
/// Epoch 1 holds three leased batches and is sealed by fencing to epoch 2.
/// Epoch 2 holds one live batch, so the active log has an append beyond its
/// durable prefix for the barrier and persist tests.
struct PageSource {
    /// The writer client, now serving epoch 2. It drops before the fixture:
    /// its connection must close while the owner is still live.
    writer: Client,
    fixture: Fixture,
    live_config: LiveClientConfig,
    through: u64,
}

impl PageSource {
    fn new(partition: u32) -> Self {
        Self::new_with_batches(partition, 3)
    }

    fn new_with_batches(partition: u32, batch_count: u64) -> Self {
        Self::new_with_batches_and_groups(partition, batch_count, false)
    }

    fn new_with_separate_groups(partition: u32, batch_count: u64) -> Self {
        Self::new_with_batches_and_groups(partition, batch_count, true)
    }

    fn new_with_batches_and_groups(
        partition: u32,
        batch_count: u64,
        separate_groups: bool,
    ) -> Self {
        // The owner serves the fixture's first listed partition, so every
        // owner event of this source carries it.
        let fixture = Fixture::new_with_partitions(16384, vec![partition]);
        let (through, live_config, writer) = {
            let mut writer = fixture.writer();
            let through = if separate_groups {
                let mut through = 0;
                for n in 0..batch_count {
                    let receipts = writer
                        .submit_and_drain_leased_group(
                            1,
                            vec![fixture.batch(n)],
                            &WriteTimeline::default(),
                            1,
                        )
                        .unwrap();
                    let last = receipts.last().unwrap().appended().address();
                    through = last.offset + u64::from(last.len);
                }
                through
            } else {
                let batches: Vec<_> = (0..batch_count).map(|n| fixture.batch(n)).collect();
                let receipts = writer
                    .submit_and_drain_leased_group(1, batches, &WriteTimeline::default(), 1)
                    .unwrap();
                let last = receipts.last().unwrap().appended().address();
                last.offset + u64::from(last.len)
            };
            // The position barrier must not settle or close the unadopted
            // extent.
            fixture
                .node
                .log_for_test(1)
                .persist_wal_through(through)
                .unwrap();
            writer.close_leased_extent(&mut Vec::new(), None).unwrap();
            writer.fence_to(2, Vec::new()).unwrap();
            let live_config = writer
                .live_config
                .clone()
                .expect("the writer is configured");
            writer
                .submit_and_drain_leased_group(
                    2,
                    vec![super::batch(&fixture.config, 2, 3)],
                    &WriteTimeline::default(),
                    1,
                )
                .unwrap();
            (through, live_config, writer)
        };
        Self {
            fixture,
            live_config,
            through,
            writer,
        }
    }

    /// One more live batch in the serving epoch. Returns its end position.
    fn append_serving_batch(&mut self, sequence: u64) -> u64 {
        let receipts = self
            .writer
            .submit_and_drain_leased_group(
                2,
                vec![super::batch(&self.fixture.config, 2, sequence)],
                &WriteTimeline::default(),
                1,
            )
            .unwrap();
        let last = receipts.last().unwrap().appended().address();
        last.offset + u64::from(last.len)
    }

    /// A control-only page reader, as at open, where the replay runs before any
    /// live writer is attached.
    fn client(&self) -> Client {
        let mut client = self.fixture.client();
        client
            .configure_live_nvme(
                &self.live_config,
                crate::distributed::remote_db::RemoteDatabaseConfig::MAX_OWNER_APPEND_OCCUPANCY,
            )
            .unwrap();
        client
            .set_live_metrics(self.fixture.metrics.clone())
            .unwrap();
        client
    }
}

/// The suspected wait, proved deterministically. A Fence owns the owner's
/// single exclusive control slot through the existing `before_fence` pause. A
/// replay page that the session already passed to the control owner then
/// produces no reply, so its control deadline expires with the typed timeout
/// class. After the fence is released, a fresh page of the same sealed epoch
/// completes under the newer authority. Every wait follows an observed signal.
#[test]
fn replay_page_waits_behind_a_running_exclusive_control() {
    use std::sync::mpsc::sync_channel;
    let source = PageSource::new(PARTITION_WAIT);
    let through = source.through;
    // Every client is connected before the fence holds the owner's control
    // owner: a Status handshake is a control request too, so a later connect
    // would wait behind the same exclusive slot (which is the point here).
    let mut fencer = source.client();
    let mut blocked = source.client();
    let mut released = source.client();
    let (entered_tx, entered_rx) = sync_channel(1);
    let (resume_tx, resume_rx) = sync_channel(1);
    *source.fixture.node.control_context.before_fence.lock() = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = resume_rx.recv();
    }));
    let fence = std::thread::spawn(move || fencer.fence_to(3, Vec::new()));
    assert!(
        entered_rx.recv_timeout(PROGRESS_CAP).is_ok(),
        "the held fence never started, so no exclusive control owns the slot"
    );
    blocked.reactor.control_cap = Some(WAIT_CAP);
    let page = std::thread::spawn(move || blocked.replay_live_wal_page(2, 1, 0, 1, through));
    // Follow observed progress: the owner holds the fence and now holds the
    // page request too, so the page waits for the exclusive slot.
    let admitted_by = Instant::now() + PROGRESS_CAP;
    while source.fixture.node.control.pending_requests_for_test() < 2 {
        assert!(
            Instant::now() < admitted_by,
            "the owner never admitted the replay page while the fence ran"
        );
        std::thread::yield_now();
    }
    let error = match page.join().expect("the page thread panicked") {
        Ok(page) => panic!(
            "the page must not answer while the fence owns the exclusive slot; got {} batches",
            page.batches.len()
        ),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("remote operation deadline expired"),
        "the waiting page reports the control deadline: {error}"
    );
    // Release the fence; the same sealed epoch is replayable under authority 3.
    resume_tx.send(()).expect("the fence holder is live");
    fence
        .join()
        .expect("the fence thread panicked")
        .expect("the fence completes after release");
    released.reactor.control_cap = Some(WAIT_CAP);
    let page = released
        .replay_live_wal_page(3, 1, 0, 1, through)
        .expect("the released page completes");
    assert_eq!(
        page.batches.len(),
        3,
        "the released page returned {} batches",
        page.batches.len()
    );
}

/// Production cap override of the flush barrier in the barrier test, not a
/// patience bound (TST-9's one patience bound is `WAIT_CAP`). It is long enough
/// for a healthy flusher on a slow laptop and short enough to keep the test
/// quick.
const BARRIER_CAP: Duration = Duration::from_millis(500);

/// Fix 1: a flusher that cannot answer a barrier fails that one page with the
/// typed, named barrier error; nothing is poisoned, and the same page completes
/// once the flusher resumes.
#[test]
fn replay_page_barrier_names_the_flush_barrier_timeout() {
    let mut source = PageSource::new(PARTITION_BARRIER);
    source.live_config.connect_timeout_ms = BARRIER_CLIENT_TIMEOUT_MS;
    // Both readers connect before the flusher is held. The Status handshake no
    // longer joins the flush barrier; the page request below is the control
    // that waits at the held barrier.
    let mut blocked = source.client();
    let mut released = source.client();
    let log = source.fixture.node.log_for_test(2);
    let (_, persist_resume) = log.pause_next_persist();
    // An append after the pause is armed keeps the serving log beyond its
    // durable prefix, so the page's barrier must persist it. Either the log's
    // syncer or the barrier takes the pause; both orders block the barrier.
    source.append_serving_batch(4);
    source
        .fixture
        .node
        .control
        .set_flush_barrier_cap_for_test(BARRIER_CAP);
    blocked.reactor.control_cap = Some(WAIT_CAP);
    let error = match blocked.replay_live_wal_page(2, 1, 0, 1, source.through) {
        Ok(page) => panic!(
            "the barrier cannot answer while the flusher is paused; got {} batches",
            page.batches.len()
        ),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "the barrier timeout keeps the typed class: {error}"
    );
    assert!(
        error.to_string().contains("flush barrier"),
        "the error names the flush barrier stage: {error}"
    );
    // Release the flusher: the same page completes, so the timeout poisoned
    // nothing and left no state behind.
    persist_resume.send(()).expect("the paused flush is live");
    source
        .fixture
        .node
        .control
        .set_flush_barrier_cap_for_test(WAIT_CAP);
    released.reactor.control_cap = Some(WAIT_CAP);
    let page = released
        .replay_live_wal_page(2, 1, 0, 1, source.through)
        .expect("the page completes after the flusher resumes");
    assert_eq!(
        page.batches.len(),
        3,
        "the released page returned {} batches",
        page.batches.len()
    );
    let stats = released
        .partition_stats()
        .expect("the owner serves diagnostics after a barrier timeout");
    assert_eq!(
        stats.control.flush_barrier_expired, 1,
        "the one timed-out barrier is counted exactly once"
    );
}

/// Fix 2: the page control of a sealed epoch completes while a stream request
/// of the serving epoch holds an append ticket. The page must not wait for
/// stream work; its own bytes are immutable and the gate orders lifecycle
/// changes. The reply is asserted at the owner (a `ReplayPageStart` event
/// followed by its `ControlReplied`), not by the client call: the call also
/// releases the page's epoch pin, a lifecycle control that stays ordered
/// behind the parked stream request.
#[test]
fn replay_page_completes_while_a_stream_request_is_active() {
    use crate::distributed::owner_events::{self, OwnerEventKind};
    let _capture = owner_events::OWNER_EVENTS_TEST_LOCK.lock();
    owner_events::enable(65_536);
    let source = PageSource::new(PARTITION_COMPLETES);
    let prior = tempdir::TempDir::new("replay-owner-events").unwrap();
    // Start from an empty capture: `dropped` then counts only this test.
    owner_events::drain_json(&prior.path().join("prior-owner-events.json")).unwrap();
    // Both readers connect before a stream request holds its append ticket: a
    // Status handshake is an exclusive control and waits for stream work.
    let mut prover = source.client();
    let mut page_reader = source.client();
    let (stream_entered, stream_resume) = source.fixture.node.control.pause_next_stream_request();
    let poll = std::thread::spawn(move || {
        prover.request(Request::DurableProgress {
            authority_epoch: 2,
            epoch: 2,
            after: 0,
            max_wait_ms: 0,
            sync: false,
        })
    });
    assert!(
        stream_entered.recv_timeout(PROGRESS_CAP).is_ok(),
        "the position proof never took its append ticket"
    );
    let (before, dropped) = owner_events::snapshot();
    assert_eq!(
        dropped, 0,
        "the owner event capture dropped {dropped} events"
    );
    let before = before.len();
    page_reader.reactor.control_cap = Some(WAIT_CAP);
    let through = source.through;
    let page = std::thread::spawn(move || page_reader.replay_live_wal_page(2, 1, 0, 1, through));
    // Follow observed progress: the owner starts the page control and replies
    // to it while the position proof still holds its append ticket.
    let replied_by = Instant::now() + PROGRESS_CAP;
    let page_id = loop {
        let (events, dropped) = owner_events::snapshot();
        assert_eq!(
            dropped, 0,
            "the owner event capture dropped {dropped} events"
        );
        let started = events[before..]
            .iter()
            .find(|event| {
                event.partition == PARTITION_COMPLETES
                    && event.kind == OwnerEventKind::ReplayPageStart
            })
            .map(|event| event.a);
        if let Some(id) = started
            && events[before..].iter().any(|event| {
                event.partition == PARTITION_COMPLETES
                    && event.kind == OwnerEventKind::ControlReplied
                    && event.a == id
            })
        {
            break id;
        }
        assert!(
            Instant::now() < replied_by,
            "the owner did not reply to a sealed-epoch page while a stream request was active"
        );
        std::thread::yield_now();
    };
    assert!(
        page_id != 0,
        "the page reply is recorded under a request id"
    );
    // Release the stream request: the page's epoch pin release was ordered
    // behind it and the call now returns the page it read.
    stream_resume
        .send(())
        .expect("the paused position proof is live");
    let page = page
        .join()
        .expect("the page thread panicked")
        .expect("the page completes after the stream request resumes");
    assert_eq!(
        page.batches.len(),
        3,
        "the page returned {} batches",
        page.batches.len()
    );
    assert!(
        poll.join()
            .expect("the stream poll thread panicked")
            .is_ok(),
        "the stream poll completes"
    );
}

/// A barrier control rejected because the flush queue is full fails alone: the
/// control owner still admits a read-owned control, and the flusher drains the
/// abandoned barriers once it resumes.
#[test]
fn a_full_flush_queue_rejects_one_control_and_keeps_the_owner_answering() {
    let mut source = PageSource::new(PARTITION_FULL_QUEUE);
    let log = source.fixture.node.log_for_test(2);
    let (_, persist_resume) = log.pause_next_persist();
    // The pending append makes the barrier persist; either the log's syncer or
    // the barrier takes the pause, and both orders block the flusher.
    source.append_serving_batch(4);
    source
        .fixture
        .node
        .control
        .set_flush_barrier_cap_for_test(Duration::ZERO);
    // Status no longer joins the flush barrier: the read-only `Stats` request
    // is the vehicle that fills the queue with barrier sends.
    let flush_queue = u64::try_from(control::FLUSH_QUEUE).expect("the queue bound fits");
    let mut rejected = false;
    for id in 0..flush_queue + 4 {
        match source.fixture.node.barrier_control_for_test(id) {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    error.to_string().contains("flush queue is full"),
                    "the full queue names its stage: {error}"
                );
                rejected = true;
                break;
            }
            Err(error) => assert!(
                error.to_string().contains("flush barrier"),
                "only a barrier deadline is expected while the flusher is held: {error}"
            ),
            Ok(_) => panic!(
                "a barrier control completed while the flusher was held and the cap was zero"
            ),
        }
    }
    assert!(
        rejected,
        "the queue fills within FLUSH_QUEUE plus its margin"
    );
    // The owner still schedules and answers controls: the next one takes the
    // same typed rejection promptly instead of hanging on the queue lock.
    let again = source
        .fixture
        .node
        .barrier_control_for_test(flush_queue + 4)
        .expect_err("the queue is still full");
    assert_eq!(
        again.kind(),
        std::io::ErrorKind::WouldBlock,
        "the owner answers the next control while the queue is full: {again}"
    );
    // Release the flusher: it drains the abandoned barriers and answers again.
    persist_resume.send(()).expect("the paused flush is live");
    source
        .fixture
        .node
        .control
        .set_flush_barrier_cap_for_test(WAIT_CAP);
    let answered_by = Instant::now() + PROGRESS_CAP;
    let mut answered = false;
    let mut id = flush_queue + 5;
    while Instant::now() < answered_by {
        match source.fixture.node.barrier_control_for_test(id) {
            Ok(_) => {
                answered = true;
                break;
            }
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || (error.kind() == std::io::ErrorKind::TimedOut
                        && error.to_string().contains("flush barrier")) =>
            {
                // Still draining: the queue is full or this barrier waited
                // behind the backlog. Retry within the bound.
            }
            Err(error) => panic!("an unexpected control failure while draining: {error}"),
        }
        id += 1;
    }
    assert!(
        answered,
        "the owner answers once the flusher drains the queue"
    );
}

/// Shutdown must not hold the queue lock while it waits for room in a full
/// flush channel: the flusher's failure path needs that lock, and every other
/// user of the owner would stall behind a teardown.
#[test]
fn a_shutdown_barrier_does_not_hold_the_queue_lock() {
    let mut source = PageSource::new(PARTITION_SHUTDOWN);
    let flush_queue = u64::try_from(control::FLUSH_QUEUE).expect("the queue bound fits");
    let log = source.fixture.node.log_for_test(2);
    let (_, persist_resume) = log.pause_next_persist();
    // The pending append makes the barrier persist; either the log's syncer or
    // the barrier takes the pause, and both orders block the flusher.
    source.append_serving_batch(4);
    source
        .fixture
        .node
        .control
        .set_flush_barrier_cap_for_test(Duration::ZERO);
    // Fill the channel with the barriers of timed-out controls.
    let mut full = false;
    for id in 0..flush_queue + 4 {
        match source.fixture.node.barrier_control_for_test(id) {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                full = true;
                break;
            }
            Err(error) => assert!(
                error.to_string().contains("flush barrier"),
                "only a barrier deadline is expected while the flusher is held: {error}"
            ),
            Ok(_) => panic!(
                "a barrier control completed while the flusher was held and the cap was zero"
            ),
        }
    }
    assert!(full, "the queue fills within FLUSH_QUEUE plus its margin");
    // Shutdown waits for room after it stops admissions. Its wait must not
    // hold the queue lock: the probe below takes that lock.
    let node = source.fixture.node.clone();
    let shutdown = std::thread::spawn(move || node.control.finish_live_target_shutdown());
    let probe_node = source.fixture.node.clone();
    let (probe_tx, probe_rx) = std::sync::mpsc::sync_channel(1);
    let probe = std::thread::spawn(move || {
        let by = Instant::now() + PROGRESS_CAP;
        let mut seen = false;
        while Instant::now() < by {
            if probe_node.control.stopped_for_test() {
                seen = true;
                break;
            }
            std::thread::yield_now();
        }
        let _ = probe_tx.send(seen);
    });
    let seen = probe_rx.recv_timeout(PROGRESS_CAP).unwrap_or(false);
    // Release the flusher on every path, so a failed probe cannot strand the
    // shutdown thread.
    persist_resume.send(()).expect("the paused flush is live");
    assert!(
        seen,
        "the queue lock stays available while shutdown waits for room"
    );
    probe.join().expect("the probe thread panicked");
    let _stats = shutdown
        .join()
        .expect("the shutdown thread panicked")
        .expect("shutdown completes after the flusher drains");
}

#[test]
fn replay_page_controlled_uses_one_shared_deadline_and_cancellation() {
    let source = PageSource::new(PARTITION_CONTROL);
    let mut client = source.client();
    let control = crate::distributed::tcp::RecoveryControl::new(Duration::from_millis(100));
    let first = control.deadline();
    std::thread::sleep(Duration::from_millis(5));
    assert_eq!(
        control.deadline(),
        first,
        "reading the shared deadline must not re-arm the connect timeout"
    );
    control.progressed();
    assert!(
        control.deadline() > first,
        "a successful page extends the shared inactivity deadline"
    );
    control.cancel_with(&crate::distributed::tcp::TcpError::with_kind(
        std::io::ErrorKind::Interrupted,
        "owner replay cancelled after another stream failed",
    ));
    let error = match client.replay_live_wal_page_controlled(2, 1, 0, 1, source.through, &control) {
        Ok(_) => panic!("a cancelled replay run must not return a page"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::Interrupted,
        "cancellation keeps its own typed class: {error}"
    );
    assert!(
        error.to_string().contains("cancelled"),
        "the cancellation names the shared producer stop: {error}"
    );
    let expired = crate::distributed::tcp::RecoveryControl::new(Duration::from_millis(1));
    std::thread::sleep(Duration::from_millis(5));
    let error = match client.replay_live_wal_page_controlled(2, 1, 0, 1, source.through, &expired) {
        Ok(_) => panic!("an expired shared deadline must not return a page"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "an expired shared deadline keeps the timeout class: {error}"
    );
    assert!(
        error.to_string().contains("deadline expired"),
        "the timeout names the shared replay deadline: {error}"
    );
    assert!(
        error.to_string().contains("stage=owner page request"),
        "the timeout names the waiting owner page request: {error}"
    );
    assert!(
        error.to_string().contains("stream="),
        "the timeout names the waiting stream: {error}"
    );
    let primary = crate::distributed::tcp::RecoveryControl::new(Duration::from_secs(1));
    let first = crate::distributed::tcp::TcpError::with_kind(
        std::io::ErrorKind::ConnectionAborted,
        "first producer lost its controller",
    );
    primary.cancel_with(&first);
    primary.cancel_with(&crate::distributed::tcp::TcpError::with_kind(
        std::io::ErrorKind::TimedOut,
        "later producer deadline",
    ));
    let surfaced = primary.cancelled_failure();
    assert_eq!(
        surfaced.kind(),
        std::io::ErrorKind::ConnectionAborted,
        "the first producer failure must win over later cancellations: {surfaced}"
    );
    assert_eq!(
        surfaced.to_string(),
        "first producer lost its controller",
        "cancelled producers must surface the stored primary failure"
    );
}

/// A later generation's producers start only after the earlier one is applied,
/// so that apply time must not count against the owner deadline.
#[test]
fn replay_of_the_next_generation_is_not_charged_the_apply_of_the_one_before() {
    use crate::distributed::hybrid::config::HybridIndexConfig;
    use crate::distributed::hybrid::loader::CutSources;
    use crate::distributed::hybrid::region::StreamFront;
    use crate::distributed::hybrid::replay::{ReplayTransport, replay_into};
    use crate::distributed::hybrid::table::HybridTable;
    use crate::key_shape::{KeyShape, KeySpaceConfig, KeyType};
    use crate::wal_replay::hooks;

    const TIMEOUT: Duration = Duration::from_secs(2);
    const APPLY: Duration = Duration::from_millis(2500);

    let mut source = PageSource::new_with_separate_groups(PARTITION_SPILL, 2);
    // Seal generation 2 as well, with its two batches.
    let through = source.append_serving_batch(4);
    source
        .fixture
        .node
        .log_for_test(2)
        .persist_wal_through(through)
        .unwrap();
    source
        .writer
        .close_leased_extent(&mut Vec::new(), None)
        .unwrap();
    source.writer.fence_to(3, Vec::new()).unwrap();
    let client = source.client();
    let mut clients = [client];
    let partitions = [PARTITION_SPILL];
    let shape = Arc::new(KeyShape::new_single_config(
        4,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::default().with_max_dirty_keys(1),
    ));
    let dir = tempdir::TempDir::new("replay-deadline-generation").expect("scratch directory");
    let live_streams = [(PARTITION_SPILL, 1), (PARTITION_SPILL, 2)];
    let table = HybridTable::open_with_partitions(
        dir.path(),
        shape,
        &HybridIndexConfig::default(),
        CutSources::new(1),
        crate::metrics::Metrics::new(),
        &partitions,
        &live_streams,
    )
    .expect("open table");
    let fronts = [1, 2].map(|generation| StreamFront {
        partition: PARTITION_SPILL,
        generation,
        replay_from: 0,
        synced_end: 0,
    });
    let _hook = hooks::install(move |_| std::thread::sleep(APPLY));
    let mut transport = ReplayTransport {
        clients: &mut clients,
        partitions: &partitions,
        page_limit: 1,
        authority_epoch: 3,
        fragment_bytes: source.fixture.config.partition.fragment_bytes,
        recovery_timeout: TIMEOUT,
    };
    let report = replay_into(&table, &mut transport, |_| true, &fronts, &live_streams)
        .expect("applying generation 1 must not expire the deadline of generation 2");
    assert_eq!(report.tail_batches, 4, "both generations are replayed");
}

#[test]
fn replay_completes_when_a_producer_waits_on_a_slow_local_spill() {
    use crate::distributed::hybrid::config::HybridIndexConfig;
    use crate::distributed::hybrid::loader::CutSources;
    use crate::distributed::hybrid::region::StreamFront;
    use crate::distributed::hybrid::replay::{ReplayTransport, replay_into};
    use crate::distributed::hybrid::table::HybridTable;
    use crate::key_shape::{KeyShape, KeySpaceConfig, KeyType};
    use crate::wal_replay::hooks;
    use std::cell::RefCell;
    use std::rc::Rc;

    let source = PageSource::new_with_separate_groups(PARTITION_SPILL, 4);
    let client = source.client();
    let mut clients = [client];
    let partitions = [PARTITION_SPILL];
    let shape = Arc::new(KeyShape::new_single_config(
        4,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::default().with_max_dirty_keys(1),
    ));
    let dir = tempdir::TempDir::new("replay-deadline-spill").expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = HybridTable::open(
        dir.path(),
        shape,
        &HybridIndexConfig::default(),
        cuts,
        crate::metrics::Metrics::new(),
        &partitions,
    )
    .expect("open table");
    let fronts = [StreamFront {
        partition: PARTITION_SPILL,
        generation: 1,
        replay_from: 0,
        synced_end: 0,
    }];
    let live_streams = [(PARTITION_SPILL, 1)];
    let spills = Rc::new(RefCell::new(0usize));
    let log = Rc::clone(&spills);
    let _hook = hooks::install(move |spill| {
        *log.borrow_mut() += 1;
        if spill.ordinal == 1 {
            // The merge thread is in a spill while the producer waits on the
            // rendezvous channel. That wait is local, so it must not expire the
            // shared owner deadline; it deliberately outlasts the timeout.
            std::thread::sleep(SLOW_LOCAL_SPILL_WAIT);
        }
    });
    let mut transport = ReplayTransport {
        clients: &mut clients,
        partitions: &partitions,
        page_limit: 1,
        authority_epoch: 2,
        fragment_bytes: source.fixture.config.partition.fragment_bytes,
        recovery_timeout: SLOW_LOCAL_SPILL_TIMEOUT,
    };
    let report = replay_into(&table, &mut transport, |_| true, &fronts, &live_streams)
        .expect("a local spill wait must not expire the owner replay deadline");
    assert_eq!(report.tail_batches, 4, "every sealed batch is replayed");
    assert!(
        *spills.borrow() > 0,
        "the lowered replay buffer budget must force a spill"
    );
}

#[test]
fn stalled_owner_page_expires_with_owner_page_request_stage() {
    let source = PageSource::new(PARTITION_EXPIRY);
    let mut client = source.client();
    let control = RecoveryControl::new(Duration::from_millis(1));
    std::thread::sleep(Duration::from_millis(5));
    let error = match client.replay_live_wal_page_controlled(2, 1, 0, 1, source.through, &control) {
        Ok(_) => panic!("an expired owner page request must fail"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a stalled owner page keeps the timeout class: {error}"
    );
    let text = error.to_string();
    assert!(
        text.starts_with("owner replay deadline expired"),
        "the expiry keeps the stable leading text: {text}"
    );
    assert!(
        text.contains("stage=owner page request"),
        "the expiry names the waiting owner page request: {text}"
    );
    assert!(
        text.contains(&format!("stream={PARTITION_EXPIRY}/1")),
        "the expiry names the waiting stream: {text}"
    );
    assert!(
        text.contains("idle_ms="),
        "the expiry reports the idle time since the last progress: {text}"
    );
}
