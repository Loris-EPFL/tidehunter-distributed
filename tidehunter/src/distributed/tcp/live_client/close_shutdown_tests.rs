//! Close/shutdown regressions: never-bound extents close without opening a
//! queue, an unavoidable close rebind retries a definitive connect rejection
//! within the shutdown deadline, a reused rollover queue still writes its tail
//! marker, and an accepted asynchronous control reply is drained before the
//! session closes.

use super::super::Client;
use super::leased_tests::Fixture;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::nvmeof::live_connect::{
    LiveConnectTarget, LiveConnectionRegistry, RegistryMode,
};
use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::write_timeline::WriteTimeline;
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

fn write(client: &mut Client, fixture: &Fixture, sequence: u64) {
    client
        .submit_and_drain_leased_group(
            1,
            vec![fixture.batch(sequence)],
            &WriteTimeline::default(),
            2,
        )
        .unwrap();
}

#[test]
fn never_bound_extent_closes_without_opening_a_queue() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer_without_ahead();
    let leased = client.lease_live_extent(1).unwrap();
    let path = leased.extent.segment.path.clone();
    client.install_leased_extent(leased).unwrap();
    assert!(!client.live_leased.current.as_ref().unwrap().queue_bound);
    // Any attempt to bind a queue fails; closing a never-bound extent must
    // settle it by control adoption with through=start and no skip frame.
    client.leased_test_fail_next_queue_open();
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    assert!(client.live_writer.is_none());
    let file = std::fs::File::open(path).unwrap();
    let mut marker = [0u8; 8];
    std::os::unix::fs::FileExt::read_exact_at(&file, &mut marker, 0).unwrap();
    assert_eq!(
        &marker,
        crate::crc::CrcFrame::skip_marker().as_ref(),
        "the owner writes and syncs the boundary marker without a coordinator queue"
    );
}

#[test]
fn reused_rollover_queue_marks_the_successor_bound_and_writes_its_marker() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer();
    let timeline = WriteTimeline::default();
    let mut sequence = 0u64;
    loop {
        let batch = fixture.wide_batch(sequence);
        client
            .submit_and_drain_leased_group(1, vec![batch], &timeline, 2)
            .unwrap();
        sequence += 1;
        let current = client.live_leased.current.as_ref().unwrap();
        if current.lease.extent.segment.file_index == 0 && current.lease.extent.start == 64 * 1024 {
            break;
        }
        assert!(sequence < 200, "fixture did not roll over within one file");
    }
    let current = client.live_leased.current.as_ref().unwrap();
    assert!(
        current.queue_bound,
        "a successor extent that reuses the bound queue is bound"
    );
    let cursor = current.cursor();
    assert!(cursor < current.lease.extent.end);
    let path = current.lease.extent.segment.path.clone();
    let bytes = current.lease.extent.segment.bytes;
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    let file = std::fs::File::open(path).unwrap();
    let mut marker = [0u8; 8];
    std::os::unix::fs::FileExt::read_exact_at(&file, &mut marker, cursor % bytes).unwrap();
    assert_eq!(
        &marker,
        crate::crc::CrcFrame::skip_marker().as_ref(),
        "the written successor extent closes with its tail marker"
    );
}

#[test]
fn close_rebind_retries_rejected_connect_and_waits_for_delayed_namespace() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer_without_ahead();
    write(&mut client, &fixture, 0);
    let lease = client.live_leased.current.as_ref().unwrap().lease.clone();
    let binding = lease.binding.clone();
    let segment = lease.extent.segment.clone();
    // Release the bound queue so close must rebind it (the unavoidable case).
    client.live_writer = None;

    let pool_dir = tempdir::TempDir::new("close-rebind-pool").unwrap();
    let registry =
        LiveConnectionRegistry::open(&pool_dir.path().join("registry"), RegistryMode::Retire)
            .unwrap();
    let pool = Arc::new(LiveControllerPool::new(registry, 2, 1).unwrap());
    let target = LiveConnectTarget {
        path: 0,
        nqn: binding.nqn.clone(),
        uuid: binding.uuid,
        nsid: binding.nsid,
        bytes: binding.bytes,
        block_size: binding.block_size,
        address: binding.address.clone(),
        service: binding.service,
        transport: binding.transport,
        geometry: client.live_config.as_ref().unwrap().queue_geometry,
    };
    pool.register_local_target(
        &target,
        LiveNamespaceAccess::ReadWrite,
        segment.path.clone(),
    )
    .unwrap();
    client.set_live_pool(pool.clone());
    client.live_write_local_fixture = false;

    // The namespace wait observes an event-driven delay before close proceeds.
    let state = Arc::new((Mutex::new((false, false)), Condvar::new()));
    let hook_state = state.clone();
    client.leased_test_late_namespace_wait(Arc::new(move |_deadline| {
        let (lock, cv) = &*hook_state;
        let mut entered = lock.lock().unwrap();
        entered.0 = true;
        cv.notify_all();
        let (entered, waited) = cv
            .wait_timeout_while(entered, Duration::from_secs(2), |state| !state.1)
            .unwrap();
        if waited.timed_out() || !entered.1 {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "late wait"));
        }
        Ok(())
    }));
    let helper_state = state.clone();
    let helper = std::thread::spawn(move || {
        let (lock, cv) = &*helper_state;
        let state = lock.lock().unwrap();
        let (mut state, _) = cv
            .wait_timeout_while(state, Duration::from_secs(2), |state| !state.0)
            .unwrap();
        state.1 = true;
        cv.notify_all();
    });
    pool.fail_next_connect_rejected_for_test();
    let deadline = Instant::now() + Duration::from_secs(3);
    client
        .close_live_writer_until(&mut Vec::new(), None, deadline)
        .expect("close retries the rejected connect and waits for the namespace");
    helper.join().unwrap();
    let (entered, released) = *state.0.lock().unwrap();
    assert!(entered && released, "the namespace wait ran before close");
    assert_eq!(
        pool.connect_attempts(),
        2,
        "one rejected connect was retried once within the deadline"
    );
    client.live_writer = None;
    client.live_pool = None;
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .unwrap();
}

#[test]
fn accepted_asynchronous_control_reply_is_drained_before_session_close() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer_without_ahead();
    write(&mut client, &fixture, 0);
    client.submit_leased_adoption(true).unwrap();
    assert!(
        client.checkpoint_control_pending(),
        "an asynchronous adoption request is awaiting its reply"
    );
    client
        .drain_pending_control(Instant::now() + Duration::from_secs(2))
        .expect("the accepted request reply is drained");
    assert!(
        !client.checkpoint_control_pending(),
        "the drained reply clears the accepted control request"
    );
    assert!(client.take_control().is_none());
}

#[test]
fn drain_pending_control_times_out_at_the_deadline_without_a_reply() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer();
    write(&mut client, &fixture, 0);
    client.wait_leased_control(&mut Vec::new(), None).unwrap();
    assert!(
        !client.checkpoint_control_pending(),
        "the initial prelease reply was harvested"
    );
    let (entered, entered_rx) = std::sync::mpsc::channel::<u8>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let pause: Arc<dyn Fn(u8) + Send + Sync> = Arc::new(move |kind: u8| {
        let _ = entered.send(kind);
        if let Ok(release) = release_rx.lock() {
            let _ = release.recv();
        }
    });
    fixture.node.set_adopt_pause_for_test(Some(pause));
    client.submit_leased_adoption(true).unwrap();
    client.progress_session().unwrap();
    assert!(
        client.checkpoint_control_pending(),
        "the adoption request is awaiting its reply"
    );
    assert_eq!(
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        34,
        "the owner accepted the adoption request"
    );
    let deadline = Instant::now() + Duration::from_millis(50);
    let started = Instant::now();
    let error = client
        .drain_pending_control(deadline)
        .expect_err("an unreplied accepted request must time out");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the drain stays bounded by its deadline"
    );
    release.send(()).unwrap();
    client
        .drain_pending_control(Instant::now() + Duration::from_secs(2))
        .expect("the reply drains after release");
    assert!(!client.checkpoint_control_pending());
    fixture.node.set_adopt_pause_for_test(None);
}
