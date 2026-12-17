//! Late namespace appearance on the write path.
//!
//! The write queue opens a namespace before any frame is reserved or submitted.
//! The local fixture replaces only the kernel namespace event wait: the batch
//! must stay in that open until the namespace appears, then succeed with one
//! frame prefix and no resume.

use super::super::Client;
use super::super::leased_tests::{Fixture, owner_read};
use super::LeasedSubmit;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::nvmeof::live_connect::{
    LiveConnectTarget, LiveConnectionRegistry, RegistryMode,
};
use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::remote_db::FramePacking;
use crate::distributed::write_timeline::WriteTimeline;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn writer(fixture: &Fixture) -> Client {
    let mut client = fixture.writer();
    client.leased_test_resume(true);
    client.set_frame_packing(FramePacking::Pack);
    let config = client.live_config.as_mut().expect("a configured writer");
    config.io_timeout_ms = 60_000;
    config.connect_timeout_ms = 5_000;
    client
}

/// A namespace that appears beyond the removed 2 s window is waited for, not
/// failed: the first frame is submitted only after the event and succeeds.
#[test]
fn a_late_namespace_on_the_write_path_waits_and_the_batch_succeeds() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = writer(&fixture);
    let leased = client.lease_live_extent(1).expect("lease the write extent");
    let binding = leased.binding.clone();
    let segment = leased.extent.segment.clone();
    client
        .install_leased_extent(leased)
        .expect("install the write extent");
    let directory = tempdir::TempDir::new("late-namespace-write").expect("pool directory");
    let registry =
        LiveConnectionRegistry::open(&directory.path().join("registry"), RegistryMode::Retire)
            .expect("connection registry");
    let pool = Arc::new(LiveControllerPool::new(registry, 2, 1).expect("controller pool"));
    let target = LiveConnectTarget {
        nqn: binding.nqn.clone(),
        uuid: binding.uuid,
        nsid: binding.nsid,
        bytes: binding.bytes,
        block_size: binding.block_size,
        address: binding.address.clone(),
        service: binding.service,
        transport: binding.transport,
        geometry: client
            .live_config
            .as_ref()
            .expect("configured writer")
            .queue_geometry,
    };
    pool.register_local_target(&target, LiveNamespaceAccess::ReadWrite, segment.path)
        .expect("fixture namespace");
    client.set_live_pool(pool.clone());
    client.live_write_local_fixture = false;
    let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = std::sync::Mutex::new(release_rx);
    client.leased_test_late_namespace_wait(Arc::new(move |deadline: Instant| {
        waiting_tx.send(()).expect("signal the namespace open wait");
        let remaining = deadline.saturating_duration_since(Instant::now());
        release_rx
            .lock()
            .expect("late namespace release lock")
            .recv_timeout(remaining)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "late namespace"))
    }));
    let helper = std::thread::spawn(move || {
        waiting_rx
            .recv()
            .expect("the batch waits for the namespace before reserving");
        // Stimulus: reproduce the W2 kernel appearance latency beyond the
        // removed fixed 2 s appear window. The write must not fail or reserve.
        std::thread::sleep(Duration::from_millis(2_100));
        release_tx
            .send(())
            .expect("the namespace appears within the operation deadline");
    });
    let batch = fixture.batch(0);
    let id = match client
        .submit_leased_group(
            1,
            vec![batch.clone()],
            &WriteTimeline::default(),
            2,
            true,
            false,
        )
        .expect("the late namespace batch submits")
    {
        LeasedSubmit::Submitted(id) => id,
        LeasedSubmit::Deferred(_) => panic!("a fresh frame with spare capacity was deferred"),
    };
    let mut released = Vec::new();
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes after the late namespace opens");
    helper.join().unwrap();
    assert_eq!(released.len(), 1, "one frame was released");
    assert_eq!(released[0].0, id, "the released frame is the submitted one");
    assert_eq!(released[0].1.len(), 1, "one batch receipt was returned");
    let reference = batch
        .record_reference(released[0].1[0].appended().address(), 0)
        .expect("record reference");
    assert_eq!(
        owner_read(&fixture, &reference),
        batch.mutations(),
        "the batch reads back after the late namespace wait"
    );
    assert_eq!(
        client.leased_test_prefix_count(),
        1,
        "the frame prefix was recorded exactly once, after the wait"
    );
    assert!(
        !client.live_write_failed,
        "a late namespace wait is not a write failure"
    );
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.resume_attempts, 0,
        "a namespace wait within the deadline needs no transient resume"
    );
    assert_eq!(counts.resume_refused, 0, "no resume was refused");
    client.live_writer = None;
    client.live_pool = None;
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .expect("pool shutdown");
}
