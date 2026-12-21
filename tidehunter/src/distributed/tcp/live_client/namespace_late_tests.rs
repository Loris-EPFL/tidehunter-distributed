//! Late namespace appearance on the write path.
//!
//! The write queue opens a namespace before any frame is reserved or submitted.
//! This test drives the production namespace resolver (`resolve_namespace` ->
//! `wait_for_namespace_disk`) with a temp sysfs controller, a temp block disk
//! fixture, and an injected `NamespaceWatchFactory`. The local fixture
//! replaces only the final kernel namespace open: the batch must stay in that
//! open until the namespace appears past the removed 2 s window, then succeed
//! with one frame prefix and no resume.

use super::super::Client;
use super::super::leased_tests::{Fixture, owner_read};
use super::LeasedSubmit;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::nvmeof::live_connect::{
    LiveConnectTarget, LiveConnectionRegistry, NamespaceWatch, NamespaceWatchFactory, RegistryMode,
    resolve_namespace_fixture_for_test,
};
use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::remote_db::FramePacking;
use crate::distributed::write_timeline::WriteTimeline;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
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

fn uuid_string(bytes: [u8; 16]) -> String {
    let hex = |range: std::ops::Range<usize>| {
        bytes[range]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    format!(
        "{}-{}-{}-{}-{}",
        hex(0..4),
        hex(4..6),
        hex(6..8),
        hex(8..10),
        hex(10..16)
    )
}

fn write_controller(root: &Path, target: &LiveConnectTarget) {
    let controller = root.join("nvme7");
    std::fs::create_dir_all(&controller).unwrap();
    for (attribute, value) in [
        ("subsysnqn", format!("{}\n", target.nqn)),
        ("transport", "tcp\n".to_owned()),
        ("hostnqn", "nqn.2026-01.test:host\n".to_owned()),
        (
            "hostid",
            "02020202-0202-0202-0202-020202020202\n".to_owned(),
        ),
        (
            "address",
            format!("traddr={},trsvcid={}\n", target.address, target.service),
        ),
        ("state", "live\n".to_owned()),
    ] {
        std::fs::write(controller.join(attribute), value).unwrap();
    }
}

fn write_disk(block_root: &Path, controller: &Path, target: &LiveConnectTarget) {
    let disk = block_root.join("nvme7n1");
    std::fs::create_dir_all(&disk).unwrap();
    std::os::unix::fs::symlink(controller, disk.join("device")).unwrap();
    let uuid = uuid_string(target.uuid);
    for (attribute, value) in [
        ("hidden", "0\n".to_owned()),
        ("nsid", format!("{}\n", target.nsid)),
        ("uuid", format!("{uuid}\n")),
        ("wwid", format!("uuid.{uuid}\n")),
        ("dev", "259:7\n".to_owned()),
    ] {
        std::fs::write(disk.join(attribute), value).unwrap();
    }
}

#[derive(Default)]
struct LateState {
    waiting: bool,
    released: bool,
}

struct LateWatch {
    state: Arc<(Mutex<LateState>, Condvar)>,
}

impl NamespaceWatch for LateWatch {
    fn wait(&mut self, _controller: &str, deadline: Instant) -> io::Result<()> {
        let (lock, cv) = &*self.state;
        let mut state = lock.lock().expect("late namespace state lock");
        state.waiting = true;
        cv.notify_all();
        let timeout = deadline.saturating_duration_since(Instant::now());
        let (mut state, result) = cv
            .wait_timeout_while(state, timeout, |state| !state.released)
            .expect("late namespace condvar");
        if !state.released {
            let _ = result;
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "late namespace event",
            ));
        }
        state.released = false;
        state.waiting = false;
        Ok(())
    }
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
        path: 0,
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
    pool.register_local_target(
        &target,
        LiveNamespaceAccess::ReadWrite,
        segment.path.clone(),
    )
    .expect("fixture namespace");
    client.set_live_pool(pool.clone());
    client.live_write_local_fixture = false;

    let controller_root = directory.path().join("controllers");
    let block_root = directory.path().join("block");
    std::fs::create_dir_all(&block_root).unwrap();
    write_controller(&controller_root, &target);
    let state = Arc::new((Mutex::new(LateState::default()), Condvar::new()));
    let watch_state = state.clone();
    let factory: NamespaceWatchFactory = Arc::new(move || {
        Ok(Box::new(LateWatch {
            state: watch_state.clone(),
        }) as Box<dyn NamespaceWatch>)
    });
    let helper_state = state.clone();
    let helper_controller = controller_root.join("nvme7");
    let helper_block_root = block_root.clone();
    let helper_target = target.clone();
    let helper = std::thread::spawn(move || {
        let (lock, cv) = &*helper_state;
        let guard = lock.lock().expect("late namespace helper lock");
        let (_guard, result) = cv
            .wait_timeout_while(guard, Duration::from_secs(5), |state| !state.waiting)
            .expect("late namespace helper condvar");
        assert!(
            !result.timed_out(),
            "the write path must wait on the namespace resolver's event watch"
        );
        drop(_guard);
        // Stimulus: reproduce the W2 kernel appearance latency beyond the
        // removed fixed 2 s appear window. The write must not fail or reserve.
        std::thread::sleep(Duration::from_millis(2_100));
        write_disk(&helper_block_root, &helper_controller, &helper_target);
        let (lock, cv) = &*helper_state;
        let mut state = lock.lock().expect("late namespace helper release lock");
        state.released = true;
        state.waiting = false;
        cv.notify_all();
    });

    let hook_controller_root = controller_root;
    let hook_block_root = block_root;
    let hook_target = target;
    let hook_factory = factory;
    let hook_binding_file: PathBuf = segment.path.clone();
    client.leased_test_late_namespace_wait(Arc::new(move |deadline: Instant| {
        resolve_namespace_fixture_for_test(
            hook_controller_root.clone(),
            hook_block_root.clone(),
            hook_target.clone(),
            hook_factory.clone(),
            hook_binding_file.clone(),
            deadline,
        )
        .map(|_| ())
    }));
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
