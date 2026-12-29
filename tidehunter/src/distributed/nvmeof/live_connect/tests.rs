use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::sync::atomic::AtomicUsize;

pub(super) mod access;
mod adoption;
mod adoption_budget;
mod connect;
mod geometry;
mod keep_alive;
mod kernel;
mod removal;
mod resolver;
mod retirement;
mod retry;
mod teardown_disks;
mod watch;

use access::retire_controller;
#[cfg(target_os = "linux")]
pub(in crate::distributed::nvmeof) use kernel::{kernel_log, write_kernel_log};

/// Deadline of a call that must end by timing out. It is the stimulus, not a
/// measurement: the call polls until the deadline and the outcome does not depend on
/// its value. The only way to fail such a test is a stall of the test thread longer
/// than this before the first pass of the call, so the value is large against a
/// scheduling stall and small against the run time. `PROGRESS_CAP` stays the only
/// hang guard.
const EXPECTED_TIMEOUT: Duration = Duration::from_millis(250);

const ADOPT_HOST: &str = "nqn.2026-01.test:host";
const ADOPT_HOST_ID: [u8; 16] = [2; 16];

fn adoption_target(nqn: &str, nsid: u32) -> LiveConnectTarget {
    LiveConnectTarget {
        nqn: nqn.into(),
        uuid: [1; 16],
        nsid,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: LiveQueueGeometry {
            io_queues: 1,
            queue_size: 32,
        },
    }
}

fn adoption_registry(temp: &Path) -> (LiveConnectionRegistry, PathBuf) {
    let controllers = temp.join("controllers");
    std::fs::create_dir_all(&controllers).unwrap();
    let registry = LiveConnectionRegistry::open_at(
        &temp.join("registry"),
        &controllers,
        &temp.join("no-udev-queue"),
        RegistryMode::Adopt,
        KEEP_ALIVE_TMO_SECS,
    )
    .unwrap();
    (registry, controllers)
}

#[allow(clippy::too_many_arguments)]
fn fixture_controller(
    root: &Path,
    instance: u32,
    target: &LiveConnectTarget,
    host_nqn: &str,
    host_id: [u8; 16],
    state: &str,
    geometry: LiveQueueGeometry,
) -> PathBuf {
    let path = root.join(format!("nvme{instance}"));
    std::fs::create_dir(&path).unwrap();
    let host_id = uuid_string(host_id);
    for (name, value) in [
        ("subsysnqn", target.nqn.as_str()),
        ("hostnqn", host_nqn),
        ("hostid", host_id.as_str()),
        ("transport", "tcp"),
        (
            "address",
            "traddr=127.0.0.1,trsvcid=4420,src_addr=127.0.0.1",
        ),
        ("state", state),
    ] {
        std::fs::write(path.join(name), value).unwrap();
    }
    std::fs::write(
        path.join("queue_count"),
        (geometry.io_queues + 1).to_string(),
    )
    .unwrap();
    std::fs::write(path.join("sqsize"), (geometry.queue_size - 1).to_string()).unwrap();
    path
}

fn adoption_intent(target: &LiveConnectTarget) -> Intent {
    Intent {
        target: target.clone(),
        host_nqn: ADOPT_HOST.into(),
        host_id: ADOPT_HOST_ID,
        owner_incarnation: None,
    }
}

/// Remove a fixture controller once its delete store appears, as the kernel
/// would remove the sysfs object. The loop follows observed progress; the
/// deadline is only a hang guard.
fn remove_controller_when_deleted(path: PathBuf) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let deadline = Instant::now() + PROGRESS_CAP;
        while Instant::now() < deadline {
            if path.join("delete_controller").exists() {
                let _ = std::fs::remove_dir_all(&path);
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    })
}

#[derive(Clone)]
struct TestNamespaceEvents {
    pending: Arc<std::sync::atomic::AtomicUsize>,
    wake: Arc<(Mutex<()>, std::sync::Condvar)>,
}

impl TestNamespaceEvents {
    fn new() -> Self {
        Self {
            pending: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            wake: Arc::new((Mutex::new(()), std::sync::Condvar::new())),
        }
    }
    fn signal(&self) {
        self.pending
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let (lock, cv) = &*self.wake;
        let _guard = lock.lock().expect("test namespace watch lock");
        cv.notify_all();
    }
}

struct TestNamespaceWatch {
    events: TestNamespaceEvents,
    waiting: Option<std::sync::mpsc::Sender<()>>,
}

impl super::watch::NamespaceWatch for TestNamespaceWatch {
    fn wait(&mut self, _controller: &str, deadline: Instant) -> io::Result<()> {
        if let Some(waiting) = self.waiting.take() {
            let _ = waiting.send(());
        }
        let (lock, cv) = &*self.events.wake;
        let guard = lock.lock().expect("test namespace watch lock");
        let timeout = deadline.saturating_duration_since(Instant::now());
        let (_guard, result) = cv
            .wait_timeout_while(guard, timeout, |_| {
                self.events
                    .pending
                    .load(std::sync::atomic::Ordering::Acquire)
                    == 0
            })
            .expect("test namespace watch condvar");
        if result.timed_out()
            || self
                .events
                .pending
                .fetch_update(
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                    |pending| pending.checked_sub(1),
                )
                .is_err()
        {
            return Err(super::watch::namespace_appear_timeout());
        }
        Ok(())
    }
}

fn namespace_resolver_fixture(
    temp: &tempdir::TempDir,
    name: &str,
    namespace_watch: Option<super::watch::NamespaceWatchFactory>,
) -> (LiveNamespaceResolver, PathBuf, PathBuf) {
    let controllers = temp.path().join("controllers");
    let controller = controllers.join("nvme7");
    std::fs::create_dir_all(&controller).unwrap();
    let block_root = temp.path().join("block");
    std::fs::create_dir_all(&block_root).unwrap();
    let target = LiveConnectTarget {
        nqn: "nqn.2026-01.test:sub".into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    for (attribute, value) in [
        ("subsysnqn", "nqn.2026-01.test:sub\n"),
        ("transport", "tcp\n"),
        ("hostnqn", "nqn.2026-01.test:host\n"),
        ("hostid", "02020202-0202-0202-0202-020202020202\n"),
        ("address", "traddr=127.0.0.1,trsvcid=4420\n"),
        ("state", "live\n"),
    ] {
        std::fs::write(controller.join(attribute), value).unwrap();
    }
    let directory = File::open(&controller).unwrap();
    let metadata = directory.metadata().unwrap();
    let resolver = LiveNamespaceResolver {
        target,
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        name: name.into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root: controllers.clone(),
        block_root: block_root.clone(),
        udev_queue: temp.path().join("no-udev-queue"),
        hooks: ResolverHooks {
            watch: namespace_watch,
            binding_file: None,
        },
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
        disks: Mutex::default(),
        inline: Default::default(),
    };
    (resolver, controllers, block_root)
}
