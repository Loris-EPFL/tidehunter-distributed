use super::*;

#[test]
fn a_wrapped_lost_controller_still_classifies() {
    use crate::distributed::nvmeof::live_connect::errors::{
        connect_error_after_cleanup, with_context,
    };
    use crate::distributed::nvmeof::live_namespace::{controller_lost, controller_lost_error};

    let wrapped = with_context(
        "wait for the namespace disk",
        Path::new("/sys/block"),
        controller_lost_error(),
    );
    assert!(controller_lost(&wrapped), "{wrapped}");
    let uncleaned =
        connect_error_after_cleanup(wrapped, Err(io::Error::other("disconnect failed")));
    assert!(controller_lost(&uncleaned), "{uncleaned}");
}

#[test]
fn registry_excludes_duplicate_intents_and_holds_lock() {
    let temp = tempdir::TempDir::new("live-connect").unwrap();
    let path = temp.path().join("registry");
    let registry = LiveConnectionRegistry::open(&path, RegistryMode::Retire).unwrap();
    assert!(LiveConnectionRegistry::open(&path, RegistryMode::Retire).is_err());
    let intent = Intent {
        owner_incarnation: None,
        target: LiveConnectTarget {
            nqn: "nqn.2026-01.test:wal".into(),
            uuid: [1; 16],
            nsid: 1,
            bytes: 4096,
            block_size: 4096,
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            geometry: Default::default(),
        },
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
    };
    std::fs::write(path.join("interrupted.tmp"), b"{\"target\":").unwrap();
    assert!(
        !registry
            .has_intent(&intent.target.nqn, &intent.host_nqn)
            .unwrap()
    );
    let journal = registry.reserve(&intent).unwrap();
    assert!(
        registry
            .has_intent(&intent.target.nqn, &intent.host_nqn)
            .unwrap()
    );
    assert!(registry.reserve(&intent).is_err());
    let restored: Intent = serde_json::from_slice(&std::fs::read(&journal).unwrap()).unwrap();
    assert_eq!(restored.host_nqn, intent.host_nqn);
    assert_eq!(restored.target.uuid, intent.target.uuid);
    registry.remove_intent(&journal).unwrap();
    assert!(
        !registry
            .has_intent(&intent.target.nqn, &intent.host_nqn)
            .unwrap()
    );
    drop(registry);
    let registry = LiveConnectionRegistry::open(&path, RegistryMode::Retire).unwrap();
    assert!(registry.reserve(&intent).is_ok());
}

#[test]
fn expired_deadline_after_reserve_returns_deadline_without_spawning_worker() {
    let temp = tempdir::TempDir::new("connect-reserve-deadline").unwrap();
    let (registry, _controllers) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:reserve-expired", 1);
    let base = Instant::now();
    let deadline = base + Duration::from_millis(100);
    let ticks = std::cell::Cell::new(0u32);
    let error = match LiveController::connect_controller_once_with_clock(
        &registry,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        None,
        deadline,
        || {
            let tick = ticks.get();
            ticks.set(tick + 1);
            if tick == 0 {
                base
            } else {
                // The clock advances past the deadline while reserve persists
                // the intent; no worker may exist at the post-reserve check.
                base + Duration::from_millis(200)
            }
        },
    ) {
        Ok(_) => panic!("an expired connect must not return a controller"),
        Err(error) => error,
    };
    assert_eq!(ticks.get(), 2, "the deadline is rechecked after reserve");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(
        connect_worker_uncertain(&error).is_none(),
        "an expired post-reserve connect is a deadline, not worker uncertainty: {error}"
    );
    assert!(
        !registry
            .has_intent(&target.nqn, ADOPT_HOST)
            .expect("read registry intents"),
        "the expired connect must roll back its durable intent"
    );
}

/// No worker ran, so no controller can exist: the intent must not keep the
/// identity reserved.
#[test]
fn a_connect_whose_worker_cannot_spawn_keeps_no_intent() {
    let temp = tempdir::TempDir::new("connect-spawn-refused").unwrap();
    let (registry, _controllers) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:spawn-refused", 1);
    registry.fail_next_connect_spawn();
    let error = match registry.connect_controller(
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        None,
        Instant::now() + PROGRESS_CAP,
    ) {
        Ok(_) => panic!("a connect without a worker cannot return a controller"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert!(!registry.has_intent(&target.nqn, ADOPT_HOST).unwrap());
}

#[test]
fn batch_udev_settle_disconnect_skips_the_per_controller_wait() {
    use std::os::unix::fs::MetadataExt;

    let temp = tempdir::TempDir::new("udev-settled-disconnect").unwrap();
    let queue = temp.path().join("queue");
    std::fs::write(&queue, b"").unwrap();
    let controllers = temp.path().join("controllers");
    std::fs::create_dir_all(&controllers).unwrap();
    let registry = LiveConnectionRegistry::open_at(
        &temp.path().join("registry"),
        &controllers,
        &queue,
        RegistryMode::Retire,
        KEEP_ALIVE_TMO_SECS,
    )
    .unwrap();
    let directory = File::open(temp.path()).unwrap();
    let metadata = directory.metadata().unwrap();
    let mut controller = LiveController {
        resolver: Arc::new(LiveNamespaceResolver {
            target: adoption_target("nqn.2026-01.test:udev-settled", 1),
            host_nqn: ADOPT_HOST.into(),
            host_id: ADOPT_HOST_ID,
            name: "nvme-test".into(),
            directory,
            inode: metadata.ino(),
            device: metadata.dev(),
            queue: OnceLock::new(),
            controller_root: controllers,
            block_root: PathBuf::from("/sys/class/block"),
            udev_queue: queue,
            disks: Mutex::default(),
            inline: Default::default(),
            hooks: Default::default(),
        }),
        instance: 0,
        deletion: DeletionState::NotStarted,
        registry,
        intent_path: temp.path().join("no-intent"),
        teardown_locks: Vec::new(),
        hooks: Default::default(),
    };
    let error = controller
        .disconnect(Instant::now() + EXPECTED_TIMEOUT)
        .expect_err("a busy udev queue blocks the ordinary disconnect");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    controller
        .disconnect_after_udev_settle(Instant::now() + PROGRESS_CAP)
        .expect("the batch-settled path must not wait on the busy queue again");
}

#[test]
fn udev_settle_treats_absence_as_idle_and_honors_the_deadline() {
    let temp = tempdir::TempDir::new("udev-queue").unwrap();
    let queue = temp.path().join("queue");
    wait_for_udev_idle_at(&queue, Instant::now() + PROGRESS_CAP)
        .expect("a host without a udev queue is already idle");
    std::fs::write(&queue, b"").unwrap();
    let error = wait_for_udev_idle_at(&queue, Instant::now() + Duration::from_millis(20))
        .expect_err("a busy udev queue must reach its deadline");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "a busy queue reports the deadline, not success"
    );
}

#[test]
fn already_connected_outcome_retries_only_when_no_controller_remains() {
    let temp = tempdir::TempDir::new("adopt-ealready").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let deadline = Instant::now() + PROGRESS_CAP;
    // Nothing for this identity: a retry is safe.
    assert!(
        registry
            .already_connected_outcome(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
            .unwrap()
            .is_none()
    );
    // The bounded reconcile never runs past the caller's acquisition deadline.
    assert_eq!(
        registry
            .already_connected_outcome(&target, ADOPT_HOST, ADOPT_HOST_ID, Instant::now())
            .unwrap_err()
            .kind(),
        io::ErrorKind::TimedOut,
        "an expired caller deadline bounds the reconcile"
    );
    let live = fixture_controller(
        &root,
        1,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let error = registry
        .already_connected_outcome(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("an unowned live controller is a typed fail-stop");
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(
        error.to_string().contains("unowned NVMe controller"),
        "the fail-stop names the unowned identity: {error}"
    );
    // A controller the kernel is already deleting does not block a retry.
    std::fs::write(live.join("state"), "deleting").unwrap();
    assert!(
        registry
            .already_connected_outcome(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
            .unwrap()
            .is_none()
    );
}

#[test]
fn connect_options_never_request_a_duplicate_controller() {
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let options = connect_options(&target, ADOPT_HOST, ADOPT_HOST_ID, KEEP_ALIVE_TMO_SECS);
    assert!(
        !options.contains("duplicate_connect"),
        "a second controller for one identity must be rejected by the kernel: {options}"
    );
    assert!(
        options.contains("ctrl_loss_tmo=0"),
        "reconnect policy stays ours: {options}"
    );
    assert!(
        already_connected(&io::Error::from_raw_os_error(libc::EALREADY)),
        "the kernel's -EALREADY is recognised as a tracked identity"
    );
    assert!(
        !already_connected(&io::Error::from_raw_os_error(libc::EIO)),
        "an unrelated I/O error is not retried as an identity conflict"
    );
}

/// Fails the real `write_all` call with one OS errno, so the test exercises the
/// production error mapping rather than a hand-built `io::Error`.
struct ErrnoWriter(i32);

impl Write for ErrnoWriter {
    fn write(&mut self, _buffer: &[u8]) -> io::Result<usize> {
        Err(io::Error::from_raw_os_error(self.0))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn fabrics_connect_write_preserves_ealready_through_the_context_wrap() {
    let error = write_connect_options(&mut ErrnoWriter(libc::EALREADY), "nqn=test")
        .expect_err("the failing writer must fail the connect write");
    assert!(
        already_connected(&error),
        "the real write_all path must preserve -EALREADY for the bounded retry: {error}"
    );
    let error = write_connect_options(&mut ErrnoWriter(libc::EIO), "nqn=test")
        .expect_err("a non-EALREADY write failure must fail the connect");
    assert_eq!(
        error.raw_os_error(),
        None,
        "other write failures keep the control-device context: {error}"
    );
    assert!(
        error.to_string().contains("connect fabrics control"),
        "other write failures name the operation: {error}"
    );
}

/// A forked child shares the registry lock's open file description until it
/// execs, so closing the registry alone would leave the `flock` held. Dropping
/// the registry must release the lock on the shared description.
#[test]
fn a_dropped_registry_releases_its_lock_despite_an_inherited_description() {
    let root = tempdir::TempDir::new("registry-inherit-lock").unwrap();
    let directory = root.path().join("connections");
    let udev = root.path().join("udev");
    let registry =
        LiveConnectionRegistry::open_at(&directory, root.path(), &udev, RegistryMode::Adopt, 1)
            .unwrap();
    // Stands in for the descriptor a concurrently forked child inherits: it
    // is the same open file description, not a second open.
    let inherited = registry.lock_handle_for_test().unwrap();
    drop(registry);
    let reopened =
        LiveConnectionRegistry::open_at(&directory, root.path(), &udev, RegistryMode::Adopt, 1)
            .expect("the dropped registry released the lock on the shared description");
    drop(reopened);
    drop(inherited);
}
