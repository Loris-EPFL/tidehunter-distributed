use super::*;

#[test]
fn resolver_waits_for_a_late_namespace_event_past_the_old_window() {
    let temp = tempdir::TempDir::new("namespace-late-event").unwrap();
    let (resolver, controllers, block_root) = namespace_resolver_fixture(&temp, "nvme7", None);
    let events = TestNamespaceEvents::new();
    let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
    let mut watch = TestNamespaceWatch {
        events: events.clone(),
        waiting: Some(waiting_tx),
    };
    let helper = std::thread::spawn(move || {
        waiting_rx
            .recv()
            .expect("resolver waits on the uevent watch");
        // Stimulus: reproduce the kernel rescan/disk-add latency observed in
        // W2, beyond the removed fixed 2 s appear window.
        std::thread::sleep(Duration::from_millis(2_100));
        let disk = block_root.join("nvme7n1");
        std::fs::create_dir_all(&disk).unwrap();
        std::os::unix::fs::symlink(controllers.join("nvme7"), disk.join("device")).unwrap();
        let uuid = "01010101-0101-0101-0101-010101010101";
        for (attribute, value) in [
            ("hidden", "0\n".to_owned()),
            ("nsid", "1\n".to_owned()),
            ("uuid", format!("{uuid}\n")),
            ("wwid", format!("uuid.{uuid}\n")),
            ("dev", "259:7\n".to_owned()),
        ] {
            std::fs::write(disk.join(attribute), value).unwrap();
        }
        events.signal();
    });
    let deadline = Instant::now() + PROGRESS_CAP;
    let watch_ref: &mut dyn NamespaceWatch = &mut watch;
    let (path, dev) = resolver
        .wait_for_namespace_disk(1, [1; 16], deadline, Some(watch_ref))
        .expect("a late namespace event resolves within the operation deadline");
    helper.join().unwrap();
    assert_eq!(path, PathBuf::from("/dev/nvme7n1"));
    assert_eq!(dev, "259:7");
}

/// Put the disk of the fixture namespace of `controllers/nvme7` under
/// `block_root` in one step, as `device_add_disk` shows it.
fn publish_fixture_disk(temp: &tempdir::TempDir, controllers: &Path, block_root: &Path) {
    let staged = temp.path().join("staged-disk");
    std::fs::create_dir_all(&staged).unwrap();
    std::os::unix::fs::symlink(controllers.join("nvme7"), staged.join("device")).unwrap();
    let uuid = "01010101-0101-0101-0101-010101010101";
    for (attribute, value) in [
        ("hidden", "0\n".to_owned()),
        ("nsid", "1\n".to_owned()),
        ("uuid", format!("{uuid}\n")),
        ("wwid", format!("uuid.{uuid}\n")),
        ("dev", "259:7\n".to_owned()),
    ] {
        std::fs::write(staged.join(attribute), value).unwrap();
    }
    std::fs::rename(staged, block_root.join("nvme7n1")).unwrap();
}

#[test]
fn a_lost_namespace_notice_is_healed_by_asking_the_controller_to_scan_again() {
    let temp = tempdir::TempDir::new("namespace-lost-notice").unwrap();
    let (resolver, controllers, block_root) = namespace_resolver_fixture(&temp, "nvme7", None);
    let attribute = controllers.join("nvme7").join("rescan_controller");
    std::fs::write(&attribute, "").unwrap();
    let events = TestNamespaceEvents::new();
    let mut watch = TestNamespaceWatch {
        events: events.clone(),
        waiting: None,
    };
    let before = namespace_rescan_requests_total();
    // The kernel: the notice of the new namespace is spent and no disk came.
    // The third scan it is asked for lists the namespace.
    let kernel = std::thread::spawn(move || {
        let mut asked = 0;
        let give_up = Instant::now() + PROGRESS_CAP;
        while asked < 3 {
            assert!(Instant::now() < give_up, "asked to scan {asked} times");
            if std::fs::read(&attribute).unwrap() == b"1" {
                asked += 1;
                std::fs::write(&attribute, "").unwrap();
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        publish_fixture_disk(&temp, &controllers, &block_root);
        events.signal();
        temp
    });
    let watch_ref: &mut dyn NamespaceWatch = &mut watch;
    let found = resolver.wait_for_namespace_disk(
        1,
        [1; 16],
        Instant::now() + PROGRESS_CAP,
        Some(watch_ref),
    );
    let _temp = kernel.join().unwrap();
    let (path, _) = found.expect("asking again brings the disk");
    assert_eq!(path, PathBuf::from("/dev/nvme7n1"));
    let requests = namespace_rescan_requests_total() - before;
    assert!(requests >= 3, "counted {requests} rescan requests");
}

#[test]
fn a_refused_rescan_request_leaves_the_wait_and_names_the_cause() {
    let temp = tempdir::TempDir::new("namespace-rescan-refused").unwrap();
    let (resolver, controllers, _block_root) = namespace_resolver_fixture(&temp, "nvme7", None);
    // A directory cannot be opened for writing, whoever runs the test.
    std::fs::create_dir(controllers.join("nvme7").join("rescan_controller")).unwrap();
    let mut watch = TestNamespaceWatch {
        events: TestNamespaceEvents::new(),
        waiting: None,
    };
    let deadline = Instant::now() + Duration::from_millis(400);
    let watch_ref: &mut dyn NamespaceWatch = &mut watch;
    let error = resolver
        .wait_for_namespace_disk(1, [1; 16], deadline, Some(watch_ref))
        .expect_err("no disk and no way to ask for one");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert!(Instant::now() >= deadline, "gave up early: {error}");
    let message = error.to_string();
    assert!(
        message.contains("asking the controller to scan again failed")
            && message.contains(&io::Error::from_raw_os_error(libc::EISDIR).to_string()),
        "{message}"
    );
}

#[test]
fn resolver_falls_back_to_rescan_when_watch_open_fails_and_namespace_is_visible() {
    let temp = tempdir::TempDir::new("namespace-watch-open-fails").unwrap();
    let factory: NamespaceWatchFactory = Arc::new(|| -> io::Result<Box<dyn NamespaceWatch>> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "kernel uevent socket is unavailable",
        ))
    });
    let (mut resolver, controllers, block_root) =
        namespace_resolver_fixture(&temp, "nvme7", Some(factory));
    let disk = block_root.join("nvme7n1");
    std::fs::create_dir_all(&disk).unwrap();
    std::os::unix::fs::symlink(controllers.join("nvme7"), disk.join("device")).unwrap();
    let uuid = "01010101-0101-0101-0101-010101010101";
    for (attribute, value) in [
        ("hidden", "0\n".to_owned()),
        ("nsid", "1\n".to_owned()),
        ("uuid", format!("{uuid}\n")),
        ("wwid", format!("uuid.{uuid}\n")),
        ("dev", "259:7\n".to_owned()),
    ] {
        std::fs::write(disk.join(attribute), value).unwrap();
    }
    let test_binding = temp.path().join("resolved-binding");
    resolver.hooks.binding_file = Some(test_binding.clone());
    let before = namespace_watch_degraded_total();
    let deadline = Instant::now() + PROGRESS_CAP;
    let binding = resolver
        .resolve_namespace(1, [1; 16], LiveNamespaceAccess::ReadOnly, deadline)
        .expect("a visible namespace resolves even when the uevent watch cannot open");
    assert_eq!(
        binding.namespace_path, test_binding,
        "the resolver still waited for and returned the visible namespace"
    );
    assert!(
        namespace_watch_degraded_total() > before,
        "the fallback resolution increments the degraded watch metric"
    );
}

#[test]
fn resolver_degrades_when_watch_open_fails_and_absent_namespace_times_out() {
    let temp = tempdir::TempDir::new("namespace-degraded-timeout").unwrap();
    let factory: NamespaceWatchFactory = Arc::new(|| -> io::Result<Box<dyn NamespaceWatch>> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "kernel uevent socket is unavailable",
        ))
    });
    let (resolver, _controllers, _block_root) =
        namespace_resolver_fixture(&temp, "nvme7", Some(factory));
    let before = namespace_watch_degraded_total();
    let deadline = Instant::now() + Duration::from_millis(100);
    let error = resolver
        .resolve_namespace(1, [1; 16], LiveNamespaceAccess::ReadOnly, deadline)
        .expect_err("an absent namespace times out in degraded rescan mode");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "the degraded rescan loop stays bounded by the operation deadline: {error}"
    );
    assert!(
        !crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a degraded-watch timeout must not evict a live controller: {error}"
    );
    assert!(
        namespace_watch_degraded_total() > before,
        "the degraded resolution increments the watch metric"
    );
}

#[test]
fn resolver_fails_fast_when_controller_vanishes_during_namespace_wait() {
    let temp = tempdir::TempDir::new("namespace-vanish-wait").unwrap();
    let events = TestNamespaceEvents::new();
    let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
    let events_for_factory = events.clone();
    let waiting_for_factory = waiting_tx.clone();
    let factory: super::watch::NamespaceWatchFactory = Arc::new(move || {
        Ok(Box::new(TestNamespaceWatch {
            events: events_for_factory.clone(),
            waiting: Some(waiting_for_factory.clone()),
        }) as Box<dyn super::watch::NamespaceWatch>)
    });
    let (resolver, controllers, _block_root) =
        namespace_resolver_fixture(&temp, "nvme7", Some(factory));
    let helper = std::thread::spawn(move || {
        waiting_rx
            .recv()
            .expect("resolver waits on the uevent watch");
        std::fs::remove_dir_all(controllers.join("nvme7")).unwrap();
        events.signal();
    });
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = resolver
        .resolve_namespace(1, [1; 16], LiveNamespaceAccess::ReadOnly, deadline)
        .expect_err("a vanished controller must fail the namespace wait");
    helper.join().unwrap();
    assert_eq!(
        error.kind(),
        io::ErrorKind::ConnectionAborted,
        "a vanished controller is the typed lost cause, not a timeout: {error}"
    );
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "the vanished controller keeps its retryable lost cause: {error}"
    );
}

#[test]
fn wait_live_treats_terminal_controller_states_as_lost() {
    for state in ["deleting", "deleting (no IO)", "dead"] {
        let temp = tempdir::TempDir::new("resolver-terminal-state").unwrap();
        let (resolver, controllers, _block_root) = namespace_resolver_fixture(&temp, "nvme7", None);
        std::fs::write(controllers.join("nvme7/state"), format!("{state}\n")).unwrap();
        let error = resolver
            .wait_live(Instant::now() + PROGRESS_CAP)
            .expect_err("a terminal controller state is the lost cause");
        assert_eq!(
            error.kind(),
            io::ErrorKind::ConnectionAborted,
            "state {state:?} must end the wait as the vanished controller: {error}"
        );
        assert!(
            crate::distributed::nvmeof::live_namespace::controller_lost(&error),
            "state {state:?} keeps the retryable lost cause: {error}"
        );
    }
}

#[test]
fn wait_live_keeps_waiting_while_controller_is_resetting() {
    let temp = tempdir::TempDir::new("resolver-resetting-wait").unwrap();
    let (resolver, controllers, _block_root) = namespace_resolver_fixture(&temp, "nvme7", None);
    std::fs::write(controllers.join("nvme7/state"), "resetting\n").unwrap();
    let error = resolver
        .wait_live(Instant::now() + EXPECTED_TIMEOUT)
        .expect_err("a resetting controller stays in the bounded wait");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "reset in progress is transient, not controller loss: {error}"
    );
    assert!(
        !crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a resetting controller must not be evicted: {error}"
    );
}

#[test]
fn resolver_fails_fast_when_controller_becomes_deleting_during_watch_wait() {
    let temp = tempdir::TempDir::new("namespace-deleting-watch").unwrap();
    let events = TestNamespaceEvents::new();
    let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
    let events_for_factory = events.clone();
    let waiting_for_factory = waiting_tx.clone();
    let factory: super::watch::NamespaceWatchFactory = Arc::new(move || {
        Ok(Box::new(TestNamespaceWatch {
            events: events_for_factory.clone(),
            waiting: Some(waiting_for_factory.clone()),
        }) as Box<dyn super::watch::NamespaceWatch>)
    });
    let (resolver, controllers, _block_root) =
        namespace_resolver_fixture(&temp, "nvme7", Some(factory));
    let state = controllers.join("nvme7/state");
    let helper = std::thread::spawn(move || {
        waiting_rx
            .recv()
            .expect("resolver waits on the uevent watch");
        std::fs::write(&state, "deleting\n").unwrap();
        events.signal();
    });
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = resolver
        .resolve_namespace(1, [1; 16], LiveNamespaceAccess::ReadOnly, deadline)
        .expect_err("a deleting controller must fail the namespace wait");
    helper.join().unwrap();
    assert_eq!(
        error.kind(),
        io::ErrorKind::ConnectionAborted,
        "a deleting controller is the vanished-controller cause, not a timeout: {error}"
    );
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a deleting controller keeps the retryable lost cause: {error}"
    );
}

#[test]
fn resolver_fails_fast_when_controller_becomes_deleting_during_degraded_rescan() {
    let temp = tempdir::TempDir::new("namespace-deleting-degraded").unwrap();
    let factory: super::watch::NamespaceWatchFactory =
        Arc::new(|| -> io::Result<Box<dyn super::watch::NamespaceWatch>> {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "kernel uevent socket is unavailable",
            ))
        });
    let (resolver, controllers, _block_root) =
        namespace_resolver_fixture(&temp, "nvme7", Some(factory));
    let state = controllers.join("nvme7/state");
    // Start transient so the resolver enters its bounded degraded wait, then
    // transition the controller to a terminal state while it polls.
    std::fs::write(&state, "resetting\n").unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let deadline = Instant::now() + PROGRESS_CAP;
    let wait = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        resolver.resolve_namespace(1, [1; 16], LiveNamespaceAccess::ReadOnly, deadline)
    });
    started_rx
        .recv()
        .expect("the degraded resolver thread started");
    std::fs::write(&state, "deleting\n").unwrap();
    let error = wait
        .join()
        .unwrap()
        .expect_err("a deleting controller must fail the degraded namespace wait");
    assert_eq!(
        error.kind(),
        io::ErrorKind::ConnectionAborted,
        "degraded rescans must classify a deleting controller as lost, not timed out: {error}"
    );
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a deleting controller keeps the retryable lost cause in degraded mode: {error}"
    );
}

#[test]
fn uevent_filter_wakes_on_namespace_and_controller_events() {
    let namespace_add = b"add@/devices/virtual/nvme-fabrics/ctl/nvme7/nvme7n1\0ACTION=add\0SUBSYSTEM=block\0DEVNAME=nvme7n1\0";
    assert!(super::watch::uevent_relevant(namespace_add, "nvme7"));
    let controller_remove = b"remove@/devices/virtual/nvme-fabrics/ctl/nvme7\0ACTION=remove\0SUBSYSTEM=nvme\0DEVNAME=nvme7\0";
    assert!(super::watch::uevent_relevant(controller_remove, "nvme7"));
    let controller_state_change =
        b"change@/devices/virtual/nvme-fabrics/ctl/nvme7\0ACTION=change\0SUBSYSTEM=nvme\0DEVNAME=nvme7\0";
    assert!(super::watch::uevent_relevant(
        controller_state_change,
        "nvme7"
    ));
    let unrelated =
        b"change@/devices/virtual/block/loop0\0ACTION=change\0SUBSYSTEM=block\0DEVNAME=loop0\0";
    assert!(
        super::watch::uevent_relevant(unrelated, "nvme7"),
        "a block change wakes and re-verifies/rescans the controller"
    );
    let headroom = b"change@/devices/virtual/misc/headroom\0ACTION=change\0SUBSYSTEM=misc\0";
    assert!(!super::watch::uevent_relevant(headroom, "nvme7"));
}

#[test]
fn live_controller_without_expected_namespace_times_out_before_connect_deadline() {
    let temp = tempdir::TempDir::new("namespace-absent-live").unwrap();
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
    for (name, value) in [
        ("subsysnqn", "nqn.2026-01.test:sub\n"),
        ("transport", "tcp\n"),
        ("hostnqn", "nqn.2026-01.test:host\n"),
        ("hostid", "02020202-0202-0202-0202-020202020202\n"),
        ("address", "traddr=127.0.0.1,trsvcid=4420\n"),
        ("state", "live\n"),
    ] {
        std::fs::write(controller.join(name), value).unwrap();
    }
    let directory = File::open(&controller).unwrap();
    let metadata = directory.metadata().unwrap();
    let resolver = LiveNamespaceResolver {
        target,
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        name: "nvme7".into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root: controllers,
        block_root,
        udev_queue: temp.path().join("no-udev-queue"),
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
        disks: Mutex::default(),
        inline: Default::default(),
        hooks: Default::default(),
    };
    let deadline = Instant::now() + EXPECTED_TIMEOUT;
    let error = resolver
        .resolve_namespace(1, [1; 16], LiveNamespaceAccess::ReadOnly, deadline)
        .unwrap_err();
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "a live controller whose expected namespace stays absent is a timeout, not controller loss: {error}"
    );
    assert!(
        !crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "the absent namespace timeout must not evict a live controller: {error}"
    );
}

#[test]
fn live_controller_without_expected_namespace_short_deadline_stays_timeout() {
    let temp = tempdir::TempDir::new("namespace-absent-short-deadline").unwrap();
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
    let host_nqn = "nqn.2026-01.test:host";
    let host_id = [2; 16];
    for (name, value) in [
        ("subsysnqn", "nqn.2026-01.test:sub\n"),
        ("transport", "tcp\n"),
        ("hostnqn", "nqn.2026-01.test:host\n"),
        ("hostid", "02020202-0202-0202-0202-020202020202\n"),
        ("address", "traddr=127.0.0.1,trsvcid=4420\n"),
        ("state", "live\n"),
    ] {
        std::fs::write(controller.join(name), value).unwrap();
    }
    let directory = File::open(&controller).unwrap();
    let metadata = directory.metadata().unwrap();
    let resolver = LiveNamespaceResolver {
        target,
        host_nqn: host_nqn.into(),
        host_id,
        name: "nvme7".into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root: controllers,
        block_root,
        udev_queue: temp.path().join("no-udev-queue"),
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
        disks: Mutex::default(),
        inline: Default::default(),
        hooks: Default::default(),
    };
    let deadline = Instant::now() + Duration::from_millis(100);
    let error = resolver
        .resolve_namespace(1, [1; 16], LiveNamespaceAccess::ReadOnly, deadline)
        .unwrap_err();
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "a short outer deadline must preserve timeout instead of lost: {error}"
    );
    assert!(
        !crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a plain deadline expiry must not be retryable as controller loss: {error}"
    );
}
