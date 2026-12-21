use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;

/// Deadline of a call that must end by timing out. It is the stimulus, not a
/// measurement: the call polls until the deadline and the outcome does not depend on
/// its value. The only way to fail such a test is a stall of the test thread longer
/// than this before the first pass of the call, so the value is large against a
/// scheduling stall and small against the run time. `PROGRESS_CAP` stays the only
/// hang guard.
const EXPECTED_TIMEOUT: Duration = Duration::from_millis(250);

#[test]
fn cpu_lists_parse_single_ranges_and_mixed_sets() {
    assert_eq!(parse_cpu_list("7\n").unwrap(), vec![7]);
    assert_eq!(parse_cpu_list("0-3").unwrap(), vec![0, 1, 2, 3]);
    assert_eq!(
        parse_cpu_list("0-3,8,10-11\n").unwrap(),
        vec![0, 1, 2, 3, 8, 10, 11]
    );
    for invalid in ["", "\n", "3-1", "a", "0,", "1-2-3"] {
        assert!(parse_cpu_list(invalid).is_err(), "{invalid:?}");
    }
    assert!(parse_cpu_list(&format!("0-{}", usize::MAX)).is_err());
    assert!(parse_cpu_list(&sys::affinity_cpu_limit().to_string()).is_err());
}

#[test]
fn queue_cpus_reads_sysfs_in_numeric_queue_order_and_names_errors() {
    let temp = tempdir::TempDir::new("queue-cpus").unwrap();
    let root = temp.path();
    let mq = root.join("nvme0n1/mq");
    for (queue, cpus) in [("10", "8"), ("2", "0-3,8"), ("0", "4-5")] {
        let path = mq.join(queue);
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("cpu_list"), cpus).unwrap();
    }
    assert_eq!(
        queue_cpus_at(root, Path::new("/dev/nvme0n1")).unwrap(),
        vec![vec![4, 5], vec![0, 1, 2, 3, 8], vec![8]]
    );
    let path = mq.join("2/cpu_list");
    std::fs::write(&path, "").unwrap();
    let error = queue_cpus_at(root, Path::new("/dev/nvme0n1")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains(path.to_str().unwrap()));
    std::fs::remove_file(&path).unwrap();
    let error = queue_cpus_at(root, Path::new("/dev/nvme0n1")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(error.to_string().contains(path.to_str().unwrap()));
}

#[test]
fn queue_cpus_follows_native_multipath_head_in_sorted_path_order() {
    let temp = tempdir::TempDir::new("queue-cpus-multipath").unwrap();
    let root = temp.path();
    let paths = root.join("nvme0n1/multipath");
    std::fs::create_dir_all(&paths).unwrap();
    for (name, cpus) in [("nvme0c2n1", "8-9"), ("nvme0c1n1", "2-3")] {
        let disk = root.join(name);
        std::fs::create_dir_all(disk.join("mq/0")).unwrap();
        std::fs::write(disk.join("mq/0/cpu_list"), cpus).unwrap();
        std::os::unix::fs::symlink(&disk, paths.join(name)).unwrap();
    }
    assert_eq!(
        queue_cpus_at(root, Path::new("/dev/nvme0n1")).unwrap(),
        vec![vec![2, 3]]
    );
}

#[test]
fn live_queue_geometry_defaults_to_four_128_entry_queues() {
    assert_eq!(
        LiveQueueGeometry::default(),
        LiveQueueGeometry {
            io_queues: 4,
            queue_size: 128,
            poll_queues: 0
        }
    );
}

#[test]
fn live_queue_geometry_validates_all_bounds() {
    assert!(LiveQueueGeometry::default().validate().is_ok());
    for io_queues in [1, 16] {
        for queue_size in [2, 128] {
            for poll_queues in [0, 4] {
                assert!(
                    LiveQueueGeometry {
                        io_queues,
                        queue_size,
                        poll_queues
                    }
                    .validate()
                    .is_ok()
                );
            }
        }
    }
    for geometry in [
        LiveQueueGeometry {
            io_queues: 0,
            ..Default::default()
        },
        LiveQueueGeometry {
            io_queues: 17,
            ..Default::default()
        },
        LiveQueueGeometry {
            queue_size: 1,
            ..Default::default()
        },
        LiveQueueGeometry {
            queue_size: 129,
            ..Default::default()
        },
        LiveQueueGeometry {
            poll_queues: 5,
            ..Default::default()
        },
    ] {
        assert!(geometry.validate().is_err());
    }
    assert!(
        serde_json::from_value::<LiveQueueGeometry>(serde_json::json!({
            "io_queues": 1, "queue_size": 32, "poll_queues": 0, "unknown": 0
        }))
        .is_err()
    );
}

#[test]
fn old_connect_target_defaults_geometry_and_pins_connect_options() {
    let mut target: LiveConnectTarget = serde_json::from_value(serde_json::json!({
        "nqn": "nqn.2026-01.test:wal", "uuid": vec![1; 16], "nsid": 1,
        "bytes": 4096, "block_size": 4096, "address": "127.0.0.1",
        "service": 4420, "transport": "tcp"
    }))
    .unwrap();
    assert_eq!(target.geometry, LiveQueueGeometry::default());
    let expected = "nqn=nqn.2026-01.test:wal,transport=tcp,traddr=127.0.0.1,trsvcid=4420,hostnqn=nqn.2026-01.test:host,hostid=02020202-0202-0202-0202-020202020202,ctrl_loss_tmo=0,keep_alive_tmo=5,nr_io_queues=4,queue_size=128";
    assert_eq!(
        connect_options(
            &target,
            "nqn.2026-01.test:host",
            [2; 16],
            KEEP_ALIVE_TMO_SECS
        ),
        expected
    );
    target.geometry = LiveQueueGeometry {
        io_queues: 1,
        queue_size: 32,
        poll_queues: 1,
    };
    assert_eq!(
        connect_options(
            &target,
            "nqn.2026-01.test:host",
            [2; 16],
            KEEP_ALIVE_TMO_SECS
        ),
        expected.replace(
            "nr_io_queues=4,queue_size=128",
            "nr_io_queues=1,queue_size=32,nr_poll_queues=1"
        )
    );
    let other = connect_options(
        &target,
        "nqn.2026-01.test:other-owner",
        [3; 16],
        KEEP_ALIVE_TMO_SECS,
    );
    assert!(other.contains(
        "hostnqn=nqn.2026-01.test:other-owner,hostid=03030303-0303-0303-0303-030303030303"
    ));
    assert!(!other.contains("hostnqn=nqn.2026-01.test:host,"));
}

#[test]
fn vanished_accepts_only_missing_or_torn_down_devices() {
    assert!(vanished(&io::Error::from(io::ErrorKind::NotFound)));
    assert!(vanished(&io::Error::from_raw_os_error(libc::ENOENT)));
    assert!(vanished(&io::Error::from_raw_os_error(libc::ENODEV)));
    assert!(!vanished(&io::Error::from(io::ErrorKind::PermissionDenied)));
    assert!(!vanished(&io::Error::from_raw_os_error(libc::EIO)));
    assert!(!vanished(&io::Error::from_raw_os_error(libc::ENXIO)));
}

#[test]
fn namespace_attribute_disappearance_skips_but_other_errors_fail() {
    let temp = tempdir::TempDir::new("namespace-attribute").unwrap();
    let path = temp.path().join("nsid");
    assert_eq!(scan_attribute(&path).unwrap(), None);
    std::fs::write(&path, "1\n").unwrap();
    assert_eq!(scan_attribute(&path).unwrap().as_deref(), Some("1"));
    assert!(scan_attribute(temp.path()).is_err());
}

#[test]
fn queue_geometry_admission_requires_exact_readable_kernel_attributes() {
    let temp = tempdir::TempDir::new("controller-queues").unwrap();
    let path = temp.path();
    std::fs::write(path.join("queue_count"), "5\n").unwrap();
    std::fs::write(path.join("sqsize"), "127\n").unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default()).unwrap(),
        (5, 127)
    );
    for (geometry, count, size) in [
        (
            LiveQueueGeometry {
                io_queues: 1,
                queue_size: 32,
                poll_queues: 0,
            },
            "2",
            "31",
        ),
        (
            LiveQueueGeometry {
                poll_queues: 1,
                ..Default::default()
            },
            "6",
            "127",
        ),
    ] {
        std::fs::write(path.join("queue_count"), count).unwrap();
        std::fs::write(path.join("sqsize"), size).unwrap();
        verify_queue_geometry(path, geometry).unwrap();
    }

    std::fs::write(path.join("queue_count"), "17\n").unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    std::fs::write(path.join("queue_count"), "5\n").unwrap();
    std::fs::write(path.join("sqsize"), "31\n").unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    std::fs::write(path.join("sqsize"), "not-a-number\n").unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    std::fs::remove_file(path.join("sqsize")).unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound
    );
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
            path: 0,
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
        path: 0,
    };
    std::fs::write(path.join("interrupted.tmp"), b"{\"target\":").unwrap();
    assert!(
        !registry
            .has_intent(&intent.target.nqn, &intent.host_nqn, intent.target.path)
            .unwrap()
    );
    let journal = registry.reserve(&intent).unwrap();
    assert!(
        registry
            .has_intent(&intent.target.nqn, &intent.host_nqn, intent.target.path)
            .unwrap()
    );
    assert!(registry.reserve(&intent).is_err());
    let restored: Intent = serde_json::from_slice(&std::fs::read(&journal).unwrap()).unwrap();
    assert_eq!(restored.host_nqn, intent.host_nqn);
    assert_eq!(restored.target.uuid, intent.target.uuid);
    registry.remove_intent(&journal).unwrap();
    assert!(
        !registry
            .has_intent(&intent.target.nqn, &intent.host_nqn, intent.target.path)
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
        !connect_worker_uncertain(&error),
        "an expired post-reserve connect is a deadline, not worker uncertainty: {error}"
    );
    assert!(
        !registry
            .has_intent(&target.nqn, ADOPT_HOST, target.path)
            .expect("read registry intents"),
        "the expired connect must roll back its durable intent"
    );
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
            namespace_watch: None,
            #[cfg(test)]
            test_binding_file: None,
            keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
        }),
        instance: 0,
        deletion: DeletionState::NotStarted,
        registry,
        intent_path: temp.path().join("no-intent"),
        teardown_locks: Vec::new(),
        #[cfg(test)]
        disconnect_hook: None,
        #[cfg(test)]
        keep_alive_hook: Some(Arc::new(|_, _| {})),
        #[cfg(test)]
        after_keep_alive_hook: None,
    };
    let error = controller
        .disconnect(Instant::now() + EXPECTED_TIMEOUT)
        .expect_err("a busy udev queue blocks the ordinary disconnect");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    controller
        .disconnect_after_udev_settle(Instant::now() + EXPECTED_TIMEOUT)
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
fn retirement_does_not_touch_missing_or_replaced_original() {
    let temp = tempdir::TempDir::new("controller-retire").unwrap();
    let path = temp.path().join("controller");
    let original = File::create(&path).unwrap();
    let metadata = original.metadata().unwrap();
    std::fs::remove_file(&path).unwrap();
    let mut state = DeletionState::NotStarted;
    retire_controller(
        &mut state,
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + PROGRESS_CAP,
        || panic!("removed controller must not be verified"),
        || panic!("removed controller must not be deleted"),
    )
    .unwrap();
    assert_eq!(state, DeletionState::Gone);
    let replacement = File::create(&path).unwrap();
    assert_ne!(replacement.metadata().unwrap().ino(), metadata.ino());
    state = DeletionState::NotStarted;
    retire_controller(
        &mut state,
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + PROGRESS_CAP,
        || panic!("replacement must not be verified"),
        || panic!("replacement must not be deleted"),
    )
    .unwrap();
    assert_eq!(state, DeletionState::Gone);
    assert!(path.exists());
}

#[test]
fn retirement_raises_keep_alive_before_delete_store() {
    let temp = tempdir::TempDir::new("controller-kato-order").unwrap();
    let path = temp.path().join("controller");
    let original = File::create(&path).unwrap();
    let metadata = original.metadata().unwrap();
    let mut state = DeletionState::NotStarted;
    let events = std::cell::RefCell::new(Vec::new());
    retire_controller_with_before_delete(
        &mut state,
        &path,
        PinnedIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        },
        Instant::now() + PROGRESS_CAP,
        || Ok(()),
        || {
            events.borrow_mut().push("kato");
            Ok(())
        },
        || {
            events.borrow_mut().push("delete");
            std::fs::remove_file(&path)
        },
    )
    .unwrap();
    assert_eq!(
        events.into_inner(),
        ["kato", "delete"],
        "Set Features KATO must run before the delete_controller store"
    );
    assert_eq!(state, DeletionState::Gone, "the controller must retire");
}

#[test]
fn retirement_deletes_when_keep_alive_raise_fails() {
    let temp = tempdir::TempDir::new("controller-kato-failed").unwrap();
    let path = temp.path().join("controller");
    let original = File::create(&path).unwrap();
    let metadata = original.metadata().unwrap();
    let mut state = DeletionState::NotStarted;
    let deleted = std::cell::Cell::new(false);
    retire_controller_with_before_delete(
        &mut state,
        &path,
        PinnedIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        },
        Instant::now() + PROGRESS_CAP,
        || Ok(()),
        || Err(io::Error::other("Set Features KATO unsupported")),
        || {
            deleted.set(true);
            std::fs::remove_file(&path)
        },
    )
    .unwrap();
    assert!(
        deleted.get(),
        "a failed Set Features KATO must not prevent the delete_controller store"
    );
    assert_eq!(state, DeletionState::Gone, "the controller must retire");
}

#[test]
fn retirement_missing_attribute_remains_uncertain_until_original_disappears() {
    for errno in [libc::ENOENT, libc::ENODEV] {
        let temp = tempdir::TempDir::new("controller-uncertain").unwrap();
        let path = temp.path().join("controller");
        let original = File::create(&path).unwrap();
        let metadata = original.metadata().unwrap();
        let mut state = DeletionState::NotStarted;
        let result = retire_controller(
            &mut state,
            &path,
            metadata.dev(),
            metadata.ino(),
            Instant::now() + EXPECTED_TIMEOUT,
            || Err(io::Error::from_raw_os_error(errno)),
            || panic!("missing verification attribute must not issue delete"),
        );
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(state, DeletionState::Uncertain);
        std::fs::remove_file(&path).unwrap();
        retire_controller(
            &mut state,
            &path,
            metadata.dev(),
            metadata.ino(),
            Instant::now() + PROGRESS_CAP,
            || panic!("uncertain retry must not verify again"),
            || panic!("uncertain retry must not issue delete"),
        )
        .unwrap();
        assert_eq!(state, DeletionState::Gone);
    }
}

#[test]
fn retirement_missing_delete_attribute_observes_without_reissue() {
    for errno in [libc::ENOENT, libc::ENODEV] {
        let temp = tempdir::TempDir::new("controller-delete-missing").unwrap();
        let path = temp.path().join("controller");
        let original = File::create(&path).unwrap();
        let metadata = original.metadata().unwrap();
        let mut state = DeletionState::NotStarted;
        let result = retire_controller(
            &mut state,
            &path,
            metadata.dev(),
            metadata.ino(),
            Instant::now() + EXPECTED_TIMEOUT,
            || Ok(()),
            || Err(io::Error::from_raw_os_error(errno)),
        );
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(state, DeletionState::Uncertain);
        std::fs::remove_file(&path).unwrap();
        retire_controller(
            &mut state,
            &path,
            metadata.dev(),
            metadata.ino(),
            Instant::now() + PROGRESS_CAP,
            || panic!("uncertain retry must not verify again"),
            || panic!("uncertain retry must not issue delete"),
        )
        .unwrap();
        assert_eq!(state, DeletionState::Gone);
    }
}

#[test]
fn retirement_store_io_error_retains_uncertainty_without_retry() {
    let temp = tempdir::TempDir::new("controller-store-error").unwrap();
    let path = temp.path().join("controller");
    let original = File::create(&path).unwrap();
    let metadata = original.metadata().unwrap();
    let mut state = DeletionState::NotStarted;
    let error = retire_controller(
        &mut state,
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + PROGRESS_CAP,
        || Ok(()),
        || Err(io::Error::from_raw_os_error(libc::EIO)),
    )
    .unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc::EIO));
    assert_eq!(state, DeletionState::Uncertain);
    let error = retire_controller(
        &mut state,
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + EXPECTED_TIMEOUT,
        || panic!("uncertain retry must not verify again"),
        || panic!("uncertain retry must not issue delete"),
    )
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(state, DeletionState::Uncertain);
}

#[test]
fn missing_device_retries_but_other_failures_do_not() {
    let temp = tempdir::TempDir::new("device-readiness").unwrap();
    let path = temp.path().join("device");
    let created_path = path.clone();
    // The creator makes the file appear only after the first open failed, so the retry
    // path is certain to run; the wait follows that progress.
    let (missing_tx, missing_rx) = std::sync::mpsc::channel();
    let creator = std::thread::spawn(move || {
        missing_rx.recv().unwrap();
        File::create(created_path).unwrap();
    });
    let file = wait_for_device(
        "open test device",
        &path,
        "nvme5",
        DeviceNode::Namespace,
        Instant::now() + PROGRESS_CAP,
        || Ok(()),
        || {
            let opened = File::open(&path);
            if opened.is_err() {
                // A send after the creator ended is not an error.
                missing_tx.send(()).ok();
            }
            opened
        },
    )
    .unwrap();
    drop(file);
    creator.join().unwrap();
    let mut calls = 0;
    wait_for_device(
        "open test device",
        &path,
        "nvme5",
        DeviceNode::Namespace,
        Instant::now() + PROGRESS_CAP,
        || Ok(()),
        || {
            calls += 1;
            if calls == 1 {
                Err(io::Error::from_raw_os_error(libc::ENODEV))
            } else {
                Ok(())
            }
        },
    )
    .unwrap();
    assert_eq!(calls, 2);
    let mut calls = 0;
    let error = wait_for_device::<()>(
        "open test device",
        &path,
        "nvme5",
        DeviceNode::Namespace,
        Instant::now() + PROGRESS_CAP,
        || Ok(()),
        || {
            calls += 1;
            Err(io::Error::from_raw_os_error(libc::EIO))
        },
    )
    .unwrap_err();
    assert_eq!(calls, 1);
    assert_eq!(error.kind(), io::Error::from_raw_os_error(libc::EIO).kind());
    assert!(error.to_string().contains("open test device"));
    assert!(error.to_string().contains(path.to_str().unwrap()));
}

#[test]
fn namespace_enxio_retries_reverify_the_controller_before_each_open() {
    let temp = tempdir::TempDir::new("namespace-enxio").unwrap();
    let path = temp.path().join("nvme5n1");
    File::create(&path).unwrap();
    let mut verifies = 0;
    let mut opens = 0;
    let file = wait_for_device(
        "open namespace device",
        &path,
        "nvme5",
        DeviceNode::Namespace,
        Instant::now() + PROGRESS_CAP,
        || {
            verifies += 1;
            Ok(())
        },
        || {
            opens += 1;
            if opens <= 2 {
                Err(io::Error::from_raw_os_error(libc::ENXIO))
            } else {
                File::open(&path)
            }
        },
    )
    .unwrap();
    assert_eq!(
        file.metadata().unwrap().ino(),
        path.metadata().unwrap().ino()
    );
    assert_eq!(opens, 3);
    assert_eq!(verifies, 3);
}

#[test]
fn namespace_enxio_deadline_names_the_device_and_owned_controller() {
    let start = Instant::now();
    let deadline = start + EXPECTED_TIMEOUT;
    let mut opens = 0;
    let mut verifies = 0;
    let error = wait_for_device::<()>(
        "open namespace device",
        Path::new("/dev/nvme5n1"),
        "nvme5",
        DeviceNode::Namespace,
        deadline,
        || {
            verifies += 1;
            Ok(())
        },
        || {
            opens += 1;
            Err(io::Error::from_raw_os_error(libc::ENXIO))
        },
    )
    .unwrap_err();
    assert!(Instant::now() >= deadline);
    assert!(start.elapsed() < PROGRESS_CAP);
    assert!(opens > 0);
    assert_eq!(verifies, opens);
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    let message = error.to_string();
    assert!(message.contains("/dev/nvme5n1"));
    assert!(message.contains("controller nvme5"));
    assert!(message.contains("ENXIO persisted"));
}

#[test]
fn namespace_retry_rejects_reused_controller_identity_before_foreign_open() {
    let temp = tempdir::TempDir::new("namespace-reused-controller").unwrap();
    let controller = temp.path().join("nvme5");
    std::fs::create_dir(&controller).unwrap();
    for (name, value) in [
        ("subsysnqn", "nqn.2026-01.test:owned"),
        ("hostnqn", "nqn.2026-01.test:host"),
        ("hostid", "02020202-0202-0202-0202-020202020202"),
    ] {
        std::fs::write(controller.join(name), value).unwrap();
    }
    let directory = File::open(&controller).unwrap();
    let original = directory.metadata().unwrap();
    let mut opens = 0;
    let mut verifies = 0;
    let error = wait_for_device::<()>(
        "open namespace device",
        Path::new("/dev/nvme5n1"),
        "nvme5",
        DeviceNode::Namespace,
        Instant::now() + PROGRESS_CAP,
        || {
            verifies += 1;
            let current = controller.metadata()?;
            if current.dev() != original.dev()
                || current.ino() != original.ino()
                || controller_attribute(&controller, &directory, "subsysnqn")?.as_deref()
                    != Some("nqn.2026-01.test:owned")
                || controller_attribute(&controller, &directory, "hostnqn")?.as_deref()
                    != Some("nqn.2026-01.test:host")
                || controller_attribute(&controller, &directory, "hostid")?.as_deref()
                    != Some("02020202-0202-0202-0202-020202020202")
            {
                return Err(invalid("controller identity changed"));
            }
            Ok(())
        },
        || {
            opens += 1;
            assert_eq!(opens, 1, "must never open a foreign controller's device");
            std::fs::rename(&controller, temp.path().join("old-controller"))?;
            std::fs::create_dir(&controller)?;
            Err(io::Error::from_raw_os_error(libc::ENXIO))
        },
    )
    .unwrap_err();
    assert_eq!(opens, 1);
    assert_eq!(verifies, 2);
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("controller identity changed"));
}

#[test]
fn namespace_open_io_and_permission_errors_and_admin_enxio_do_not_retry() {
    for (node, errno) in [
        (DeviceNode::Namespace, libc::EIO),
        (DeviceNode::Namespace, libc::EACCES),
        (DeviceNode::Controller, libc::ENXIO),
    ] {
        let mut opens = 0;
        let error = wait_for_device::<()>(
            "open test device",
            Path::new("/dev/nvme5n1"),
            "nvme5",
            node,
            Instant::now() + PROGRESS_CAP,
            || Ok(()),
            || {
                opens += 1;
                Err(io::Error::from_raw_os_error(errno))
            },
        )
        .unwrap_err();
        assert_eq!(opens, 1);
        assert_eq!(error.kind(), io::Error::from_raw_os_error(errno).kind());
    }
}

#[test]
fn namespace_identity_enxio_is_not_a_retryable_device_open_error() {
    let mut verifies = 0;
    let error = wait_for_device::<()>(
        "open namespace device",
        Path::new("/dev/nvme5n1"),
        "nvme5",
        DeviceNode::Namespace,
        Instant::now() + PROGRESS_CAP,
        || {
            verifies += 1;
            Err(io::Error::from_raw_os_error(libc::ENXIO))
        },
        || panic!("identity check failed: device must not open"),
    )
    .unwrap_err();
    assert_eq!(verifies, 1);
    assert_eq!(
        error.kind(),
        io::Error::from_raw_os_error(libc::ENXIO).kind()
    );
}

#[test]
fn failed_connect_cleanup_preserves_the_primary_readiness_diagnostic() {
    let primary = "open namespace device /dev/nvme5n1 (controller nvme5): ENXIO persisted";
    let error = connect_error_after_cleanup(
        io::Error::new(io::ErrorKind::TimedOut, primary),
        Err(io::Error::from_raw_os_error(libc::EACCES)),
    );
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    let message = error.to_string();
    assert!(message.starts_with(primary));
    assert!(message.contains("; controller cleanup failed: "));
    assert!(message.contains(&io::Error::from_raw_os_error(libc::EACCES).to_string()));
    // Successful cleanup preserves even the original OS error representation.
    let error = connect_error_after_cleanup(io::Error::from_raw_os_error(libc::EIO), Ok(()));
    assert_eq!(error.raw_os_error(), Some(libc::EIO));
}

#[test]
fn disappeared_controller_is_distinct_from_missing_live_attribute() {
    let temp = tempdir::TempDir::new("controller-attribute").unwrap();
    let path = temp.path().join("controller");
    std::fs::create_dir(&path).unwrap();
    let directory = File::open(&path).unwrap();
    assert!(controller_attribute(&path, &directory, "hostid").is_err());
    std::fs::remove_dir(&path).unwrap();
    assert!(
        controller_attribute(&path, &directory, "hostid")
            .unwrap()
            .is_none()
    );
}

#[test]
fn deletion_confirmation_waits_and_never_touches_replacement() {
    let temp = tempdir::TempDir::new("controller-confirmation").unwrap();
    let path = temp.path().join("controller");
    let original = File::create(&path).unwrap();
    let metadata = original.metadata().unwrap();
    assert!(!original_removed(&path, metadata.dev(), metadata.ino()).unwrap());
    let error = wait_for_original_removal(&path, metadata.dev(), metadata.ino(), Instant::now())
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    std::fs::remove_file(&path).unwrap();
    assert!(original_removed(&path, metadata.dev(), metadata.ino()).unwrap());
    let replacement = File::create(&path).unwrap();
    assert_ne!(replacement.metadata().unwrap().ino(), metadata.ino());
    assert!(original_removed(&path, metadata.dev(), metadata.ino()).unwrap());
    wait_for_original_removal(
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + PROGRESS_CAP,
    )
    .unwrap();
    assert!(path.exists());
}

#[test]
fn deletion_confirmation_ends_on_a_concurrent_removal() {
    let temp = tempdir::TempDir::new("controller-delayed").unwrap();
    let path = temp.path().join("controller");
    let original = File::create(&path).unwrap();
    let metadata = original.metadata().unwrap();
    let removed_path = path.clone();
    let remover = std::thread::spawn(move || {
        std::fs::remove_file(removed_path).unwrap();
    });
    // The remover runs on its own thread; the wait ends on its removal whether the first
    // poll sees the file or not. The deadline is a hang guard.
    wait_for_original_removal(
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + PROGRESS_CAP,
    )
    .unwrap();
    remover.join().unwrap();
}

#[test]
fn namespace_visibility_rejects_hidden_and_invalid_paths() {
    assert!(namespace_name("nvme3n1"));
    assert!(namespace_name("nvme3c2n1"));
    assert!(!namespace_name("nvme3n1p1"));
    assert!(!namespace_name("nvme3"));
    let temp = tempdir::TempDir::new("namespace-hidden").unwrap();
    let hidden = temp.path().join("hidden");
    std::fs::write(&hidden, "1\n").unwrap();
    assert!(!namespace_visible(temp.path()).unwrap());
    std::fs::write(&hidden, "0\n").unwrap();
    assert!(namespace_visible(temp.path()).unwrap());
    std::fs::write(&hidden, "unexpected\n").unwrap();
    assert!(namespace_visible(temp.path()).is_err());
}

#[test]
fn fabrics_options_reject_delimiters() {
    assert!(valid_nqn("nqn.2026-01.test:host"));
    assert!(!valid_nqn("nqn.2026-01.test:host,duplicate_connect"));
    assert!(!valid_nqn("nqn.2026-01.test:host=other"));
}

fn would_block(file: &File) -> bool {
    matches!(file.try_lock(), Err(std::fs::TryLockError::WouldBlock))
        && matches!(
            file.try_lock_shared(),
            Err(std::fs::TryLockError::WouldBlock)
        )
}

/// True when no open file description holds the disk lock. `WouldBlock` is the
/// only evidence of a holder: any other `flock` failure (a signal, or no lock
/// record under memory pressure) is not proof of one, so a caller that must not
/// read a single instant waits with [`wait_until`].
fn unlocked(path: &Path) -> bool {
    File::open(path).unwrap().try_lock().is_ok()
}

/// Waits for `condition`, which another thread reaches by releasing a lock it
/// took. The wait follows that release and is bounded by the shared hang guard.
fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + PROGRESS_CAP;
    while !condition() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::yield_now();
    }
}

#[test]
fn the_unlocked_probe_sees_a_disk_held_by_another_description() {
    let temp = tempdir::TempDir::new("unlocked-probe").expect("temp dir");
    let disk = temp.path().join("nvme9n1");
    File::create(&disk).expect("create the disk");
    let holder = File::open(&disk).expect("open the holder");
    holder.lock().expect("hold the disk lock");
    assert!(!unlocked(&disk), "a held disk reports as unlocked");
    holder.unlock().expect("release the disk lock");
    assert!(unlocked(&disk), "a released disk reports as locked");
}

/// Fake sysfs and /dev for controller `nvme9`: a plain disk `nvme9n1`, a
/// subsystem head `nvme9n2` linking to it, a hidden path disk, a disk of
/// `nvme8`, a native multipath head `nvme9n5` whose path is on `nvme9`, a
/// multipath head `nvme9n6` whose path is on `nvme8`, a two-path head
/// `nvme9n7`, a head `nvme9n8` whose multipath directory is still empty, a
/// node `nvme9n3` now naming another device, and a visible disk `nvme9n4`
/// whose device entry vanished. Returns `(block, dev, ctrl)`.
fn fake_controller_disks(root: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let (block, dev) = (root.join("block"), root.join("dev"));
    for dir in [
        "ctrl/nvme9",
        "ctrl/nvme8",
        "subsys",
        "subsys2",
        "subsys3",
        "subsys4",
        "subsys5",
        "block",
        "dev",
    ] {
        std::fs::create_dir_all(root.join(dir)).unwrap();
    }
    let ctrl = std::fs::canonicalize(root.join("ctrl/nvme9")).unwrap();
    std::os::unix::fs::symlink(&ctrl, root.join("subsys/nvme9")).unwrap();
    // The kernel links every controller of a subsystem into the subsystem
    // directory (core.c: sysfs_create_link(&subsys->dev.kobj, ...) for each
    // registered controller), so the link proves membership of the head's
    // subsystem, not a path of the head.
    for subsystem in ["subsys2", "subsys4", "subsys5"] {
        std::os::unix::fs::symlink(&ctrl, root.join(subsystem).join("nvme9")).unwrap();
    }
    for (name, parent, hidden, number, node) in [
        ("nvme9n1", "ctrl/nvme9", "0", "0:0", true),
        ("nvme9n2", "subsys", "0", "0:0", true),
        ("nvme9c9n1", "ctrl/nvme9", "1", "0:0", true),
        ("nvme8n1", "ctrl/nvme8", "0", "0:0", true),
        ("nvme9n3", "ctrl/nvme9", "0", "7:3", true),
        ("nvme9n4", "ctrl/nvme9", "0", "0:0", false),
        ("nvme9n5", "subsys2", "0", "0:0", true),
        ("nvme9n6", "subsys3", "0", "0:0", true),
        ("nvme9n7", "subsys4", "0", "0:0", true),
        ("nvme9n8", "subsys5", "0", "0:0", true),
    ] {
        let disk = block.join(name);
        std::fs::create_dir(&disk).unwrap();
        std::os::unix::fs::symlink(root.join(parent), disk.join("device")).unwrap();
        std::fs::write(disk.join("hidden"), hidden).unwrap();
        // Regular files stand in for nodes: their device number is 0:0.
        std::fs::write(disk.join("dev"), number).unwrap();
        std::fs::write(disk.join("inflight"), "       0        0\n").unwrap();
        std::fs::write(disk.join("partscan"), "1\n").unwrap();
        if node {
            File::create(dev.join(name)).unwrap();
        }
    }
    // A native head names the subsystem, not the controller; its path link is
    // the only evidence that this controller belongs to it.
    for (head, path_disks) in [
        ("nvme9n5", &["nvme9c9n1"][..]),
        ("nvme9n6", &["nvme8n1"][..]),
        ("nvme9n7", &["nvme9c9n1", "nvme8n1"][..]),
        // The kernel adds a head before it links its paths, so this head has
        // a multipath directory that is still empty.
        ("nvme9n8", &[] as &[&str]),
    ] {
        let paths = block.join(head).join("multipath");
        std::fs::create_dir(&paths).unwrap();
        for path_disk in path_disks {
            std::os::unix::fs::symlink(block.join(path_disk), paths.join(path_disk)).unwrap();
        }
    }
    // A disk whose device entry vanished cannot be locked by name; the
    // teardown skips it instead of waiting on a path that cannot appear.
    std::fs::remove_file(block.join("nvme9n4/dev")).unwrap();
    (block, dev, ctrl)
}

#[test]
fn reconcile_teardown_locks_every_visible_disk_without_resolve_history() {
    let temp = tempdir::TempDir::new("teardown-disks").unwrap();
    let (block, dev, ctrl) = fake_controller_disks(temp.path());
    let disks = owned_visible_disks(&block, &ctrl, "nvme9").unwrap();
    let mut names: Vec<String> = disks.iter().map(|disk| disk.name.clone()).collect();
    names.sort();
    assert_eq!(
        names,
        [
            "nvme9n1", "nvme9n2", "nvme9n3", "nvme9n4", "nvme9n5", "nvme9n7", "nvme9n8"
        ]
    );
    // A head names the subsystem, and that subsystem links this controller.
    // Only the head's multipath directory decides whether this controller
    // holds its only path: nvme9n5 is pathless, nvme9n7 keeps nvme8's path.
    // nvme9n2 has no multipath directory, so a pre-6.15 kernel exposes no
    // path information and the drain stays conservative.
    let disk = |name: &str| disks.iter().find(|disk| disk.name == name).unwrap();
    assert!(!disk("nvme9n1").head && disk("nvme9n1").pathless);
    assert!(disk("nvme9n2").head && disk("nvme9n2").pathless);
    assert!(disk("nvme9n5").head && disk("nvme9n5").pathless);
    assert!(disk("nvme9n7").head && !disk("nvme9n7").pathless);
    // An empty multipath directory is a head whose path links have not
    // appeared yet: still pathless, never skipped.
    assert!(disk("nvme9n8").head && disk("nvme9n8").pathless);
    // A head that keeps another path requeues its I/O, so its busy counter
    // must not hold the teardown.
    std::fs::write(block.join("nvme9n7/inflight"), "       1        0\n").unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    let locks = lock_controller_disks(&block, &dev, &ctrl, "nvme9", deadline).unwrap();
    assert_eq!(locks.len(), 5);
    // udevd's close-after-write reread takes LOCK_EX|LOCK_NB and its
    // workers LOCK_SH|LOCK_NB: both must skip the controller's disks.
    assert!(would_block(&File::open(dev.join("nvme9n1")).unwrap()));
    assert!(would_block(&File::open(dev.join("nvme9n2")).unwrap()));
    assert!(
        would_block(&File::open(dev.join("nvme9n5")).unwrap()),
        "the multipath head must be locked"
    );
    assert!(
        would_block(&File::open(dev.join("nvme9n7")).unwrap()),
        "a head with another path must still be locked"
    );
    assert!(
        would_block(&File::open(dev.join("nvme9n8")).unwrap()),
        "a head with an empty path directory must still be locked"
    );
    assert!(
        unlocked(&dev.join("nvme9n6")),
        "a head whose only path is on another controller must not be locked"
    );
    for other in ["nvme9c9n1", "nvme8n1", "nvme9n3"] {
        assert!(unlocked(&dev.join(other)), "{other} must not be locked");
    }
    drop(locks);
    assert!(unlocked(&dev.join("nvme9n1")));
}

#[test]
fn disk_lock_is_taken_only_at_teardown_and_released_after_deletion() {
    let temp = tempdir::TempDir::new("teardown-order").unwrap();
    let (block, dev, ctrl) = fake_controller_disks(temp.path());
    let disk = dev.join("nvme9n1");
    let deadline = Instant::now() + PROGRESS_CAP;
    // Normal use: namespace I/O opens and closes the disk read-write, and
    // udev may process it; nothing holds the lock.
    drop(
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&disk)
            .unwrap(),
    );
    let udev = File::open(&disk).unwrap();
    udev.try_lock().unwrap();
    udev.unlock().unwrap();
    let mut locks = Vec::new();
    let error = retire_locked(
        &mut locks,
        true,
        || lock_controller_disks(&block, &dev, &ctrl, "nvme9", deadline),
        || {
            assert!(would_block(&udev), "delete issued without the lock");
            Err(io::Error::other("deletion uncertain"))
        },
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "deletion uncertain");
    assert!(would_block(&udev), "unconfirmed deletion released the lock");
    // A later attempt after the store keeps the same locks until confirmation.
    retire_locked(
        &mut locks,
        false,
        || panic!("teardown relocked after the delete was issued"),
        || {
            assert!(would_block(&udev));
            Ok(())
        },
    )
    .unwrap();
    assert!(locks.is_empty());
    udev.try_lock().unwrap();
}

#[test]
fn teardown_waits_for_inflight_and_issues_no_delete() {
    let temp = tempdir::TempDir::new("teardown-inflight").unwrap();
    let (block, dev, ctrl) = fake_controller_disks(temp.path());
    std::fs::write(block.join("nvme9n1/inflight"), "       1        0\n").unwrap();
    let mut locks = Vec::new();
    let mut deleted = false;
    // The deadline is already expired: a busy disk fails the attempt at its
    // first deadline check, so the test never waits on a clock. The outcome
    // proves that in-flight readahead blocks the delete, not how long the
    // attempt waited.
    let deadline = Instant::now() - Duration::from_millis(1);
    let error = retire_locked(
        &mut locks,
        true,
        || lock_controller_disks(&block, &dev, &ctrl, "nvme9", deadline),
        || {
            deleted = true;
            Ok(())
        },
    )
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(!deleted, "delete issued with readahead still in flight");
    assert!(locks.is_empty());
    // The disk lock is released, so a later attempt can retry.
    assert!(unlocked(&dev.join("nvme9n1")));
}

#[test]
fn teardown_awaits_a_device_node_that_is_not_openable_yet() {
    let temp = tempdir::TempDir::new("teardown-node").unwrap();
    let (block, dev, ctrl) = fake_controller_disks(temp.path());
    std::fs::remove_file(dev.join("nvme9n1")).unwrap();
    let expired = Instant::now() - Duration::from_millis(1);
    let error = lock_controller_disks(&block, &dev, &ctrl, "nvme9", expired).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    // The node appears within the deadline: the teardown locks it then.
    File::create(dev.join("nvme9n1")).unwrap();
    let locks =
        lock_controller_disks(&block, &dev, &ctrl, "nvme9", Instant::now() + PROGRESS_CAP).unwrap();
    assert_eq!(locks.len(), 5);
    assert!(would_block(&File::open(dev.join("nvme9n1")).unwrap()));
}

#[test]
fn an_empty_multipath_head_is_locked_through_the_partscan_gate() {
    let temp = tempdir::TempDir::new("teardown-empty-head").unwrap();
    let (block, dev, ctrl) = fake_controller_disks(temp.path());
    // nvme9n8 is a head whose subsystem links this controller but whose
    // multipath directory has no path yet. An invalid partscan value proves
    // the teardown reads the gate for this head instead of skipping it.
    std::fs::write(block.join("nvme9n8/partscan"), "2\n").unwrap();
    let error = lock_controller_disks(&block, &dev, &ctrl, "nvme9", Instant::now() + PROGRESS_CAP)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    // With the kernel state readable the head is locked and drained like any
    // other pathless disk.
    std::fs::write(block.join("nvme9n8/partscan"), "1\n").unwrap();
    let locks =
        lock_controller_disks(&block, &dev, &ctrl, "nvme9", Instant::now() + PROGRESS_CAP).unwrap();
    assert_eq!(locks.len(), 5);
    assert!(would_block(&File::open(dev.join("nvme9n8")).unwrap()));
}

#[test]
fn partscan_wait_is_bounded_and_stops_when_the_scan_work_enters() {
    let temp = tempdir::TempDir::new("partscan-wait").unwrap();
    let disk = temp.path().join("nvme9n1");
    std::fs::create_dir(&disk).unwrap();
    // A kernel without the attribute, and a removed disk, are not teardown
    // errors.
    wait_for_partscan(&disk, Instant::now() + PROGRESS_CAP).unwrap();
    std::fs::write(disk.join("partscan"), "1\n").unwrap();
    wait_for_partscan(&disk, Instant::now() + PROGRESS_CAP).unwrap();
    // The scan work has not entered. The wait stops at the cap, so an
    // expired deadline returns instead of failing the teardown.
    std::fs::write(disk.join("partscan"), "0\n").unwrap();
    wait_for_partscan(&disk, Instant::now() - Duration::from_millis(1)).unwrap();
    // A worker that enters while the wait polls releases it. The wait polls
    // `partscan`, so the writer must swap a complete file in: a truncating
    // write leaves an empty value that the wait would reject as invalid.
    let path = disk.join("partscan");
    let replacement = disk.join("partscan.next");
    let writer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        std::fs::write(&replacement, "1\n").unwrap();
        std::fs::rename(&replacement, &path).unwrap();
    });
    wait_for_partscan(&disk, Instant::now() + PROGRESS_CAP).unwrap();
    writer.join().unwrap();
    // Anything but 0 and 1 is not a kernel state.
    std::fs::write(disk.join("partscan"), "2\n").unwrap();
    assert_eq!(
        wait_for_partscan(&disk, Instant::now() + PROGRESS_CAP)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn inflight_zero_is_idle_and_invalid_counters_are_refused() {
    let temp = tempdir::TempDir::new("inflight-idle").unwrap();
    let disk = temp.path().join("nvme9n1");
    std::fs::create_dir(&disk).unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    std::fs::write(disk.join("inflight"), "       0        0\n").unwrap();
    wait_for_inflight_idle(&disk, deadline).unwrap();
    for text in ["1 0\n", "0 1\n"] {
        std::fs::write(disk.join("inflight"), text).unwrap();
        assert_eq!(
            wait_for_inflight_idle(&disk, Instant::now() - Duration::from_millis(1))
                .unwrap_err()
                .kind(),
            io::ErrorKind::TimedOut
        );
    }
    for text in ["\n", "0\n", "0 0 0\n", "x 0\n", "0 x\n"] {
        std::fs::write(disk.join("inflight"), text).unwrap();
        assert_eq!(
            wait_for_inflight_idle(&disk, deadline).unwrap_err().kind(),
            io::ErrorKind::InvalidData,
            "{text:?}"
        );
    }
    // A vanished disk entry cannot carry a read; a missing attribute on a
    // present disk is not proof of idleness and keeps the bounded wait.
    std::fs::write(disk.join("inflight"), "0 0\n").unwrap();
    wait_for_inflight_idle(&disk, deadline).unwrap();
    std::fs::remove_dir_all(&disk).unwrap();
    wait_for_inflight_idle(&disk, deadline).unwrap();
}

/// A loopback nvmet export with one 128 MiB file namespace, owned by this
/// test. Global configfs and port 1001 are unique to one root test at a time;
/// the test refuses a host that already exports anything.
#[cfg(target_os = "linux")]
struct LoopbackTarget {
    configfs: PathBuf,
    subsystem: String,
    host_nqn: String,
    image: PathBuf,
    registry: PathBuf,
}

#[cfg(target_os = "linux")]
impl LoopbackTarget {
    fn create() -> Self {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};
        let configfs = PathBuf::from("/sys/kernel/config/nvmet");
        assert!(
            std::fs::metadata("/").unwrap().uid() == 0,
            "this proof test requires root"
        );
        for name in ["ports", "subsystems"] {
            assert!(
                std::fs::read_dir(configfs.join(name))
                    .unwrap()
                    .next()
                    .is_none(),
                "the nvmet {name} directory must be empty"
            );
        }
        let suffix = std::process::id();
        let subsystem = format!("nqn.2026-12.test:commission-race-{suffix}");
        let host_nqn = format!("nqn.2026-12.test:commission-race-{suffix}-host");
        let image = PathBuf::from(format!("/tmp/commission-race-{suffix}.img"));
        let registry = PathBuf::from(format!("/tmp/commission-race-registry-{suffix}"));
        let _ = std::fs::remove_dir_all(&registry);
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&registry)
            .unwrap();
        let file = File::create(&image).unwrap();
        file.set_len(128 << 20).unwrap();
        std::fs::create_dir_all(configfs.join("hosts").join(&host_nqn)).unwrap();
        std::fs::create_dir_all(configfs.join("ports/1001")).unwrap();
        let sub = configfs.join("subsystems").join(&subsystem);
        std::fs::create_dir_all(sub.join("namespaces/1")).unwrap();
        for (attribute, value) in [
            ("addr_trtype", "tcp"),
            ("addr_adrfam", "ipv4"),
            ("addr_traddr", "127.0.0.1"),
            ("addr_trsvcid", "4421"),
        ] {
            std::fs::write(configfs.join("ports/1001").join(attribute), value).unwrap();
        }
        std::fs::write(
            sub.join("namespaces/1/device_path"),
            image.to_str().unwrap(),
        )
        .unwrap();
        std::fs::write(
            sub.join("namespaces/1/device_uuid"),
            "11111111-1111-1111-1111-111111111111",
        )
        .unwrap();
        std::fs::write(sub.join("namespaces/1/enable"), "1").unwrap();
        std::os::unix::fs::symlink(
            &sub,
            configfs.join("ports/1001/subsystems").join(&subsystem),
        )
        .unwrap();
        std::os::unix::fs::symlink(
            configfs.join("hosts").join(&host_nqn),
            sub.join("allowed_hosts").join(&host_nqn),
        )
        .unwrap();
        Self {
            configfs,
            subsystem,
            host_nqn,
            image,
            registry,
        }
    }

    fn teardown(&self) {
        let sub = self.configfs.join("subsystems").join(&self.subsystem);
        let _ = std::fs::remove_file(
            self.configfs
                .join("ports/1001/subsystems")
                .join(&self.subsystem),
        );
        let _ = std::fs::remove_file(sub.join("allowed_hosts").join(&self.host_nqn));
        let _ = std::fs::write(sub.join("namespaces/1/enable"), "0");
        let _ = std::fs::remove_dir(sub.join("namespaces/1"));
        let _ = std::fs::remove_dir(sub.join("namespaces"));
        let _ = std::fs::remove_dir(&sub);
        let _ = std::fs::remove_dir(self.configfs.join("ports/1001"));
        let _ = std::fs::remove_dir(self.configfs.join("hosts").join(&self.host_nqn));
        // A failed iteration must not leave its controller attached.
        for entry in std::fs::read_dir("/sys/class/nvme")
            .into_iter()
            .flatten()
            .flatten()
        {
            let path = entry.path();
            let host = std::fs::read_to_string(path.join("hostnqn")).unwrap_or_default();
            let transport = std::fs::read_to_string(path.join("transport")).unwrap_or_default();
            if host.trim() == self.host_nqn && transport.trim() == "tcp" {
                let _ = std::fs::write(path.join("delete_controller"), "1");
            }
        }
        let _ = std::fs::remove_dir_all(&self.registry);
        let _ = std::fs::remove_file(&self.image);
    }
}

#[cfg(target_os = "linux")]
impl Drop for LoopbackTarget {
    fn drop(&mut self) {
        self.teardown();
    }
}

/// Text of the kernel ring buffer, oldest message first.
#[cfg(target_os = "linux")]
pub(in crate::distributed::nvmeof) fn kernel_log() -> io::Result<String> {
    // SYSLOG_ACTION_SIZE_BUFFER and SYSLOG_ACTION_READ_ALL from
    // include/uapi/linux/syslog.h; libc does not export the action names.
    const SIZE_BUFFER: libc::c_int = 10;
    const READ_ALL: libc::c_int = 3;
    // SAFETY: SIZE_BUFFER reads no memory and accepts a null buffer.
    let size = unsafe { libc::klogctl(SIZE_BUFFER, std::ptr::null_mut(), 0) };
    if size < 0 {
        return Err(io::Error::last_os_error());
    }
    // The buffer holds the whole ring, so READ_ALL can return every message
    // the ring kept; a message written after SIZE_BUFFER is truncated only
    // when the ring wrapped in between, which `rfind` below detects.
    let mut buffer = vec![0_u8; size as usize];
    // SAFETY: the pointer and length describe the live allocation above.
    let read = unsafe {
        libc::klogctl(
            READ_ALL,
            buffer.as_mut_ptr().cast(),
            buffer.len() as libc::c_int,
        )
    };
    if read < 0 {
        return Err(io::Error::last_os_error());
    }
    buffer.truncate(read as usize);
    Ok(String::from_utf8_lossy(&buffer).into_owned())
}

/// Writes one line to the kernel log, so the proof can ignore earlier lines.
#[cfg(target_os = "linux")]
pub(in crate::distributed::nvmeof) fn write_kernel_log(line: &str) -> io::Result<()> {
    let mut message = String::with_capacity(line.len() + 1);
    message.push_str(line);
    message.push('\n');
    OpenOptions::new()
        .write(true)
        .open("/dev/kmsg")?
        .write_all(message.as_bytes())
}

/// Fails unless the kernel log after `marker` has no failed namespace I/O.
/// A marker that the ring dropped makes the proof unavailable, not passed.
#[cfg(target_os = "linux")]
fn assert_no_failed_namespace_io(marker: &str) {
    let log = kernel_log().expect("read the kernel log");
    let Some(start) = log.rfind(marker) else {
        panic!("the kernel ring dropped the proof marker; the run cannot be checked");
    };
    let failed: Vec<&str> = log[start..]
        .lines()
        .filter(|line| line.contains("no available path") || line.contains("Buffer I/O error"))
        .collect();
    assert!(
        failed.is_empty(),
        "failed namespace I/O during the proof run: {failed:?}"
    );
}

/// Root-only proof of the fleet failure: connect the commissioning controller,
/// write-protect through its admin queue, and remove it in one cycle, 200
/// times. The kernel log after the start marker must show no
/// `no available path` or `Buffer I/O error` line. Run with
/// `cargo test ... real_commissioning -- --ignored --test-threads=1`.
#[test]
#[cfg(target_os = "linux")]
#[ignore = "root only: creates the nvmet loopback export on 127.0.0.1:4421"]
fn real_commissioning_disconnect_repeats_without_failed_block_io() {
    let target = LoopbackTarget::create();
    let registry = LiveConnectionRegistry::open(&target.registry, RegistryMode::Retire).unwrap();
    let nqn = target.subsystem.clone();
    let connect = LiveConnectTarget {
        path: 0,
        nqn: nqn.clone(),
        uuid: [0x11; 16],
        nsid: 1,
        bytes: 128 << 20,
        block_size: 512,
        address: "127.0.0.1".into(),
        service: 4421,
        transport: NvmeofTransport::Tcp,
        geometry: LiveQueueGeometry::default(),
    };
    let host_id = [0x22; 16];
    let marker = format!("commission-race-proof-start {}", std::process::id());
    write_kernel_log(&marker).expect("write the kernel log marker");
    for iteration in 0..200 {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut controller = registry
            .connect_controller(&connect, &target.host_nqn, host_id, None, deadline)
            .unwrap_or_else(|error| panic!("iteration {iteration} connect: {error}"));
        controller
            .set_read_only_member(1, [0x11; 16], deadline)
            .unwrap_or_else(|error| panic!("iteration {iteration} write protect: {error}"));
        controller
            .settle_namespace(deadline)
            .unwrap_or_else(|error| panic!("iteration {iteration} settle: {error}"));
        if iteration == 0 {
            // The teardown must drain the visible multipath head, whose
            // `device` link names the subsystem rather than the controller.
            // This export has one path, so removing the controller leaves the
            // head pathless and its deferred scan must run before the delete.
            let mut seen = false;
            for entry in std::fs::read_dir("/sys/class/nvme").unwrap() {
                let path = entry.unwrap().path();
                let host = std::fs::read_to_string(path.join("hostnqn")).unwrap_or_default();
                if host.trim() != target.host_nqn {
                    continue;
                }
                let name = path.file_name().unwrap().to_str().unwrap();
                let ctrl = std::fs::canonicalize(&path).unwrap();
                let disks =
                    owned_visible_disks(Path::new("/sys/class/block"), &ctrl, name).unwrap();
                if !disks.iter().any(|disk| disk.head && disk.pathless) {
                    panic!(
                        "teardown must exercise a pathless multipath head for {name}, saw {:?}",
                        disks
                            .iter()
                            .map(|disk| (&disk.name, disk.head, disk.pathless))
                            .collect::<Vec<_>>()
                    );
                }
                seen = true;
            }
            assert!(seen, "connected controller not found in sysfs");
        }
        controller
            .disconnect(deadline)
            .unwrap_or_else(|error| panic!("iteration {iteration} disconnect: {error}"));
    }
    assert_no_failed_namespace_io(&marker);
}

#[cfg(target_os = "linux")]
fn find_subsystem_iopolicy(nqn: &str) -> PathBuf {
    for entry in std::fs::read_dir("/sys/class/nvme-subsystem").unwrap() {
        let path = entry.unwrap().path();
        let subsysnqn = std::fs::read_to_string(path.join("subsysnqn")).unwrap_or_default();
        if subsysnqn.trim() == nqn {
            return path.join("iopolicy");
        }
    }
    panic!("no subsystem for {nqn}");
}

#[cfg(target_os = "linux")]
fn find_multipath_head(nqn: &str) -> PathBuf {
    for entry in std::fs::read_dir("/sys/block").unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        if !name.starts_with("nvme") {
            continue;
        }
        let subsysnqn = std::fs::read_to_string(path.join("device/subsysnqn")).unwrap_or_default();
        if subsysnqn.trim() == nqn && path.join("multipath").exists() {
            return path;
        }
    }
    panic!("no multipath head for {nqn}");
}

#[cfg(target_os = "linux")]
fn path_disks(nqn: &str) -> Vec<PathBuf> {
    let mut disks = Vec::new();
    for entry in std::fs::read_dir("/sys/block").unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if !name.starts_with("nvme") || !name.contains('c') {
            continue;
        }
        let subsysnqn = std::fs::read_to_string(path.join("device/subsysnqn")).unwrap_or_default();
        if subsysnqn.trim() == nqn {
            disks.push(path);
        }
    }
    disks.sort();
    disks
}

#[cfg(target_os = "linux")]
fn read_ios(disk: &Path) -> u64 {
    let stat = std::fs::read_to_string(disk.join("stat")).unwrap();
    stat.split_whitespace()
        .next()
        .unwrap()
        .parse::<u64>()
        .unwrap()
}

#[cfg(target_os = "linux")]
fn submit_thirteen_reads(head: &Path) {
    use io_uring::{IoUring, opcode, types};
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;

    struct Aligned {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }
    impl Aligned {
        fn new(size: usize, align: usize) -> Self {
            let layout = std::alloc::Layout::from_size_align(size, align).unwrap();
            // SAFETY: the layout has nonzero size and a power-of-two alignment.
            let ptr = unsafe { std::alloc::alloc(layout) };
            assert!(!ptr.is_null(), "aligned allocation failed");
            Self { ptr, layout }
        }
    }
    impl Drop for Aligned {
        fn drop(&mut self) {
            // SAFETY: the pointer and layout are the ones allocated above.
            unsafe { std::alloc::dealloc(self.ptr, self.layout) };
        }
    }

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(head)
        .unwrap();
    let fd = file.as_raw_fd();
    let mut buffers: Vec<Aligned> = (0..13).map(|_| Aligned::new(4096, 4096)).collect();
    let mut ring = IoUring::new(16).unwrap();
    {
        let mut sq = ring.submission();
        for (index, buffer) in buffers.iter_mut().enumerate() {
            let read = opcode::Read::new(types::Fd(fd), buffer.ptr, 4096)
                .offset((index * 8192) as u64)
                .build()
                .user_data(index as u64);
            // SAFETY: the SQE references a live aligned buffer and the open fd.
            unsafe {
                sq.push(&read).unwrap();
            }
        }
    }
    ring.submit_and_wait(13).unwrap();
    let mut completed = 0;
    while completed < 13 {
        let cqe = ring.completion().next().unwrap();
        assert_eq!(cqe.result(), 4096, "read {completed} result");
        completed += 1;
    }
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "needs root and nvmet-tcp"]
fn real_archive_two_paths_split_reads_across_controllers() {
    use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;

    let target = LoopbackTarget::create();
    let host_id = [0x22; 16];
    let geometry = LiveQueueGeometry {
        io_queues: 4,
        queue_size: 64,
        poll_queues: 0,
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let probe_target = LiveConnectTarget {
        path: 0,
        nqn: target.subsystem.clone(),
        uuid: [0x11; 16],
        nsid: 1,
        bytes: 128 << 20,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4421,
        transport: NvmeofTransport::Tcp,
        geometry,
    };
    // Probe the namespace geometry the target actually exports, then remove
    // the probe controller before the pool connects both paths.
    let probe_registry =
        LiveConnectionRegistry::open(&target.registry, RegistryMode::Retire).unwrap();
    let mut probe = probe_registry
        .connect_controller(&probe_target, &target.host_nqn, host_id, None, deadline)
        .unwrap();
    let binding = probe
        .resolver()
        .resolve_namespace(1, [0x11; 16], LiveNamespaceAccess::ReadShared, deadline)
        .unwrap();
    let block_size = binding.block_size;
    let bytes = binding.bytes;
    probe.disconnect(deadline).unwrap();
    drop(probe);
    drop(probe_registry);
    let registry = LiveConnectionRegistry::open(&target.registry, RegistryMode::Adopt).unwrap();
    let pool = LiveControllerPool::new(registry, 4, 2).unwrap();
    let mut target0 = probe_target;
    target0.block_size = block_size;
    target0.bytes = bytes;
    let mut target1 = target0.clone();
    target1.path = 1;
    let adoption = ControllerAdoption::Adopt {
        owner_incarnation: None,
    };
    let (lease0, _, _) = pool
        .acquire_shared_with_paths(
            &target0,
            &target.host_nqn,
            host_id,
            LiveNamespaceAccess::ReadShared,
            adoption,
            2,
            deadline,
        )
        .unwrap();
    lease0.set_subsystem_iopolicy("round-robin").unwrap();
    let (lease1, _, _) = pool
        .acquire_shared_with_paths(
            &target1,
            &target.host_nqn,
            host_id,
            LiveNamespaceAccess::ReadShared,
            adoption,
            2,
            deadline,
        )
        .unwrap();
    let (head_namespace, head_binding) = lease0
        .namespace(1, [0x11; 16], LiveNamespaceAccess::ReadShared, deadline)
        .expect("the engine head open verifies both archive paths");
    assert_eq!(head_binding.nsid, 1);
    drop(head_namespace);
    let iopolicy = find_subsystem_iopolicy(&target.subsystem);
    assert_eq!(
        std::fs::read_to_string(&iopolicy).unwrap().trim(),
        "round-robin",
        "the subsystem iopolicy is round-robin"
    );
    let head = find_multipath_head(&target.subsystem);
    let head_dev = PathBuf::from("/dev").join(head.file_name().unwrap());
    let paths = loop {
        let paths = path_disks(&target.subsystem);
        if paths.len() == 2 {
            break paths;
        }
        assert!(
            Instant::now() < deadline,
            "two path disks did not appear: {paths:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    let before: Vec<u64> = paths.iter().map(|path| read_ios(path)).collect();
    submit_thirteen_reads(&head_dev);
    let after: Vec<u64> = paths.iter().map(|path| read_ios(path)).collect();
    let deltas: Vec<u64> = before
        .iter()
        .zip(&after)
        .map(|(before, after)| after - before)
        .collect();
    eprintln!("archive path read I/O deltas: {deltas:?}");
    assert_eq!(
        deltas.iter().sum::<u64>(),
        13,
        "13 reads on the head: {deltas:?}"
    );
    assert!(
        deltas.iter().all(|&delta| delta > 0),
        "both paths serve reads: {deltas:?}"
    );
    drop(lease0);
    drop(lease1);
    pool.shutdown(deadline).unwrap();
}

#[test]
fn teardown_lock_timeout_issues_no_delete() {
    let temp = tempdir::TempDir::new("teardown-timeout").unwrap();
    let (block, dev, ctrl) = fake_controller_disks(temp.path());
    let probe = File::open(dev.join("nvme9n1")).unwrap();
    probe.lock_shared().unwrap();
    let mut locks = Vec::new();
    let mut deleted = false;
    // The deadline is already expired: the probe cannot be displaced, so the
    // attempt times out at its first check and the test never waits on a
    // clock. What the test observes is the deletion decision and the lock
    // state, not how long the attempt waited.
    let deadline = Instant::now() - Duration::from_millis(1);
    let error = retire_locked(
        &mut locks,
        true,
        || lock_controller_disks(&block, &dev, &ctrl, "nvme9", deadline),
        || {
            deleted = true;
            Ok(())
        },
    )
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(!deleted, "delete issued without the lock");
    assert!(locks.is_empty());
    // Locks already taken in the failed attempt are released. The attempt also
    // left a lock helper waiting on the probe's disk; dropping the probe lets
    // it take and release that lock, so the wait follows that release for
    // every disk of the controller instead of reading one instant.
    drop(probe);
    wait_until("the failed attempt released every disk it locked", || {
        unlocked(&dev.join("nvme9n1")) && unlocked(&dev.join("nvme9n2"))
    });
}

#[test]
fn disk_lock_waits_for_udev_probe_and_never_outlives_its_deadline() {
    let temp = tempdir::TempDir::new("disk-lock-wait").unwrap();
    let disk = temp.path().join("nvme9n1");
    File::create(&disk).unwrap();
    let probe = File::open(&disk).unwrap();
    probe.lock_shared().unwrap();
    let error = lock_disk(
        File::open(&disk).unwrap(),
        &disk,
        "nvme9",
        Instant::now() + EXPECTED_TIMEOUT,
    )
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(
        error
            .to_string()
            .contains(&format!("{} (controller nvme9)", disk.display()))
    );
    let waiter = {
        let disk = disk.clone();
        std::thread::spawn(move || {
            lock_disk(
                File::open(&disk).unwrap(),
                &disk,
                "nvme9",
                Instant::now() + PROGRESS_CAP,
            )
        })
    };
    // Ending the probe lets the waiter in; the timed-out helper also wakes,
    // and must drop its late lock instead of keeping it.
    drop(probe);
    let held = waiter.join().unwrap().unwrap();
    assert!(would_block(&File::open(&disk).unwrap()));
    drop(held);
    // The late helper may still take the lock briefly; it must let it go.
    lock_disk(
        File::open(&disk).unwrap(),
        &disk,
        "nvme9",
        Instant::now() + PROGRESS_CAP,
    )
    .unwrap();
}

#[test]
fn controller_evidence_is_the_geometry_the_check_observed_and_is_recorded_once() {
    let temp = tempdir::TempDir::new("controller-evidence").unwrap();
    let registry =
        LiveConnectionRegistry::open(&temp.path().join("registry"), RegistryMode::Retire).unwrap();
    let target = LiveConnectTarget {
        path: 0,
        nqn: "nqn.2026-01.test:wal".into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    let controller = LiveController::deleted_for_test(&registry, temp.path(), &target).unwrap();
    let resolver = controller.resolver();
    assert!(resolver.evidence().is_none());
    // A geometry that differs from the configured one records nothing.
    std::fs::write(temp.path().join("queue_count"), "7\n").unwrap();
    std::fs::write(temp.path().join("sqsize"), "127\n").unwrap();
    assert!(controller.record_queue_geometry(temp.path()).is_err());
    assert!(resolver.evidence().is_none());
    std::fs::write(temp.path().join("queue_count"), "5\n").unwrap();
    controller.record_queue_geometry(temp.path()).unwrap();
    let directory = std::fs::metadata(temp.path()).unwrap();
    let evidence = resolver.evidence().unwrap();
    assert_eq!(
        (
            evidence.queue_count,
            evidence.sqsize,
            evidence.keep_alive_tmo,
            evidence.sysfs_device,
            evidence.sysfs_inode
        ),
        (
            5,
            127,
            KEEP_ALIVE_TMO_SECS,
            directory.dev(),
            directory.ino()
        )
    );
    // A second record would replace what the client verified: it must fail.
    assert!(controller.record_queue_geometry(temp.path()).is_err());
    assert_eq!(resolver.evidence(), Some(evidence));
    let json = serde_json::to_value(evidence).unwrap();
    let mut keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "keep_alive_tmo",
            "queue_count",
            "sqsize",
            "sysfs_device",
            "sysfs_inode"
        ]
    );
}

#[test]
fn namespace_identity_without_a_controller_record_deserializes_as_none() {
    let uuid = vec![1u8; 16];
    let json = serde_json::json!({
        "namespace_path": "/dev/nvme0n1", "controller_instance": 0,
        "nqn": "nqn.2026-01.test:wal", "uuid": uuid, "nsid": 1,
        "bytes": 4096, "block_size": 4096
    });
    let identity: crate::distributed::nvmeof::live_metrics::LiveNamespaceIdentity =
        serde_json::from_value(json).unwrap();
    assert_eq!(identity.controller, None);
}

/// Identify Namespace Identification Descriptor List: a 4-byte descriptor
/// header (`nidt`, `nidl`, two reserved bytes) followed by `nidl` value bytes.
fn descriptors(entries: &[(u8, &[u8])]) -> Vec<u8> {
    let mut buffer = Vec::new();
    for (kind, value) in entries {
        buffer.push(*kind);
        buffer.push(u8::try_from(value.len()).unwrap());
        buffer.extend_from_slice(&[0, 0]);
        buffer.extend_from_slice(value);
    }
    buffer
}

#[test]
fn namespace_uuid_reads_the_uuid_descriptor_after_its_siblings() {
    let uuid = [
        0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
        0x00,
    ];
    let eui = [1u8, 2, 3, 4, 5, 6, 7, 8];
    let nguid = [9u8; 16];
    let list = descriptors(&[(0x01, &eui), (0x02, &nguid), (0x03, &uuid)]);
    assert_eq!(
        namespace_uuid(&list),
        Some(uuid),
        "the UUID descriptor is read past the EUI64 and NGUID descriptors"
    );
}

#[test]
fn namespace_uuid_rejects_a_namespace_identify_buffer() {
    // Identify Namespace (CNS 0) starts with NSZE and NCAP, and its write
    // protect bit at byte 99 does not name the namespace.
    let mut identify = [0u8; 4096];
    identify[..16].copy_from_slice(&[0x77; 16]);
    identify[99] = 1;
    assert_eq!(
        namespace_uuid(&identify),
        None,
        "a CNS 0 identify buffer must not be read as a descriptor list"
    );
}

#[test]
fn namespace_uuid_rejects_a_list_without_a_uuid_descriptor() {
    let eui = [1u8; 8];
    assert_eq!(
        namespace_uuid(&descriptors(&[(0x01, &eui)])),
        None,
        "an EUI64-only list names no namespace UUID"
    );
    assert_eq!(
        namespace_uuid(&[0u8; 4096]),
        None,
        "zero padding ends the descriptor list"
    );
}

const ADOPT_HOST: &str = "nqn.2026-01.test:host";
const ADOPT_HOST_ID: [u8; 16] = [2; 16];

fn adoption_target(nqn: &str, nsid: u32) -> LiveConnectTarget {
    LiveConnectTarget {
        path: 0,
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
            poll_queues: 0,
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
        (geometry.io_queues + geometry.poll_queues + 1).to_string(),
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
        path: target.path,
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

#[test]
fn adopt_budget_bounds_kept_intents_and_clean_close_retires_unowned_intents() {
    use crate::distributed::nvmeof::live_pool::{ControllerResourceBudget, controller_resources};
    let temp = tempdir::TempDir::new("adopt-budget").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let mut seeded = Vec::new();
    for index in 0..6u32 {
        let target = adoption_target(&format!("nqn.2026-01.test:budget-{index}"), 1);
        let controller_dir = fixture_controller(
            &root,
            index,
            &target,
            ADOPT_HOST,
            ADOPT_HOST_ID,
            "live",
            target.geometry,
        );
        let intent_path = registry.seed_intent(&adoption_intent(&target)).unwrap();
        seeded.push((intent_path, controller_dir));
    }
    seeded.sort_by(|left, right| left.0.cmp(&right.0));
    let geometry = adoption_target("nqn.2026-01.test:geometry", 1).geometry;
    let (mr, qp) = controller_resources(geometry);
    let budget = ControllerResourceBudget {
        max_mr: mr * 2,
        max_qp: qp * 10,
    };
    let removers: Vec<_> = seeded[2..]
        .iter()
        .map(|(_, controller_dir)| remove_controller_when_deleted(controller_dir.clone()))
        .collect();
    registry.enforce_adopt_budget(Some(budget), 10).unwrap();
    for remover in removers {
        remover.join().unwrap();
    }
    let remaining: Vec<_> = seeded
        .iter()
        .filter(|(intent, _)| intent.exists())
        .collect();
    assert_eq!(
        remaining.len(),
        2,
        "the budget keeps only two adopted intents"
    );
    assert!(
        remaining.iter().all(|(_, controller)| controller.exists()),
        "kept intents retain their live controllers"
    );
    assert!(
        seeded[2..]
            .iter()
            .all(|(intent, controller)| !intent.exists() && !controller.exists()),
        "excess intents and controllers are retired"
    );
    let kept_removers: Vec<_> = remaining
        .iter()
        .map(|(_, controller)| remove_controller_when_deleted(controller.clone()))
        .collect();
    registry.retire_unowned_intents().unwrap();
    for remover in kept_removers {
        remover.join().unwrap();
    }
    assert!(
        seeded
            .iter()
            .all(|(intent, controller)| !intent.exists() && !controller.exists()),
        "clean close retires every pre-existing intent this process never adopted"
    );
}

#[test]
fn kept_adopt_intents_count_against_the_pool_budget_before_a_fresh_connect() {
    use crate::distributed::nvmeof::live_pool::{
        ControllerResourceBudget, LiveControllerPool, controller_budget_exhausted,
        controller_resources,
    };
    let temp = tempdir::TempDir::new("adopt-budget-fresh").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let kept_target = adoption_target("nqn.2026-01.test:kept-budget", 1);
    let controller_dir = fixture_controller(
        &root,
        1,
        &kept_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        kept_target.geometry,
    );
    let intent_path = registry
        .seed_intent(&adoption_intent(&kept_target))
        .unwrap();
    let (mr, qp) = controller_resources(kept_target.geometry);
    let budget = ControllerResourceBudget {
        max_mr: mr,
        max_qp: qp,
    };
    let pool = LiveControllerPool::with_resource_budget(registry.clone(), 4, 2, Some(budget))
        .expect("pool with the device budget");
    assert!(intent_path.exists(), "the kept intent stays durable");
    assert!(controller_dir.exists(), "the kept controller stays live");
    let fresh = adoption_target("nqn.2026-01.test:fresh-budget", 1);
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &fresh,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("a fresh connect must not exceed the device budget"),
        Err(error) => error,
    };
    assert!(
        controller_budget_exhausted(&error),
        "the bound is typed before touching fabrics: {error}"
    );
    assert_eq!(error.kind(), io::ErrorKind::OutOfMemory);
    assert!(
        !registry
            .has_intent(&fresh.nqn, ADOPT_HOST, fresh.path)
            .unwrap(),
        "the bound refuses before publishing a fresh intent"
    );
    let remover = remove_controller_when_deleted(controller_dir.clone());
    registry.retire_unowned_intents().unwrap();
    remover.join().unwrap();
    assert!(!intent_path.exists(), "clean close retires the kept intent");
    pool.shutdown(deadline).unwrap();
}

#[test]
fn clean_close_preserves_own_and_adopted_intents() {
    let temp = tempdir::TempDir::new("adopt-preserve").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let unowned_target = adoption_target("nqn.2026-01.test:unowned-preserve", 1);
    let unowned_controller = fixture_controller(
        &root,
        1,
        &unowned_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        unowned_target.geometry,
    );
    let unowned_intent = registry
        .seed_intent(&adoption_intent(&unowned_target))
        .unwrap();
    let own_target = adoption_target("nqn.2026-01.test:own-preserve", 1);
    let own_intent = registry.reserve(&adoption_intent(&own_target)).unwrap();
    let adopted_target = adoption_target("nqn.2026-01.test:adopted-preserve", 1);
    let adopted_controller = fixture_controller(
        &root,
        2,
        &adopted_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        adopted_target.geometry,
    );
    let adopted_intent = registry
        .seed_intent(&adoption_intent(&adopted_target))
        .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut controller = registry
        .try_adopt_controller(&adopted_target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("the pre-existing controller is adoptable");
    let remover = remove_controller_when_deleted(unowned_controller.clone());
    registry.retire_unowned_intents().unwrap();
    remover.join().unwrap();
    assert!(
        !unowned_intent.exists() && !unowned_controller.exists(),
        "clean close retires the unowned pre-existing intent and controller"
    );
    assert!(
        own_intent.exists(),
        "clean close preserves an intent this process published"
    );
    assert!(
        adopted_intent.exists() && adopted_controller.exists(),
        "clean close preserves an intent this process adopted"
    );
    let remover = remove_controller_when_deleted(adopted_controller.clone());
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(
        !adopted_intent.exists(),
        "disconnect removes the adopted intent"
    );
    registry.remove_intent(&own_intent).unwrap();
}

#[test]
fn retire_intents_where_retires_only_matching_archive_epochs() {
    use crate::distributed::nvmeof::live_storage::{archive_shard_nqn, parse_archive_shard_epoch};
    let temp = tempdir::TempDir::new("retire-archive-epochs").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let database = [9; 16];
    let partition = 2;
    let epoch = 5u64;
    let stale_target = adoption_target(&archive_shard_nqn(database, partition, epoch - 1, 0), 1);
    let current_target = adoption_target(&archive_shard_nqn(database, partition, epoch, 0), 1);
    let write_target = adoption_target("nqn.2026-01.test:wal-current", 1);
    let stale_controller = fixture_controller(
        &root,
        1,
        &stale_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        stale_target.geometry,
    );
    let current_controller = fixture_controller(
        &root,
        2,
        &current_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        current_target.geometry,
    );
    let write_controller = fixture_controller(
        &root,
        3,
        &write_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        write_target.geometry,
    );
    let stale_intent = registry
        .seed_intent(&adoption_intent(&stale_target))
        .unwrap();
    let current_intent = registry
        .seed_intent(&adoption_intent(&current_target))
        .unwrap();
    let write_intent = registry
        .seed_intent(&adoption_intent(&write_target))
        .unwrap();
    let remover = remove_controller_when_deleted(stale_controller.clone());
    registry
        .retire_intents_where(|nqn| {
            parse_archive_shard_epoch(nqn, database, partition)
                .is_some_and(|archive_epoch| archive_epoch < epoch)
        })
        .unwrap();
    remover.join().unwrap();
    assert!(
        !stale_intent.exists() && !stale_controller.exists(),
        "the previous-epoch archive intent and controller are retired"
    );
    assert!(
        current_intent.exists() && current_controller.exists(),
        "the current-epoch archive intent and controller stay"
    );
    assert!(
        write_intent.exists() && write_controller.exists(),
        "the current write intent and controller stay adoptable"
    );
    let current_remover = remove_controller_when_deleted(current_controller.clone());
    let write_remover = remove_controller_when_deleted(write_controller.clone());
    registry.retire_unowned_intents().unwrap();
    current_remover.join().unwrap();
    write_remover.join().unwrap();
    assert!(
        !current_intent.exists() && !write_intent.exists(),
        "cleanup retires the remaining seeded intents"
    );
}

fn assert_partial_shutdown_preserves_seeded_intent<G>(
    insert_blocker: impl FnOnce(
        &crate::distributed::nvmeof::live_pool::LiveControllerPool,
        &LiveConnectTarget,
    ) -> G,
) {
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let temp = tempdir::TempDir::new("adopt-partial-shutdown").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let seeded_target = adoption_target("nqn.2026-01.test:seeded-partial", 1);
    let controller_dir = fixture_controller(
        &root,
        1,
        &seeded_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        seeded_target.geometry,
    );
    let intent_path = registry
        .seed_intent(&adoption_intent(&seeded_target))
        .unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 4, 2).unwrap();
    let blocker_target = adoption_target("nqn.2026-01.test:blocker-partial", 1);
    let _guard = insert_blocker(&pool, &blocker_target);
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = pool
        .shutdown(deadline)
        .expect_err("the blocker must fail shutdown");
    assert_eq!(
        error.kind(),
        io::ErrorKind::WouldBlock,
        "the blocker keeps its class: {error}"
    );
    assert!(
        intent_path.exists(),
        "a partial shutdown must preserve the seeded intent"
    );
    assert!(
        controller_dir.exists(),
        "a partial shutdown must preserve the seeded controller"
    );
    pool.clear_entries_for_test();
    let remover = remove_controller_when_deleted(controller_dir.clone());
    pool.shutdown(deadline)
        .expect("a clean shutdown retires the seeded intent");
    remover.join().unwrap();
    assert!(
        !intent_path.exists(),
        "a clean shutdown retires the seeded intent"
    );
    assert!(
        !controller_dir.exists(),
        "a clean shutdown retires the seeded controller"
    );
}

#[test]
fn partial_shutdown_with_pending_entry_preserves_seeded_intent() {
    assert_partial_shutdown_preserves_seeded_intent(|pool, target| {
        pool.insert_pending_for_test(target, ADOPT_HOST, ADOPT_HOST_ID);
    });
}

#[test]
fn partial_shutdown_with_quarantined_entry_preserves_seeded_intent() {
    assert_partial_shutdown_preserves_seeded_intent(|pool, target| {
        pool.insert_quarantined_for_test(target, ADOPT_HOST, ADOPT_HOST_ID);
    });
}

#[test]
fn partial_shutdown_with_busy_entry_preserves_seeded_intent() {
    assert_partial_shutdown_preserves_seeded_intent(|pool, target| {
        let dir = tempdir::TempDir::new("busy-partial").unwrap();
        let path = dir.path().join("wal");
        std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
        pool.register_local_target(target, LiveNamespaceAccess::ReadWrite, path)
            .unwrap();
        let deadline = Instant::now() + PROGRESS_CAP;
        let (lease, _, _) = pool
            .acquire_shared(
                target,
                ADOPT_HOST,
                ADOPT_HOST_ID,
                LiveNamespaceAccess::ReadWrite,
                ControllerAdoption::Adopt {
                    owner_incarnation: None,
                },
                deadline,
            )
            .unwrap();
        (dir, lease)
    });
}

#[test]
fn adopt_reuses_the_live_controller_and_keeps_its_intent() {
    let temp = tempdir::TempDir::new("adopt-live").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        7,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(
        controller_dir.exists(),
        "a live matching controller is kept across reconcile"
    );
    assert!(
        intent_path.exists(),
        "a kept controller keeps its durable intent"
    );
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut controller = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("a live matching controller is adoptable");
    assert_eq!(
        controller.instance(),
        7,
        "adoption must reuse the existing controller, never create one"
    );
    let evidence = controller
        .resolver()
        .evidence()
        .expect("adoption records the geometry it verified");
    assert_eq!(
        evidence.queue_count,
        target.geometry.io_queues + 1,
        "the adopted controller's observed queue count is recorded"
    );
    assert!(
        intent_path.exists(),
        "the adopted controller keeps its durable intent until disconnect"
    );
    let remover = remove_controller_when_deleted(controller_dir.clone());
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(
        !controller_dir.exists(),
        "disconnect retires the controller"
    );
    assert!(
        !intent_path.exists(),
        "disconnect removes the adopted intent"
    );
}

#[test]
fn path_one_connect_does_not_wait_for_a_namespace_disk() {
    let temp = tempdir::TempDir::new("adopt-path-one").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target0 = adoption_target("nqn.2026-01.test:wal", 1);
    let mut target1 = target0.clone();
    target1.path = 1;
    let controller_dir = fixture_controller(
        &root,
        3,
        &target1,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target1.geometry,
    );
    let intent_path = registry.seed_intent(&adoption_intent(&target1)).unwrap();
    registry.reconcile().unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    let (mut controller, binding) = registry
        .connect(
            &target1,
            ADOPT_HOST,
            ADOPT_HOST_ID,
            LiveNamespaceAccess::ReadShared,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .expect("path 1 adopts without resolving a namespace disk");
    assert_eq!(binding.nqn, target1.nqn);
    assert_eq!(binding.nsid, target1.nsid);
    assert!(
        binding.namespace_path.as_os_str().is_empty(),
        "path 1 shares the head namespace opened through path 0"
    );
    let remover = remove_controller_when_deleted(controller_dir.clone());
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(!controller_dir.exists());
    assert!(!intent_path.exists());
}

/// A recovery read must not reuse the controller a killed coordinator left on
/// the subsystem the restarted owner replaced. The non-adopting retire removes
/// both the controller and its intent; the write path still adopts.
#[test]
fn recovery_retires_its_identity_while_the_write_path_still_adopts() {
    let temp = tempdir::TempDir::new("adopt-recovery-retire").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let leftover = fixture_controller(
        &root,
        9,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    // The intent predates this registry, as a killed process leaves it.
    let leftover_intent = registry.seed_intent(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(
        leftover.exists() && leftover_intent.exists(),
        "the write-mode reconcile keeps a live controller and its intent"
    );
    let deadline = Instant::now() + PROGRESS_CAP;
    let remover = remove_controller_when_deleted(leftover.clone());
    let counts = registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("a recovery read retires its own identity");
    remover.join().unwrap();
    assert_eq!(
        counts.retired, 1,
        "the recovery retire counts the controller it removed"
    );
    assert_eq!(
        counts.adoptable, 1,
        "a live, compatible, verified controller is one the Adopt path would keep"
    );
    assert_eq!(
        registry.retired_leftover_controllers(),
        1,
        "the open evidence carries the recovered retirement count"
    );
    assert_eq!(
        registry.retired_adoptable_leftovers(),
        1,
        "the open evidence carries the adoptable pre-restart count"
    );
    assert!(
        !leftover.exists(),
        "a recovery read must not bind the pre-restart controller: {}",
        leftover.display()
    );
    assert!(
        !leftover_intent.exists(),
        "the retired intent must not block the fresh recovery connect: {}",
        leftover_intent.display()
    );
    let fresh = registry
        .reserve(&adoption_intent(&target))
        .expect("the retired intent no longer conflicts with a fresh connect");
    registry.remove_intent(&fresh).unwrap();
    let empty = registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("a second retire of a clean identity succeeds");
    assert_eq!(
        (empty.retired, empty.adoptable),
        (0, 0),
        "no leftover controller means no retirement"
    );
    assert_eq!(
        registry.retired_leftover_controllers(),
        1,
        "an empty retire does not change the recovered count"
    );
    assert_eq!(
        registry.retired_adoptable_leftovers(),
        1,
        "an empty retire does not change the adoptable count"
    );
    // The write path keeps adoption: the same live fixture is reused.
    let write_controller = fixture_controller(
        &root,
        11,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let write_intent = registry.reserve(&adoption_intent(&target)).unwrap();
    let mut adopted = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("the write path adopts a live matching controller")
        .expect("a live controller with its intent is adoptable");
    assert_eq!(
        adopted.instance(),
        11,
        "the write path must reuse the recorded controller, never create one"
    );
    assert!(
        write_controller.exists() && write_intent.exists(),
        "adoption keeps both the controller and its durable intent"
    );
    let remover = remove_controller_when_deleted(write_controller);
    adopted.disconnect(deadline).unwrap();
    remover.join().unwrap();
}

/// Seed a pre-existing intent, plant the kernel controller it names, and run
/// one recovery retire. Returns `(retired, adoptable)`.
fn seed_and_retire(
    registry: &LiveConnectionRegistry,
    root: &Path,
    caller: &LiveConnectTarget,
    instance: u32,
    state: &str,
    intent: &Intent,
) -> (usize, usize) {
    let path = registry.seed_intent(intent).unwrap();
    let controller = fixture_controller(
        root,
        instance,
        &intent.target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        state,
        intent.target.geometry,
    );
    let remover = remove_controller_when_deleted(controller.clone());
    let counts = registry
        .retire_identity(
            caller,
            ADOPT_HOST,
            ADOPT_HOST_ID,
            Instant::now() + PROGRESS_CAP,
        )
        .expect("the pre-existing intent is retired");
    remover.join().unwrap();
    assert!(
        !controller.exists() && !path.exists(),
        "the seeded controller and intent must be retired"
    );
    (counts.retired, counts.adoptable)
}

/// The recovery witness counts only controllers the pre-existing Adopt path
/// would have adopted: a pre-existing, compatible intent whose controller was
/// live and verified. An own failed connect, a non-live controller and an
/// incompatible intent do not count.
#[test]
fn recovery_counts_only_adoptable_pre_existing_intents() {
    let temp = tempdir::TempDir::new("adopt-retire-count").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let deadline = Instant::now() + PROGRESS_CAP;

    // An intent this process published, with a controller it created and lost.
    let own_intent = registry.reserve(&adoption_intent(&target)).unwrap();
    let own_controller = fixture_controller(
        &root,
        20,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let remover = remove_controller_when_deleted(own_controller.clone());
    let own = registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("retiring our own failed intent succeeds");
    remover.join().unwrap();
    assert_eq!(
        (own.retired, own.adoptable),
        (0, 0),
        "our own intent and controller are not a pre-restart leftover"
    );
    assert!(!own_controller.exists() && !own_intent.exists());
    assert_eq!(registry.retired_leftover_controllers(), 0);
    assert_eq!(registry.retired_adoptable_leftovers(), 0);

    // A pre-existing live, compatible, verified controller counts as adoptable.
    assert_eq!(
        seed_and_retire(
            &registry,
            &root,
            &target,
            21,
            "live",
            &adoption_intent(&target)
        ),
        (1, 1),
        "a live compatible pre-existing controller is what Adopt would keep"
    );
    assert_eq!(registry.retired_leftover_controllers(), 1);
    assert_eq!(registry.retired_adoptable_leftovers(), 1);

    // A non-live pre-existing controller is retired but was not adoptable.
    assert_eq!(
        seed_and_retire(
            &registry,
            &root,
            &target,
            22,
            "resetting",
            &adoption_intent(&target)
        ),
        (1, 0),
        "a controller the kernel is not serving is not adoptable"
    );
    assert_eq!(registry.retired_leftover_controllers(), 2);
    assert_eq!(registry.retired_adoptable_leftovers(), 1);

    // A pre-existing intent whose target differs from the caller is retired
    // but never adoptable: the Adopt path would have declined it.
    let mut moved = adoption_intent(&target);
    moved.target.geometry = LiveQueueGeometry {
        io_queues: 2,
        queue_size: 64,
        poll_queues: 0,
    };
    assert_eq!(
        seed_and_retire(&registry, &root, &target, 23, "live", &moved),
        (1, 0),
        "an incompatible intent target is not adoptable"
    );
    assert_eq!(registry.retired_leftover_controllers(), 3);
    assert_eq!(registry.retired_adoptable_leftovers(), 1);
}

/// Recovery adopts only a controller whose durable intent records the owner
/// incarnation this reopen sees. A different or unknown incarnation must take
/// the fresh path, and the different-owner leftover still counts as adoptable
/// because the unconditional write-path Adopt would have kept it.
#[test]
fn recovery_adopts_only_an_intent_from_the_same_owner_incarnation() {
    let temp = tempdir::TempDir::new("adopt-incarnation").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let deadline = Instant::now() + PROGRESS_CAP;
    let current = [7u8; 16];
    let other = [8u8; 16];

    // No intent at all: nothing a recovery may adopt.
    assert!(
        !registry
            .recovery_may_adopt(&target, ADOPT_HOST, ADOPT_HOST_ID, Some(current))
            .unwrap(),
        "a registry without an intent has nothing to adopt"
    );

    // The write path's reserve records this owner incarnation, and the same
    // incarnation is adoptable by a recovery.
    let mut matching_intent = adoption_intent(&target);
    matching_intent.owner_incarnation = Some(current);
    let matching = registry.reserve(&matching_intent).unwrap();
    assert!(
        registry
            .recovery_may_adopt(&target, ADOPT_HOST, ADOPT_HOST_ID, Some(current))
            .unwrap(),
        "the intent records this owner incarnation"
    );
    let controller_dir = fixture_controller(
        &root,
        30,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let mut adopted = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("the matching intent's live controller is adopted")
        .expect("a live verified controller is adoptable");
    assert_eq!(
        adopted.instance(),
        30,
        "recovery reuses the same controller"
    );
    let remover = remove_controller_when_deleted(controller_dir);
    adopted.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(!matching.exists(), "disconnect removes the adopted intent");

    // A pre-existing intent from another owner incarnation is unknown here.
    let mut older = adoption_intent(&target);
    older.owner_incarnation = Some(other);
    let older_path = registry.seed_intent(&older).unwrap();
    let older_controller = fixture_controller(
        &root,
        31,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    assert!(
        !registry
            .recovery_may_adopt(&target, ADOPT_HOST, ADOPT_HOST_ID, Some(current))
            .unwrap(),
        "a different owner incarnation is not adoptable"
    );
    let remover = remove_controller_when_deleted(older_controller.clone());
    let counts = registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("the different-owner leftover is retired");
    remover.join().unwrap();
    assert_eq!(
        (counts.retired, counts.adoptable),
        (1, 1),
        "the fresh path retires the controller the old Adopt would have kept"
    );
    assert!(!older_controller.exists() && !older_path.exists());

    // An intent without the field (older on-disk format) is unknown.
    let legacy_path = registry.seed_intent(&adoption_intent(&target)).unwrap();
    let legacy_controller = fixture_controller(
        &root,
        32,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    assert!(
        !registry
            .recovery_may_adopt(&target, ADOPT_HOST, ADOPT_HOST_ID, Some(current))
            .unwrap(),
        "an intent without an owner incarnation is unknown"
    );
    let remover = remove_controller_when_deleted(legacy_controller.clone());
    registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("the unknown-owner leftover is retired");
    remover.join().unwrap();
    assert!(!legacy_controller.exists() && !legacy_path.exists());
}

#[test]
fn geometry_mismatch_at_reconcile_retires_the_controller_and_removes_the_intent() {
    let temp = tempdir::TempDir::new("adopt-geometry-reconcile").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        3,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        LiveQueueGeometry {
            io_queues: 2,
            queue_size: 64,
            poll_queues: 0,
        },
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    let remover = remove_controller_when_deleted(controller_dir.clone());
    registry.reconcile().unwrap();
    remover.join().unwrap();
    assert!(
        !controller_dir.exists(),
        "a geometry mismatch retires the recorded controller"
    );
    assert!(
        !intent_path.exists(),
        "a declined adoption removes the intent so a fresh connect is not blocked"
    );
}

#[test]
fn caller_geometry_change_declines_adoption_and_unblocks_the_next_connect() {
    let temp = tempdir::TempDir::new("adopt-geometry-connect").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        4,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(
        controller_dir.exists(),
        "the live controller survives the initial reconcile"
    );
    // The operator changed `queue_geometry` between the two opens. The
    // controller still matches the intent, so the intent-vs-target comparison
    // must decline before any resolver is built.
    let mut changed = target.clone();
    changed.geometry = LiveQueueGeometry {
        io_queues: 2,
        queue_size: 64,
        poll_queues: 0,
    };
    let remover = remove_controller_when_deleted(controller_dir.clone());
    let deadline = Instant::now() + PROGRESS_CAP;
    assert!(
        registry
            .try_adopt_controller(&changed, ADOPT_HOST, ADOPT_HOST_ID, deadline)
            .unwrap()
            .is_none(),
        "a caller geometry change is declined, not adopted"
    );
    remover.join().unwrap();
    assert!(
        !controller_dir.exists(),
        "the declined controller is retired with the intent's old geometry"
    );
    assert!(
        !intent_path.exists(),
        "a declined adoption removed the intent"
    );
    let fresh = adoption_intent(&changed);
    let path = registry
        .reserve(&fresh)
        .expect("a declined adoption must not leave a blocking intent");
    registry.remove_intent(&path).unwrap();
}

#[test]
fn two_matching_controllers_adopt_the_lowest_and_retire_the_other() {
    let temp = tempdir::TempDir::new("adopt-two").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let low = fixture_controller(
        &root,
        2,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let high = fixture_controller(
        &root,
        5,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    let remover = remove_controller_when_deleted(high.clone());
    registry.reconcile().unwrap();
    remover.join().unwrap();
    assert!(low.exists(), "the lowest instance is kept");
    assert!(!high.exists(), "the extra live match is retired");
    assert!(
        intent_path.exists(),
        "the kept controller still owns its intent"
    );
    let deadline = Instant::now() + PROGRESS_CAP;
    let controller = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("the kept controller is adoptable");
    assert_eq!(controller.instance(), 2, "adoption is deterministic");
    let remover = remove_controller_when_deleted(low.clone());
    let mut controller = controller;
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(
        !low.exists(),
        "the adopted controller is retired at disconnect"
    );
}

#[test]
fn connect_options_request_duplicate_connect_for_paths_above_zero() {
    let mut target = adoption_target("nqn.2026-01.test:wal", 1);
    let path0 = connect_options(&target, ADOPT_HOST, ADOPT_HOST_ID, KEEP_ALIVE_TMO_SECS);
    assert!(
        !path0.contains("duplicate_connect"),
        "path 0 keeps today's connect options: {path0}"
    );
    target.path = 1;
    let path1 = connect_options(&target, ADOPT_HOST, ADOPT_HOST_ID, KEEP_ALIVE_TMO_SECS);
    assert!(
        path1.contains(",duplicate_connect"),
        "path 1 requests a duplicate controller: {path1}"
    );
    target.path = 3;
    let path3 = connect_options(&target, ADOPT_HOST, ADOPT_HOST_ID, KEEP_ALIVE_TMO_SECS);
    assert!(
        path3.contains(",duplicate_connect"),
        "path 3 requests a duplicate controller: {path3}"
    );
}

#[test]
fn reserve_allows_distinct_paths_and_rejects_a_duplicate_path() {
    let temp = tempdir::TempDir::new("reserve-paths").unwrap();
    let (registry, _root) = adoption_registry(temp.path());
    let mut target = adoption_target("nqn.2026-01.test:wal", 1);
    let path0 = registry.reserve(&adoption_intent(&target)).unwrap();
    target.path = 1;
    let path1 = registry.reserve(&adoption_intent(&target)).unwrap();
    assert!(
        path0.exists() && path1.exists(),
        "two paths reserve two intents"
    );
    let error = registry
        .reserve(&adoption_intent(&target))
        .expect_err("a duplicate path must be rejected");
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert!(registry.has_intent(&target.nqn, ADOPT_HOST, 0).unwrap());
    assert!(registry.has_intent(&target.nqn, ADOPT_HOST, 1).unwrap());
    assert!(!registry.has_intent(&target.nqn, ADOPT_HOST, 2).unwrap());
}

#[test]
fn reconcile_adopts_p_paths_and_retires_extras() {
    let temp = tempdir::TempDir::new("adopt-paths").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target0 = adoption_target("nqn.2026-01.test:wal", 1);
    let mut target1 = target0.clone();
    target1.path = 1;
    let low = fixture_controller(
        &root,
        2,
        &target0,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target0.geometry,
    );
    let mid = fixture_controller(
        &root,
        5,
        &target0,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target0.geometry,
    );
    let high = fixture_controller(
        &root,
        8,
        &target0,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target0.geometry,
    );
    let intent0 = registry.reserve(&adoption_intent(&target0)).unwrap();
    let intent1 = registry.reserve(&adoption_intent(&target1)).unwrap();
    let remover = remove_controller_when_deleted(high.clone());
    registry.reconcile().unwrap();
    remover.join().unwrap();
    assert!(
        low.exists() && mid.exists(),
        "two paths keep two controllers"
    );
    assert!(!high.exists(), "the extra controller is retired");
    assert!(intent0.exists() && intent1.exists());
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut first = registry
        .try_adopt_controller(&target0, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("path 0 adopts one controller");
    let mut second = registry
        .try_adopt_controller(&target1, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("path 1 adopts the other controller");
    assert_eq!(first.instance(), 2, "path 0 adopts the lowest instance");
    assert_eq!(second.instance(), 5, "path 1 adopts the remaining instance");
    let remover_low = remove_controller_when_deleted(low.clone());
    let remover_mid = remove_controller_when_deleted(mid.clone());
    first.disconnect(deadline).unwrap();
    second.disconnect(deadline).unwrap();
    remover_low.join().unwrap();
    remover_mid.join().unwrap();
    assert!(!low.exists() && !mid.exists());
}

#[test]
fn crash_recovery_adopts_or_retires_orphan_path_controllers() {
    let temp = tempdir::TempDir::new("adopt-orphan-paths").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target0 = adoption_target("nqn.2026-01.test:wal", 1);
    let mut target1 = target0.clone();
    target1.path = 1;
    let low = fixture_controller(
        &root,
        2,
        &target0,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target0.geometry,
    );
    let mid = fixture_controller(
        &root,
        5,
        &target0,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target0.geometry,
    );
    let orphan = fixture_controller(
        &root,
        8,
        &target0,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target0.geometry,
    );
    let intent0 = registry.seed_intent(&adoption_intent(&target0)).unwrap();
    let intent1 = registry.seed_intent(&adoption_intent(&target1)).unwrap();
    let remover = remove_controller_when_deleted(orphan.clone());
    registry.reconcile().unwrap();
    remover.join().unwrap();
    assert!(
        low.exists() && mid.exists(),
        "two intents keep two controllers"
    );
    assert!(!orphan.exists(), "the orphan path controller is retired");
    assert!(intent0.exists() && intent1.exists());
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut first = registry
        .try_adopt_controller(&target0, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("path 0 adopts a controller");
    let mut second = registry
        .try_adopt_controller(&target1, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("path 1 adopts a controller");
    assert_eq!(first.instance(), 2);
    assert_eq!(second.instance(), 5);
    let remover_low = remove_controller_when_deleted(low.clone());
    let remover_mid = remove_controller_when_deleted(mid.clone());
    first.disconnect(deadline).unwrap();
    second.disconnect(deadline).unwrap();
    remover_low.join().unwrap();
    remover_mid.join().unwrap();
    assert!(!low.exists() && !mid.exists());
}

#[test]
fn non_live_controller_is_retired_and_its_intent_removed() {
    let temp = tempdir::TempDir::new("adopt-non-live").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        6,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "resetting",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    let remover = remove_controller_when_deleted(controller_dir.clone());
    registry.reconcile().unwrap();
    remover.join().unwrap();
    assert!(!controller_dir.exists(), "a non-live controller is retired");
    assert!(
        !intent_path.exists(),
        "a non-live controller's intent is removed"
    );
}

#[test]
fn a_controller_of_another_host_is_never_adopted_or_retired() {
    let temp = tempdir::TempDir::new("adopt-foreign-host").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let foreign = fixture_controller(
        &root,
        8,
        &target,
        "nqn.2026-01.test:other-host",
        [3; 16],
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(
        foreign.exists(),
        "a controller of another host identity is not ours to retire"
    );
    assert!(
        !intent_path.exists(),
        "an intent with no matching controller is stale and removed"
    );
}

#[test]
fn a_crash_after_reconcile_leaves_the_adoptable_controller_and_intent() {
    let temp = tempdir::TempDir::new("adopt-crash").unwrap();
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let (registry, root) = adoption_registry(temp.path());
    let controller_dir = fixture_controller(
        &root,
        9,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    // Simulate a crash between reconcile and the pool's connect: no adoption
    // record is kept in memory, only the controller and its durable intent.
    drop(registry);
    let registry = LiveConnectionRegistry::open_at(
        &temp.path().join("registry"),
        &root,
        &temp.path().join("no-udev-queue"),
        RegistryMode::Adopt,
        KEEP_ALIVE_TMO_SECS,
    )
    .unwrap();
    assert!(
        controller_dir.exists(),
        "the pre-crash controller survives the first reconcile"
    );
    assert!(intent_path.exists(), "the pre-crash intent remains durable");
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut controller = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("the recovered state is still adoptable");
    assert_eq!(controller.instance(), 9);
    let remover = remove_controller_when_deleted(controller_dir);
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(
        !intent_path.exists(),
        "the recovered adoption removes its intent at disconnect"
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
fn single_path_stale_controller_still_fail_stops_on_ealready() {
    let temp = tempdir::TempDir::new("adopt-ealready-p1").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let stale = fixture_controller(
        &root,
        1,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    registry.fail_next_connect_ealready();
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match registry.connect(
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        LiveNamespaceAccess::ReadShared,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("a stale live controller must fail stop at P=1"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(
        error.to_string().contains("unowned NVMe controller"),
        "the fail-stop names the unowned identity: {error}"
    );
    assert!(stale.exists(), "the stale controller is not adopted");
    assert!(
        !registry.has_intent(&target.nqn, ADOPT_HOST, 0).unwrap(),
        "the failed connect removes its path intent"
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

#[test]
fn changed_endpoint_declines_adoption_and_still_retires_the_controller() {
    let temp = tempdir::TempDir::new("adopt-endpoint").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        4,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(controller_dir.exists());
    let mut moved = target.clone();
    moved.service = 4421;
    let remover = remove_controller_when_deleted(controller_dir.clone());
    let deadline = Instant::now() + PROGRESS_CAP;
    assert!(
        registry
            .try_adopt_controller(&moved, ADOPT_HOST, ADOPT_HOST_ID, deadline)
            .unwrap()
            .is_none(),
        "a changed endpoint must not adopt the old controller"
    );
    remover.join().unwrap();
    assert!(
        !controller_dir.exists(),
        "the declined controller is retired with the intent's own endpoint"
    );
    assert!(!intent_path.exists());
}

/// The CI cell's teardown wrote `delete_controller` through a pinned directory
/// descriptor after the kernel had already stopped the controller, and the
/// store returned `EACCES`. That is a teardown already accepted, not a failure:
/// the state machine confirms the removal instead of reporting the store.
#[test]
fn retirement_accepts_a_refused_delete_once_the_controller_is_not_live() {
    let temp = tempdir::TempDir::new("controller-retire-eacces").unwrap();
    let path = temp.path().join("controller");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("state"), "deleting\n").unwrap();
    let metadata = std::fs::metadata(&path).unwrap();
    let mut state = DeletionState::NotStarted;
    retire_controller(
        &mut state,
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + PROGRESS_CAP,
        || Ok(()),
        || {
            // The kernel refuses the store and finishes the teardown.
            std::fs::remove_dir_all(&path).unwrap();
            Err(io::Error::from_raw_os_error(libc::EACCES))
        },
    )
    .unwrap();
    assert_eq!(state, DeletionState::Gone);
    assert!(!path.exists());
}

/// A refused store on a controller that is still live is a real permission
/// failure and must keep its error.
#[test]
fn retirement_keeps_a_refused_delete_of_a_live_controller() {
    let temp = tempdir::TempDir::new("controller-retire-live-eacces").unwrap();
    let path = temp.path().join("controller");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("state"), "live\n").unwrap();
    let metadata = std::fs::metadata(&path).unwrap();
    let mut state = DeletionState::NotStarted;
    let error = retire_controller(
        &mut state,
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + PROGRESS_CAP,
        || Ok(()),
        || Err(io::Error::from_raw_os_error(libc::EACCES)),
    )
    .expect_err("a live controller refuses the store for another reason");
    assert_eq!(error.raw_os_error(), Some(libc::EACCES));
    assert_eq!(state, DeletionState::Uncertain);
}

/// A deleting controller whose removal does not confirm within the deadline
/// keeps uncertainty instead of reporting the refused store.
#[test]
fn retirement_observes_a_deleting_controller_until_its_deadline() {
    let temp = tempdir::TempDir::new("controller-retire-deleting").unwrap();
    let path = temp.path().join("controller");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("state"), "deleting\n").unwrap();
    let metadata = std::fs::metadata(&path).unwrap();
    let mut state = DeletionState::NotStarted;
    let error = retire_controller(
        &mut state,
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + EXPECTED_TIMEOUT,
        || Ok(()),
        || Err(io::Error::from_raw_os_error(libc::EACCES)),
    )
    .expect_err("the removal never confirms");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(state, DeletionState::Uncertain);
}

/// The resolver's own identity check reports a vanished or replaced controller
/// as the typed lost cause, so a reconnect classifies it like an EIO.
#[test]
fn resolver_verify_types_a_vanished_or_replaced_controller_as_lost() {
    let temp = tempdir::TempDir::new("resolver-verify-lost").unwrap();
    let controllers = temp.path().join("controllers");
    let controller = controllers.join("nvme7");
    std::fs::create_dir_all(&controller).unwrap();
    let target = LiveConnectTarget {
        path: 0,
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
    let directory = File::open(&controller).unwrap();
    let metadata = directory.metadata().unwrap();
    let write = |hostnqn: &str| {
        std::fs::write(controller.join("subsysnqn"), "nqn.2026-01.test:sub\n").unwrap();
        std::fs::write(controller.join("transport"), "tcp\n").unwrap();
        std::fs::write(controller.join("hostnqn"), format!("{hostnqn}\n")).unwrap();
        std::fs::write(
            controller.join("hostid"),
            "02020202-0202-0202-0202-020202020202\n",
        )
        .unwrap();
        std::fs::write(
            controller.join("address"),
            "traddr=127.0.0.1,trsvcid=4420\n",
        )
        .unwrap();
    };
    write(host_nqn);
    let resolver = LiveNamespaceResolver {
        target: target.clone(),
        host_nqn: host_nqn.into(),
        host_id,
        name: "nvme7".into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root: controllers.clone(),
        block_root: PathBuf::from("/sys/class/block"),
        udev_queue: temp.path().join("no-udev-queue"),
        namespace_watch: None,
        #[cfg(test)]
        test_binding_file: None,
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
    };
    resolver.verify().expect("the matching controller verifies");
    // A live controller with another host identity is a real mismatch.
    write("nqn.2026-01.test:other");
    let error = resolver
        .verify()
        .expect_err("another host identity is fatal");
    assert!(!crate::distributed::nvmeof::live_namespace::controller_lost(&error));
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    // The same name resolving to a replacement object is the lost cause.
    std::fs::remove_dir_all(&controller).unwrap();
    std::fs::create_dir_all(&controller).unwrap();
    let error = resolver
        .verify()
        .expect_err("a replacement object cannot be the pinned controller");
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a replaced controller is lost: {error}"
    );
    // A vanished name is lost as well.
    std::fs::remove_dir_all(&controller).unwrap();
    let error = resolver
        .verify()
        .expect_err("a vanished controller is lost");
    assert!(crate::distributed::nvmeof::live_namespace::controller_lost(
        &error
    ));
}

/// A controller the kernel still connects is not ready: the resolver waits
/// within its deadline instead of binding the disk or failing it as lost. An
/// identity mismatch stays fatal.
#[test]
fn resolver_waits_for_a_connecting_controller_and_keeps_identity_fatal() {
    let temp = tempdir::TempDir::new("resolver-wait-live").unwrap();
    let controllers = temp.path().join("controllers");
    let controller = controllers.join("nvme7");
    std::fs::create_dir_all(&controller).unwrap();
    let target = LiveConnectTarget {
        path: 0,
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
    let write = |state: &str| {
        std::fs::write(controller.join("subsysnqn"), "nqn.2026-01.test:sub\n").unwrap();
        std::fs::write(controller.join("transport"), "tcp\n").unwrap();
        std::fs::write(controller.join("hostnqn"), format!("{host_nqn}\n")).unwrap();
        std::fs::write(
            controller.join("hostid"),
            "02020202-0202-0202-0202-020202020202\n",
        )
        .unwrap();
        std::fs::write(
            controller.join("address"),
            "traddr=127.0.0.1,trsvcid=4420\n",
        )
        .unwrap();
        std::fs::write(controller.join("state"), format!("{state}\n")).unwrap();
    };
    write("connecting");
    let directory = File::open(&controller).unwrap();
    let metadata = directory.metadata().unwrap();
    let resolver = LiveNamespaceResolver {
        target: target.clone(),
        host_nqn: host_nqn.into(),
        host_id,
        name: "nvme7".into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root: controllers.clone(),
        block_root: PathBuf::from("/sys/class/block"),
        udev_queue: temp.path().join("no-udev-queue"),
        namespace_watch: None,
        #[cfg(test)]
        test_binding_file: None,
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
    };
    // The bounded wait ends at its own deadline and never reports a loss.
    let error = resolver
        .wait_live(Instant::now() + EXPECTED_TIMEOUT)
        .expect_err("a controller the kernel still connects is not ready");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "readiness waits out the deadline; it does not fail as lost: {error}"
    );
    // The same controller becomes ready when the kernel turns it live.
    write("live");
    resolver
        .wait_live(Instant::now() + PROGRESS_CAP)
        .expect("a live controller is ready");
    // A different subsystem identity is a real mismatch, even when live.
    std::fs::write(controller.join("subsysnqn"), "nqn.2026-01.test:other\n").unwrap();
    let error = resolver
        .wait_live(Instant::now() + PROGRESS_CAP)
        .expect_err("a changed subsystem identity is fatal");
    assert_eq!(
        error.kind(),
        io::ErrorKind::InvalidData,
        "the mismatch keeps its fatal class: {error}"
    );
    assert!(
        !crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a live controller with another subsystem is not a lost controller: {error}"
    );
}

/// The keep-alive never outlasts the resume budget it was chosen for.
#[test]
fn keep_alive_fits_the_configured_resume_budget() {
    assert_eq!(super::keep_alive_tmo(50), 1);
    assert_eq!(super::keep_alive_tmo(1_000), 2);
    assert_eq!(super::keep_alive_tmo(2_000), 4);
    assert_eq!(super::keep_alive_tmo(2_500), 5);
    assert_eq!(super::keep_alive_tmo(30_000), 5);
    let target: LiveConnectTarget = serde_json::from_value(serde_json::json!({
        "nqn": "nqn.2026-01.test:wal", "uuid": vec![1; 16], "nsid": 1,
        "bytes": 4096, "block_size": 4096, "address": "127.0.0.1",
        "service": 4420, "transport": "tcp"
    }))
    .unwrap();
    let options = connect_options(
        &target,
        "nqn.2026-01.test:host",
        [2; 16],
        super::keep_alive_tmo(1_000),
    );
    assert!(
        options.contains("keep_alive_tmo=2"),
        "the derived keep-alive reaches the connect options: {options}"
    );
}

/// The delete keep-alive covers namespace removal with margin and stays in
/// the NVMe KATO range. nvmet can expire as early as 0.5 x kato, so the
/// formula uses 2 x 1.5 x namespaces x 60 ms.
#[test]
fn delete_keep_alive_covers_namespace_removal_and_caps() {
    assert_eq!(
        super::delete_keep_alive_tmo(0),
        60,
        "an empty controller still gets the 60 s minimum"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(221),
        60,
        "W2's 221 namespaces need 40 s, clamped to the 60 s minimum"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(400),
        72,
        "400 namespaces need 72 s at 180 ms per namespace"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(600),
        108,
        "600 namespaces need 108 s at 180 ms per namespace"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(601),
        109,
        "601 namespaces need 109 s after rounding up"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(1_024),
        185,
        "the 1024-namespace cap needs 185 s at 180 ms per namespace"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(2_550),
        255,
        "the delete keep-alive is capped at 255 s"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(u32::MAX),
        255,
        "a huge namespace count saturates at the 255 s cap"
    );
}

/// Empty controllers skip the raise; a failed namespace count uses the
/// maximum KATO.
#[test]
fn delete_keep_alive_skips_empty_and_uses_max_on_count_error() {
    assert_eq!(
        super::delete_keep_alive_for(Some(0), false),
        None,
        "an empty controller must not raise the target keep-alive"
    );
    assert_eq!(
        super::delete_keep_alive_for(None, false),
        Some(255),
        "a failed namespace count must use the maximum KATO"
    );
    assert_eq!(
        super::delete_keep_alive_for(Some(400), false),
        Some(72),
        "400 namespaces use the computed 72 s KATO"
    );
}

/// A live controller eviction raises KATO and extends the delete deadline;
/// a lost controller does neither.
#[test]
fn live_eviction_raises_and_extends_but_lost_does_neither() {
    let now = Instant::now();
    let deadline = now + Duration::from_secs(30);
    assert_eq!(
        super::delete_keep_alive_for(Some(400), false),
        Some(72),
        "a live eviction raises the computed KATO"
    );
    assert!(
        super::delete_deadline_for(deadline, now, Some(400), false) > deadline,
        "a live eviction extends the delete deadline"
    );
    assert_eq!(
        super::delete_keep_alive_for(Some(400), true),
        None,
        "a lost controller skips the raise"
    );
    assert_eq!(
        super::delete_deadline_for(deadline, now, Some(400), true),
        deadline,
        "a lost controller keeps the caller deadline"
    );
    assert_eq!(
        super::delete_deadline_for(deadline, now, Some(0), false),
        deadline,
        "an empty controller keeps the caller deadline"
    );
    assert_eq!(
        super::delete_deadline_for(deadline, now, None, false),
        now + Duration::from_secs(255),
        "a failed namespace count uses the maximum deadline"
    );
}

/// The admin passthrough command must match `struct nvme_passthru_cmd` from
/// the kernel UAPI, because the ioctl reads it as that C layout.
#[test]
fn nvme_admin_command_matches_kernel_passthru_layout() {
    use std::mem::{offset_of, size_of};
    assert_eq!(
        size_of::<super::NvmeAdminCommand>(),
        72,
        "nvme_passthru_cmd is 72 bytes on Linux"
    );
    assert_eq!(offset_of!(super::NvmeAdminCommand, opcode), 0);
    assert_eq!(offset_of!(super::NvmeAdminCommand, nsid), 4);
    assert_eq!(offset_of!(super::NvmeAdminCommand, addr), 24);
    assert_eq!(offset_of!(super::NvmeAdminCommand, cdw10), 40);
    assert_eq!(offset_of!(super::NvmeAdminCommand, cdw11), 44);
    assert_eq!(offset_of!(super::NvmeAdminCommand, timeout_ms), 64);
    assert_eq!(offset_of!(super::NvmeAdminCommand, result), 68);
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

impl super::sysfs::NamespaceWatch for TestNamespaceWatch {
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
            return Err(super::sysfs::namespace_appear_timeout());
        }
        Ok(())
    }
}

fn namespace_resolver_fixture(
    temp: &tempdir::TempDir,
    name: &str,
    namespace_watch: Option<super::sysfs::NamespaceWatchFactory>,
) -> (LiveNamespaceResolver, PathBuf, PathBuf) {
    let controllers = temp.path().join("controllers");
    let controller = controllers.join("nvme7");
    std::fs::create_dir_all(&controller).unwrap();
    let block_root = temp.path().join("block");
    std::fs::create_dir_all(&block_root).unwrap();
    let target = LiveConnectTarget {
        path: 0,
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
        namespace_watch,
        #[cfg(test)]
        test_binding_file: None,
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
    };
    (resolver, controllers, block_root)
}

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
    let deadline = Instant::now() + Duration::from_secs(5);
    let watch_ref: &mut dyn NamespaceWatch = &mut watch;
    let (path, dev) = resolver
        .wait_for_namespace_disk(1, [1; 16], deadline, Some(watch_ref))
        .expect("a late namespace event resolves within the operation deadline");
    helper.join().unwrap();
    assert_eq!(path, PathBuf::from("/dev/nvme7n1"));
    assert_eq!(dev, "259:7");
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
    resolver.test_binding_file = Some(test_binding.clone());
    let before = namespace_watch_degraded_total();
    let deadline = Instant::now() + Duration::from_secs(1);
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
    let factory: super::sysfs::NamespaceWatchFactory = Arc::new(move || {
        Ok(Box::new(TestNamespaceWatch {
            events: events_for_factory.clone(),
            waiting: Some(waiting_for_factory.clone()),
        }) as Box<dyn super::sysfs::NamespaceWatch>)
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
    let deadline = Instant::now() + Duration::from_secs(2);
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
            .wait_live(Instant::now() + EXPECTED_TIMEOUT)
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
    let factory: super::sysfs::NamespaceWatchFactory = Arc::new(move || {
        Ok(Box::new(TestNamespaceWatch {
            events: events_for_factory.clone(),
            waiting: Some(waiting_for_factory.clone()),
        }) as Box<dyn super::sysfs::NamespaceWatch>)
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
    let start = Instant::now();
    let deadline = start + Duration::from_secs(5);
    let error = resolver
        .resolve_namespace(1, [1; 16], LiveNamespaceAccess::ReadOnly, deadline)
        .expect_err("a deleting controller must fail the namespace wait");
    helper.join().unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "the deleting controller must end the wait well before the 5 s deadline: {:?}",
        start.elapsed()
    );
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
    let factory: super::sysfs::NamespaceWatchFactory =
        Arc::new(|| -> io::Result<Box<dyn super::sysfs::NamespaceWatch>> {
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
    let start = Instant::now();
    let deadline = start + Duration::from_secs(5);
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
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "the deleting controller must end the degraded wait well before the 5 s deadline: {:?}",
        start.elapsed()
    );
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
    assert!(super::sysfs::uevent_relevant(namespace_add, "nvme7"));
    let controller_remove = b"remove@/devices/virtual/nvme-fabrics/ctl/nvme7\0ACTION=remove\0SUBSYSTEM=nvme\0DEVNAME=nvme7\0";
    assert!(super::sysfs::uevent_relevant(controller_remove, "nvme7"));
    let controller_state_change =
        b"change@/devices/virtual/nvme-fabrics/ctl/nvme7\0ACTION=change\0SUBSYSTEM=nvme\0DEVNAME=nvme7\0";
    assert!(super::sysfs::uevent_relevant(
        controller_state_change,
        "nvme7"
    ));
    let unrelated =
        b"change@/devices/virtual/block/loop0\0ACTION=change\0SUBSYSTEM=block\0DEVNAME=loop0\0";
    assert!(
        super::sysfs::uevent_relevant(unrelated, "nvme7"),
        "a block change wakes and re-verifies/rescans the controller"
    );
    let headroom = b"change@/devices/virtual/misc/headroom\0ACTION=change\0SUBSYSTEM=misc\0";
    assert!(!super::sysfs::uevent_relevant(headroom, "nvme7"));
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
        path: 0,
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
        namespace_watch: None,
        #[cfg(test)]
        test_binding_file: None,
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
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
        path: 0,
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
        namespace_watch: None,
        #[cfg(test)]
        test_binding_file: None,
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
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
