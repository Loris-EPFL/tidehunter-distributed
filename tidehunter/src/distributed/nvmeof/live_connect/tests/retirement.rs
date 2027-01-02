use super::*;

/// The kernel removes a controller by itself after a link loss: the check
/// before the delete finds it gone, which is what the caller asked for.
#[test]
fn a_controller_that_vanishes_before_the_check_is_retired() {
    let temp = tempdir::TempDir::new("controller-retire-lost").unwrap();
    let path = temp.path().join("controller");
    let metadata = File::create(&path).unwrap().metadata().unwrap();
    let mut state = DeletionState::NotStarted;
    retire_controller(
        &mut state,
        &path,
        metadata.dev(),
        metadata.ino(),
        Instant::now() + PROGRESS_CAP,
        || {
            std::fs::remove_file(&path).unwrap();
            Err(crate::distributed::nvmeof::live_namespace::controller_lost_error())
        },
        || panic!("a vanished controller must not be deleted"),
    )
    .unwrap();
    assert_eq!(state, DeletionState::Gone);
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
