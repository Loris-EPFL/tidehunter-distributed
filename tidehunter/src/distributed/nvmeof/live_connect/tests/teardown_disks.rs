use super::*;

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
    let disks = owned_visible_disks(&block, &ctrl, "nvme9", |_| true).unwrap();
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
