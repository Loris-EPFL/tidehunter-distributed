use super::*;

/// Takes `LOCK_EX` on a namespace disk. A udev worker probing the disk holds
/// `LOCK_SH` until its rules finish, and systemd expects the exclusive locker
/// to wait for it. `flock` has no timeout, so a contended lock waits on a helper
/// thread. A result after the deadline is dropped, which releases the lock; the
/// helper then lives until the holder releases (udev bounds its own events).
pub(super) fn lock_disk(
    disk: File,
    path: &Path,
    controller: &str,
    deadline: Instant,
) -> io::Result<File> {
    match disk.try_lock() {
        Ok(()) => return Ok(disk),
        Err(std::fs::TryLockError::WouldBlock) => {}
        Err(std::fs::TryLockError::Error(error)) => {
            return Err(with_context("lock namespace device", path, error));
        }
    }
    let (tx, rx) = mpsc::sync_channel(0);
    std::thread::Builder::new()
        .name("live-nvme-disk-lock".into())
        .spawn(move || {
            let result = disk.lock().map(|()| disk);
            // Fails only after the caller's deadline; dropping the result unlocks.
            drop(tx.send(result));
        })?;
    match rx.recv_timeout(remaining(deadline)?) {
        Ok(result) => result.map_err(|error| with_context("lock namespace device", path, error)),
        Err(mpsc::RecvTimeoutError::Timeout) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "lock namespace device {} (controller {controller}): another holder kept the disk lock until the deadline",
                path.display()
            ),
        )),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            Err(invalid("namespace disk lock worker failed"))
        }
    }
}

/// A visible disk of the controller at `ctrl`. `head` is true for a native
/// multipath head, whose `device` link names the subsystem rather than the
/// controller. `pathless` is true when the removal leaves this disk without a
/// path: an ordinary disk, or a head whose only path is this controller. A
/// head that keeps another path requeues its I/O instead of failing it, so a
/// teardown without the last path does not need to drain the disk.
pub(super) struct OwnedDisk {
    pub(super) name: String,
    pub(super) sysfs: PathBuf,
    pub(super) head: bool,
    pub(super) pathless: bool,
}

/// Visible namespace disks of the controller at `ctrl` (canonical sysfs path):
/// its own disks and the native multipath heads that link to it. Only names
/// that `wanted` accepts are inspected. Entries that disappear during the scan
/// are skipped.
pub(super) fn owned_visible_disks(
    block_root: &Path,
    ctrl: &Path,
    controller: &str,
    wanted: impl Fn(&str) -> bool,
) -> io::Result<Vec<OwnedDisk>> {
    let mut disks = Vec::new();
    for entry in std::fs::read_dir(block_root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !namespace_name(name) || !wanted(name) {
            continue;
        }
        let p = entry.path();
        let parent_path = p.join("device");
        let parent = match std::fs::canonicalize(&parent_path) {
            Ok(parent) => parent,
            Err(error) if vanished(&error) => continue,
            Err(error) => {
                return Err(with_context(
                    "resolve namespace parent",
                    &parent_path,
                    error,
                ));
            }
        };
        let (head, pathless) = if parent == ctrl {
            (false, true)
        } else {
            // A native multipath head belongs to the subsystem, not to this
            // controller. The kernel also links every controller of that
            // subsystem into the subsystem directory, so a link named after
            // this controller proves membership of the subsystem, not a path
            // of this disk. Only the head's `multipath` directory lists its
            // paths; without that directory (pre-6.15) the kernel exposes no
            // path information, so the drain stays conservative.
            let linked = parent.join(controller);
            match std::fs::canonicalize(&linked) {
                Ok(path) => {
                    if path != ctrl {
                        continue;
                    }
                    match multipath_paths(&p, ctrl)? {
                        MultipathPaths::Unknown => (true, true),
                        MultipathPaths::Absent => continue,
                        MultipathPaths::Owned { pathless } => (true, pathless),
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    match multipath_paths(&p, ctrl)? {
                        MultipathPaths::Unknown | MultipathPaths::Absent => continue,
                        MultipathPaths::Owned { pathless } => (true, pathless),
                    }
                }
                Err(error) => {
                    return Err(with_context("resolve namespace controller", &linked, error));
                }
            }
        };
        let visible = match namespace_visible(&p) {
            Ok(visible) => visible,
            Err(error) if vanished(&error) => continue,
            Err(error) => return Err(with_context("read namespace visibility", &p, error)),
        };
        if visible {
            disks.push(OwnedDisk {
                name: name.to_owned(),
                sysfs: p,
                head,
                pathless,
            });
        }
    }
    Ok(disks)
}

/// Path information of a native multipath head, from its `multipath`
/// directory. The kernel exposes that directory from 6.15; a pre-6.15 kernel
/// has none, so the only evidence of membership is the subsystem link.
pub(super) enum MultipathPaths {
    /// No path information: the disk has no `multipath` directory (pre-6.15),
    /// or the directory exists but lists no path yet. The kernel adds the
    /// head before it links its paths, so an empty directory is a head whose
    /// links have not appeared.
    Unknown,
    /// The head has paths, but none on this controller.
    Absent,
    /// The head has a path on this controller; `pathless` is true when it is
    /// the only one.
    Owned { pathless: bool },
}

/// Reads the paths of the visible disk at `disk`. Each entry of its
/// `multipath` directory is a hidden per-path disk, and each path disk's
/// `device` link names its controller. An empty directory, or one whose
/// entries all vanished, carries no path information yet.
pub(super) fn multipath_paths(disk: &Path, ctrl: &Path) -> io::Result<MultipathPaths> {
    let paths = disk.join("multipath");
    let entries = match std::fs::read_dir(&paths) {
        Ok(entries) => entries,
        Err(error) if vanished(&error) => return Ok(MultipathPaths::Unknown),
        Err(error) => return Err(with_context("read namespace paths", &paths, error)),
    };
    let mut owned = false;
    let mut other = false;
    for entry in entries {
        let entry = entry.map_err(|error| with_context("read namespace path", &paths, error))?;
        let device = entry.path().join("device");
        match std::fs::canonicalize(&device) {
            Ok(device) if device == ctrl => owned = true,
            Ok(_) => other = true,
            Err(error) if vanished(&error) => {}
            Err(error) => {
                return Err(with_context(
                    "resolve namespace path controller",
                    &device,
                    error,
                ));
            }
        }
    }
    if owned {
        Ok(MultipathPaths::Owned { pathless: !other })
    } else if other {
        Ok(MultipathPaths::Absent)
    } else {
        Ok(MultipathPaths::Unknown)
    }
}

/// Waits for systemd-udevd to drain its queue at `queue`. A host without udev
/// has no queue file and needs no wait. This runs before the teardown disk
/// locks, so a probe that is already reading can finish instead of losing its
/// paths. Production passes `/run/udev/queue`; the path is injectable so a
/// fixture teardown never waits on the host's queue.
pub(super) fn wait_for_udev_idle_at(queue: &Path, deadline: Instant) -> io::Result<()> {
    loop {
        match std::fs::symlink_metadata(queue) {
            Err(error) if vanished(&error) => return Ok(()),
            Err(error) => return Err(with_context("inspect udev queue", queue, error)),
            Ok(_) => {}
        }
        std::thread::sleep(remaining(deadline)?.min(Duration::from_millis(20)));
    }
}

/// The cap for the deferred partition scan wait. A disk whose `partscan`
/// never becomes 1 (a kernel without the attribute, or a disk type that does
/// not scan) must not fail teardown; the wait stops at the cap like the
/// namespace appear wait.
pub(super) const PARTSCAN_WAIT_CAP: Duration = Duration::from_secs(2);

/// Waits until the kernel has entered the deferred partition scan of a
/// multipath head. The kernel adds the head with `GD_SUPPRESS_PART_SCAN` set
/// and runs the scan from work queued after the add; the work clears that bit
/// before it takes `open_mutex` and scans. `partscan` reads 0 while the bit is
/// set and 1 after. A missing attribute is a kernel that does not expose the
/// state, and the wait is capped, so this never turns teardown into a failure
/// by itself.
pub(super) fn wait_for_partscan(sysfs: &Path, deadline: Instant) -> io::Result<()> {
    let path = sysfs.join("partscan");
    let cap = deadline.min(Instant::now() + PARTSCAN_WAIT_CAP);
    loop {
        match std::fs::read_to_string(&path) {
            Ok(text) => match text.trim() {
                "1" => return Ok(()),
                "0" => {}
                _ => {
                    return Err(with_context(
                        "read namespace partscan",
                        &path,
                        invalid("invalid namespace partscan state"),
                    ));
                }
            },
            Err(error) if vanished(&error) => return Ok(()),
            Err(error) => return Err(with_context("read namespace partscan", &path, error)),
        }
        let now = Instant::now();
        if now >= cap {
            return Ok(());
        }
        std::thread::sleep((cap - now).min(Duration::from_millis(20)));
    }
}

/// Waits until the disk at `sysfs` reports no buffered I/O in flight. A
/// multipath head has a bio-based queue, so its counter covers a bio from
/// submission, including one not yet dispatched to a path; an in-driver
/// mq queue covers requests the driver has started. A zero sample is not a
/// completion barrier for the head's deferred partition scan: the scan reads
/// one sector per bio and the counter returns to zero between two reads.
/// `lock_controller_disks` therefore waits for the scan work to enter and
/// reopens the block device before this drain; that drain covers the
/// readahead and probe reads that outlive the scan.
pub(super) fn wait_for_inflight_idle(sysfs: &Path, deadline: Instant) -> io::Result<()> {
    let path = sysfs.join("inflight");
    loop {
        match std::fs::read_to_string(&path) {
            Ok(text) => {
                let mut counts = text.split_whitespace();
                let read = counts.next().and_then(|value| value.parse::<u64>().ok());
                let write = counts.next().and_then(|value| value.parse::<u64>().ok());
                if counts.next().is_some() || read.is_none() || write.is_none() {
                    return Err(with_context(
                        "read namespace inflight",
                        &path,
                        invalid("invalid namespace inflight counters"),
                    ));
                }
                if read == Some(0) && write == Some(0) {
                    return Ok(());
                }
            }
            Err(error) if vanished(&error) => {
                // A removed disk entry cannot carry a read; an attribute that
                // the kernel has not exposed yet must not be read as idle.
                if std::fs::metadata(sysfs).is_err() {
                    return Ok(());
                }
            }
            Err(error) => {
                return Err(with_context("read namespace inflight", &path, error));
            }
        }
        let delay = remaining(deadline)
            .map_err(|error| with_context("wait for namespace inflight to drain", &path, error))?;
        std::thread::sleep(delay.min(Duration::from_millis(20)));
    }
}

/// Opens the namespace node for teardown. `owned_visible_disks` can name a
/// disk before its `/dev` entry exists or is openable; skipping the lock then
/// is what lets an initial scan race the removal. The wait is bounded, and it
/// stops as soon as the sysfs entry vanishes or names another device, because
/// no path of this controller is left to quiesce.
pub(super) fn open_disk_for_teardown(
    path: &Path,
    sysfs: &Path,
    dev: &str,
    deadline: Instant,
) -> io::Result<Option<File>> {
    loop {
        match File::open(path) {
            Ok(disk) => {
                // A node that names another device has been reused, so it
                // cannot lock this disk; the kernel's device number is the
                // identity, not the path.
                if sys::device_number(disk.metadata()?.rdev()) != dev {
                    return Ok(None);
                }
                return Ok(Some(disk));
            }
            Err(error) if vanished(&error) || error.raw_os_error() == Some(libc::ENXIO) => {
                match scan_attribute(&sysfs.join("dev"))? {
                    Some(current) if current == dev => {}
                    _ => return Ok(None),
                }
            }
            Err(error) => {
                return Err(with_context(
                    "open namespace device for teardown",
                    path,
                    error,
                ));
            }
        }
        let delay = remaining(deadline)
            .map_err(|error| with_context("wait for namespace device", path, error))?;
        std::thread::sleep(delay.min(Duration::from_millis(20)));
    }
}

/// Takes BSD `LOCK_EX` on every visible namespace disk of a controller before
/// it is deleted. systemd-udevd watches NVMe disks: after any close of a
/// descriptor opened for writing it runs `BLKRRPART` under `LOCK_EX|LOCK_NB`,
/// and its workers probe under `LOCK_SH|LOCK_NB`
/// (<https://systemd.io/BLOCK_DEVICE_LOCKING>). A partition scan whose reads
/// follow the removal of the last path fails with kernel I/O errors. Holding
/// the lock makes udev skip later rescans, and waiting for it lets a rescan
/// already running finish first. Descriptors are read-only, so their close
/// never triggers a rescan. A node that vanished, or that now names another
/// device, belongs to a disk already deleted. Locks are taken in device-number
/// order, so two teardowns sharing a multipath head cannot wait on each other.
///
/// After each lock is taken, a pathless disk must be quiescent. A pathless
/// multipath head owns the other reader: the kernel runs its first partition
/// scan from work queued after the head appears. The wait for `partscan`
/// shows that work has entered, and reopening the node takes
/// `disk->open_mutex`, so a scan already inside `bdev_disk_changed` has
/// finished. One window remains: a worker that cleared the suppression bit
/// but has not yet taken `open_mutex` can begin its scan after the reopen
/// returns. The kernel takes no `flock` for that work, exposes no completion
/// of the scan, and its reads are one sector per bio, so neither the reopen
/// nor a zero in-flight sample proves it finished. A scan that starts after
/// the last path leaves `head->list` and before `del_gendisk(head->disk)`
/// reads with no path and logs "no available path". The 200x root proof
/// requires zero such lines and zero "Buffer I/O error" lines over its run.
/// The lock errors name `controller`; the sysfs and open errors name the
/// check and the path.
pub(super) fn lock_controller_disks(
    block_root: &Path,
    dev_root: &Path,
    ctrl: &Path,
    controller: &str,
    deadline: Instant,
) -> io::Result<Vec<File>> {
    let mut opened = Vec::new();
    for disk in owned_visible_disks(block_root, ctrl, controller, |_| true)? {
        let Some(dev) = scan_attribute(&disk.sysfs.join("dev"))? else {
            continue;
        };
        let path = dev_root.join(&disk.name);
        let Some(file) = open_disk_for_teardown(&path, &disk.sysfs, &dev, deadline)? else {
            continue;
        };
        let rdev = file.metadata()?.rdev();
        opened.push((rdev, disk, dev, file));
    }
    opened.sort_unstable_by_key(|(rdev, ..)| *rdev);
    opened
        .into_iter()
        .map(|(_, disk, dev, file)| {
            let path = dev_root.join(&disk.name);
            let locked = lock_disk(file, &path, controller, deadline)?;
            if disk.pathless {
                if disk.head {
                    wait_for_partscan(&disk.sysfs, deadline)?;
                    // bdev_open takes disk->open_mutex around
                    // bdev_disk_changed, so this open waits for a scan that
                    // has already started. A read-only close triggers no
                    // rescan, so the descriptor can go before the drain.
                    if open_disk_for_teardown(&path, &disk.sysfs, &dev, deadline)?.is_none() {
                        // The node now names another device, so the disk this
                        // lock covers is gone and has nothing left to drain.
                        return Ok(locked);
                    }
                }
                wait_for_inflight_idle(&disk.sysfs, deadline)?;
            }
            Ok(locked)
        })
        .collect()
}

/// Teardown order: lock the namespace disks, delete, and release the locks only
/// once deletion is confirmed. Locks are taken only before a delete is issued;
/// if locking fails no delete is issued, so the caller keeps its intent. An
/// unconfirmed deletion keeps the locks for the next attempt.
pub(super) fn retire_locked(
    locks: &mut Vec<File>,
    delete_not_issued: bool,
    lock: impl FnOnce() -> io::Result<Vec<File>>,
    retire: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    if delete_not_issued && locks.is_empty() {
        *locks = lock()?;
    }
    retire()?;
    locks.clear();
    Ok(())
}

pub(super) fn namespace_visible(path: &Path) -> io::Result<bool> {
    match attr(&path.join("hidden"))?.as_str() {
        "0" => Ok(true),
        "1" => Ok(false),
        _ => Err(invalid("invalid namespace hidden state")),
    }
}
