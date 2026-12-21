use super::*;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

static NAMESPACE_WATCH_DEGRADED: AtomicU64 = AtomicU64::new(0);
static NAMESPACE_WATCH_DEGRADED_LOGGED: AtomicBool = AtomicBool::new(false);

pub(crate) fn namespace_watch_degraded_total() -> u64 {
    NAMESPACE_WATCH_DEGRADED.load(Ordering::Relaxed)
}

/// Count one resolution that entered the degraded rescan mode and log the
/// transition once per process.
pub(super) fn note_namespace_watch_degraded(reason: &str) {
    NAMESPACE_WATCH_DEGRADED.fetch_add(1, Ordering::Relaxed);
    if !NAMESPACE_WATCH_DEGRADED_LOGGED.swap(true, Ordering::AcqRel) {
        eprintln!("live namespace watch degraded to sysfs rescans: {reason}");
    }
}

/// CPUs serving each hardware queue, in numeric queue-index order.
/// Native multipath heads have no `mq`: use the first per-path disk in sorted
/// path-name order. All archive paths share the same hctx CPU map, so the
/// first path is representative.
pub(crate) fn queue_cpus(namespace_device: &Path) -> io::Result<Vec<Vec<usize>>> {
    let device = std::fs::canonicalize(namespace_device)
        .map_err(|error| with_context("resolve namespace", namespace_device, error))?;
    queue_cpus_at(Path::new("/sys/block"), &device)
}

pub(super) fn queue_cpus_at(
    block_root: &Path,
    namespace_device: &Path,
) -> io::Result<Vec<Vec<usize>>> {
    let name = namespace_device.file_name().ok_or_else(|| {
        with_context(
            "namespace device name",
            namespace_device,
            invalid("missing device name"),
        )
    })?;
    let mut path = block_root.join(name).join("mq");
    let entries = match std::fs::read_dir(&path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let multipath = block_root.join(name).join("multipath");
            let paths = std::fs::read_dir(&multipath)
                .map_err(|error| with_context("read namespace paths", &multipath, error))?;
            let mut first: Option<PathBuf> = None;
            for entry in paths {
                let entry = entry
                    .map_err(|error| with_context("read namespace path", &multipath, error))?;
                let candidate = entry.path();
                if first.as_ref().is_none_or(|path| candidate < *path) {
                    first = Some(candidate);
                }
            }
            path = first
                .ok_or_else(|| {
                    with_context(
                        "read namespace paths",
                        &multipath,
                        invalid("no namespace paths"),
                    )
                })?
                .join("mq");
            std::fs::read_dir(&path)
                .map_err(|error| with_context("read hardware queues", &path, error))?
        }
        Err(error) => return Err(with_context("read hardware queues", &path, error)),
    };
    let mut queues = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| with_context("read hardware queue", &path, error))?;
        let index = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<usize>().ok())
            .ok_or_else(|| {
                with_context(
                    "hardware queue index",
                    &entry.path(),
                    invalid("invalid index"),
                )
            })?;
        let cpu_path = entry.path().join("cpu_list");
        let list = std::fs::read_to_string(&cpu_path)
            .map_err(|error| with_context("read queue CPUs", &cpu_path, error))?;
        let cpus = parse_cpu_list(&list)
            .map_err(|error| with_context("parse queue CPUs", &cpu_path, error))?;
        queues.push((index, cpus));
    }
    if queues.is_empty() {
        return Err(with_context(
            "read hardware queues",
            &path,
            invalid("no hardware queues"),
        ));
    }
    queues.sort_unstable_by_key(|(index, _)| *index);
    Ok(queues.into_iter().map(|(_, cpus)| cpus).collect())
}

pub(super) fn parse_cpu_list(list: &str) -> io::Result<Vec<usize>> {
    let mut cpus = Vec::new();
    for part in list.trim().split(',') {
        let (start, end) = part.split_once('-').map_or((part, part), |range| range);
        let start = start
            .parse::<usize>()
            .map_err(|_| invalid("invalid CPU index"))?;
        let end = end
            .parse::<usize>()
            .map_err(|_| invalid("invalid CPU index"))?;
        // Bound expansion to the mask supported by pin_current_thread.
        if start > end || end >= sys::affinity_cpu_limit() {
            return Err(invalid("CPU range outside affinity mask"));
        }
        cpus.extend(start..=end);
    }
    cpus.sort_unstable();
    cpus.dedup();
    Ok(cpus)
}

/// Pin only the calling thread. Failure leaves its existing affinity unchanged.
pub(crate) fn pin_current_thread(cpu: usize) -> io::Result<()> {
    sys::set_thread_affinity(cpu)
        .map_err(|error| with_context("set thread affinity", Path::new("/proc/thread-self"), error))
}

/// A sysfs attribute read during controller teardown can return ENODEV, which
/// Rust does not map to NotFound. Keep each call site's existing NotFound
/// semantics for both errors; ENODEV proves no more absence than NotFound does.
pub(super) fn vanished(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(libc::ENODEV)
}

/// Verifies the queue geometry and returns the observed `(queue_count, sqsize)`.
pub(super) fn verify_queue_geometry(
    path: &Path,
    geometry: LiveQueueGeometry,
) -> io::Result<(u32, u32)> {
    geometry.validate().map_err(invalid)?;
    let count_path = path.join("queue_count");
    let size_path = path.join("sqsize");
    let count = attr(&count_path)
        .map_err(|e| with_context("read controller queue count", &count_path, e))?;
    let size =
        attr(&size_path).map_err(|e| with_context("read controller queue size", &size_path, e))?;
    let count = count
        .parse::<u32>()
        .map_err(|_| invalid("invalid controller queue count"))?;
    let size = size
        .parse::<u32>()
        .map_err(|_| invalid("invalid controller queue size"))?;
    // queue_count includes the admin queue; sqsize is zero-based.
    if count != geometry.io_queues + geometry.poll_queues + 1 || size != geometry.queue_size - 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected controller queue geometry: queue_count={count}, sqsize={size}"),
        ));
    }
    Ok((count, size))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DeletionState {
    NotStarted,
    Initiated,
    Uncertain,
    Gone,
}

pub(super) fn original_removed(path: &Path, device: u64, inode: u64) -> io::Result<bool> {
    match std::fs::metadata(path) {
        Ok(meta) => Ok(meta.dev() != device || meta.ino() != inode),
        Err(error) if vanished(&error) => Ok(true),
        Err(error) => Err(with_context("inspect owned controller", path, error)),
    }
}

/// Whether the pinned controller is already retired, or retiring: its sysfs
/// entry vanished or was replaced, or its kernel state is no longer `live`.
///
/// A store to `delete_controller` of a controller the kernel is already
/// deleting reports `EACCES`; that is a teardown in progress, not a permission
/// problem. An unreadable state proves nothing, so the caller keeps its error.
pub(super) fn retired_already(path: &Path, device: u64, inode: u64) -> io::Result<bool> {
    if original_removed(path, device, inode)? {
        return Ok(true);
    }
    match attr(&path.join("state")) {
        Ok(state) => Ok(state != "live"),
        // The entry exists but lost its attributes, which a removed kobject
        // leaves behind through an open directory descriptor.
        Err(error) if vanished(&error) => Ok(true),
        Err(error) => Err(with_context("read controller state", path, error)),
    }
}

pub(super) fn wait_for_original_removal(
    path: &Path,
    device: u64,
    inode: u64,
    deadline: Instant,
) -> io::Result<()> {
    loop {
        if original_removed(path, device, inode)? {
            return Ok(());
        }
        std::thread::sleep(remaining(deadline)?.min(Duration::from_millis(20)));
    }
}

/// The pinned device and inode of a controller sysfs directory.
#[derive(Clone, Copy)]
pub(super) struct PinnedIdentity {
    pub(super) device: u64,
    pub(super) inode: u64,
}

#[cfg(test)]
pub(super) fn retire_controller(
    state: &mut DeletionState,
    controller_path: &Path,
    device: u64,
    inode: u64,
    deadline: Instant,
    verify: impl FnOnce() -> io::Result<()>,
    delete: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    retire_controller_with_before_delete(
        state,
        controller_path,
        PinnedIdentity { device, inode },
        deadline,
        verify,
        || Ok(()),
        delete,
    )
}

/// Retires a controller after running `before_delete` once, immediately before
/// the delete store. `before_delete` is best-effort: its error is logged and
/// cannot prevent the delete from running.
pub(super) fn retire_controller_with_before_delete(
    state: &mut DeletionState,
    controller_path: &Path,
    identity: PinnedIdentity,
    deadline: Instant,
    verify: impl FnOnce() -> io::Result<()>,
    before_delete: impl FnOnce() -> io::Result<()>,
    delete: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    if *state == DeletionState::Gone {
        return Ok(());
    }
    if *state == DeletionState::NotStarted {
        remaining(deadline)?;
        // The pinned old inode cannot become a replacement.
        if original_removed(controller_path, identity.device, identity.inode)? {
            *state = DeletionState::Gone;
            return Ok(());
        }
        match verify() {
            Ok(()) => {
                // Never issue a second store, even when the first returns an error.
                *state = DeletionState::Uncertain;
                if let Err(error) = before_delete() {
                    eprintln!("pre-delete step failed; proceeding with delete: {error}");
                }
                match delete() {
                    Ok(()) => *state = DeletionState::Initiated,
                    Err(error) if vanished(&error) => {}
                    Err(error)
                        if error.kind() == io::ErrorKind::PermissionDenied
                            && retired_already(
                                controller_path,
                                identity.device,
                                identity.inode,
                            )? =>
                    {
                        // The kernel already accepted this controller's
                        // teardown, so the attribute store is refused. Confirm
                        // the removal below instead of reporting a failure.
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(error) if vanished(&error) => {
                *state = DeletionState::Uncertain;
            }
            Err(error)
                if error.kind() == io::ErrorKind::InvalidData
                    && retired_already(controller_path, identity.device, identity.inode)? =>
            {
                // An identity check that fails while the controller is not live
                // cannot prove another identity; its teardown is already in
                // progress, so observe the removal below.
                if original_removed(controller_path, identity.device, identity.inode)? {
                    *state = DeletionState::Gone;
                    return Ok(());
                }
            }
            Err(error) => return Err(error),
        }
    }
    wait_for_original_removal(controller_path, identity.device, identity.inode, deadline)?;
    *state = DeletionState::Gone;
    Ok(())
}

pub(super) fn attr(p: &Path) -> io::Result<String> {
    Ok(std::fs::read_to_string(p)?.trim().to_owned())
}

// Sysfs entries can disappear during enumeration. Permission and I/O errors
// remain fatal.
pub(super) fn scan_attribute(path: &Path) -> io::Result<Option<String>> {
    match attr(path) {
        Ok(value) => Ok(Some(value)),
        Err(error) if vanished(&error) => Ok(None),
        Err(error) => Err(with_context("read namespace sysfs", path, error)),
    }
}

pub(super) fn controller_attribute(
    path: &Path,
    directory: &File,
    attribute: &str,
) -> io::Result<Option<String>> {
    let pinned_attribute = PathBuf::from(format!(
        "/proc/self/fd/{}/{}",
        directory.as_raw_fd(),
        attribute
    ));
    match attr(&pinned_attribute) {
        Ok(value) => Ok(Some(value)),
        Err(error) if vanished(&error) => {
            let original = directory.metadata()?;
            match std::fs::metadata(path) {
                Ok(current)
                    if current.dev() == original.dev() && current.ino() == original.ino() =>
                {
                    Err(with_context(
                        "read controller sysfs",
                        &path.join(attribute),
                        error,
                    ))
                }
                Ok(_) => Ok(None),
                Err(missing) if vanished(&missing) => Ok(None),
                Err(other) => Err(with_context("inspect controller sysfs", path, other)),
            }
        }
        Err(error) => Err(with_context(
            "read controller sysfs",
            &path.join(attribute),
            error,
        )),
    }
}

#[derive(Clone, Copy)]
pub(super) enum DeviceNode {
    Namespace,
    Controller,
}

// ENXIO can mean a namespace has not been scanned yet, but must never mean
// confirmed disappearance during cleanup, or be retried for controller admin I/O.
pub(super) fn wait_for_device<T>(
    operation: &str,
    path: &Path,
    controller: &str,
    node: DeviceNode,
    deadline: Instant,
    mut verify: impl FnMut() -> io::Result<()>,
    mut open: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut last_error: Option<io::Error> = None;
    loop {
        if remaining(deadline).is_err() {
            let reason = if last_error
                .as_ref()
                .is_some_and(|error| error.raw_os_error() == Some(libc::ENXIO))
            {
                "ENXIO persisted until namespace readiness deadline"
            } else {
                "device node did not appear before deadline"
            };
            let message = match last_error {
                Some(error) => format!(
                    "{operation} {} (controller {controller}): {reason}: {error}",
                    path.display()
                ),
                None => format!(
                    "{operation} {} (controller {controller}): {reason}",
                    path.display()
                ),
            };
            return Err(io::Error::new(io::ErrorKind::TimedOut, message));
        }
        // Recheck the pinned controller before EVERY open. Preserve the existing
        // ENOENT/ENODEV wait, but do not retry ENXIO from identity verification.
        let attempt = match verify() {
            Ok(()) => open(),
            Err(error) if vanished(&error) => Err(error),
            Err(error) => {
                return Err(with_context(
                    "verify controller before device open",
                    path,
                    error,
                ));
            }
        };
        match attempt {
            Ok(value) => return Ok(value),
            Err(error)
                if vanished(&error)
                    || (matches!(node, DeviceNode::Namespace)
                        && error.raw_os_error() == Some(libc::ENXIO)) =>
            {
                last_error = Some(error);
                if let Ok(delay) = remaining(deadline) {
                    std::thread::sleep(delay.min(Duration::from_millis(20)));
                }
            }
            Err(error) => return Err(with_context(operation, path, error)),
        }
    }
}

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
/// its own disks and the native multipath heads that link to it. Entries that
/// disappear during the scan are skipped.
pub(super) fn owned_visible_disks(
    block_root: &Path,
    ctrl: &Path,
    controller: &str,
) -> io::Result<Vec<OwnedDisk>> {
    let mut disks = Vec::new();
    for entry in std::fs::read_dir(block_root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !namespace_name(name) {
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
enum MultipathPaths {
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
fn multipath_paths(disk: &Path, ctrl: &Path) -> io::Result<MultipathPaths> {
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
const PARTSCAN_WAIT_CAP: Duration = Duration::from_secs(2);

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
fn open_disk_for_teardown(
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
    for disk in owned_visible_disks(block_root, ctrl, controller)? {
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
/// Waits for a kernel namespace/controller uevent, bounded only by `deadline`.
pub(crate) trait NamespaceWatch {
    fn wait(&mut self, controller: &str, deadline: Instant) -> io::Result<()>;
}

/// Opens one watch for the duration of a namespace resolution.
pub(crate) type NamespaceWatchFactory =
    std::sync::Arc<dyn Fn() -> io::Result<Box<dyn NamespaceWatch>> + Send + Sync>;

/// Whether the kernel can broadcast untagged block/NVMe uevents to this
/// process. `uevent_net_init` adds a netns to `uevent_sock_list` only when
/// `sock_net(ue_sk->sk)->user_ns == &init_user_ns`, and
/// `uevent_net_broadcast_untagged` iterates that list. Membership of the
/// initial user namespace, not equality of network namespaces, decides whether
/// untagged uevents arrive; ordinary containers in their own netns still
/// receive them. The socket bind itself is checked when the watch opens.
#[cfg(target_os = "linux")]
pub(super) fn uevents_reachable() -> bool {
    static REACHABLE: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
        std::fs::read_to_string("/proc/self/uid_map")
            .ok()
            .is_some_and(|map| {
                let mut lines = map.lines().filter(|line| !line.trim().is_empty());
                let Some(line) = lines.next() else {
                    return false;
                };
                if lines.next().is_some() {
                    return false;
                }
                let mut fields = line.split_whitespace();
                matches!(
                    (
                        fields.next().and_then(|v| v.parse::<u64>().ok()),
                        fields.next().and_then(|v| v.parse::<u64>().ok()),
                        fields.next().and_then(|v| v.parse::<u64>().ok()),
                        fields.next(),
                    ),
                    (Some(0), Some(0), Some(count), None) if count >= u64::from(u32::MAX)
                )
            })
    });
    *REACHABLE
}

#[cfg(not(target_os = "linux"))]
pub(super) fn uevents_reachable() -> bool {
    false
}

pub(super) fn namespace_appear_timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "live namespace did not appear before the deadline",
    )
}

#[cfg(target_os = "linux")]
struct UeventWatch {
    fd: OwnedFd,
}

#[cfg(target_os = "linux")]
impl UeventWatch {
    fn open() -> io::Result<Self> {
        // SAFETY: socket has plain arguments; a negative result is checked
        // before taking ownership of the new descriptor.
        let fd = unsafe {
            libc::socket(
                libc::AF_NETLINK,
                libc::SOCK_DGRAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                libc::NETLINK_KOBJECT_UEVENT,
            )
        };
        if fd < 0 {
            return Err(with_context(
                "open kernel uevent socket",
                Path::new("/sys/class/block"),
                io::Error::last_os_error(),
            ));
        }
        // SAFETY: fd is a fresh descriptor with no other owner.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: sockaddr_nl is plain data; zero is a valid start and family
        // and multicast group are set below.
        let mut address: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
        address.nl_family = libc::AF_NETLINK as libc::sa_family_t;
        // Group 1 is the kernel-to-userspace kobject uevent group
        // (`NETLINK_KOBJECT_UEVENT`); nl_pid 0 lets the kernel assign the port.
        address.nl_groups = 1;
        // SAFETY: address is initialized, fd is live, and bind retains neither.
        let bound = unsafe {
            libc::bind(
                fd.as_raw_fd(),
                std::ptr::addr_of!(address).cast(),
                std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
            )
        };
        if bound < 0 {
            return Err(with_context(
                "bind kernel uevent socket",
                Path::new("/sys/class/block"),
                io::Error::last_os_error(),
            ));
        }
        Ok(Self { fd })
    }
}

#[cfg(target_os = "linux")]
impl NamespaceWatch for UeventWatch {
    fn wait(&mut self, controller: &str, deadline: Instant) -> io::Result<()> {
        loop {
            let timeout = remaining(deadline).map_err(|_| namespace_appear_timeout())?;
            let mut descriptor = libc::pollfd {
                fd: self.fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let timeout = libc::timespec {
                tv_sec: timeout.as_secs() as libc::time_t,
                tv_nsec: timeout.subsec_nanos() as libc::c_long,
            };
            // SAFETY: descriptor points to one valid pollfd and timeout to one
            // valid timespec; ppoll retains neither.
            let result = unsafe { libc::ppoll(&mut descriptor, 1, &timeout, std::ptr::null()) };
            if result < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(with_context(
                    "poll kernel uevent socket",
                    Path::new("/sys/class/block"),
                    error,
                ));
            }
            if result == 0 {
                return Err(namespace_appear_timeout());
            }
            // POLLERR with no payload (or a dropped-message overrun) is a
            // wake to rescan sysfs and re-verify the controller, never a fatal
            // namespace-open error.
            let mut relevant = descriptor.revents & libc::POLLERR != 0;
            let mut buffer = [0u8; 4096];
            loop {
                // SAFETY: fd is live, buffer is writable for its length, and
                // MSG_DONTWAIT prevents blocking after ppoll.
                let received = unsafe {
                    libc::recv(
                        self.fd.as_raw_fd(),
                        buffer.as_mut_ptr().cast(),
                        buffer.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                if received < 0 {
                    let error = io::Error::last_os_error();
                    if error.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    if error.kind() == io::ErrorKind::WouldBlock {
                        break;
                    }
                    if error.raw_os_error() == Some(libc::ENOBUFS) {
                        // The kernel dropped one or more uevents after queue
                        // overflow; rescan sysfs instead of failing the open.
                        relevant = true;
                        break;
                    }
                    return Err(with_context(
                        "read kernel uevent socket",
                        Path::new("/sys/class/block"),
                        error,
                    ));
                }
                if received == 0 {
                    break;
                }
                if uevent_relevant(&buffer[..received as usize], controller) {
                    relevant = true;
                }
            }
            if relevant {
                return Ok(());
            }
        }
    }
}

#[cfg(target_os = "linux")]
pub(super) fn kernel_namespace_watch() -> io::Result<Box<dyn NamespaceWatch>> {
    Ok(Box::new(UeventWatch::open()?))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn kernel_namespace_watch() -> io::Result<Box<dyn NamespaceWatch>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "kernel namespace uevent watch requires Linux",
    ))
}

/// Parses the kernel's NUL-separated kobject uevent payload. Wake on any block
/// namespace add/change/remove, any NVMe controller event, or any event naming
/// this controller; every wake re-verifies the pinned controller and rescans.
pub(super) fn uevent_relevant(message: &[u8], controller: &str) -> bool {
    let mut action = None;
    let mut subsystem = None;
    let mut related = false;
    for token in message.split(|byte| *byte == 0) {
        if let Some(value) = token.strip_prefix(b"ACTION=") {
            action = Some(value);
        } else if let Some(value) = token.strip_prefix(b"SUBSYSTEM=") {
            subsystem = Some(value);
        }
        if !controller.is_empty()
            && token
                .windows(controller.len())
                .any(|window| window == controller.as_bytes())
        {
            related = true;
        }
    }
    let lifecycle = action.is_some_and(|action| {
        action == b"add"
            || action == b"change"
            || action == b"remove"
            || action == b"offline"
            || action == b"bind"
            || action == b"unbind"
    });
    let scoped = subsystem.is_some_and(|subsystem| {
        subsystem == b"block" || subsystem == b"nvme" || subsystem == b"nvme-subsystem"
    });
    lifecycle && (scoped || related)
}

pub(super) fn namespace_name(name: &str) -> bool {
    let Some((controller, namespace)) = name.strip_prefix("nvme").and_then(|s| s.split_once('n'))
    else {
        return false;
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let controller_valid = match controller.split_once('c') {
        Some((subsystem, path)) => digits(subsystem) && digits(path),
        None => digits(controller),
    };
    controller_valid && digits(namespace)
}
