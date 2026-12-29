use super::*;
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// How long a wait goes without the disk before it first asks the controller
/// to scan again.
const RESCAN_AFTER: Duration = Duration::from_millis(100);
/// The longest pause between two such requests; the pause doubles up to it.
const RESCAN_MAX_PAUSE: Duration = Duration::from_secs(2);

static NAMESPACE_RESCANS: AtomicU64 = AtomicU64::new(0);
static NAMESPACE_RESCAN_LOGGED: AtomicBool = AtomicBool::new(false);

pub(crate) fn namespace_rescan_requests_total() -> u64 {
    NAMESPACE_RESCANS.load(Ordering::Relaxed)
}

/// The rescan requests of one wait for a namespace disk.
///
/// The one notice of a new namespace can be spent without a disk: nvmet sends
/// it before it marks the namespace enabled (`nvmet_ns_enable`), and Identify
/// Namespace List takes no subsystem lock, so a host that lists at once does
/// not see the namespace and gets no second notice. Asking the controller to
/// scan again is then the only thing that brings the disk.
pub(super) struct NamespaceRescan {
    due: Instant,
    pause: Duration,
    /// Why a request failed; no further one is made.
    failure: Option<io::Error>,
}

impl NamespaceRescan {
    pub(super) fn new() -> Self {
        Self {
            due: Instant::now() + RESCAN_AFTER,
            pause: RESCAN_AFTER,
            failure: None,
        }
    }

    /// The latest instant at which a wait for a kernel event has to return.
    pub(super) fn wake_by(&self, deadline: Instant) -> Instant {
        match self.failure {
            None => self.due.min(deadline),
            Some(_) => deadline,
        }
    }

    /// Ask `controller` (its sysfs directory) to scan, once the pause is over.
    pub(super) fn request_if_due(&mut self, controller: &Path) {
        let now = Instant::now();
        if self.failure.is_some() || now < self.due {
            return;
        }
        let requested = OpenOptions::new()
            .write(true)
            .open(controller.join("rescan_controller"))
            .and_then(|mut attribute| attribute.write_all(b"1"));
        if let Err(error) = requested {
            self.failure = Some(error);
            return;
        }
        NAMESPACE_RESCANS.fetch_add(1, Ordering::Relaxed);
        if !NAMESPACE_RESCAN_LOGGED.swap(true, Ordering::Relaxed) {
            eprintln!("live namespace without a disk; asking its controller to scan again");
        }
        self.pause = (self.pause * 2).min(RESCAN_MAX_PAUSE);
        self.due = now + self.pause;
    }

    /// `error` of the wait, with why the controller could not be asked.
    pub(super) fn explain(&self, error: io::Error) -> io::Error {
        match &self.failure {
            Some(cause) if error.kind() == io::ErrorKind::TimedOut => io::Error::new(
                io::ErrorKind::TimedOut,
                format!("{error}; asking the controller to scan again failed: {cause}"),
            ),
            _ => error,
        }
    }
}

/// A sysfs attribute read during controller teardown can return ENODEV, which
/// Rust does not map to NotFound. Keep each call site's existing NotFound
/// semantics for both errors; ENODEV proves no more absence than NotFound does.
pub(super) fn vanished(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(libc::ENODEV)
}

/// Verifies the queue geometry and returns the observed `(queue_count, sqsize)`.
/// The queue count is the one asked for; with a `floor` below it, any count
/// from the floor up to it.
pub(super) fn verify_queue_geometry(
    path: &Path,
    geometry: LiveQueueGeometry,
    floor: Option<u32>,
) -> io::Result<(u32, u32)> {
    geometry.validate_archive().map_err(invalid)?;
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
    let asked = geometry.io_queues;
    let least = floor.map_or(asked, |floor| floor.min(asked));
    if !(least + 1..=asked + 1).contains(&count) || size != geometry.queue_size - 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "unexpected controller queue geometry: queue_count={count}, sqsize={size} \
                 (asked for io_queues={}, queue_size={}); if the kernel grants fewer I/O \
                 queues, set `archive_io_queues` to the granted count, and \
                 `queue_geometry.io_queues` too if it is higher",
                geometry.io_queues, geometry.queue_size
            ),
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
