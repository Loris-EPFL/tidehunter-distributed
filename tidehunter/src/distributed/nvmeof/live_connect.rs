//! Owned Linux fabrics connections. The caller must drain and close every
//! namespace I/O handle before disconnecting the controller. A connection is
//! not a durability or authorization receipt.
pub use super::LiveQueueGeometry;
use super::NvmeofTransport;
use super::live_metrics::LiveControllerEvidence;
use super::live_namespace::{
    LiveNamespace, LiveNamespaceAccess, LiveNamespaceBinding, controller_lost_error,
    identity_error, lost_if_vanished,
};
use crate::distributed::sys;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::net::IpAddr;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, mpsc};
use std::time::{Duration, Instant};

pub(super) mod inline;
mod registry;
mod sysfs;

#[cfg(test)]
pub(crate) fn resolve_namespace_fixture_for_test(
    controller_root: PathBuf,
    block_root: PathBuf,
    target: LiveConnectTarget,
    namespace_watch: NamespaceWatchFactory,
    test_binding_file: PathBuf,
    deadline: Instant,
) -> io::Result<LiveNamespaceBinding> {
    let controller = controller_root.join("nvme7");
    let directory = File::open(&controller)?;
    let metadata = directory.metadata()?;
    let (expected_nsid, expected_uuid) = (target.nsid, target.uuid);
    let resolver = LiveNamespaceResolver {
        target,
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        name: "nvme7".into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root,
        block_root,
        udev_queue: PathBuf::from("/nonexistent-udev-queue"),
        namespace_watch: Some(namespace_watch),
        test_binding_file: Some(test_binding_file),
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
        disks: Mutex::default(),
        inline: Default::default(),
    };
    resolver.resolve_namespace(
        expected_nsid,
        expected_uuid,
        LiveNamespaceAccess::ReadWrite,
        deadline,
    )
}

#[cfg(test)]
pub(super) mod tests;

pub use registry::LiveConnectionRegistry;
pub(crate) use registry::RegistryMode;
pub(crate) use sysfs::{
    NamespaceWatch, NamespaceWatchFactory, namespace_rescan_requests_total,
    namespace_watch_degraded_total,
};

use inline::{InlineGate, KernelProbe};
use registry::*;
use sysfs::*;

#[cfg(test)]
pub(super) fn open_registry_at_for_test(
    directory: &Path,
    controller_root: &Path,
    udev_queue: &Path,
    mode: RegistryMode,
) -> io::Result<LiveConnectionRegistry> {
    LiveConnectionRegistry::open_at(
        directory,
        controller_root,
        udev_queue,
        mode,
        KEEP_ALIVE_TMO_SECS,
    )
}

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(30);
/// Short best-effort cap for teardown's namespace settle, never a namespace
/// open gate. The scan runs on the driver's own workqueue after the fabrics
/// connect returns, so the disk can appear after the caller already asked to
/// remove the controller. A namespace that never appears is not an error: the
/// removal then leaves nothing to scan.
const NAMESPACE_SETTLE_CAP: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LiveConnectTarget {
    pub nqn: String,
    pub uuid: [u8; 16],
    pub nsid: u32,
    pub bytes: u64,
    pub block_size: u32,
    pub address: String,
    pub service: u16,
    pub transport: NvmeofTransport,
    #[serde(default)]
    pub geometry: LiveQueueGeometry,
}

/// The controller keep-alive timeout this engine requests, in seconds.
///
/// The kernel default is also 5 s, but a resume reconnects with the same host
/// NQN, so the target can refuse it with `-EALREADY` until its own keep-alive
/// expires. A longer value would delay that expiry and can spend the resume
/// budget, so the value is pinned explicitly and recorded in the route evidence.
pub(crate) const KEEP_ALIVE_TMO_SECS: u32 = 5;

/// The keep-alive the engine requests for one configured resume budget.
///
/// A resume reconnects with the same host NQN, and the target refuses that with
/// `-EALREADY` until its keep-alive expires. The expiry must fit inside the
/// resume budget of `2 x io_timeout_ms`, so the request is the largest whole
/// second below that budget, capped at the kernel default of 5 s. The kernel's
/// own minimum is 1 s, which a budget below 2 s cannot outlast; such a
/// configuration simply fail-stops on a break, as before W1.
pub(crate) fn keep_alive_tmo(io_timeout_ms: u64) -> u32 {
    u32::try_from((io_timeout_ms / 500).clamp(1, u64::from(KEEP_ALIVE_TMO_SECS))).unwrap_or(5)
}

/// Minimum keep-alive timeout requested before a controller delete.
const DELETE_KEEP_ALIVE_MIN_SECS: u32 = 60;
/// Maximum keep-alive timeout requested before a controller delete.
const DELETE_KEEP_ALIVE_MAX_SECS: u32 = 255;
/// Maximum delete deadline when the namespace count is unknown.
pub(super) const DELETE_MAX_DEADLINE_SECS: u64 = 255;
/// Per-namespace removal cost measured in W2: 13 s for 221 namespaces is
/// about 59 ms each; 60 ms is the rounded-up cost.
const DELETE_NAMESPACE_COST_MS: u64 = 60;
/// Extra time beyond the expected namespace removal for the delete deadline.
const DELETE_DEADLINE_MARGIN_MS: u64 = 10_000;

/// The keep-alive timeout to request before deleting a controller with
/// `namespaces` exported namespaces. nvmet can expire the controller as early
/// as 0.5 x kato after the host stops keep-alives, so kato must be at least
/// 2 x the expected removal time; 1.5x headroom gives `3 x teardown`. The
/// value is clamped to 60..=255 s.
///
/// Crash case: if the coordinator dies after this Set Features and the host
/// kernel also dies, the stale target controller can linger for up to
/// `2 x kato` (120 s at 221 namespaces, 370 s at 1024) and holds its QPs/MRs
/// and namespaces until expiry or cleanup. Empty and lost controllers skip
/// the raise.
pub(super) fn delete_keep_alive_tmo(namespaces: u32) -> u32 {
    let teardown_ms = u64::from(namespaces).saturating_mul(DELETE_NAMESPACE_COST_MS);
    let needed_ms = teardown_ms.saturating_mul(3);
    let secs = needed_ms.div_ceil(1_000);
    u32::try_from(secs)
        .unwrap_or(u32::MAX)
        .clamp(DELETE_KEEP_ALIVE_MIN_SECS, DELETE_KEEP_ALIVE_MAX_SECS)
}

/// The keep-alive to request for a delete, or `None` when the raise is
/// skipped. Lost and empty controllers skip the raise; a failed namespace
/// count uses the maximum KATO.
fn delete_keep_alive_for(namespaces: Option<u32>, lost: bool) -> Option<u32> {
    if lost {
        return None;
    }
    match namespaces {
        Some(0) => None,
        Some(count) => Some(delete_keep_alive_tmo(count)),
        None => Some(DELETE_KEEP_ALIVE_MAX_SECS),
    }
}

/// The delete deadline for a live controller with exported namespaces. Lost
/// and empty controllers keep the caller's deadline; a failed namespace count
/// uses the maximum deadline.
fn delete_deadline_for(
    deadline: Instant,
    now: Instant,
    namespaces: Option<u32>,
    lost: bool,
) -> Instant {
    if lost {
        return deadline;
    }
    let Some(namespaces) = namespaces else {
        return deadline.max(now + Duration::from_secs(DELETE_MAX_DEADLINE_SECS));
    };
    if namespaces == 0 {
        return deadline;
    }
    let teardown_ms = u64::from(namespaces).saturating_mul(DELETE_NAMESPACE_COST_MS);
    let expected_ms = teardown_ms.saturating_mul(3).div_ceil(2);
    let needed = Duration::from_millis(expected_ms.saturating_add(DELETE_DEADLINE_MARGIN_MS));
    deadline.max(now + needed)
}

fn connect_options(
    target: &LiveConnectTarget,
    host_nqn: &str,
    host_id: [u8; 16],
    keep_alive_tmo: u32,
) -> String {
    let geometry = target.geometry;
    format!(
        "nqn={},transport={},traddr={},trsvcid={},hostnqn={},hostid={},ctrl_loss_tmo=0,keep_alive_tmo={},nr_io_queues={},queue_size={}",
        target.nqn,
        transport(target.transport),
        target.address,
        target.service,
        host_nqn,
        uuid_string(host_id),
        keep_alive_tmo,
        geometry.io_queues,
        geometry.queue_size
    )
}

fn invalid(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn timeout() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "NVMe controller deadline")
}
fn remaining_at(deadline: Instant, now: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(now)
        .filter(|d| !d.is_zero())
        .ok_or_else(timeout)
}
fn remaining(deadline: Instant) -> io::Result<Duration> {
    remaining_at(deadline, Instant::now())
}

/// One failed operation with its path. The typed cause stays in the source
/// chain, so `controller_lost` still classifies a wrapped verify error.
#[derive(Debug)]
struct ContextError {
    message: String,
    cause: io::Error,
}

impl std::fmt::Display for ContextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ContextError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

fn with_context(operation: &str, path: &Path, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        ContextError {
            message: format!("{operation} {}: {error}", path.display()),
            cause: error,
        },
    )
}

/// What a connect worker that outlived its caller left behind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LateReturn {
    /// No controller and no intent remain.
    Gone,
    /// A controller may remain, named by its durable intent.
    MayRemain,
}

/// Set by the worker when it returns.
pub(crate) type LateConnect = Arc<OnceLock<LateReturn>>;

/// A connect whose worker may still create a controller after the caller
/// stopped waiting. Until the worker returns its durable intent must not be
/// cleared or reused: a late worker could otherwise create a controller no
/// reopen can retire.
#[derive(Debug)]
pub(crate) struct ConnectWorkerUncertain(LateConnect);

impl std::fmt::Display for ConnectWorkerUncertain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NVMe connect worker outcome is uncertain")
    }
}

impl std::error::Error for ConnectWorkerUncertain {}

fn worker_uncertain_error(kind: io::ErrorKind, late: &LateConnect) -> io::Error {
    io::Error::new(kind, ConnectWorkerUncertain(Arc::clone(late)))
}

/// The return slot of a connect whose worker may still create a controller.
/// Walks the source chain, so a context wrapper still classifies; never
/// matches a message.
pub(crate) fn connect_worker_uncertain(error: &io::Error) -> Option<LateConnect> {
    let mut current: &(dyn std::error::Error + 'static) = error.get_ref()?;
    loop {
        if let Some(uncertain) = current.downcast_ref::<ConnectWorkerUncertain>() {
            return Some(Arc::clone(&uncertain.0));
        }
        current = current.source()?;
    }
}

/// A connect failure with its cleanup verdict. The primary error stays the
/// source, so a typed lost cause survives the cleanup note and the acquire
/// callers can still classify it.
fn connect_error_after_cleanup(primary: io::Error, cleanup: io::Result<()>) -> io::Error {
    match cleanup {
        Ok(()) => primary,
        Err(error) => io::Error::new(
            primary.kind(),
            ContextError {
                message: format!("{primary}; controller cleanup failed: {error}"),
                cause: primary,
            },
        ),
    }
}

/// The kernel rejects a second controller for an identity it still tracks with
/// `-EALREADY` once `duplicate_connect` is no longer requested.
fn already_connected(error: &io::Error) -> bool {
    error.raw_os_error() == Some(libc::EALREADY)
}

/// A fabrics control write the kernel answered with an error. The marker lets
/// the caller resolve a definitive rejection without matching message text.
#[derive(Debug)]
struct FabricsWriteError {
    message: String,
    cause: io::Error,
}

impl std::fmt::Display for FabricsWriteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for FabricsWriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

/// The fabrics control write is the call that returns `-EALREADY`. Keep that
/// errno so the bounded reconcile and the typed fail-stop can recognise it;
/// every other failure gets a typed control-write marker and path context.
fn fabrics_connect_error(error: io::Error) -> io::Error {
    if already_connected(&error) {
        error
    } else {
        io::Error::new(
            error.kind(),
            FabricsWriteError {
                message: format!(
                    "connect fabrics control {}: {error}",
                    Path::new("/dev/nvme-fabrics").display()
                ),
                cause: error,
            },
        )
    }
}

/// Whether `error` is the fabrics control write the kernel answered with an
/// error, walking the source chain so a context wrapper still classifies it.
fn fabrics_write_failed(error: &io::Error) -> bool {
    error_chain_contains::<FabricsWriteError>(error)
}

/// Marker for a definitive fabrics rejection with proven controller absence.
#[derive(Debug)]
struct DefinitiveFabricsRejection {
    message: String,
    cause: io::Error,
}

impl std::fmt::Display for DefinitiveFabricsRejection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for DefinitiveFabricsRejection {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

pub(crate) fn error_chain_contains<T: 'static + std::error::Error>(error: &io::Error) -> bool {
    error_chain_find::<T>(error).is_some()
}

/// The first `T` in the source chain of `error`.
fn error_chain_find<T: 'static + std::error::Error>(error: &io::Error) -> Option<&T> {
    let mut current: &(dyn std::error::Error + 'static) = error.get_ref()?;
    loop {
        if let Some(found) = current.downcast_ref::<T>() {
            return Some(found);
        }
        current = current.source()?;
    }
}

/// A definitive rejection (no controller was created, so no I/O was sent on
/// one) whose cause passes by itself: `ECONNRESET` (an RDMA connect the target
/// rejected, for example when it cannot allocate the queue pair; a TCP connect
/// it reset), `ECONNREFUSED` (TCP, no listener or a full backlog) and `ENOMEM`
/// (this host could not allocate the controller or its queues).
pub(crate) fn is_refused_connect(error: &io::Error) -> bool {
    matches!(
        rejection_errno(error),
        Some(libc::ECONNRESET | libc::ECONNREFUSED | libc::ENOMEM)
    )
}

/// The errno of the control write behind a definitive rejection.
fn rejection_errno(error: &io::Error) -> Option<i32> {
    // Two walks: `source` of an `io::Error` skips the error it wraps, so one
    // walk from `error` would jump over the rejection's `FabricsWriteError`.
    error_chain_find::<DefinitiveFabricsRejection>(error)
        .and_then(|rejection| error_chain_find::<FabricsWriteError>(&rejection.cause))
        .and_then(|write| write.cause.raw_os_error())
}

/// What a write-protect connect tries again: every definitive rejection, also
/// `EIO` (a target that could not allocate a queue answers with it), `EBUSY`
/// and `ENODEV`. Giving up stops the owner for good, so only an errno that
/// cannot pass by itself fails at once. An error that does not prove the
/// controller absent is never tried again.
pub(crate) fn is_retryable_protect_connect(error: &io::Error) -> bool {
    is_transient_fabrics_rejection(error)
        && !matches!(
            rejection_errno(error),
            Some(libc::EINVAL | libc::EACCES | libc::EPERM)
        )
}

const REFUSED_CONNECT_FIRST_BACKOFF: Duration = Duration::from_millis(1);
const REFUSED_CONNECT_MAX_BACKOFF: Duration = Duration::from_millis(100);
/// Time a retry needs beyond twice the last attempt, so that a slower attempt
/// is not cut by its deadline.
const REFUSED_CONNECT_MARGIN: Duration = Duration::from_millis(10);

/// Run `connect`, and run it again while it is refused
/// ([`is_refused_connect`]), with a growing backoff. `until` names the instant
/// before which another attempt may start, or `None` when none may; it is read
/// again before and after every wait, so a lease that ends during a wait stops
/// the retries. An attempt starts only with more time left than twice the last
/// one plus [`REFUSED_CONNECT_MARGIN`]: a connect cut by its deadline ends
/// worker-uncertain and quarantines the controller. The last refusal is
/// returned. Sleeps on the calling thread:
/// no caller may hold a lock that another path needs for longer than `until`
/// allows one connect to take.
pub(crate) fn retry_refused_connect<T>(
    nqn: &str,
    until: impl FnMut() -> Option<Instant>,
    connect: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    retry_connect_while(is_refused_connect, nqn, until, connect)
}

/// [`retry_refused_connect`] for the errors that `passes` names.
pub(crate) fn retry_connect_while<T>(
    passes: fn(&io::Error) -> bool,
    nqn: &str,
    mut until: impl FnMut() -> Option<Instant>,
    mut connect: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut timed = move || {
        let started = Instant::now();
        (connect(), started.elapsed())
    };
    let (mut result, mut took) = timed();
    let mut backoff = REFUSED_CONNECT_FIRST_BACKOFF;
    let mut logged = false;
    loop {
        let refusal = match result {
            Err(error) if passes(&error) => error,
            other => return other,
        };
        let Some(left) = until().and_then(|at| at.checked_duration_since(Instant::now())) else {
            return Err(refusal);
        };
        if !logged {
            logged = true;
            eprintln!(
                "live controller connect refused, retrying: nqn={nqn}: {refusal} (if this \
                 repeats, raise vm.min_free_kbytes on the storage owner)"
            );
        }
        std::thread::sleep(backoff.min(left));
        let needed = took * 2 + REFUSED_CONNECT_MARGIN;
        if until().is_none_or(|at| at.saturating_duration_since(Instant::now()) <= needed) {
            return Err(refusal);
        }
        backoff = (backoff * 2).min(REFUSED_CONNECT_MAX_BACKOFF);
        (result, took) = timed();
    }
}

/// A definitive target rejection with no controller present is a bounded
/// transient condition: the caller may retry. The kind is always
/// `ConnectionReset` so `is_transient_break` and the write resume see it.
fn transient_fabrics_rejection(error: io::Error) -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionReset,
        DefinitiveFabricsRejection {
            message: format!("transient fabrics connect failure; no controller present: {error}"),
            cause: error,
        },
    )
}

/// Whether `error` is the typed definitive fabrics rejection, walking the
/// source chain so a context wrapper still classifies it.
pub(crate) fn is_transient_fabrics_rejection(error: &io::Error) -> bool {
    error_chain_contains::<DefinitiveFabricsRejection>(error)
}

/// Wait for one connect-retry turn within `deadline`.
///
/// Uses the kernel namespace/controller uevent watch from #405 while it is
/// available, resetting the backoff on an event; otherwise it falls back to
/// the same degraded exponential backoff (1 ms doubling to 20 ms) bounded by
/// the deadline. There is no fixed sleep independent of the deadline.
pub(crate) struct ConnectRetryWatch {
    watch: Option<Box<dyn sysfs::NamespaceWatch>>,
}

impl ConnectRetryWatch {
    pub(crate) fn new() -> Self {
        let watch = if !sysfs::uevents_reachable() {
            None
        } else {
            match sysfs::kernel_namespace_watch() {
                Ok(watch) => Some(watch),
                Err(error) => {
                    sysfs::note_namespace_watch_degraded(&error.to_string());
                    None
                }
            }
        };
        Self { watch }
    }

    pub(crate) fn wait(&mut self, deadline: Instant, backoff: &mut Duration) -> io::Result<()> {
        let left = remaining(deadline)?;
        if let Some(watch) = self.watch.as_deref_mut() {
            // A connect rejection such as the target's queue-install ENOMEM
            // has no namespace/controller event until a retry succeeds. Wake
            // on the event when it arrives, but cap the parked turn by the
            // degraded backoff so the retry itself can make progress.
            let turn = Instant::now() + left.min(*backoff);
            match watch.wait("", turn) {
                Ok(()) => {
                    remaining(deadline)?;
                    *backoff = Duration::from_millis(1);
                    return Ok(());
                }
                Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                    remaining(deadline)?;
                    *backoff = (*backoff * 2).min(Duration::from_millis(20));
                    return Ok(());
                }
                Err(error) => {
                    sysfs::note_namespace_watch_degraded(&error.to_string());
                    self.watch = None;
                }
            }
        }
        let wait = remaining(deadline)?.min(*backoff);
        std::thread::sleep(wait);
        remaining(deadline)?;
        *backoff = (*backoff * 2).min(Duration::from_millis(20));
        Ok(())
    }
}

/// Test only: mirror the production marker for injected pool rejections.
#[cfg(test)]
pub(crate) fn definitive_rejection_for_test() -> io::Error {
    definitive_rejection_of_errno_for_test(libc::ECONNRESET)
}

/// [`definitive_rejection_for_test`] with the control write's errno chosen.
#[cfg(test)]
pub(crate) fn definitive_rejection_of_errno_for_test(errno: i32) -> io::Error {
    transient_fabrics_rejection(fabrics_connect_error(io::Error::from_raw_os_error(errno)))
}

/// An `EIO` control write after which a controller may still exist.
#[cfg(test)]
pub(crate) fn ambiguous_rejection_for_test() -> io::Error {
    ambiguous_fabrics_failure(fabrics_connect_error(io::Error::from_raw_os_error(
        libc::EIO,
    )))
}

/// A fabrics rejection whose controller state is ambiguous keeps the durable
/// intent and stays a fail-stop: a non-transient kind so no retry can loop.
fn ambiguous_fabrics_failure(error: io::Error) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        ContextError {
            message: format!(
                "fabrics connect failure with an ambiguous controller state; quarantine kept: {error}"
            ),
            cause: error,
        },
    )
}

fn write_connect_options(control: &mut impl Write, options: &str) -> io::Result<()> {
    control
        .write_all(options.as_bytes())
        .map_err(fabrics_connect_error)
}

/// Fresh-path fabrics identity validation. Adoption runs the same check first,
/// so a bad request can never retire an existing controller.
fn validate_connect_target(
    target: &LiveConnectTarget,
    host_nqn: &str,
    host_id: [u8; 16],
) -> io::Result<()> {
    target.geometry.validate_archive().map_err(invalid)?;
    if !valid_nqn(&target.nqn)
        || !valid_nqn(host_nqn)
        || host_id == [0; 16]
        || target.uuid == [0; 16]
        || target.nsid == 0
        || target.service == 0
        || target.address.parse::<IpAddr>().is_err()
    {
        return Err(invalid("invalid fabrics identity"));
    }
    Ok(())
}

/// Operator-visible fail-stop: a controller for this exact identity exists but
/// no durable intent authorizes adopting it, so only an operator can resolve it.
fn unowned_identity(target: &LiveConnectTarget, host_nqn: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "unowned NVMe controller for {} at {}:{} with host {}; refusing to create a second controller",
            target.nqn, target.address, target.service, host_nqn
        ),
    )
}

fn uuid_string(u: [u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        u[0],
        u[1],
        u[2],
        u[3],
        u[4],
        u[5],
        u[6],
        u[7],
        u[8],
        u[9],
        u[10],
        u[11],
        u[12],
        u[13],
        u[14],
        u[15]
    )
}
pub(super) fn valid_nqn(nqn: &str) -> bool {
    nqn.starts_with("nqn.")
        && nqn.len() <= 223
        && nqn
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b',' && b != b'=')
}
fn transport(t: NvmeofTransport) -> &'static str {
    match t {
        NvmeofTransport::Tcp => "tcp",
        NvmeofTransport::Rdma => "rdma",
    }
}

/// Holds the exact controller returned by the fabrics control device. The
/// pinned sysfs directory prevents a reused nvme number from being deleted.
pub struct LiveController {
    resolver: Arc<LiveNamespaceResolver>,
    instance: u32,
    deletion: DeletionState,
    registry: LiveConnectionRegistry,
    intent_path: PathBuf,
    /// Teardown `LOCK_EX` descriptors on this controller's namespace disks,
    /// held from just before the delete until deletion is confirmed.
    teardown_locks: Vec<File>,
    /// Test-only stand-in for the teardown body, so pool tests can drive the
    /// production `shutdown_each` path without kernel controllers.
    #[cfg(test)]
    disconnect_hook: Option<Arc<dyn Fn(Instant) -> io::Result<()> + Send + Sync>>,
    /// Test-only stand-in for the pre-delete keep-alive raise. It receives the
    /// KATO seconds, so fixture controllers do not touch `/dev` and tests can
    /// observe the call order.
    #[cfg(test)]
    keep_alive_hook: Option<Arc<dyn Fn(Instant, u32) + Send + Sync>>,
    /// Test-only hook run after the engine raises the keep-alive and before
    /// the delete store, so a kernel test can read the target value back.
    #[cfg(test)]
    after_keep_alive_hook: Option<Arc<dyn Fn() + Send + Sync>>,
}

pub(crate) struct LiveNamespaceResolver {
    target: LiveConnectTarget,
    host_nqn: String,
    host_id: [u8; 16],
    name: String,
    directory: File,
    inode: u64,
    device: u64,
    /// Queue count and submission queue size read from sysfs by the geometry check.
    queue: OnceLock<(u32, u32)>,
    /// Controller sysfs root; `/sys/class/nvme` in production.
    controller_root: PathBuf,
    /// Block-device sysfs root; `/sys/class/block` in production.
    block_root: PathBuf,
    /// systemd-udevd queue path; `/run/udev/queue` in production.
    udev_queue: PathBuf,
    /// Test-only factory for a namespace event watch; production opens the
    /// kernel kobject uevent socket.
    namespace_watch: Option<NamespaceWatchFactory>,
    /// Test-only binding returned after the production candidate wait, so a
    /// resolver test can exercise `resolve_namespace` without creating a
    /// block device under `/dev`.
    #[cfg(test)]
    test_binding_file: Option<PathBuf>,
    /// The keep-alive the connect requested for this controller.
    keep_alive_tmo: u32,
    /// Disks of this controller found by earlier scans.
    disks: Mutex<DiskIndex>,
    /// No writable namespace is handed out before its proof of in-capsule writes.
    inline: InlineGate,
}

/// What earlier disk scans learned, so that an attach of a known namespace reads
/// four attributes of one disk instead of every block device of the host.
#[derive(Default)]
struct DiskIndex {
    /// The `nvme<N>n` prefix that the disks of this controller share: the
    /// kernel names them after the subsystem (multipath) or the controller.
    prefix: Option<String>,
    /// Disk name and sysfs path by namespace id. An entry is a hint: a hit is
    /// checked against the disk's attributes.
    by_nsid: HashMap<u32, (String, PathBuf)>,
}
impl LiveController {
    /// Controller instance returned by the Linux fabrics control response.
    pub fn instance(&self) -> u32 {
        self.instance
    }
    /// Creates a distinct controller with explicit host identity. The kernel's
    /// control response, not a sysfs inventory difference, establishes ownership.
    ///
    /// A durable intent's live controller is reused, so an abrupt coordinator
    /// exit does not tear down a healthy one, but only when the intent records
    /// the `owner_incarnation` this connect is made against: another owner
    /// process may have replaced the target it names. A different or unknown
    /// incarnation is retired with its intent before the fresh connect, and so
    /// is a declined adoption. `None` (fixtures, admin users) adopts any.
    fn connect(
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<(Self, LiveNamespaceBinding)> {
        // Reject an invalid request before it can be compared against a durable
        // intent: a bad request must not retire a healthy controller.
        validate_connect_target(target, host_nqn, host_id)?;
        if registry.adopts() {
            if owner_incarnation.is_none()
                || registry.intent_matches_owner(target, host_nqn, host_id, owner_incarnation)?
            {
                match registry.try_adopt_controller(target, host_nqn, host_id, deadline) {
                    Ok(Some(mut controller)) => match controller.resolve_verified(access, deadline)
                    {
                        Ok(binding) => return Ok((controller, binding)),
                        Err(error) => {
                            let cleanup =
                                controller.disconnect_inner(Instant::now() + CLEANUP_TIMEOUT);
                            if cleanup.is_err() {
                                return Err(connect_error_after_cleanup(error, cleanup));
                            }
                        }
                    },
                    Ok(None) => {}
                    Err(error) => return Err(error),
                }
            } else {
                // Another or unknown owner: retire the identity (counting what
                // an adoption would have kept) before the fresh connect.
                registry.retire_identity(target, host_nqn, host_id, deadline)?;
            }
        }
        // Twice at most: a controller that dies in its in-capsule probe marks
        // the subsystem, and the next one is limited before it is probed. It
        // takes the mark, so a later connect tries the full size again.
        loop {
            let capped = registry.write_capped(&target.nqn)?;
            let mut controller = Self::connect_controller(
                registry,
                target,
                host_nqn,
                host_id,
                owner_incarnation,
                deadline,
            )?;
            match controller.resolve_verified(access, deadline) {
                Ok(binding) => return Ok((controller, binding)),
                Err(error) => {
                    let cleanup = controller.disconnect_inner(Instant::now() + CLEANUP_TIMEOUT);
                    if cleanup.is_err() || capped || !registry.write_capped(&target.nqn)? {
                        return Err(connect_error_after_cleanup(error, cleanup));
                    }
                }
            }
        }
    }
    /// Establish and verify the owned controller without resolving a namespace
    /// block device. Write protection runs admin commands on this controller;
    /// only the data path needs the namespace, so a subsystem shared with
    /// another host's controller must not block it.
    pub(super) fn connect_controller(
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<Self> {
        match Self::connect_controller_once(
            registry,
            target,
            host_nqn,
            host_id,
            owner_incarnation,
            deadline,
        ) {
            Ok(controller) => Ok(controller),
            Err(error) if already_connected(&error) => {
                // One bounded reconcile, then retry once only when the kernel
                // no longer tracks any controller for this identity.
                if let Some(failure) =
                    registry.already_connected_outcome(target, host_nqn, host_id, deadline)?
                {
                    return Err(failure);
                }
                Self::connect_controller_once(
                    registry,
                    target,
                    host_nqn,
                    host_id,
                    owner_incarnation,
                    deadline,
                )
            }
            Err(error) => Err(error),
        }
    }
    fn connect_controller_once(
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<Self> {
        #[cfg(test)]
        if let Some(clock) = registry.connect_clock_for_test() {
            return Self::connect_controller_once_with_clock(
                registry,
                target,
                host_nqn,
                host_id,
                owner_incarnation,
                deadline,
                move || clock(),
            );
        }
        Self::connect_controller_once_with_clock(
            registry,
            target,
            host_nqn,
            host_id,
            owner_incarnation,
            deadline,
            Instant::now,
        )
    }
    fn connect_controller_once_with_clock(
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
        mut now: impl FnMut() -> Instant,
    ) -> io::Result<Self> {
        validate_connect_target(target, host_nqn, host_id)?;
        remaining_at(deadline, now())?;
        let intent = Intent {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            owner_incarnation,
        };
        let intent_path = registry.reserve(&intent)?;
        // `reserve` persists the intent with blocking fsyncs and has no
        // deadline of its own. If the caller's deadline elapsed while it ran,
        // roll the reservation back and return the deadline error: no worker
        // exists yet, so this is not a worker-uncertain outcome.
        if let Err(error) = remaining_at(deadline, now()) {
            registry.remove_intent(&intent_path)?;
            return Err(error);
        }
        #[cfg(test)]
        if registry.take_after_reserve_loss() {
            // The controller this reserve created is gone. The intent stays
            // for reconciliation, exactly as a `create` verify loss leaves it.
            return Err(controller_lost_error());
        }
        // Kept after the worker takes its own copy: an `-EALREADY` means no
        // controller was created and the durable intent must not block the
        // bounded retry.
        let intent_cleanup = intent_path.clone();
        let worker_registry = registry.clone();
        let target_copy = intent.target;
        let worker_host_nqn = intent.host_nqn;
        // What a late return needs to remove what it left.
        let (late_target, late_host_nqn) = (target_copy.clone(), worker_host_nqn.clone());
        let late_registry = registry.clone();
        let late = LateConnect::default();
        let late_slot = Arc::clone(&late);
        let (tx, rx) = mpsc::sync_channel(0);
        std::thread::Builder::new()
            .name("live-nvme-connect".into())
            .spawn(move || {
                #[cfg(test)]
                let result = match worker_registry.pause_worker() {
                    Ok(false) => Self::create(
                        target_copy,
                        worker_host_nqn,
                        host_id,
                        worker_registry,
                        intent_path,
                    ),
                    Ok(true) => Self::late_for_test(&worker_registry, intent_path, &target_copy),
                    Err(error) => Err(error),
                };
                #[cfg(not(test))]
                let result = Self::create(
                    target_copy,
                    worker_host_nqn,
                    host_id,
                    worker_registry,
                    intent_path,
                );
                if let Err(mpsc::SendError(result)) = tx.send(result) {
                    // The caller stopped waiting. Remove what this connect
                    // left and report it, which ends the pool's block.
                    let returned = Self::settle_late_connect(
                        result,
                        &late_registry,
                        &late_target,
                        &late_host_nqn,
                        host_id,
                    );
                    // The only writer of this slot.
                    let _ = late_slot.set(returned);
                }
            })?;
        // The worker exists from here on: a timeout is a worker whose outcome
        // is unknown, not a connect that completed without effect. Recompute
        // the wait after spawn, so thread startup time is charged to the
        // caller's deadline.
        let wait = remaining_at(deadline, now())
            .map_err(|error| worker_uncertain_error(error.kind(), &late))?;
        let mut controller = match rx.recv_timeout(wait) {
            Ok(Ok(controller)) => controller,
            Ok(Err(error)) => {
                if already_connected(&error) {
                    registry.remove_intent(&intent_cleanup)?;
                    return Err(error);
                }
                if fabrics_write_failed(&error) {
                    match registry.resolve_definitive_connect_failure(target, host_nqn, host_id) {
                        Ok(true) => return Err(transient_fabrics_rejection(error)),
                        // A controller exists or sysfs could not prove absence:
                        // keep the durable intent so the pool keeps its quarantine.
                        Ok(false) | Err(_) => return Err(ambiguous_fabrics_failure(error)),
                    }
                }
                return Err(error);
            }
            // The worker may still create a controller: its intent must stay
            // sealed until it returns, not be cleared by a recovery retry.
            Err(mpsc::RecvTimeoutError::Timeout) => {
                return Err(worker_uncertain_error(io::ErrorKind::TimedOut, &late));
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(worker_uncertain_error(io::ErrorKind::InvalidData, &late));
            }
        };
        match controller.verify_queue_geometry() {
            Ok(()) => {
                controller.log_fewer_queues();
                Ok(controller)
            }
            Err(error) => Err(connect_error_after_cleanup(
                error,
                controller.disconnect_inner(Instant::now() + CLEANUP_TIMEOUT),
            )),
        }
    }
    /// Remove the controller and intent of a connect that returned after its
    /// caller gave up.
    fn settle_late_connect(
        result: io::Result<Self>,
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> LateReturn {
        let gone = match result {
            Ok(mut controller) => controller
                .disconnect_inner(Instant::now() + CLEANUP_TIMEOUT)
                .map_err(|error| {
                    eprintln!("late NVMe controller cleanup failed; intent kept: {error}");
                })
                .is_ok(),
            // `-EALREADY` created no controller; a rejected fabrics write
            // may prove the same.
            Err(error) if fabrics_write_failed(&error) && !already_connected(&error) => matches!(
                registry.resolve_definitive_connect_failure(target, host_nqn, host_id),
                Ok(true)
            ),
            Err(_) => matches!(registry.has_intent(&target.nqn, host_nqn), Ok(false)),
        };
        if gone {
            LateReturn::Gone
        } else {
            LateReturn::MayRemain
        }
    }

    /// A late success for tests: a controller that is already gone and owns
    /// the real intent.
    #[cfg(test)]
    fn late_for_test(
        registry: &LiveConnectionRegistry,
        intent_path: PathBuf,
        target: &LiveConnectTarget,
    ) -> io::Result<Self> {
        let directory = intent_path
            .parent()
            .ok_or_else(|| invalid("intent without a directory"))?;
        let mut controller = Self::deleted_for_test(registry, directory, target)?;
        controller.intent_path = intent_path;
        Ok(controller)
    }

    fn create(
        target: LiveConnectTarget,
        host_nqn: String,
        host_id: [u8; 16],
        registry: LiveConnectionRegistry,
        intent_path: PathBuf,
    ) -> io::Result<Self> {
        #[cfg(test)]
        if registry.take_connect_rejected_for_test() {
            return Err(fabrics_connect_error(io::Error::from_raw_os_error(
                libc::ECONNRESET,
            )));
        }
        let mut control = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/nvme-fabrics")
            .map_err(|error| {
                with_context(
                    "open fabrics control",
                    Path::new("/dev/nvme-fabrics"),
                    error,
                )
            })?;
        let keep_alive_tmo = registry.keep_alive_tmo();
        let options = connect_options(&target, &host_nqn, host_id, keep_alive_tmo);
        write_connect_options(&mut control, &options)?;
        let mut response = String::new();
        control.read_to_string(&mut response).map_err(|error| {
            with_context(
                "read fabrics response",
                Path::new("/dev/nvme-fabrics"),
                error,
            )
        })?;
        let instance = response
            .trim()
            .split(',')
            .find_map(|part| part.strip_prefix("instance="))
            .ok_or_else(|| invalid("missing fabrics controller instance"))?
            .parse::<u32>()
            .map_err(|_| invalid("invalid fabrics controller instance"))?;
        let name = format!("nvme{instance}");
        let controller_path = Path::new("/sys/class/nvme").join(&name);
        let directory = File::open(&controller_path).map_err(|error| {
            with_context("open owned controller sysfs", &controller_path, error)
        })?;
        let metadata = directory.metadata()?;
        let controller = Self {
            resolver: Arc::new(LiveNamespaceResolver {
                target,
                host_nqn,
                host_id,
                name,
                directory,
                inode: metadata.ino(),
                device: metadata.dev(),
                queue: OnceLock::new(),
                controller_root: PathBuf::from("/sys/class/nvme"),
                block_root: PathBuf::from("/sys/class/block"),
                udev_queue: PathBuf::from("/run/udev/queue"),
                namespace_watch: None,
                #[cfg(test)]
                test_binding_file: None,
                keep_alive_tmo,
                disks: Mutex::default(),
                inline: InlineGate::new(registry.inner.write_capped.clone()),
            }),
            instance,
            deletion: DeletionState::NotStarted,
            registry,
            intent_path,
            teardown_locks: Vec::new(),
            #[cfg(test)]
            disconnect_hook: None,
            #[cfg(test)]
            keep_alive_hook: Some(Arc::new(|_, _| {})),
            #[cfg(test)]
            after_keep_alive_hook: None,
        };
        if let Err(error) = controller.verify() {
            // An identity mismatch cannot authorize deletion of this object.
            return Err(with_context(
                "verify owned controller",
                &controller_path,
                error,
            ));
        }
        Ok(controller)
    }
}
impl LiveNamespaceResolver {
    /// What the connect-time geometry check observed on this controller. `None`
    /// before that check, so a fixture controller never reports a geometry.
    pub(crate) fn evidence(&self) -> Option<LiveControllerEvidence> {
        let (queue_count, sqsize) = *self.queue.get()?;
        Some(LiveControllerEvidence {
            queue_count,
            sqsize,
            keep_alive_tmo: self.keep_alive_tmo,
            sysfs_device: self.device,
            sysfs_inode: self.inode,
        })
    }
    /// Whether the pinned controller is verifiably not live: its state file is
    /// not `live`, its sysfs entry vanished or was reused, or its pinned
    /// directory is gone. A controller the kernel is still deleting counts as
    /// lost, because no new I/O can succeed on it.
    ///
    /// This reads sysfs, so callers run it only on an error path, after an
    /// ambiguous errno. An unreadable state is not proof of loss: it keeps the
    /// fatal verdict.
    pub(crate) fn lost(&self) -> bool {
        let pinned = self.pinned();
        if std::fs::metadata(&pinned).is_err() {
            return true;
        }
        match std::fs::metadata(self.controller_root.join(&self.name)) {
            Ok(meta) if meta.ino() == self.inode && meta.dev() == self.device => {}
            // A vanished or renumbered sysfs entry cannot be this controller.
            Ok(_) => return true,
            Err(error) if vanished(&error) => return true,
            Err(_) => return false,
        }
        match attr(&pinned.join("state")) {
            Ok(state) => state != "live",
            Err(error) => vanished(&error),
        }
    }
    fn pinned(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.directory.as_raw_fd()))
    }
    fn verify(&self) -> io::Result<()> {
        // Every failure is typed: a vanished or replaced controller is the
        // resumable lost cause, a live object with other identity facts is a
        // real mismatch. The write and read open paths classify by that cause.
        let read = |path: &Path| attr(path).map_err(lost_if_vanished);
        let p = self.pinned();
        let meta = self.directory.metadata()?;
        if meta.ino() != self.inode || meta.dev() != self.device {
            return Err(controller_lost_error());
        }
        let current = match std::fs::metadata(self.controller_root.join(&self.name)) {
            Ok(current) => current,
            // The name no longer resolves: the pinned controller is gone.
            Err(error) if vanished(&error) => return Err(controller_lost_error()),
            Err(error) => return Err(error),
        };
        if current.ino() != self.inode || current.dev() != self.device {
            // The name now resolves to a replacement, so the pinned object is
            // gone even if the path exists.
            return Err(controller_lost_error());
        }
        if read(&p.join("subsysnqn"))? != self.target.nqn
            || read(&p.join("transport"))? != transport(self.target.transport)
        {
            return Err(identity_error("controller identity changed"));
        }
        if read(&p.join("hostnqn"))? != self.host_nqn
            || read(&p.join("hostid"))? != uuid_string(self.host_id)
        {
            return Err(identity_error("controller host identity changed"));
        }
        let address = read(&p.join("address"))?;
        let mut traddr = None;
        let mut trsvcid = None;
        for field in address.split(',') {
            if let Some((k, v)) = field.split_once('=') {
                match k {
                    "traddr" => traddr = Some(v),
                    "trsvcid" => trsvcid = Some(v),
                    _ => {}
                }
            }
        }
        if traddr.and_then(|s| s.parse::<IpAddr>().ok())
            != self.target.address.parse::<IpAddr>().ok()
            || trsvcid.and_then(|s| s.parse::<u16>().ok()) != Some(self.target.service)
        {
            return Err(identity_error("controller endpoint mismatch"));
        }
        Ok(())
    }

    /// Waits, within `deadline`, until the pinned controller reports `live`.
    ///
    /// `nvme_sysfs_show_state` (drivers/nvme/host/sysfs.c, split out of
    /// core.c) reports `new`, `live`, `resetting`, `connecting`, `deleting`,
    /// `deleting (no IO)`, `dead`, or `unknown state`. A controller still
    /// connecting, resetting or starting (`new`) cannot serve a namespace open
    /// yet, and an unknown state is not proof of loss, so they keep waiting.
    /// The terminal states (`deleting`, `deleting (no IO)`, `dead`) end the
    /// wait immediately as the vanished-controller cause instead of polling
    /// until the operation deadline. Identity is re-verified on every pass, so
    /// a mismatch stays fatal, and a vanished sysfs entry stays the typed lost
    /// cause.
    fn wait_live(&self, deadline: Instant) -> io::Result<()> {
        loop {
            remaining(deadline)?;
            self.verify()?;
            match attr(&self.pinned().join("state")) {
                Ok(state) if state == "live" => return Ok(()),
                Ok(state) if matches!(state.as_str(), "deleting" | "deleting (no IO)" | "dead") => {
                    return Err(controller_lost_error());
                }
                Ok(_) => {}
                Err(error) if vanished(&error) => return Err(controller_lost_error()),
                Err(error) => return Err(error),
            }
            // The same bounded poll the namespace scan uses: a namespace of a
            // controller that is still connecting may need the connect window.
            std::thread::sleep(remaining(deadline)?.min(Duration::from_millis(20)));
        }
    }

    /// Resolve the single namespace owned by this controller, then perform the
    /// block, NVMe identity, geometry, access and transport verification.
    pub(crate) fn resolve_namespace(
        &self,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<LiveNamespaceBinding> {
        let (path, dev) =
            self.wait_for_namespace_watch_and_disk(expected_nsid, expected_uuid, deadline)?;
        #[cfg(test)]
        if let Some(test_file) = &self.test_binding_file {
            if access == LiveNamespaceAccess::ReadWrite
                && self.target.transport == NvmeofTransport::Rdma
            {
                self.inline.admit_double(&self.target.nqn)?;
            }
            return Ok(LiveNamespaceBinding {
                namespace_path: test_file.clone(),
                transport: self.target.transport,
                nqn: self.target.nqn.clone(),
                uuid: expected_uuid,
                nsid: expected_nsid,
                bytes: self.target.bytes,
                block_size: self.target.block_size,
                access,
            });
        }
        let file = wait_for_device(
            "open namespace device",
            &path,
            &self.name,
            DeviceNode::Namespace,
            deadline,
            || self.verify(),
            || OpenOptions::new().read(true).open(&path),
        )?;
        let meta = file.metadata()?;
        if !meta.file_type().is_block_device() || sys::device_number(meta.rdev()) != dev {
            return Err(invalid("namespace device number mismatch"));
        }
        if access == LiveNamespaceAccess::ReadOnly {
            let readonly: libc::c_int = 1;
            // SAFETY: BLKROSET reads an initialized integer while fd is live.
            if unsafe { libc::ioctl(file.as_raw_fd(), 0x125d, &readonly) } < 0 {
                return Err(with_context(
                    "set namespace read-only",
                    &path,
                    io::Error::last_os_error(),
                ));
            }
        }
        drop(file);
        let binding = LiveNamespaceBinding {
            namespace_path: path,
            transport: self.target.transport,
            nqn: self.target.nqn.clone(),
            uuid: expected_uuid,
            nsid: expected_nsid,
            bytes: self.target.bytes,
            block_size: self.target.block_size,
            access,
        };
        let file = wait_for_device(
            "open verified namespace",
            &binding.namespace_path,
            &self.name,
            DeviceNode::Namespace,
            deadline,
            || self.verify(),
            || LiveNamespace::open_device(&binding),
        )?;
        let namespace = LiveNamespace::verify_opened_device(&binding, file)?;
        if access == LiveNamespaceAccess::ReadWrite && binding.transport == NvmeofTransport::Rdma {
            self.inline.admit_writer(
                &binding.nqn,
                &mut KernelProbe {
                    resolver: self,
                    file: &namespace.file,
                    namespace_path: &binding.namespace_path,
                    nsid: binding.nsid,
                    uuid: binding.uuid,
                    block_size: binding.block_size,
                    deadline,
                },
            )?;
        }
        drop(namespace);
        self.verify()?;
        Ok(binding)
    }

    /// Open the namespace event watch, or enter bounded-rescan degraded mode
    /// when the kernel cannot deliver block/NVMe uevents to this process.
    fn open_namespace_watch(&self) -> Option<Box<dyn NamespaceWatch>> {
        let opened = match &self.namespace_watch {
            Some(factory) => factory(),
            None => {
                if !sysfs::uevents_reachable() {
                    Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "kernel uevents are not delivered to this process's user namespace",
                    ))
                } else {
                    sysfs::kernel_namespace_watch()
                }
            }
        };
        match opened {
            Ok(watch) => Some(watch),
            Err(error) => {
                sysfs::note_namespace_watch_degraded(&error.to_string());
                None
            }
        }
    }

    fn wait_for_namespace_watch_and_disk(
        &self,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<(PathBuf, String)> {
        let mut watch = self.open_namespace_watch();
        self.wait_for_namespace_disk(expected_nsid, expected_uuid, deadline, watch.as_deref_mut())
    }

    /// Wait for this controller's expected namespace disk and return its
    /// `/dev` path and sysfs device number. Every pass proves the pinned
    /// controller is still `live`; a vanish is the typed lost cause and fails
    /// immediately. With a kernel watch between passes it blocks until a
    /// namespace/controller event or the operation deadline; when the watch is
    /// unavailable it rescans with exponential backoff capped at 20 ms until
    /// the operation deadline. There is no fixed appear window. A disk that
    /// stays away makes it ask the controller to scan again, see
    /// [`NamespaceRescan`].
    fn wait_for_namespace_disk(
        &self,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
        deadline: Instant,
        watch: Option<&mut (dyn NamespaceWatch + 'static)>,
    ) -> io::Result<(PathBuf, String)> {
        let mut rescan = NamespaceRescan::new();
        self.scan_until_namespace_disk(expected_nsid, expected_uuid, deadline, watch, &mut rescan)
            .map_err(|error| rescan.explain(error))
    }

    fn scan_until_namespace_disk(
        &self,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
        deadline: Instant,
        mut watch: Option<&mut (dyn NamespaceWatch + 'static)>,
        rescan: &mut NamespaceRescan,
    ) -> io::Result<(PathBuf, String)> {
        let mut backoff = Duration::from_millis(1);
        loop {
            remaining(deadline).map_err(|_| namespace_appear_timeout())?;
            // A leftover controller from a killed process can read live while
            // the kernel still connects its replacement; wait for readiness
            // instead of letting its disk reach the verify and fail fatally.
            if let Err(error) = self.wait_live(deadline) {
                if error.kind() == io::ErrorKind::TimedOut {
                    return Err(namespace_appear_timeout());
                }
                return Err(error);
            }
            if let Some(known) = self.indexed_disk(expected_nsid, expected_uuid)? {
                return Ok(known);
            }
            let ctrl = std::fs::canonicalize(self.pinned()).map_err(lost_if_vanished)?;
            let mut candidates = self.scan_disks(&ctrl, expected_nsid, expected_uuid)?;
            if candidates.len() > 1 {
                return Err(invalid("ambiguous namespace"));
            }
            if let Some(candidate) = candidates.pop() {
                return Ok(candidate);
            }
            // Prove the controller is still alive before blocking; a vanish
            // during the scan fails fast as the lost-controller cause.
            if let Err(error) = self.wait_live(deadline) {
                if error.kind() == io::ErrorKind::TimedOut {
                    return Err(namespace_appear_timeout());
                }
                return Err(error);
            }
            rescan.request_if_due(&self.pinned());
            match watch.as_deref_mut() {
                Some(watch) => {
                    let wake = rescan.wake_by(deadline);
                    match watch.wait(&self.name, wake) {
                        Ok(()) => backoff = Duration::from_millis(1),
                        // The next request is due, not the deadline.
                        Err(error)
                            if error.kind() == io::ErrorKind::TimedOut && wake < deadline => {}
                        Err(error) => return Err(error),
                    }
                }
                None => {
                    let wait = remaining(deadline)
                        .map_err(|_| namespace_appear_timeout())?
                        .min(backoff);
                    std::thread::sleep(wait);
                    backoff = (backoff * 2).min(Duration::from_millis(20));
                }
            }
        }
    }
    /// The indexed disk of `nsid`, if its attributes still name the expected
    /// namespace. A stale entry is dropped and the caller scans.
    fn indexed_disk(&self, nsid: u32, uuid: [u8; 16]) -> io::Result<Option<(PathBuf, String)>> {
        let known = self.disk_index()?.by_nsid.get(&nsid).cloned();
        let Some((name, p)) = known else {
            return Ok(None);
        };
        let uuid = uuid_string(uuid);
        let current = scan_attribute(&p.join("nsid"))?.is_some_and(|id| id.parse() == Ok(nsid))
            && scan_attribute(&p.join("uuid"))?.is_some_and(|actual| actual == uuid)
            && scan_attribute(&p.join("wwid"))?.is_some_and(|wwid| wwid == format!("uuid.{uuid}"));
        let dev = if current {
            scan_attribute(&p.join("dev"))?
        } else {
            None
        };
        if dev.is_none() {
            self.disk_index()?.by_nsid.remove(&nsid);
        }
        Ok(dev.map(|dev| (Path::new("/dev").join(name), dev)))
    }

    /// Scan for this controller's disks, index all of them, and return the ones
    /// that are the expected namespace.
    fn scan_disks(
        &self,
        ctrl: &Path,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
    ) -> io::Result<Vec<(PathBuf, String)>> {
        let prefix = self.disk_index()?.prefix.clone();
        let disks = owned_visible_disks(&self.block_root, ctrl, &self.name, |name| {
            prefix
                .as_ref()
                .is_none_or(|prefix| name.starts_with(prefix))
        })
        .map_err(lost_if_vanished)?;
        let mut candidates = Vec::new();
        for OwnedDisk { name, sysfs: p, .. } in disks {
            let Some(nsid) = scan_attribute(&p.join("nsid"))? else {
                continue;
            };
            let nsid = nsid
                .parse::<u32>()
                .map_err(|_| invalid("invalid namespace id"))?;
            {
                let mut index = self.disk_index()?;
                if index.prefix.is_none() {
                    index.prefix = name.rfind('n').map(|end| name[..=end].to_owned());
                }
                index.by_nsid.insert(nsid, (name.clone(), p.clone()));
            }
            if nsid != expected_nsid {
                continue;
            }
            let Some(actual_uuid) = scan_attribute(&p.join("uuid"))? else {
                continue;
            };
            let Some(wwid) = scan_attribute(&p.join("wwid"))? else {
                continue;
            };
            let uuid = uuid_string(expected_uuid);
            if actual_uuid != uuid || wwid != format!("uuid.{uuid}") {
                return Err(invalid("namespace UUID mismatch"));
            }
            let Some(dev) = scan_attribute(&p.join("dev"))? else {
                continue;
            };
            candidates.push((Path::new("/dev").join(name), dev));
        }
        Ok(candidates)
    }

    fn disk_index(&self) -> io::Result<MutexGuard<'_, DiskIndex>> {
        self.disks
            .lock()
            .map_err(|_| invalid("namespace disk index poisoned"))
    }

    /// Locks every visible namespace disk of this controller for teardown. A
    /// controller already gone has no paths left whose removal a scan could race.
    fn lock_owned_disks(&self, deadline: Instant) -> io::Result<Vec<File>> {
        let controller = self.controller_root.join(&self.name);
        if original_removed(&controller, self.device, self.inode)? {
            return Ok(Vec::new());
        }
        let ctrl = match std::fs::canonicalize(self.pinned()) {
            Ok(path) => path,
            Err(error) if vanished(&error) => return Ok(Vec::new()),
            Err(error) => {
                return Err(with_context("resolve owned controller", &controller, error));
            }
        };
        lock_controller_disks(
            &self.block_root,
            Path::new("/dev"),
            &ctrl,
            &self.name,
            deadline,
        )
    }
}
impl LiveController {
    fn pinned(&self) -> PathBuf {
        self.resolver.pinned()
    }
    fn verify(&self) -> io::Result<()> {
        self.resolver.verify()
    }
    pub(crate) fn resolver(&self) -> Arc<LiveNamespaceResolver> {
        self.resolver.clone()
    }
    pub fn resolve_verified(
        &mut self,
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<LiveNamespaceBinding> {
        self.resolver.resolve_namespace(
            self.resolver.target.nsid,
            self.resolver.target.uuid,
            access,
            deadline,
        )
    }
    fn verify_queue_geometry(&self) -> io::Result<()> {
        self.verify()?;
        self.record_queue_geometry(&self.pinned())?;
        self.verify()
    }
    /// Say so when the host or the target gave fewer queues than asked.
    fn log_fewer_queues(&self) {
        let target = &self.resolver.target;
        let asked = target.geometry.io_queues;
        if let Some(&(queue_count, _)) = self.resolver.queue.get()
            && queue_count <= asked
        {
            eprintln!(
                "live NVMe controller {} ({}): {} of {asked} I/O queues granted; reads use those (`archive_io_queues` sets the count)",
                self.resolver.name,
                target.nqn,
                queue_count - 1,
            );
        }
    }
    /// Checks the geometry under `path` and keeps what it observed. Recorded
    /// once per controller lifetime: a reconnect creates a new resolver.
    fn record_queue_geometry(&self, path: &Path) -> io::Result<()> {
        let floor = self.registry.inner.io_queue_floor;
        let observed = verify_queue_geometry(path, self.resolver.target.geometry, floor)?;
        self.resolver
            .queue
            .set(observed)
            .map_err(|_| invalid("controller queue geometry recorded twice"))
    }
    /// Write-protect another namespace of the same subsystem. The namespace is
    /// identified through this controller's admin queue, never through the
    /// namespace block device: the kernel may group several host controllers
    /// under one subsystem, which is exactly the case write protection fences.
    pub(super) fn set_read_only_member(
        &mut self,
        nsid: u32,
        uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<()> {
        if nsid == 0 || uuid == [0; 16] {
            return Err(invalid("invalid namespace identity"));
        }
        self.set_read_only_admin(nsid, uuid, deadline)
    }
    /// Runs the write-protection sequence on the owned controller's admin
    /// queue: the namespace identity proof, Set Features (FID 0x84), and the
    /// identify read-back. The UUID descriptor proves the nsid belongs to the
    /// expected namespace of this subsystem, and the identify write-protect
    /// bit proves the policy is applied.
    fn set_read_only_admin(
        &mut self,
        nsid: u32,
        uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<()> {
        let (file, controller_path) = self.open_admin_device(deadline)?;
        write_protect_namespace(
            &mut KernelWriteProtectAdmin {
                file: &file,
                controller_path: &controller_path,
            },
            nsid,
            uuid,
            deadline,
        )?;
        self.verify()
    }
    /// Opens the controller's admin character device without waiting for a
    /// device node. A controller delete must not block on a missing node; a
    /// failed open is logged and the delete proceeds.
    fn open_admin_device_now(&self) -> io::Result<(File, PathBuf)> {
        let controller_path = Path::new("/dev").join(&self.resolver.name);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&controller_path)
            .map_err(|error| {
                with_context("open controller admin device", &controller_path, error)
            })?;
        let metadata = file.metadata()?;
        let device = sys::device_number(metadata.rdev());
        if !metadata.file_type().is_char_device() || device != attr(&self.pinned().join("dev"))? {
            return Err(invalid("controller device number mismatch"));
        }
        self.verify()?;
        Ok((file, controller_path))
    }
    /// Opens the controller's admin character device and verifies that it is
    /// still the pinned controller of this connection.
    fn open_admin_device(&self, deadline: Instant) -> io::Result<(File, PathBuf)> {
        let controller_path = Path::new("/dev").join(&self.resolver.name);
        let _ = wait_for_device(
            "open controller admin device",
            &controller_path,
            &self.resolver.name,
            DeviceNode::Controller,
            deadline,
            || self.verify(),
            || {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&controller_path)
            },
        )?;
        self.open_admin_device_now()
    }
    /// The caller must first close and drain all namespace users. A live
    /// controller with exported namespaces raises KATO and extends the delete
    /// deadline; a lost or empty controller keeps the caller's deadline.
    pub fn disconnect(&mut self, deadline: Instant) -> io::Result<()> {
        remaining(deadline)?;
        self.disconnect_inner(deadline)
    }
    /// Whether this teardown will need the batch's udev settle. A controller
    /// already retired or already holding teardown locks skips the pre-delete
    /// wait in `retire`.
    pub(super) fn needs_udev_settle(&self) -> bool {
        self.deletion == DeletionState::NotStarted && self.teardown_locks.is_empty()
    }
    /// Wait once for the shared udev queue before a batch of controller
    /// deletes. The per-controller delete waits in `retire` are skipped by
    /// `disconnect_after_udev_settle`.
    pub(super) fn settle_udev(&self, deadline: Instant) -> io::Result<()> {
        wait_for_udev_idle_at(&self.resolver.udev_queue, deadline)
    }
    /// Disconnect after the caller settled the shared udev queue for the
    /// batch, so one controller's event backlog cannot consume another
    /// controller's deadline.
    pub(super) fn disconnect_after_udev_settle(&mut self, deadline: Instant) -> io::Result<()> {
        remaining(deadline)?;
        #[cfg(test)]
        if let Some(hook) = &self.disconnect_hook {
            return hook(deadline);
        }
        self.retire_with_udev_settle(deadline, true)?;
        self.registry.remove_intent(&self.intent_path)
    }
    /// Counts the visible namespace disks of this controller for sizing the
    /// delete keep-alive and deadline. A vanished controller has none left.
    fn namespace_count_for_delete(&self) -> io::Result<u32> {
        let controller = self.resolver.controller_root.join(&self.resolver.name);
        if original_removed(&controller, self.resolver.device, self.resolver.inode)? {
            return Ok(0);
        }
        let ctrl = match std::fs::canonicalize(self.pinned()) {
            Ok(path) => path,
            Err(error) if vanished(&error) => return Ok(0),
            Err(error) => {
                return Err(with_context("resolve owned controller", &controller, error));
            }
        };
        let mut nsids = std::collections::BTreeSet::new();
        for disk in owned_visible_disks(
            &self.resolver.block_root,
            &ctrl,
            &self.resolver.name,
            |_| true,
        )? {
            if let Some(nsid) = scan_attribute(&disk.sysfs.join("nsid"))?
                && let Ok(nsid) = nsid.parse::<u32>()
            {
                nsids.insert(nsid);
            }
        }
        Ok(u32::try_from(nsids.len()).unwrap_or(u32::MAX))
    }

    /// Test-only view of the delete namespace count.
    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn namespace_count_for_test(&self) -> io::Result<u32> {
        self.namespace_count_for_delete()
    }

    /// Raises the target keep-alive before a delete so nvmet does not expire
    /// the controller while the host removes its namespaces. A lost controller
    /// and an empty controller skip the raise; a failed namespace count uses
    /// the maximum KATO. A failed command is logged by the caller and the
    /// delete proceeds as before.
    fn raise_keep_alive_for_delete(
        &self,
        deadline: Instant,
        namespaces: Option<u32>,
    ) -> io::Result<()> {
        let Some(keep_alive) = delete_keep_alive_for(namespaces, self.resolver.lost()) else {
            return Ok(());
        };
        #[cfg(test)]
        if let Some(hook) = &self.keep_alive_hook {
            hook(deadline, keep_alive);
            return Ok(());
        }
        let (file, controller_path) = self.open_admin_device_now()?;
        set_keep_alive_timer(&file, &controller_path, keep_alive, deadline)
    }
    fn delete_owned(&mut self, deadline: Instant, namespaces: Option<u32>) -> io::Result<()> {
        let controller_path = self.resolver.controller_root.join(&self.resolver.name);
        let delete_path = self.pinned().join("delete_controller");
        let mut state = self.deletion;
        let result = retire_controller_with_before_delete(
            &mut state,
            &controller_path,
            PinnedIdentity {
                device: self.resolver.device,
                inode: self.resolver.inode,
            },
            deadline,
            || self.verify(),
            || {
                if let Err(error) = self.raise_keep_alive_for_delete(deadline, namespaces) {
                    let keep_alive = delete_keep_alive_for(namespaces, self.resolver.lost())
                        .unwrap_or(DELETE_KEEP_ALIVE_MAX_SECS);
                    eprintln!(
                        "live controller {}: Set Features KATO {keep_alive}s before delete failed; proceeding: {error}",
                        self.resolver.name
                    );
                }
                #[cfg(test)]
                if let Some(hook) = &self.after_keep_alive_hook {
                    hook();
                }
                Ok(())
            },
            || {
                std::fs::write(&delete_path, b"1").map_err(|error| {
                    // Preserve ENODEV until retirement classifies the teardown race.
                    if vanished(&error) {
                        error
                    } else {
                        with_context("delete owned controller", &delete_path, error)
                    }
                })
            },
        );
        self.deletion = state;
        result
    }
    /// Waits, within a short bound, for the expected namespace disk to appear
    /// before the controller is removed. The removal must not run before the
    /// kernel's deferred namespace scan has created the disk, or the scan's
    /// partition reads can find the last path gone.
    pub(super) fn settle_namespace(&mut self, deadline: Instant) -> io::Result<()> {
        let cap = deadline.min(Instant::now() + NAMESPACE_SETTLE_CAP);
        let nsid = self.resolver.target.nsid.to_string();
        loop {
            let pinned = self.pinned();
            let ctrl = match std::fs::canonicalize(&pinned) {
                Ok(ctrl) => ctrl,
                Err(error) if vanished(&error) => return Ok(()),
                Err(error) => {
                    return Err(with_context("resolve owned controller", &pinned, error));
                }
            };
            for disk in owned_visible_disks(
                &self.resolver.block_root,
                &ctrl,
                &self.resolver.name,
                |_| true,
            )? {
                if scan_attribute(&disk.sysfs.join("nsid"))?.as_deref() == Some(nsid.as_str()) {
                    return Ok(());
                }
            }
            if self.resolver.lost() {
                return Ok(());
            }
            let now = Instant::now();
            if now >= cap {
                return Ok(());
            }
            std::thread::sleep((cap - now).min(Duration::from_millis(20)));
        }
    }
    /// Locks the namespace disks (see `lock_controller_disks`) before issuing
    /// the delete, and releases them once the controller is gone.
    fn retire(&mut self, deadline: Instant) -> io::Result<()> {
        self.retire_with_udev_settle(deadline, false)
    }
    fn retire_with_udev_settle(&mut self, deadline: Instant, udev_settled: bool) -> io::Result<()> {
        let resolver = self.resolver.clone();
        let lost = self.resolver.lost();
        let namespaces = if self.deletion == DeletionState::Gone || lost {
            Some(0)
        } else {
            match self.namespace_count_for_delete() {
                Ok(count) => Some(count),
                Err(error) => {
                    eprintln!(
                        "live controller {}: namespace count for delete deadline failed: {error}",
                        self.resolver.name
                    );
                    None
                }
            }
        };
        let deadline = delete_deadline_for(deadline, Instant::now(), namespaces, lost);
        let mut locks = std::mem::take(&mut self.teardown_locks);
        let result = retire_locked(
            &mut locks,
            self.deletion == DeletionState::NotStarted,
            || {
                // A namespace change can leave a probe reading block 0 after
                // the admin command returned. Let udev finish before locking;
                // a batch shutdown settles the shared queue once before any
                // worker starts.
                if !udev_settled {
                    wait_for_udev_idle_at(&resolver.udev_queue, deadline)?;
                }
                resolver.lock_owned_disks(deadline)
            },
            || self.delete_owned(deadline, namespaces),
        );
        self.teardown_locks = locks;
        result
    }
    fn disconnect_inner(&mut self, deadline: Instant) -> io::Result<()> {
        self.retire_with_udev_settle(deadline, false)?;
        self.registry.remove_intent(&self.intent_path)
    }
}
#[cfg(test)]
impl LiveNamespaceResolver {
    /// Looks for the controller below `root` instead of `/sys/class/nvme`, so
    /// that a test can show a stand-in controller as live.
    pub(super) fn set_controller_root_for_test(&mut self, root: PathBuf) {
        self.controller_root = root;
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl LiveController {
    /// A controller whose kernel object is already gone, so `disconnect` only
    /// retires its (absent) intent. For controller-pool state tests.
    pub(super) fn deleted_for_test(
        registry: &LiveConnectionRegistry,
        sysfs_stand_in: &Path,
        target: &LiveConnectTarget,
    ) -> io::Result<Self> {
        let directory = File::open(sysfs_stand_in)?;
        let metadata = directory.metadata()?;
        Ok(Self {
            resolver: Arc::new(LiveNamespaceResolver {
                target: target.clone(),
                host_nqn: "nqn.2026-01.test:host".into(),
                host_id: [2; 16],
                name: "nvme-test".into(),
                inode: metadata.ino(),
                device: metadata.dev(),
                directory,
                queue: OnceLock::new(),
                controller_root: PathBuf::from("/sys/class/nvme"),
                block_root: PathBuf::from("/sys/class/block"),
                udev_queue: PathBuf::from("/run/udev/queue"),
                namespace_watch: None,
                #[cfg(test)]
                test_binding_file: None,
                keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
                disks: Mutex::default(),
                inline: Default::default(),
            }),
            instance: 0,
            deletion: DeletionState::Gone,
            registry: registry.clone(),
            intent_path: sysfs_stand_in.join("no-intent"),
            teardown_locks: Vec::new(),
            #[cfg(test)]
            disconnect_hook: None,
            #[cfg(test)]
            keep_alive_hook: Some(Arc::new(|_, _| {})),
            #[cfg(test)]
            after_keep_alive_hook: None,
        })
    }

    #[cfg(test)]
    pub(super) fn set_disconnect_hook_for_test(
        &mut self,
        hook: Arc<dyn Fn(Instant) -> io::Result<()> + Send + Sync>,
    ) {
        self.disconnect_hook = Some(hook);
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn set_after_keep_alive_hook_for_test(&mut self, hook: Arc<dyn Fn() + Send + Sync>) {
        self.after_keep_alive_hook = Some(hook);
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn clear_keep_alive_hook_for_test(&mut self) {
        self.keep_alive_hook = None;
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn name_for_test(&self) -> &str {
        &self.resolver.name
    }

    /// A test controller whose delete would still wait for the batch udev
    /// settle, but whose sysfs path is absent so the actual delete is a no-op.
    #[cfg(test)]
    pub(super) fn deferred_for_test(
        registry: &LiveConnectionRegistry,
        sysfs_stand_in: &Path,
        target: &LiveConnectTarget,
    ) -> io::Result<Self> {
        let mut controller = Self::deleted_for_test(registry, sysfs_stand_in, target)?;
        let directory = controller.resolver.directory.try_clone()?;
        let inode = controller.resolver.inode;
        let device = controller.resolver.device;
        controller.deletion = DeletionState::NotStarted;
        controller.resolver = Arc::new(LiveNamespaceResolver {
            target: target.clone(),
            host_nqn: "nqn.2026-01.test:host".into(),
            host_id: [2; 16],
            name: "nvme-test".into(),
            directory,
            inode,
            device,
            queue: OnceLock::new(),
            controller_root: PathBuf::from("/sys/class/nvme"),
            block_root: PathBuf::from("/sys/class/block"),
            udev_queue: registry.inner.udev_queue.clone(),
            namespace_watch: None,
            #[cfg(test)]
            test_binding_file: None,
            keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
            disks: Mutex::default(),
            inline: Default::default(),
        });
        Ok(controller)
    }
}
/// NVMe admin passthrough ioctl request number (`NVME_IOCTL_ADMIN_CMD`).
const NVME_IOCTL_ADMIN_CMD: libc::c_ulong = 0xc048_4e41;
/// NVMe admin Set Features opcode.
const NVME_ADMIN_SET_FEATURES: u8 = 0x09;
/// NVMe admin Get Features opcode.
#[cfg(all(test, target_os = "linux"))]
const NVME_ADMIN_GET_FEATURES: u8 = 0x0a;
/// NVMe Keep Alive Timer feature identifier.
const NVME_FEAT_KEEP_ALIVE_TIMER: u32 = 0x0f;

/// Set the controller's Keep Alive Timer feature (FID 0x0F) to
/// `keep_alive_secs` seconds. nvmet restarts its traffic keep-alive timer with
/// the new value, so a controller delete can outlast namespace removal.
fn set_keep_alive_timer(
    file: &File,
    controller_path: &Path,
    keep_alive_secs: u32,
    deadline: Instant,
) -> io::Result<()> {
    let ms = remaining(deadline)?
        .min(Duration::from_secs(5))
        .as_millis()
        .clamp(1, u32::MAX as u128) as u32;
    let mut cmd = NvmeAdminCommand {
        opcode: NVME_ADMIN_SET_FEATURES,
        nsid: 0,
        cdw10: NVME_FEAT_KEEP_ALIVE_TIMER,
        cdw11: keep_alive_secs.saturating_mul(1_000),
        timeout_ms: ms,
        ..Default::default()
    };
    // SAFETY: `cmd` is a `#[repr(C)]` `nvme_passthru_cmd` with the exact
    // layout the kernel expects; `file` is the open controller admin char
    // device; the ioctl is synchronous and reads/writes only `cmd`.
    let status = unsafe { libc::ioctl(file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut cmd) };
    if status < 0 {
        return Err(with_context(
            "controller keep-alive Set Features admin command",
            controller_path,
            io::Error::last_os_error(),
        ));
    }
    if status != 0 {
        return Err(invalid("controller keep-alive Set Features failed"));
    }
    Ok(())
}

/// Sets the controller's Keep Alive Timer feature (FID 0x0F) to
/// `keep_alive_secs` seconds. The negative-control kernel test uses this to
/// lower the target timer before a delete with the raise disabled.
#[cfg(all(test, target_os = "linux"))]
pub(super) fn set_keep_alive_timer_for_test(
    controller_name: &str,
    keep_alive_secs: u32,
    deadline: Instant,
) -> io::Result<()> {
    let controller_path = Path::new("/dev").join(controller_name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&controller_path)
        .map_err(|error| with_context("open controller admin device", &controller_path, error))?;
    set_keep_alive_timer(&file, &controller_path, keep_alive_secs, deadline)
}

/// Reads the controller's Keep Alive Timer feature (FID 0x0F) in milliseconds.
/// nvmet returns `ctrl->kato * 1000`, so a successful Set Features is visible
/// here before the delete store.
#[cfg(all(test, target_os = "linux"))]
pub(super) fn get_keep_alive_timer(controller_name: &str) -> io::Result<u32> {
    let controller_path = Path::new("/dev").join(controller_name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&controller_path)
        .map_err(|error| with_context("open controller admin device", &controller_path, error))?;
    let mut cmd = NvmeAdminCommand {
        opcode: NVME_ADMIN_GET_FEATURES,
        nsid: 0,
        cdw10: NVME_FEAT_KEEP_ALIVE_TIMER,
        timeout_ms: 5_000,
        ..Default::default()
    };
    // SAFETY: `cmd` is a `#[repr(C)]` `nvme_passthru_cmd` with the exact
    // layout the kernel expects; `file` is the open controller admin char
    // device; the ioctl is synchronous and reads/writes only `cmd`.
    let status = unsafe { libc::ioctl(file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut cmd) };
    if status < 0 {
        return Err(with_context(
            "controller keep-alive Get Features admin command",
            &controller_path,
            io::Error::last_os_error(),
        ));
    }
    if status != 0 {
        return Err(invalid("controller keep-alive Get Features failed"));
    }
    Ok(cmd.result)
}

/// Identify Namespace (`cns` 0) or its Identification Descriptor List (`cns`
/// 0x03) on a controller's admin queue. The nsid is scoped to the subsystem
/// the verified controller is attached to, so no block device or subsystem
/// controller count is involved.
fn identify_namespace(
    file: &File,
    controller_path: &Path,
    nsid: u32,
    cns: u32,
    deadline: Instant,
) -> io::Result<[u8; 4096]> {
    let mut identify = [0u8; 4096];
    let ms = remaining(deadline)?.as_millis().clamp(1, u32::MAX as u128) as u32;
    let mut cmd = NvmeAdminCommand {
        opcode: 0x06,
        nsid,
        addr: identify.as_mut_ptr() as u64,
        data_len: 4096,
        cdw10: cns,
        timeout_ms: ms,
        ..Default::default()
    };
    // SAFETY: the command matches nvme_passthru_cmd, its data_len matches the
    // live 4096-byte identify buffer, and the ioctl is synchronous.
    let status = unsafe { libc::ioctl(file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut cmd) };
    if status < 0 {
        return Err(with_context(
            "namespace identify admin command",
            controller_path,
            io::Error::last_os_error(),
        ));
    }
    if status != 0 {
        return Err(invalid("namespace identify failed"));
    }
    Ok(identify)
}

/// The admin queue commands namespace write protection issues. A test double
/// implements it, so the sequence below runs without a kernel controller.
pub(super) trait WriteProtectAdmin {
    /// Identify Namespace Identification Descriptor List (`cns` 0x03) or
    /// Identify Namespace (`cns` 0).
    fn identify(&mut self, nsid: u32, cns: u32, deadline: Instant) -> io::Result<[u8; 4096]>;
    /// Set Features for the namespace: `fid` in CDW10, `value` in CDW11.
    fn set_features(
        &mut self,
        nsid: u32,
        fid: u32,
        value: u32,
        deadline: Instant,
    ) -> io::Result<()>;
}

/// Prove the namespace identity, apply write protection, then prove the device
/// applied it (identify byte 99 bit 0). One body serves the kernel admin queue
/// and its test double, so a wrong order or a missing read-back fails both.
pub(super) fn write_protect_namespace(
    admin: &mut impl WriteProtectAdmin,
    nsid: u32,
    uuid: [u8; 16],
    deadline: Instant,
) -> io::Result<()> {
    let descriptors = admin.identify(nsid, 0x03, deadline)?;
    if namespace_uuid(&descriptors) != Some(uuid) {
        return Err(invalid("namespace identify UUID mismatch"));
    }
    admin.set_features(nsid, 0x84, 1, deadline)?;
    let after = admin.identify(nsid, 0, deadline)?;
    if after[99] & 1 == 0 {
        return Err(invalid("namespace write protection not applied"));
    }
    Ok(())
}

/// The kernel admin queue of one owned controller.
struct KernelWriteProtectAdmin<'a> {
    file: &'a File,
    controller_path: &'a Path,
}

impl WriteProtectAdmin for KernelWriteProtectAdmin<'_> {
    fn identify(&mut self, nsid: u32, cns: u32, deadline: Instant) -> io::Result<[u8; 4096]> {
        identify_namespace(self.file, self.controller_path, nsid, cns, deadline)
    }

    fn set_features(
        &mut self,
        nsid: u32,
        fid: u32,
        value: u32,
        deadline: Instant,
    ) -> io::Result<()> {
        let ms = remaining(deadline)?.as_millis().clamp(1, u32::MAX as u128) as u32;
        let mut cmd = NvmeAdminCommand {
            opcode: 0x09,
            nsid,
            cdw10: fid,
            cdw11: value,
            timeout_ms: ms,
            ..Default::default()
        };
        // SAFETY: the command matches nvme_passthru_cmd and remains valid for the synchronous ioctl.
        let status = unsafe { libc::ioctl(self.file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut cmd) };
        if status < 0 {
            return Err(with_context(
                "namespace write-protection admin command",
                self.controller_path,
                io::Error::last_os_error(),
            ));
        }
        if status != 0 {
            return Err(invalid("namespace write protection failed"));
        }
        Ok(())
    }
}

/// The namespace UUID from an Identify Namespace Identification Descriptor
/// List (`cns` 0x03). Linux nvmet reports the configfs `device_uuid` as a
/// 16-byte UUID descriptor; Identify Namespace itself starts with the size and
/// capacity, so it cannot prove the namespace identity.
fn namespace_uuid(descriptors: &[u8]) -> Option<[u8; 16]> {
    let mut rest = descriptors;
    while rest.len() >= 4 {
        let kind = rest[0];
        let len = usize::from(rest[1]);
        if len == 0 || rest.len() < 4 + len {
            return None;
        }
        if kind == 0x03 && len == 16 {
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(&rest[4..20]);
            return Some(uuid);
        }
        rest = &rest[4 + len..];
    }
    None
}
#[repr(C)]
#[derive(Default)]
struct NvmeAdminCommand {
    opcode: u8,
    flags: u8,
    reserved: u16,
    nsid: u32,
    cdw2: u32,
    cdw3: u32,
    metadata: u64,
    addr: u64,
    metadata_len: u32,
    data_len: u32,
    cdw10: u32,
    cdw11: u32,
    cdw12: u32,
    cdw13: u32,
    cdw14: u32,
    cdw15: u32,
    timeout_ms: u32,
    result: u32,
}
