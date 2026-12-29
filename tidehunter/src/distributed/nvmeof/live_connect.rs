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

mod admin;
mod controller;
mod disks;
mod errors;
#[cfg_attr(test, path = "live_connect/tests/hooks.rs")]
mod hooks;
pub(super) mod inline;
#[cfg(any(test, feature = "test-utils"))]
mod local_fixture;
mod registry;
mod resolver;
mod retry;
mod sysfs;
mod teardown;
mod watch;

#[cfg(test)]
pub(super) mod tests;
#[cfg(test)]
pub(crate) use tests::access::*;

pub(super) use admin::*;
pub(crate) use errors::*;
pub use registry::LiveConnectionRegistry;
pub(crate) use registry::RegistryMode;
pub(crate) use retry::*;
pub(crate) use sysfs::namespace_rescan_requests_total;
pub(super) use teardown::*;
pub(crate) use watch::{NamespaceWatch, NamespaceWatchFactory, namespace_watch_degraded_total};

use controller::*;
use disks::*;
use hooks::{ControllerHooks, RegistryHooks, ResolverHooks};
use inline::{InlineGate, KernelProbe};
use registry::*;
use sysfs::*;
use watch::*;

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(30);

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
    hooks: ControllerHooks,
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
    /// The keep-alive the connect requested for this controller.
    keep_alive_tmo: u32,
    /// Disks of this controller found by earlier scans.
    disks: Mutex<DiskIndex>,
    /// No writable namespace is handed out before its proof of in-capsule writes.
    inline: InlineGate,
    hooks: ResolverHooks,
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
