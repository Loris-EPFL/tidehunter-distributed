//! Owned, file-backed live nvmet namespaces.
//!
//! The caller serializes this manager under the owner's node lifecycle gate,
//! never under the node inventory mutex: every configfs change is a file or
//! directory operation, so the inventory stays released across it. The caller
//! retains WAL/read pins until revocation and initiator CQ retirement.
//!
//! There is no target journal. Recovery scans the configfs objects of this
//! owner's NQN scope, seals every namespace it finds enabled, disables it, and
//! removes every owned object before the target is commissioned again. A
//! periodic `flock` on the scope stops two processes from scanning the same
//! objects. The state directory and WAL paths must be protected from untrusted
//! local users. The NVMe data plane assumes trusted, non-Byzantine initiators:
//! namespace write protection can be changed by an authorized controller.
use super::live_connect::{
    LiveConnectTarget, LiveConnectionRegistry, LiveController, RegistryMode,
    is_retryable_protect_connect, retry_connect_while,
};
use super::live_storage::LiveTargetBinding;
use super::{LiveTargetConfig, LiveTargetStats, NvmeofTransport};
use crate::distributed::tcp::host_identity::NQN_PREFIX;
use crate::lock::DbLock;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::net::IpAddr;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, symlink};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

#[cfg_attr(
    any(test, feature = "test-utils"),
    path = "live_target/fixture_enabled.rs"
)]
mod fixture;
#[cfg_attr(test, path = "live_target/tests/hooks.rs")]
mod hooks;
use super::live_storage;
mod config;
pub(crate) use config::validate_config;
use config::{check_configfs, check_path, owner_scope};
mod configfs;
use configfs::{attribute, optional_attribute, subsystem_path, write_attribute};
mod export;
mod open;
mod protect;
mod reconcile;
use reconcile::configfs_entries;
pub(crate) use reconcile::verify_live_epoch_sizes;
mod retirement;
mod revoke;
mod sealed;
mod teardown;
#[cfg(test)]
pub(crate) use hooks::{CommissioningDouble, ConfigfsHook};

const CONFIGFS: &str = "/sys/kernel/config/nvmet";
/// In-capsule limit of the RDMA port, the kernel's maximum. A write up to this
/// size travels with its command, so the target needs no RDMA READ. It costs
/// three more receive pages per I/O queue slot than the default of one page.
/// TCP ports keep the kernel default, which is 16 KiB already. The kernel
/// shares one size per card between all ports, so the writer proves what its
/// controller takes before its first write (`live_connect/inline.rs`).
const RDMA_INLINE_DATA_SIZE: &str = "16384";
/// Threads that wait side by side in `in_parallel`.
const TARGET_WORKERS: usize = 8;
/// Name prefix of a sealed marker that is staged and not yet named.
const PENDING_MARKER: &str = ".pending-";
/// One random 16-byte registry identity, written once when the state
/// directory is created and never rewritten.
const TARGET_ID: &str = "target-id";
/// Journal of an older registry format. Its presence is refused.
const LEGACY_STATE: &str = "live-target.json";
const COMMISSIONING_DIRECTORY: &str = "commissioning";

/// Progress of one stepped teardown. A subsystem that waits for its teardown is
/// unpublished and `export_named` refuses it, so its listed namespaces can only
/// disappear between two steps.
pub struct Teardown<'a> {
    /// Not yet removed; the first one is in work.
    nqns: &'a [String],
    /// Namespaces of the first one still to remove, as last listed.
    namespaces: std::vec::IntoIter<OsString>,
}

impl<'a> Teardown<'a> {
    pub fn new(nqns: &'a [String]) -> Self {
        Self {
            nqns,
            namespaces: Default::default(),
        }
    }
}

/// Persist in the node-root marker before the first namespace is exposed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveTargetIdentity {
    pub directory_device: u64,
    pub directory_inode: u64,
    pub registry_id: [u8; 16],
}

/// Obtained from the owner, never from an unauthenticated network path.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveFileIdentity {
    pub path: PathBuf,
    pub device: u64,
    pub inode: u64,
    pub bytes: u64,
    pub block_size: u32,
}

#[derive(Clone, Debug)]
struct Export {
    binding: LiveTargetBinding,
    file: LiveFileIdentity,
    readonly: bool,
}

/// Open only while holding the owner node lock, before opening any WAL.
/// `open` disables and drains every scoped namespace, removes the scoped
/// configfs objects and then commissions the host and ports again. Any
/// uncertainty is an error, not permission to recover.
pub struct LiveTargetManager {
    configfs: PathBuf,
    config: LiveTargetConfig,
    scope: String,
    registry_id: [u8; 16],
    directory: File,
    sealed_directory: File,
    sealed_device: u64,
    sealed_inode: u64,
    exports: Vec<Export>,
    pins: HashMap<(String, u32), File>,
    /// Subsystems whose port links are gone and whose teardown is pending.
    unpublished: BTreeSet<String>,
    /// The unpublished ones that a later archive replaced and whose deferred
    /// teardown is pending. A retirement leaves them to it.
    superseded: BTreeSet<String>,
    /// Set by the first failed change: no further configfs change is made.
    poisoned: Option<String>,
    fixture: bool,
    stats: LiveTargetStats,
    commissioning: Option<LiveConnectionRegistry>,
    _lock: DbLock,
    // Held next to `_lock` for the whole manager lifetime.
    _scope_lock: File,
    pub(crate) hooks: hooks::Hooks,
}

fn invalid(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn path_error(operation: &str, path: &Path, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("{operation} {}: {error}", path.display()),
    )
}
fn random_id() -> io::Result<[u8; 16]> {
    let mut id = [0; 16];
    rand::rngs::OsRng
        .try_fill_bytes(&mut id)
        .map_err(|e| io::Error::other(e.to_string()))?;
    if id == [0; 16] {
        return Err(invalid("zero random identity"));
    }
    id[6] = (id[6] & 0x0f) | 0x40;
    id[8] = (id[8] & 0x3f) | 0x80;
    Ok(id)
}
fn uuid(id: [u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        id[0],
        id[1],
        id[2],
        id[3],
        id[4],
        id[5],
        id[6],
        id[7],
        id[8],
        id[9],
        id[10],
        id[11],
        id[12],
        id[13],
        id[14],
        id[15]
    )
}

impl LiveTargetManager {
    /// The transport and address the target exports over.
    pub(crate) fn export(&self) -> (NvmeofTransport, &str) {
        (self.config.transport, &self.config.address)
    }

    pub fn identity(&self) -> io::Result<LiveTargetIdentity> {
        let meta = self.directory.metadata()?;
        Ok(LiveTargetIdentity {
            directory_device: meta.dev(),
            directory_inode: meta.ino(),
            registry_id: self.registry_id,
        })
    }
    fn commissioning_host(&self) -> String {
        format!("{}commission", self.scope)
    }

    /// Refuse every change after the first failed one.
    fn usable(&self) -> io::Result<()> {
        match self.poisoned {
            None => Ok(()),
            Some(_) => Err(invalid("target manager is quarantined")),
        }
    }

    /// Quarantine the manager and count the error when `result` is one.
    fn quarantine_failed<T>(
        &mut self,
        operation: &str,
        object: impl std::fmt::Display,
        result: io::Result<T>,
    ) -> io::Result<T> {
        if let Err(error) = &result {
            self.quarantine(operation, object, error);
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    /// Stops all further changes. The first cause is logged, once: later calls
    /// only say that the manager is quarantined.
    fn quarantine(&mut self, operation: &str, object: impl std::fmt::Display, error: &io::Error) {
        if self.poisoned.is_none() {
            let cause = format!("{operation} {object}: {error}");
            eprintln!("live target quarantined: {cause}");
            self.poisoned = Some(cause);
        }
    }

    pub fn endpoint(&self) -> (String, u16, NvmeofTransport) {
        (
            self.config.address.clone(),
            self.config.service,
            self.config.transport,
        )
    }
}

#[cfg(test)]
mod tests;
