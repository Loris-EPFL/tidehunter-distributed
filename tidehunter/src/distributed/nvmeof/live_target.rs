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
//! `flock` on the scope, held for the manager's life, stops two processes from
//! scanning the same objects. The state directory and WAL paths must be
//! protected from untrusted local users. The NVMe data plane assumes trusted,
//! non-Byzantine initiators: namespace write protection can be changed by an
//! authorized controller.

use super::live_connect::{
    LiveConnectTarget, LiveConnectionRegistry, LiveController, RegistryMode,
    is_retryable_protect_connect, retry_connect_while,
};
use super::live_storage;
use super::live_storage::LiveTargetBinding;
use super::live_storage::uuid_text as uuid;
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
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, symlink};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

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
