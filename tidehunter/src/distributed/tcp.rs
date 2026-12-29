//! Static RF1 storage transport with authenticated TCP and an explicit trusted
//! (no-TLS) TCP mode.
//!
//! The Tidehunter paper's complete-batch replay and values-in-WAL rules remain
//! the authority boundary. Transport is not a global log or consensus service.
//! TLS modes require a dedicated CA and validate both peers with rustls.
//! The trusted mode omits application authentication and encryption; deployment
//! isolation is required. WAL integrity, fencing and durability checks remain.
//! It is always an explicit opt-in (`Transport::TcpTrusted`), never a default,
//! fallback or downgrade.

mod archive_retirement_wait;
mod capacity;
pub mod checkpoint;
mod client;
mod client_profile;
mod config;
mod connect_shared;
mod control;
mod deadline_io;
mod durable_progress;
mod error;
mod generation_control;
mod holder;
pub mod host;
mod inventory;
mod listener;
pub(crate) mod live_archive;
mod live_client;
mod live_control;
pub(super) mod live_read;
mod live_recovery;
mod live_wire;
mod node;
mod progress_wait;
mod reactor;
mod relocation_scan;
mod transport;
mod wire;

#[cfg(test)]
mod connection_tests;
#[cfg(test)]
#[path = "tcp/probe_tests.rs"]
mod probe;
#[cfg(test)]
pub(crate) mod test_replies;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod transport_security_tests;
#[cfg(test)]
mod wire_tag_tests;

pub use super::nvmeof::LiveQueueGeometry;
pub use client::Client;
pub use config::{LIFECYCLE_TIMEOUT, NodeConfig, ServeShutdown, TcpLimits, TlsFiles};
pub use durable_progress::{DURABLE_PROGRESS_MAX_WAIT, DurableProgressReport};
pub use error::TcpError;
pub use generation_control::{InventoryGeneration, OwnerGenerationState, TrimReadiness};
pub use host::{
    DatabaseLiveTarget, DatabaseProvisionSpec, HostStatus, LiveTargetPool, OwnerHost,
    OwnerHostConfig,
};
#[cfg(test)]
pub(crate) use inventory::FileMaintenanceStats;
pub use inventory::NodeInventory;
pub use live_client::{
    DEFAULT_ARCHIVE_QUEUE_SIZE, LiveClientConfig, LiveInitiatorIdentity, MAX_ARCHIVE_QUEUE_SIZE,
};
pub use live_wire::{
    AdoptProfile, ArchiveRetirementPhase, ArchiveRetirementState, ArchiveRetirementVictim,
    FencePrepareReport, LeaseProfile, LiveAdopted, LiveArchiveShard, LiveExportInfo, LiveLeased,
    LiveRecordLocation, LiveRecordLocations,
};
pub use node::StorageNode;
pub use transport::Transport;
pub use wire::{NodeStatus, RecoveryPage};

pub(crate) use client_profile::ClientTlsConfig;
pub(crate) use config::{CONTROLLER_LOSS_REPROBE, STALE_AUTHORITY, controller_teardown_deadline};
pub(crate) use error::{
    WireError, is_lost_io_errno, is_transient_break, is_transient_errno, namespace_open_error,
};
pub(crate) use host::identity as host_identity;
pub(crate) use live_client::{
    BreakKind, LeasedMembers, LeasedSubmit, LiveGroupBudget, Receipts, ResumeReaper,
};
pub(crate) use live_recovery::{RecoveryControl, RecoveryStage};
pub(crate) use progress_wait::WakeFd;
pub(crate) use reactor::HostClient;
pub(super) use wire::{APPEND_COMMAND_WINDOW, APPEND_SESSION_BYTES};
pub(crate) use wire::{HARD_FRAME_LIMIT, HolderState, StatusReply};

#[cfg(test)]
pub(crate) use generation_control::tests::OwnerTrimCrash;
#[cfg(test)]
pub(crate) use live_client::{CompletionHold, HeldWrite, leased_tests};
#[cfg(test)]
pub(crate) use live_control::ClientLiveArchive;
#[cfg(test)]
pub(crate) use test_replies::TestRequestSummary;
#[cfg(test)]
pub(crate) use tests::client::OwnerFault;

// The submodules see these through `use super::*`.
#[cfg(test)]
use super::codec::Mutation;
use super::codec::{CompleteBatch, ReplayBatch};
use super::storage::StorageError;
use super::storage::{DurableBatch, PartitionConfig, ScanStart};
use super::types::{BatchId, BatchVersion, PhysicalValueAddress, RequestAuthority};
use crate::key_shape::KeyShape;
use crate::metrics::Metrics;
use bincode::Options;
use config::*;
use deadline_io::DeadlineIo;
use parking_lot::Mutex;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs;
use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};
#[cfg(test)]
use tests::{encode_frame, read_frame, write_frame};
use wire::*;

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// Bounded milliseconds of a duration for a diagnostic line.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Wall clock in epoch milliseconds for diagnostic log lines. Zero if the
/// host clock predates the Unix epoch, which cannot happen on a running host.
pub(crate) fn wall_clock_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}
