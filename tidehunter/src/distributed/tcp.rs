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

mod client;
mod config;
mod error;
mod node;
mod wire;
pub use client::Client;
use config::*;
pub(crate) use config::{CONTROLLER_LOSS_REPROBE, STALE_AUTHORITY, controller_teardown_deadline};
pub use config::{
    LIFECYCLE_TIMEOUT, NodeConfig, PollingPolicy, ServeShutdown, TcpLimits, TlsFiles,
};
pub use error::TcpError;
pub(crate) use error::{
    WireError, is_lost_io_errno, is_transient_break, is_transient_errno, namespace_open_error,
};
pub use node::StorageNode;
use wire::*;
pub(super) use wire::{APPEND_COMMAND_WINDOW, APPEND_SESSION_BYTES};
pub use wire::{ControlStats, NodeStatus, PartitionStatsReply, RecoveryPage};
pub(crate) use wire::{HARD_FRAME_LIMIT, StatusReply};
mod capacity;
pub mod checkpoint;
mod reactor;
mod transport;
pub(crate) use client_profile::ClientTlsConfig;
pub use client_profile::{ClientConnectProfile, LiveInlineExportStats};
pub use transport::Transport;
mod archive_retirement_wait;
mod client_profile;
mod control;
mod coordinator_lease;
mod durable_progress;
pub use durable_progress::{DURABLE_PROGRESS_MAX_WAIT, DurableProgressReport};
mod generation_control;
pub use generation_control::{InventoryGeneration, OwnerGenerationState, TrimReadiness};
pub mod host;
mod inventory;
#[cfg(test)]
pub(crate) use generation_control::tests::OwnerTrimCrash;
mod live_client;
pub(crate) use live_client::{BreakKind, ResumeReaper};

mod progress_wait;
pub(crate) use progress_wait::WakeFd;
#[cfg(test)]
mod progress_wait_tests;
pub(crate) use host::identity as host_identity;
pub use host::{
    DatabaseLiveTarget, DatabaseProvisionSpec, HostDurabilityDefaults, HostStatus, LiveTargetPool,
    OwnerHost, OwnerHostConfig,
};
mod connect_shared;
mod deadline_io;
mod listener;
pub use super::nvmeof::LiveQueueGeometry;
#[cfg(test)]
pub(crate) use live_client::leased_tests;
#[cfg(test)]
pub(crate) use live_client::{CompletionHold, HeldWrite};
pub use live_client::{
    DEFAULT_ARCHIVE_QUEUE_SIZE, LiveClientConfig, LiveInitiatorIdentity, MAX_ARCHIVE_QUEUE_SIZE,
};
pub(crate) use live_client::{LeasedMembers, LeasedSubmit, LiveGroupBudget, Receipts};
pub(crate) use reactor::HostClient;
pub(crate) mod live_archive;
mod live_control;
pub(super) mod live_read;
mod live_recovery;
pub(crate) use live_recovery::{RecoveryControl, RecoveryStage};
mod relocation_scan;
#[cfg(test)]
pub(crate) use live_control::ClientLiveArchive;
mod live_wire;

pub use live_wire::{
    AdoptProfile, ArchiveRetirementPhase, ArchiveRetirementState, ArchiveRetirementVictim,
    FencePrepareReport, LeaseProfile, LiveAdopted, LiveArchiveShard, LiveExportInfo, LiveLeased,
    LiveRecordLocation, LiveRecordLocations,
};
#[cfg(test)]
mod connection_tests;
#[cfg(test)]
#[path = "tcp/probe_tests.rs"]
mod probe;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use test_replies::TestRequestSummary;
#[cfg(test)]
pub(crate) use tests::client::OwnerFault;
#[cfg(test)]
use tests::{encode_frame, read_frame, write_frame};
#[cfg(test)]
mod transport_security_tests;

#[cfg(test)]
use super::codec::Mutation;
use super::codec::{CompleteBatch, ReplayBatch};
use super::storage::StorageError;
use super::storage::{DurableBatch, PartitionConfig, PartitionStats, ScanStart};
use super::types::{BatchId, BatchVersion, PhysicalValueAddress, RequestAuthority};
use crate::key_shape::KeyShape;
use crate::metrics::Metrics;
use bincode::Options;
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
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub use inventory::{FileMaintenanceStats, NodeInventory};

#[cfg(test)]
mod wire_tag_tests;

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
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

#[cfg(test)]
pub(crate) mod test_replies;
