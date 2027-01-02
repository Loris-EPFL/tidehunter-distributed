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

pub mod checkpoint;
mod client_profile;
mod error;
pub mod host;
mod live_wire;
mod progress_wait;
mod wire;

pub use super::nvmeof::LiveQueueGeometry;
pub use error::TcpError;
pub use live_wire::{
    ArchiveRetirementPhase, ArchiveRetirementState, ArchiveRetirementVictim, FencePrepareReport,
    LiveAdopted, LiveArchiveShard, LiveExportInfo, LiveLeased, LiveRecordLocation,
    LiveRecordLocations,
};

pub(crate) use client_profile::ClientTlsConfig;
pub(crate) use error::{
    WireError, is_lost_io_errno, is_transient_break, is_transient_errno, namespace_open_error,
};
pub(crate) use host::identity as host_identity;
pub(crate) use progress_wait::WakeFd;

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
use wire::*;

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
