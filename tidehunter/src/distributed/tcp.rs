//! Static RF1 storage transport with authenticated TCP and an explicit trusted
//! (no-TLS) TCP mode.
//!
//! The Tidehunter paper's complete-batch replay and values-in-WAL rules remain
//! the authority boundary. Transport is not a global log or consensus service.
//! TLS modes require a dedicated CA and validate both peers with rustls.
//! The trusted mode omits application authentication and encryption; deployment
//! isolation is required. WAL integrity, fencing and durability checks remain.
//! It is always an explicit opt-in (`Transport::TcpTrusted`), never a default,
//! fallback or downgrade, and receipts record `Transport::security_label()`.
//! Fair experiments never compare across the two security classes.

mod capacity;
pub mod checkpoint;
mod diagnostics;
mod reactor;
mod transport;
pub(crate) use client_profile::ClientTlsConfig;
pub use client_profile::{ClientConnectProfile, LiveInlineExportStats};
pub use transport::{Transport, TransportProgressStats};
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
pub(crate) use generation_control::OwnerTrimCrash;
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
pub use diagnostics::{ConnectionProfile, PollingProfile, SocketProfile, WorkProfile};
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
/// Wire protocol version. 22 adds leased live WAL extents and adoption proofs.
/// 23 adds OpenLiveExports for permanent live export.
/// 24 adds lease profiles, PreleaseLiveExtent, CheckpointPosition, ReplayWal, ReplayLiveWal and RetireWalFiles.
/// 25 gives production requests and replies feature-stable tags before NVMe-oF and test-only variants.
/// 26 adds controller-lifetime pins for non-permanent live exports.
/// 27 adds DurableProgress, the owner durability tier in NodeStatus, and PartitionStats
/// (feature-stable tags after DurableProgress in both Request and Response).
/// 28 replaces the kernel boot id in NodeStatus and DurableProgressReport with the owner
/// incarnation, and makes `NodeStatus::recovery_clean` false after any persistence failure.
/// 29 removes the owner-RPC payload, receipt-history, sealed-export, Reserved,
/// RAM-probe and read-executor requests, compiles every variant in every
/// feature set, documents each tag (frozen by `wire_tag_tests`), drops
/// `NodeStatus::{history_persistence, max_read_bytes}` and the SPDK, sealed-export
/// and export-mode placeholders, and adds owner transport counters to
/// `PartitionStats`.
/// 30 (L1) replaces the retained generation vector and `max_epochs` in
/// `NodeStatus` with the owner high-water and inventory revision, and appends
/// InventoryPage, CheckTrimGeneration and TrimGeneration.
/// 31 (R0) appends FileInventoryPage (request tag 29, response tag 26).
/// 32 (R1 owner) gives RetireWalFiles inode-bound proofs and an Exact witness, and `Retired`
/// a Completed/Busy outcome (payloads change in place; tags are unchanged).
/// 33 (R1 logical) appends RelocationPage (request tag 30, response tag 27).
/// 34 (L2) scopes Status and types Error in place, and appends ProvisionDatabase
/// and DropDatabase (request tags 31–32, response tags 28–29).
/// 35 (hybrid index) keys ResolveLiveRecords/LiveRecords by `PhysicalValueAddress`
/// (payloads change in place; tags are unchanged), and adds `durable_end`, the
/// end of the highest durable frame of the generation's log, to every
/// `InventoryGeneration` of the inventory sweep.
/// 36 (lifetime exports) removes AcquireLiveExportPin/ReleaseLiveExportPin (tags 22-23) and
/// `NvmeofEpochPinned` (tag 13); later tags shift. Exports live as long as their files,
/// `export_pins` leaves `WalFileObservation`, and write-protect counters join `LiveTargetStats`.
/// 37 (coordinator leases) appends RenewCoordinatorLease (request 31) and its
/// granted-duration reply (response 29).
/// 38 (committed-prefix witness) adds the optional `witness` of AdoptLiveExtent
/// and the optional `through` replay cut of ReplayLiveWal (payloads change in
/// place; tags are unchanged).
/// 39 (stall diagnostics) appends SessionProbe (request tag 32) after
/// RenewCoordinatorLease and adds the `control` counters of the
/// `PartitionStats` reply (response tag 12; payload change in place). The
/// version is bumped with the payload change, as 29 shipped the transport
/// field, so a mixed fleet refuses at the preface instead of decoding a reply
/// with one extra field.
/// 42 (owner parity) retires CheckpointPosition: request tag 9 and response
/// tag 0 stay reserved and are never reused. The protocol step has no live
/// caller after the hybrid index; a peer that sends the retired tag gets an
/// error and a new request kind never takes its place.
/// 43 exports the owner's `deferred_retirements` in the `PartitionStats`
/// partition payload (response tag 12; payload change in place).
/// 44 removes the `witness` field of AdoptLiveExtent (payload change in
/// place; tag unchanged). This is the committed-witness removal.
/// 45 removes `durability_tier` from status, provision, ack and lease
/// payloads and removes the ReplayLiveWal `through` cut; it adds no fields.
/// 46 lets a write go to a second owner: an owner accepts any batch of its
/// database and epoch. An older owner would refuse such a batch at adoption
/// and drop it and every later frame at its restart, so the pair must not
/// connect.
/// 47 makes the live adoption proof a running CRC-32 (`u32`, was a 32 byte
/// BLAKE2b digest) over each batch's version, address and member-frame CRC
/// (payload change in place).
/// 48 removes `lease_next` from AdoptLiveExtent and the successor lease from
/// its reply (payloads change in place).
/// 49 removes the old attached controllers from the Fence report and the
/// read-only commissioning counter from the live target statistics (payloads
/// change in place). An owner no longer write-protects its archive exports,
/// which an older coordinator refuses.
/// 50 adds to Fence the scan start of each retained generation and removes the
/// live-frontier counters of the statistics replies (payloads change in place).
/// 51 replaces persistence groups with log frames: batch bytes, receipts and
/// the adoption proof, a running CRC-32 over frame CRCs (payloads change in
/// place).
/// 52 removes `payload_crc` from `OwnerPosition` in the relocation scan reply
/// (payloads change in place).
/// 53 removes the inventory witness counters of the statistics replies, the
/// lease namespace sync time and the preparation and lease sync owner events
/// (payloads change in place).
/// 54 sends each replayed batch without its values, and no export grant or
/// pin with the page.
/// 55 adds the optional scan cut of RelocationPage (payload change in place).
/// 56 adds the unsynced WAL bytes to the status and to Fence, whose deadline
/// grows with them (payloads change in place).
/// 57 makes the RelocationPage cursor name a batch and put inside a group
/// frame, so a page splits over replies (payload change in place).
/// 58 removes the fields of the removed append path from the write profile and
/// the owner timeline records (payloads change in place).
/// 59 removes the OFI transport: its mode ids, its counters in the statistics
/// and profile replies and the owner transport counters of PartitionStats.
/// 60 adds the request identity to LeaseLiveExtent, so a repeat of a plain
/// lease whose reply was lost grants nothing (payload change in place).
/// 61 removes the poll queue count from the live queue geometry (payloads
/// change in place).
const PROTOCOL: u32 = 61;
pub(crate) const HARD_FRAME_LIMIT: usize = 64 * 1024 * 1024;
/// Leave one protocol request slot available for ordered checkpoint control.
pub(super) const APPEND_COMMAND_WINDOW: usize = reactor::SESSION_REQUESTS - 1;
pub(super) const APPEND_SESSION_BYTES: usize = reactor::SESSION_BYTES;
const MODE_MAGIC: [u8; 4] = *b"THDP";

/// Mode ids 2-9 were the removed OFI backends. They stay retired and are never
/// reassigned, so a preface from a binary that still had them can never match a
/// current mode.
fn transport_mode_id(transport: &Transport) -> u8 {
    match transport {
        Transport::Tcp => 1,
        Transport::TcpTrusted => 10,
    }
}

fn write_transport_mode(stream: &mut (impl Read + Write), transport: &Transport) -> io::Result<()> {
    let mut preface = [0; 8];
    preface[..4].copy_from_slice(&MODE_MAGIC);
    preface[4..6].copy_from_slice(&(PROTOCOL as u16).to_be_bytes());
    preface[6] = transport_mode_id(transport);
    stream.write_all(&preface)?;
    stream.flush()
}

fn read_transport_mode(stream: &mut impl Read, expected: &Transport) -> Result<(), TcpError> {
    let mut preface = [0; 8];
    stream.read_exact(&mut preface)?;
    if preface[..4] != MODE_MAGIC
        || u16::from_be_bytes([preface[4], preface[5]]) != PROTOCOL as u16
        || preface[6] != transport_mode_id(expected)
        || preface[7] != 0
    {
        return Err(TcpError::new("transport mode/protocol mismatch"));
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    pub root: PathBuf,
    /// Full static cluster inventory, this node's partition; template epoch = 1.
    /// Retained fencing generations are bounded by the ones still referenced,
    /// not by a configured count.
    pub partition: PartitionConfig,
    pub shape_yaml: String,
    /// Retained owner read policy setting; it no longer changes owner behavior.
    /// Live record resolution uses the negotiated `TcpLimits::max_reads`.
    #[serde(default = "default_async_read_policy")]
    pub wal_member_read_policy: super::storage::WalMemberReadPolicy,
    /// Preallocate (`fallocate`) WAL files early: the first file when the owner
    /// creates a stream, later files with the lookahead maps. When false, a
    /// file is allocated when it is first prepared for a lease. No setting
    /// writes zeros to a whole file, and a recovered stream is never written.
    /// On by default and always serialized: an absent key means on, and
    /// opting out requires `false`.
    #[serde(default = "default_wal_prewrite")]
    pub wal_prewrite: bool,
    /// Optional live target. Once enabled, its persisted configuration is
    /// required on every restart so outstanding namespaces can be revoked.
    #[serde(default)]
    pub live_target: Option<super::nvmeof::LiveTargetConfig>,
}

impl NodeConfig {
    /// Validate static owner settings without opening files, sockets or nvmet.
    pub fn validate(&self) -> Result<(), TcpError> {
        self.validated_shape()?;
        if let Some(target) = &self.live_target {
            super::nvmeof::live_target::validate_config(target).map_err(TcpError::component)?;
        }
        Ok(())
    }

    fn validated_shape(&self) -> Result<KeyShape, TcpError> {
        self.partition.validate().map_err(TcpError::component)?;
        if self.partition.inventory.epoch != 1 || self.partition.inventory.segment_generation != 1 {
            return Err(TcpError::new("invalid node epoch/configuration template"));
        }
        let shape = KeyShape::from_yaml(&self.shape_yaml).map_err(TcpError::component)?;
        crate::distributed::shape_compat::validate_shape(&shape)
            .map_err(|error| TcpError::with_kind(error.kind(), format!("node shape: {error}")))?;
        Ok(shape)
    }
}

fn default_wal_prewrite() -> bool {
    true
}
fn default_async_read_policy() -> super::storage::WalMemberReadPolicy {
    super::storage::WalMemberReadPolicy::Async
}
/// TLS credentials and transport selection. Trusted TCP requires empty
/// credential paths; mutual TLS requires a dedicated CA.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsFiles {
    #[serde(default)]
    pub transport: Transport,
    #[serde(default)]
    pub ca: PathBuf,
    #[serde(default)]
    pub cert: PathBuf,
    #[serde(default)]
    pub key: PathBuf,
    /// Expected server DNS name; ignored by the listener and trusted modes.
    #[serde(default)]
    pub server_name: String,
}

/// Network-owner scheduling only, not a whole-system lock-free guarantee.
/// Adaptive waits for socket readiness only when a TCP owner is fully drained;
/// arrivals wake it without an idle-sleep floor. Active TCP yields.
/// Busy keeps bounded sweeps and all shutdown and deadline checks, but never
/// explicitly sleeps/yields while driving the established connection.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PollingPolicy {
    #[default]
    Adaptive,
    Busy,
}

/// The owner's refusal of a request whose authority epoch is no longer the
/// active one: another coordinator fenced it.
pub(crate) const STALE_AUTHORITY: &str = "stale or sealed request authority";

/// Budget for the bounded initial-fence metadata chain: 11 synchronous fsyncs
/// (Preparing manifest 2, epoch directory 1, WAL file/directory 2, registration 2,
/// WAL root 2, Active manifest 2) at 3 s each, plus 1.5 s for the initial mmap.
/// The 3 s allowance adds about 30% to the measured 2.308668 s contended fsync.
/// This is not a completion bound for sealing arbitrarily many retained files
/// or revoking many exports. Larger explicitly configured timeouts still apply.
/// A live export creation (13 target-registry saves, 26 fsyncs, plus the
/// commissioning connection) is a lifecycle operation, so every request that
/// may create one inline also uses it: a group reservation, a lease, live
/// record resolution, prelease, and an adoption that leases the next extent.
/// `StorageNode::live_inline_export_stats` counts how often each one did.
/// Other data requests do not use it.
///
/// A fence also drains the namespaces still in use of the epoch it seals,
/// which waits for the writes the target admitted. For a lost host that sends
/// nothing, the target ends that wait at keep-alive expiry, at most twice the
/// 5 s the coordinator requests (`live_connect::keep_alive_tmo`). No such
/// bound holds while the host's keep-alives continue and one I/O queue stalls,
/// while a write is blocked on the owner's disk, or for a controller whose
/// keep-alive was raised to 60..=255 s for its delete
/// (`delete_keep_alive_tmo`). This timeout does not stop a drain: the request
/// fails and the owner goes on with the fence.
pub const LIFECYCLE_TIMEOUT: Duration = Duration::from_millis(34_500);
/// What `OpenLiveArchive` gets on top of `LIFECYCLE_TIMEOUT` for each archive
/// shard it asks for (up to 1024 files), about 30 ms per file. A request to an
/// owner that makes no progress still ends with a timeout error.
const ARCHIVE_SHARD_BUDGET: Duration = Duration::from_secs(30);
/// What `Fence` gets on top of `LIFECYCLE_TIMEOUT` for the bytes it may still
/// have to write back: one second per this many, a slow disk. A stuck owner
/// still ends with a timeout error.
const FENCE_SYNC_BYTES_PER_SECOND: u64 = 100 << 20;

/// What a fence adds to a time limit for writing back `unsynced_bytes`: the
/// client's deadline and the owner's flush barrier both grow by it.
fn fence_write_back(unsynced_bytes: u64) -> Duration {
    Duration::from_secs(unsynced_bytes.div_ceil(FENCE_SYNC_BYTES_PER_SECOND))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TcpLimits {
    pub max_frame_bytes: usize,
    pub max_connections: usize,
    pub max_reads: usize,
    pub recovery_page_batches: usize,
    /// Handshake, partial-frame, and accepted-data-request timeout; lifecycle
    /// requests use at least [`LIFECYCLE_TIMEOUT`]. Established authenticated
    /// sessions may remain idle without expiring.
    pub io_timeout: Duration,
    #[serde(default)]
    pub polling: PollingPolicy,
}
impl Default for TcpLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 16 * 1024 * 1024,
            // One host serves several databases, and a reopen overlaps the old
            // coordinator's sessions while they drain. Each coordinator holds
            // `READ_CONNECTIONS_PER_OWNER + NON_READ_CONNECTIONS + 1` sessions
            // per owner, so this admits six such session sets.
            max_connections: 40,
            max_reads: 256,
            recovery_page_batches: 128,
            io_timeout: Duration::from_secs(10),
            polling: PollingPolicy::Adaptive,
        }
    }
}
impl TcpLimits {
    pub fn validate(self) -> Result<(), TcpError> {
        if !(1024..=HARD_FRAME_LIMIT).contains(&self.max_frame_bytes)
            || !(1..=256).contains(&self.max_connections)
            || !(1..=256).contains(&self.max_reads)
            || !(1..=1024).contains(&self.recovery_page_batches)
            || self.io_timeout.is_zero()
            || self.io_timeout > Duration::from_secs(300)
        {
            return Err(TcpError::new("invalid transport limits"));
        }
        Ok(())
    }
}

/// Owner shutdown flag with a level-triggered wake descriptor. `stop` sets the
/// flag before it signals the wake, so a waiter that arms the descriptor and
/// then checks the flag cannot miss a stop: a later stop signals the armed fd.
pub struct ServeShutdown {
    stopped: AtomicBool,
    wake: WakeFd,
}

impl ServeShutdown {
    /// Create a shutdown flag and its wake descriptor.
    pub fn new() -> Result<Self, TcpError> {
        Ok(Self {
            stopped: AtomicBool::new(false),
            wake: WakeFd::for_progress("shutdown wake")?,
        })
    }

    /// Request shutdown: publish the flag, then make the wake readable.
    /// Returns whether this call made the first request.
    pub fn stop(&self) -> bool {
        // AcqRel publishes the flag to `is_stopped` and orders the first
        // requester's signal after it.
        let first = !self.stopped.swap(true, Ordering::AcqRel);
        // The eventfd stays open while `self` is borrowed and a full counter
        // already means readable, so this signal cannot fail in normal use.
        let _ = self.wake.signal();
        first
    }

    /// Whether shutdown was requested.
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    pub(super) fn wake(&self) -> &WakeFd {
        &self.wake
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeStatus {
    pub partition: PartitionConfig,
    pub shape_yaml: String,
    /// Highest fencing generation the owner ever accepted. Never decreases;
    /// retained generations are read with `Client::inventory_sweep`.
    pub highest_fenced_generation: u64,
    /// Owner-incarnation-local ledger revision that freezes one page sweep.
    pub inventory_revision: u64,
    pub active_epoch: Option<u64>,
    /// False means only a strictly higher live fence may recover this owner.
    pub healthy: bool,
    /// Negotiated bound for each encoded request/response frame.
    pub max_frame_bytes: usize,
    /// References per live record resolution.
    pub max_reads: usize,
    pub recovery_page_batches: usize,
    pub polling: PollingPolicy,
    /// The owner is configured for direct live NVMe-oF WAL access.
    pub live_nvmeof: bool,
    /// Owner incarnation: random, created when the owner opened, never persisted.
    pub incarnation: [u8; 16],
    /// False when a WAL recovery this owner incarnation ran found a lost or damaged
    /// frame with a valid frame after it (a hole below the recovered tail), or once
    /// this incarnation saw a persistence failure or a reader poison.
    pub recovery_clean: bool,
    /// Upper bound of the WAL bytes of the active stream the next fence may
    /// still have to write back. The fence deadline grows with it.
    pub unsynced_wal_bytes: u64,
    /// Fence prepare report, present only on a Fence reply.
    pub fence_prepare: Option<Box<live_wire::FencePrepareReport>>,
}
pub struct RecoveryPage {
    pub batches: Vec<(ReplayBatch, DurableBatch)>,
    pub next: Option<usize>,
}

/// Explicit diagnostic timings of control exchanges; ordinary requests take no
/// extra stage clocks. Exchange starts after queueing and also waits for local
/// request-output retirement; encode/decode intervals are nested inside it.
/// Legacy send/header/body clocks are zero: partial multiplexed I/O cannot be
/// attributed to one request. Socket clocks are collected at connection scope only.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct TcpReadProfile {
    pub request_encode_ns: u64,
    pub request_encode_count: u64,
    pub exchange_ns: u64,
    pub exchange_count: u64,
    /// Not attributable per request under multiplexing; zero in protocol v2.
    pub request_send_ns: u64,
    pub response_header_ns: u64,
    pub response_body_ns: u64,
    pub socket: SocketProfile,
    pub response_decode_ns: u64,
    pub response_decode_count: u64,
    pub record_verify_ns: u64,
    pub record_verify_count: u64,
    pub requests: u64,
}

impl TcpReadProfile {
    pub(crate) fn add(&mut self, next: Self) {
        self.request_encode_ns += next.request_encode_ns;
        self.request_encode_count += next.request_encode_count;
        self.exchange_ns += next.exchange_ns;
        self.exchange_count += next.exchange_count;
        self.request_send_ns += next.request_send_ns;
        self.response_header_ns += next.response_header_ns;
        self.response_body_ns += next.response_body_ns;
        self.socket.add(next.socket);
        self.response_decode_ns += next.response_decode_ns;
        self.response_decode_count += next.response_decode_count;
        self.record_verify_ns += next.record_verify_ns;
        self.record_verify_count += next.record_verify_count;
        self.requests += next.requests;
    }
}

#[derive(Debug)]
pub struct TcpError {
    message: String,
    kind: io::ErrorKind,
    wait_unavailable: bool,
    /// The owner reported that its control owner stopped after a persistence
    /// failure. The request never ran and the owner cannot serve this epoch
    /// again; a caller must fail closed instead of retrying.
    owner_failed: bool,
    /// A definitive NVMe fabrics connect rejection with proven controller
    /// absence. The read path retries it without poisoning; a generic
    /// `ConnectionReset` from a control exchange keeps its fatal verdict.
    connect_rejected: bool,
    /// The owner refused a current-generation file because the per-owner cap
    /// would be exceeded. The request changed nothing.
    current_file_cap: bool,
}
impl TcpError {
    fn new(message: impl Into<String>) -> Self {
        Self::with_kind(io::ErrorKind::Other, message)
    }
    /// An error with a typed class that survives the wire (`WireError`).
    pub(crate) fn with_kind(kind: io::ErrorKind, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind,
            wait_unavailable: false,
            owner_failed: false,
            connect_rejected: false,
            current_file_cap: false,
        }
    }
    /// A definitive NVMe fabrics connect rejection with proven controller
    /// absence. Keeps `ConnectionReset` so the write resume sees a transient
    /// transport break, while the flag lets the read path distinguish it from a
    /// generic control-session reset.
    pub(crate) fn connect_rejected(message: impl Into<String>) -> Self {
        Self {
            connect_rejected: true,
            ..Self::with_kind(io::ErrorKind::ConnectionReset, message)
        }
    }
    pub(crate) fn duplicate(&self) -> Self {
        Self {
            message: self.message.clone(),
            kind: self.kind,
            wait_unavailable: self.wait_unavailable,
            owner_failed: self.owner_failed,
            connect_rejected: self.connect_rejected,
            current_file_cap: self.current_file_cap,
        }
    }
    fn component(error: impl fmt::Display) -> Self {
        Self::new(error.to_string())
    }
    /// True only for a definitive controller connect rejection with proven
    /// absence, not every transport `ConnectionReset`.
    pub(crate) fn is_connect_rejected(&self) -> bool {
        self.connect_rejected
    }
    /// The owner refused a current-generation file because the per-owner cap
    /// would be exceeded. The request changed nothing.
    pub(crate) fn current_file_cap(
        error: crate::distributed::nvmeof::CurrentFileCapExhausted,
    ) -> Self {
        Self {
            current_file_cap: true,
            ..Self::with_kind(io::ErrorKind::OutOfMemory, error.to_string())
        }
    }
    /// True when the owner refused a current-generation file at the per-owner
    /// cap. The request changed nothing.
    #[cfg(test)]
    pub(crate) fn is_current_file_cap_exhausted(&self) -> bool {
        self.current_file_cap
    }
    /// Wire class code. Owner-failed and current-file-cap have distinct codes
    /// so the client restores the typed marker without confusing it with the
    /// RDMA budget's `OutOfMemory` class.
    fn wire_code(&self) -> u8 {
        if self.owner_failed {
            8
        } else if self.current_file_cap {
            10
        } else {
            WireError::code_of(self.kind)
        }
    }
    /// Typed class: local I/O kind, or the remote error code of the owner.
    pub fn kind(&self) -> io::ErrorKind {
        self.kind
    }
    /// True when the owner answered that its control owner stopped after a
    /// persistence failure: the request never ran and no retry can succeed.
    pub(crate) fn is_owner_failed(&self) -> bool {
        self.owner_failed
    }

    /// The owner's control owner stopped (a failed persistence or a shutdown).
    /// The request changed nothing and the owner cannot serve it before a
    /// reopen.
    pub(crate) fn owner_stopped(message: impl Into<String>) -> Self {
        Self {
            owner_failed: true,
            ..Self::with_kind(io::ErrorKind::Other, message)
        }
    }
}
impl fmt::Display for TcpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}
impl std::error::Error for TcpError {}
impl From<io::Error> for TcpError {
    fn from(error: io::Error) -> Self {
        Self::with_kind(error.kind(), error.to_string())
    }
}
impl From<TcpError> for io::Error {
    fn from(error: TcpError) -> Self {
        io::Error::new(error.kind, error.message)
    }
}
/// Whether `error` is a transport break that a write resume may heal (W1): a
/// lost session, or a data queue with no write outstanding.
///
/// Only transport classes qualify. A protocol error, a permission error and a
/// typed remote verdict are the owner's answer and must still fail-stop, as
/// must an error whose kind says the bytes may be on the device but unreadable
/// (`InvalidData`).
pub(crate) fn is_transient_break(error: &TcpError) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::NotConnected
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::TimedOut
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkDown
    )
}
/// Whether an errno reported by the NVMe-oF queue is a lost queue or link
/// rather than a rejected command: the write may be retried at the same offset.
pub(crate) fn is_transient_errno(errno: i32) -> bool {
    [
        libc::ENODEV,
        libc::ENXIO,
        libc::ENOTCONN,
        libc::ECONNRESET,
        libc::EPIPE,
        libc::ETIMEDOUT,
        libc::EHOSTUNREACH,
        libc::ENETDOWN,
        libc::ENETRESET,
    ]
    .contains(&errno)
}

/// Whether an errno is ambiguous between a device verdict and a controller the
/// kernel has already stopped. `EIO` is what a cancelled in-flight command and a
/// dead namespace gendisk return (`NVME_SC_HOST_ABORTED_CMD` and `GD_DEAD` both
/// map to `BLK_STS_IOERR`), and `EBADF` is a closed namespace descriptor. A
/// leased write adds `ENOSPC`: while the kernel tears a namespace down its
/// capacity reaches zero (`block nvmeXnY: no available path - failing I/O`), so
/// the write fails `-ENOSPC` before sysfs reflects the deletion. Such an errno
/// is a transient break only when the pinned controller is verified not live;
/// otherwise it stays that device's verdict, and a real `ENOSPC` is never
/// retried.
pub(crate) fn is_lost_io_errno(errno: i32) -> bool {
    matches!(errno, libc::EIO | libc::EBADF | libc::ENOSPC)
}

/// One bounded second probe for a failure class that races the kernel's
/// controller teardown: the read path's short namespace read and the write
/// path's `ENOSPC`. The first probe can still see a live controller; the caller
/// probes once more after this pause and decides once. Never a retry loop.
pub(crate) const CONTROLLER_LOSS_REPROBE: Duration = Duration::from_millis(1);

/// A namespace open that failed because the pinned controller is gone is the
/// same resumable break as an EIO on the queue, so the write and read paths
/// reconnect. Every other open failure keeps its own class.
///
/// The cause is carried by the typed `VerifyError` inside the `io::Error`
/// (`nvmeof::live_namespace::controller_lost`), never matched by message.
/// The bound a lost-controller teardown gets: its own connect window, never the
/// caller's nearly spent operation deadline.
pub(crate) fn controller_teardown_deadline(connect_timeout_ms: u64) -> Instant {
    Instant::now() + std::time::Duration::from_millis(connect_timeout_ms.max(1))
}

pub(crate) fn namespace_open_error(error: std::io::Error) -> TcpError {
    if crate::distributed::nvmeof::live_namespace::controller_lost(&error) {
        return TcpError::with_kind(
            std::io::ErrorKind::ConnectionAborted,
            format!("live namespace lost its controller: {error}"),
        );
    }
    if error.kind() == std::io::ErrorKind::TimedOut {
        return TcpError::with_kind(
            error.kind(),
            format!("live namespace open timed out: {error}"),
        );
    }
    TcpError::component(error)
}
impl From<&str> for WireError {
    fn from(message: &str) -> Self {
        Self::other(message)
    }
}
impl From<String> for WireError {
    fn from(message: String) -> Self {
        Self::other(message)
    }
}
impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}

/// `Response::Error` body: an explicit `u8` class and the message. Codes:
/// 0 Other, 1 InvalidInput, 2 InvalidData, 3 PermissionDenied, 4 NotFound,
/// 5 AlreadyExists, 6 WouldBlock, 7 TimedOut, 8 OwnerFailed, 9 OutOfMemory,
/// 10 CurrentFileCapExhausted. Unknown codes decode as Other.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct WireError {
    pub code: u8,
    pub message: String,
}
impl WireError {
    pub(crate) fn other(message: impl Into<String>) -> Self {
        Self {
            code: 0,
            message: message.into(),
        }
    }
    /// The owner's control owner stopped (a failed persistence or a shutdown).
    /// The request changed nothing and the owner cannot serve it before a
    /// reopen.
    pub(crate) fn owner_failed(message: impl Into<String>) -> Self {
        Self {
            code: 8,
            message: message.into(),
        }
    }
    fn code_of(kind: io::ErrorKind) -> u8 {
        match kind {
            io::ErrorKind::InvalidInput => 1,
            io::ErrorKind::InvalidData => 2,
            io::ErrorKind::PermissionDenied => 3,
            io::ErrorKind::NotFound => 4,
            io::ErrorKind::AlreadyExists => 5,
            io::ErrorKind::WouldBlock => 6,
            io::ErrorKind::TimedOut => 7,
            io::ErrorKind::OutOfMemory => 9,
            _ => 0,
        }
    }
    fn kind(&self) -> io::ErrorKind {
        match self.code {
            1 => io::ErrorKind::InvalidInput,
            2 => io::ErrorKind::InvalidData,
            3 => io::ErrorKind::PermissionDenied,
            4 => io::ErrorKind::NotFound,
            5 => io::ErrorKind::AlreadyExists,
            6 => io::ErrorKind::WouldBlock,
            7 => io::ErrorKind::TimedOut,
            9 | 10 => io::ErrorKind::OutOfMemory,
            // Code 8 (OwnerFailed) carries no distinct `ErrorKind`; the flag
            // on `TcpError` preserves it across the wire.
            _ => io::ErrorKind::Other,
        }
    }
}
impl From<&TcpError> for WireError {
    fn from(error: &TcpError) -> Self {
        Self {
            code: error.wire_code(),
            message: error.message.clone(),
        }
    }
}
impl From<TcpError> for WireError {
    fn from(error: TcpError) -> Self {
        Self {
            code: error.wire_code(),
            message: error.message,
        }
    }
}
impl From<WireError> for TcpError {
    fn from(error: WireError) -> Self {
        Self {
            wait_unavailable: error.message.starts_with(progress_wait::WAIT_UNAVAILABLE),
            owner_failed: error.code == 8,
            current_file_cap: error.code == 10,
            ..Self::with_kind(error.kind(), error.message)
        }
    }
}

/// Status reply of either session scope. Encoded as an explicit `u8` scope
/// (`Host = 0`, `Database = 1`) followed by the scope's body, inside the
/// existing `Response::Status` tag. A Fence reply is always `Database`.
#[derive(Clone, Debug)]
pub(crate) enum StatusReply {
    Host(HostStatus),
    Database(NodeStatus),
}
impl Serialize for StatusReply {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        let mut tuple = serializer.serialize_tuple(2)?;
        match self {
            Self::Host(status) => {
                tuple.serialize_element(&0u8)?;
                tuple.serialize_element(status)?;
            }
            Self::Database(status) => {
                tuple.serialize_element(&1u8)?;
                tuple.serialize_element(status)?;
            }
        }
        tuple.end()
    }
}
impl<'de> Deserialize<'de> for StatusReply {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = StatusReply;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a u8 status scope followed by its status body")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<StatusReply, A::Error> {
                let scope: u8 = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                match scope {
                    0 => seq
                        .next_element()?
                        .map(StatusReply::Host)
                        .ok_or_else(|| serde::de::Error::invalid_length(1, &self)),
                    1 => seq
                        .next_element()?
                        .map(StatusReply::Database)
                        .ok_or_else(|| serde::de::Error::invalid_length(1, &self)),
                    other => Err(serde::de::Error::custom(format!(
                        "unknown status scope {other}"
                    ))),
                }
            }
        }
        deserializer.deserialize_tuple(2, Visitor)
    }
}

// Wire tags are the bincode variant indices, i.e. declaration order. Every
// variant is compiled in every feature set (no `#[cfg]`), so a tag never
// depends on features; builds without a route reject its request with a named
// error. Each variant documents its tag, and `wire_tag_tests` freezes the
// order: append new variants at the end, never reorder or remove without a
// protocol bump.
#[derive(Serialize, Deserialize)]
enum Request {
    /// Tag 0.
    RetirementFiles {
        authority_epoch: u64,
        epoch: u64,
        after: Option<u64>,
        limit: usize,
    },
    /// Tag 1. The first Status binds a session to the host (`None`) or one database.
    Status {
        protocol: u32,
        database: Option<[u8; 16]>,
    },
    /// Tag 2. `starts` says, per generation, where the scan of an unsealed
    /// stream may start and what it must reach.
    Fence {
        epoch: u64,
        starts: Vec<(u64, ScanStart)>,
        /// The owner's reported `unsynced_wal_bytes`: the deadline of both
        /// ends grows with it.
        unsynced_bytes: u64,
    },
    /// Tag 3.
    Seal { epoch: u64 },
    /// Tag 4.
    Stats,
    /// Tag 5.
    StatsDetailed,
    /// Tag 6. Connection-local diagnostics, explicit and disabled by default.
    ConnectionProfile { enabled: bool, reset: bool },
    /// Tag 7.
    OwnerTimelineArm { limit: usize },
    /// Tag 8.
    OwnerTimelineFetch { offset: usize },
    /// Tag 9. Retired CheckpointPosition request shape; the tag is never reused.
    #[allow(
        dead_code,
        reason = "retired request tag 9 stays reserved for wire compatibility"
    )]
    RetiredCheckpointPosition {
        authority_epoch: u64,
        epoch: u64,
        through: u64,
    },
    /// Tag 10. Whole-file retirement. `epoch` older than the authority: older
    /// sealed stream (no seals, no witness). `epoch` equal to it: durably
    /// sealed files of the serving stream, with the adopted Exact witness.
    RetireWalFiles {
        authority_epoch: u64,
        epoch: u64,
        files: Vec<super::storage::RetireProof>,
        witness: Option<super::storage::RetirementWitness>,
    },
    /// Tag 11. Owner durable progress of stream `epoch` for the coordinator's
    /// durable cut. A long-poll: see `DurableProgressReport` for the reply
    /// contract.
    DurableProgress {
        authority_epoch: u64,
        epoch: u64,
        after: u64,
        max_wait_ms: u32,
        sync: bool,
    },
    /// Tag 12. Complete owner persistence counters and owner transport counters.
    PartitionStats,
    /// Tag 13.
    ReleaseLiveEpochPin { epoch: u64, token: [u8; 16] },
    /// Tag 14. Resolve member frame addresses (a hybrid position's `address`)
    /// to owner-pinned file ranges. Keyed by address alone: the serving
    /// generation is `segment_generation`, never a batch epoch, because a
    /// relocated position keeps its logical epoch but names the generation
    /// that now holds its bytes. A retired member answers `NotFound`.
    ResolveLiveRecords {
        authority_epoch: u64,
        members: Vec<PhysicalValueAddress>,
    },
    /// Tag 15.
    LiveTargetStats,
    /// Tag 16.
    ShutdownLiveTarget { epoch: u64 },
    /// Tag 17. `request` names one lease call: its repeat is answered with the
    /// extent the first one granted.
    LeaseLiveExtent { epoch: u64, request: [u8; 16] },
    /// Tag 18.
    AdoptLiveExtent {
        epoch: u64,
        token: [u8; 16],
        through: u64,
        close: bool,
    },
    /// Tag 19.
    OpenLiveExports { authority_epoch: u64 },
    /// Tag 20.
    PreleaseLiveExtent { epoch: u64, after: [u8; 16] },
    /// Tag 21.
    ReplayLiveWal {
        authority_epoch: u64,
        source_epoch: u64,
        from: live_wire::ReplayCursor,
        limit: usize,
        require_end: u64,
    },
    /// Tag 22. Benchmark evidence; owners built without Linux `test-utils`
    /// reply with an error.
    ReadEvidence { epoch: u64, evict: bool },
    /// Tag 23. Benchmark evidence; owners built without Linux `test-utils`
    /// reply with an error.
    ProcessResources { epoch: u64 },
    /// Tag 24.
    InventoryPage(generation_control::InventoryPageRequest),
    /// Tag 25.
    CheckTrimGeneration(generation_control::CheckTrimRequest),
    /// Tag 26.
    TrimGeneration(generation_control::TrimRequest),
    /// Tag 27. Read-only owner WAL file inventory for capacity accounting.
    FileInventoryPage {
        authority_generation: u64,
        source_generation: u64,
        after: Option<u64>,
        limit: u16,
    },
    /// Tag 28. R1 relocation scan: metadata of the complete batches of one
    /// stream in `[from, end)`, active or older sealed
    /// (`storage::RelocationPage`).
    RelocationPage {
        authority_generation: u64,
        source_generation: u64,
        from: super::storage::RelocationCursor,
        end: u64,
        /// The scan cut of a pass without a relocation filter: the page then
        /// names only the first batch at or above it.
        cut: Option<BatchVersion>,
        limit: u16,
    },
    /// Tag 29. Host scope only; idempotent for an identical request.
    /// The authority may retry after an unknown outcome.
    ProvisionDatabase {
        database: [u8; 16],
        partition: PartitionConfig,
        shape_yaml: String,
        live_target: DatabaseLiveTarget,
    },
    /// Tag 30. Host scope only. `authority` is the bound trust principal and
    /// `generation` the coordinator's highest fencing reservation (0 if none).
    DropDatabase {
        database: [u8; 16],
        authority: [u8; 32],
        generation: u64,
    },
    /// Tag 31. Renew the coordinator lease of `authority_epoch` for `holder`.
    /// The reactor answers it inline, ahead of the control queue, so an
    /// exclusive fence, seal or trim cannot delay a renewal. `duration_ms` is
    /// clamped by the owner; the reply carries the granted value.
    RenewCoordinatorLease {
        authority_epoch: u64,
        holder: [u8; 16],
        duration_ms: u32,
    },
    /// Tag 32. A storage-free session probe, the handshake of the sessions a
    /// write depends on. The reactor
    /// answers it inline from the latched inventory snapshot and the session
    /// limits, so the handshake reads no log, grants nothing and never waits
    /// for the control queue or the owner-wide flush barrier. It is accepted as
    /// the session's first request with the same protocol and database binding
    /// checks as `Status`; a later `Status` still revalidates the certificate.
    SessionProbe {
        protocol: u32,
        database: Option<[u8; 16]>,
    },
    /// Tag 33. Build/return the single ArchiveReady barrier for older sealed
    /// files of `epoch`. `archive_shards` is the coordinator's
    /// `ceil(F_archive_owner / 1024)`; `write_geometry` is the current
    /// generation's write geometry used for the owner budget inequality.
    OpenLiveArchive {
        epoch: u64,
        geometry: super::nvmeof::LiveQueueGeometry,
        archive_shards: u32,
        write_geometry: super::nvmeof::LiveQueueGeometry,
    },
    /// Tag 34. Bounded page of the immutable archive snapshot.
    LiveArchiveMapPage {
        epoch: u64,
        map_revision: u64,
        after: Option<(u64, u64)>,
        limit: u16,
    },
    /// Tag 35. Retire archived files: durable root before any namespace revoke.
    RetireArchiveFiles {
        epoch: u64,
        request_id: u64,
        victims: Vec<live_wire::ArchiveRetirementVictim>,
        proofs: Vec<super::storage::RetireProof>,
    },
    /// Tag 36. Incremental or carryover archive retirement status.
    LiveArchiveRetirementStatus {
        epoch: u64,
        include_carryover: bool,
        after_status_revision: Option<u64>,
        after_retired: Option<(u64, u64)>,
        limit: u16,
    },
    /// Tag 37. Coordinator acknowledgement after every holder detached.
    AckArchiveRetirement {
        epoch: u64,
        request_id: u64,
        identities: Vec<(u64, u64)>,
        map_revision: u64,
    },
    /// Tag 38. Delete an empty archive shard after its controller disconnected.
    DeleteArchiveShard {
        epoch: u64,
        shard: u32,
        request_id: u64,
    },
    /// Tag 39. Revision-based wait for archive retirement status.
    WaitLiveArchiveRetirementStatus {
        epoch: u64,
        include_carryover: bool,
        after_status_revision: Option<u64>,
        after_retired: Option<(u64, u64)>,
        limit: u16,
        wait_after_revision: u64,
        max_wait_ms: u32,
    },
}
impl Request {
    /// A plain lease of a new call.
    #[cfg(test)]
    pub(crate) fn lease(epoch: u64) -> Self {
        Self::LeaseLiveExtent {
            epoch,
            request: rand::random(),
        }
    }

    /// Startup/recovery negotiation, durable epoch/retirement maintenance and
    /// live export creation have a different contract from data-path control
    /// messages. A data-path control must not extend its caller's data SLA.
    /// Client and owner both derive their deadline from this method.
    fn timeout(&self, data_timeout: Duration) -> Duration {
        let lifecycle = match self {
            Self::RetirementFiles { .. }
            | Self::Status { .. }
            | Self::Seal { .. }
            // A retirement that outlives this budget on a slow disk needs no
            // larger one: the owner closes the session but finishes what it
            // started, the pass that asked is only deferred, and a retry finds
            // the files gone.
            | Self::RetireWalFiles { .. }
            // A directory scan with `lstat` per file, like retirement pages.
            | Self::FileInventoryPage { .. }
            // Reads and decodes up to one page of WAL groups.
            | Self::RelocationPage { .. }
            | Self::ProvisionDatabase { .. }
            | Self::DropDatabase { .. } => true,
            Self::Stats
            | Self::StatsDetailed
            | Self::PartitionStats
            | Self::ConnectionProfile { .. }
            | Self::OwnerTimelineArm { .. }
            | Self::OwnerTimelineFetch { .. }
            | Self::RetiredCheckpointPosition { .. }
            // A lease renewal is memory work on a lease thread: it must not
            // wait for a lifecycle-class budget, and the data timeout bounds
            // the request's own flight.
            | Self::RenewCoordinatorLease { .. }
            // The reactor answers a probe from memory; the data timeout bounds
            // its own flight, like a renewal.
            | Self::SessionProbe { .. } => false,
            // A long-poll parks for its capped wait on top of the data-path SLA.
            Self::DurableProgress { max_wait_ms, .. } => {
                return data_timeout.saturating_add(durable_progress::capped_wait(*max_wait_ms));
            }
            Self::WaitLiveArchiveRetirementStatus { max_wait_ms, .. } => {
                return data_timeout
                    .saturating_add(archive_retirement_wait::capped_wait(*max_wait_ms));
            }
            // The fence writes back the unsynced tail of the stream it seals.
            Self::Fence { unsynced_bytes, .. } => {
                return data_timeout
                    .max(LIFECYCLE_TIMEOUT.saturating_add(fence_write_back(*unsynced_bytes)));
            }
            // The owner exports every retained file before it replies.
            Self::OpenLiveArchive { archive_shards, .. } => {
                return data_timeout.max(
                    LIFECYCLE_TIMEOUT
                        .saturating_add(ARCHIVE_SHARD_BUDGET.saturating_mul(*archive_shards)),
                );
            }
            Self::ShutdownLiveTarget { .. }
            | Self::OpenLiveExports { .. }
            | Self::LiveArchiveMapPage { .. }
            | Self::RetireArchiveFiles { .. }
            | Self::LiveArchiveRetirementStatus { .. }
            | Self::AckArchiveRetirement { .. }
            | Self::DeleteArchiveShard { .. }
            | Self::ReplayLiveWal { .. }
            | Self::ResolveLiveRecords { .. }
            | Self::PreleaseLiveExtent { .. }
            // Write grants that create an export inline when no preparation
            // published their file: the first lease after open or a fence (a
            // fence revokes every export). The grant itself is memory work and
            // stays short.
            | Self::LeaseLiveExtent { .. } => true,
            Self::AdoptLiveExtent { .. }
            | Self::ReleaseLiveEpochPin { .. }
            | Self::LiveTargetStats
            | Self::ProcessResources { .. } => false,
            Self::ReadEvidence { evict, .. } => *evict,
            // Cold control lane with normal lifecycle deadlines.
            Self::InventoryPage(_) | Self::CheckTrimGeneration(_) | Self::TrimGeneration(_) => {
                true
            }
        };
        if lifecycle {
            data_timeout.max(LIFECYCLE_TIMEOUT)
        } else {
            data_timeout
        }
    }

    fn is_measurement_control(&self) -> bool {
        matches!(
            self,
            Self::Stats
                | Self::StatsDetailed
                | Self::PartitionStats
                | Self::ConnectionProfile { .. }
                | Self::OwnerTimelineArm { .. }
                | Self::OwnerTimelineFetch { .. }
                | Self::ReadEvidence { .. }
                | Self::ProcessResources { .. }
        )
    }
}
#[derive(Clone, Copy, Serialize, Deserialize)]
struct Receipt {
    id: BatchId,
    version: BatchVersion,
    address: PhysicalValueAddress,
}
impl Receipt {
    fn durable(self) -> DurableBatch {
        DurableBatch::from_validated_parts(self.id, self.version, self.address)
    }
}
/// Owner persistence and control counters (`PartitionStats`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PartitionStatsReply {
    pub partition: PartitionStats,
    /// Owner control counters: liveness evidence for a stalled storage path.
    pub control: ControlStats,
}

/// Owner control counters reported by `PartitionStats`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ControlStats {
    /// Exclusive controls whose owner-wide flush barrier was not answered in
    /// time, so the caller was told the barrier expired.
    pub flush_barrier_expired: u64,
    /// Sessions the owner closed because a request deadline expired, indexed by
    /// the stable request kind code. Index `0` is an undecoded frame or a
    /// session that sent no `Status`; unused codes stay zero.
    pub deadline_closes: Vec<u64>,
    /// Control requests whose queue wait plus handling passed the slow-log
    /// threshold; each one logs one timestamped line on the owner.
    pub control_slow_requests: u64,
    /// Largest control queue wait (enqueue to dequeue) in nanoseconds, over
    /// every request this owner admitted.
    pub control_queue_wait_max_ns: u64,
}
/// See `Request` for the wire-tag rules.
#[derive(Serialize, Deserialize, strum::AsRefStr)]
enum Response {
    /// Tag 0. Retired CheckpointPosition reply shape; the tag is never reused.
    #[allow(
        dead_code,
        reason = "retired response tag 0 stays reserved for wire compatibility"
    )]
    RetiredCheckpointPosition {
        database: [u8; 16],
        partition: u32,
        epoch: u64,
        durable_end: u64,
    },
    /// Tag 1.
    RetirementFiles(Vec<u64>),
    /// Tag 2.
    Retired(super::storage::RetirementOutcome),
    /// Tag 3.
    Status(StatusReply),
    /// Tag 4.
    Sealed,
    /// Tag 5.
    Stats {
        groups: u64,
        barriers: u64,
        records: usize,
        metadata: usize,
    },
    /// Tag 6.
    Error(WireError),
    /// Tag 7.
    StatsDetailed {
        groups: u64,
        barriers: u64,
        namespace_syncs: u64,
        records: usize,
        metadata: usize,
    },
    /// Tag 8. Diagnostics must not enlarge every ordinary response value.
    ConnectionProfile(Box<ConnectionProfile>),
    /// Tag 9.
    OwnerTimelineArmed,
    /// Tag 10.
    OwnerTimelinePage {
        records: Vec<super::write_timeline::OwnerTimelineRecord>,
        dropped: u64,
        incomplete: u64,
        more: bool,
    },
    /// Tag 11.
    DurableProgress(DurableProgressReport),
    /// Tag 12. Boxed so ordinary responses do not grow.
    PartitionStats(Box<PartitionStatsReply>),
    /// Tag 13. Live epoch pin released.
    NvmeofEpochReleased,
    /// Tag 14.
    LiveRecords(LiveRecordLocations),
    /// Tag 15. `ReplayLiveWal` page.
    LiveRecovery(live_wire::LiveRecoveryWire),
    /// Tag 16.
    LiveTargetStats(super::nvmeof::LiveTargetStats),
    /// Tag 17.
    LiveLeased(LiveLeased),
    /// Tag 18.
    LiveAdopted(LiveAdopted),
    /// Tag 19.
    LiveExports(LiveExportInfo),
    /// Tag 20.
    ReadEvidence(crate::read_probe::ReadEvidence),
    /// Tag 21.
    ProcessResources(crate::read_probe::ProcessResources),
    /// Tag 22.
    InventoryPage(generation_control::InventoryPageReply),
    /// Tag 23.
    CheckTrimGeneration(generation_control::CheckTrimReply),
    /// Tag 24.
    TrimGeneration(generation_control::TrimReply),
    /// Tag 25. Boxed so ordinary responses do not grow.
    FileInventoryPage(Box<super::remote_db::file_inventory::FileInventoryReply>),
    /// Tag 26. Boxed like FileInventoryPage.
    RelocationPage(Box<super::storage::RelocationPage>),
    /// Tag 27.
    ProvisionDatabase { database: [u8; 16], partition: u32 },
    /// Tag 28.
    DropDatabase { database: [u8; 16], generation: u64 },
    /// Tag 29. The clamped lease duration this owner granted.
    CoordinatorLease { granted_ms: u32 },
    /// Tag 30. Single ArchiveReady barrier after old subsystems are disabled.
    LiveArchiveReady(live_wire::LiveArchiveReady),
    /// Tag 31. Bounded page of the archive snapshot.
    LiveArchiveMap(live_wire::LiveArchiveMapPage),
    /// Tag 32. Archive retirement accepted/pending.
    RetireArchiveFilesAccepted(live_wire::RetireArchiveFilesAccepted),
    /// Tag 33. Archive retirement status.
    LiveArchiveRetirementStatus(live_wire::LiveArchiveRetirementStatusReply),
    /// Tag 34. Archive retirement acknowledged.
    ArchiveRetirementAcked(live_wire::ArchiveRetirementAcked),
    /// Tag 35. Archive shard deleted.
    ArchiveShardDeleted(live_wire::ArchiveShardDeleted),
}

/// Named error of a benchmark evidence request this owner build cannot serve.
#[cfg(not(all(target_os = "linux", feature = "test-utils")))]
const EVIDENCE_UNAVAILABLE: &str = "benchmark evidence requests require test-utils on Linux";

#[cfg(test)]
mod wire_tag_tests;

/// One database's durable fencing authority within an [`OwnerHost`].
pub struct StorageNode {
    inventory: Arc<Mutex<NodeInventory>>,
    control: control::ControlOwner,
    control_context: Arc<control::ControlContext>,
    close_wake: WakeFd,
    #[cfg(test)]
    progress_wait_hook: Mutex<Option<Arc<progress_wait::WaitHook>>>,
    /// Test-only: later `Status`/host requests that revalidated the TLS peer.
    #[cfg(test)]
    revalidation_checks: AtomicU64,
    pub(super) live_nvme_selected: bool,
}
impl StorageNode {
    pub fn open(config: NodeConfig, metrics: Arc<Metrics>) -> Result<Arc<Self>, TcpError> {
        // A fixture opens one node per partition; several fixtures run at once
        // in a test binary. Take the environment's descriptor maximum before
        // the first owner image opens its WAL files.
        #[cfg(test)]
        super::test_bounds::raise_open_file_limit();
        Self::open_inner(config, metrics, inventory::OpenMode::Prepare)
    }

    fn open_inner(
        config: NodeConfig,
        metrics: Arc<Metrics>,
        mode: inventory::OpenMode,
    ) -> Result<Arc<Self>, TcpError> {
        if let Some(error) = super::sys::route_unavailable() {
            return Err(TcpError::new(error));
        }
        let close_wake = WakeFd::for_progress("database close wake")?;
        let inventory = NodeInventory::open_with_mode(config, metrics, mode)?;
        let live_nvme_selected = inventory.live_target_configured;
        let lifecycle = inventory.lifecycle.clone();
        let readers = inventory.readers.clone();
        let active = inventory.active_stream();
        let terminal = inventory.terminal.clone();
        let persistence_failed = inventory.persistence_failed.clone();
        let partition = inventory.config.partition.clone();
        let inventory = Arc::new(Mutex::new(inventory));
        let control_context = Arc::new(control::ControlContext {
            partition,
            inventory: inventory.clone(),
            lifecycle,
            readers,
            active,
            closed: AtomicBool::new(false),
            terminal,
            poison_pending: Arc::new(AtomicBool::new(false)),
            persistence_failed,
            recoverable_live_failure: AtomicBool::new(false),
            poison_gate: Mutex::new(()),
            live_control_gate: Mutex::new(()),
            archive_revoker: Mutex::new(Vec::new()),
            failed_archive_revoke: Mutex::new(Vec::new()),
            deferred_archive_revoke: Mutex::new(Vec::new()),
            archive_stager: Mutex::new(Vec::new()),
            failed_archive_stage: Mutex::new(None),
            archive_stager_epoch: Arc::new(Mutex::new(None)),
            coordinator_lease: Arc::new(coordinator_lease::CoordinatorLeaseCell::new()),
            flush_barrier_expired: AtomicU64::new(0),
            control_slow_requests: AtomicU64::new(0),
            control_queue_wait_max_ns: AtomicU64::new(0),
            deadline_closes: std::array::from_fn(|_| AtomicU64::new(0)),
            #[cfg(test)]
            adopt_pause: Mutex::new(None),
            #[cfg(test)]
            before_fence: Mutex::new(None),
            #[cfg(test)]
            before_open_live_exports: Mutex::new(None),
            #[cfg(test)]
            fail_next_live_exports: AtomicBool::new(false),
            #[cfg(test)]
            refuse_next_renewal: AtomicBool::new(false),
            #[cfg(test)]
            before_open_live_archive: Mutex::new(None),
            #[cfg(test)]
            after_open_live_archive: Mutex::new(None),
            #[cfg(test)]
            before_replay_live_wal: Mutex::new(None),
            #[cfg(test)]
            before_stage_shard: Mutex::new(None),
            #[cfg(test)]
            after_first_teardown_step: Mutex::new(None),
            #[cfg(test)]
            before_publish_live_leases: Mutex::new(None),
            #[cfg(test)]
            live_exports_served: AtomicUsize::new(0),
            #[cfg(test)]
            live_archives_served: AtomicUsize::new(0),
        });
        let control = control::ControlOwner::start(control_context.clone())?;
        Ok(Arc::new(Self {
            inventory,
            control,
            control_context,
            close_wake,
            #[cfg(test)]
            progress_wait_hook: Mutex::new(None),
            #[cfg(test)]
            revalidation_checks: AtomicU64::new(0),
            live_nvme_selected,
        }))
    }

    /// Rootless unit tests for one directly attached inventory (no host RPCs).
    #[cfg(test)]
    pub(crate) fn bench_open_live_fixture(
        config: NodeConfig,
        metrics: Arc<Metrics>,
        configfs: PathBuf,
    ) -> Result<Arc<Self>, TcpError> {
        inventory::with_live_target_fixture(configfs, || Self::open(config, metrics))
    }
    /// Extend the database's keyspace shape in place, without opening a new
    /// owner incarnation. The lifecycle gate excludes fencing while streams
    /// persist their registrations, and the inventory lock releases around the
    /// manifest install.
    pub(crate) fn adopt_shape(&self, shape: crate::key_shape::KeyShape) -> Result<(), TcpError> {
        let _lifecycle = self.control_context.lifecycle.lock();
        let mut guard = self.inventory.lock();
        inventory::NodeInventory::adopt_shape(&mut guard, shape)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_shape_adopt_after_for_test(&self, streams: usize) {
        self.inventory.lock().shape_adopt_fail_after = streams;
    }

    #[cfg(test)]
    pub(crate) fn clear_shape_adopt_fail_for_test(&self) {
        self.inventory.lock().shape_adopt_fail_after = 0;
    }

    #[cfg(test)]
    pub(crate) fn fail_next_shape_adopt_install_for_test(&self) {
        self.inventory.lock().shape_adopt_install_fail = true;
    }

    #[cfg(test)]
    pub(crate) fn stream_count_for_test(&self) -> usize {
        let _lifecycle = self.control_context.lifecycle.lock();
        self.inventory.lock().stream_count()
    }

    pub fn status(&self) -> Result<NodeStatus, TcpError> {
        if self.control_context.poison_pending.load(Ordering::Acquire) {
            return Err(TcpError::new("reader authority is poison-pending"));
        }
        // The gate orders status after any lifecycle step in progress: those
        // steps release the inventory across their syncs.
        let _lifecycle = self.control_context.lifecycle.lock();
        self.inventory.lock().status()
    }
    /// Final owner-process shutdown, after serving sessions have stopped.
    /// Returns actual target teardown evidence; ordinary database close must
    /// not call this because the owner cannot accept another epoch afterward.
    pub fn finish_live_target_shutdown(
        &self,
    ) -> Result<Option<super::nvmeof::LiveTargetStats>, TcpError> {
        if !self.live_nvme_selected {
            return Ok(None);
        }
        self.control.finish_live_target_shutdown().map(Some)
    }

    /// The database this node serves (session binding in protocol tests).
    #[cfg(test)]
    pub(crate) fn database(&self) -> [u8; 16] {
        self.control_context.partition.inventory.database
    }

    /// Database drop: stop routing, close every session and invalidate read
    /// authority. Irreversible; the host drops the node once sessions exit.
    pub(crate) fn close_for_drop(&self, generation: u64) -> Result<(), TcpError> {
        let _gate = self.control_context.live_control_gate.lock();
        let _lifecycle = self.control_context.lifecycle.lock();
        let high_water = self.inventory.lock().highest_fenced_generation();
        if generation < high_water {
            return Err(TcpError::with_kind(
                io::ErrorKind::InvalidInput,
                format!("DropDatabase: stale fencing generation {generation} < {high_water}"),
            ));
        }
        self.control_context.closed.store(true, Ordering::Release);
        self.control_context.readers.write().invalidate();
        // Interrupt a parked DurableProgress request of this database.
        self.close_wake.signal().map_err(TcpError::component)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.control_context.closed.load(Ordering::Acquire)
    }

    /// Highest fencing generation this owner ever recorded for the database
    /// (its fence high-water). Zero when never fenced.
    #[cfg(test)]
    pub(crate) fn fence_high_water(&self) -> Result<u64, TcpError> {
        let _lifecycle = self.control_context.lifecycle.lock();
        Ok(self.inventory.lock().highest_fenced_generation())
    }

    /// Owner-process preparation totals (bytes, nanoseconds, completed files),
    /// including streams replaced by fencing. Not part of the wire protocol.
    pub fn wal_prewrite_stats(&self) -> (u64, u64, u64) {
        self.inventory.lock().wal_prewrite_stats()
    }

    /// Owner-process count of live exports that a request created inline, by
    /// request kind, including epochs replaced by fencing. Not part of the
    /// wire protocol.
    pub fn live_inline_export_stats(&self) -> LiveInlineExportStats {
        self.inventory.lock().inline_exports
    }

    /// Owner-process R1 seal/retirement counters and the grant-path gate
    /// waits they must not cause. Not part of the wire protocol.
    #[cfg(test)]
    pub(crate) fn file_maintenance_stats(&self) -> FileMaintenanceStats {
        self.inventory.lock().file_maintenance
    }

    /// Start this owner incarnation's ordered R1 evidence stream at
    /// `<case_output>/capacity/r1-events/owner_O<partition>/<incarnation>.jsonl`.
    /// Events cover live grants that roll files, durable seals, retirement
    /// steps and record/connection pins taken from now on. Not wire-visible.
    pub fn enable_r1_events(
        &self,
        config: &crate::distributed::r1_events::R1EventConfig,
    ) -> Result<(), TcpError> {
        NodeInventory::enable_r1_events(&self.inventory, config)
    }

    #[cfg(test)]
    pub(crate) fn config_for_test(&self) -> NodeConfig {
        self.inventory.lock().config.clone()
    }

    /// Write the terminal line and close this owner's stream. A process that
    /// never calls this leaves an incomplete (`.partial`) stream.
    pub fn finish_r1_events(&self) -> Result<(), TcpError> {
        let events = self
            .inventory
            .lock()
            .r1_events
            .take()
            .ok_or_else(|| TcpError::new("r1 event stream is not enabled"))?;
        events.log().finish().map_err(TcpError::component)
    }

    /// Test-only: make the retirement revoke step report one victim file as
    /// not revoked, so its R1 file carries no `target_io_drained` /
    /// `target_removed` (the victim without a binding case). The revoke itself
    /// still runs. Returns whether the file had a live binding.
    #[cfg(test)]
    pub(crate) fn skip_retirement_revoke_report_for_test(
        &self,
        generation: u64,
        file: u64,
    ) -> bool {
        self.inventory
            .lock()
            .skip_retirement_revoke_report_for_test(generation, file)
    }

    /// Test-only: stop the file preparers after their current step (see
    /// `ControlOwner::stop_preparers_for_test`). No grant may follow.
    #[cfg(test)]
    pub(crate) fn stop_file_preparers_for_test(&self) {
        self.control.stop_preparers_for_test();
    }

    #[cfg(test)]
    pub(crate) fn bench_live_grant_profiles(&self) -> serde_json::Value {
        self.control.grant_profiles()
    }
    /// Install a live target manager after open: the gate owns the manager and
    /// the inventory records that one is installed.
    #[cfg(test)]
    pub(crate) fn install_live_target(
        &self,
        target: super::nvmeof::live_target::LiveTargetManager,
    ) -> Result<(), TcpError> {
        let mut slot = self.control_context.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        if slot.is_some() || inventory.live_target_configured {
            return Err(TcpError::new("live target fixture already installed"));
        }
        inventory.live_target_configured = true;
        inventory.set_archive_budget(
            super::nvmeof::target_accounting::ArchiveBudget::of_export(Some(target.export()))
                .map_err(TcpError::component)?,
        );
        *slot = Some(target);
        Ok(())
    }
    /// Test access to the installed live bindings, taken through the gate.
    #[cfg(test)]
    pub(crate) fn live_binding_snapshot_for_test(
        &self,
    ) -> Vec<(
        (u64, u64),
        super::nvmeof::live_storage::LiveTargetBinding,
        bool,
    )> {
        self.inventory.lock().live_binding_snapshot()
    }

    #[cfg(test)]
    pub(crate) fn with_live_target<R>(
        &self,
        f: impl FnOnce(&mut super::nvmeof::live_target::LiveTargetManager) -> R,
    ) -> R {
        let mut slot = self.control_context.lifecycle.lock();
        f(slot.as_mut().expect("live target installed"))
    }
    /// Test access to a gated lifecycle step: the gate, then the inventory.
    #[cfg(test)]
    pub(crate) fn with_lifecycle<R>(
        &self,
        f: impl FnOnce(
            &mut parking_lot::MutexGuard<'_, NodeInventory>,
            &mut inventory::LifecycleSlot,
        ) -> R,
    ) -> R {
        let mut slot = self.control_context.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        f(&mut inventory, &mut slot)
    }
    #[cfg(test)]
    pub(crate) fn pause_next_persist(
        &self,
        epoch: u64,
    ) -> Result<
        (
            std::sync::mpsc::Receiver<()>,
            std::sync::mpsc::SyncSender<()>,
        ),
        TcpError,
    > {
        let log = self
            .inventory
            .lock()
            .active(epoch)
            .map_err(TcpError::component)?;
        Ok(log.pause_next_persist())
    }

    /// Test-only: archive open requests this owner began serving.
    #[cfg(test)]
    pub(crate) fn live_archives_served(&self) -> usize {
        // Relaxed, like the counter it reads: test evidence, not a barrier.
        self.control_context
            .live_archives_served
            .load(Ordering::Relaxed)
    }

    /// Test-only: live export exchanges this owner began serving.
    #[cfg(test)]
    pub(crate) fn live_exports_served(&self) -> usize {
        // Relaxed, like the counter it reads: test evidence, not a barrier.
        self.control_context
            .live_exports_served
            .load(Ordering::Relaxed)
    }

    /// Release every live read pin the control session `session` owned. A
    /// session that ended can no longer send `ReleaseLiveEpochPin`, so its pins
    /// must not defer a retirement forever. Called when the session loop exits
    /// (`reactor::serve_session`).
    ///
    /// Fault contract: losing the control session is a fault. RF1 has no
    /// failover, and the session is the incarnation's liveness. A read that is
    /// still in flight on a grant of that session is no longer pinned, so a
    /// concurrent retirement revoke may make it fail-stop. The coordinator's
    /// retry and the controller-loss probe bound it; it is never classified as
    /// a retired member.
    pub(crate) fn release_session_pins(&self, session: u64) {
        let present = self
            .inventory
            .lock()
            .live_pins
            .values()
            .any(|pin| pin.session == session);
        if present {
            // Lock order: live-control gate, then inventory.
            let _gate = self.control_context.live_control_gate.lock();
            self.inventory.lock().release_session_pins(session);
        }
        // The release can be what leaves a deferred poison quiescent; run it
        // without the gate, which its own `try_lock` needs.
        self.control_context.finish_poison_if_quiescent();
    }

    /// Test-only: whether `file_index`'s read-pin counter in `epoch` is closed.
    #[cfg(test)]
    pub(crate) fn file_pin_closed_for_test(&self, epoch: u64, file_index: u64) -> bool {
        self.inventory
            .lock()
            .file_pin_closed_for_test(epoch, file_index)
    }

    /// Test-only: take one owner read pin on a file of `epoch` under `session`.
    #[cfg(test)]
    pub(crate) fn pin_file_for_test(
        &self,
        token: [u8; 16],
        epoch: u64,
        session: u64,
        file_index: u64,
    ) -> bool {
        self.inventory
            .lock()
            .pin_file_for_test(token, epoch, session, file_index)
    }

    /// Test-only: `(token, authority epoch)` of every live owner read pin.
    #[cfg(test)]
    pub(crate) fn live_pin_tokens(&self) -> Vec<([u8; 16], u64)> {
        self.inventory
            .lock()
            .live_pins
            .iter()
            .map(|(token, pin)| (*token, pin.epoch))
            .collect()
    }

    /// Test-only: owner-wide flush barriers this owner enqueued so far.
    #[cfg(test)]
    pub(crate) fn flush_barriers_sent(&self) -> u64 {
        self.control.flush_barriers_sent()
    }

    /// Test-only: an admitted fence is queued behind earlier work.
    #[cfg(test)]
    pub(crate) fn queued_fence_for_test(&self) -> bool {
        self.control.queued_fence_for_test()
    }

    /// Test-only: an admitted live-export request is queued behind earlier work.
    #[cfg(test)]
    pub(crate) fn queued_live_exports_for_test(&self) -> bool {
        self.control.queued_live_exports_for_test()
    }

    /// Test-only: park the next serving retirement between its revoke and its
    /// root. Returns `(entered, resume)`.
    #[cfg(test)]
    pub(crate) fn pause_retirement_after_revoke(&self) -> inventory::RevokeParkTest {
        self.inventory.lock().pause_after_revoke()
    }

    /// Test-only: park the next serving retirement after its proofs are
    /// validated and before it closes the victims' counters. Returns
    /// `(entered, resume)`.
    #[cfg(test)]
    pub(crate) fn pause_retirement_before_reserve(&self) -> inventory::RevokeParkTest {
        self.inventory.lock().pause_before_serving_reserve()
    }

    /// Test-only: park the next serving retirement after it closes the
    /// victims' counters and before it revokes their bindings. Returns
    /// `(entered, resume)`.
    #[cfg(test)]
    pub(crate) fn pause_retirement_after_reserve(&self) -> inventory::RevokeParkTest {
        self.inventory.lock().pause_after_serving_reserve()
    }

    /// Test-only: park the next `ResolveLiveRecords` after its file leases
    /// exist (counters incremented) and before its token is published.
    /// Returns `(entered, resume)`.
    #[cfg(test)]
    pub(crate) fn join_archive_revoker_for_test(&self) -> Result<(), TcpError> {
        self.control_context.join_archive_revoker()
    }

    #[cfg(test)]
    pub(crate) fn join_archive_stager_for_test(&self) {
        self.control_context.join_archive_stager();
    }

    #[cfg(test)]
    pub(crate) fn set_archive_revoker_for_test(&self, handle: control::ArchiveRevokerHandle) {
        self.control_context.archive_revoker.lock().push(handle);
    }

    #[cfg(test)]
    pub(crate) fn archive_revoker_finished_for_test(&self) -> bool {
        let handles = self.control_context.archive_revoker.lock();
        handles.iter().all(|handle| handle.is_finished())
    }

    #[cfg(test)]
    pub(crate) fn archive_revoker_taken_for_test(&self) -> bool {
        self.control_context.archive_revoker.lock().is_empty()
    }

    #[cfg(test)]
    pub(crate) fn set_before_open_live_archive_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.before_open_live_archive.lock() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_after_open_live_archive_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.after_open_live_archive.lock() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_before_replay_live_wal_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.before_replay_live_wal.lock() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_before_open_live_exports_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.before_open_live_exports.lock() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_live_exports_for_test(&self) {
        // Relaxed: armed before the request that reads it is sent.
        self.control_context
            .fail_next_live_exports
            .store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn refuse_next_renewal_for_test(&self) {
        // Relaxed: armed before the request that reads it is sent.
        self.control_context
            .refuse_next_renewal
            .store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn set_before_stage_shard_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.before_stage_shard.lock() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_after_first_teardown_step_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.control_context.after_first_teardown_step.lock() = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn pause_before_publish_live_leases(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(1);
        *self.control_context.before_publish_live_leases.lock() = Some(Box::new(move || {
            // A dropped test receiver means "do not park".
            if entered.send(()).is_ok() {
                let _ = resume_rx.recv();
            }
        }));
        (entered_rx, resume_tx)
    }
    #[cfg(test)]
    pub(crate) fn contains_batch(&self, epoch: u64, id: BatchId) -> Result<bool, TcpError> {
        let log = self
            .inventory
            .lock()
            .active(epoch)
            .map_err(TcpError::component)?;
        log.lookup(id)
            .map(|batch| batch.is_some())
            .map_err(TcpError::component)
    }

    /// Test-only: file indexes with an installed live binding for `epoch`.
    #[cfg(test)]
    pub(crate) fn live_binding_files(&self, epoch: u64) -> Vec<u64> {
        self.inventory.lock().live_binding_files(epoch)
    }

    /// Serve this one database directly: protocol tests only. Production
    /// owners serve through [`OwnerHost::serve`], which routes by database.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn serve(
        self: &Arc<Self>,
        listener: TcpListener,
        tls: TlsFiles,
        limits: TcpLimits,
        shutdown: Arc<ServeShutdown>,
    ) -> Result<(), TcpError> {
        limits.validate()?;
        self.validate_limits(limits)?;
        let node = self.clone();
        listener::serve_listener(
            listener,
            tls,
            limits,
            shutdown,
            Arc::new(move |session_id, session, verifier, shutdown| {
                reactor::serve_session(&node, session_id, session, limits, shutdown, verifier, None)
            }),
        )
    }

    /// This database's geometry must fit the transport's frame bound and its
    /// largest Status reply.
    pub(crate) fn validate_limits(&self, limits: TcpLimits) -> Result<(), TcpError> {
        // The status no longer grows with retained history; the largest reply
        // carrying generation data is a full inventory page.
        let mut largest_status = self.status()?;
        largest_status.active_epoch = Some(u64::MAX);
        largest_status.highest_fenced_generation = u64::MAX;
        largest_status.inventory_revision = u64::MAX;
        wire_codec(limits.max_frame_bytes)
            .serialized_size(&reactor::Envelope {
                protocol: PROTOCOL,
                id: u64::MAX,
                body: Response::Status(StatusReply::Database(largest_status)),
            })
            .map_err(TcpError::component)?;
        wire_codec(limits.max_frame_bytes)
            .serialized_size(&reactor::Envelope {
                protocol: PROTOCOL,
                id: u64::MAX,
                body: Response::InventoryPage(generation_control::InventoryPageReply {
                    incarnation: [u8::MAX; 16],
                    revision: u64::MAX,
                    entries: vec![
                        InventoryGeneration {
                            generation: u64::MAX,
                            state: OwnerGenerationState::Abandoned,
                            durable_end: u64::MAX,
                        };
                        generation_control::page_capacity(limits.max_frame_bytes)
                    ],
                    next: Some(u64::MAX),
                }),
            })
            .map_err(TcpError::component)?;
        Ok(())
    }

    #[cfg(test)]
    fn handle(&self, request: Request, limits: TcpLimits) -> Result<Response, TcpError> {
        self.control_context.handle_profiled(request, limits)
    }
}

#[derive(Clone)]
struct ServerTlsConfig {
    config: Option<Arc<ServerConfig>>,
    verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
}

/// Test-only: fails one kind of exchange of the maintenance sessions.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct OwnerFault {
    /// A request kind name, `connect` or `copy`.
    pub(crate) exchange: &'static str,
    pub(crate) kind: io::ErrorKind,
    pub(crate) message: &'static str,
    /// The transport fails and the session breaks; else the owner answers.
    pub(crate) breaks: bool,
    pub(crate) fired: AtomicU64,
}

#[cfg(test)]
impl OwnerFault {
    pub(crate) fn fire(&self) -> TcpError {
        // Relaxed: the test reads it after the pass returned.
        self.fired.fetch_add(1, Ordering::Relaxed);
        TcpError::with_kind(self.kind, self.message)
    }
}

/// Persistent multiplexed connection with explicit TLS or trusted-TCP mode.
/// Synchronous control APIs drive the same correlated protocol as the read owner.
/// Lost replies do not imply rejected writes; failed connections are not retried in place.
pub struct Client {
    stream: reactor::Session,
    expected: PartitionConfig,
    shape: KeyShape,
    timeout: Duration,
    broken: bool,
    frame_limit: usize,
    max_reads: usize,
    page_limit: usize,
    diagnostics: Option<TcpReadProfile>,
    reactor: reactor::ClientState,
    connected_status: Option<NodeStatus>,
    connect_profile: ClientConnectProfile,
    polling: PollingPolicy,
    /// The authenticated route of this session, kept so the read lane can
    /// rebuild an aborted session on the same owner. It carries no pin state:
    /// the lifetime-export model removed the export pins.
    route: connect_shared::ReconnectRoute,
    live_config: Option<LiveClientConfig>,
    live_exports: Option<(u64, LiveExportInfo, u64)>,
    /// The archive map of one epoch. It never changes, so sessions of one
    /// owner share it.
    live_archive: Option<Arc<live_control::ClientLiveArchive>>,
    /// The coordinator's archive open plan for this epoch, set from the fence
    /// prepare reports before the read lanes start.
    archive_plan: Option<live_archive::ArchiveOpenPlan>,
    /// Test-only: unit fixtures that fake the owner's permanent export have no
    /// live target to grant a real pin, so the permanent read path uses a
    /// synthetic token. Never set in production.
    #[cfg(test)]
    synthetic_permanent_pin: bool,
    /// Test-only injected control replies, consumed in order before the real
    /// exchange. Used to exercise coordinator protocol fallbacks without an
    /// owner.
    #[cfg(test)]
    test_replies: std::collections::VecDeque<Result<Response, TcpError>>,
    /// Test-only requests answered by `test_replies`, in order.
    #[cfg(test)]
    test_requests: Vec<Request>,
    /// Test-only: the exchange of this session that fails.
    #[cfg(test)]
    pub(crate) fault: Option<Arc<OwnerFault>>,
    /// Counts the control sessions of this client. A replaced session starts a
    /// new value, so a live read grant opened under the old session is never
    /// reused: the owner released that session's pins when it closed.
    read_session: u64,
    live_pool: Option<Arc<super::nvmeof::live_pool::LiveControllerPool>>,
    live_writer: Option<live_client::LiveWriteQueue>,
    live_writer_closing: bool,
    live_leased: live_client::LeasedWriter,
    live_write_failed: bool,
    /// Distinct packed page writes the pack layout may keep in flight per
    /// extent (design §17.2, §19.2). The default admits two, so a rewrite of an
    /// open page overlaps a write of a fresh page above it; one reproduces the
    /// single-page-write sequence exactly.
    packed_page_inflight: usize,
    #[cfg(any(test, feature = "test-utils"))]
    live_write_local_fixture: bool,
    live_counters: Option<Arc<super::nvmeof::live_metrics::LiveNvmeCounters>>,
    live_metrics: Option<Arc<super::nvmeof::live_metrics::LiveNvmeMetrics>>,
    progress_wait: Option<progress_wait::ClientProgressWait>,
    /// The coordinator's lease on this owner, when this client is a write
    /// worker's client. Leased writes check it before every submission.
    lease_validity: Option<Arc<super::remote_db::coordinator_lease::LeaseValidity>>,
    /// W1: resume a leased write after a transient transport break. The
    /// database config decides; a client that is not a write worker leaves it
    /// false, so a read or control client never rebuilds itself in place.
    resume_writes: bool,
    /// The database's one DMA reaper. A resume that detaches a dead queue hands
    /// it here instead of draining it on the worker thread: `LiveIo::shutdown`
    /// is unbounded and the kernel keep-alive can hold a lost command.
    /// Capacity: one queue per owner worker; a full reaper fails the resume.
    resume_reaper: Option<std::sync::mpsc::SyncSender<Option<live_client::LiveWriteQueue>>>,
    /// Test only: stand-in for the namespace-resolution wait on the write path.
    #[cfg(test)]
    late_namespace_wait: Option<std::sync::Arc<dyn Fn(Instant) -> io::Result<()> + Send + Sync>>,
}
impl Client {
    /// Break the control session, as a failed exchange does. A test whose
    /// control client also wrote drops the writer, which a control client of
    /// the read service never has.
    #[cfg(test)]
    pub(crate) fn break_session_for_test(&mut self) {
        self.live_writer = None;
        self.broken = true;
    }

    /// True once an exchange failed: the session carries no further request.
    pub(crate) fn is_broken(&self) -> bool {
        self.broken
    }

    /// Read counters and their registry, I/O timeout, pool and connect timeout
    /// captured once when the owner control actor starts.
    #[allow(
        clippy::type_complexity,
        reason = "the five values are one direct read service's immutable context"
    )]
    pub(crate) fn read_context(
        &self,
    ) -> (
        Option<Arc<super::nvmeof::live_metrics::LiveNvmeCounters>>,
        Option<Duration>,
        Option<Arc<super::nvmeof::live_pool::LiveControllerPool>>,
        u64,
        Option<Arc<super::nvmeof::live_metrics::LiveNvmeMetrics>>,
    ) {
        (
            self.live_counters.clone(),
            self.live_config
                .as_ref()
                .map(|config| Duration::from_millis(config.io_timeout_ms)),
            self.live_pool.clone(),
            self.live_config
                .as_ref()
                .map_or(0, |config| config.connect_timeout_ms),
            self.live_metrics.clone(),
        )
    }

    pub fn connect(
        endpoint: &str,
        tls: &TlsFiles,
        timeout: Duration,
        expected: PartitionConfig,
        shape: &KeyShape,
    ) -> Result<Self, TcpError> {
        let shared = tls.client_config_with_identity()?;
        Self::connect_shared(endpoint, tls, shared, timeout, expected, shape)
    }
    pub(crate) fn connect_shared(
        endpoint: &str,
        tls: &TlsFiles,
        client_config: ClientTlsConfig,
        timeout: Duration,
        expected: PartitionConfig,
        shape: &KeyShape,
    ) -> Result<Self, TcpError> {
        connect_shared::connect(
            endpoint,
            tls,
            client_config,
            expected,
            shape,
            connect_shared::SessionSetup {
                deadline: Instant::now() + timeout,
                timeout,
                progress: None,
            },
        )
    }
    /// Connect with a `SessionProbe` as the session's first request.
    ///
    /// Test handle on the probe handshake: the probe is answered inline, so
    /// this constructor succeeds while the owner's control queue or flusher is
    /// parked. Production code reaches the same path through
    /// `connect_shared::connect_probe`.
    #[cfg(test)]
    pub(crate) fn connect_probe(
        endpoint: &str,
        tls: &TlsFiles,
        timeout: Duration,
        expected: PartitionConfig,
        shape: &KeyShape,
    ) -> Result<Self, TcpError> {
        let client_config = tls.client_config_with_identity()?;
        connect_shared::connect_probe(
            endpoint,
            tls,
            client_config,
            expected,
            shape,
            connect_shared::SessionSetup {
                deadline: Instant::now() + timeout,
                timeout,
                progress: None,
            },
        )
    }

    /// The session of a lease renewer or a durable-cut poller. `setup_within`
    /// bounds the connect and the handshake apart from the session's request
    /// policy `timeout`, so that one unanswered connect cannot use up the
    /// caller's whole budget. The handshake is a `SessionProbe`: it never waits
    /// for the owner's control queue.
    #[allow(clippy::too_many_arguments, reason = "one session's route and bounds")]
    pub(crate) fn connect_progress_shared(
        endpoint: &str,
        tls: &TlsFiles,
        client_config: ClientTlsConfig,
        timeout: Duration,
        setup_within: Duration,
        expected: PartitionConfig,
        shape: &KeyShape,
        stop: Arc<WakeFd>,
    ) -> Result<Self, TcpError> {
        connect_shared::connect_probe(
            endpoint,
            tls,
            client_config,
            expected,
            shape,
            connect_shared::SessionSetup {
                deadline: Instant::now() + setup_within.min(timeout),
                timeout,
                progress: Some(stop),
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn push_test_reply(&mut self, reply: TestReply) {
        let reply = match reply {
            TestReply::ArchiveRetirementStatus {
                retired,
                status_revision,
            } => Ok(Response::LiveArchiveRetirementStatus(
                live_wire::LiveArchiveRetirementStatusReply {
                    status_revision,
                    retired,
                    shards: Vec::new(),
                    next_status: None,
                    next_retired: None,
                    archive_map_revision: 1,
                },
            )),
            TestReply::RetireArchiveFilesAccepted {
                request_id,
                pending_ids,
                state,
                durable_root,
            } => Ok(Response::RetireArchiveFilesAccepted(
                live_wire::RetireArchiveFilesAccepted {
                    request_id,
                    pending_ids,
                    state,
                    durable_root,
                },
            )),
            TestReply::ArchiveRetirementAcked {
                request_id,
                identities,
            } => Ok(Response::ArchiveRetirementAcked(
                live_wire::ArchiveRetirementAcked {
                    request_id,
                    identities,
                },
            )),
            TestReply::NotFound(message) => {
                Err(TcpError::with_kind(std::io::ErrorKind::NotFound, message))
            }
        };
        self.test_replies.push_back(reply);
    }
    #[cfg(test)]
    pub(crate) fn take_test_request_summary(&mut self) -> Vec<TestRequestSummary> {
        std::mem::take(&mut self.test_requests)
            .into_iter()
            .map(|request| match request {
                Request::RetireArchiveFiles { victims, .. } => {
                    TestRequestSummary::RetireArchiveFiles {
                        victims: victims
                            .into_iter()
                            .map(|victim| (victim.generation, victim.file_index))
                            .collect(),
                    }
                }
                Request::AckArchiveRetirement { identities, .. } => {
                    TestRequestSummary::AckArchiveRetirement { identities }
                }
                Request::WaitLiveArchiveRetirementStatus { .. } => {
                    TestRequestSummary::WaitLiveArchiveRetirementStatus
                }
                Request::LiveArchiveRetirementStatus { .. } => {
                    TestRequestSummary::LiveArchiveRetirementStatus
                }
                _ => TestRequestSummary::Other,
            })
            .collect()
    }
    /// The control session generation this client currently holds.
    pub(crate) fn read_session(&self) -> u64 {
        self.read_session
    }

    /// Latest authenticated status, from connect and every Status/Fence reply;
    /// not a fresh health probe.
    #[allow(
        clippy::expect_used,
        reason = "connect stores the authenticated status before the client is returned"
    )]
    pub(crate) fn connected_status(&self) -> &NodeStatus {
        self.connected_status
            .as_ref()
            .expect("connected client status")
    }
    /// Whether this client retains a locally usable session, not a live peer
    /// health probe. A broken client returns `None`: its underlying session may
    /// have been aborted or merely marked unusable, so absence is not proven.
    #[cfg(test)]
    pub(crate) fn session_present(&self) -> Option<bool> {
        (!self.broken).then_some(true)
    }

    pub(crate) fn connect_profile(&self) -> ClientConnectProfile {
        self.connect_profile
    }
    fn request(&mut self, request: Request) -> Result<Response, TcpError> {
        self.request_inner(request, None)
    }

    /// Drain the reply of an accepted asynchronous control request before
    /// closing the control session, bounded by `deadline`.
    pub(crate) fn drain_pending_control(&mut self, deadline: Instant) -> Result<(), TcpError> {
        self.drain_control(deadline)
    }
    fn request_inner(
        &mut self,
        request: Request,
        profile: Option<&mut TcpReadProfile>,
    ) -> Result<Response, TcpError> {
        #[cfg(test)]
        if let Some(reply) = self.test_replies.pop_front() {
            self.test_requests.push(request);
            return reply;
        }
        if self.diagnostics.is_none() || request.is_measurement_control() {
            return self.exchange(&request, profile);
        }
        let mut measured = TcpReadProfile::default();
        let response = self.exchange(&request, Some(&mut measured));
        if let Some(profile) = profile {
            profile.add(measured);
        }
        if response.is_ok()
            && let Some(total) = &mut self.diagnostics
        {
            total.add(measured);
        }
        response
    }
    fn exchange(
        &mut self,
        request: &Request,
        profile: Option<&mut TcpReadProfile>,
    ) -> Result<Response, TcpError> {
        self.exchange_correlated(request, profile)
    }
    /// Capture/reset this authenticated connection's server clocks. The caller
    /// keeps this extra control exchange outside measured data operations.
    /// # Errors
    /// Returns transport, protocol or remote errors; failed connections cannot be reused.
    pub fn connection_profile(
        &mut self,
        enabled: bool,
        reset: bool,
    ) -> Result<ConnectionProfile, TcpError> {
        // Exclude this diagnostic control exchange from the client transport
        // snapshot, including the encrypted profile response itself.
        let client_transport = self.transport_progress_stats();
        let mut previous = self.diagnostics.take().unwrap_or_default();
        previous.socket = self.stream.sock.profile.take().unwrap_or_default();
        // The control exchange is deliberately outside both client timing
        // windows and the returned transport snapshot.
        self.stream.configure_transport_stats(false, false);
        let response = self.request(Request::ConnectionProfile { enabled, reset })?;
        match response {
            Response::ConnectionProfile(mut profile) => {
                self.stream.configure_transport_stats(enabled, reset);
                self.stream.sock.profile = enabled.then(|| {
                    if reset {
                        SocketProfile::default()
                    } else {
                        previous.socket
                    }
                });
                self.diagnostics = enabled.then(|| {
                    if reset {
                        TcpReadProfile::default()
                    } else {
                        previous
                    }
                });
                profile.client = previous;
                profile.client_transport = client_transport;
                Ok(*profile)
            }
            response => self.wrong_variant("ConnectionProfile", &response, "ConnectionProfile"),
        }
    }
    pub(crate) fn owner_timeline_arm(&mut self, limit: usize) -> Result<(), TcpError> {
        match self.request(Request::OwnerTimelineArm { limit })? {
            Response::OwnerTimelineArmed => Ok(()),
            response => self.wrong_variant("OwnerTimelineArm", &response, "OwnerTimelineArmed"),
        }
    }

    pub(crate) fn owner_timeline_fetch_partial(
        &mut self,
    ) -> (
        Vec<super::write_timeline::OwnerTimelineRecord>,
        u64,
        u64,
        Option<TcpError>,
    ) {
        let mut records = Vec::new();
        let mut dropped = 0;
        let mut incomplete = 0;
        loop {
            match self.request(Request::OwnerTimelineFetch {
                offset: records.len(),
            }) {
                Ok(Response::OwnerTimelinePage {
                    records: page,
                    dropped: d,
                    incomplete: i,
                    more,
                }) => {
                    if more && page.is_empty() {
                        return (
                            records,
                            dropped,
                            incomplete,
                            Some(TcpError::new("empty owner timeline page")),
                        );
                    }
                    records.extend(page);
                    dropped = d;
                    incomplete = i;
                    if !more {
                        return (records, dropped, incomplete, None);
                    }
                }
                Ok(_) => {
                    return (
                        records,
                        dropped,
                        incomplete,
                        Some(TcpError::new("unexpected owner timeline response")),
                    );
                }
                Err(error) => return (records, dropped, incomplete, Some(error)),
            }
        }
    }
    pub(crate) fn owner_timeline_arm_until(
        &mut self,
        limit: usize,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(TcpError::new("owner timeline deadline expired"));
        }
        let previous = self.timeout;
        self.timeout = previous.min(remaining);
        let result = self.owner_timeline_arm(limit);
        self.timeout = previous;
        result
    }

    pub(crate) fn owner_timeline_page_until(
        &mut self,
        offset: usize,
        deadline: Instant,
    ) -> Result<
        (
            Vec<super::write_timeline::OwnerTimelineRecord>,
            u64,
            u64,
            bool,
        ),
        TcpError,
    > {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(TcpError::new("owner timeline deadline expired"));
        }
        let previous = self.timeout;
        self.timeout = previous.min(remaining);
        let response = self.request(Request::OwnerTimelineFetch { offset });
        self.timeout = previous;
        match response? {
            Response::OwnerTimelinePage {
                records,
                dropped,
                incomplete,
                more,
            } => {
                if more && records.is_empty() {
                    return Err(TcpError::new("empty owner timeline page"));
                }
                Ok((records, dropped, incomplete, more))
            }
            response => self.wrong_variant("OwnerTimelineFetch", &response, "OwnerTimelinePage"),
        }
    }

    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    /// # Errors
    /// Returns transport, epoch validation or remote Linux evidence errors.
    pub fn read_evidence_for_benchmark(
        &mut self,
        epoch: u64,
        evict: bool,
    ) -> Result<crate::read_probe::ReadEvidence, TcpError> {
        match self.request(Request::ReadEvidence { epoch, evict })? {
            Response::ReadEvidence(evidence) => Ok(evidence),
            response => self.wrong_variant("ReadEvidence", &response, "ReadEvidence"),
        }
    }
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    /// # Errors
    /// Returns authenticated transport, epoch or process accounting errors.
    pub fn process_resources_for_benchmark(
        &mut self,
        epoch: u64,
    ) -> Result<crate::read_probe::ProcessResources, TcpError> {
        match self.request(Request::ProcessResources { epoch })? {
            Response::ProcessResources(resources) => Ok(resources),
            response => self.wrong_variant("ProcessResources", &response, "ProcessResources"),
        }
    }
    fn wrong_response<T>(
        &mut self,
        request: &str,
        detail: impl std::fmt::Display,
    ) -> Result<T, TcpError> {
        self.broken = true;
        Err(TcpError::new(format!(
            "{request} reply failed check: {detail}"
        )))
    }
    fn wrong_variant<T>(
        &mut self,
        request: &str,
        response: &Response,
        expected: &str,
    ) -> Result<T, TcpError> {
        self.wrong_response(
            request,
            format_args!("expected {expected}, received {}", response.as_ref()),
        )
    }
    #[allow(
        clippy::expect_used,
        reason = "the named suite is TLS 1.3 by definition"
    )]
    fn shape_sha256(yaml: &str) -> String {
        // This named TLS 1.3 suite always supplies SHA-256. Rustls/ring is
        // enabled by experimental-distributed, including no-test-utils clients.
        let hash = rustls::crypto::ring::cipher_suite::TLS13_AES_128_GCM_SHA256
            .tls13()
            .expect("TLS13_AES_128_GCM_SHA256 is a TLS 1.3 suite")
            .common
            .hash_provider
            .hash(yaml.as_bytes());
        let mut hex = String::with_capacity(64);
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        for byte in hash.as_ref() {
            hex.push(char::from(DIGITS[(byte >> 4) as usize]));
            hex.push(char::from(DIGITS[(byte & 15) as usize]));
        }
        hex
    }
    fn check_status(&mut self, request: &str, status: NodeStatus) -> Result<NodeStatus, TcpError> {
        if status.partition != self.expected {
            return self.wrong_response(
                request,
                "partition differs from the client partition configuration",
            );
        }
        let expected_shape = self.shape.to_yaml().map_err(TcpError::component)?;
        let owner_shape =
            crate::distributed::shape_compat::parse_shape(&status.shape_yaml, "owner status shape")
                .map_err(|error| TcpError::with_kind(error.kind(), error.to_string()))?;
        if crate::distributed::shape_compat::same_compatible(&owner_shape, &self.shape).is_err() {
            return self.wrong_response(
                request,
                format_args!(
                    "shape_yaml SHA-256 owner={} client={}",
                    Self::shape_sha256(&status.shape_yaml),
                    Self::shape_sha256(&expected_shape)
                ),
            );
        }
        if !(1024..=HARD_FRAME_LIMIT).contains(&status.max_frame_bytes) {
            return self.wrong_response(
                request,
                format_args!(
                    "max_frame_bytes={}; expected 1024..={HARD_FRAME_LIMIT}",
                    status.max_frame_bytes
                ),
            );
        }
        if !(1..=256).contains(&status.max_reads) {
            return self.wrong_response(
                request,
                format_args!("max_reads={}; expected 1..=256", status.max_reads),
            );
        }
        if !(1..=1024).contains(&status.recovery_page_batches) {
            return self.wrong_response(
                request,
                format_args!(
                    "recovery_page_batches={}; expected 1..=1024",
                    status.recovery_page_batches
                ),
            );
        }
        // An active generation is always the owner high-water.
        if status
            .active_epoch
            .is_some_and(|epoch| epoch == 0 || epoch != status.highest_fenced_generation)
        {
            return self.wrong_response(
                request,
                format_args!(
                    "active_epoch={:?} is not the owner high-water {}",
                    status.active_epoch, status.highest_fenced_generation
                ),
            );
        }
        self.frame_limit = status.max_frame_bytes;
        self.max_reads = status.max_reads;
        self.page_limit = status.recovery_page_batches;
        self.polling = status.polling;
        // A status or fence reply is the latest authenticated owner state; the
        // live connect records its incarnation in the durable intent.
        self.connected_status = Some(status.clone());
        Ok(status)
    }
    pub fn status(&mut self) -> Result<NodeStatus, TcpError> {
        match self.request(Request::Status {
            protocol: PROTOCOL,
            database: Some(self.expected.inventory.database),
        })? {
            Response::Status(StatusReply::Database(status)) => self.check_status("Status", status),
            response => self.wrong_variant("Status", &response, "Status(Database)"),
        }
    }
    /// The storage-free handshake: the same authenticated decision state as
    /// `status`, answered inline by the reactor. A write resume, the lease
    /// renewers and the durable-cut pollers use it; other sessions keep
    /// `status`.
    pub(crate) fn session_probe(&mut self) -> Result<NodeStatus, TcpError> {
        match self.request(Request::SessionProbe {
            protocol: PROTOCOL,
            database: Some(self.expected.inventory.database),
        })? {
            Response::Status(StatusReply::Database(status)) => {
                self.check_status("SessionProbe", status)
            }
            response => self.wrong_variant("SessionProbe", &response, "Status(Database)"),
        }
    }
    pub fn fence_to(
        &mut self,
        epoch: u64,
        starts: Vec<(u64, ScanStart)>,
    ) -> Result<NodeStatus, TcpError> {
        let unsynced_bytes = self
            .connected_status
            .as_ref()
            .map_or(0, |status| status.unsynced_wal_bytes);
        match self.request(Request::Fence {
            epoch,
            starts,
            unsynced_bytes,
        })? {
            Response::Status(StatusReply::Database(status))
                if status.active_epoch == Some(epoch) =>
            {
                self.check_status("Fence", status)
            }
            Response::Status(StatusReply::Database(status)) => self.wrong_response(
                "Fence",
                format_args!("active_epoch={:?}, expected {epoch}", status.active_epoch),
            ),
            response => self.wrong_variant("Fence", &response, "Status(Database)"),
        }
    }
    fn check_receipt(
        &self,
        batch: &CompleteBatch,
        receipt: Receipt,
    ) -> Result<DurableBatch, TcpError> {
        let address = receipt.address;
        if receipt.id != batch.id()
            || receipt.version != batch.version()
            || receipt.id.database != self.expected.inventory.database
            || address.partition != self.expected.partition
            || address.segment_generation != receipt.version.epoch
            || usize::try_from(address.len).ok() != Some(batch.encoded().len())
            || address.offset.checked_add(u64::from(address.len)).is_none()
            || address.offset % self.expected.fragment_bytes + u64::from(address.len)
                > self.expected.fragment_bytes
        {
            return Err(TcpError::new(
                "receipt differs from requested complete batch",
            ));
        }
        Ok(receipt.durable())
    }
    pub fn seal(&mut self, epoch: u64) -> Result<(), TcpError> {
        match self.request(Request::Seal { epoch })? {
            Response::Sealed => Ok(()),
            response => self.wrong_variant("Seal", &response, "Sealed"),
        }
    }
    /// Complete owner persistence counters.
    pub fn stats(&mut self) -> Result<PartitionStats, TcpError> {
        self.partition_stats().map(|reply| reply.partition)
    }
    /// Owner persistence counters with the owner's control counters.
    pub fn partition_stats(&mut self) -> Result<PartitionStatsReply, TcpError> {
        match self.request(Request::PartitionStats)? {
            Response::PartitionStats(reply) => Ok(*reply),
            response => self.wrong_variant("PartitionStats", &response, "PartitionStats"),
        }
    }
}

impl TlsFiles {
    fn trusted_mode(&self) -> Result<bool, TcpError> {
        let trusted = self.transport.is_native();
        if trusted
            && [&self.ca, &self.cert, &self.key]
                .iter()
                .any(|path| !path.as_os_str().is_empty())
        {
            return Err(TcpError::new(
                "trusted-network transport requires empty TLS credential paths",
            ));
        }
        Ok(trusted)
    }
    #[allow(
        clippy::expect_used,
        reason = "the hasher is configured for a 32-byte digest just above"
    )]
    fn material(
        &self,
    ) -> Result<
        (
            RootCertStore,
            Vec<CertificateDer<'static>>,
            PrivateKeyDer<'static>,
            [u8; 32],
        ),
        TcpError,
    > {
        fn bounded(path: &std::path::Path) -> Result<Vec<u8>, TcpError> {
            let file = fs::File::open(path)?;
            if file.metadata()?.len() > 1024 * 1024 {
                return Err(TcpError::new("TLS material exceeds size bound"));
            }
            let mut bytes = Vec::new();
            file.take(1024 * 1024 + 1).read_to_end(&mut bytes)?;
            if bytes.len() > 1024 * 1024 {
                return Err(TcpError::new("TLS material exceeds size bound"));
            }
            Ok(bytes)
        }
        let ca = bounded(&self.ca)?;
        let cert = bounded(&self.cert)?;
        let key = bounded(&self.key)?;
        let mut hash = blake2b_simd::Params::new().hash_length(32).to_state();
        for bytes in [&ca, &cert, &key] {
            hash.update(&(bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        let identity = hash.finalize().as_bytes().try_into().expect("32-byte hash");
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(ca))
            .map_err(TcpError::component)?;
        Ok((
            roots,
            vec![CertificateDer::from(cert)],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key)),
            identity,
        ))
    }
    fn server_config(&self) -> Result<ServerTlsConfig, TcpError> {
        if self.trusted_mode()? {
            return Ok(ServerTlsConfig {
                config: None,
                verifier: None,
            });
        }
        let (roots, cert, key, _) = self.material()?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .map_err(TcpError::component)?;
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(TcpError::component)?
            .with_client_cert_verifier(verifier.clone())
            .with_single_cert(cert, key)
            .map_err(TcpError::component)?;
        config.alpn_protocols = vec![self.transport.alpn()];
        Ok(ServerTlsConfig {
            config: Some(Arc::new(config)),
            verifier: Some(verifier),
        })
    }
    #[cfg(test)]
    pub(crate) fn client_config(&self) -> Result<Arc<ClientConfig>, TcpError> {
        self.client_config_with_identity()?
            .config
            .ok_or_else(|| TcpError::new("trusted-network transport has no TLS client config"))
    }
    pub(crate) fn client_config_with_identity(&self) -> Result<ClientTlsConfig, TcpError> {
        if self.trusted_mode()? {
            return Ok(ClientTlsConfig { config: None });
        }
        let (roots, cert, key, _identity) = self.material()?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = rustls::client::WebPkiServerVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .map_err(TcpError::component)?;
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(TcpError::component)?
            .with_webpki_verifier(verifier)
            .with_client_auth_cert(cert, key)
            .map_err(TcpError::component)?;
        config.alpn_protocols = vec![self.transport.alpn()];
        Ok(ClientTlsConfig {
            config: Some(Arc::new(config)),
        })
    }
}

fn wire_codec(limit: usize) -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(limit as u64)
        .reject_trailing_bytes()
}
#[cfg(test)]
fn read_frame<T: serde::de::DeserializeOwned>(
    stream: &mut impl Read,
    limit: usize,
) -> Result<T, TcpError> {
    let bytes = read_frame_bytes(stream, limit)?;
    wire_codec(limit)
        .deserialize(&bytes)
        .map_err(TcpError::component)
}
#[cfg(test)]
fn read_frame_bytes(stream: &mut impl Read, limit: usize) -> Result<Vec<u8>, TcpError> {
    let mut bytes = Vec::new();
    read_frame_into(stream, limit, &mut bytes)?;
    Ok(bytes)
}
#[cfg(test)]
fn read_frame_length(stream: &mut impl Read, limit: usize) -> Result<usize, TcpError> {
    let mut header = [0; 4];
    stream.read_exact(&mut header)?;
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > limit {
        return Err(TcpError::new("frame length exceeds limit"));
    }
    Ok(len)
}
#[cfg(test)]
fn read_frame_into(
    stream: &mut impl Read,
    limit: usize,
    bytes: &mut Vec<u8>,
) -> Result<(), TcpError> {
    let len = read_frame_length(stream, limit)?;
    bytes.resize(len, 0);
    stream.read_exact(bytes)?;
    Ok(())
}
#[cfg(test)]
fn write_frame<T: Serialize>(
    stream: &mut impl Write,
    message: &T,
    limit: usize,
) -> Result<(), TcpError> {
    let frame = encode_frame(message, limit)?;
    stream.write_all(&frame)?;
    stream.flush()?;
    Ok(())
}
#[cfg(test)]
fn encode_frame<T: Serialize>(message: &T, limit: usize) -> Result<Vec<u8>, TcpError> {
    let mut frame = Vec::new();
    encode_frame_into(message, limit, &mut frame)?;
    Ok(frame)
}
#[cfg(test)]
fn encode_frame_into<T: Serialize>(
    message: &T,
    limit: usize,
    frame: &mut Vec<u8>,
) -> Result<(), TcpError> {
    let size = wire_codec(limit)
        .serialized_size(message)
        .map_err(TcpError::component)? as usize;
    encode_sized_frame_into(message, limit, size, frame)
}
fn encode_sized_frame_into<T: Serialize>(
    message: &T,
    limit: usize,
    size: usize,
    frame: &mut Vec<u8>,
) -> Result<(), TcpError> {
    if size == 0 || size > limit {
        return Err(TcpError::new("frame length exceeds limit"));
    }
    frame.clear();
    frame.reserve_exact(size + 4);
    frame.extend_from_slice(&(size as u32).to_be_bytes());
    // Like bincode::serialize, reserve after bounded sizing and serialize once
    // without repeating that sizing walk. No bytes escape before size validation.
    wire_codec(limit)
        .with_no_limit()
        .serialize_into(&mut *frame, message)
        .map_err(TcpError::component)?;
    if frame.len() != size + 4 {
        return Err(TcpError::new("serialized frame size changed"));
    }
    // One application write prevents a separate tiny TLS record for the header.
    Ok(())
}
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

/// Test-only summary of a control request answered by an injected reply.
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum TestRequestSummary {
    RetireArchiveFiles { victims: Vec<(u64, u64)> },
    AckArchiveRetirement { identities: Vec<(u64, u64)> },
    WaitLiveArchiveRetirementStatus,
    LiveArchiveRetirementStatus,
    Other,
}

/// Test-only injected control reply, converted to the private `Response` inside
/// `Client::push_test_reply`.
#[cfg(test)]
pub(crate) enum TestReply {
    ArchiveRetirementStatus {
        retired: Vec<live_wire::ArchiveRetiredEntry>,
        status_revision: u64,
    },
    RetireArchiveFilesAccepted {
        request_id: u64,
        pending_ids: Vec<(u64, u64)>,
        state: live_wire::ArchiveRetirementPhase,
        durable_root: bool,
    },
    ArchiveRetirementAcked {
        request_id: u64,
        identities: Vec<(u64, u64)>,
    },
    NotFound(String),
}

#[cfg(test)]
pub(crate) mod test_replies;
