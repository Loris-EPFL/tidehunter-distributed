//! Wire protocol: version, transport handshake, requests and replies.

use super::*;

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
/// 62 removes the benchmark requests ReadEvidence, ProcessResources, Stats and
/// StatsDetailed and the retired CheckpointPosition tags; later tags shift.
/// 63 removes OwnerTimelineArm and OwnerTimelineFetch; later tags shift.
/// 64 removes ConnectionProfile; later tags shift.
pub(super) const PROTOCOL: u32 = 64;

pub(crate) const HARD_FRAME_LIMIT: usize = 64 * 1024 * 1024;

/// Leave one protocol request slot available for ordered checkpoint control.
pub(in crate::distributed) const APPEND_COMMAND_WINDOW: usize = reactor::SESSION_REQUESTS - 1;

pub(in crate::distributed) const APPEND_SESSION_BYTES: usize = reactor::SESSION_BYTES;

pub(super) const MODE_MAGIC: [u8; 4] = *b"THDP";

/// Mode ids 2-9 were the removed OFI backends. They stay retired and are never
/// reassigned, so a preface from a binary that still had them can never match a
/// current mode.
pub(super) fn transport_mode_id(transport: &Transport) -> u8 {
    match transport {
        Transport::Tcp => 1,
        Transport::TcpTrusted => 10,
    }
}

pub(super) fn write_transport_mode(
    stream: &mut (impl Read + Write),
    transport: &Transport,
) -> io::Result<()> {
    let mut preface = [0; 8];
    preface[..4].copy_from_slice(&MODE_MAGIC);
    preface[4..6].copy_from_slice(&(PROTOCOL as u16).to_be_bytes());
    preface[6] = transport_mode_id(transport);
    stream.write_all(&preface)?;
    stream.flush()
}

pub(super) fn read_transport_mode(
    stream: &mut impl Read,
    expected: &Transport,
) -> Result<(), TcpError> {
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
// error. A variant's tag is its position, and `wire_tag_tests` freezes the
// order: append new variants at the end, never reorder or remove without a
// protocol bump.
#[derive(Serialize, Deserialize)]
pub(super) enum Request {
    RetirementFiles {
        authority_epoch: u64,
        epoch: u64,
        after: Option<u64>,
        limit: usize,
    },
    /// The first Status binds a session to the host (`None`) or one database.
    Status {
        protocol: u32,
        database: Option<[u8; 16]>,
    },
    /// `starts` says, per generation, where the scan of an unsealed
    /// stream may start and what it must reach.
    Fence {
        epoch: u64,
        starts: Vec<(u64, ScanStart)>,
        /// The owner's reported `unsynced_wal_bytes`: the deadline of both
        /// ends grows with it.
        unsynced_bytes: u64,
    },
    Seal {
        epoch: u64,
    },
    /// Whole-file retirement. `epoch` older than the authority: older
    /// sealed stream (no seals, no witness). `epoch` equal to it: durably
    /// sealed files of the serving stream, with the adopted Exact witness.
    RetireWalFiles {
        authority_epoch: u64,
        epoch: u64,
        files: Vec<crate::distributed::storage::RetireProof>,
        witness: Option<crate::distributed::storage::RetirementWitness>,
    },
    /// Owner durable progress of stream `epoch` for the coordinator's
    /// durable cut. A long-poll: see `DurableProgressReport` for the reply
    /// contract.
    DurableProgress {
        authority_epoch: u64,
        epoch: u64,
        after: u64,
        max_wait_ms: u32,
        sync: bool,
    },
    /// Complete owner persistence counters and owner transport counters.
    PartitionStats,
    ReleaseLiveEpochPin {
        epoch: u64,
        token: [u8; 16],
    },
    /// Resolve member frame addresses (a hybrid position's `address`)
    /// to owner-pinned file ranges. Keyed by address alone: the serving
    /// generation is `segment_generation`, never a batch epoch, because a
    /// relocated position keeps its logical epoch but names the generation
    /// that now holds its bytes. A retired member answers `NotFound`.
    ResolveLiveRecords {
        authority_epoch: u64,
        members: Vec<PhysicalValueAddress>,
    },
    LiveTargetStats,
    ShutdownLiveTarget {
        epoch: u64,
    },
    /// `request` names one lease call: its repeat is answered with the
    /// extent the first one granted.
    LeaseLiveExtent {
        epoch: u64,
        request: [u8; 16],
    },
    AdoptLiveExtent {
        epoch: u64,
        token: [u8; 16],
        through: u64,
        close: bool,
    },
    OpenLiveExports {
        authority_epoch: u64,
    },
    PreleaseLiveExtent {
        epoch: u64,
        after: [u8; 16],
    },
    ReplayLiveWal {
        authority_epoch: u64,
        source_epoch: u64,
        from: live_wire::ReplayCursor,
        limit: usize,
        require_end: u64,
    },
    InventoryPage(generation_control::InventoryPageRequest),
    CheckTrimGeneration(generation_control::CheckTrimRequest),
    TrimGeneration(generation_control::TrimRequest),
    /// Read-only owner WAL file inventory for capacity accounting.
    FileInventoryPage {
        authority_generation: u64,
        source_generation: u64,
        after: Option<u64>,
        limit: u16,
    },
    /// R1 relocation scan: metadata of the complete batches of one
    /// stream in `[from, end)`, active or older sealed
    /// (`storage::RelocationPage`).
    RelocationPage {
        authority_generation: u64,
        source_generation: u64,
        from: crate::distributed::storage::RelocationCursor,
        end: u64,
        /// The scan cut of a pass without a relocation filter: the page then
        /// names only the first batch at or above it.
        cut: Option<BatchVersion>,
        limit: u16,
    },
    /// Host scope only; idempotent for an identical request.
    /// The authority may retry after an unknown outcome.
    ProvisionDatabase {
        database: [u8; 16],
        partition: PartitionConfig,
        shape_yaml: String,
        live_target: DatabaseLiveTarget,
    },
    /// Host scope only. `authority` is the bound trust principal and
    /// `generation` the coordinator's highest fencing reservation (0 if none).
    DropDatabase {
        database: [u8; 16],
        authority: [u8; 32],
        generation: u64,
    },
    /// Renew the coordinator lease of `authority_epoch` for `holder`.
    /// The reactor answers it inline, ahead of the control queue, so an
    /// exclusive fence, seal or trim cannot delay a renewal. `duration_ms` is
    /// clamped by the owner; the reply carries the granted value.
    RenewCoordinatorLease {
        authority_epoch: u64,
        holder: [u8; 16],
        duration_ms: u32,
    },
    /// A storage-free session probe, the handshake of the sessions a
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
    /// Build/return the single ArchiveReady barrier for older sealed
    /// files of `epoch`. `archive_shards` is the coordinator's
    /// `ceil(F_archive_owner / 1024)`; `write_geometry` is the current
    /// generation's write geometry used for the owner budget inequality.
    OpenLiveArchive {
        epoch: u64,
        geometry: crate::distributed::nvmeof::LiveQueueGeometry,
        archive_shards: u32,
        write_geometry: crate::distributed::nvmeof::LiveQueueGeometry,
    },
    /// Bounded page of the immutable archive snapshot.
    LiveArchiveMapPage {
        epoch: u64,
        map_revision: u64,
        after: Option<(u64, u64)>,
        limit: u16,
    },
    /// Retire archived files: durable root before any namespace revoke.
    RetireArchiveFiles {
        epoch: u64,
        request_id: u64,
        victims: Vec<live_wire::ArchiveRetirementVictim>,
        proofs: Vec<crate::distributed::storage::RetireProof>,
    },
    /// Incremental or carryover archive retirement status.
    LiveArchiveRetirementStatus {
        epoch: u64,
        include_carryover: bool,
        after_status_revision: Option<u64>,
        after_retired: Option<(u64, u64)>,
        limit: u16,
    },
    /// Coordinator acknowledgement after every holder detached.
    AckArchiveRetirement {
        epoch: u64,
        request_id: u64,
        identities: Vec<(u64, u64)>,
        map_revision: u64,
    },
    /// Delete an empty archive shard after its controller disconnected.
    DeleteArchiveShard {
        epoch: u64,
        shard: u32,
        request_id: u64,
    },
    /// Revision-based wait for archive retirement status.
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
    /// Startup/recovery negotiation, durable epoch/retirement maintenance and
    /// live export creation have a different contract from data-path control
    /// messages. A data-path control must not extend its caller's data SLA.
    /// Client and owner both derive their deadline from this method.
    pub(super) fn timeout(&self, data_timeout: Duration) -> Duration {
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
            Self::PartitionStats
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
            | Self::LiveTargetStats => false,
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
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) struct Receipt {
    pub(super) id: BatchId,
    pub(super) version: BatchVersion,
    pub(super) address: PhysicalValueAddress,
}

impl Receipt {
    pub(super) fn durable(self) -> DurableBatch {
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
pub(super) enum Response {
    RetirementFiles(Vec<u64>),
    Retired(crate::distributed::storage::RetirementOutcome),
    Status(StatusReply),
    Sealed,
    Error(WireError),
    DurableProgress(DurableProgressReport),
    /// Boxed so ordinary responses do not grow.
    PartitionStats(Box<PartitionStatsReply>),
    /// Live epoch pin released.
    NvmeofEpochReleased,
    LiveRecords(LiveRecordLocations),
    /// `ReplayLiveWal` page.
    LiveRecovery(live_wire::LiveRecoveryWire),
    LiveTargetStats(crate::distributed::nvmeof::LiveTargetStats),
    LiveLeased(LiveLeased),
    LiveAdopted(LiveAdopted),
    LiveExports(LiveExportInfo),
    InventoryPage(generation_control::InventoryPageReply),
    CheckTrimGeneration(generation_control::CheckTrimReply),
    TrimGeneration(generation_control::TrimReply),
    /// Boxed so ordinary responses do not grow.
    FileInventoryPage(Box<crate::distributed::remote_db::file_inventory::FileInventoryReply>),
    /// Boxed like FileInventoryPage.
    RelocationPage(Box<crate::distributed::storage::RelocationPage>),
    ProvisionDatabase {
        database: [u8; 16],
        partition: u32,
    },
    DropDatabase {
        database: [u8; 16],
        generation: u64,
    },
    /// The clamped lease duration this owner granted.
    CoordinatorLease {
        granted_ms: u32,
    },
    /// Single ArchiveReady barrier after old subsystems are disabled.
    LiveArchiveReady(live_wire::LiveArchiveReady),
    /// Bounded page of the archive snapshot.
    LiveArchiveMap(live_wire::LiveArchiveMapPage),
    /// Archive retirement accepted/pending.
    RetireArchiveFilesAccepted(live_wire::RetireArchiveFilesAccepted),
    /// Archive retirement status.
    LiveArchiveRetirementStatus(live_wire::LiveArchiveRetirementStatusReply),
    /// Archive retirement acknowledged.
    ArchiveRetirementAcked(live_wire::ArchiveRetirementAcked),
    /// Archive shard deleted.
    ArchiveShardDeleted(live_wire::ArchiveShardDeleted),
}

pub(super) fn wire_codec(limit: usize) -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(limit as u64)
        .reject_trailing_bytes()
}

pub(super) fn encode_sized_frame_into<T: Serialize>(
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
