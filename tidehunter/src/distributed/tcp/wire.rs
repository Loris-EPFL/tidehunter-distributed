//! Wire protocol: version, transport handshake, requests and replies.

use super::*;

/// Version of the wire protocol, sent in the connection preface. Both sides of
/// a connection must have the same version, so every change of a request, of a
/// reply or of their meaning raises it.
pub(super) const PROTOCOL: u32 = 67;

pub(crate) const HARD_FRAME_LIMIT: usize = 64 * 1024 * 1024;

/// Leave one protocol request slot available for ordered checkpoint control.
pub(in crate::distributed) const APPEND_COMMAND_WINDOW: usize = reactor::SESSION_REQUESTS - 1;

pub(in crate::distributed) const APPEND_SESSION_BYTES: usize = reactor::SESSION_BYTES;

pub(super) const MODE_MAGIC: [u8; 4] = *b"THDP";

/// The id of a transport in the connection preface. An id is never reassigned,
/// so that the preface of an older binary cannot match a current mode; 2 to 9
/// are retired.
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

/// What became of the generation an open fenced on this owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum HolderState {
    /// This open holds it.
    Held,
    /// A newer open fenced the database, or another open holds the generation.
    TakenOver,
    /// Nobody holds it: this owner process has not seen it fenced, as after a
    /// restart, or the generation is sealed.
    Unheld,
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
    /// stream may start and what it must reach. `holder` names one open of
    /// the database: the generation is bound to it, so a repeated fence of
    /// the same holder is answered and one of another holder is refused.
    Fence {
        epoch: u64,
        holder: [u8; 16],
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
    /// Relocation scan: metadata of the complete batches of one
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
    /// Whether `holder` still holds `authority_epoch`. The reactor answers it
    /// inline, ahead of the control queue, so an exclusive fence, seal or trim
    /// cannot delay it.
    CheckHolder {
        authority_epoch: u64,
        holder: [u8; 16],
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
            // The reactor answers a holder check and a probe from memory; the
            // data timeout bounds their own flight.
            | Self::CheckHolder { .. }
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
    /// What became of the asking open's generation.
    Holder {
        state: HolderState,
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
