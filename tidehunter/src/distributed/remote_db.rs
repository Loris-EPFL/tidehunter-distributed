//! Static RF1 database authority over authenticated TCP Value WAL partitions.
//!
//! One coordinator host holds the native directory lock and durable authority
//! manifest. Every restart durably reserves a new epoch, fences ALL registered nodes,
//! then validates a committed checkpoint and replays its complete sealed tails.
//! Copying the authority directory to another live host is unsupported; failover
//! requires a separately established lease/consensus protocol.
//!
//! Paper §§3.1/3.3: logical allocation, complete WAL authority and publication are
//! separate. An RPC timeout never authorizes skipping a batch or reusing its ID.
//! Values remain on the selected node's native WAL. The coordinator retains only
//! native-routed index references and bounded in-flight complete batches.

use super::codec::{CompleteBatch, Mutation};
use super::durability::{DurabilityTier, DurableCutConfig};
pub use super::hybrid::HybridIndexConfig;
use super::hybrid::StoredSnapshot;
use super::hybrid::loader::CutLatch;
use super::hybrid::loader::{CutSources, allocation_capacity};
use super::hybrid::position::VersionPosition;
use super::hybrid::read::ValueReader;
use super::hybrid::region::StreamFront;
use super::hybrid::replay::{ReplayTransport, replay_into};
use super::hybrid::table::{HybridTable, ResolvedValue};
use super::native_publication::NativePublicationRouting;
use super::reference_directory::ReferenceDirectory;
use super::storage::{
    DurableBatch, PartitionConfig, PartitionStats, StaticInventory, WAL_REPLAY_WINDOW_BATCHES,
    encode_metadata, install_metadata, read_metadata,
};
use super::storage::{LocalDbError, LocalDbStats, LocalInventoryConfig};
use super::tcp::{
    Client, DEFAULT_ARCHIVE_QUEUE_SIZE, MAX_ARCHIVE_QUEUE_SIZE, OwnerGenerationState, TlsFiles,
};
use super::types::{BatchId, BatchVersion, MutationVersion};
use super::write_timeline::{WriteTimeline, WriteTimelineSample, WriteTimelineStage, WriteWait};
use crate::key_shape::{KeyShape, KeySpace};
use crate::lock::DbLock;
use crate::metrics::Metrics;
use minibytes::Bytes;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod callback_starts;
mod stream_positions;
use stream_positions::{OwnerTail, check_stream_bound, seed_positions};
mod coordinator_io;
pub(crate) mod coordinator_lease;
mod failure;
use coordinator_io::CoordinatorIoCategory;
pub(in crate::distributed::remote_db) use failure::{
    FirstFailure, failure_context, record_first_failure,
};
mod authority_lifecycle;
pub(crate) use authority_lifecycle::drop_db;
pub use authority_lifecycle::{AuthorityLifecycle, OwnerControlConfig};
mod concurrent;
mod dead_wal_files;
mod r1_events;
mod relocation;
pub use concurrent::ConcurrentRemoteDatabase;
#[cfg(feature = "experimental-fabric")]
pub use concurrent::FabricProviderEvidence;
pub use concurrent::LiveFinalShutdownEvidence;
pub(crate) use relocation::RelocationReport;
#[cfg(feature = "test_methods")]
pub(crate) use relocation::{CallbackDecision, RelocationGate};
mod durable_cut;
pub use coordinator_io::{
    CoordinatorIoSnapshot, FileIo, coordinator_io_snapshot, diagnostics_clock_ns,
    set_coordinator_allocation_accounting,
};
pub use durable_cut::{DurableCutStats, RecoveredCut};
mod archive_retirement;
mod fencing_generations;
pub(crate) mod file_inventory;
use fencing_generations::AuthorityGeneration;
#[cfg(test)]
use fencing_generations::GenerationState;
pub(crate) mod pending_read;
pub(crate) use pending_read::ReadTraceChild;
pub use pending_read::ReadTraceSnapshot;
pub(crate) mod write_core;
use write_core::completion::{AppendCompletion, GroupCompletion, WorkerAccounting};
use write_core::owner_queue::OwnerQueue;
use write_core::owner_sender::{OrderedCommand, OwnerSender};
use write_core::transport_budget::{
    AppendByteBudget, DEFAULT_OWNER_APPEND_OCCUPANCY, validate_owner_occupancy,
};
use write_core::worker_group::{GroupDrain, WorkerPolicy, take_ready_group};
pub(crate) mod read_cache;
mod transports;
pub use pending_read::ReadProfileMonitor;
use pending_read::ReadService;
pub use read_cache::{
    KEYSPACE_COUNTER_COUNT, PerKeyspaceReadCacheStats, ReadCacheShardLoad, ReadCacheShardStats,
    ReadCacheStats,
};
use read_cache::{ReadCache, ReadCachePolicy};
mod snapshots;
pub use snapshots::{RemoteReadProfile, ShutdownStats};

pub const BACKEND_ID: &str = "tidehunter-tcp-rf1";
const MANIFEST: &str = "tcp-database-authority-v1";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RemoteEndpoint {
    pub partition: u32,
    pub address: String,
    pub server_name: String,
}

/// The controller NQNs this open expects to keep: each endpoint's new-epoch
/// current-generation NQN plus its new-epoch archive shard NQNs. Also returns
/// the database/partition NQN scope prefixes used to keep other databases out
/// of retirement.
pub(crate) fn expected_controller_nqns(
    database: [u8; 16],
    endpoints: &[RemoteEndpoint],
    reports: &[super::tcp::FencePrepareReport],
    epoch: u64,
) -> (
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
) {
    let mut expected = std::collections::BTreeSet::new();
    let mut scope_prefixes = std::collections::BTreeSet::new();
    for (endpoint, report) in endpoints.iter().zip(reports) {
        let partition = endpoint.partition;
        scope_prefixes.insert(format!(
            "nqn.2026-01.local.tidehunter:{}",
            crate::distributed::tcp::host::identity::subsystem_scope(&database, partition)
        ));
        expected.insert(
            crate::distributed::nvmeof::live_storage::wal_export_name(
                crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM,
                database,
                partition,
                epoch,
                0,
            )
            .nqn,
        );
        let archive_shards = report
            .archive_owner_files
            .div_ceil(crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM);
        for shard in 0..archive_shards {
            expected.insert(crate::distributed::nvmeof::live_storage::archive_shard_nqn(
                database,
                partition,
                epoch,
                u32::try_from(shard).unwrap_or(u32::MAX),
            ));
        }
    }
    (expected, scope_prefixes)
}

/// Recovery contract of a crashed owner stream: what a reopen keeps of a
/// stream whose previous coordinator epoch ended without a checkpoint.
///
/// Only recovery differs. Both contracts acknowledge a write under the same
/// tier rule (page cache for `native`, fsync for `synchronous`), so a caller
/// sees no difference until an owner restart or a power loss.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryContract {
    /// Native Tidehunter's recovery rule (paper §3.1), and the default here:
    /// recovery replays every CRC-valid WAL entry from the replay-from
    /// position up to the first missing or invalid entry. A write that
    /// reached the owner WAL is recovered even if its writer crashed or got an
    /// error before the acknowledgement, so an uncertain write with a lost
    /// reply is recovered instead of dropped. The write path pays no witness
    /// cost: no ledger append per release group and no committer fsync.
    ///
    /// A released frame always lies in that contiguous prefix: release is
    /// prefix-ordered over the same frames the owner appends in order, so no
    /// released frame can sit above a hole. The scan therefore never drops an
    /// acknowledged frame that survived on the device; it drops only frames
    /// whose predecessors are missing, which an acknowledged frame cannot be.
    #[default]
    Native,
    /// The stricter committed-prefix witness (design I8/I9, opt-in): an owner
    /// frame is acknowledged only after a commit record covering it is on the
    /// device, and recovery stops at that record instead of at the owner's
    /// CRC-valid scan end. A frame whose bytes are valid on the owner but that
    /// no record covers is then never replayed, so a write whose reply was
    /// lost is dropped on reopen. This adds one ledger append for each release
    /// group and, at the synchronous tier, one group-committed `fdatasync`
    /// before any acknowledgement.
    CommittedWitness,
}

impl RecoveryContract {
    /// The config label, also used by documentation and reports.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::CommittedWitness => "committed_witness",
        }
    }

    /// Whether this contract bounds recovery by the committed-prefix witness.
    #[must_use]
    pub const fn is_committed_witness(self) -> bool {
        matches!(self, Self::CommittedWitness)
    }

    /// [`Self::Native`], the value a config document without the key means.
    #[must_use]
    pub const fn is_default(&self) -> bool {
        matches!(self, Self::Native)
    }
}

/// Distinct packed page writes in flight per extent when `target_inflight` is
/// absent: the design's §19.2 default. Two lets a rewrite of an open page
/// overlap a write of the fresh page above it; one reproduces the
/// single-page-write sequence exactly.
pub(crate) const PACKED_PAGE_INFLIGHT_DEFAULT: usize = 2;

/// Physical frame layout of a leased owner stream.
///
/// `off` is the block layout: every frame is rounded up to `LIVE_BLOCK_SIZE`
/// and written at its own block-aligned offset, byte-identical to the layout
/// before packed writes existed. `pack` lays frames out back to back with their
/// exact 8-byte-aligned length and rewrites the open block page as frames
/// arrive (design `local://ParLeased.md` §15-§17). Packing removes the 4 KiB
/// per-frame padding at small values; the page rewrite relies on the native
/// tier's page-cache acknowledgement rule, so `pack` is refused at the
/// synchronous tier (§16.4 fallback (a)).
///
/// The config field is optional. An absent key resolves by tier through
/// [`RemoteDatabaseConfig::effective_frame_packing`]: `pack` at the native
/// tier, matching single-host exact-length WAL appends, and `off` at the
/// synchronous tier, which cannot rewrite a page.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FramePacking {
    /// Block-rounded frames at block-aligned offsets.
    Off,
    /// Exact-length frames packed back to back; whole pages are the write unit.
    Pack,
}

impl FramePacking {
    /// The config label, also used by documentation and reports.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Pack => "pack",
        }
    }

    /// Whether exact-length packed frames are selected.
    #[must_use]
    pub const fn is_pack(self) -> bool {
        matches!(self, Self::Pack)
    }
}

/// Read visibility of the live point and batch reads.
///
/// Every other read consumer (snapshots, iterators at a held cut, checkpoints,
/// relocation, `DropCells`, the durable cut and recovery) keeps the global
/// published floor in both modes. Only the live read cut and the write
/// acknowledgement differ.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VisibilityMode {
    /// Native Tidehunter's visibility unit: a batch becomes readable when its
    /// own index insert completes. A live read resolves at the unbounded
    /// all-epoch cut behind the batch fence, so it sees only whole batches; a
    /// write is acknowledged by its own slot outcome, after its insert, and
    /// waits for no other owner or batch. Cross-key order between concurrent
    /// batches is their insert order, as on one host.
    #[default]
    Native,
    /// The global published prefix: a live read sees exactly the contiguous
    /// published prefix, and an acknowledgement waits for that prefix to cover
    /// its batch. This is the earlier contract, unchanged; a deployment that
    /// needs a version prefix for live readers selects it explicitly.
    GlobalPrefix,
}

impl VisibilityMode {
    /// The config label, also used by documentation and reports.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::GlobalPrefix => "global_prefix",
        }
    }

    /// Whether this is [`Self::Native`], the value an absent key means.
    #[must_use]
    pub const fn is_default(&self) -> bool {
        matches!(self, Self::Native)
    }

    /// Live reads resolve at the unbounded all-epoch cut and the
    /// acknowledgement skips the floor wait.
    #[must_use]
    pub const fn is_native(self) -> bool {
        matches!(self, Self::Native)
    }
}

/// The seal rule an owner worker applies to leased frames.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeasedSealMode {
    /// The adaptive §5.5 policy: seal when the frame is full, nothing is in
    /// flight, in-flight is below the adaptive `K_target`, or the wait
    /// deadline expires. The explicit A/B control of the earlier default.
    Adaptive,
    /// Work-conserving, the default: seal every assembled frame on the turn
    /// that found it. `K_target` becomes the transport limit, so a lone write
    /// seals at once and the frame carries the writes already queued; the
    /// flight window stays the only bound and no timer is read.
    #[default]
    WorkConserving,
}

impl LeasedSealMode {
    /// The config label, also used by documentation and reports.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Adaptive => "adaptive",
            Self::WorkConserving => "work_conserving",
        }
    }

    /// Whether this is [`Self::WorkConserving`], the value an absent key means.
    #[must_use]
    pub const fn is_default(&self) -> bool {
        matches!(self, Self::WorkConserving)
    }
}

/// The seal policy an owner worker applies (design note §5.5-§5.6, §19). It
/// holds only the configured knobs; the worker reads the observed in-flight
/// count from the transport and computes `K_target` each turn.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct LeasedSealPolicy {
    /// `None` applies only the transport limit (the §5.5 clamp).
    pub(crate) target_inflight: Option<usize>,
    pub(crate) max_wait_us: u64,
    pub(crate) min_batches_per_frame: f64,
    /// Which seal rule applies; the default is `WorkConserving`, `Adaptive`
    /// is the §5.5 policy above.
    pub(crate) mode: LeasedSealMode,
}

impl Default for LeasedSealPolicy {
    fn default() -> Self {
        Self {
            target_inflight: None,
            max_wait_us: 0,
            min_batches_per_frame: 2.0,
            mode: LeasedSealMode::default(),
        }
    }
}

impl LeasedSealPolicy {
    /// `K_target = clamp(ceil(unresolved / p_min), floor, cap)`, where `cap` is
    /// the configured target bounded by the transport limit.
    ///
    /// The floor is two frames as soon as two callers are unresolved: a lone
    /// caller can never form a second frame, and two callers must overlap as
    /// they do without this policy. Without the floor, `p_min = 2` would put
    /// the second caller a full round trip behind the first — at low load,
    /// where no coalescing gain exists.
    ///
    /// `p_min <= 0` disables the coalescing bound, so only the configured
    /// target and the transport limit apply. `limit` is never zero.
    ///
    /// `LeasedSealMode::WorkConserving` returns `limit` unchanged: every
    /// assembled frame seals on the turn that found it, so `in_flight <
    /// k_target` holds for every submittable assembly and the transport
    /// window stays the only bound.
    pub(crate) fn k_target(&self, unresolved: usize, limit: usize) -> usize {
        let limit = limit.max(1);
        if matches!(self.mode, LeasedSealMode::WorkConserving) {
            return limit;
        }
        let cap = self
            .target_inflight
            .map_or(limit, |target| target.max(1).min(limit));
        if self.min_batches_per_frame.is_nan() || self.min_batches_per_frame <= 0.0 {
            // Non-positive and NaN both mean "no coalescing bound".
            return cap;
        }
        let floor = if unresolved >= 2 { 2.min(cap) } else { 1 };
        let target = (unresolved as f64 / self.min_batches_per_frame).ceil();
        if target >= cap as f64 {
            cap
        } else {
            (target as usize).clamp(floor, cap)
        }
    }
}

/// Unknown keys fail at parse: a key of a removed mode (for example
/// `history_persistence` or `checkpoint_mode`) is never silently ignored.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteDatabaseConfig {
    /// Storage geometry. The database identity is provisioned at first open
    /// and stored in the authority; it never appears in documents.
    #[serde(with = "authority_lifecycle::storage_geometry")]
    pub storage: LocalInventoryConfig,
    pub endpoints: Vec<RemoteEndpoint>,
    pub tls: TlsFiles,
    /// Configured outcome timeout, and the floor of the effective one: a
    /// caller's write outcome and readable wait is never shorter than this and
    /// never shorter than two live frame timeouts plus one second (see
    /// [`Self::effective_outcome_timeout`]). Validated non-zero and at most
    /// 120 s; the derived effective value is not validated, so a live frame
    /// budget above 59.5 s raises it past that ceiling.
    pub timeout: Duration,
    /// Admission wait budget: how long a write may park waiting for admission
    /// credit (the admission queue and the segment retry loop) before it fails.
    /// Absent means the effective outcome timeout
    /// ([`Self::effective_outcome_timeout`]). Set it longer to park callers
    /// behind a slow owner (backpressure) instead of failing their outcome wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_timeout: Option<Duration>,
    /// Resident suffix identities and ordering slots, not a lifetime write limit.
    /// Completed identities leave the bounded retry window as newer batches publish.
    pub max_admitted_batches: usize,
    pub max_pending_batches: usize,
    pub max_pending_bytes: usize,
    /// Queued and active append commands per owner; one transport slot is reserved for control.
    #[serde(default = "default_owner_append_occupancy")]
    pub owner_append_occupancy: usize,
    /// Dispatch full per-node groups during admission; drain remains the ack barrier.
    #[serde(default = "default_pipeline")]
    pub pipelined_writes: bool,
    /// Leased live writes only: before each frame submission, the owner
    /// worker polls the owner queue again and merges groups that became
    /// READY after the drain at the top of its turn. `false` keeps only that
    /// first drain; it is an A/B measurement control, valid only with leased
    /// live writes. Absent means `true`, so documents are unchanged.
    #[serde(
        default = "default_leased_submit_redrain",
        skip_serializing_if = "is_true"
    )]
    pub leased_submit_redrain: bool,
    /// Adaptive leased seal policy: the owner keeps at most this many frames
    /// in flight, whatever `ceil(unresolved / leased_min_batches_per_frame)`
    /// would allow. Absent means the transport flight window, the §5.5 clamp;
    /// packed pages set 2. A configured value must satisfy
    /// `target_inflight * write_frame_bytes <= resume_retain_bytes` (two write
    /// windows, 64 MiB cap), else open fails: a resume window could not retain
    /// the frames this cap admits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_inflight: Option<usize>,
    /// Experiment knob: microseconds a ready group may wait at the in-flight
    /// bound for a free flight before it seals anyway. Absent or zero never
    /// adds a deadline, so the seal path keeps today's latency (default 0).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub max_wait_us: u64,
    /// `p_min` of the seal policy: `K_target = ceil(unresolved / p_min)` keeps
    /// `batches_per_frame >= p_min` in steady state, so write amplification is
    /// structural, not statistical. Absent means 2.0; zero disables the
    /// coalescing bound and leaves only `target_inflight`.
    #[serde(
        default = "default_leased_min_batches_per_frame",
        skip_serializing_if = "is_default_leased_min_batches_per_frame"
    )]
    pub leased_min_batches_per_frame: f64,
    /// Which leased seal rule the owner workers apply. Absent means
    /// `work_conserving`, the default: every assembled frame seals on the
    /// turn that found it, `K_target` becomes the transport limit, so a lone
    /// write seals at once and the frame carries the writes already queued.
    /// It ignores `target_inflight` and `leased_min_batches_per_frame`; the
    /// flight window stays the only bound, and the resume-retain budget
    /// already covers every frame it admits (two write windows). `adaptive`
    /// selects the §5.5 policy: seal when the frame is full, nothing is in
    /// flight, in-flight is below the adaptive `K_target`, or the wait
    /// deadline expires. The key is always serialized, so an executed
    /// document names the mode it ran.
    #[serde(default)]
    pub leased_seal_mode: LeasedSealMode,
    /// Flat-combining retry budget for publication, in microseconds. After
    /// a hand-off enqueues a frame's receipts, the writer retries the
    /// publication lock for this long; on acquisition it publishes every
    /// queued receipt in one pass, so a burst pays one pass instead of the
    /// actor's next turn. Zero (the default) keeps today's behaviour: the
    /// actor services the hand-off and the writer does not spin; the
    /// receipt still waits for the actor's next turn. A nonzero budget
    /// spins for the writer's own publication, but the spin occupies the
    /// owner worker, so a write arriving during it can wait up to the
    /// budget for its next turn (its seal). Zero is the non-waiting option.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub publication_combine_budget_us: u64,
    /// Opt-in bounded spin before the owner worker blocks on its inbox, in
    /// microseconds. The worker has just found its queue empty; instead of
    /// paying a park and the producer's unpark, it re-reads the queue head for
    /// this long and drains what a producer publishes meanwhile. Zero (the
    /// default) keeps the park path byte-identical: one re-check, then block.
    /// The spin occupies the worker, so a budget above about 50 us costs more
    /// CPU than the wake it removes.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub inbox_spin_us: u64,
    /// Opt-in bounded spin before a caller blocks on its write outcome, in
    /// microseconds. The caller has queued its batch; instead of parking on
    /// the slot condvar it retries the slot guard for this long, so an outcome
    /// installed in that window returns without a park and a wake. Zero (the
    /// default) keeps the condvar path byte-identical. A closed-loop caller
    /// usually waits far longer than any useful budget, so this trades idle
    /// CPU for latency only at low caller counts.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub ack_spin_us: u64,
    /// Defer the finalize work that does not order publication: the
    /// read-cache warm moves to a bounded queue drained outside the
    /// publication lock, and the caller notify, dependency cleanup and
    /// FINALIZED move to a tail the publishing thread runs immediately
    /// after releasing the lock. The index insert, the Durable→Published
    /// transition, the prefix advance and the outcome install keep their
    /// order under the lock. True is the default. False keeps the single
    /// critical section, the A/B control of the earlier default. The key
    /// is always serialized, so an executed document names the mode it ran.
    #[serde(default = "default_publication_defer_finalize")]
    pub publication_defer_finalize: bool,
    /// Parallel publication: the thread that harvests a frame publishes its
    /// own batches (bounded claim CAS on the sequencer slot), and the
    /// publication actor becomes an off-path tracker that scans resolved slot
    /// states and advances the global prefix, floor, cut and retry window.
    /// This removes the single publication lock from the write acknowledgement
    /// path. True is the default, and absent means true. False keeps the
    /// single-writer publication: the actor and the inline fast path run the
    /// one pass under the one lock; the A/B control of the earlier default.
    /// Fixed at open; independent of the durability tier and the
    /// read-visibility contract, and compatible with `global_prefix`. The
    /// key is always serialized, so an executed document names the mode it
    /// ran.
    #[serde(default = "default_parallel_publication")]
    pub parallel_publication: bool,
    /// Parallel tracker linger window, in microseconds. After a tracker pass
    /// that left the cursor backlog empty, the off-path tracker parks with this
    /// timeout instead of blocking immediately, so a lone write on an idle
    /// database is crossed within about this window with no waiter registered.
    /// Only after a linger window with no new publication does the tracker park
    /// indefinitely; a harvester that then publishes wakes it once (CAS on the
    /// park state). The capacity/4 backlog wake and the cold-waiter wakes are
    /// unaffected. Zero disables the linger (the tracker parks immediately);
    /// absent means 200, so documents are unchanged. Bounded staleness for the
    /// floor, durable cut and checkpoint follows the window.
    #[serde(
        default = "default_tracker_linger_us",
        skip_serializing_if = "is_default_tracker_linger_us"
    )]
    pub tracker_linger_us: u64,
    /// Derivative verified-record cache. Zero disables it; never authoritative.
    #[serde(default = "default_read_cache_bytes")]
    pub read_cache_bytes: usize,
    /// Explicit host slice for cache ownership and bounded pending read buffers.
    #[serde(default = "default_read_memory_allowance_bytes")]
    pub read_memory_allowance_bytes: usize,
    /// Read lanes per owner. Absent resolves at open to half the coordinator
    /// host's available CPU parallelism, clamped to
    /// 1..=[`Self::MAX_AUTO_READ_LANES`]. The count is per owner and does not
    /// divide by the owner count. An explicit value wins and must be in
    /// 1..=1024. The live read buffers of every lane are charged against
    /// [`Self::read_memory_allowance_bytes`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_lanes: Option<usize>,
    /// Cached subsystem grants per read lane (default 32). One lane's shared
    /// ring keeps serving every grant; only the grant metadata is evicted LRU
    /// beyond this bound.
    #[serde(default = "default_read_grants_per_lane")]
    pub read_grants_per_lane: usize,
    /// Requested file pins per read lane (default 64). The effective table is
    /// capped so every lane's pins plus the non-lane reserve stay below the
    /// owner's 1024 live-pin cap.
    #[serde(default = "default_read_pins_per_lane")]
    pub read_pins_per_lane: usize,
    /// Inline live reads one lane admits at the same time. Default 8; one is
    /// the exclusive-lane behavior. Each admitted flight holds one ring
    /// request credit (SQE slots and bytes) reserved before submission, so the
    /// bound never over-admits the ring. An admitted flight that cannot
    /// reserve falls back to the lane worker.
    #[serde(default = "default_max_inline_reads_per_lane")]
    pub max_inline_reads_per_lane: usize,
    /// Pin live read workers to hardware-queue CPUs once a namespace is known.
    /// Default off; an explicit `true` enables pinning. Best effort: affinity
    /// failures are counted and do not fail reads.
    #[serde(default = "default_pin_read_lanes")]
    pub pin_read_lanes: bool,
    /// Hold a zero CPU DMA latency request for the rest of the process, so the
    /// host stays out of the idle states that add wake latency. Absent means
    /// off. The request belongs to the process, not to this database: once an
    /// enabled open starts it, a close and reopen keeps it. Enabling it fails
    /// the open if the device cannot be opened or written; there is no
    /// fallback.
    #[serde(default, skip_serializing_if = "is_false")]
    pub cpu_dma_latency: bool,
    #[serde(default = "default_max_pending_reads")]
    pub max_pending_reads: usize,
    #[serde(default = "default_max_pending_read_bytes")]
    pub max_pending_read_bytes: usize,
    /// Per-append-connection bounded sample; zero keeps storage profiling disabled.
    #[serde(default = "default_write_profile_limit")]
    pub write_profile_limit: usize,
    /// Coordinator lease duration in milliseconds, validated to
    /// 1000..=30000. The owner clamps and returns the granted value; the
    /// renewer renews at a fifth of it, so a lapse is detected within about one
    /// lease. The default 5000 assumes the renewal thread is scheduled within
    /// about 4.5 s; a host that starves it will fail-stop the database. Absent
    /// means 5000.
    #[serde(default = "coordinator_lease::default_ms")]
    pub coordinator_lease_ms: u32,
    /// Resume a leased write after a transient connection break to an owner
    /// that kept running, instead of failing the whole database (W1). The
    /// owner must have the same incarnation and a valid coordinator lease, so
    /// a restart or a lapse still fails the database and the application
    /// reopens it. Absent means `true`: the change adds no property and removes
    /// an accidental fail-stop, and `false` restores the old determinism.
    #[serde(default = "default_resume_transient_writes")]
    pub resume_transient_writes: bool,
    /// The leased live owner-WAL NVMe-oF route; required. Remote databases have
    /// no other data path.
    pub live_nvme: super::tcp::LiveClientConfig,
    /// The durable cut of Native-tier recovery. Absent means the default lags.
    #[serde(default, skip_serializing_if = "DurableCutConfig::is_default")]
    pub durable_cut: DurableCutConfig,
    /// Recovery contract of a crashed owner stream. Absent means `native`,
    /// native Tidehunter's rule (paper §3.1): a CRC-valid frame that reached
    /// the owner WAL is recovered, including a write whose reply was lost.
    /// `committed_witness` selects the stricter committed-prefix bound and
    /// adds its ledger cost to the write path.
    #[serde(default, skip_serializing_if = "RecoveryContract::is_default")]
    pub recovery: RecoveryContract,
    /// Read visibility of live point and batch reads. Absent means `native`,
    /// the contract of single-host Tidehunter: a write is readable once its own
    /// batch is in the index, a batch is atomic for readers, and the
    /// acknowledgement waits for nothing. `global_prefix` restores the earlier
    /// contract, where a live read sees the contiguous published prefix and an
    /// acknowledgement waits for it. Snapshots, held checkpoints, iterators at
    /// a held cut, the durable cut and recovery always use the global floor.
    ///
    /// `native` needs one publication thread: the batch fence serializes one
    /// `insert_published` member loop at a time. This engine has exactly one
    /// publication actor and no insert fan-out setting, so both modes satisfy
    /// it.
    #[serde(default, skip_serializing_if = "VisibilityMode::is_default")]
    pub visibility: VisibilityMode,
    /// Physical frame layout of the leased owner-WAL stream. An explicit value
    /// wins. An absent key resolves by tier through
    /// [`Self::effective_frame_packing`]: `pack` at the native tier, whose
    /// exact-length frames match the single-host WAL append, and `off` at the
    /// synchronous tier, whose rewrite unit is the device's 512-byte power-fail
    /// unit rather than the exported 4 KiB block. An explicit `pack` is refused
    /// at the synchronous tier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frame_packing: Option<FramePacking>,
    /// The native index configuration of the coordinator's `LargeTable`,
    /// `IndexFlusher`, control region and relocation policy (including native
    /// `relocation_max_reclaim_pct`, the one source of that value): Sui's
    /// resolved native values reach the engine only through this field, built by
    /// [`RemoteDatabaseConfig::with_native_index`]. Absent means Sui's production
    /// defaults; an unknown key fails at parse.
    #[serde(default)]
    pub index: HybridIndexConfig,
}

fn default_resume_transient_writes() -> bool {
    true
}
fn default_max_pending_reads() -> usize {
    256
}
fn default_max_inline_reads_per_lane() -> usize {
    RemoteDatabaseConfig::DEFAULT_MAX_INLINE_READS_PER_LANE
}
fn default_max_pending_read_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_pipeline() -> bool {
    true
}
fn default_leased_submit_redrain() -> bool {
    true
}
fn default_publication_defer_finalize() -> bool {
    true
}
fn default_parallel_publication() -> bool {
    true
}
fn default_leased_min_batches_per_frame() -> f64 {
    LeasedSealPolicy::default().min_batches_per_frame
}
fn is_default_leased_min_batches_per_frame(value: &f64) -> bool {
    *value == default_leased_min_batches_per_frame()
}
fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}
fn default_tracker_linger_us() -> u64 {
    200
}
fn is_default_tracker_linger_us(value: &u64) -> bool {
    *value == default_tracker_linger_us()
}
fn is_true(value: &bool) -> bool {
    *value
}
fn is_false(value: &bool) -> bool {
    !*value
}
fn default_pin_read_lanes() -> bool {
    false
}
fn default_read_cache_bytes() -> usize {
    8 * 1024 * 1024
}
fn default_read_memory_allowance_bytes() -> usize {
    512 * 1024 * 1024
}
fn default_read_grants_per_lane() -> usize {
    super::tcp::live_read::LIVE_READ_CACHE_CAPACITY
}
fn default_read_pins_per_lane() -> usize {
    super::tcp::live_read::LIVE_READ_PIN_TABLE
}
fn default_write_profile_limit() -> usize {
    0
}

fn default_owner_append_occupancy() -> usize {
    DEFAULT_OWNER_APPEND_OCCUPANCY
}

impl RemoteDatabaseConfig {
    /// Takes the index rows of the native [`crate::config::Config`] the caller
    /// resolved for a native database (Sui's `thdb_config`), so a remote
    /// database indexes with exactly the values a native one would.
    #[must_use]
    pub fn with_native_index(mut self, native: &crate::config::Config) -> Self {
        self.index = HybridIndexConfig::from_native(native);
        self
    }

    pub const MAX_OWNER_APPEND_OCCUPANCY: usize = super::tcp::APPEND_COMMAND_WINDOW;
    pub const DEFAULT_OWNER_APPEND_OCCUPANCY: usize = DEFAULT_OWNER_APPEND_OCCUPANCY;
    /// Upper bound of the automatic read lane count per owner. Each lane
    /// retains a connection to every owner, one thread and one live read ring,
    /// so owners must budget for an automatic coordinator without knowing that
    /// coordinator's CPU count. The automatic count is per owner and does not
    /// divide by the owner count: keyed skew can send most callers to one
    /// owner, so a lane must keep serving a single owner's callers.
    pub const MAX_AUTO_READ_LANES: usize = 16;
    /// Default number of inline live reads one lane admits at the same time.
    /// One is the exclusive-lane behavior; more removes the lane-worker
    /// handoff for the other callers of the same owner.
    pub const DEFAULT_MAX_READ_GRANTS_PER_LANE: usize =
        super::tcp::live_read::LIVE_READ_CACHE_CAPACITY;
    pub const DEFAULT_MAX_READ_PINS_PER_LANE: usize = super::tcp::live_read::LIVE_READ_PIN_TABLE;
    pub const DEFAULT_MAX_INLINE_READS_PER_LANE: usize = 8;
    /// Upper bound of [`Self::max_inline_reads_per_lane`]. One lane admits at
    /// most this many read flights, and its ring credit bounds their bytes.
    pub const MAX_INLINE_READS_PER_LANE: usize = 64;
    /// One session from `transports::connect(..., 1)` is shared by append,
    /// checkpoint and lifecycle control; live pins reuse read/control sessions.
    const APPEND_CONTROL_CONNECTIONS: usize = 1;
    /// The durable-cut poller owns one plain session per owner.
    const DURABLE_PROGRESS_CONNECTIONS: usize = 1;
    /// The coordinator lease renewer owns one dedicated session per owner, so
    /// a renewal never waits behind a leased frame or a long poll.
    const LEASE_RENEWAL_CONNECTIONS: usize = 1;
    pub const NON_READ_CONNECTIONS: usize = Self::APPEND_CONTROL_CONNECTIONS
        + Self::DURABLE_PROGRESS_CONNECTIONS
        + Self::LEASE_RENEWAL_CONNECTIONS;
    /// Budget two complete coordinator session sets so a reopen can overlap
    /// old sessions until their owner permits observe EOF. Auto configs use
    /// the cap, not the preparing host's CPU count.
    pub fn generated_owner_connection_limit(
        read_lanes: Option<usize>,
    ) -> Result<usize, LocalDbError> {
        let lanes = read_lanes.unwrap_or(Self::MAX_AUTO_READ_LANES);
        let required = lanes
            .checked_add(Self::NON_READ_CONNECTIONS)
            .and_then(|sessions| sessions.checked_add(1))
            .and_then(|sessions| sessions.checked_mul(2))
            .ok_or_else(|| {
                LocalDbError::new(format!(
                    "read_lanes={lanes}: overlapping owner connection budget overflows"
                ))
            })?;
        if required > 256 {
            return Err(LocalDbError::new(format!(
                "read_lanes={lanes}: two session sets require {required} connections, exceeding owner max_connections ceiling 256"
            )));
        }
        Ok(required)
    }

    /// Automatic lanes per owner: half the coordinator host's CPUs, clamped to
    /// 1..=[`Self::MAX_AUTO_READ_LANES`]. The count is per owner and independent
    /// of the owner count. An idle lane sleeps in `poll(2)`, its controller is
    /// shared by target and host identity, and its rings are charged to the
    /// read allowance, so one lane costs one thread, one control session and
    /// bounded read memory. Keyed skew can send most callers to one owner, so
    /// per-owner lanes must not shrink as the fleet grows.
    fn auto_read_lanes(parallelism: usize) -> usize {
        (parallelism / 2).clamp(1, Self::MAX_AUTO_READ_LANES)
    }

    /// Live read memory charged for one lane: one shared ring and in-flight
    /// buffer budget per `(lane, owner)` (two rings when a poll queue needs
    /// the dedicated inline ring), plus bounded grant and pin metadata. The
    /// grant count no longer multiplies ring bytes.
    fn read_lane_bytes(&self) -> usize {
        let rings = self
            .read_rings_per_lane()
            .saturating_mul(self.live_nvme.max_inflight_bytes);
        let grants = self
            .read_grants_per_lane
            .saturating_mul(super::tcp::live_read::LIVE_READ_GRANT_METADATA_BYTES);
        rings.saturating_add(grants)
    }

    /// Shared rings one lane opens: the lane completion ring, and the
    /// dedicated inline ring when the queue geometry asks for poll queues.
    fn read_rings_per_lane(&self) -> usize {
        if self.live_nvme.queue_geometry.poll_queues > 0 {
            2
        } else {
            1
        }
    }

    /// The leased owner-WAL frame layout this configuration opens with. An
    /// explicit value wins. An absent key resolves to `pack` at the native
    /// tier, whose exact-length frames match the single-host WAL append, and
    /// to `off` at the synchronous tier, which cannot rewrite a page.
    #[must_use]
    pub fn effective_frame_packing(&self) -> FramePacking {
        self.frame_packing.unwrap_or_else(|| {
            if self.live_nvme.leased_durability == DurabilityTier::Native {
                FramePacking::Pack
            } else {
                FramePacking::Off
            }
        })
    }

    pub fn effective_read_lanes(&self) -> usize {
        crate::parallelism::resolve_count(
            self.read_lanes,
            Self::auto_read_lanes(crate::parallelism::available()),
        )
    }

    /// The one owner-wide live-pin set capacity shared by all read lanes:
    /// the owner cap minus the explicit non-lane reserve. It counts distinct
    /// WAL files, not lanes times files.
    pub fn owner_live_pin_capacity(&self) -> usize {
        crate::distributed::tcp::live_read::OWNER_PIN_CAPACITY
    }

    /// The admission wait budget: [`Self::admission_timeout`] when configured,
    /// else the effective outcome timeout ([`Self::effective_outcome_timeout`]).
    /// Worker inbox spin budget; zero disables it.
    pub(crate) fn inbox_spin(&self) -> Duration {
        Duration::from_micros(self.inbox_spin_us)
    }

    /// Caller acknowledgement spin budget; zero disables it.
    pub(crate) fn ack_spin(&self) -> Duration {
        Duration::from_micros(self.ack_spin_us)
    }

    /// Deadline an admission wait may spend before it fails. An explicit
    /// `admission_timeout` wins; otherwise it is the resolved outcome timeout, so
    /// a caller never waits for a slot longer than it would wait for the result.
    pub fn effective_admission_timeout(&self) -> Duration {
        self.admission_timeout
            .unwrap_or_else(|| self.effective_outcome_timeout())
    }

    /// The deadline of a caller's write outcome and readable wait, and the
    /// default admission budget.
    ///
    /// A caller must not declare an outcome unknown while the live transport
    /// still owns the I/O. A frame is transport-owned for one live frame
    /// timeout, and a session resume retimes an outstanding frame by one more
    /// window (`live_client::resume`), so the deadline covers two live frame
    /// timeouts plus one second. A frame that is slow but alive between
    /// [`Self::timeout`] and that deadline now resolves for its caller instead
    /// of returning a false unknown. A real hang still ends in the existing
    /// fail-stop, which sweeps every unresolved slot to an `Unknown` outcome.
    ///
    /// Without a live route the value is [`Self::timeout`]. This document
    /// requires `live_nvme`, so the configured timeout still shows through
    /// whenever it exceeds the transport budget.
    pub fn effective_outcome_timeout(&self) -> Duration {
        const TRANSPORT_MARGIN: Duration = Duration::from_secs(1);
        self.timeout.max(
            Duration::from_millis(self.live_nvme.io_timeout_ms.saturating_mul(2))
                .saturating_add(TRANSPORT_MARGIN),
        )
    }

    fn validate_archive_geometry(&self) -> Result<(), LocalDbError> {
        let base = self.live_nvme.queue_geometry;
        let requested = self.live_nvme.archive_io_queues.unwrap_or(base.io_queues);
        let io_queues = self
            .live_nvme
            .archive_read_io_cap
            .map_or(requested, |cap| cap.min(requested));
        if !(1..=16).contains(&io_queues) {
            return Err(LocalDbError::new(format!(
                "archive I/O queues {io_queues} outside 1..=16 (base io_queues={})",
                base.io_queues
            )));
        }
        let queue_size = self
            .live_nvme
            .archive_queue_size
            .unwrap_or(DEFAULT_ARCHIVE_QUEUE_SIZE);
        if !(2..=MAX_ARCHIVE_QUEUE_SIZE).contains(&queue_size) {
            return Err(LocalDbError::new(format!(
                "archive queue size {queue_size} outside 2..={MAX_ARCHIVE_QUEUE_SIZE}"
            )));
        }
        Ok(())
    }

    /// Refuse a lane count whose live read buffers do not fit the coordinator
    /// read memory allowance, so a high count fails at open instead of
    /// over-committing read memory.
    fn validate_lane_memory(&self) -> Result<(), LocalDbError> {
        let lanes = self.effective_read_lanes();
        let owners = self.endpoints.len();
        let rings = self.read_rings_per_lane();
        let ring_bytes = self.live_nvme.max_inflight_bytes;
        let lane_bytes = self.read_lane_bytes();
        let owner_pin_bytes = self
            .owner_live_pin_capacity()
            .saturating_mul(super::tcp::live_read::LIVE_READ_PIN_METADATA_BYTES);
        let needed = lanes
            .checked_mul(owners)
            .and_then(|lane_budgets| lane_budgets.checked_mul(lane_bytes))
            .and_then(|bytes| bytes.checked_add(owner_pin_bytes.checked_mul(owners)?))
            .and_then(|bytes| bytes.checked_add(self.read_cache_bytes))
            .and_then(|bytes| bytes.checked_add(self.max_pending_read_bytes))
            .ok_or_else(|| LocalDbError::new("read lane memory charge overflows"))?;
        if needed > self.read_memory_allowance_bytes {
            return Err(LocalDbError::new(format!(
                "read lanes exceed the coordinator read memory allowance: {lanes} lanes per owner x {owners} owners x {rings} shared rings per lane x {ring_bytes} bytes per ring, plus {} grants x {} bytes metadata per lane, plus {} owner-wide pins x {} bytes metadata per owner, {} cache and {} pending bytes, need {needed} bytes; the allowance is {} bytes",
                self.read_grants_per_lane,
                super::tcp::live_read::LIVE_READ_GRANT_METADATA_BYTES,
                self.owner_live_pin_capacity(),
                super::tcp::live_read::LIVE_READ_PIN_METADATA_BYTES,
                self.read_cache_bytes,
                self.max_pending_read_bytes,
                self.read_memory_allowance_bytes
            )));
        }
        Ok(())
    }

    /// The seal policy the owner workers apply.
    pub(crate) const fn leased_seal_policy(&self) -> LeasedSealPolicy {
        LeasedSealPolicy {
            target_inflight: self.target_inflight,
            max_wait_us: self.max_wait_us,
            min_batches_per_frame: self.leased_min_batches_per_frame,
            mode: self.leased_seal_mode,
        }
    }

    /// Hard bound of an owner's frames in flight, from the transport alone:
    /// the configured or admitted append window, capped by the request slots.
    fn leased_in_flight_bound(&self) -> usize {
        let occupancy = self.effective_owner_append_occupancy();
        let admitted = self.live_nvme.max_inflight_requests.min(occupancy);
        self.live_nvme
            .leased_write_window
            .unwrap_or(admitted)
            .min(admitted)
    }

    fn effective_owner_append_occupancy(&self) -> usize {
        if self.live_nvme.leased_write_window.is_none() {
            Self::MAX_OWNER_APPEND_OCCUPANCY
        } else {
            self.owner_append_occupancy
        }
    }
    /// Fixed handle, tag and history arrays, already included in the cache budget.
    pub fn read_cache_metadata_bytes(&self) -> usize {
        ReadCache::metadata_bytes(self.read_cache_bytes)
    }

    fn inventory(&self, epoch: u64) -> StaticInventory {
        StaticInventory {
            database: self.storage.database,
            epoch,
            segment_generation: epoch,
            partitions: self.storage.partitions.clone(),
        }
    }

    fn partition_config(&self, epoch: u64, partition: u32) -> PartitionConfig {
        PartitionConfig {
            inventory: self.inventory(epoch),
            partition,
            batch_limits: self.storage.batch_limits,
            group_limits: self.storage.group_limits,
            fragment_bytes: self.storage.fragment_bytes,
            wal_file_bytes: self.storage.wal_file_bytes,
            max_batches: self.storage.max_batches_per_partition,
            max_reference_metadata_bytes: self.storage.max_reference_metadata_bytes,
        }
    }

    fn append_byte_budget(&self) -> Result<AppendByteBudget, LocalDbError> {
        let largest_charge = self
            .storage
            .group_limits
            .max_encoded_bytes
            .checked_add((self.storage.group_limits.max_batches as usize + 1) * 64)
            .ok_or_else(|| LocalDbError::new("owner append byte budget overflow"))?;
        AppendByteBudget::new(super::tcp::APPEND_SESSION_BYTES, 64 * 1024, largest_charge)
            .map_err(LocalDbError::new)
    }

    /// Validate bounded execution and recovery geometry without filesystem or
    /// network access, so preparation can reject invalid campaigns locally.
    ///
    /// # Errors
    /// Rejects unsupported live mode, incompatible limits, a lane count whose
    /// read buffers exceed `read_memory_allowance_bytes`, or invalid
    /// inventories.
    pub fn validate(&self) -> Result<(), LocalDbError> {
        self.index.validate()?;
        self.durable_cut.validate().map_err(LocalDbError::new)?;
        if self.effective_frame_packing().is_pack()
            && self.live_nvme.leased_durability != DurabilityTier::Native
        {
            return Err(LocalDbError::new(
                "frame_packing=pack requires the native durability tier: its page rewrite is safe under the native page-cache acknowledgement rule, while the synchronous tier's power-fail unit is 512 bytes and cannot rewrite an exported 4 KiB page (design §16.4 fallback (a))",
            ));
        }
        if !(1_000..=30_000).contains(&self.coordinator_lease_ms) {
            return Err(LocalDbError::new(format!(
                "coordinator_lease_ms {} outside 1000..=30000",
                self.coordinator_lease_ms
            )));
        }
        {
            let live = &self.live_nvme;
            live.validate().map_err(LocalDbError::new)?;
            if let Some(target) = self.target_inflight {
                let in_flight_bound = self.leased_in_flight_bound();
                if !(1..=in_flight_bound).contains(&target) {
                    return Err(LocalDbError::new(format!(
                        "target_inflight {target} outside 1..={in_flight_bound}"
                    )));
                }
            }
            if self.max_wait_us > 1_000_000 {
                return Err(LocalDbError::new(format!(
                    "max_wait_us {} exceeds 1000000",
                    self.max_wait_us
                )));
            }
            for (name, budget) in [
                ("inbox_spin_us", self.inbox_spin_us),
                ("ack_spin_us", self.ack_spin_us),
            ] {
                if budget > 1_000 {
                    return Err(LocalDbError::new(format!("{name} {budget} exceeds 1000")));
                }
            }
            if !self.leased_min_batches_per_frame.is_finite()
                || self.leased_min_batches_per_frame < 0.0
                || self.leased_min_batches_per_frame > 1024.0
            {
                return Err(LocalDbError::new(format!(
                    "leased_min_batches_per_frame {} outside 0.0..=1024.0",
                    self.leased_min_batches_per_frame
                )));
            }
            self.validate_archive_geometry()?;
            if !live.owner_identities.is_empty()
                && (live.owner_identities.len() != self.storage.partitions.len()
                    || self
                        .storage
                        .partitions
                        .iter()
                        .any(|p| !live.owner_identities.contains_key(p)))
            {
                return Err(LocalDbError::new(
                    "live owner identities must cover every partition",
                ));
            }
            {
                if self.storage.fragment_bytes >= 1 << 30 {
                    return Err(LocalDbError::new(
                        "leased live extents must be smaller than 1 GiB",
                    ));
                }
                let write_frame = self
                    .storage
                    .group_limits
                    .max_encoded_bytes
                    .checked_add(8 + 4095)
                    .map(|bytes| bytes & !4095)
                    .ok_or_else(|| LocalDbError::new("live frame size overflow"))?;
                // An unaligned recovered member needs an aligned I/O buffer
                // plus its owned result. Neither logical batch limit is reduced.
                let recovery_bytes = self
                    .storage
                    .batch_limits
                    .max_encoded_bytes
                    .checked_add(8)
                    .and_then(|bytes| bytes.checked_mul(2))
                    .and_then(|bytes| bytes.checked_add(3 * 4095))
                    .ok_or_else(|| LocalDbError::new("live recovery size overflow"))?;
                let write_bytes = write_frame
                    .checked_add(4095)
                    .ok_or_else(|| LocalDbError::new("live write size overflow"))?;
                // A packed page write reproduces its first page's prefix and
                // pads its last page, so its buffer can exceed the largest
                // frame by two pages.
                let packed_bytes = if self.effective_frame_packing().is_pack() {
                    write_bytes.saturating_add(2 * 4096)
                } else {
                    write_bytes
                };
                if live.max_inflight_bytes < write_bytes.max(recovery_bytes).max(packed_bytes)
                    || !self.storage.fragment_bytes.is_multiple_of(4096)
                    || !self.storage.wal_file_bytes.is_multiple_of(4096)
                    || write_frame as u64 > self.storage.fragment_bytes
                {
                    return Err(LocalDbError::new(
                        "live queue or fragment cannot admit the configured write and recovery limits",
                    ));
                }
                // Retention inequality: a resume window must retain every
                // frame the adaptive cap admits at its largest size. A target
                // above it would defer every submission once the retained
                // prefix fills, so open fails instead.
                if let Some(target) = self.target_inflight {
                    let retained =
                        crate::distributed::tcp::LiveClientConfig::resume_retain_bytes_for(
                            live.max_inflight_bytes,
                        );
                    let admitted = write_frame.checked_mul(target);
                    if admitted.is_none_or(|bytes| bytes > retained) {
                        return Err(LocalDbError::new(format!(
                            "target_inflight {target} x {write_frame} write-frame bytes exceed the {retained}-byte resume retention budget"
                        )));
                    }
                }
            }
        }
        if !(1..=Self::MAX_INLINE_READS_PER_LANE).contains(&self.max_inline_reads_per_lane) {
            return Err(LocalDbError::new(format!(
                "max_inline_reads_per_lane {} outside 1..={}",
                self.max_inline_reads_per_lane,
                Self::MAX_INLINE_READS_PER_LANE
            )));
        }
        validate_owner_occupancy(self.owner_append_occupancy).map_err(LocalDbError::new)?;
        if self
            .live_nvme
            .leased_write_window
            .is_some_and(|window| window > self.owner_append_occupancy)
        {
            return Err(LocalDbError::new(
                "leased write window exceeds owner append occupancy",
            ));
        }
        self.inventory(1)
            .validate()
            .map_err(LocalDbError::component)?;
        self.append_byte_budget()?;
        if self
            .endpoints
            .iter()
            .map(|e| e.partition)
            .collect::<Vec<_>>()
            != self.storage.partitions
            || self
                .endpoints
                .iter()
                .any(|e| e.address.is_empty() || e.server_name.is_empty())
            || self.max_admitted_batches == 0
            || self.max_admitted_batches > 1_000_000
            || self.max_pending_batches == 0
            || self.max_pending_batches > 4096
            || self.max_pending_bytes == 0
            || self.max_pending_bytes > 256 * 1024 * 1024
            || self.read_memory_allowance_bytes == 0
            // Cache bytes include all fixed arrays and charged live entries.
            || self
                .read_cache_bytes
                .checked_add(self.max_pending_read_bytes)
                .is_none_or(|bytes| bytes > self.read_memory_allowance_bytes)
            || self.read_lanes.is_some_and(|lanes| !(1..=1024).contains(&lanes))
            || !(1..=256).contains(&self.read_grants_per_lane)
            || !(1..=256).contains(&self.read_pins_per_lane)
            || self.max_pending_reads == 0
            || self.write_profile_limit > 65_536
            || !(ReadService::MIN_FLIGHT_BYTES..=256 * 1024 * 1024)
                .contains(&self.max_pending_read_bytes)
            || self.timeout.is_zero()
            || self.timeout > Duration::from_secs(120)
            // The linger window bounds staleness; a value above one second is
            // a misconfiguration, not a tuning choice. Zero disables it.
            || self.tracker_linger_us > 1_000_000
            || self
                .admission_timeout
                .is_some_and(|timeout| timeout.is_zero() || timeout > Duration::from_secs(120))
        {
            return Err(LocalDbError::new(
                "invalid static TCP authority configuration",
            ));
        }
        for endpoint in &self.endpoints {
            self.partition_config(1, endpoint.partition)
                .validate()
                .map_err(LocalDbError::component)?;
        }
        self.validate_lane_memory()?;
        self.recovery_page_limit()?;
        Ok(())
    }

    fn recovery_page_limit(&self) -> Result<usize, LocalDbError> {
        if self
            .storage
            .group_limits
            .max_encoded_bytes
            .checked_mul(self.endpoints.len())
            .is_none_or(|bytes| bytes > self.max_pending_bytes)
        {
            return Err(LocalDbError::new(
                "pending byte budget is below one replay group per owner",
            ));
        }
        let metadata = (self.storage.batch_limits.max_operations as usize)
            .checked_mul(
                std::mem::size_of::<Mutation>()
                    + std::mem::size_of::<super::types::RecordDescriptor>(),
            )
            .ok_or_else(|| LocalDbError::new("recovery budget overflow"))?;
        let per_batch = self
            .storage
            .batch_limits
            .max_encoded_bytes
            .checked_add(metadata)
            .and_then(|n| n.checked_add(512))
            .ok_or_else(|| LocalDbError::new("recovery budget overflow"))?;
        let one_per_node = per_batch
            .checked_mul(self.endpoints.len())
            .filter(|n| *n > 0)
            .ok_or_else(|| LocalDbError::new("recovery budget overflow"))?;
        let limit = (self.max_pending_bytes / one_per_node).min(32);
        if limit == 0 {
            return Err(LocalDbError::new(
                "recovery budget cannot hold one bounded batch per node",
            ));
        }
        Ok(limit)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AuthorityManifest {
    format: u32,
    storage: LocalInventoryConfig,
    #[serde(flatten)]
    mode: AuthorityMode,
    endpoints: Vec<RemoteEndpoint>,
    shape_yaml: String,
    /// The data-plane mode and initiator identity survive authority reopen.
    #[serde(default)]
    live_nvme_identity: Option<(String, [u8; 16])>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    live_nvme_owner_identities: BTreeMap<u32, super::tcp::LiveInitiatorIdentity>,
    /// Next fencing generation to allocate; never reused (L1).
    next_generation: u64,
    /// Retained generations, strictly ascending; see `fencing_generations`.
    generations: Vec<AuthorityGeneration>,
    /// Excluded generation whose owner trims are not all acknowledged yet.
    trim_pending: Option<u64>,
    /// Adopted relocation callback starts, ascending by `(partition,
    /// generation)`; they only rise (`callback_starts`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    callback_starts: Vec<CallbackStart>,
    lifecycle: Option<AuthorityLifecycle>,
    owner_control: Option<OwnerControlConfig>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AuthorityMode {
    /// Always `wal_replay`. Kept so that a legacy manifest (absent field means
    /// `on_disk`, or `memory_only`) fails open with a named mode.
    #[serde(default = "legacy_manifest_history")]
    history_persistence: String,
    /// Presence markers of the removed per-cell checkpoint mode. Exact never
    /// writes these keys; any present value, explicit null included, fails
    /// open as a legacy mode.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    checkpoint_mode: Option<serde_yaml::Value>,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    cell_checkpoint: Option<serde_yaml::Value>,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    cell_checkpoint_obsolete: Option<serde_yaml::Value>,
}

/// A present key is `Some`, even when its value is null; only an absent key
/// takes the `None` default. Plain `Option` would read null as absent.
fn present_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<serde_yaml::Value>, D::Error> {
    serde_yaml::Value::deserialize(deserializer).map(Some)
}

const MANIFEST_HISTORY: &str = "wal_replay";
/// Authority manifest format of the removed per-cell checkpoint mode.
const PER_CELL_MANIFEST_FORMAT: u32 = 5;

fn legacy_manifest_history() -> String {
    "on_disk".into()
}

fn legacy_mode_error(mode: &str) -> LocalDbError {
    LocalDbError::new(format!(
        "unsupported legacy distributed mode {mode}: use archive/multi-design"
    ))
}

impl AuthorityMode {
    /// Reject manifests of removed modes before any fence or cleanup.
    fn reject_legacy_mode(&self, format: u32) -> Result<(), LocalDbError> {
        if format == PER_CELL_MANIFEST_FORMAT
            || self.checkpoint_mode.is_some()
            || self.cell_checkpoint.is_some()
            || self.cell_checkpoint_obsolete.is_some()
        {
            return Err(legacy_mode_error("per_cell"));
        }
        if self.history_persistence != MANIFEST_HISTORY {
            return Err(legacy_mode_error(&self.history_persistence));
        }
        Ok(())
    }
}

fn new_authority_manifest(config: &RemoteDatabaseConfig, shape_yaml: &str) -> AuthorityManifest {
    AuthorityManifest {
        format: fencing_generations::AUTHORITY_FORMAT,
        storage: config.storage.clone(),
        mode: AuthorityMode {
            history_persistence: MANIFEST_HISTORY.into(),
            checkpoint_mode: None,
            cell_checkpoint: None,
            cell_checkpoint_obsolete: None,
        },
        endpoints: config.endpoints.clone(),
        shape_yaml: shape_yaml.to_owned(),
        live_nvme_identity: Some((config.live_nvme.host_nqn.clone(), config.live_nvme.host_id)),
        live_nvme_owner_identities: config.live_nvme.owner_identities.clone(),
        next_generation: 1,
        generations: Vec::new(),
        trim_pending: None,
        callback_starts: Vec::new(),
        lifecycle: None,
        owner_control: None,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StreamPosition {
    partition: u32,
    epoch: u64,
    last_offset: Option<u64>,
    durable_end: u64,
    complete: bool,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct RecentReceipt {
    id: BatchId,
    version: BatchVersion,
    digest: super::types::PayloadDigest,
}

/// R1 durable callback cursor of one stream: the next relocation scan of
/// `(partition, fencing_generation)` starts at file-aligned offset `from`.
/// Monotone across adopted cursors; never an owner replay cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct CallbackStart {
    partition: u32,
    fencing_generation: u64,
    from: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RecoveryStats {
    pub checkpoint_loaded: bool,
    pub checkpoint_load_ns: u64,
    /// Retained older generations the loaded control region did not name, so
    /// the open replayed them from offset 0. Zero in steady state: every store
    /// names every retained generation (`hybrid::region::older_replay_from`).
    /// Non-zero is legitimate only for a generation that ended (clean close or
    /// crash) before its first control-region store, and is a defect
    /// otherwise.
    pub old_generation_replayed_from_zero: u64,
    /// Rows of the loaded control region that name a generation this open does
    /// not retain (trimmed after the store). The open skips them; the next
    /// store drops them.
    pub stale_region_rows_skipped: u64,
    pub tail_replay_ns: u64,
    pub connection_setup_ns: u64,
    pub fencing_ns: u64,
    /// Wall time of the archive open worker (all owners' `open_live_archive`
    /// requests, run concurrently with the table open).
    pub archive_open_ns: u64,
    /// Wall time of the hybrid table open (`HybridTable::open_with_partitions`
    /// plus partition validation).
    pub table_open_ns: u64,
    /// Critical-path wait for the archive open worker after the table open.
    pub archive_join_ns: u64,
    /// Blocking NVMe-oF controller connect time during recovery, including
    /// archive controller connects.
    pub controller_connect_ns: u64,
    pub tail_batches: u64,
    pub tail_bytes: u64,
    /// Controllers the recovery replay's fresh acquisitions retired whose
    /// durable intent predates this process. An intent this process created and
    /// then failed does not count.
    pub retired_leftover_controllers: u64,
    /// Of those, the controllers the pre-existing Adopt path would have
    /// adopted: the intent's target matches the caller's, and the controller
    /// was live, identity-verified and queue-geometry-verified. A reopen that
    /// could have adopted the previous incarnation's controller reports at
    /// least one; a dead, incompatible or unverified controller does not.
    pub retired_adoptable_leftovers: u64,
    /// Batches below the loaded region's cut that replay read again and did not
    /// apply, because the stored blobs already hold them. Sources: the
    /// per-stream fragment floor, a retained generation with no stored row
    /// (replayed from offset 0), the dropped floor at the extent-queue cap, and
    /// an older-generation row carried forward. Not part of `tail_batches`.
    pub below_cut_skipped: u64,
    /// Per-open credential parsing/configuration, before parallel connections.
    pub tls_config_ns: u64,
    /// Read-connection worker wall time; overlaps control setup and recovery.
    pub read_lane_setup_ns: u64,
    /// Critical-path wait for prepared read connections after recovery.
    pub read_lane_wait_ns: u64,
    pub created_connections: u64,
    /// Nested elapsed worker sums across both connection sets, not additive.
    pub connect_worker_ns: u64,
    pub status_worker_ns: u64,
    pub tls_worker_ns: u64,
    pub fabric_worker_ns: Option<u64>,
    /// Nested fabric setup worker sums. Queue/MTU/version fields are maxima,
    /// not sums. Absent for TCP and for reused transports with no new endpoint.
    #[cfg(feature = "experimental-fabric")]
    pub fabric_open_worker: Option<tidehunter_fabric::OpenProfile>,
    /// Tail batches above the durable cut that recovery did not publish.
    pub cut_discarded_batches: u64,
    /// Tail batches above the persisted cut that recovery extended over.
    pub cut_extended_batches: u64,
    /// Missing sequences the cut extension skipped as never written, because
    /// they lay below the owner-continuity bound.
    pub cut_skipped_versions: u64,
    /// The owner-continuity bound of the cut extension (exclusive sequence);
    /// `u64::MAX` when every owner was continuous.
    pub cut_continuity_bound: Option<u64>,
    /// The bound this open decided for the previously tracked epoch.
    pub recovered_cut: Option<RecoveredCut>,
}
impl RecoveryStats {
    fn add_connection(&mut self, profile: super::tcp::ClientConnectProfile) {
        self.connect_worker_ns += profile.connect_ns;
        self.status_worker_ns += profile.status_ns;
        self.tls_worker_ns += profile.tls_ns;
        if let Some(ns) = profile.fabric_ns {
            *self.fabric_worker_ns.get_or_insert(0) += ns;
        }
        #[cfg(feature = "experimental-fabric")]
        if let Some(open) = profile.fabric_open {
            let total = self.fabric_open_worker.get_or_insert_default();
            for (counter, ns) in [
                (&mut total.allocation_ns, open.allocation_ns),
                (&mut total.discovery_ns, open.discovery_ns),
                (&mut total.fabric_ns, open.fabric_ns),
                (&mut total.domain_ns, open.domain_ns),
                (&mut total.cq_ns, open.cq_ns),
                (&mut total.av_ns, open.av_ns),
                (&mut total.endpoint_ns, open.endpoint_ns),
                (&mut total.bind_enable_ns, open.bind_enable_ns),
                (&mut total.register_ns, open.register_ns),
                (&mut total.address_ns, open.address_ns),
                (&mut total.peer_setup_ns, open.peer_setup_ns),
                (&mut total.first_progress_ns, open.first_progress_ns),
            ] {
                *counter += ns;
            }
            total.requested_tx = total.requested_tx.max(open.requested_tx);
            total.requested_rx = total.requested_rx.max(open.requested_rx);
            total.selected_tx = total.selected_tx.max(open.selected_tx);
            total.selected_rx = total.selected_rx.max(open.selected_rx);
            total.mtu = total.mtu.max(open.mtu);
            total.provider_version = total.provider_version.max(open.provider_version);
        }
    }
}

// Own only reduced key bytes: a dependency must not pin an old value's batch.
type DependencyKey = SmallVec<[u8; 32]>;

#[derive(Clone, Copy)]
pub(crate) enum OpenInterruption {
    #[cfg(any(test, feature = "test-utils"))]
    AfterFences(usize),
    #[cfg(test)]
    AfterReadSetup,
    #[cfg(test)]
    DuringReplay,
    /// After the durable-cut record is persisted, before the epoch activates.
    #[cfg(test)]
    AfterCutRecord,
    /// After the reservation is durable, before any owner is fenced.
    #[cfg(test)]
    AfterReservation,
    /// After `Served(g)` is durable, before offline trim maintenance.
    #[cfg(test)]
    AfterServed,
    /// Inside the offline trim transaction.
    #[cfg(test)]
    Trim(fencing_generations::TrimCrash),
}

/// Test-only open hook over a read-only config clone and the read-lane clients.
#[cfg(test)]
type ReadHook<'a> = Box<dyn FnOnce(&mut RemoteDatabaseConfig, &mut Vec<Client>) + 'a>;

// Test-only hook that runs on the open thread just before the hybrid table
// opens, so a test can observe the table open overlapping the archive opens
// or inject a table-open error.
#[cfg(test)]
type TableOpenHook = Box<dyn FnOnce() -> Result<(), LocalDbError>>;

#[cfg(test)]
thread_local! {
    static BEFORE_TABLE_OPEN: std::cell::RefCell<Option<TableOpenHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_before_table_open_hook(hook: Option<TableOpenHook>) {
    BEFORE_TABLE_OPEN.with(|slot| *slot.borrow_mut() = hook);
}

// Test-only hook that runs in the coordinator archive-open thread, so a test
// can inject an archive-open panic and check the error path.
#[cfg(test)]
type ArchiveOpenHook = Box<dyn FnOnce() + Send>;

#[cfg(test)]
static ARCHIVE_OPEN_HOOK: std::sync::Mutex<Option<([u8; 16], ArchiveOpenHook)>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) fn set_archive_open_hook(database: [u8; 16], hook: Option<ArchiveOpenHook>) {
    *ARCHIVE_OPEN_HOOK
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = hook.map(|hook| (database, hook));
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PipelineStats {
    pub prepare_calls: u64,
    pub prepare_wall_ns: u64,
    /// Sum of worker elapsed durations: overlaps; not process CPU time.
    pub prepare_task_ns: u64,
    pub append_requests: u64,
    pub concurrent_admitted: u64,
    pub concurrent_pending_peak: usize,
    pub concurrent_queued_peak: usize,
    pub concurrent_queue_bytes_peak: usize,
    /// Owner-worker drains that took a batch or stopped at a nonempty head,
    /// the batches they took, and why each stopped.
    pub owner_drains: u64,
    pub owner_drain_batches: u64,
    pub owner_drain_stop_empty: u64,
    pub owner_drain_stop_allocated: u64,
    pub owner_drain_stop_fence: u64,
    pub owner_drain_stop_limit: u64,
    pub owner_drain_stop_credit: u64,
    /// Owner-worker extent-queue cap hits: each one widens the snapshot's replay
    /// table instead of tracking an extent individually.
    pub allocation_cap_hits: u64,
}

/// Monotonic diagnostic spans. Background checkpoint lifetimes overlap foreground
/// work; task sums and parent spans are not additive critical-path clocks.
#[derive(Clone, Copy, Debug, Default)]
pub struct AuthorityWriteStats {
    pub storage_wait_ns: u64,
    pub publication_ns: u64,
    pub dispatch_ns: u64,
    pub preparation_admission_ns: u64,
    /// Exclusive concurrent-authority preparation wall time, including pool join
    /// waits, but excluding nested admission/publication progress.
    pub authority_prepare_ns: u64,
    /// Concurrent-authority planning, admission and publication bookkeeping.
    pub authority_admit_ns: u64,
    /// Nonempty input windows, including windows with rejected members.
    pub authority_windows: u64,
    /// Input batches in those windows; stale re-preparation does not add a batch.
    pub authority_batches: u64,
    /// Owner time freezing/adopting checkpoints and explicitly waiting for their
    /// completion. Background I/O overlaps are excluded.
    pub checkpoint_ns: u64,
    pub checkpoint_count: u64,
    /// Captured checkpoint wall lifetimes, including concurrent suffix progress.
    pub background_checkpoint_ns: u64,
    /// New logical admissions while immutable checkpoint persistence was active.
    pub background_checkpoint_suffix_batches: u64,
    /// Receipts observed by the owner while a prior sequence is unpublished.
    /// Elapsed time ends at this batch's publication; clocks can overlap.
    pub durable_receipt_publication_blocked_batches: u64,
    pub durable_receipt_publication_blocked_ns: u64,
    /// Current count of receipts in the above blocked state.
    pub durable_receipt_publication_waiting_batches: u64,
    pub durable_receipt_publication_waiting_peak: u64,
    /// Batches published while an earlier admission remained unresolved.
    pub out_of_prefix_published_batches: u64,
    /// Durable batches observed waiting for a native-index predecessor, once each.
    pub dependency_wait_batches: u64,
    /// Publication-view admission: live reservations examined and grown, and the
    /// time the exclusive index guard was held (sum and maximum per admission).
    pub admission_view_scanned: u64,
    pub admission_view_grown: u64,
    pub admission_exclusive_lock_ns: u64,
    pub admission_exclusive_lock_max_ns: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WriteMetricsSnapshot {
    pub authority: AuthorityWriteStats,
    pub pipeline: PipelineStats,
    pub read_cache: ReadCacheStats,
    pub write_profile: WriteProfileSnapshot,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WriteProfileSnapshot {
    pub limit_per_connection: usize,
    pub expected_connections: usize,
    pub captured_connections: usize,
    pub sampled_requests: u64,
    pub profile_activation_errors: u64,
    pub profile_capture_errors: u64,
    pub profile: super::tcp::ConnectionProfile,
}

/// A held read view (native `DbCheckpoint`): the publication cut at the time of
/// the call and the latch that keeps flushes from promoting past it, so a later
/// overwrite does not change what this view reads.
pub struct ReadCheckpoint {
    database: [u8; 16],
    /// The serving epoch of the open that took the view.
    epoch: u64,
    cut: BatchVersion,
    _latch: CutLatch,
}

pub struct RemoteDatabase {
    core: Arc<write_core::core::WriteCore>,
    /// The value path over the owners' read lanes; shared with the concurrent
    /// facade so a read is one fetch, one CRC check and one native decode.
    reader: Arc<ValueReader>,
    /// Coordinator lease renewers, one per owner. Dropped after
    /// `Drop::drop` stopped and joined them.
    lease: coordinator_lease::CoordinatorLease,
    /// The one DMA reaper of detached live write queues (W1), joined by
    /// `Drop::drop`.
    resume_reaper: super::tcp::ResumeReaper,
    // The shared core joins every worker before this directory lock is dropped.
    _lock: DbLock,
}

impl RemoteDatabase {
    pub fn live_nvmeof_stats(&self) -> Option<super::nvmeof::live_metrics::LiveNvmeStats> {
        self.core
            .live_metrics
            .as_ref()
            .map(|metrics| metrics.snapshot())
    }

    /// Resident completed/in-flight authority bookkeeping, excluding pageable
    /// receipt files, allocator overhead and the separately reported index.
    pub fn metadata_history_bytes(&self) -> usize {
        self.core.metadata_history_bytes()
    }

    /// The monotone value-byte counter that paces the snapshot cadence.
    pub(crate) fn index_value_bytes(&self) -> u64 {
        self.core.table.index_value_bytes()
    }
    /// One native snapshot pass (the cadence thread's call).
    pub(crate) fn snapshot_index(&self) -> Result<StoredSnapshot, LocalDbError> {
        self.ensure_healthy()?;
        self.core.snapshot_table()
    }

    /// A failed snapshot pass is fail-stop, as native's `expect` on its pass
    /// is: the exact cause becomes the engine's first recorded failure.
    pub(crate) fn record_snapshot_failure(&self, error: &LocalDbError) {
        self.poison(error);
    }

    /// Resolve the authoritative owner of a key for benchmark evidence.
    ///
    /// The caller must have drained the database and prevent concurrent writes
    /// until this observation is complete. The owner comes from the key's index
    /// position at the publication watermark; absence or a tombstone returns
    /// `None`. No transport or cache lock is held.
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    pub fn partition_for_key_for_benchmark(
        &self,
        keyspace: KeySpace,
        full_key: &[u8],
    ) -> Result<Option<u32>, LocalDbError> {
        self.ensure_healthy()?;
        let table = &self.core.table;
        Ok(table
            .get(keyspace, full_key, table.current())?
            .and_then(|position| {
                table
                    .locations()
                    .resolve(position.location_id())
                    .map(|entry| entry.partition)
            }))
    }

    pub fn open(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner(path, shape, config, metrics, None)
    }
    /// `open` over the rootless ordinary-file live I/O fixture (`buffered`
    /// selects buffered fixture I/O). Every client created during open selects
    /// the fixture before any live I/O, so WAL replay during open and later
    /// reads of earlier files use it too. No kernel controller or physical NVMe
    /// device is qualified by this route.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn open_with_local_live_fixture(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        buffered: bool,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(
            path,
            shape,
            config,
            Metrics::new(),
            None,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
            Some(buffered),
        )
    }
    /// [`Self::open_with_local_live_fixture`] with caller-owned metrics, so a
    /// local benchmark can scrape the engine gauges from its own registry.
    #[cfg(feature = "test-utils")]
    pub(crate) fn open_with_local_live_fixture_metrics(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        buffered: bool,
        metrics: Arc<Metrics>,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(
            path,
            shape,
            config,
            metrics,
            None,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
            Some(buffered),
        )
    }
    /// Exercise a coordinator failure after a durable Preparing epoch and a
    /// strict subset of node fences. No serving handle can escape this path.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn open_fail_after_fences(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
        successful_fences: usize,
    ) -> Result<Self, LocalDbError> {
        if successful_fences == 0 || successful_fences >= config.endpoints.len() {
            return Err(LocalDbError::new(
                "fault injection needs a strict nonempty subset of fences",
            ));
        }
        Self::open_inner(
            path,
            shape,
            config,
            metrics,
            Some(OpenInterruption::AfterFences(successful_fences)),
        )
    }

    fn open_inner(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
        interruption: Option<OpenInterruption>,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(
            path,
            shape,
            config,
            metrics,
            interruption,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
            #[cfg(any(test, feature = "test-utils"))]
            None,
        )
    }

    /// `open` over the unbuffered ordinary-file live I/O fixture (see
    /// `open_with_local_live_fixture`).
    #[cfg(test)]
    pub(crate) fn open_local_live_fixture(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_local_fixture(path, shape, config, None)
    }

    /// `open_local_live_fixture` with an injected initiator device budget, so
    /// a test can exercise the archive budget gate before any connect.
    #[cfg(test)]
    pub(crate) fn open_local_live_fixture_with_budget(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        budget: super::nvmeof::live_pool::ControllerResourceBudget,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(
            path,
            shape,
            config,
            Metrics::new(),
            None,
            None,
            None,
            Some(budget),
            Some(false),
        )
    }

    /// `open_inner` over the ordinary-file live I/O fixture (see
    /// `open_local_live_fixture`), with an optional injected interruption.
    #[cfg(test)]
    pub(crate) fn open_inner_local_fixture(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        interruption: Option<OpenInterruption>,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(
            path,
            shape,
            config,
            Metrics::new(),
            interruption,
            None,
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
            Some(false),
        )
    }

    // The parameter set is the open's whole control surface: the caller's
    // metrics, the injected interruption, and the test-only read hook, lease
    // hook and I/O fixture that `#[cfg]` removes from a production build.
    #[allow(clippy::too_many_arguments)]
    fn open_inner_with(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
        interruption: Option<OpenInterruption>,
        #[cfg(test)] read_hook: Option<ReadHook<'_>>,
        // Test-only: the renewer's send decision per owner, so a test can stop
        // one owner's renewals without a stopped owner or a clock.
        #[cfg(test)] lease_hook: Option<coordinator_lease::SendHook>,
        // Test-only: inject the initiator device budget the archive open uses.
        #[cfg(test)] pool_budget: Option<super::nvmeof::live_pool::ControllerResourceBudget>,
        // `Some(buffered)` selects the ordinary-file live I/O fixture on every
        // client before any live I/O; `None` uses the real live route.
        #[cfg(any(test, feature = "test-utils"))] local_fixture: Option<bool>,
    ) -> Result<Self, LocalDbError> {
        if let Some(error) = super::sys::route_unavailable() {
            return Err(LocalDbError::new(error));
        }
        config.validate()?;
        // The request belongs to the process: a close and reopen of this
        // database keeps it. An enabled request that cannot start fails the open.
        if config.cpu_dma_latency {
            super::pm_qos::hold_process_request()?;
        }
        // Reported once per open and never an error: native batch compression has
        // no meaning on the leased route, which carries whole owner frames.
        if let Some(report) = config.index.unsupported_report(&path.display().to_string()) {
            eprintln!("{report}");
        }
        let shape_yaml = shape.to_yaml().map_err(LocalDbError::component)?;
        // Preserve callback closures; YAML describes the shape, not its policy.
        let shape = shape.clone();
        // Namespace locks, native lock, pending-drop recovery and, for a new
        // path, identity provisioning on every owner. The resolved config
        // carries the provisioned database identity from here on.
        let mut config = config;
        let authority_lifecycle::OpenedAuthority {
            lock,
            path,
            mut manifest,
            namespace: _namespace,
        } = authority_lifecycle::open_authority(path, &mut config, &shape_yaml, |config| {
            new_authority_manifest(config, &shape_yaml)
        })?;
        if manifest.storage != config.storage
            || manifest.endpoints != config.endpoints
            || manifest.shape_yaml != shape_yaml
            || manifest
                .live_nvme_identity
                .as_ref()
                .map(|(host_nqn, host_id)| (host_nqn.as_str(), *host_id))
                != Some((config.live_nvme.host_nqn.as_str(), config.live_nvme.host_id))
            || config.live_nvme.owner_identities != manifest.live_nvme_owner_identities
        {
            return Err(LocalDbError::new(
                "authority configuration differs from the recorded authority",
            ));
        }
        fencing_generations::validate(&manifest)?;
        // Use the configured identity for comparisons, and the provisioned
        // per-database identity for actual namespace grants and connections.
        authority_lifecycle::apply_effective_initiators(&mut config);
        let config = config;
        let live_pool = {
            // The keep-alive fits the resume budget of this configuration, so
            // a target still holding the old controller expires inside it.
            let registry =
                super::nvmeof::live_connect::LiveConnectionRegistry::open_with_keep_alive(
                    &path.join("live-nvme-connections"),
                    super::nvmeof::live_connect::RegistryMode::Adopt,
                    super::nvmeof::live_connect::keep_alive_tmo(config.live_nvme.io_timeout_ms),
                )
                .map_err(|error| {
                    LocalDbError::with_kind(error.kind(), format!("connection registry: {error}"))
                })?;
            let clients = config
                .endpoints
                .len()
                .checked_mul(config.effective_read_lanes() + 1)
                .ok_or_else(|| LocalDbError::new("live client capacity overflow"))?;
            let controllers = clients
                .checked_mul(config.read_grants_per_lane + 1)
                .ok_or_else(|| LocalDbError::new("live controller capacity overflow"))?;
            let resource_budget = {
                #[cfg(test)]
                {
                    pool_budget
                }
                #[cfg(not(test))]
                {
                    None
                }
            };
            Some(Arc::new(
                super::nvmeof::live_pool::LiveControllerPool::with_resource_budget(
                    registry,
                    controllers,
                    clients,
                    resource_budget,
                )
                .map_err(|error| {
                    LocalDbError::with_kind(error.kind(), format!("controller pool: {error}"))
                })?,
            ))
        };
        let mut live_open_guard = live_pool
            .as_ref()
            .map(|pool| transports::LivePoolOpenGuard::new(pool.clone(), config.timeout));
        let live_metrics = Some(super::nvmeof::live_metrics::LiveNvmeMetrics::new());
        let mut recovery_stats = RecoveryStats::default();
        let tls_started = Instant::now();
        let tls_config = config.tls.client_config_with_identity().map_err(|error| {
            LocalDbError::with_kind(error.kind(), format!("TLS client config: {error}"))
        })?;
        recovery_stats.tls_config_ns = elapsed(tls_started);
        // Read transports prepare concurrently, but own no authority/index and
        // cannot issue reads until every node is fenced and recovery completes.
        let read_setup = transports::ReadSetup::start(
            config.clone(),
            shape.clone(),
            tls_config.clone(),
            live_pool.clone(),
            live_metrics.clone(),
            #[cfg(any(test, feature = "test-utils"))]
            local_fixture,
        )?;
        let connected = transports::connect(
            &config,
            &shape,
            &tls_config,
            1,
            live_pool.clone(),
            live_metrics.clone(),
            #[cfg(any(test, feature = "test-utils"))]
            local_fixture,
        )?;
        recovery_stats.connection_setup_ns = connected.elapsed_ns;
        recovery_stats.created_connections = connected.clients.len() as u64;
        let mut clients = connected.clients;
        for client in &clients {
            let status = client.connected_status();
            fencing_generations::check_owner_status(status.partition.partition, status, &manifest)?;
            recovery_stats.add_connection(client.connect_profile());
        }
        // Recovery contract, set before anything is replayed. `native` (the
        // default) is native Tidehunter's rule: the owner's contiguous
        // CRC-valid prefix is the bound, so an uncertain frame that reached the
        // WAL is recovered. `committed_witness` additionally opens the
        // committed-prefix ledgers: the replay of a crashed generation is then
        // bounded by the coordinator's last durable commit, not by the owner's
        // scan end, and the worker that later owns each client keeps appending
        // the same file.
        //
        // Only retained fencing generations are ever replayed, so a witness
        // ledger keeps one record per retained epoch plus the epoch being
        // opened; an epoch the control region trimmed has no reader.
        let retain_from = manifest
            .generations
            .iter()
            .map(|generation| generation.generation)
            .min()
            .unwrap_or(manifest.next_generation);
        for (client, endpoint) in clients.iter_mut().zip(&config.endpoints) {
            client.set_recovery_contract(config.recovery);
            if config.recovery.is_committed_witness() {
                client
                    .set_live_commit_ledger(&durable_cut::live_commit_ledger_path(
                        &path,
                        endpoint.partition,
                    ))
                    .map_err(|error| {
                        LocalDbError::with_kind(
                            error.kind(),
                            format!("live commit ledger: {error}"),
                        )
                    })?;
                client
                    .retain_live_commit_ledger(retain_from)
                    .map_err(|error| {
                        LocalDbError::with_kind(
                            error.kind(),
                            format!("live commit ledger retain: {error}"),
                        )
                    })?;
            }
        }
        // The one place the stream bound is enforced before anything is
        // persisted: a reservation that would take `owners x (retained + 1)
        // past the control-region bound is refused here, with the manifest
        // untouched and no owner fenced. Trimming first is not possible: an
        // owner trim is fenced by the reserved generation itself. The soft
        // pressure signal after open is what keeps databases from getting here.
        check_stream_bound(config.endpoints.len(), manifest.generations.len())?;
        // One durable replacement folds a previous reservation into Aborted,
        // appends Reserved(g) and advances the never-reused counter before ANY
        // owner may activate g. A failed partial fence is aborted by the next open.
        let epoch = fencing_generations::reserve(&mut manifest, config.storage.database)?;
        persist_manifest(&path, &manifest, CoordinatorIoCategory::Open)?;
        #[cfg(test)]
        if matches!(interruption, Some(OpenInterruption::AfterReservation)) {
            return Err(LocalDbError::new("injected interruption after reservation"));
        }
        let fencing_started = Instant::now();
        // Fault injection retains a strict partial-fence boundary. Normal opens
        // fence all endpoints concurrently, after the inactive durable reservation.
        let _ = interruption; // No fault-injection variants exist in production.
        #[cfg(any(test, feature = "test-utils"))]
        let fail_after_fences = match interruption {
            Some(OpenInterruption::AfterFences(count)) => Some(count),
            _ => None,
        };
        #[cfg(not(any(test, feature = "test-utils")))]
        let fence_count = clients.len();
        #[cfg(any(test, feature = "test-utils"))]
        let fence_count = fail_after_fences.unwrap_or(clients.len());
        let fenced = endpoint_map(&mut clients[..fence_count], |node, client| {
            let status = client.fence_to(epoch).map_err(|error| {
                LocalDbError::with_kind(error.kind(), format!("fence: {error}"))
            })?;
            if !status.healthy
                || status.active_epoch != Some(epoch)
                || status.highest_fenced_generation != epoch
            {
                return Err(LocalDbError::new(
                    "node did not establish the complete fenced inventory",
                ));
            }
            let partition = config.endpoints[node].partition;
            // One frozen sweep of the complete ledger; no partial sweep is used.
            let entries = client
                .inventory_sweep(status.incarnation, status.inventory_revision)
                .map_err(|error| {
                    LocalDbError::with_kind(error.kind(), format!("inventory sweep: {error}"))
                })?;
            let history =
                fencing_generations::owner_history(partition, &entries, &manifest, epoch)?;
            // The tail of each retained older stream is what its owner reports;
            // nothing is derived from replay (see `seed_positions`).
            let tails: Vec<OwnerTail> = entries
                .iter()
                .filter(|entry| history.contains(&entry.generation))
                .map(|entry| OwnerTail {
                    partition,
                    generation: entry.generation,
                    // I9 (opt-in): the witness bounds every reader, including
                    // relocation and trim. Under `native` the owner's own
                    // contiguous-prefix scan end is the bound instead. A
                    // generation with no commit record keeps the owner's own
                    // end in either contract (a stream this change never wrote).
                    durable_end: if config.recovery.is_committed_witness() {
                        client
                            .live_committed_end(entry.generation)
                            .map_or(entry.durable_end, |end| entry.durable_end.min(end))
                    } else {
                        entry.durable_end
                    },
                    // Every older generation was fenced before this sweep, so its
                    // reported tail is final: Sealed and Abandoned are complete.
                    complete: matches!(
                        entry.state,
                        OwnerGenerationState::Sealed | OwnerGenerationState::Abandoned
                    ),
                })
                .collect();
            if let Some(metrics) = &live_metrics {
                metrics.record_fence(super::nvmeof::live_metrics::LiveFenceEvidence {
                    partition: config.endpoints[node].partition,
                    authority_epoch: epoch,
                    target: client
                        .live_target_stats()
                        .map_err(LocalDbError::component)?,
                });
            }
            Ok((
                history,
                tails,
                (
                    status.durability_tier,
                    durable_cut::OwnerFence {
                        partition: config.endpoints[node].partition,
                        incarnation: status.incarnation,
                        recovery_clean: status.recovery_clean,
                    },
                    status.fence_prepare,
                ),
            ))
        })?;
        let mut histories = Vec::with_capacity(fenced.len());
        let mut owner_tails = Vec::new();
        let mut owners = Vec::with_capacity(fenced.len());
        let mut fence_reports = Vec::with_capacity(fenced.len());
        for (history, tails, (tier, fence, report)) in fenced {
            histories.push(history);
            owner_tails.extend(tails);
            owners.push((tier, fence));
            fence_reports.push(report);
        }
        let (tiers, owner_fences): (Vec<_>, Vec<_>) = owners.into_iter().unzip();
        #[cfg(any(test, feature = "test-utils"))]
        if fail_after_fences.is_some() {
            return Err(LocalDbError::new(
                "injected coordinator interruption during partial fencing",
            ));
        }
        // The fence prepare reports size the archive shards and gate the
        // coordinator's initiator MR/QP budget before any archive configfs
        // object is created. CPU queue count is a soft preference.
        let reports: Vec<super::tcp::FencePrepareReport> = fence_reports
            .into_iter()
            .map(|report| {
                report
                    .map(|report| *report)
                    .ok_or_else(|| LocalDbError::new("fence reply missing archive prepare report"))
            })
            .collect::<Result<_, _>>()?;
        // The archive controllers count against the same initiator device
        // budget as the live controller pool. Resolve the transport from the
        // current exports and ask the pool for its device budget: RDMA uses
        // the device limits, TCP has no MR/QP limit.
        let mut archive_budget = None;
        if let Some(pool) = live_pool.as_ref() {
            let mut transport = None;
            for client in clients.iter_mut() {
                if !client.live_nvme_configured() {
                    continue;
                }
                client
                    .open_live_exports(epoch)
                    .map_err(pending_read::transport_error)?;
                if transport.is_none() {
                    transport = client.live_transport();
                }
            }
            if let Some(transport) = transport {
                archive_budget = pool
                    .resource_budget(transport)
                    .map_err(|error| LocalDbError::with_kind(error.kind(), error.to_string()))?;
            }
            // The owner removes previous-epoch archive subsystems and the
            // previous generation's current subsystem at open even if a
            // coordinator controller is still attached. Retire every host
            // controller intent of this database and partition whose NQN is
            // not in the new open's expected set (this epoch's current
            // generation plus its archive shards), before any new controller
            // connects, so the old controllers stop counting against the
            // budget and are never reused. A same-NQN orphan stays adoptable.
            let (expected, scope_prefixes) = expected_controller_nqns(
                config.storage.database,
                &config.endpoints,
                &reports,
                epoch,
            );
            pool.retire_intents_where(|nqn| {
                scope_prefixes.iter().any(|prefix| nqn.starts_with(prefix))
                    && !expected.contains(nqn)
            })
            .map_err(|error| LocalDbError::with_kind(error.kind(), error.to_string()))?;
        }
        let read_lanes = config.effective_read_lanes();
        let archive_plans = super::tcp::live_archive::plan_archive_open(
            &reports,
            &config.live_nvme,
            archive_budget,
        )
        .map_err(|error| {
            LocalDbError::with_kind(std::io::ErrorKind::OutOfMemory, error.to_string())
        })?;
        if let Some(plan) = archive_plans.first() {
            eprintln!(
                "live archive geometry: io_queues={} queue_size={} poll_queues={} read_lanes={}",
                plan.geometry.io_queues,
                plan.geometry.queue_size,
                plan.geometry.poll_queues,
                read_lanes,
            );
        }
        for (plan, report) in archive_plans.iter().zip(&reports) {
            let needed = usize::try_from(plan.archive_shards)
                .unwrap_or(usize::MAX)
                .saturating_add(usize::try_from(report.current_controllers).unwrap_or(usize::MAX));
            if needed > config.read_grants_per_lane {
                return Err(LocalDbError::new(format!(
                    "archive shards plus current controllers ({needed}) exceed read_grants_per_lane ({})",
                    config.read_grants_per_lane
                )));
            }
        }
        // Recovery is permitted only AFTER every registered node was fenced.
        // Unavailable RF1 nodes stop recovery; max observed sequence is not a
        // substitute for complete inventory or evidence of absent records.
        recovery_stats.fencing_ns = elapsed(fencing_started);
        // Version B tracks this epoch only when every owner acknowledges at the
        // page cache (Native). Synchronous owners are per-batch durable and
        // never truncated.
        // The hybrid durable front is fed from the persisted durable-cut record
        // (tracked, every owner Native) or from the published prefix (every owner
        // Synchronous, where an acknowledgement implies the owner synced). A mixed
        // set has neither a record that covers its Native owners nor an ack that
        // proves them synced, so it is refused rather than silently weakened.
        if tiers.windows(2).any(|pair| pair[0] != pair[1]) {
            return Err(LocalDbError::new(
                "owners acknowledge at different durability tiers; the hybrid index needs one \
                 tier across owners to prove what its durable front covers",
            ));
        }
        let tracked = tiers.iter().all(|tier| *tier == DurabilityTier::Native);
        let partitions: Vec<u32> = config
            .endpoints
            .iter()
            .map(|endpoint| endpoint.partition)
            .collect();
        // Every open is a new fencing generation whose owner streams start
        // empty, so the cut fronts start at `{epoch, 0}`: above every batch of an
        // earlier generation, below every batch of this one (A17).
        let cuts = CutSources::new(
            epoch,
            if tracked {
                DurabilityTier::Native
            } else {
                DurabilityTier::Synchronous
            },
        );
        let mut retained_streams = Vec::new();
        for (node, partition) in partitions.iter().enumerate() {
            for &generation in &histories[node] {
                retained_streams.push((*partition, generation));
            }
        }
        // Open the archive snapshot and the hybrid table concurrently. Replay
        // reads sealed generations through the archive controllers, so both
        // must complete before replay starts. The archive open is independent
        // of the table open; the join below completes before replay.
        let mut archive_targets: Vec<(&mut Client, super::tcp::live_archive::ArchiveOpenPlan)> =
            clients
                .iter_mut()
                .zip(&archive_plans)
                .map(|(client, plan)| (client, *plan))
                .collect();
        let (table, archive_open_ns, archive_join_ns, table_open_ns) =
            std::thread::scope(|scope| {
                let archive_handle = scope.spawn(|| {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        #[cfg(test)]
                        {
                            let mut slot = ARCHIVE_OPEN_HOOK
                                .lock()
                                .unwrap_or_else(|error| error.into_inner());
                            if slot
                                .as_ref()
                                .is_some_and(|(database, _)| *database == config.storage.database)
                                && let Some((_, hook)) = slot.take()
                            {
                                hook();
                            }
                        }
                        let archive_started = Instant::now();
                        let result = endpoint_map(&mut archive_targets, |_, (client, plan)| {
                            if !client.live_nvme_configured() {
                                return Ok(());
                            }
                            client.set_archive_plan(*plan);
                            client
                                .open_live_archive(epoch)
                                .map_err(pending_read::transport_error)
                        });
                        (result, elapsed(archive_started))
                    }))
                    .unwrap_or_else(|_| (Err(LocalDbError::new("archive open worker panicked")), 0))
                });
                let table_result = (|| -> Result<(HybridTable, u64), LocalDbError> {
                    #[cfg(test)]
                    {
                        let table_hook =
                            BEFORE_TABLE_OPEN.with(|slot| match slot.borrow_mut().take() {
                                Some(hook) => hook(),
                                None => Ok(()),
                            });
                        table_hook?;
                    }
                    let table_started = Instant::now();
                    let table = HybridTable::open_with_partitions(
                        &path,
                        Arc::new(shape.clone()),
                        &config.index,
                        cuts,
                        metrics,
                        &partitions,
                        &retained_streams,
                        config.visibility,
                    )?;
                    table.validate_partitions(&partitions)?;
                    Ok((table, elapsed(table_started)))
                })();
                // Join the archive opens on every path before replay starts. A
                // panic is mapped to a typed error instead of being resumed.
                let join_started = Instant::now();
                let (archive_result, archive_open_ns) =
                    archive_handle.join().unwrap_or_else(|_| {
                        (Err(LocalDbError::new("archive open worker panicked")), 0)
                    });
                let archive_join_ns = elapsed(join_started);
                match (table_result, archive_result) {
                    (Ok((table, table_open_ns)), Ok(_)) => Ok((
                        Arc::new(table),
                        archive_open_ns,
                        archive_join_ns,
                        table_open_ns,
                    )),
                    (Err(table_error), Err(archive_error)) => Err(LocalDbError::new(format!(
                        "table open failed: {table_error}; archive open failed: {archive_error}"
                    ))),
                    (Err(error), _) | (_, Err(error)) => Err(error),
                }
            })?;
        recovery_stats.archive_open_ns = archive_open_ns;
        recovery_stats.archive_join_ns = archive_join_ns;
        recovery_stats.table_open_ns = table_open_ns;
        recovery_stats.checkpoint_loaded = table.region_loaded();
        recovery_stats.checkpoint_load_ns = table.region_load_ns();
        // No checkpoint covers any batch for Version B: the durable-cut record is
        // the only claim about what the owners synced, which is the stricter
        // reading of a region cut that is exclusive.
        let mut cut_plan = durable_cut::RecoveryPlan::new(
            durable_cut::CutRecord::load(&path, config.storage.database, epoch)?,
            config.storage.database,
            None,
            &owner_fences,
        );
        // The streams to replay are the retained generations each owner holds,
        // all strictly older than this open's fencing generation (Sealed or
        // Abandoned). The serving generation is new (A17): its owner stream
        // starts empty and is never replayed, and asking the owner for its pages
        // fails ("recovery requires sealed immutable epoch"). A stream with a
        // stored front resumes there; one without (a generation opened and not
        // yet snapshotted) replays from its start. Batches below the loaded
        // region's cut are read again and dropped by the replay merge.
        let mut fronts = Vec::new();
        let mut live_streams = Vec::new();
        for (node, partition) in partitions.iter().enumerate() {
            for generation in histories[node].iter().copied() {
                live_streams.push((*partition, generation));
                let front =
                    match table.opened_fronts().iter().find(|front| {
                        front.partition == *partition && front.generation == generation
                    }) {
                        Some(front) => *front,
                        None => {
                            recovery_stats.old_generation_replayed_from_zero += 1;
                            StreamFront {
                                partition: *partition,
                                generation,
                                replay_from: 0,
                            }
                        }
                    };
                fronts.push(front);
            }
        }
        recovery_stats.stale_region_rows_skipped = u64::try_from(
            table
                .opened_fronts()
                .iter()
                .filter(|front| !live_streams.contains(&(front.partition, front.generation)))
                .count(),
        )
        .unwrap_or(u64::MAX);
        let replay_started = Instant::now();
        let page_limit = config
            .recovery_page_limit()?
            .max(config.storage.group_limits.max_batches as usize);
        let report = {
            let mut transport = ReplayTransport {
                clients: &mut clients,
                partitions: &partitions,
                page_limit,
                authority_epoch: epoch,
                fragment_bytes: config.storage.fragment_bytes,
                recovery_timeout: Duration::from_millis(config.live_nvme.connect_timeout_ms),
            };
            replay_into(
                &table,
                &mut transport,
                |version| cut_plan.keep(version),
                &fronts,
                &live_streams,
            )?
        };
        recovery_stats.tail_batches = report.tail_batches;
        recovery_stats.tail_bytes = report.tail_bytes;
        recovery_stats.retired_leftover_controllers = live_pool
            .as_ref()
            .map_or(0, |pool| pool.retired_leftover_controllers());
        recovery_stats.retired_adoptable_leftovers = live_pool
            .as_ref()
            .map_or(0, |pool| pool.retired_adoptable_leftovers());
        recovery_stats.below_cut_skipped = report.below_cut_skipped;
        #[cfg(test)]
        if matches!(interruption, Some(OpenInterruption::DuringReplay)) {
            return Err(LocalDbError::new("injected interruption during WAL replay"));
        }
        recovery_stats.cut_discarded_batches = cut_plan.discarded;
        recovery_stats.cut_extended_batches = cut_plan.extended;
        recovery_stats.cut_skipped_versions = cut_plan.skipped;
        recovery_stats.cut_continuity_bound = cut_plan.continuity_bound;
        let (cut_record, recovered_cut) = cut_plan.finish(epoch, tracked, &owner_fences);
        recovery_stats.recovered_cut = recovered_cut;
        recovery_stats.tail_replay_ns = elapsed(replay_started);
        // W1: one thread per database retires a queue a resume detached. It
        // starts before the workers so no resume can find the channel closed.
        let resume_reaper = super::tcp::ResumeReaper::start(config.endpoints.len())
            .map_err(LocalDbError::component)?;
        let resume_sender = resume_reaper.sender();
        let resume_writes = config.resume_transient_writes;
        let mut workers = Vec::new();
        let write_profile = Arc::new(Mutex::new(WriteProfileSnapshot {
            limit_per_connection: config.write_profile_limit,
            expected_connections: clients.len(),
            ..WriteProfileSnapshot::default()
        }));
        let write_timeline = Arc::new(WriteTimeline::with_owners(
            config.endpoints.iter().map(|endpoint| endpoint.partition),
        ));
        let concurrent_failure = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let first_failure = Arc::new(std::sync::OnceLock::new());
        let completion = Arc::new(write_core::completion::CoreCompletion::unbound());
        // The per-stream extent queue spans one snapshot interval (A12): the
        // drain runs once per real store, so the queue must hold every extent
        // the interval can allocate. 4 KiB is the smallest owner frame.
        let allocation_queue_capacity = allocation_capacity(
            table.config().snapshot_written_bytes,
            4096,
            config.max_pending_batches,
        );
        for mut client in clients {
            let partition = config.endpoints[workers.len()].partition;
            client.set_resume_writes(resume_writes, resume_sender.clone());
            let worker = ClientWorker::start(
                client,
                config
                    .max_pending_batches
                    .max(config.effective_owner_append_occupancy()),
                concurrent_failure.clone(),
                WorkerDiagnostics {
                    timeout: config.timeout,
                    write_profile_limit: config.write_profile_limit,
                    write_profile: write_profile.clone(),
                    write_timeline: write_timeline.clone(),
                    first_failure: first_failure.clone(),
                    partition,
                    policy: WorkerPolicy::new(
                        config.partition_config(epoch, partition),
                        config.max_pending_batches,
                        config.effective_owner_append_occupancy(),
                        config.leased_submit_redrain,
                        config.leased_seal_policy(),
                        config.inbox_spin(),
                    )?,
                    #[cfg(test)]
                    before_submit: None,
                },
                completion.clone(),
                table.allocation().clone(),
                u32::try_from(workers.len())
                    .map_err(|_| LocalDbError::new("more owner streams than a u32 can index"))?,
                epoch,
                allocation_queue_capacity,
            )
            .map_err(LocalDbError::component)?;
            workers.push(worker);
        }
        table.attach_stream_controls(StreamControls::new(
            config
                .endpoints
                .iter()
                .zip(&workers)
                .map(|(endpoint, worker)| (endpoint.partition, worker.control_handle()))
                .collect(),
        ));
        let connection_started = Instant::now();
        let mut prepared_reads = read_setup.finish()?;
        recovery_stats.read_lane_wait_ns = elapsed(connection_started);
        recovery_stats.read_lane_setup_ns = prepared_reads.elapsed_ns;
        recovery_stats.controller_connect_ns = live_metrics
            .as_ref()
            .map_or(0, |metrics| metrics.controller_connect_ns());
        recovery_stats.created_connections += prepared_reads.clients.len() as u64;
        let lanes_per_owner = config.effective_read_lanes() + 1;
        for (index, client) in prepared_reads.clients.iter_mut().enumerate() {
            let owner = index / lanes_per_owner;
            if let Some(plan) = archive_plans.get(owner) {
                client.set_archive_plan(*plan);
            }
        }
        #[cfg(test)]
        let read_config = read_hook.map(|hook| {
            let mut read_config = config.clone();
            hook(&mut read_config, &mut prepared_reads.clients);
            read_config
        });
        #[cfg(test)]
        let read_config = read_config.as_ref().unwrap_or(&config);
        #[cfg(not(test))]
        let read_config = &config;
        let reads = ReadService::from_clients(
            read_config,
            epoch,
            prepared_reads.clients,
            &mut recovery_stats,
            first_failure.clone(),
        )?;
        #[cfg(test)]
        if matches!(interruption, Some(OpenInterruption::AfterReadSetup)) {
            return Err(LocalDbError::new("injected interruption after read setup"));
        }
        // The truncation decided above and the tracked epoch are durable before
        // any caller can observe this epoch: a discarded batch never returns.
        if let Some(record) = &cut_record {
            durable_cut::persist_open_record(&path, record)?;
        }
        #[cfg(test)]
        if matches!(interruption, Some(OpenInterruption::AfterCutRecord)) {
            return Err(LocalDbError::new("injected interruption after cut record"));
        }
        fencing_generations::mark_served(&mut manifest, epoch)?;
        // Before serving, gate DropCells and the hybrid index: a binary of an
        // older format refuses this authority.
        manifest.format = fencing_generations::AUTHORITY_FORMAT;
        persist_manifest(&path, &manifest, CoordinatorIoCategory::Open)?;
        #[cfg(test)]
        if matches!(interruption, Some(OpenInterruption::AfterServed)) {
            return Err(LocalDbError::new("injected interruption after served"));
        }
        let partition_indexes: HashMap<u32, usize> = config
            .endpoints
            .iter()
            .enumerate()
            .map(|(i, e)| (e.partition, i))
            .collect();
        let reads = Arc::new(reads);
        let read_cache = Arc::new(ReadCache::new(config.read_cache_bytes));
        let reader = Arc::new(ValueReader::new(
            Arc::clone(&reads),
            Arc::clone(&read_cache),
            Arc::new(shape.clone()),
            table.locations().clone(),
            config.timeout,
        ));
        // The durable-cut actor starts only after offline trim maintenance below:
        // trim may rewrite the open-time record, which the actor then owns.
        let durable_cut_config = config.durable_cut;
        let fragment_bytes = config.storage.fragment_bytes;
        let durable_cut_targets: Option<Vec<durable_cut::PollTarget>> = tracked.then(|| {
            config
                .endpoints
                .iter()
                .map(|endpoint| {
                    let mut tls = config.tls.clone();
                    tls.server_name = endpoint.server_name.clone();
                    let address = endpoint.address.clone();
                    let client_config = tls_config.clone();
                    let timeout = config.timeout;
                    // Owners register with the epoch-1 inventory, as in `transports`.
                    let expected = config.partition_config(1, endpoint.partition);
                    let shape = shape.clone();
                    durable_cut::PollTarget {
                        partition: endpoint.partition,
                        // The owner requires a Status handshake on every new
                        // session, and Status flushes the owner's logs. The
                        // first session therefore opens in `start`, before
                        // this epoch can append; a reconnect after a failed
                        // poll costs one extra owner sync. The lane waits on
                        // readiness and the poller's stop wake.
                        connect: Box::new(move |stop| {
                            Client::connect_progress_shared(
                                &address,
                                &tls,
                                client_config.clone(),
                                timeout,
                                expected.clone(),
                                &shape,
                                stop,
                            )
                        }),
                    }
                })
                .collect()
        });
        // Older retained streams are seeded from the tail their owner reported in
        // the fence sweep (`owner_tails`), never from what replay read: a lower
        // value would make a generation look covered sooner and stop the
        // relocation scan short. Every owner and retained generation gets an
        // entry (see `stream_positions`), so a missing entry always means "no
        // proof".
        let positions = seed_positions(
            &partitions,
            &fencing_generations::retained_below(&manifest, epoch),
            &owner_tails,
        )?;
        let callback_starts = callback_starts::load(
            &manifest.callback_starts,
            config.storage.wal_file_bytes,
            &partitions,
            &histories,
            epoch,
        )?;
        let mut cut_record = cut_record;
        // One dedicated renewal session per owner. It is opened like the
        // durable-cut poller's (a plain session over the epoch-1 inventory the
        // owner registered with), and its handshake is interruptible by the
        // renewer's stop wake.
        let lease_duration_ms = config.coordinator_lease_ms;
        let lease_epoch = epoch;
        let lease_holder = rand::random::<[u8; 16]>();
        let lease_targets = coordinator_lease::targets(&config, &tls_config, &shape);
        eprintln!(
            "RECOVERY REPLAY: tail_entries={} replay_buffer_budget={} spills={} \
             spill_total_ns={} spill_max_ns={}",
            report.tail_entries,
            report.replay_buffer_budget,
            report.spills,
            report.spill_total_ns,
            report.spill_max_ns,
        );
        eprintln!(
            "RECOVERY TIMINGS: archive_open_ns={} table_open_ns={} archive_join_ns={} \
             controller_connect_ns={} replay_ns={} checkpoint_load_ns={} fencing_ns={} \
             connection_setup_ns={} tls_config_ns={} read_lane_setup_ns={} read_lane_wait_ns={}",
            recovery_stats.archive_open_ns,
            recovery_stats.table_open_ns,
            recovery_stats.archive_join_ns,
            recovery_stats.controller_connect_ns,
            recovery_stats.tail_replay_ns,
            recovery_stats.checkpoint_load_ns,
            recovery_stats.fencing_ns,
            recovery_stats.connection_setup_ns,
            recovery_stats.tls_config_ns,
            recovery_stats.read_lane_setup_ns,
            recovery_stats.read_lane_wait_ns,
        );
        let core = write_core::core::WriteCore::new(write_core::core::OpenState {
            clients: workers,
            reads,
            read_cache,
            write_profile,
            write_timeline,
            live_pool,
            live_metrics,
            inventory: config.inventory(epoch),
            config,
            shape,
            path,
            epoch,
            table,
            partition_indexes,
            publisher: write_core::core::PublisherState {
                // Out-of-window retries are re-applied, as native has no operation
                // ids; the window fills at publication (owner-accepted weakening).
                recent: write_core::receipts::ReceiptWindow::new(),
                positions,
                callback_starts,
                published_next: 0,
                upper: None,
                dependents: HashMap::new(),
                pending_extents: std::collections::BTreeMap::new(),
                latest: None,
                live_latest: None,
                manifest,
                retained_epochs: histories
                    .into_iter()
                    .map(|mut epochs| {
                        epochs.push(epoch);
                        epochs
                    })
                    .collect(),
                checkpoint_tail_batches: recovery_stats.tail_batches as usize,
                checkpoint_tail_bytes: recovery_stats.tail_bytes as usize,
            },
            concurrent_failure,
            first_failure,
            recovery: recovery_stats,
        })?;
        completion.bind(&core);
        // The first grant of every owner must succeed before this database
        // accepts a write. Each write worker's client checks its owner's
        // validity stamp before it submits a frame, so no lease work runs on
        // the submission path.
        let lease = coordinator_lease::CoordinatorLease::start(
            lease_targets,
            lease_epoch,
            lease_holder,
            lease_duration_ms,
            core.clone(),
            #[cfg(test)]
            lease_hook,
        )?;
        for (index, worker) in core.clients.iter().enumerate() {
            worker
                .client
                .lock()
                .set_lease_validity(lease.validity(index));
        }
        let database = Self {
            core,
            reader,
            lease,
            resume_reaper,
            _lock: lock,
        };
        // Offline fencing-generation maintenance (L1): no handle escaped, no
        // write was admitted and the durable-cut actor has not started.
        #[cfg(test)]
        let trim_crash = match interruption {
            Some(OpenInterruption::Trim(point)) => Some(point),
            _ => None,
        };
        fencing_generations::maintain(
            &database.core,
            &mut cut_record,
            #[cfg(test)]
            trim_crash,
        )?;
        if let (Some(record), Some(targets)) = (cut_record.filter(|_| tracked), durable_cut_targets)
        {
            let cut = durable_cut::DurableCut::start(
                database.core.path.clone(),
                epoch,
                durable_cut_config,
                fragment_bytes,
                record,
                targets,
                database.core.table.cuts().clone(),
                Some(Arc::clone(&database.core.publisher.shared)),
            )?;
            database
                .core
                .durable_cut
                .set(cut)
                .map_err(|_| LocalDbError::new("durable cut actor already attached"))?;
        }
        if let Some(guard) = &mut live_open_guard {
            guard.disarm();
        }
        Ok(database)
    }

    pub fn backend_id(&self) -> &'static str {
        match &self.core.config.tls.transport {
            super::tcp::Transport::Tcp => BACKEND_ID,
            super::tcp::Transport::TcpTrusted => "tidehunter-tcp-trusted-rf1",
            super::tcp::Transport::Ofi { fabric, security } => match (&fabric.backend, security) {
                (super::tcp::FabricBackend::Verbs, super::tcp::FabricSecurity::MutualTls) => {
                    "tidehunter-ofi-verbs-mutual-tls-rf1"
                }
                (super::tcp::FabricBackend::Verbs, super::tcp::FabricSecurity::Trusted) => {
                    "tidehunter-ofi-verbs-trusted-rf1"
                }
                (super::tcp::FabricBackend::SoftwareTcp, super::tcp::FabricSecurity::MutualTls) => {
                    "tidehunter-ofi-software-tcp-mutual-tls-rf1"
                }
                (super::tcp::FabricBackend::SoftwareTcp, super::tcp::FabricSecurity::Trusted) => {
                    "tidehunter-ofi-software-tcp-trusted-rf1"
                }
            },
        }
    }
    pub fn epoch(&self) -> u64 {
        self.core.epoch
    }

    /// The database identity provisioned at this path's first open.
    pub fn database_id(&self) -> [u8; 16] {
        self.core.config.storage.database
    }

    pub fn validate_cached_read(&self) -> Result<(), LocalDbError> {
        self.ensure_healthy()
    }

    fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        self.core.ensure_healthy()
    }

    /// A failed or mismatched verified read is fail-stop for the whole engine.
    /// The read's exact error becomes the first recorded cause.
    pub(super) fn poison(&self, cause: &LocalDbError) {
        self.core.fail(write_core::write::copy_error(cause));
    }

    /// Enqueue without acknowledging durability. Capacity rejection has no effect.
    pub fn submit(
        &self,
        operation: [u8; 16],
        mutations: Vec<Mutation>,
    ) -> Result<BatchVersion, LocalDbError> {
        self.core.submit(operation, mutations)
    }

    /// Validate the entire window, including retry conflicts, before allocating
    /// any member. A window larger than one partition's metadata window spills
    /// into consecutive segments; each later segment waits for the earlier
    /// segments' publication. A capacity, deadline or closed error in a later
    /// segment can leave earlier segments admitted (an uncertain prefix).
    /// `drain` remains the durable acknowledgement.
    pub fn submit_many(
        &self,
        batches: &[([u8; 16], Vec<Mutation>)],
    ) -> Result<Vec<BatchVersion>, LocalDbError> {
        self.core.submit_many(batches)
    }

    pub fn drain(&self) -> Result<(), LocalDbError> {
        self.core.drain()
    }

    pub fn write_batch(
        &self,
        operation: [u8; 16],
        mutations: Vec<Mutation>,
    ) -> Result<BatchVersion, LocalDbError> {
        self.core.write(operation, mutations, None)
    }

    /// The value of `key` at `cut`, given what the index names for it.
    ///
    /// The value path takes the *indexed* (reduced) key: it binds the member it
    /// decodes to that key. A `Reduction` keyspace indexes only a slice of the
    /// key, so another full key can share the index entry; native's `get` then
    /// compares the full key, and so does this (`need_check_index_key`), through
    /// the entry read that returns the member's own key and bypasses the
    /// position-keyed reader cache, which would answer for the wrong key.
    ///
    /// `epoch` installs a fetched value into the native per-cell LRU, exactly
    /// what native `Db::get` does and native `DbCheckpoint::get` does not: a
    /// checkpoint or presence read passes `None`. A resident answer needs no
    /// refill: it came from that LRU. The stamp is sampled before the index
    /// resolution that produced `resolved`; a refill that finds the cell
    /// changed is dropped.
    pub(super) fn read_value(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
        resolved: ResolvedValue,
        epoch: Option<u64>,
    ) -> Result<Option<Bytes>, LocalDbError> {
        let table = &self.core.table;
        let descriptor = table.ks_desc(ks);
        let reduced = descriptor.reduce_key(key);
        let position = match resolved {
            ResolvedValue::Position(position) => position,
            ResolvedValue::Resident { full_key, value } => {
                return Ok(
                    (!descriptor.need_check_index_key() || full_key.as_ref() == key)
                        .then_some(value),
                );
            }
        };
        let at = reduced.as_ref();
        let reader = &self.reader;
        let resolve = || table.get_value(ks, key, cut);
        if descriptor.need_check_index_key() {
            let entry = reader.read_entry_with_resolve(ks, at, position, resolve)?;
            let Some((full_key, value)) = entry else {
                return Ok(None);
            };
            // A `Reduction` keyspace's index entry is only a slice of the key:
            // the member's own key is the one that binds the value.
            if full_key.as_ref() != key {
                return Ok(None);
            }
            if let Some(epoch) = epoch {
                // The member's own key is the key the value is stored under, and
                // it is the one the read just bound the value to.
                table.refill_value(
                    ks,
                    reduced.into_owned().into(),
                    full_key,
                    value.clone(),
                    epoch,
                );
            }
            return Ok(Some(value));
        }
        let value = reader.read_with_resolve(ks, at, position, resolve)?;
        if let Some(value) = &value
            && let Some(epoch) = epoch
        {
            table.refill_value(
                ks,
                reduced.into_owned().into(),
                Bytes::copy_from_slice(key),
                value.clone(),
                epoch,
            );
        }
        Ok(value)
    }

    /// One key: an index lookup, then either the value the native per-cell LRU
    /// holds or the owner read of the member frame the position names. The owner
    /// may retire the file between the two, so the value path re-resolves exactly
    /// once (see `ValueReader`).
    ///
    /// `refill` is the caller's statement that this is a live read which may
    /// seed the LRU (see [`Self::read_value`]); a checkpoint view passes `false`.
    pub(super) fn get_at_cut(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
        refill: bool,
    ) -> Result<Option<Bytes>, LocalDbError> {
        self.ensure_healthy()?;
        // Before the resolution: a write that reaches the cell between this
        // stamp and the refill must invalidate the refill. Only a live read of
        // a keyspace with a value cache refills, so only it pays this read.
        let epoch = (refill && self.core.table.ks_desc(ks).value_cache_size().is_some())
            .then(|| self.core.table.value_epoch(ks, key));
        // Relaxed: diagnostic time only, never publication authority. The
        // finite read-profile gate keeps an unarmed or spent sample at one
        // relaxed load, with no clock and no shared read-modify-write.
        let timing = self.reader.profile_timing();
        let resolve_started = timing.then(Instant::now);
        let resolved = self.core.table.get_value(ks, key, cut)?;
        if let Some(started) = resolve_started {
            self.core
                .read_resolve_ns
                .fetch_add(elapsed(started), std::sync::atomic::Ordering::Relaxed);
        }
        let Some(resolved) = resolved else {
            return Ok(None);
        };
        let fetch_started = timing.then(Instant::now);
        let value = self.read_value(ks, key, cut, resolved, epoch);
        if let Some(started) = fetch_started {
            self.core
                .value_read_ns
                .fetch_add(elapsed(started), std::sync::atomic::Ordering::Relaxed);
        }
        self.ensure_healthy()?;
        value
    }

    /// Presence at `cut`. A keyspace whose index key is a reduction of the full
    /// key needs the member's own key to decide; every other keyspace is answered
    /// by the index alone, with no owner round trip. A resident value is the
    /// answer without any round trip, exactly as native `exists` reads its LRU.
    pub(super) fn exists_at_cut(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
    ) -> Result<bool, LocalDbError> {
        self.ensure_healthy()?;
        // Relaxed: diagnostic time only, and only while the read profile is armed.
        let started = self.reader.profile_timing().then(Instant::now);
        let resolved = self.core.table.get_value(ks, key, cut)?;
        if let Some(started) = started {
            self.core
                .read_resolve_ns
                .fetch_add(elapsed(started), std::sync::atomic::Ordering::Relaxed);
        }
        let Some(resolved) = resolved else {
            return Ok(false);
        };
        if !self.core.table.ks_desc(ks).need_check_index_key() {
            return Ok(true);
        }
        // Native `exists` never refills the LRU: presence is not a value read.
        Ok(self.read_value(ks, key, cut, resolved, None)?.is_some())
    }

    /// Any number of keys at one cut, fetched in pages of the value reader's
    /// bound. An invalid key fails only its own slot; a failed owner page fails
    /// the call. A resident value is answered without any owner contact, and a
    /// fetched one refills the native per-cell LRU only when `refill` says this
    /// is a live read (see [`Self::read_value`]); a caller that is not a live
    /// read passes `false`.
    ///
    /// A keyspace whose index key is a reduction of the full key is fetched the
    /// same way: the member's own key binds each slot, a member naming another
    /// full key with the same reduction answers absent, and the page costs one
    /// owner read per owner while one concurrent wave of members fits the
    /// pending-read byte credit (`max_pending_read_bytes` minus
    /// `flight_metadata_bytes`; `pending_read.rs` `member_charge`). A wave above
    /// the credit is split, so one call can issue several owner reads per owner
    /// (see [`Self::get_many_with`]). A failed owner page
    /// there re-reads every slot through the scalar reduced read even though
    /// this is not the live read: the failure cannot be attributed to one slot,
    /// and the scalar read is what verified the full key before the page
    /// batched. A corrupt member still fails the call for every slot.
    ///
    /// Every key is resolved at the one sampled `cut`: a publication landing
    /// mid-call must not let different slots observe different publication
    /// points, and the batch has no per-key cut to fall back on.
    pub(super) fn get_many_at_cut<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        cut: BatchVersion,
        trace: Option<&pending_read::ReadTraceCallGuard>,
        refill: bool,
    ) -> Result<Vec<Result<Option<Bytes>, LocalDbError>>, LocalDbError> {
        self.get_many_with(ks, keys, cut, trace, refill, false)
    }

    /// The batch read of the Sui adapter at the live cut: the keys are resolved
    /// at that one cut, a resident value answers inline, and
    /// every miss is fetched in one batched owner read per owner while one
    /// concurrent wave of members fits the pending-read byte credit; a wave
    /// above it is split, so one call can issue several owner reads per owner.
    /// Native
    /// `multi_get` runs one `Db::get` per key, so a retired member is retried
    /// per slot (see [`Self::get_many_with`]).
    pub(super) fn get_many_live<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        trace: Option<&pending_read::ReadTraceCallGuard>,
    ) -> Result<Vec<Result<Option<Bytes>, LocalDbError>>, LocalDbError> {
        self.get_many_with(ks, keys, self.core.table.live_cut(), trace, true, true)
    }

    /// Both batch reads. `repair_retired` selects the retired-member contract of
    /// a failed owner page: when set, every slot of the page is re-read through
    /// the scalar path, which re-resolves its key exactly once, because the
    /// batched fetch cannot attribute the failure to one slot. When clear, the
    /// failed page fails the call for a keyspace whose index key is the full key.
    /// A reduced-index page always takes the scalar path on a retired member:
    /// that read's full-key check is the behaviour the page replaced.
    fn get_many_with<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        cut: BatchVersion,
        trace: Option<&pending_read::ReadTraceCallGuard>,
        refill: bool,
        repair_retired: bool,
    ) -> Result<Vec<Result<Option<Bytes>, LocalDbError>>, LocalDbError> {
        /// Rows one `ValueReader::read_many` call may hold.
        const PAGE_KEYS: usize = 256;
        if let Some(trace) = trace {
            trace.event("index_resolution_started");
        }
        self.ensure_healthy()?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let table = &self.core.table;
        let descriptor = table.ks_desc(ks);
        // Only a refilling read of a keyspace with a value cache pays for the
        // stamp read.
        let track_epoch = refill && descriptor.value_cache_size().is_some();
        let mut results = Vec::with_capacity(keys.len());
        // Relaxed: page diagnostic time only, and only while the read profile is
        // armed; one relaxed load per page otherwise.
        let timing = self.reader.profile_timing();
        for page in keys.chunks(PAGE_KEYS) {
            let resolve_started = timing.then(Instant::now);
            // Allocated on the first position of the page: a page answered
            // entirely from resident values and empty cells touches no owner,
            // and pre-sizing these vectors would allocate for nothing.
            let mut rows: Vec<(Bytes, VersionPosition)> = Vec::new();
            // Parallel to `rows`: the cell stamp read before each resolution.
            let mut epochs: Vec<Option<u64>> = Vec::new();
            let mut slots: Vec<usize> = Vec::new();
            for key in page {
                let key = key.as_ref();
                // Before the resolution: a write that reaches the cell between
                // this stamp and the refill must invalidate the refill.
                let epoch = track_epoch.then(|| table.value_epoch(ks, key));
                match table.get_value(ks, key, cut) {
                    Ok(Some(ResolvedValue::Resident { full_key, value })) => {
                        results.push(Ok((!descriptor.need_check_index_key()
                            || full_key.as_ref() == key)
                            .then_some(value)));
                    }
                    Ok(Some(ResolvedValue::Position(position))) => {
                        if rows.is_empty() {
                            rows.reserve(page.len());
                            epochs.reserve(page.len());
                            slots.reserve(page.len());
                        }
                        slots.push(results.len());
                        rows.push((
                            Bytes::copy_from_slice(descriptor.reduce_key(key).as_ref()),
                            position,
                        ));
                        epochs.push(epoch);
                        results.push(Ok(None));
                    }
                    Ok(None) => results.push(Ok(None)),
                    Err(error) => results.push(Err(error)),
                }
            }
            if let Some(started) = resolve_started {
                self.core
                    .read_resolve_ns
                    .fetch_add(elapsed(started), std::sync::atomic::Ordering::Relaxed);
            }
            if rows.is_empty() {
                continue;
            }
            if let Some(trace) = trace {
                trace.event("value_fetch_started");
            }
            let fetch_started = timing.then(Instant::now);
            let fetched = if descriptor.need_check_index_key() {
                // A reduced index entry is shared by every full key with the same
                // reduction, so the batch must return the member's own key: only
                // that key binds the value, exactly as the scalar read does.
                self.reader.read_many_entries(ks, &rows).map(|entries| {
                    for ((slot, (reduced, _position)), (epoch, entry)) in slots
                        .iter()
                        .copied()
                        .zip(&rows)
                        .zip(epochs.iter().copied().zip(entries))
                    {
                        let Some((full_key, value)) = entry else {
                            results[slot] = Ok(None);
                            continue;
                        };
                        if full_key.as_ref() != keys[slot].as_ref() {
                            // The member names another full key that shares this
                            // reduction: this key is absent.
                            results[slot] = Ok(None);
                            continue;
                        }
                        if let Some(epoch) = epoch {
                            table.refill_value(
                                ks,
                                reduced.clone(),
                                full_key,
                                value.clone(),
                                epoch,
                            );
                        }
                        results[slot] = Ok(Some(value));
                    }
                })
            } else {
                self.reader.read_many(ks, &rows).map(|values| {
                    for ((slot, (reduced, _position)), (epoch, value)) in slots
                        .iter()
                        .copied()
                        .zip(&rows)
                        .zip(epochs.iter().copied().zip(values))
                    {
                        if let Some(value) = &value
                            && let Some(epoch) = epoch
                        {
                            table.refill_value(
                                ks,
                                reduced.clone(),
                                Bytes::copy_from_slice(keys[slot].as_ref()),
                                value.clone(),
                                epoch,
                            );
                        }
                        results[slot] = Ok(value);
                    }
                })
            };
            // A retired owner file is the one failure the index can repair. The
            // batched fetch cannot say which slot held the retired member, so
            // the page falls back to the scalar read for this page: that read
            // re-resolves its key exactly once and answers per slot, like native
            // `Db::get`. A reduced page always takes this path, because the
            // scalar read is what verified the full key before this path
            // batched, and its results must not change. The strict batch of a
            // keyspace whose index key is the full key keeps its contract (a
            // failed page fails the call).
            let fetched = match fetched {
                Err(error)
                    if (repair_retired || descriptor.need_check_index_key())
                        && pending_read::member_read_is_retired(&error) =>
                {
                    for ((slot, (_, position)), epoch) in slots
                        .iter()
                        .copied()
                        .zip(&rows)
                        .zip(epochs.iter().copied())
                    {
                        results[slot] = self.read_value(
                            ks,
                            keys[slot].as_ref(),
                            cut,
                            ResolvedValue::Position(*position),
                            epoch,
                        );
                    }
                    Ok(())
                }
                other => other,
            };
            if let Some(started) = fetch_started {
                self.core
                    .value_read_ns
                    .fetch_add(elapsed(started), std::sync::atomic::Ordering::Relaxed);
            }
            fetched?;
        }
        self.ensure_healthy()?;
        Ok(results)
    }

    /// The live read: a scalar lookup at the live cut (the publication
    /// watermark in `global_prefix` visibility, every inserted entry behind the
    /// batch fence in `native`), which may fill the native per-cell LRU from the
    /// member it fetched.
    pub fn get(&mut self, ks: KeySpace, key: &[u8]) -> Result<Option<Bytes>, LocalDbError> {
        self.get_at_cut(ks, key, self.core.table.live_cut(), true)
    }

    /// The scalar read with its two stage clocks. Benchmark callers must keep
    /// these samples separate from ordinary gets. A resident value reports its
    /// index time only: it fetched nothing.
    pub fn get_profiled(
        &mut self,
        ks: KeySpace,
        key: &[u8],
    ) -> Result<(Option<Bytes>, RemoteReadProfile), LocalDbError> {
        self.ensure_healthy()?;
        let cut = self.core.table.live_cut();
        let epoch = self
            .core
            .table
            .ks_desc(ks)
            .value_cache_size()
            .is_some()
            .then(|| self.core.table.value_epoch(ks, key));
        let started = Instant::now();
        let resolved = self.core.table.get_value(ks, key, cut)?;
        let index_ns = elapsed(started);
        let hits = self.reader.cache_hits();
        let started = Instant::now();
        let remote = matches!(resolved, Some(ResolvedValue::Position(_)));
        let value = match resolved {
            Some(resolved) => self.read_value(ks, key, cut, resolved, epoch)?,
            None => None,
        };
        self.ensure_healthy()?;
        let profile = RemoteReadProfile {
            index_ns,
            wait_ns: elapsed(started),
            cache_hits: self.reader.cache_hits() - hits,
            cache_misses: u64::from(remote).saturating_sub(self.reader.cache_hits() - hits),
            ..RemoteReadProfile::default()
        };
        Ok((value, profile))
    }

    pub fn get_many(
        &mut self,
        ks: KeySpace,
        keys: &[Vec<u8>],
    ) -> Result<Vec<Option<Bytes>>, LocalDbError> {
        self.get_many_at_cut(ks, keys, self.core.table.live_cut(), None, true)?
            .into_iter()
            .collect()
    }

    pub fn exists(&mut self, ks: KeySpace, key: &[u8]) -> Result<bool, LocalDbError> {
        self.exists_at_cut(ks, key, self.core.table.live_cut())
    }

    /// A read view of everything acknowledged so far (native `DbCheckpoint`):
    /// the publication cut after a drain, latched so no flush promotes past it.
    pub fn checkpoint(&mut self) -> Result<ReadCheckpoint, LocalDbError> {
        self.drain()?;
        let (cut, latch) = self.core.table.pin_checkpoint();
        Ok(ReadCheckpoint {
            database: self.core.config.storage.database,
            epoch: self.core.epoch,
            cut,
            _latch: latch,
        })
    }

    pub fn get_at(
        &mut self,
        ks: KeySpace,
        key: &[u8],
        checkpoint: &ReadCheckpoint,
    ) -> Result<Option<Bytes>, LocalDbError> {
        if checkpoint.database != self.core.config.storage.database {
            return Err(LocalDbError::new("checkpoint belongs to another database"));
        }
        // The latch pins the table of the open that took the view: after a
        // reopen it pins nothing here, and the cut names old-epoch versions.
        if checkpoint.epoch != self.core.epoch {
            return Err(LocalDbError::new(
                "checkpoint belongs to an earlier open of this database",
            ));
        }
        // A checkpoint read never refills the native per-cell LRU: it may see a
        // value older than the live one, and seeding the LRU with it would serve
        // that value to a later live read (native `DbCheckpoint::get` makes the
        // same choice). The hold keeps a held cut's owner files, so a reclaimed
        // frame is not the normal answer here.
        self.get_at_cut(ks, key, checkpoint.cut, false)
    }

    /// One native snapshot pass: flushes the cells that are stale by value-byte
    /// distance and stores one control region when the flush frontier advanced.
    /// The pass outcome ([`StoredSnapshot`]) is crate-internal; callers outside
    /// the crate only need to know the pass succeeded.
    pub fn flush_index(&self) -> Result<(), LocalDbError> {
        self.core.flush_index().map(|_| ())
    }
    pub fn pipeline_stats(&self) -> PipelineStats {
        self.core.pipeline_stats()
    }
    pub fn recovery_stats(&self) -> RecoveryStats {
        self.core.stats.recovery()
    }
    /// Durable-cut progress of this epoch; `enabled` is false when untracked.
    pub fn durable_cut_stats(&self) -> DurableCutStats {
        self.core.durable_cut_stats()
    }
    pub fn authority_write_stats(&self) -> AuthorityWriteStats {
        self.core.authority_write_stats()
    }
    /// Arm fresh bounded append and checkpoint profiles after warm-up.
    /// Finish any pre-existing checkpoint before resetting the phase counters.
    pub fn arm_write_profile(&self, limit: usize) -> Result<(), LocalDbError> {
        self.core.arm_write_profile(limit)
    }
    /// Capture partial opt-in append profiles after all admitted writes have drained.
    /// With a zero limit, this returns without issuing any diagnostic RPC.
    pub fn finish_write_profile(&self) -> Result<(), LocalDbError> {
        self.core.finish_write_profile()
    }
    pub fn shutdown_stats(&self) -> ShutdownStats {
        self.core.stats.shutdown()
    }
    pub fn read_cache_stats(&self) -> ReadCacheStats {
        self.core.read_cache.stats()
    }
    /// Per-shard load of the coordinator read cache.
    pub fn read_cache_shard_stats(&self) -> ReadCacheShardStats {
        self.core.read_cache.shard_stats()
    }
    pub fn per_keyspace_read_cache_stats(
        &self,
    ) -> [PerKeyspaceReadCacheStats; KEYSPACE_COUNTER_COUNT] {
        self.core.read_cache.per_keyspace_stats()
    }
    /// Enable private Sui checkpoint cache policy using live shape names.
    pub(super) fn configure_sui_read_cache(&mut self) {
        let policy = ReadCachePolicy::for_sui_shape(&self.core.shape);
        self.core.read_cache.configure_policy(policy);
    }

    /// Discard derivative cache contents without changing index/WAL state.
    pub fn clear_read_cache(&mut self) {
        self.core.read_cache.clear();
    }

    /// Outside measured operations: drain first so all node clocks cover a
    /// complete interval. Node sums can overlap and are not elapsed wall time.
    /// # Errors
    /// Returns pending-write, connection or remote diagnostic errors.
    pub fn connection_profiles(
        &mut self,
        enabled: bool,
        reset: bool,
    ) -> Result<Vec<(u32, super::tcp::ConnectionProfile)>, LocalDbError> {
        self.ensure_healthy()?;
        self.core.reads.ensure_idle()?;
        self.drain()?;
        let read_profiles = self.core.reads.profiles(enabled, reset)?;
        self.core
            .clients
            .iter()
            .zip(&self.core.config.endpoints)
            .zip(read_profiles)
            .map(|((client, endpoint), reads)| {
                let mut profile =
                    client.control(move |client| client.connection_profile(enabled, reset))?;
                profile.add(reads);
                Ok((endpoint.partition, profile))
            })
            .collect()
    }

    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    /// # Errors
    /// Returns pending-write, connection or remote Linux evidence errors.
    pub fn read_evidence_for_benchmark(
        &mut self,
        evict: bool,
    ) -> Result<Vec<(u32, crate::read_probe::ReadEvidence)>, LocalDbError> {
        self.ensure_healthy()?;
        self.core.reads.ensure_idle()?;
        self.drain()?;
        if evict {
            self.clear_read_cache();
        }
        let epoch = self.core.epoch;
        self.core
            .clients
            .iter()
            .zip(&self.core.config.endpoints)
            .map(|(client, endpoint)| {
                client
                    .control(move |client| client.read_evidence_for_benchmark(epoch, evict))
                    .map(|p| (endpoint.partition, p))
            })
            .collect()
    }

    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    /// Collect each storage process outside timed operations, without eviction.
    /// # Errors
    /// Returns pending-read, write, authenticated transport or accounting errors.
    pub fn process_resources_for_benchmark(
        &mut self,
    ) -> Result<Vec<(u32, crate::read_probe::ProcessResources)>, LocalDbError> {
        self.ensure_healthy()?;
        self.core.reads.ensure_idle()?;
        self.drain()?;
        let epoch = self.core.epoch;
        self.core
            .clients
            .iter()
            .zip(&self.core.config.endpoints)
            .map(|(client, endpoint)| {
                client
                    .control(move |client| client.process_resources_for_benchmark(epoch))
                    .map(|resources| (endpoint.partition, resources))
            })
            .collect()
    }

    pub fn stats(&self) -> LocalDbStats {
        self.core.database_stats()
    }
    pub fn storage_stats(&self) -> Result<PartitionStats, LocalDbError> {
        let mut total = PartitionStats::default();
        for owner in self.owner_storage_stats() {
            let (_, stats) = owner?;
            total.appended_groups += stats.appended_groups;
            total.persistence_barriers += stats.persistence_barriers;
            total.namespace_syncs += stats.namespace_syncs;
            total.inventory_witnesses += stats.inventory_witnesses;
            total.live_frontier_file_syncs += stats.live_frontier_file_syncs;
            total.live_frontier_namespace_syncs += stats.live_frontier_namespace_syncs;
            total.wal_file_syncs += stats.wal_file_syncs;
            total.live_frontier_requests += stats.live_frontier_requests;
            total.live_frontier_installs += stats.live_frontier_installs;
            total.live_frontier_bytes += stats.live_frontier_bytes;
            total.live_frontier_deferred += stats.live_frontier_deferred;
            total.read_persist_requests += stats.read_persist_requests;
            total.cold_grant_syncs += stats.cold_grant_syncs;
            total.registered_records += stats.registered_records;
            total.reference_metadata_bytes += stats.reference_metadata_bytes;
        }
        Ok(total)
    }

    /// Owner persistence counters of each owner, in endpoint order.
    pub fn storage_stats_by_partition(&self) -> Result<Vec<(u32, PartitionStats)>, LocalDbError> {
        self.owner_storage_stats().collect()
    }

    fn owner_storage_stats(
        &self,
    ) -> impl Iterator<Item = Result<(u32, PartitionStats), LocalDbError>> + '_ {
        self.core
            .config
            .endpoints
            .iter()
            .zip(&self.core.clients)
            .map(|(endpoint, client)| Ok((endpoint.partition, receive(client.stats()?)?)))
    }
    pub fn shutdown(&self) -> Result<(), LocalDbError> {
        // Renewals run through the Seal; see `close_engine`.
        self.close_engine(|core| core.shutdown())
    }
}

impl Drop for RemoteDatabase {
    fn drop(&mut self) {
        let _ = self.shutdown();
        // The clients that hand queues over live in `core`, which drops after
        // this function, so the reaper stops on its flag rather than on a
        // closed channel. A queue already received is drained first.
        self.resume_reaper.finish();
    }
}

fn persist_manifest(
    path: &Path,
    manifest: &AuthorityManifest,
    category: CoordinatorIoCategory,
) -> Result<FileIo, LocalDbError> {
    coordinator_io::install_counted(
        path,
        MANIFEST,
        &encode_metadata(manifest).map_err(LocalDbError::component)?,
        category,
    )
    .map_err(LocalDbError::component)
}
fn elapsed(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// Bound independent endpoint operations by the available CPU parallelism.
/// Scoped ownership joins every started operation on errors/panics.
fn endpoint_map<T: Send, R: Send>(
    items: &mut [T],
    operation: impl Fn(usize, &mut T) -> Result<R, LocalDbError> + Sync,
) -> Result<Vec<R>, LocalDbError> {
    let mut output = Vec::with_capacity(items.len());
    let parallelism = crate::parallelism::available();
    for (wave, chunk) in items.chunks_mut(parallelism).enumerate() {
        let results = thread::scope(|scope| {
            let operation = &operation;
            let mut handles = Vec::with_capacity(chunk.len());
            let mut results = Vec::with_capacity(chunk.len());
            for (slot, item) in chunk.iter_mut().enumerate() {
                match thread::Builder::new()
                    .spawn_scoped(scope, move || operation(wave * parallelism + slot, item))
                {
                    Ok(handle) => {
                        handles.push(handle);
                        results.push(None);
                    }
                    Err(error) => {
                        results.push(Some(Err(LocalDbError::component(error))));
                        break;
                    }
                }
            }
            for (slot, handle) in handles.into_iter().enumerate() {
                results[slot] = Some(
                    handle
                        .join()
                        .unwrap_or_else(|_| Err(LocalDbError::new("endpoint worker panicked"))),
                );
            }
            results
        });
        // Consume errors only after all threads in this wave have joined.
        for result in results.into_iter().flatten() {
            output.push(result?);
        }
    }
    Ok(output)
}

type Reply<T> = mpsc::SyncSender<Result<T, LocalDbError>>;
fn capture_write_profile(
    shared: &Mutex<WriteProfileSnapshot>,
    profile: super::tcp::ConnectionProfile,
) {
    let mut snapshot = shared.lock();
    snapshot.profile.add(profile);
    snapshot.captured_connections += 1;
}
fn record_write_profile_error(shared: &Mutex<WriteProfileSnapshot>, activation: bool) {
    let mut snapshot = shared.lock();
    if activation {
        snapshot.profile_activation_errors += 1;
    } else {
        snapshot.profile_capture_errors += 1;
    }
}
type Pending<T> = mpsc::Receiver<Result<T, LocalDbError>>;
/// The owner drain lanes of one database: one control handle per owner worker,
/// in dense stream order. The snapshot pass drains through it, once per real
/// store, so it never competes with the append path for a lock.
#[derive(Clone)]
pub(crate) struct StreamControls {
    handles: Vec<(u32, ControlHandle)>,
}

impl StreamControls {
    fn new(handles: Vec<(u32, ControlHandle)>) -> Self {
        Self { handles }
    }

    /// Drains every owner stream to `target` and waits for each acknowledgement.
    /// Owners are drained one after the other: a store is cold and the slowest
    /// owner bounds it either way.
    pub(crate) fn drain_to(&self, target: BatchVersion) -> Result<(), LocalDbError> {
        for (partition, handle) in &self.handles {
            handle.drain_to(target).map_err(|error| {
                LocalDbError::new(format!("drain owner {partition} to {target:?}: {error}"))
            })?;
        }
        Ok(())
    }
}

enum Command {
    QueueReady,
    Stats(Reply<PartitionStats>),
    Seal(u64, Reply<()>),
    ArmProfile(usize, Reply<()>),
    OwnerTimelineArm(usize, Reply<()>),
    FinishProfile(Reply<()>),
    Control(Box<dyn FnOnce(&mut Client) + Send>),
    DrainTo(BatchVersion, Reply<()>),
}

/// Append groups exist only inside their owner worker. The control channel
/// carries Command, which cannot carry a batch or a per-write reply channel.
/// A group is nonempty and all its batches share one fencing generation.
enum WorkerItem {
    Append(Vec<CompleteBatch>, GroupCompletion),
    Control(Command),
}
fn trace_worker_dequeue(timeline: &WriteTimeline, partition: u32, command: &WorkerItem) {
    let WorkerItem::Append(batches, _) = command else {
        return;
    };
    timeline.wait_leave(WriteWait::OwnerEnqueueToDequeue, batches.len());
    if timeline.enabled() {
        for batch in batches {
            timeline.batch_event(
                batch.version(),
                WriteTimelineStage::WorkerDequeued,
                Some(partition),
                None,
            );
        }
    }
}
#[derive(Clone)]
struct ControlHandle {
    #[cfg(feature = "experimental-fabric")]
    client: Arc<Mutex<Client>>,
    sender: std::sync::Weak<OwnerSender>,
    worker_wake: std::sync::Weak<std::os::fd::OwnedFd>,
}
impl ControlHandle {
    /// The owner worker's thread token, bound when its thread started.
    fn worker_thread(&self) -> Option<std::thread::Thread> {
        self.sender
            .upgrade()
            .and_then(|sender| sender.worker_thread())
    }

    /// The owner worker wake eventfd, if the worker still owns it.
    fn worker_wake_handle(&self) -> std::sync::Weak<std::os::fd::OwnedFd> {
        self.worker_wake.clone()
    }

    fn wake_worker(&self) -> Result<(), LocalDbError> {
        let fd = self
            .worker_wake
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?;
        signal_worker_wake(&fd)
    }

    /// Freezes this owner worker's allocation view at `target` and waits for its
    /// acknowledgement. A worker that already failed drops the acknowledgement,
    /// which surfaces as an error instead of covering a queue that never drained.
    fn drain_to(&self, target: BatchVersion) -> Result<(), LocalDbError> {
        let (reply, pending) = mpsc::sync_channel(1);
        self.sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(Command::DrainTo(target, reply))?;
        self.wake_worker()?;
        receive(pending)
    }

    fn owner_timeline_arm(&self, limit: usize) -> Result<(), LocalDbError> {
        let (reply, pending) = mpsc::sync_channel(1);
        self.sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(Command::OwnerTimelineArm(limit, reply))?;
        self.wake_worker()?;
        receive(pending)
    }
    fn control<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Client) -> Result<T, super::tcp::TcpError> + Send + 'static,
    ) -> Result<T, LocalDbError> {
        let (reply, pending) = mpsc::sync_channel(1);
        let command = Command::Control(Box::new(move |client| {
            let _ = reply.send(operation(client).map_err(LocalDbError::component));
        }));
        self.sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(command)?;
        self.wake_worker()?;
        receive(pending)
    }
    fn control_until<T: Send + 'static>(
        &self,
        deadline: Instant,
        operation: impl FnOnce(&mut Client) -> Result<T, super::tcp::TcpError> + Send + 'static,
    ) -> Result<T, LocalDbError> {
        let (reply, pending) = mpsc::sync_channel(1);
        let command = Command::Control(Box::new(move |client| {
            if Instant::now() < deadline {
                let _ = reply.send(operation(client).map_err(LocalDbError::component));
            }
        }));
        let sender = self
            .sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?;
        sender.send_until(command, deadline)?;
        self.wake_worker()?;
        pending
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| LocalDbError::new("owner timeline control deadline expired"))?
    }
}
/// One caller group of a sealed frame. The type is the one the slot ring
/// stores; the alias keeps the worker's signatures readable.
type LeasedMembers = crate::distributed::tcp::LeasedMembers;
/// A submitted frame's reserved slots in its owner's publication inbox, keyed
/// by frame id and kept in submission order beside `LeasedMembers`.
type LeasedPermits = VecDeque<(u64, write_core::completion::PublicationPermit)>;

/// Releases leased receipts to their callers in frame order. Each released
/// frame is one harvested completion: its receipts enter W3
/// (`HarvestToDurable`) here and leave it in `WriteCore::on_durable`, which
/// runs on this worker inside `reply.send`, so the handoff never needs a hint.
///
/// The frame's publication permit and its caller groups are consumed in the
/// same prefix order, so a permit authorises exactly the frame at the release
/// frontier. The hand-off is therefore never refused: the inbox bound was
/// applied before the seal.
fn release_leased_replies(
    released: &mut Vec<(u64, Vec<DurableBatch>)>,
    members: Vec<(u64, LeasedMembers)>,
    permits: &mut LeasedPermits,
    write_timeline: &WriteTimeline,
) -> Result<(), super::tcp::TcpError> {
    let mut members = members.into_iter().peekable();
    for (id, receipts) in released.drain(..) {
        // Exported groups name their frame. A direct client's earlier release
        // (a warmup before this worker) left entries for frames this walk does
        // not own, so skip those instead of mispairing them.
        while members.peek().is_some_and(|(exported, _)| *exported != id) {
            members.next();
        }
        let Some((_, mut frame_members)) = members.next() else {
            return Err(std::io::Error::other(
                "leased release exported no caller groups for a frame",
            )
            .into());
        };
        if frame_members.iter().map(|(_, len, _)| len).sum::<usize>() != receipts.len() {
            return Err(std::io::Error::other(
                "leased release exported the wrong caller groups for a frame",
            )
            .into());
        }
        let Some((permit_id, mut permit)) = permits.pop_front() else {
            return Err(
                std::io::Error::other("leased publication permit release order differs").into(),
            );
        };
        if permit_id != id {
            return Err(std::io::Error::other(
                "leased publication permit belongs to another frame",
            )
            .into());
        }
        write_timeline.wait_enter(WriteWait::HarvestToDurable, receipts.len());
        write_timeline.wait_wake(WriteWait::HarvestToDurable, true);
        if frame_members.len() == 1 {
            if let Some((_, _, reply)) = frame_members.pop() {
                hand_off(reply, receipts, &mut permit)?;
            }
        } else {
            let mut receipts = receipts.into_iter();
            for (_, len, reply) in frame_members {
                hand_off(reply, receipts.by_ref().take(len).collect(), &mut permit)?;
            }
        }
    }
    // Exported groups above this walk's ids are left for the shutdown drain:
    // they belong to frames released by a direct client, not to this worker.
    Ok(())
}

/// Hands one group's receipts to publication. The frame reserved one inbox
/// slot per member message before it was sealed, so this hand-off cannot be
/// refused; a refusal means the permit accounting and the channel disagree,
/// and the stream fail-stops instead of retaining receipts for a frame that is
/// already durable.
fn hand_off(
    reply: GroupCompletion,
    receipts: Vec<DurableBatch>,
    permit: &mut write_core::completion::PublicationPermit,
) -> Result<(), super::tcp::TcpError> {
    if !permit.consume() {
        return Err(
            std::io::Error::other("publication permit exhausted before the hand-off").into(),
        );
    }
    match reply.send(Ok(receipts)) {
        Ok(
            write_core::publisher_actor::Offered::Accepted
            | write_core::publisher_actor::Offered::Discarded,
        ) => Ok(()),
        Ok(write_core::publisher_actor::Offered::Retained(receipts)) => {
            Err(std::io::Error::other(format!(
                "publication inbox refused a reserved hand-off of {} receipts",
                receipts.len()
            ))
            .into())
        }
        Err(error) => Err(std::io::Error::other(error.message()).into()),
    }
}

/// Settles the leased route before a worker-initiated control exchange (the
/// write-profile arm and capture): drains the frames in flight and the pending
/// adoption, then releases their receipts in frame order. Commands use
/// `prepare_leased_command` for the same step.
fn settle_leased_for_control(
    client: &mut Client,
    released: &mut Vec<(u64, Vec<DurableBatch>)>,
    permits: &mut LeasedPermits,
    write_timeline: &WriteTimeline,
) -> Result<(), super::tcp::TcpError> {
    if !client.live_nvme_configured() {
        return Ok(());
    }
    client.wait_leased_control(released, Some(write_timeline))?;
    let members = client.take_released_members();
    release_leased_replies(released, members, permits, write_timeline)
}

/// The first unresolved leased version of one owner: the oldest frame in
/// flight, else the frame deferred before submission. A transport failure
/// leaves the outcome of every such frame unknown, so a failure record names
/// this version as its uncertain version.
fn first_unresolved_leased(
    client: &Client,
    deferred: Option<&LeasedMembers>,
) -> Option<BatchVersion> {
    client
        .leased_first_unresolved()
        .or_else(|| deferred.and_then(|members| members.first().map(|(version, _, _)| *version)))
}

fn signal_worker_wake(fd: &std::os::fd::OwnedFd) -> Result<(), LocalDbError> {
    use std::os::fd::AsRawFd;
    let value = 1u64;
    // SAFETY: value has eight readable bytes. The borrowed OwnedFd stays open.
    let result = unsafe { libc::write(fd.as_raw_fd(), (&value as *const u64).cast(), 8) };
    if result < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::WouldBlock {
            return Err(LocalDbError::new(format!(
                "worker wake failed after command admission: {error}"
            )));
        }
    }
    Ok(())
}

struct ClientWorker {
    client: Arc<Mutex<Client>>,
    sender: Option<Arc<OwnerSender>>,
    /// The worker owns this fd. Command senders and CQEs add to its counter.
    /// The worker reads it after poll; drop closes it after the queue stops.
    worker_wake: Arc<std::os::fd::OwnedFd>,
    thread: Mutex<Option<JoinHandle<()>>>,
    queue: Arc<OwnerQueue>,
    accounting: Arc<WorkerAccounting>,
    #[cfg(test)]
    failure: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
    #[cfg(test)]
    partition: u32,
    #[cfg(test)]
    test_completion: Option<Arc<write_core::test_completion::TestCompletion>>,
    #[cfg(test)]
    allocation: Arc<super::hybrid::loader::AllocationView>,
}
#[cfg(test)]
type SubmitAction = Box<dyn FnOnce() + Send>;
#[cfg(test)]
type SubmitActionCell = Arc<Mutex<Option<SubmitAction>>>;

/// Test-only one-shot action the worker runs inside its frame-submission block,
/// after the top-of-turn drain and before the pre-submit re-drain. A test arms
/// it to make a group READY exactly in the window that re-drain exists for; an
/// unarmed seam is one uncontended lock per submitting turn.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct SubmitSeam(SubmitActionCell);

#[cfg(test)]
impl SubmitSeam {
    pub(crate) fn arm(&self, action: impl FnOnce() + Send + 'static) {
        *self.0.lock() = Some(Box::new(action));
    }

    /// Take the armed action, so it runs in exactly one submitting turn.
    pub(crate) fn take(&self) -> Option<SubmitAction> {
        self.0.lock().take()
    }
}

struct WorkerDiagnostics {
    timeout: Duration,
    write_profile_limit: usize,
    write_profile: Arc<Mutex<WriteProfileSnapshot>>,
    write_timeline: Arc<WriteTimeline>,
    first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
    partition: u32,
    policy: WorkerPolicy,
    /// Test-only seam inside the frame-submission block: see [`SubmitSeam`].
    #[cfg(test)]
    before_submit: Option<SubmitSeam>,
}
impl ClientWorker {
    /// Test handle on this worker's allocation view (the stream fronts the next
    /// snapshot would store).
    #[cfg(test)]
    pub(crate) fn allocation_fronts(&self) -> Vec<StreamFront> {
        self.allocation.fronts()
    }
    fn control_handle(&self) -> ControlHandle {
        ControlHandle {
            #[cfg(feature = "experimental-fabric")]
            client: self.client.clone(),
            sender: self.sender.as_ref().map(Arc::downgrade).unwrap_or_default(),
            worker_wake: Arc::downgrade(&self.worker_wake),
        }
    }

    fn control<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Client) -> Result<T, super::tcp::TcpError> + Send + 'static,
    ) -> Result<T, LocalDbError> {
        self.control_handle().control(operation)
    }

    fn send(&self, command: Command) -> Result<(), LocalDbError> {
        self.sender
            .as_ref()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(command)?;
        signal_worker_wake(&self.worker_wake)?;
        Ok(())
    }
    #[cfg(test)]
    fn enqueue_batch(&self, batch: CompleteBatch) -> Result<(), LocalDbError> {
        if self.failure.load(std::sync::atomic::Ordering::Acquire) {
            return Err(LocalDbError::unknown(
                batch.version(),
                failure_context(
                    &self.first_failure,
                    "TCP worker stopped before queue admission",
                ),
            ));
        }
        let sequence = batch.version().sequence;
        let (owner_sequence, _) = self.queue.reserve(|| sequence);
        if self.queue.ready(owner_sequence, sequence, batch, false) {
            let sender = self
                .sender
                .as_ref()
                .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?;
            match sender.try_send(Command::QueueReady) {
                Ok(()) | Err(mpsc::TrySendError::Full(_)) => {}
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    return Err(LocalDbError::new("TCP worker lost queue wake"));
                }
            }
            signal_worker_wake(&self.worker_wake)?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn enqueue(
        &self,
        epoch: u64,
        batches: Vec<CompleteBatch>,
    ) -> Result<Pending<Vec<DurableBatch>>, LocalDbError> {
        if self.failure.load(std::sync::atomic::Ordering::Acquire) {
            return Err(LocalDbError::new(failure_context(
                &self.first_failure,
                "TCP worker stopped",
            )));
        }
        let completion = self
            .test_completion
            .as_ref()
            .ok_or_else(|| LocalDbError::new("test completion sink is not installed"))?;
        if batches.iter().any(|batch| batch.version().epoch != epoch) {
            return Err(LocalDbError::new("test enqueue crossed writer epochs"));
        }
        let receiver = completion.register(&batches).map_err(|error| {
            LocalDbError::new(failure_context(&self.first_failure, error.message()))
        })?;
        for batch in batches {
            if let Err(error) = self.enqueue_batch(batch) {
                record_first_failure(
                    &self.first_failure,
                    Some(self.partition),
                    error.uncertain_version,
                    "test_enqueue",
                    &error,
                );
                self.failure
                    .store(true, std::sync::atomic::Ordering::Release);
                completion.failed(self.partition, &[], LocalDbError::new(error.message()));
                return Err(error);
            }
        }
        Ok(receiver)
    }
    fn stats(&self) -> Result<Pending<PartitionStats>, LocalDbError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::Stats(tx))?;
        Ok(rx)
    }
    fn arm_profile(&self, limit: usize) -> Result<(), LocalDbError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::ArmProfile(limit, tx))?;
        receive(rx)
    }
    fn finish_profile(&self) -> Result<(), LocalDbError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::FinishProfile(tx))?;
        receive(rx)
    }
    fn seal(&self, epoch: u64) -> Result<Pending<()>, LocalDbError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::Seal(epoch, tx))?;
        Ok(rx)
    }
}
impl ClientWorker {
    fn stop(&self) -> Result<(), LocalDbError> {
        if let Some(sender) = &self.sender {
            sender.close();
        }
        let worker = self.thread.lock().take();
        if let Some(worker) = worker {
            // The join handle is owned locally; no mutex or allocation-order
            // guard may remain held while the worker drains and exits.
            let result = worker
                .join()
                .map_err(|_| LocalDbError::new("TCP worker panicked during shutdown"));
            self.client.lock().clear_worker_wake();
            result?;
        }
        Ok(())
    }
}
impl Drop for ClientWorker {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
fn receive<T>(pending: Pending<T>) -> Result<T, LocalDbError> {
    pending
        .recv()
        .map_err(|_| LocalDbError::new("TCP worker lost request outcome"))?
}

#[cfg(test)]
mod sui_adapter_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod dead_wal_files_tests;
#[cfg(test)]
mod leased_tests;
#[cfg(test)]
mod live_bench_tests;

#[cfg(test)]
mod copy_durable_pass_tests;

#[cfg(test)]
mod relocation_copy_cas_tests;

#[cfg(test)]
mod relocation_tests;

#[cfg(test)]
mod pipeline_tests;
#[cfg(test)]
mod sui_timing_metrics_tests;

#[cfg(test)]
mod drop_cells_tests;
#[cfg(test)]
mod durable_cut_tests;
#[cfg(test)]
mod format_gate_tests;

#[cfg(test)]
mod admission_timeout_tests;
#[cfg(test)]
mod frame_packing_tests;
#[cfg(test)]
mod recovery_contract_tests;
#[cfg(test)]
mod seal_mode_config_tests;

#[cfg(test)]
mod spin_config_tests;
#[cfg(test)]
mod visibility_config_tests;

#[cfg(test)]
mod retained_generation_counter_tests;

#[cfg(test)]
mod retained_generation_tests;

#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod model_check_tests;
#[cfg(test)]
mod wal_replay_tests;

#[cfg(test)]
mod open_tests;

#[cfg(test)]
mod metrics_tests;

#[cfg(test)]
mod stream_bound_tests;

#[cfg(test)]
mod value_cache_tests;

#[cfg(test)]
mod reduced_key_batch_tests;

#[cfg(test)]
mod sealed_read_pin_tests;
#[cfg(test)]
mod shutdown_drain_tests;

#[cfg(test)]
mod archive_tests;
