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
use super::group::FrameBatches;
pub use super::hybrid::HybridIndexConfig;
use super::hybrid::StoredSnapshot;
use super::hybrid::loader::CutLatch;
use super::hybrid::loader::{CutSources, allocation_capacity};
use super::hybrid::position::VersionPosition;
use super::hybrid::read::{ValueReader, is_empty_value_position};
use super::hybrid::region::StreamFront;
use super::hybrid::replay::{ReplayTransport, replay_into};
use super::hybrid::table::{HybridTable, ResolvedValue};
use super::reference_directory::ReferenceDirectory;
use super::storage::{
    DurableBatch, PartitionConfig, PartitionStats, StaticInventory, WAL_REPLAY_WINDOW_BATCHES,
    encode_metadata, install_metadata, read_metadata,
};
use super::storage::{LocalDbError, LocalDbStats, LocalInventoryConfig};
use super::tcp::{
    Client, DEFAULT_ARCHIVE_QUEUE_SIZE, MAX_ARCHIVE_QUEUE_SIZE, NodeStatus, OwnerGenerationState,
    Receipts, TlsFiles,
};
use super::types::{BatchVersion, MutationVersion};
use super::write_timeline::{WriteTimeline, WriteTimelineSample, WriteTimelineStage, WriteWait};
use crate::key_shape::{KeyShape, KeySpace};
use crate::lock::DbLock;
use crate::metrics::Metrics;
use minibytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::borrow::Cow;
pub(crate) use std::collections::VecDeque;
use std::collections::{BTreeMap, HashMap};
use std::io::Write;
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
mod owner_sessions;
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
pub use durable_cut::{DurableCutStats, RecoveredCut, RecoveryReason};
mod archive_retirement;
mod fencing_generations;
pub(crate) mod file_inventory;
use fencing_generations::AuthorityGeneration;
#[cfg(test)]
use fencing_generations::GenerationState;
pub(crate) mod checkpoint_read;
pub(crate) mod pending_read;
pub use checkpoint_read::ReadCheckpoint;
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
/// Resolved settings written at the end of a successful distributed open.
const EFFECTIVE_SETTINGS_FILE: &str = "effective-settings.json";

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
/// per-frame padding at small values and matches single-host exact-length WAL
/// appends.
///
/// The config field is optional; an absent key resolves to `pack`.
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
#[derive(Clone, Debug, Serialize)]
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
    pub max_admitted_batches: usize,
    /// Unfinished batches and writes waiting for an outcome. Every owner keeps
    /// at least one write window, so with many owners the total can be above
    /// it; with few owners they split it.
    pub max_pending_batches: usize,
    /// Every write bound equals `max_pending_batches`, so a test fills the
    /// window with a few batches.
    #[cfg(test)]
    #[serde(skip)]
    pub(crate) fixed_window: bool,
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
    /// `page_writes * max_write_bytes <= resume_retain_bytes` (two write
    /// windows, 64 MiB cap), where `max_write_bytes` is the largest frame or,
    /// for packed pages, the largest page write; else open fails: a resume
    /// window could not retain the writes this cap admits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_inflight: Option<usize>,
    /// Experiment knob: microseconds a ready group may wait at the in-flight
    /// bound for a free flight before it seals anyway. Absent or zero never
    /// adds a deadline, so the seal path keeps today's latency (default 0).
    /// A packed frame whose end lies inside an in-flight page is withheld
    /// until that page write completes; its own I/O deadline bounds that wait,
    /// and this knob does not shorten it.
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
    /// already covers every frame it admits (two write windows). On the
    /// packed native tier a ready frame ending inside an in-flight page write
    /// is withheld until that page's completion or I/O deadline, so it joins
    /// the next larger frame instead of waiting on the page overlap. `adaptive`
    /// selects the §5.5 policy: seal when the frame is full, nothing is in
    /// flight, in-flight is below the adaptive `K_target`, or the wait
    /// deadline expires. The key is always serialized, so an executed
    /// document names the mode it ran.
    #[serde(default)]
    pub leased_seal_mode: LeasedSealMode,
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
    ///
    /// A value is cached only if it fits one shard of the budget: at most about
    /// 0.92 MiB at 8 and 64 MiB, 3.68 MiB at 256 MiB and 7.36 MiB at 512 MiB,
    /// growing with the budget above that. Under the Sui policy the unprotected
    /// keyspaces get three quarters of these.
    #[serde(default = "default_read_cache_bytes")]
    pub read_cache_bytes: usize,
    /// Explicit host slice for cache ownership and bounded pending read buffers.
    #[serde(default = "default_read_memory_allowance_bytes")]
    pub read_memory_allowance_bytes: usize,
    /// Cached subsystem grants per owner (default 32). One owner-wide table
    /// serves every direct read; only the grant metadata is evicted LRU beyond
    /// this bound.
    #[serde(default = "default_read_grants_per_owner")]
    pub read_grants_per_owner: usize,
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
    /// Physical frame layout of the leased owner-WAL stream. An explicit value
    /// wins. An absent key resolves to `pack`, whose exact-length frames match
    /// the single-host WAL append.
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

enum RemovedConfigKey {
    ParallelPublication,
    Named(&'static str),
}

/// The named removals of configuration keys. A present key fails at parse,
/// before the unknown-field pass can turn it into a generic error; a new
/// document never writes any of them.
fn removed_config_key(key: &str) -> Option<RemovedConfigKey> {
    match key {
        "parallel_publication" => Some(RemovedConfigKey::ParallelPublication),
        "publication_defer_finalize" => Some(RemovedConfigKey::Named(
            "remote_db.publication_defer_finalize was removed: publication finalizes inline; remove the key",
        )),
        "publication_combine_budget_us" => Some(RemovedConfigKey::Named(
            "remote_db.publication_combine_budget_us was removed: publication has no combine budget; remove the key",
        )),
        "visibility" => Some(RemovedConfigKey::Named(
            "remote_db.visibility was removed from the main line; the only visibility is native. Remove the key. The stronger contract is on feat/nvmeof-extras.",
        )),
        "recovery" => Some(RemovedConfigKey::Named(
            "remote_db.recovery was removed from the main line; the only recovery contract is native. Remove the key. The stronger contract is on feat/nvmeof-extras.",
        )),
        "durable_cut" => Some(RemovedConfigKey::Named(
            "remote_db.durable_cut was removed: owners sync per finished fragment, before each control-region store and on flush, as single-node; remove the key",
        )),
        "read_lanes" => Some(RemovedConfigKey::Named(
            "remote_db.read_lanes was removed: every calling thread reads directly on its own ring; remove the key",
        )),
        "read_grants_per_lane" => Some(RemovedConfigKey::Named(
            "remote_db.read_grants_per_lane was removed: use read_grants_per_owner; remove the key",
        )),
        "read_pins_per_lane" => Some(RemovedConfigKey::Named(
            "remote_db.read_pins_per_lane was removed: the owner-wide live pin set is shared by every reader; remove the key",
        )),
        "max_inline_reads_per_lane" => Some(RemovedConfigKey::Named(
            "remote_db.max_inline_reads_per_lane was removed: direct reads have no inline lane limit; remove the key",
        )),
        "pin_read_lanes" => Some(RemovedConfigKey::Named(
            "remote_db.pin_read_lanes was removed: direct reads have no read-lane workers to pin; remove the key",
        )),
        _ => None,
    }
}

/// Mirror of [`RemoteDatabaseConfig`] for the serde remote derive. It exists
/// only so deserialization can check the removed keys on the raw value before
/// the unknown-field pass; the compiler requires every field to stay in step.
#[derive(Deserialize)]
#[serde(remote = "RemoteDatabaseConfig", deny_unknown_fields)]
struct RemoteDatabaseConfigDef {
    #[serde(with = "authority_lifecycle::storage_geometry")]
    storage: LocalInventoryConfig,
    endpoints: Vec<RemoteEndpoint>,
    tls: TlsFiles,
    timeout: Duration,
    #[serde(default)]
    admission_timeout: Option<Duration>,
    max_admitted_batches: usize,
    max_pending_batches: usize,
    #[cfg(test)]
    #[serde(skip)]
    fixed_window: bool,
    max_pending_bytes: usize,
    #[serde(default = "default_owner_append_occupancy")]
    owner_append_occupancy: usize,
    #[serde(default = "default_pipeline")]
    pipelined_writes: bool,
    #[serde(default = "default_leased_submit_redrain")]
    leased_submit_redrain: bool,
    #[serde(default)]
    target_inflight: Option<usize>,
    #[serde(default)]
    max_wait_us: u64,
    #[serde(default = "default_leased_min_batches_per_frame")]
    leased_min_batches_per_frame: f64,
    #[serde(default)]
    leased_seal_mode: LeasedSealMode,
    #[serde(default)]
    inbox_spin_us: u64,
    #[serde(default)]
    ack_spin_us: u64,
    #[serde(default = "default_tracker_linger_us")]
    tracker_linger_us: u64,
    #[serde(default = "default_read_cache_bytes")]
    read_cache_bytes: usize,
    #[serde(default = "default_read_memory_allowance_bytes")]
    read_memory_allowance_bytes: usize,
    #[serde(default = "default_read_grants_per_owner")]
    read_grants_per_owner: usize,
    #[serde(default)]
    cpu_dma_latency: bool,
    #[serde(default = "default_max_pending_reads")]
    max_pending_reads: usize,
    #[serde(default = "default_max_pending_read_bytes")]
    max_pending_read_bytes: usize,
    #[serde(default = "default_write_profile_limit")]
    write_profile_limit: usize,
    #[serde(default = "coordinator_lease::default_ms")]
    coordinator_lease_ms: u32,
    #[serde(default = "default_resume_transient_writes")]
    resume_transient_writes: bool,
    live_nvme: super::tcp::LiveClientConfig,
    #[serde(default)]
    frame_packing: Option<FramePacking>,
    #[serde(default)]
    index: HybridIndexConfig,
}

/// Checks removed keys while forwarding each value untouched to the derived
/// remote deserializer, so JSON integer map keys keep their on-wire conversion.
struct RemovedKeyCheckedMap<A> {
    inner: A,
}

impl<'de, A: serde::de::MapAccess<'de>> serde::de::MapAccess<'de> for RemovedKeyCheckedMap<A> {
    type Error = A::Error;

    fn next_key_seed<K>(&mut self, seed: K) -> Result<Option<K::Value>, Self::Error>
    where
        K: serde::de::DeserializeSeed<'de>,
    {
        let Some(key) = self.inner.next_key::<String>()? else {
            return Ok(None);
        };
        if let Some(removed) = removed_config_key(&key) {
            let message = match removed {
                RemovedConfigKey::ParallelPublication => {
                    let value: serde_yaml::Value = self.inner.next_value()?;
                    match value.as_bool() {
                        Some(false) => "remote_db.parallel_publication=false was removed: serial publication is gone and the parallel harvester path is the only publication; remove the key".to_owned(),
                        Some(true) => "remote_db.parallel_publication=true is redundant: parallel publication is the only path; remove the key".to_owned(),
                        None => "remote_db.parallel_publication was removed: parallel publication is the only path; remove the key".to_owned(),
                    }
                }
                RemovedConfigKey::Named(message) => {
                    let _: serde::de::IgnoredAny = self.inner.next_value()?;
                    message.to_owned()
                }
            };
            return Err(<A::Error as serde::de::Error>::custom(message));
        }
        seed.deserialize(serde::de::value::StringDeserializer::<A::Error>::new(key))
            .map(Some)
    }

    fn next_value_seed<V>(&mut self, seed: V) -> Result<V::Value, Self::Error>
    where
        V: serde::de::DeserializeSeed<'de>,
    {
        self.inner.next_value_seed(seed)
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner.size_hint()
    }
}

struct RemoteDatabaseConfigVisitor;

impl<'de> serde::de::Visitor<'de> for RemoteDatabaseConfigVisitor {
    type Value = RemoteDatabaseConfig;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a RemoteDatabaseConfig map")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        RemoteDatabaseConfigDef::deserialize(serde::de::value::MapAccessDeserializer::new(
            RemovedKeyCheckedMap { inner: map },
        ))
    }
}

impl<'de> Deserialize<'de> for RemoteDatabaseConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(RemoteDatabaseConfigVisitor)
    }
}

fn default_resume_transient_writes() -> bool {
    true
}
fn default_max_pending_reads() -> usize {
    256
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
fn default_read_cache_bytes() -> usize {
    8 * 1024 * 1024
}
fn default_read_memory_allowance_bytes() -> usize {
    512 * 1024 * 1024
}
fn default_read_grants_per_owner() -> usize {
    super::tcp::live_read::LIVE_READ_CACHE_CAPACITY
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
    /// Two read connections per owner: the dedicated pin-control session and
    /// the owner control actor's session.
    pub const READ_CONNECTIONS_PER_OWNER: usize = 2;
    /// Default number of cached subsystem grants per owner.
    pub const DEFAULT_MAX_READ_GRANTS_PER_OWNER: usize =
        super::tcp::live_read::LIVE_READ_CACHE_CAPACITY;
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
    pub fn generated_owner_connection_limit() -> Result<usize, LocalDbError> {
        let required = Self::READ_CONNECTIONS_PER_OWNER
            .checked_add(Self::NON_READ_CONNECTIONS)
            .and_then(|sessions| sessions.checked_add(1))
            .and_then(|sessions| sessions.checked_mul(2))
            .ok_or_else(|| LocalDbError::new("overlapping owner connection budget overflows"))?;
        if required > 256 {
            return Err(LocalDbError::new(format!(
                "two session sets require {required} connections, exceeding owner max_connections ceiling 256"
            )));
        }
        Ok(required)
    }

    /// The leased owner-WAL frame layout this configuration opens with. An
    /// explicit value wins; an absent key resolves to `pack`.
    #[must_use]
    pub fn effective_frame_packing(&self) -> FramePacking {
        self.frame_packing.unwrap_or(FramePacking::Pack)
    }

    /// The one owner-wide live-pin set capacity. It counts distinct WAL files,
    /// not lanes times files.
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

    /// This configuration with at least `grants` read grants per owner. An
    /// allowance sized for the configured grants must not stop a database from
    /// opening, so the value cache gives up what the added grant tables need.
    fn with_read_grants(mut self, grants: usize) -> Result<Self, LocalDbError> {
        if grants > self.read_grants_per_owner {
            self.read_grants_per_owner = grants;
            let short = self
                .read_memory_needed()?
                .saturating_sub(self.read_memory_allowance_bytes);
            if short != 0 && short <= self.read_cache_bytes {
                self.read_cache_bytes -= short;
                eprintln!(
                    "{grants} read grants per owner do not fit the read memory allowance: the value cache is {short} bytes smaller"
                );
            }
            self.validate_read_memory()?;
        }
        Ok(self)
    }

    /// Kernel ring state plus the idle block cache and return channel, both
    /// bounded by `READ_RING_RETAIN_BYTES`, per ring.
    const READ_RING_CHARGE_BYTES: usize =
        32 * 1024 + 2 * super::nvmeof::live_io::READ_RING_RETAIN_BYTES;

    /// The coordinator read memory this configuration can use.
    fn read_memory_needed(&self) -> Result<usize, LocalDbError> {
        let grant_bytes = self
            .read_grants_per_owner
            .saturating_mul(super::tcp::live_read::LIVE_READ_GRANT_METADATA_BYTES);
        let owner_pin_bytes = self
            .owner_live_pin_capacity()
            .saturating_mul(super::tcp::live_read::LIVE_READ_PIN_METADATA_BYTES);
        let owner_bytes = grant_bytes
            .checked_add(owner_pin_bytes)
            .and_then(|bytes| bytes.checked_mul(self.endpoints.len()))
            .ok_or_else(|| LocalDbError::new("read memory charge overflows"))?;
        self.max_pending_reads
            .checked_mul(Self::READ_RING_CHARGE_BYTES)
            .and_then(|bytes| bytes.checked_add(owner_bytes))
            .and_then(|bytes| bytes.checked_add(self.read_cache_bytes))
            .and_then(|bytes| bytes.checked_add(self.max_pending_read_bytes))
            .ok_or_else(|| LocalDbError::new("read memory charge overflows"))
    }

    /// Refuse a ring pool whose read memory does not fit the coordinator read
    /// memory allowance, so a high concurrency bound fails at open instead of
    /// over-committing read memory.
    fn validate_read_memory(&self) -> Result<(), LocalDbError> {
        let needed = self.read_memory_needed()?;
        if needed > self.read_memory_allowance_bytes {
            let owners = self.endpoints.len();
            let rings = self.max_pending_reads;
            let ring_bytes = Self::READ_RING_CHARGE_BYTES;
            return Err(LocalDbError::new(format!(
                "read rings exceed the coordinator read memory allowance: {rings} rings x {ring_bytes} bytes, plus {} read_grants_per_owner x {} bytes and {} owner pins x {} bytes metadata per owner over {owners} owners, {} cache and {} pending bytes, need {needed} bytes; the allowance is {} bytes; raise read_memory_allowance_bytes to at least {needed}",
                self.read_grants_per_owner,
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
                        "storage.fragment_bytes must be below 1 GiB: leased live extents are smaller",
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
                let refuse = |reason: String| {
                    Err(LocalDbError::new(format!(
                        "live queue or fragment cannot admit the configured write and recovery limits: {reason}"
                    )))
                };
                let needed = write_bytes.max(recovery_bytes).max(packed_bytes);
                if live.max_inflight_bytes < needed {
                    return refuse(format!(
                        "live_nvme.max_inflight_bytes {} is below the {needed} bytes one write or \
                         recovery read of the group and batch max_encoded_bytes takes",
                        live.max_inflight_bytes
                    ));
                }
                if !self.storage.fragment_bytes.is_multiple_of(4096)
                    || !self.storage.wal_file_bytes.is_multiple_of(4096)
                {
                    return refuse(
                        "storage.fragment_bytes and storage.wal_file_bytes must be multiples of 4096"
                            .to_owned(),
                    );
                }
                if write_frame as u64 > self.storage.fragment_bytes {
                    return refuse(format!(
                        "storage.fragment_bytes {} is below one frame of \
                         storage.group_limits.max_encoded_bytes ({write_frame} bytes)",
                        self.storage.fragment_bytes
                    ));
                }
                // Retention inequality: a resume window must retain every
                // write the cap admits at its largest size. Packed pages admit
                // page writes, not just frames, and their default cap is two.
                let packed = self.effective_frame_packing().is_pack();
                let page_writes = self.target_inflight.unwrap_or(if packed {
                    PACKED_PAGE_INFLIGHT_DEFAULT
                } else {
                    1
                });
                let max_write = if packed {
                    write_frame
                        .checked_add(2 * 4096)
                        .ok_or_else(|| LocalDbError::new("live packed write size overflow"))?
                } else {
                    write_frame
                };
                let retained = crate::distributed::tcp::LiveClientConfig::resume_retain_bytes_for(
                    live.max_inflight_bytes,
                );
                let admitted = max_write.checked_mul(page_writes);
                if admitted.is_none_or(|bytes| bytes > retained) {
                    return Err(LocalDbError::new(format!(
                        "{page_writes} x {max_write} packed write bytes exceed the {retained}-byte resume retention budget"
                    )));
                }
            }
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
            || self.max_pending_reads == 0
            || self.write_profile_limit > 65_536
            || !(pending_read::MIN_FLIGHT_BYTES..=256 * 1024 * 1024)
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
        if !(1..=256).contains(&self.read_grants_per_owner) {
            return Err(LocalDbError::new(format!(
                "read_grants_per_owner {} outside 1..=256",
                self.read_grants_per_owner
            )));
        }
        for endpoint in &self.endpoints {
            self.partition_config(1, endpoint.partition)
                .validate()
                .map_err(LocalDbError::component)?;
        }
        self.validate_read_memory()?;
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

/// R1 durable callback cursor of one stream: the next relocation scan of
/// `(partition, fencing_generation)` starts at file-aligned offset `from`.
/// Monotone across adopted cursors; never an owner replay cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct CallbackStart {
    partition: u32,
    fencing_generation: u64,
    from: u64,
}

#[derive(Clone, Debug, Default)]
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
    /// Batches above the recovered end that replay rejected.
    pub cut_discarded_batches: u64,
    /// One report per recovered epoch, including newer epochs stopped at their
    /// start because an older retained epoch ended below its recorded end.
    pub recovered_epochs: Vec<RecoveredCut>,
    /// Number of recovered epochs whose end fell below their prior recorded
    /// end (`recovered_below_last`).
    pub recovered_below_persisted_total: u64,
    /// Number of newer epochs rejected because an older retained epoch ended
    /// below its recorded end.
    pub epochs_stopped_by_older_total: u64,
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

/// The rows of one owner read of a multi-get.
struct PageRows<'a> {
    /// The key each member must name, and its position.
    rows: Vec<(&'a [u8], VersionPosition)>,
    /// The index key of each row.
    reduced_keys: Vec<Cow<'a, [u8]>>,
    /// The result each row answers.
    slots: Vec<usize>,
    /// The rows of one owner, split from a read that met its deadline.
    alone: bool,
}

impl<'a> PageRows<'a> {
    /// The rows at the indexes of `picked`, its second field.
    fn select(&self, picked: &[(usize, usize)], alone: bool) -> Self {
        Self {
            rows: picked.iter().map(|&(_, row)| self.rows[row]).collect(),
            reduced_keys: picked
                .iter()
                .map(|&(_, row)| self.reduced_keys[row].clone())
                .collect(),
            slots: picked.iter().map(|&(_, row)| self.slots[row]).collect(),
            alone,
        }
    }
}

pub struct RemoteDatabase {
    core: Arc<write_core::core::WriteCore>,
    /// Handles exposed by the declared shape after canonical reconciliation.
    keyspaces: HashMap<String, KeySpace>,
    /// The value path over the owners' read lanes; shared with the concurrent
    /// facade so a read is one fetch, one CRC check and one native decode.
    reader: Arc<ValueReader>,
    /// Coordinator lease renewers, one per owner. Dropped after
    /// `Drop::drop` stopped and joined them.
    lease: coordinator_lease::CoordinatorLease,
    /// The one DMA reaper of detached live write queues (W1), joined by
    /// `Drop::drop`.
    resume_reaper: super::tcp::ResumeReaper,
    /// The sessions of the owner counter reads, opened at the first read and
    /// dropped by the engine close.
    stats_sessions: Mutex<Option<owner_sessions::OwnerSessions<Arc<write_core::core::WriteCore>>>>,
    // The shared core joins every worker before this directory lock is dropped.
    _lock: DbLock,
}

impl RemoteDatabase {
    pub(crate) fn key_shape(&self) -> &KeyShape {
        &self.core.shape
    }

    pub(crate) fn exposed_keyspaces(&self) -> &HashMap<String, KeySpace> {
        &self.keyspaces
    }

    pub fn live_nvmeof_stats(&self) -> Option<super::nvmeof::live_metrics::LiveNvmeStats> {
        self.core
            .live_metrics
            .as_ref()
            .map(|metrics| metrics.snapshot())
    }

    /// Summed byte tail of the serving owner streams, the snapshot cadence
    /// current position.
    pub(crate) fn owner_stream_tail_bytes(&self) -> u64 {
        self.core.table.owner_stream_tail_bytes()
    }

    /// Whether a relocation pass is running, which turns off the snapshot
    /// thread's byte trigger (native `Db::relocation_running`). `Acquire`
    /// pairs with the pass's `Release` store; the flag orders no data.
    pub(crate) fn relocation_running(&self) -> bool {
        self.core
            .relocation_running
            .load(std::sync::atomic::Ordering::Acquire)
    }
    /// One native snapshot pass (the cadence thread's call).
    pub(crate) fn snapshot_index(&self) -> Result<StoredSnapshot, LocalDbError> {
        self.ensure_healthy()?;
        self.core.snapshot_table()
    }

    /// Retries the files a retirement left (the cadence thread's call). A
    /// closed or failed database retires nothing.
    pub(crate) fn retire_left_files(&self) {
        if self.ensure_healthy().is_ok() {
            self.core.retire_left_files();
        }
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
        // Refuse a removed committed-witness ledger before any open side
        // effect (directory creation, drop completion or owner provisioning).
        durable_cut::reject_commit_ledgers(path)?;
        durable_cut::CutRecord::probe_format(path)?;
        // The request belongs to the process: a close and reopen of this
        // database keeps it. An enabled request that cannot start fails the open.
        if config.cpu_dma_latency {
            super::pm_qos::hold_process_request()?;
        }
        // The leased value route carries whole owner frames, not native
        // compressed batches. A request must not silently write raw data.
        if let Some(report) = config.index.unsupported_report(&path.display().to_string()) {
            return Err(LocalDbError::with_kind(
                std::io::ErrorKind::InvalidInput,
                report,
            ));
        }
        // Namespace locks, native lock, pending-drop recovery and, for a new
        // path, identity provisioning on every owner. The resolved config
        // carries the provisioned database identity from here on.
        let mut config = config;
        let authority_lifecycle::OpenedAuthority {
            lock,
            path,
            mut manifest,
            namespace: _namespace,
            shape,
            exposed: keyspaces,
        } = authority_lifecycle::open_authority(path, &mut config, shape, |config, shape_yaml| {
            new_authority_manifest(config, shape_yaml)
        })?;
        let manifest_shape =
            super::shape_compat::parse_shape(&manifest.shape_yaml, "authority manifest shape")
                .map_err(|error| LocalDbError::with_kind(error.kind(), error.to_string()))?;
        super::shape_compat::same_compatible(&manifest_shape, &shape).map_err(|error| {
            LocalDbError::with_kind(error.kind(), format!("authority shape: {error}"))
        })?;
        if manifest.storage != config.storage
            || manifest.endpoints != config.endpoints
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
                .checked_mul(RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER)
                .ok_or_else(|| LocalDbError::new("live client capacity overflow"))?;
            let controllers = clients
                .checked_mul(config.read_grants_per_owner + 1)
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
        // The one place the stream bound is enforced before anything is
        // persisted: a reservation that would take `owners x (retained + 1)
        // past the control-region bound is refused here, with the manifest
        // untouched and no owner fenced. Trimming first is not possible: an
        // owner trim is fenced by the reserved generation itself. The soft
        // pressure signal after open is what keeps databases from getting here.
        // Only generations that served get a stream (see `seed_positions`), so
        // any number of failed opens leaves the bound alone.
        check_stream_bound(
            config.endpoints.len(),
            fencing_generations::served_below(&manifest, manifest.next_generation).len(),
        )?;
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
        // The authority's served retained generations: the streams this open
        // loads and replays, and one recovery entry per served epoch.
        let served_retained = fencing_generations::served_below(&manifest, epoch);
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
            let mut history =
                fencing_generations::owner_history(partition, &entries, &manifest, epoch)?;
            // The tail of each retained older stream is what its owner reports;
            // nothing is derived from replay (see `seed_positions`).
            let tails: Vec<OwnerTail> = entries
                .iter()
                .filter(|entry| history.contains(&entry.generation))
                .map(|entry| OwnerTail {
                    partition,
                    generation: entry.generation,
                    durable_end: entry.durable_end,
                    // Every older generation was fenced before this sweep, so its
                    // reported tail is final: Sealed and Abandoned are complete.
                    complete: matches!(
                        entry.state,
                        OwnerGenerationState::Sealed | OwnerGenerationState::Abandoned
                    ),
                })
                .collect();
            // The tails above cover aborted reservations too, so that data in
            // one fails the open. They hold none and get no stream.
            history.retain(|generation| served_retained.binary_search(generation).is_ok());
            if let Some(metrics) = &live_metrics {
                metrics.record_fence(super::nvmeof::live_metrics::LiveFenceEvidence {
                    partition: config.endpoints[node].partition,
                    authority_epoch: epoch,
                    target: client
                        .live_target_stats()
                        .map_err(LocalDbError::component)?,
                });
            }
            let report = status.fence_prepare.clone();
            Ok((history, tails, (report, status)))
        })?;
        let mut histories = Vec::with_capacity(fenced.len());
        let mut owner_tails = Vec::new();
        let mut fence_reports = Vec::with_capacity(fenced.len());
        let mut owner_statuses = Vec::with_capacity(fenced.len());
        for (history, tails, (report, served_status)) in fenced {
            histories.push(history);
            owner_tails.extend(tails);
            fence_reports.push(report);
            owner_statuses.push(served_status);
        }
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
            // Ask every owner at once. The first transport in endpoint order
            // sizes the archive budget.
            let transports = endpoint_map(&mut clients, |_, client| {
                if !client.live_nvme_configured() {
                    return Ok(None);
                }
                client
                    .open_live_exports(epoch)
                    .map_err(pending_read::transport_error)?;
                Ok(client.live_transport())
            })?;
            if let Some(transport) = transports.into_iter().flatten().next() {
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
                "live archive geometry: io_queues={} queue_size={} poll_queues={}",
                plan.geometry.io_queues, plan.geometry.queue_size, plan.geometry.poll_queues,
            );
        }
        // A grant caches one subsystem: each archive shard, and each current
        // shard this generation can grow to. `read_grants_per_owner` is a
        // wish; a database that needs more gets it, within the allowance.
        // One more than the cap fills: the unretired files need not start at
        // a subsystem boundary.
        let current_shards = super::nvmeof::MAX_UNRETIRED_FILES_PER_OWNER
            .div_ceil(super::nvmeof::live_storage::FILES_PER_SUBSYSTEM)
            + 1;
        let needed = archive_plans
            .iter()
            .zip(&reports)
            .map(|(plan, report)| {
                u64::from(plan.archive_shards)
                    + u64::from(report.current_controllers).max(current_shards)
            })
            .max()
            .unwrap_or(0);
        let config = config.with_read_grants(usize::try_from(needed).unwrap_or(usize::MAX))?;
        if let Some(pool) = &live_pool {
            let clients = config.endpoints.len() * RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER;
            pool.raise_capacity(
                clients.saturating_mul(config.read_grants_per_owner.saturating_add(1)),
            );
            let archived = reports
                .iter()
                .map(|report| report.archive_owner_files)
                .sum();
            pending_read::warn_low_fd_limit(archived, reports.len());
        }
        // Recovery is permitted only AFTER every registered node was fenced.
        // Unavailable RF1 nodes stop recovery; max observed sequence is not a
        // substitute for complete inventory or evidence of absent records.
        recovery_stats.fencing_ns = elapsed(fencing_started);
        // The hybrid durable front is fed from the persisted durable-cut record.
        let partitions: Vec<u32> = config
            .endpoints
            .iter()
            .map(|endpoint| endpoint.partition)
            .collect();
        // Every open is a new fencing generation whose owner streams start
        // empty, so the cut fronts start at `{epoch, 0}`: above every batch of an
        // earlier generation, below every batch of this one (A17).
        let cuts = CutSources::new(epoch);
        let mut retained_streams = Vec::new();
        for (node, partition) in partitions.iter().enumerate() {
            for &generation in &histories[node] {
                retained_streams.push((*partition, generation));
            }
        }
        // The cut record is checked before the table opens, so an old format
        // reports its named refusal before a region-version mismatch.
        let loaded_record = durable_cut::CutRecord::load(&path, config.storage.database, epoch)?;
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
        // Recovery stops at the first missing batch in version order; epochs
        // below the loaded region cut are already in the stored index.
        let mut cut_plan = durable_cut::RecoveryPlan::new(
            loaded_record,
            config.storage.database,
            table.opened_cut(),
        );
        // The streams to replay are the retained generations each owner holds,
        // all strictly older than this open's fencing generation (Sealed or
        // Abandoned). The serving generation is new (A17): its owner stream
        // starts empty and is never replayed, and asking the owner for its pages
        // fails ("recovery requires sealed immutable epoch"). A stream with a
        // stored front resumes there; one without (a generation opened and not
        // yet snapshotted) replays from its start. Batches below the loaded
        // region's cut are read again and dropped by the replay merge.
        let mut live_streams = Vec::new();
        // The retained streams that still hold a batch to replay.
        let mut pending_fronts = Vec::new();
        let mut pending_streams = Vec::new();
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
                // A final tail at the stored front: every batch of the stream
                // is in the stored index, so no page is asked for it. A tail
                // below the front means the owner lost bytes the index covers;
                // the page request then refuses the open.
                let covered = owner_tails.iter().any(|tail| {
                    tail.partition == *partition
                        && tail.generation == generation
                        && tail.complete
                        && tail.durable_end == front.replay_from
                });
                if !covered {
                    pending_streams.push((*partition, generation));
                    pending_fronts.push(front);
                }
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
                &pending_fronts,
                &pending_streams,
            )?
        };
        // Count the replayed suffix in the index's value-byte counter before
        // any snapshot thread or close checkpoint can run. The stored cells'
        // `flushed_at` and this counter share the publication value-byte unit
        // (`address.len`), so replayed cells look as old as they are instead of
        // appearing fresh until a new run writes `snapshot_unload_threshold`.
        table.cuts().add_bytes(report.tail_value_bytes);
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
        let recovery_result = cut_plan.finish(epoch, &served_retained);
        for recovered in &recovery_result.recovered {
            eprintln!(
                "DURABLE CUT RECOVERED: epoch={} recovered_end={} last_persisted_cut={} missing={} reason={}",
                recovered.epoch,
                recovered.recovered_end,
                recovered
                    .last_persisted_cut
                    .map_or_else(|| "none".to_owned(), |cut| cut.to_string()),
                recovered.recovered_below_last,
                recovered.reason.as_str()
            );
        }
        recovery_stats.recovered_below_persisted_total = recovery_result
            .recovered
            .iter()
            .filter(|recovered| recovered.recovered_below_last)
            .count() as u64;
        recovery_stats.epochs_stopped_by_older_total = recovery_result
            .recovered
            .iter()
            .filter(|recovered| recovered.reason == RecoveryReason::OlderEpoch)
            .count() as u64;
        recovery_stats.recovered_epochs = recovery_result.recovered;
        let stored_head = table.opened_stored_head();
        let recovered_state_cut = recovery_result.recovered_state_cut;
        if stored_head > recovered_state_cut {
            return Err(LocalDbError::new(format!(
                "stored index may reflect writes above the recovered end: stored_head=({}, {}), recovered_state_cut=({}, {}). The database must be loaded again.",
                stored_head.epoch,
                stored_head.sequence,
                recovered_state_cut.epoch,
                recovered_state_cut.sequence
            )));
        }
        let cut_record_changed = recovery_result.changed;
        let mut cut_record = Some(recovery_result.record);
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
        let owner_window = concurrent::WriteBounds::new(&config, clients.len()).share;
        let completion = Arc::new(write_core::completion::CoreCompletion::unbound());
        // The per-stream extent queue spans one snapshot interval (A12): the
        // drain runs once per real store, so the queue must hold every extent
        // the interval can allocate. 4 KiB is the smallest owner frame.
        let allocation_queue_capacity = allocation_capacity(
            table.config().snapshot_written_bytes,
            4096,
            config.max_pending_batches.max(owner_window),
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
                        owner_window,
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
        let lanes_per_owner = RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER;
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
        if cut_record_changed && let Some(record) = &cut_record {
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
        let durable_cut_targets: Vec<durable_cut::PollTarget> = config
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
                    // session. Status reports the in-memory inventory and
                    // does not flush the owner's logs. The first session
                    // opens in `start`, before this epoch can append; the
                    // lane waits on readiness and the poller's stop wake.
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
            .collect();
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
            config,
            shape,
            path,
            epoch,
            table,
            partition_indexes,
            publisher: write_core::core::PublisherState {
                positions,
                callback_starts,
                published_next: 0,
                upper: None,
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
            keyspaces,
            reader,
            lease,
            resume_reaper,
            stats_sessions: Mutex::new(None),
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
        let cut = durable_cut::DurableCut::start(
            epoch,
            durable_cut_targets,
            Some(Arc::clone(&database.core.publisher.shared)),
        )?;
        database
            .core
            .durable_cut
            .set(cut)
            .map_err(|_| LocalDbError::new("durable cut actor already attached"))?;
        // Record what this open resolved and what every owner serves, after
        // the authority and index are open but before any caller can observe
        // the database. The file is evidence only and is replaced atomically.
        let settings_shape = database
            .core
            .shape
            .to_yaml()
            .map_err(LocalDbError::component)?;
        write_effective_settings(
            &database.core.path,
            &database.core.config,
            &settings_shape,
            &owner_statuses,
        )?;
        database.core.table.start_flat_promotion()?;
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
    pub fn submit(&self, mutations: Vec<Mutation>) -> Result<BatchVersion, LocalDbError> {
        self.core.submit(mutations)
    }

    /// Validate the entire window before allocating any member. A window is
    /// admitted in consecutive segments, one per run of one owner within its
    /// share; later segments wait for their owner's credit. A capacity,
    /// deadline or closed error in a later segment can leave earlier segments
    /// admitted (an uncertain prefix).
    /// `drain` remains the durable acknowledgement.
    pub fn submit_many(
        &self,
        batches: &[Vec<Mutation>],
    ) -> Result<Vec<BatchVersion>, LocalDbError> {
        self.core.submit_many(batches)
    }

    pub fn drain(&self) -> Result<(), LocalDbError> {
        self.core.drain()
    }

    /// Write one batch and wait for its publication. Each call is a new write:
    /// a repeat after an unknown outcome is a second write with a later version.
    pub fn write_batch(&self, mutations: Vec<Mutation>) -> Result<BatchVersion, LocalDbError> {
        self.core.write(mutations, None)
    }

    /// The value of `key` at `cut`, given what the index names for it.
    ///
    /// `reduced` is the index key of `key`, computed once per read. As native's
    /// record read, the value path compares the member's full key with `key`. A
    /// `Reduction` keyspace indexes only a slice of the key, so another full key
    /// can share the index entry (`need_check_index_key`): it reads through the
    /// entry read that returns the member's own key and bypasses the
    /// position-keyed reader cache, which would answer for the wrong key.
    ///
    /// `refill` installs a fetched value into the native per-cell LRU, exactly
    /// what native `Db::get` does and native `DbCheckpoint::get` does not, so a
    /// checkpoint or presence read passes `false`. A resident answer needs no
    /// refill: it came from that LRU. A keyspace without a value cache has no
    /// LRU to fill, and the refill then costs nothing.
    pub(super) fn read_value(
        &self,
        ks: KeySpace,
        key: &[u8],
        reduced: Cow<'_, [u8]>,
        cut: BatchVersion,
        resolved: ResolvedValue,
        refill: bool,
    ) -> Result<Option<Bytes>, LocalDbError> {
        let table = &self.core.table;
        let descriptor = table.ks_desc(ks);
        let position = match resolved {
            ResolvedValue::Position(position) => position,
            ResolvedValue::Resident { full_key, value } => {
                return Ok(
                    (!descriptor.need_check_index_key() || full_key.as_ref() == key)
                        .then_some(value),
                );
            }
        };
        let refill = refill && descriptor.value_cache_size().is_some();
        if is_empty_value_position(descriptor, key, position) {
            let value = Bytes::new();
            if refill {
                table.refill_value(
                    ks,
                    reduced.into_owned().into(),
                    position,
                    Bytes::copy_from_slice(key),
                    value.clone(),
                );
            }
            return Ok(Some(value));
        }
        let at = reduced.as_ref();
        let reader = &self.reader;
        let resolve = || table.resolve_value(ks, at, cut);
        if descriptor.need_check_index_key() {
            let entry = reader.read_entry_with_resolve(ks, at, position, resolve, false)?;
            let Some((full_key, value)) = entry else {
                return Ok(None);
            };
            // A `Reduction` keyspace's index entry is only a slice of the key:
            // the member's own key is the one that binds the value.
            if full_key.as_ref() != key {
                return Ok(None);
            }
            if refill {
                // The member's own key is the key the value is stored under, and
                // it is the one the read just bound the value to.
                table.refill_value(
                    ks,
                    reduced.into_owned().into(),
                    position,
                    full_key,
                    value.clone(),
                );
            }
            return Ok(Some(value));
        }
        let value = reader.read_with_resolve(ks, key, position, resolve, false)?;
        if refill && let Some(value) = &value {
            table.refill_value(
                ks,
                reduced.into_owned().into(),
                position,
                Bytes::copy_from_slice(key),
                value.clone(),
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
        // Relaxed: diagnostic time only, never publication authority. The
        // finite read-profile gate keeps an unarmed or spent sample at one
        // relaxed load, with no clock and no shared read-modify-write.
        let timing = self.reader.profile_timing();
        let resolve_started = timing.then(Instant::now);
        let reduced = self.core.table.ks_desc(ks).reduce_key(key);
        let resolved = self.core.table.resolve_value(ks, &reduced, cut)?;
        if let Some(started) = resolve_started {
            self.core
                .read_resolve_ns
                .fetch_add(elapsed(started), std::sync::atomic::Ordering::Relaxed);
        }
        let Some(resolved) = resolved else {
            return Ok(None);
        };
        let fetch_started = timing.then(Instant::now);
        let value = self.read_value(ks, key, reduced, cut, resolved, refill);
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
        let reduced = self.core.table.ks_desc(ks).reduce_key(key);
        let resolved = self.core.table.resolve_value(ks, &reduced, cut)?;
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
        Ok(self
            .read_value(ks, key, reduced, cut, resolved, false)?
            .is_some())
    }

    /// Any number of keys at one cut, fetched in pages of the value reader's
    /// bound. A key error fails only its own slot; when an owner page fails, the
    /// page falls back to scalar per-key reads so each slot reports its own
    /// result. A resident value is answered without any owner contact, and a
    /// fetched one refills the native per-cell LRU only when `refill` says this
    /// is a live read (see [`Self::read_value`]); a caller that is not a live
    /// read passes `false`.
    ///
    /// A keyspace whose index key is a reduction of the full key is fetched the
    /// same way: the member's own key binds each slot, a member naming another
    /// full key with the same reduction answers absent, and the page costs one
    /// owner read per owner while one wave of members fits the read byte gate
    /// (`pending_read/admission.rs`). A wave above it is split, so one call can
    /// issue several owner reads per owner (see [`Self::get_many_with`]). A
    /// failed owner page re-reads every slot through the scalar path so one bad
    /// member fails only its own slot; the reduced scalar read also verifies the
    /// full key. A page that met its deadline is not re-read per slot (see
    /// [`Self::after_deadline`]).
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
        self.get_many_with(ks, keys, cut, trace, refill)
    }

    /// The batch read of the Sui adapter at the live cut: the keys are resolved
    /// at that one cut, a resident value answers inline, and
    /// every miss is fetched in one batched owner read per owner while one
    /// wave of members fits the read byte gate; a wave above it is split, so one
    /// call can issue several owner reads per owner.
    /// Native
    /// `multi_get` runs one `Db::get` per key, so a retired member is retried
    /// per slot (see [`Self::get_many_with`]).
    pub(super) fn get_many_live<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        trace: Option<&pending_read::ReadTraceCallGuard>,
    ) -> Result<Vec<Result<Option<Bytes>, LocalDbError>>, LocalDbError> {
        self.get_many_with(ks, keys, self.core.table.live_cut(), trace, true)
    }

    /// Both batch reads. A failed owner page is re-read through the scalar path
    /// per slot, which re-resolves each key exactly once and reports the error
    /// only on the slot whose member failed, matching native `multi_get`. A
    /// page deadline fails only the keys that needed the read that missed it.
    fn get_many_with<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        cut: BatchVersion,
        trace: Option<&pending_read::ReadTraceCallGuard>,
        refill: bool,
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
        let mut results = Vec::with_capacity(keys.len());
        // Relaxed: page diagnostic time only, and only while the read profile is
        // armed; one relaxed load per page otherwise.
        let timing = self.reader.profile_timing();
        // Owners whose read deadline passed in this call: they are not waited
        // for again, so one dead owner costs one timeout per call.
        let mut late: Vec<usize> = Vec::new();
        let waited = || {
            LocalDbError::with_kind(
                std::io::ErrorKind::TimedOut,
                "owner timed out earlier in this multi-get",
            )
        };
        for page in keys.chunks(PAGE_KEYS) {
            let resolve_started = timing.then(Instant::now);
            // Allocated on the first position of the page: a page answered
            // entirely from resident values and empty cells touches no owner,
            // and pre-sizing these two vectors would allocate for nothing.
            // Each row borrows the key its member must name from the caller:
            // the full key, or the index key of a reducing keyspace.
            // `reduced_keys` holds the index key of each row, which only a
            // hashed keyspace owns.
            let mut rows: Vec<(&[u8], VersionPosition)> = Vec::new();
            let mut reduced_keys: Vec<Cow<'_, [u8]>> = Vec::new();
            let mut slots: Vec<usize> = Vec::new();
            for key in page {
                let key = key.as_ref();
                let reduced = descriptor.reduce_key(key);
                match table.resolve_value(ks, &reduced, cut) {
                    Ok(Some(ResolvedValue::Resident { full_key, value })) => {
                        results.push(Ok((!descriptor.need_check_index_key()
                            || full_key.as_ref() == key)
                            .then_some(value)));
                    }
                    Ok(Some(ResolvedValue::Position(position))) => {
                        if is_empty_value_position(descriptor, key, position) {
                            let value = Bytes::new();
                            if refill && descriptor.value_cache_size().is_some() {
                                table.refill_value(
                                    ks,
                                    reduced.into_owned().into(),
                                    position,
                                    Bytes::copy_from_slice(key),
                                    value.clone(),
                                );
                            }
                            results.push(Ok(Some(value)));
                            continue;
                        }
                        if rows.is_empty() {
                            rows.reserve(page.len());
                            reduced_keys.reserve(page.len());
                            slots.reserve(page.len());
                        }
                        slots.push(results.len());
                        let row_key = match &reduced {
                            // A reducing keyspace's index key is a slice of
                            // the caller's key.
                            &Cow::Borrowed(index_key) if descriptor.need_check_index_key() => {
                                index_key
                            }
                            _ => key,
                        };
                        reduced_keys.push(reduced);
                        rows.push((row_key, position));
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
            let waits_on_late = |position: VersionPosition| {
                self.reader
                    .owner_to_fetch(ks, position, descriptor.need_check_index_key())
            };
            if !late.is_empty() {
                let mut kept = 0;
                for index in 0..rows.len() {
                    if waits_on_late(rows[index].1).is_some_and(|node| late.contains(&node)) {
                        results[slots[index]] = Err(waited());
                    } else {
                        rows.swap(kept, index);
                        reduced_keys.swap(kept, index);
                        slots.swap(kept, index);
                        kept += 1;
                    }
                }
                rows.truncate(kept);
                reduced_keys.truncate(kept);
                slots.truncate(kept);
            }
            if rows.is_empty() {
                continue;
            }
            if let Some(trace) = trace {
                trace.event("value_fetch_started");
            }
            let fetch_started = timing.then(Instant::now);
            // The page is one group. A deadline replaces it with smaller ones
            // (`after_deadline`); only then `split` allocates.
            let mut next = Some(PageRows {
                rows,
                reduced_keys,
                slots,
                alone: false,
            });
            let mut split: Vec<PageRows<'_>> = Vec::new();
            while let Some(mut group) = next.take().or_else(|| split.pop()) {
                // A failed batched page cannot attribute the failure to one
                // slot, so the page falls back to the scalar read per slot: one
                // bad member fails only its own key, like native `multi_get`.
                // The scalar read also re-resolves a retired member exactly
                // once and verifies the full key for a reduced index. A
                // deadline is not a member error: the re-reads would wait it
                // out once per slot.
                match self.fetch_rows(ks, keys, &mut group, refill, &mut results) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                        self.after_deadline(
                            ks,
                            &group,
                            &error,
                            &mut late,
                            &mut split,
                            &mut results,
                        );
                    }
                    Err(_) => {
                        for ((slot, reduced), (_, position)) in group
                            .slots
                            .iter()
                            .copied()
                            .zip(&group.reduced_keys)
                            .zip(&group.rows)
                        {
                            if !late.is_empty()
                                && self
                                    .reader
                                    .owner_to_fetch(
                                        ks,
                                        *position,
                                        descriptor.need_check_index_key(),
                                    )
                                    .is_some_and(|node| late.contains(&node))
                            {
                                results[slot] = Err(waited());
                                continue;
                            }
                            results[slot] = self.read_value(
                                ks,
                                keys[slot].as_ref(),
                                Cow::Borrowed(reduced),
                                cut,
                                ResolvedValue::Position(*position),
                                refill,
                            );
                            if let Err(error) = &results[slot] {
                                late.extend_from_slice(error.late_owners());
                            }
                        }
                    }
                }
            }
            if let Some(started) = fetch_started {
                self.core
                    .value_read_ns
                    .fetch_add(elapsed(started), std::sync::atomic::Ordering::Relaxed);
            }
        }
        self.ensure_healthy()?;
        Ok(results)
    }

    /// One batched owner read of `group`, answering the result of each of its
    /// slots. An error leaves every slot of the group unanswered.
    fn fetch_rows<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        group: &mut PageRows<'_>,
        refill: bool,
        results: &mut [Result<Option<Bytes>, LocalDbError>],
    ) -> Result<(), LocalDbError> {
        let table = &self.core.table;
        let descriptor = table.ks_desc(ks);
        let PageRows {
            rows,
            reduced_keys,
            slots,
            ..
        } = group;
        let refill = refill && descriptor.value_cache_size().is_some();
        if descriptor.need_check_index_key() {
            // A reduced index entry is shared by every full key with the same
            // reduction, so the batch must return the member's own key: only
            // that key binds the value, exactly as the scalar read does.
            let entries = self.reader.read_many_entries(ks, rows)?;
            for ((slot, (reduced, position)), entry) in
                slots.iter().copied().zip(rows.iter()).zip(entries)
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
                if refill {
                    table.refill_value(
                        ks,
                        Bytes::copy_from_slice(reduced),
                        *position,
                        full_key,
                        value.clone(),
                    );
                }
                results[slot] = Ok(Some(value));
            }
        } else {
            let values = self.reader.read_many(ks, rows)?;
            for (((slot, reduced), (full, position)), value) in slots
                .iter()
                .copied()
                .zip(reduced_keys.drain(..))
                .zip(rows.iter())
                .zip(values)
            {
                if refill && let Some(value) = &value {
                    let full = Bytes::copy_from_slice(full);
                    let reduced = match reduced {
                        Cow::Owned(hashed) => hashed.into(),
                        // Fixed and variable-length keys are their own index
                        // key.
                        Cow::Borrowed(_) => full.clone(),
                    };
                    table.refill_value(ks, reduced, *position, full, value.clone());
                }
                results[slot] = Ok(value);
            }
        }
        Ok(())
    }

    /// What a deadline of `group` leaves. A failure belongs to the keys that
    /// needed the failed read, as in native `multi_get`: the read cache answers
    /// what it holds, the keys of a late owner fail, and the others are read
    /// again in `split`. When the deadline names no owner (a wait for a ring or
    /// for the byte gate), the rows of each owner are read alone. An owner
    /// whose rows met a deadline alone is not waited for again.
    fn after_deadline<'a>(
        &self,
        ks: KeySpace,
        group: &PageRows<'a>,
        error: &LocalDbError,
        late: &mut Vec<usize>,
        split: &mut Vec<PageRows<'a>>,
        results: &mut [Result<Option<Bytes>, LocalDbError>],
    ) {
        let entries = self.core.table.ks_desc(ks).need_check_index_key();
        let failed = || LocalDbError::with_kind(error.kind(), error.message());
        let mut named = false;
        for &owner in error.late_owners() {
            if !late.contains(&owner) {
                late.push(owner);
                named = true;
            }
        }
        // `(owner, row)` of the rows to read again, and the owners this read
        // asked.
        let mut left: Vec<(usize, usize)> = Vec::new();
        let mut asked: SmallVec<[usize; 4]> = SmallVec::new();
        for (row, (&(_, position), &slot)) in group.rows.iter().zip(&group.slots).enumerate() {
            if !entries && let Some(value) = self.reader.cached_value(ks, position) {
                results[slot] = Ok(Some(value));
                continue;
            }
            let owner = self.reader.owner_to_fetch(ks, position, entries);
            if let Some(owner) = owner
                && !asked.contains(&owner)
            {
                asked.push(owner);
            }
            match owner {
                Some(owner) if !late.contains(&owner) => left.push((owner, row)),
                _ => results[slot] = Err(failed()),
            }
        }
        // Each retry asks fewer owners: a newly late one is left out, or one
        // owner is asked alone, and a lone owner is not asked again.
        if named {
            if !left.is_empty() {
                split.push(group.select(&left, false));
            }
        } else if asked.len() > 1 {
            left.sort_unstable();
            for rows in left.chunk_by(|a, b| a.0 == b.0) {
                split.push(group.select(rows, true));
            }
        } else {
            if group.alone {
                late.extend_from_slice(&asked);
            }
            for (_, row) in left {
                results[group.slots[row]] = Err(failed());
            }
        }
    }

    /// The live read: a scalar lookup at the live cut (every inserted entry
    /// behind the batch fence), which may fill the native per-cell LRU from the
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
        let started = Instant::now();
        let reduced = self.core.table.ks_desc(ks).reduce_key(key);
        let resolved = self.core.table.resolve_value(ks, &reduced, cut)?;
        let index_ns = elapsed(started);
        let hits = self.reader.cache_hits();
        let started = Instant::now();
        let remote = matches!(resolved, Some(ResolvedValue::Position(_)));
        let value = match resolved {
            Some(resolved) => self.read_value(ks, key, reduced, cut, resolved, true)?,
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
    /// Durable-cut progress of this epoch; `enabled` is false after shutdown.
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
        for (_, stats) in self.storage_stats_by_partition()? {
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
            total.deferred_retirements += stats.deferred_retirements;
            total.registered_records += stats.registered_records;
            total.reference_metadata_bytes += stats.reference_metadata_bytes;
        }
        Ok(total)
    }

    /// Owner persistence counters of each owner, in endpoint order.
    pub fn storage_stats_by_partition(&self) -> Result<Vec<(u32, PartitionStats)>, LocalDbError> {
        // Sessions of their own: a counter read never waits for the frames and
        // adoptions in flight on the write workers. The set is taken out, so no
        // lock is held during the requests; a concurrent read opens its own.
        let kept = self.stats_sessions.lock().take();
        let mut sessions =
            kept.unwrap_or_else(|| owner_sessions::OwnerSessions::new(Arc::clone(&self.core)));
        let read = self
            .core
            .config
            .endpoints
            .iter()
            .enumerate()
            .map(|(node, endpoint)| {
                let stats = sessions.get(node)?.stats();
                match stats {
                    Ok(stats) => Ok((endpoint.partition, stats)),
                    Err(error) => {
                        sessions.close(node);
                        Err(LocalDbError::component(error))
                    }
                }
            })
            .collect();
        let _replaced = self.stats_sessions.lock().replace(sessions);
        read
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
        // this function, so the reaper stops on its stop message rather than on
        // a closed channel. Queues already sent are drained first.
        self.resume_reaper.finish();
    }
}

/// Writes the resolved distributed settings file in the coordinator directory.
///
/// The document contains no credentials: only the resolved
/// `RemoteDatabaseConfig`, its hybrid index configuration, the key shape, and
/// the settings each owner reported when it served this epoch. The temporary
/// file is created beside the target so the rename is atomic on one filesystem.
fn write_effective_settings(
    path: &Path,
    config: &RemoteDatabaseConfig,
    shape_yaml: &str,
    owners: &[NodeStatus],
) -> Result<(), LocalDbError> {
    let mut owner_rows: Vec<_> = owners
        .iter()
        .map(|status| {
            serde_json::json!({
                "partition": status.partition.partition,
                "shape_yaml": status.shape_yaml,
                "max_frame_bytes": status.max_frame_bytes,
                "max_reads": status.max_reads,
                "recovery_page_batches": status.recovery_page_batches,
                "polling": status.polling,
                "live_nvmeof": status.live_nvmeof,
                "batch_limits": status.partition.batch_limits,
                "group_limits": status.partition.group_limits,
                "fragment_bytes": status.partition.fragment_bytes,
                "wal_file_bytes": status.partition.wal_file_bytes,
                "max_batches": status.partition.max_batches,
                "max_reference_metadata_bytes": status.partition.max_reference_metadata_bytes,
                "inventory_partitions": status.partition.inventory.partitions,
            })
        })
        .collect();
    owner_rows.sort_by_key(|row| row["partition"].as_u64());
    let document = serde_json::json!({
        "schema_version": 1,
        "remote_database_config": config,
        "hybrid_index_config": &config.index,
        "key_shape_yaml": shape_yaml,
        "owners": owner_rows,
    });
    let bytes = serde_json::to_vec_pretty(&document).map_err(LocalDbError::component)?;
    let target = path.join(EFFECTIVE_SETTINGS_FILE);
    let temporary = path.join(format!(".{EFFECTIVE_SETTINGS_FILE}.tmp"));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary)
        .map_err(|error| {
            LocalDbError::with_kind(
                error.kind(),
                format!("create {}: {error}", temporary.display()),
            )
        })?;
    let written = file.write_all(&bytes).and_then(|()| file.flush());
    drop(file);
    if let Err(error) = written {
        let _ = std::fs::remove_file(&temporary);
        return Err(LocalDbError::with_kind(
            error.kind(),
            format!("write {}: {error}", temporary.display()),
        ));
    }
    std::fs::rename(&temporary, &target).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        LocalDbError::with_kind(
            error.kind(),
            format!(
                "rename {} to {}: {error}",
                temporary.display(),
                target.display()
            ),
        )
    })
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

    /// Drains every owner stream to `target`: asks all owners, then waits for
    /// each acknowledgement, so a store waits for the slowest owner and not for
    /// the sum of all of them.
    pub(crate) fn drain_to(&self, target: BatchVersion) -> Result<(), LocalDbError> {
        let failed = |partition: u32, error: LocalDbError| {
            LocalDbError::new(format!("drain owner {partition} to {target:?}: {error}"))
        };
        let mut pending = Vec::with_capacity(self.handles.len());
        for (partition, handle) in &self.handles {
            let ack = handle
                .drain_to(target)
                .map_err(|error| failed(*partition, error))?;
            pending.push((*partition, ack));
        }
        for (partition, ack) in pending {
            receive(ack).map_err(|error| failed(partition, error))?;
        }
        Ok(())
    }
}

enum Command {
    QueueReady,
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
    Append(FrameBatches, GroupCompletion),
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
    fn wake_worker(&self) -> Result<(), LocalDbError> {
        let fd = self
            .worker_wake
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?;
        signal_worker_wake(&fd)
    }

    /// Asks this owner worker to freeze its allocation view at `target` and
    /// returns the acknowledgement to wait on. A worker that already failed
    /// drops it, which surfaces as an error instead of covering a queue that
    /// never drained.
    fn drain_to(&self, target: BatchVersion) -> Result<Pending<()>, LocalDbError> {
        let (reply, pending) = mpsc::sync_channel(1);
        self.sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(Command::DrainTo(target, reply))?;
        self.wake_worker()?;
        Ok(pending)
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
        receive(self.start_control(operation)?)
    }
    /// Queues the control; the caller receives its reply later.
    fn start_control<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Client) -> Result<T, super::tcp::TcpError> + Send + 'static,
    ) -> Result<Pending<T>, LocalDbError> {
        let (reply, pending) = mpsc::sync_channel(1);
        let command = Command::Control(Box::new(move |client| {
            let _ = reply.send(operation(client).map_err(LocalDbError::component));
        }));
        self.sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(command)?;
        self.wake_worker()?;
        Ok(pending)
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
/// Releases leased receipts to their callers by frame id. Each released frame
/// is one harvested completion: its receipts enter W3 (`HarvestToDurable`) here
/// and leave it in `WriteCore::on_durable`, which runs on this worker inside
/// `reply.send`, so the handoff never needs a hint.
fn release_leased_replies(
    released: &mut Vec<(u64, Receipts)>,
    members: impl IntoIterator<Item = (u64, LeasedMembers)>,
    write_timeline: &WriteTimeline,
) -> Result<(), super::tcp::TcpError> {
    // One release walk fills both lists, so their frame ids are in the same
    // order; `members` may also name frames whose receipts went elsewhere.
    let mut members = members.into_iter();
    for (id, receipts) in released.drain(..) {
        let Some((_, mut frame_members)) = members.find(|(member, _)| *member == id) else {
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
        write_timeline.wait_enter(WriteWait::HarvestToDurable, receipts.len());
        write_timeline.wait_wake(WriteWait::HarvestToDurable, true);
        if frame_members.len() == 1 {
            if let Some((_, _, reply)) = frame_members.pop() {
                hand_off(reply, receipts)?;
            }
        } else {
            let mut receipts = receipts.into_iter();
            for (_, len, reply) in frame_members {
                hand_off(reply, receipts.by_ref().take(len).collect())?;
            }
        }
    }
    // Exported groups not in this walk belong to direct-client warmup frames or
    // the shutdown drain, and are intentionally left untouched here.
    Ok(())
}

/// Hands one group's receipts to publication.
fn hand_off(reply: GroupCompletion, receipts: Receipts) -> Result<(), super::tcp::TcpError> {
    match reply.send(Ok(receipts)) {
        Ok(
            write_core::publisher_actor::Offered::Accepted
            | write_core::publisher_actor::Offered::Discarded,
        ) => Ok(()),
        Err(error) => Err(std::io::Error::other(error.message()).into()),
    }
}

/// Settles the leased route before a worker-initiated control exchange (the
/// write-profile arm and capture): drains the frames in flight and the pending
/// adoption, then releases their receipts in frame order. Commands use
/// `prepare_leased_command` for the same step.
fn settle_leased_for_control(
    client: &mut Client,
    released: &mut Vec<(u64, Receipts)>,
    write_timeline: &WriteTimeline,
) -> Result<(), super::tcp::TcpError> {
    if !client.live_nvme_configured() {
        return Ok(());
    }
    client.wait_leased_control(released, Some(write_timeline))?;
    let members = client.drain_released_members();
    release_leased_replies(released, members, write_timeline)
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
    /// End of the highest extent granted to this owner's writer.
    granted_end: Arc<std::sync::atomic::AtomicU64>,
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
        match self.queue.ready(owner_sequence, sequence, batch, false) {
            Some(tidehunter_sync_core::wake::WaitAt::Thread) => self
                .sender
                .as_ref()
                .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
                .unpark_worker(),
            Some(tidehunter_sync_core::wake::WaitAt::Io) => signal_worker_wake(&self.worker_wake)?,
            None => {}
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
mod sui_write_gate_tests;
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
mod crash_image;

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
mod empty_value_tests;

#[cfg(test)]
mod save_drain_tests;

#[cfg(test)]
mod stream_room_tests;

#[cfg(test)]
mod reduced_key_batch_tests;

#[cfg(test)]
mod sealed_read_pin_tests;
#[cfg(test)]
mod shutdown_drain_tests;

#[cfg(test)]
mod archive_tests;
