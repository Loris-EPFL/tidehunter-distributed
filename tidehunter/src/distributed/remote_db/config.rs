//! The configuration of a remote database.

use super::*;
use std::collections::{BTreeMap, BTreeSet};

mod validate;

/// One storage owner of a database.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RemoteEndpoint {
    /// The WAL partition the owner holds.
    pub partition: u32,
    /// `host:port` of the owner's control listener.
    pub address: String,
    /// The name its TLS certificate must carry.
    pub server_name: String,
}

/// Distinct packed page writes in flight per owner stream when
/// `page_write_window` is absent. One reproduces the single-page-write sequence
/// exactly.
///
/// A wider window than this gained little write throughput. A confirmed batch
/// above an unfinished earlier one is lost by a coordinator crash, so a wider
/// window also puts more confirmed batches behind a stalled write.
pub(crate) const PACKED_PAGE_INFLIGHT_DEFAULT: usize = 8;

/// The page writes a queue must hold without `page_write_window`. A wider default
/// window needs no more: a page flush without queue credit waits for the writes
/// in flight.
pub(super) const PACKED_PAGE_WRITES_ROOM: usize = 2;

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
    /// Unfinished batches and writes waiting for an outcome. Every owner keeps
    /// at least one write window, so with many owners the total can be above
    /// it; with few owners they split it.
    pub max_pending_batches: usize,
    /// Every write bound equals `max_pending_batches`, so a test fills the
    /// window with a few batches.
    #[cfg(test)]
    #[serde(skip)]
    pub(crate) fixed_window: bool,
    /// Bytes of the writes that wait for their outcome; at most
    /// [`Self::MAX_PENDING_BYTES`]. The coordinator holds about this much
    /// memory for them.
    pub max_pending_bytes: usize,
    /// Queued and active append commands per owner; one transport slot is reserved for control.
    #[serde(default = "default_owner_append_occupancy")]
    pub owner_append_occupancy: usize,
    /// Page writes of packed frames an owner stream keeps in flight. It does not
    /// bound the frames in flight: the append window does. Absent means 8. A
    /// configured value must be within the append window, and that many page
    /// writes of the largest size must fit the page write budget (two write
    /// windows, 64 MiB cap); without one the budget must hold two. Else open
    /// fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_write_window: Option<usize>,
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
    /// growing with the budget above that. A protected share
    /// ([`Self::read_cache_protected_percent`]) leaves the other key spaces the
    /// rest of these.
    #[serde(default = "default_read_cache_bytes")]
    pub read_cache_bytes: usize,
    /// Percent of the read cache that other key spaces cannot take from the
    /// values of a key space, by key space name. The listed key spaces use one
    /// reserve, the sum of their percents. The open fails on a name the shape
    /// does not have or a sum above 100. Absent: nothing is reserved.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub read_cache_protected_percent: BTreeMap<String, u8>,
    /// Key spaces whose values a write does not put into the read cache, by
    /// name: only a read fills it, for values that are rarely read back. The
    /// open fails on a name the shape does not have. Absent: every write warms
    /// the cache.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub read_cache_no_warm_key_spaces: BTreeSet<String>,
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
    /// Resume a leased write after a transient connection break to an owner
    /// that kept running, instead of failing the whole database. The owner must
    /// have the same incarnation and serve the same generation, so a restart or
    /// a takeover still fails the database and the application reopens it.
    /// Absent means `true`; `false` fails the database on every connection
    /// break.
    #[serde(default = "default_resume_transient_writes")]
    pub resume_transient_writes: bool,
    /// Opens although recovery drops these writes. A writer that fail-stopped
    /// could not write out a batch below a confirmed one, so the next open is
    /// refused with [`LocalDbError::lost_writes`]; set exactly what that error
    /// names. It matches only that loss: a generation is never reused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accept_lost_writes: Option<LostWrites>,
    /// The leased live owner-WAL NVMe-oF route; required. Remote databases have
    /// no other data path.
    pub live_nvme: crate::distributed::tcp::LiveClientConfig,
    /// The native index configuration of the coordinator's `LargeTable`,
    /// `IndexFlusher`, control region and relocation policy (including native
    /// `relocation_max_reclaim_pct`, the one source of that value): the values
    /// a caller resolved for a native database reach the engine only through
    /// this field, built by [`RemoteDatabaseConfig::with_native_index`]. Absent
    /// means [`HybridIndexConfig::default`]; an unknown key fails at parse.
    #[serde(default)]
    pub index: HybridIndexConfig,
}

pub(super) fn default_resume_transient_writes() -> bool {
    true
}
pub(super) fn default_max_pending_reads() -> usize {
    256
}
pub(super) fn default_max_pending_read_bytes() -> usize {
    64 * 1024 * 1024
}

pub(super) fn default_tracker_linger_us() -> u64 {
    200
}
pub(super) fn is_default_tracker_linger_us(value: &u64) -> bool {
    *value == default_tracker_linger_us()
}
pub(super) fn is_false(value: &bool) -> bool {
    !*value
}
pub(super) fn default_read_cache_bytes() -> usize {
    8 * 1024 * 1024
}
pub(super) fn default_read_memory_allowance_bytes() -> usize {
    512 * 1024 * 1024
}
pub(super) fn default_read_grants_per_owner() -> usize {
    crate::distributed::tcp::live_read::LIVE_READ_CACHE_CAPACITY
}
pub(super) fn default_owner_append_occupancy() -> usize {
    DEFAULT_OWNER_APPEND_OCCUPANCY
}

impl RemoteDatabaseConfig {
    /// Takes the index rows of the native [`crate::config::Config`] the caller
    /// resolved for a native database, so a remote database indexes with
    /// exactly the values a native one would.
    #[must_use]
    pub fn with_native_index(mut self, native: &crate::config::Config) -> Self {
        self.index = HybridIndexConfig::from_native(native);
        self
    }

    /// The largest [`Self::owner_append_occupancy`].
    pub const MAX_OWNER_APPEND_OCCUPANCY: usize = crate::distributed::tcp::APPEND_COMMAND_WINDOW;
    /// [`Self::owner_append_occupancy`] of a document that does not name it.
    pub const DEFAULT_OWNER_APPEND_OCCUPANCY: usize = DEFAULT_OWNER_APPEND_OCCUPANCY;
    /// Two read connections per owner: the dedicated pin-control session and
    /// the owner control actor's session.
    pub const READ_CONNECTIONS_PER_OWNER: usize = 2;
    /// Default number of cached subsystem grants per owner.
    pub const DEFAULT_MAX_READ_GRANTS_PER_OWNER: usize =
        crate::distributed::tcp::live_read::LIVE_READ_CACHE_CAPACITY;
    /// One session from `transports::connect(..., 1)` is shared by append,
    /// checkpoint and lifecycle control; live pins reuse read/control sessions.
    pub(super) const APPEND_CONTROL_CONNECTIONS: usize = 1;
    /// The durable-cut poller owns one plain session per owner.
    pub(super) const DURABLE_PROGRESS_CONNECTIONS: usize = 1;
    /// The holder watch owns one dedicated session per owner, so a check never
    /// waits behind a leased frame or a long poll.
    pub(super) const HOLDER_WATCH_CONNECTIONS: usize = 1;
    /// Sessions per owner besides the read connections.
    pub const NON_READ_CONNECTIONS: usize = Self::APPEND_CONTROL_CONNECTIONS
        + Self::DURABLE_PROGRESS_CONNECTIONS
        + Self::HOLDER_WATCH_CONNECTIONS;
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

    /// The one owner-wide live-pin set capacity. It counts distinct WAL files,
    /// not lanes times files.
    pub fn owner_live_pin_capacity(&self) -> usize {
        crate::distributed::tcp::live_read::OWNER_PIN_CAPACITY
    }

    /// The admission wait budget: [`Self::admission_timeout`] when configured,
    /// else the effective outcome timeout ([`Self::effective_outcome_timeout`]).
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
    /// [`Self::timeout`] and that deadline resolves for its caller instead
    /// of returning a false unknown. A real hang still ends in the existing
    /// fail-stop, which sweeps every unresolved slot to an `Unknown` outcome.
    ///
    /// Without a live route the value is [`Self::timeout`]. This document
    /// requires `live_nvme`, so the configured timeout still shows through
    /// whenever it exceeds the transport budget.
    ///
    /// A write whose controller connect the owner refuses retries it for up to
    /// two `live_nvme.connect_timeout_ms` before it fails. Set
    /// [`Self::timeout`] above that, or a caller can see an unknown outcome
    /// while the connect is still retried.
    pub fn effective_outcome_timeout(&self) -> Duration {
        const TRANSPORT_MARGIN: Duration = Duration::from_secs(1);
        self.timeout.max(
            Duration::from_millis(self.live_nvme.io_timeout_ms.saturating_mul(2))
                .saturating_add(TRANSPORT_MARGIN),
        )
    }

    /// Largest `max_pending_bytes`. It admits 14 writers that each hold one
    /// batch of 100,000 records at 128 MiB encoded (a batch is charged twice
    /// its encoding plus a few hundred bytes per record), and it stays below
    /// the `u32` bound the admission ledger asserts for one charge.
    pub const MAX_PENDING_BYTES: usize = 4000 << 20;

    /// Hard bound of an owner's frames in flight, from the transport alone:
    /// the configured or admitted append window, capped by the request slots.
    pub(super) fn leased_in_flight_bound(&self) -> usize {
        let occupancy = self.effective_owner_append_occupancy();
        let admitted = self.live_nvme.max_inflight_requests.min(occupancy);
        self.live_nvme
            .leased_write_window
            .unwrap_or(admitted)
            .min(admitted)
    }

    pub(super) fn effective_owner_append_occupancy(&self) -> usize {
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

    pub(super) fn inventory(&self, epoch: u64) -> StaticInventory {
        StaticInventory {
            database: self.storage.database,
            epoch,
            segment_generation: epoch,
            partitions: self.storage.partitions.clone(),
        }
    }

    pub(super) fn partition_config(&self, epoch: u64, partition: u32) -> PartitionConfig {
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
}
