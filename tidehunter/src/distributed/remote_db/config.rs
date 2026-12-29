//! The configuration of a remote database.

use super::*;

mod validate;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RemoteEndpoint {
    pub partition: u32,
    pub address: String,
    pub server_name: String,
}

/// Distinct packed page writes in flight per owner stream when
/// `target_inflight` is absent. One reproduces the single-page-write sequence
/// exactly.
///
/// Measured with 4 KiB puts, three owners over NVMe/RDMA, 30 s cells and three
/// rounds, as the geometric mean of 16 callers, 64 callers and 16 callers with
/// batches of 16: relative to 2, a window of 4 gained 8%, 8 gained 11% and 15
/// gained 10%. Eight is the smallest of them within 90% of the best, and its
/// p99.9 latency stayed within 9% of that of 4.
///
/// A confirmed batch above an unfinished earlier one is lost by a coordinator
/// crash, so a wider window puts more confirmed batches behind a stalled write.
pub(crate) const PACKED_PAGE_INFLIGHT_DEFAULT: usize = 8;

/// The page writes a queue must hold without `target_inflight`. A wider default
/// window needs no more: a page flush without queue credit waits for the writes
/// in flight.
pub(super) const PACKED_PAGE_WRITES_ROOM: usize = 2;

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
    /// Adaptive leased seal policy: the owner keeps at most this many frames
    /// in flight, whatever `ceil(unresolved / leased_min_batches_per_frame)`
    /// would allow. Absent means the transport flight window, the §5.5 clamp;
    /// packed pages use `PACKED_PAGE_INFLIGHT_DEFAULT`. A configured value
    /// must satisfy `page_writes * max_write_bytes <= page write budget` (two
    /// write windows, 64 MiB cap), where `max_write_bytes` is the largest page
    /// write; without one the budget must hold two page writes. Else open
    /// fails.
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
    pub live_nvme: crate::distributed::tcp::LiveClientConfig,
    /// The native index configuration of the coordinator's `LargeTable`,
    /// `IndexFlusher`, control region and relocation policy (including native
    /// `relocation_max_reclaim_pct`, the one source of that value): Sui's
    /// resolved native values reach the engine only through this field, built by
    /// [`RemoteDatabaseConfig::with_native_index`]. Absent means Sui's production
    /// defaults; an unknown key fails at parse.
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

pub(super) fn default_leased_min_batches_per_frame() -> f64 {
    LeasedSealPolicy::default().min_batches_per_frame
}
pub(super) fn is_default_leased_min_batches_per_frame(value: &f64) -> bool {
    *value == default_leased_min_batches_per_frame()
}
pub(super) fn is_zero_u64(value: &u64) -> bool {
    *value == 0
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
    /// resolved for a native database (Sui's `thdb_config`), so a remote
    /// database indexes with exactly the values a native one would.
    #[must_use]
    pub fn with_native_index(mut self, native: &crate::config::Config) -> Self {
        self.index = HybridIndexConfig::from_native(native);
        self
    }

    pub const MAX_OWNER_APPEND_OCCUPANCY: usize = crate::distributed::tcp::APPEND_COMMAND_WINDOW;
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
    /// The coordinator lease renewer owns one dedicated session per owner, so
    /// a renewal never waits behind a leased frame or a long poll.
    pub(super) const LEASE_RENEWAL_CONNECTIONS: usize = 1;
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
    /// [`Self::timeout`] and that deadline now resolves for its caller instead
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
