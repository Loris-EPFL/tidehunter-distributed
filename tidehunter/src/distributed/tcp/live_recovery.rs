//! Metadata-only recovery with native inner frames read from the live namespace.

use super::live_control::LiveRecoveryPage;
use super::live_read::{LiveReadTiming, record_read_io_stats};
use super::{Client, LiveClientConfig, Receipt, RecoveryPage, TcpError};
use crate::crc::CrcFrame;
use crate::distributed::codec::CompleteBatch;
use crate::distributed::nvmeof::live_connect::{ControllerAdoption, LiveConnectTarget};
use crate::distributed::nvmeof::live_io::{LiveIo, LiveIoError, LiveIoResult, LiveSubmitOutcome};
use crate::distributed::nvmeof::live_metrics::LiveTimingStage;
use crate::distributed::nvmeof::live_metrics::{LiveNamespaceIdentity, LiveRouteEvidence};
use crate::distributed::nvmeof::live_namespace::{LiveNamespaceAccess, retryable_lost_read};
use crate::distributed::nvmeof::live_pool::{
    LiveControllerLease, LiveControllerPool, LivePoolAcquisition,
};
use crate::distributed::storage::DurableBatch;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Page reads per recovery request: the first, plus one after a controller
/// the sysfs probe proved lost was retired.
const RECOVERY_PAGE_ATTEMPTS: u32 = 2;

/// The wait a replay producer was in when the shared deadline expired.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RecoveryStage {
    /// Waiting for an owner page request or its control reply.
    OwnerPageRequest,
    /// Waiting for an archive read wave to complete.
    ArchiveWave,
    /// Waiting for the local merge to take a produced page.
    LocalHandOff,
}

impl RecoveryStage {
    fn as_str(self) -> &'static str {
        match self {
            Self::OwnerPageRequest => "owner page request",
            Self::ArchiveWave => "archive wave",
            Self::LocalHandOff => "local hand-off",
        }
    }
}

/// The expiry text names the waiting stage, the stream and the idle time since
/// the last progress. The leading text stays stable for log matchers.
fn expired_message(stage: RecoveryStage, partition: u32, generation: u64, idle_ms: u128) -> String {
    format!(
        "owner replay deadline expired: stage={}, stream={partition}/{generation}, idle_ms={idle_ms}",
        stage.as_str()
    )
}

/// One replay run's shared connect/read deadline and cancellation.
///
/// All retained-stream producers share one control. A page read uses the
/// current shared deadline for every binding instead of re-arming the full
/// connect timeout per binding; a successful page or completed recovery wave
/// extends the deadline for the next step, while a final failure cancels the
/// other producers so they do not start another blocking wait.
pub(crate) struct RecoveryControl {
    timeout: Duration,
    state: parking_lot::Mutex<RecoveryState>,
}

struct RecoveryState {
    deadline: Instant,
    last_progress: Instant,
    cancelled: bool,
    first_error: Option<TcpError>,
}

impl RecoveryControl {
    pub(crate) fn new(timeout: Duration) -> Self {
        let timeout = timeout.max(Duration::from_millis(1));
        let now = Instant::now();
        Self {
            timeout,
            state: parking_lot::Mutex::new(RecoveryState {
                deadline: now + timeout,
                last_progress: now,
                cancelled: false,
                first_error: None,
            }),
        }
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.state.lock().deadline
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.state.lock().cancelled
    }

    pub(crate) fn cancel_with(&self, error: &TcpError) {
        let mut state = self.state.lock();
        state.cancelled = true;
        if state.first_error.is_none() {
            state.first_error = Some(error.duplicate());
        }
    }

    pub(crate) fn progressed(&self) {
        let mut state = self.state.lock();
        if !state.cancelled {
            let now = Instant::now();
            state.deadline = now + self.timeout;
            state.last_progress = now;
        }
    }

    fn cancelled_failure_for(state: &RecoveryState) -> TcpError {
        if let Some(error) = &state.first_error {
            return error.duplicate();
        }
        TcpError::with_kind(
            io::ErrorKind::Interrupted,
            "owner replay cancelled after another stream failed",
        )
    }

    fn expired_failure_for(
        state: &RecoveryState,
        stage: RecoveryStage,
        partition: u32,
        generation: u64,
    ) -> TcpError {
        let idle_ms = state.last_progress.elapsed().as_millis();
        TcpError::with_kind(
            io::ErrorKind::TimedOut,
            expired_message(stage, partition, generation, idle_ms),
        )
    }

    /// The stored cancellation failure, or the expiry failure for the stage
    /// that was waiting.
    pub(crate) fn failure(
        &self,
        stage: RecoveryStage,
        partition: u32,
        generation: u64,
    ) -> TcpError {
        let state = self.state.lock();
        if state.cancelled {
            Self::cancelled_failure_for(&state)
        } else {
            Self::expired_failure_for(&state, stage, partition, generation)
        }
    }

    /// The stored cancellation failure without an expiry stage.
    pub(crate) fn cancelled_failure(&self) -> TcpError {
        let state = self.state.lock();
        Self::cancelled_failure_for(&state)
    }

    /// Return the failure when the control is cancelled or its deadline has
    /// expired, naming the stage that was waiting.
    pub(crate) fn check(
        &self,
        stage: RecoveryStage,
        partition: u32,
        generation: u64,
    ) -> Option<TcpError> {
        let state = self.state.lock();
        if state.cancelled {
            return Some(Self::cancelled_failure_for(&state));
        }
        if Instant::now() >= state.deadline {
            return Some(Self::expired_failure_for(
                &state, stage, partition, generation,
            ));
        }
        None
    }

    /// Complete one healthy wave under a single state lock: either return the
    /// stored failure if cancellation won, or extend and return the deadline.
    fn complete_wave(&self) -> Result<Instant, TcpError> {
        let mut state = self.state.lock();
        if state.cancelled {
            return Err(Self::cancelled_failure_for(&state));
        }
        let now = Instant::now();
        state.deadline = now + self.timeout;
        state.last_progress = now;
        Ok(state.deadline)
    }
}

/// Complete one healthy recovery wave: extend the shared inactivity deadline
/// and return the refreshed deadline. A cancelled control returns its stored
/// primary failure without extending.
fn wave_done(control: &RecoveryControl) -> Result<Instant, TcpError> {
    control.complete_wave()
}

/// One failed page read. `retryable` marks the only class a second read may
/// replace; `failed_lease` is the exact lease the attempt used, so the retry
/// retires that object instead of letting the pool reuse it.
struct RecoveryAttemptError {
    error: TcpError,
    retryable: bool,
    failed_lease: Option<Arc<LiveControllerLease>>,
}

impl From<TcpError> for RecoveryAttemptError {
    fn from(error: TcpError) -> Self {
        Self::fatal(error)
    }
}

impl RecoveryAttemptError {
    fn fatal(error: TcpError) -> Self {
        Self {
            error,
            retryable: false,
            failed_lease: None,
        }
    }

    /// Carry the lease this attempt used, so the retry retires exactly it.
    fn with_lease(mut self, lease: &Arc<LiveControllerLease>) -> Self {
        self.failed_lease = Some(lease.clone());
        self
    }

    /// Classify a local page-read failure. The probe runs only here, on the
    /// error path, and never replaces the controller of a live lease.
    fn io(error: io::Error, pool: &LiveControllerPool, nqn: &str) -> Self {
        let lost = crate::distributed::nvmeof::live_namespace::controller_lost(&error)
            || pool.entry_lost(nqn);
        let retry = retryable_lost_read(&error, lost);
        Self {
            error: TcpError::component(error),
            retryable: retry,
            failed_lease: None,
        }
    }

    /// Classify a live queue failure. Only its typed `Io` cause can name a
    /// lost controller; other queue verdicts stay fatal.
    fn live_io(error: LiveIoError, pool: &LiveControllerPool, nqn: &str) -> Self {
        match error {
            LiveIoError::Io(error) => Self::io(error, pool, nqn),
            other => Self::fatal(TcpError::component(other)),
        }
    }
}

impl Client {
    /// Replay whole WAL groups. `next` is a WAL byte offset, not a receipt ordinal.
    /// Runs during bounded open/recovery, never on the shared read reactor.
    ///
    /// A page read that fails because the controller it used is verifiably not
    /// live is retried once on a fresh connection: the controller a killed
    /// coordinator left behind can still pin the subsystem an owner restart has
    /// replaced. The page is retried, never the database. The owner's verdicts
    /// (epoch, receipt, frame and sealed-end checks) are never retried.
    pub fn replay_live_wal_page(
        &mut self,
        authority_epoch: u64,
        source_epoch: u64,
        from: u64,
        limit: usize,
        require_end: u64,
    ) -> Result<RecoveryPage, TcpError> {
        let timeout = self
            .live_config
            .as_ref()
            .map_or(Duration::from_secs(30), |config| {
                Duration::from_millis(config.connect_timeout_ms)
            });
        let control = RecoveryControl::new(timeout);
        self.replay_live_wal_page_controlled(
            authority_epoch,
            source_epoch,
            from,
            limit,
            require_end,
            &control,
        )
    }

    pub(crate) fn replay_live_wal_page_controlled(
        &mut self,
        authority_epoch: u64,
        source_epoch: u64,
        from: u64,
        limit: usize,
        require_end: u64,
        control: &RecoveryControl,
    ) -> Result<RecoveryPage, TcpError> {
        let cursor = usize::try_from(from)
            .map_err(|_| TcpError::new("replay offset exceeds address space"))?;
        if limit == 0 || limit > 1024 {
            return Err(TcpError::new("invalid recovery page limit"));
        }
        // I9, opt-in: under the `committed_witness` contract the replay cut is
        // the committed-prefix witness, not the owner's CRC-valid scan end. A
        // frame above it was never acknowledged, so no page may carry it into
        // the index. A front above the witness is an inconsistency: fail closed
        // instead of replaying an unbounded suffix. Under the default `native`
        // contract the cut is absent and replay keeps the owner's contiguous
        // CRC-valid prefix, exactly as native Tidehunter does.
        let through = self.live_committed_end(source_epoch);
        if let Some(end) = through {
            if require_end > end || from > end {
                return Err(TcpError::new(format!(
                    "live replay front {require_end} is above the committed witness {end}"
                )));
            }
            if from == end {
                return Ok(RecoveryPage {
                    batches: Vec::new(),
                    next: None,
                });
            }
        }
        let config = self
            .live_config
            .clone()
            .ok_or_else(|| TcpError::new("live NVMe is not configured"))?;
        let pool = self
            .live_pool
            .clone()
            .ok_or_else(|| TcpError::new("live controller pool unavailable"))?;
        // One batch is the largest retained unit, so its encoded bytes bound a
        // single frame. The page byte budget itself is the owner's
        // `max_frame_bytes`: it stops a page at `max_frame_bytes - 32` of frame
        // bytes, and the client re-checks that total below. Sizing the page by
        // `max_inflight_bytes / batch_limits.max_encoded_bytes` instead charged
        // every page for a worst-case batch, which collapsed a page of small
        // batches to a handful of batches and made replay pay a control round
        // trip per few kilobytes. Adjacent frames are still read as one SQE:
        // `LiveIo::plan_reads` merges contiguous ranges.
        let per_batch = self
            .expected
            .batch_limits
            .max_encoded_bytes
            .saturating_add(8);
        let page_limit = limit.min(self.page_limit).min(256);
        // The owner incarnation this reopen sees. The first page attempt may
        // adopt a leftover controller only when its durable intent was created
        // against this same owner process.
        let owner_incarnation = Some(self.connected_status().incarnation);
        let mut attempts = 0;
        let mut last_retryable = None;
        let stream_partition = self.expected.partition;
        let result = loop {
            if control.cancelled() {
                break Err(control.cancelled_failure());
            }
            if Instant::now() >= control.deadline() {
                break Err(last_retryable.take().unwrap_or_else(|| {
                    control.failure(
                        RecoveryStage::OwnerPageRequest,
                        stream_partition,
                        source_epoch,
                    )
                }));
            }
            attempts += 1;
            let adoption = if attempts == 1 {
                ControllerAdoption::Recovery { owner_incarnation }
            } else {
                // The retry follows a verified loss: always connect fresh.
                ControllerAdoption::Fresh { owner_incarnation }
            };
            match self.replay_live_wal_page_attempt(
                authority_epoch,
                source_epoch,
                from,
                require_end,
                through,
                page_limit,
                per_batch,
                cursor,
                &config,
                &pool,
                adoption,
                control,
            ) {
                Ok(page) => break Ok(page),
                Err(RecoveryAttemptError {
                    error,
                    retryable: true,
                    failed_lease,
                }) if attempts < RECOVERY_PAGE_ATTEMPTS => {
                    last_retryable = Some(error);
                    // The failed attempt released its epoch pin before this
                    // point. Retire the exact lease it used: a liveness probe
                    // can read live again and veto a generic eviction, after
                    // which the pool would reuse the failed lease. Retiring a
                    // different lease another lane cached is forbidden.
                    if let Some(lease) = failed_lease {
                        let teardown =
                            super::controller_teardown_deadline(config.connect_timeout_ms);
                        let result = if lease.expected_paths() > 1 {
                            pool.evict_archive_paths(&lease, teardown)
                        } else {
                            pool.evict_lease(&lease, teardown)
                        };
                        if let Err(error) = result {
                            break Err(TcpError::with_kind(
                                io::ErrorKind::ConnectionAborted,
                                format!(
                                    "live recovery could not retire its failed controller: {error}"
                                ),
                            ));
                        }
                    }
                }
                Err(RecoveryAttemptError { error, .. }) => break Err(error),
            }
        };
        match result {
            Ok(page) => {
                control.progressed();
                Ok(page)
            }
            Err(error) => {
                control.cancel_with(&error);
                self.broken = true;
                if let Some(counters) = &self.live_counters {
                    counters.record_error();
                }
                Err(error)
            }
        }
    }

    /// One page request and its read. Every epoch pin this attempt takes is
    /// released before it returns, so a retry never overlaps an old pin.
    #[allow(clippy::too_many_arguments)]
    fn replay_live_wal_page_attempt(
        &mut self,
        authority_epoch: u64,
        source_epoch: u64,
        from: u64,
        require_end: u64,
        through: Option<u64>,
        page_limit: usize,
        per_batch: usize,
        cursor: usize,
        config: &LiveClientConfig,
        pool: &LiveControllerPool,
        adoption: ControllerAdoption,
        control: &RecoveryControl,
    ) -> Result<RecoveryPage, RecoveryAttemptError> {
        if let Some(counters) = &self.live_counters {
            counters.record_metadata_request();
        }
        let page = {
            let _control = LiveReadTiming::start(&self.live_counters, LiveTimingStage::Control);
            let response = self
                .request(super::Request::ReplayLiveWal {
                    authority_epoch,
                    source_epoch,
                    from,
                    limit: page_limit,
                    require_end,
                    through,
                })
                .map_err(RecoveryAttemptError::fatal)?;
            self.validate_live_recovery_page(
                response,
                authority_epoch,
                source_epoch,
                cursor,
                page_limit,
            )
            .map_err(RecoveryAttemptError::fatal)?
        };
        let token = page.epoch_pin_token;
        let read = self.read_live_recovery_records(
            &page,
            authority_epoch,
            config,
            pool,
            per_batch,
            source_epoch,
            adoption,
            control,
        );
        if let Some(counters) = &self.live_counters {
            counters.record_metadata_request();
        }
        let release = {
            let _control = LiveReadTiming::start(&self.live_counters, LiveTimingStage::Control);
            self.release_live_epoch_pin(authority_epoch, token)
        };
        match (read, release) {
            (Ok(batches), Ok(())) => Ok(RecoveryPage {
                batches,
                next: page.next,
            }),
            (Err(error), Ok(())) => Err(error),
            (Err(mut error), Err(cleanup)) => {
                // An unreleased pin forbids the retry: the next page could
                // conflict with the owner's drain of the old pin.
                error.error = TcpError::new(format!(
                    "{}; live recovery pin release failed: {cleanup}",
                    error.error
                ));
                error.retryable = false;
                error.failed_lease = None;
                Err(error)
            }
            (Ok(_), Err(error)) => Err(RecoveryAttemptError::fatal(error)),
        }
    }

    /// Read every binding of one validated page. Each binding opens through the
    /// attempt's recovery connection and releases its lease before the caller's
    /// page pin.
    #[allow(clippy::too_many_arguments)]
    fn read_live_recovery_records(
        &mut self,
        page: &LiveRecoveryPage,
        authority_epoch: u64,
        config: &LiveClientConfig,
        pool: &LiveControllerPool,
        per_batch: usize,
        source_epoch: u64,
        adoption: ControllerAdoption,
        control: &RecoveryControl,
    ) -> Result<Vec<(CompleteBatch, DurableBatch)>, RecoveryAttemptError> {
        // The owner stops a page at `max_frame_bytes - 32` of frame bytes, and
        // returns a first group that exceeds that bound whole, so a legitimate
        // page holds at most one frame plus one group of frame bytes. Mirror
        // that rule so a peer cannot hand the merge unbounded retained bytes:
        // the page count no longer supplies the byte bound.
        let page_budget = self
            .frame_limit
            .saturating_add(self.expected.group_limits.max_encoded_bytes);
        let mut page_bytes = 0usize;
        for entry in &page.entries {
            page_bytes = page_bytes
                .checked_add(usize::try_from(entry.len).map_err(TcpError::component)?)
                .ok_or_else(|| TcpError::new("live recovery page exceeds its byte budget"))?;
        }
        if page_bytes > page_budget {
            return Err(RecoveryAttemptError::fatal(TcpError::new(
                "live recovery page exceeds its byte budget",
            )));
        }
        let mut batches = Vec::with_capacity(page.entries.len());
        let mut index = 0;
        while index < page.entries.len() {
            if let Some(error) = control.check(
                RecoveryStage::ArchiveWave,
                self.expected.partition,
                source_epoch,
            ) {
                return Err(RecoveryAttemptError::fatal(error));
            }
            let first = &page.entries[index];
            let binding = &first.binding;
            let generation = first.segment.epoch;
            let file = first.segment.file_index;
            let (target, access, archived) = if generation == authority_epoch
                || self.live_config.is_none()
            {
                let target = LiveConnectTarget {
                    path: 0,
                    nqn: binding.nqn.clone(),
                    uuid: binding.uuid,
                    nsid: binding.nsid,
                    bytes: binding.bytes,
                    block_size: binding.block_size,
                    address: binding.address.clone(),
                    service: binding.service,
                    transport: binding.transport,
                    geometry: config.queue_geometry,
                };
                let access = if binding.readonly {
                    LiveNamespaceAccess::ReadOnly
                } else {
                    LiveNamespaceAccess::ReadWrite
                };
                (target, access, false)
            } else {
                let archive = self.live_archive(authority_epoch).ok_or_else(|| {
                    RecoveryAttemptError::fatal(TcpError::new("live archive snapshot is not open"))
                })?;
                let archive_binding = archive.resolve(generation, file).ok_or_else(|| {
                    RecoveryAttemptError::fatal(TcpError::new(format!(
                        "live WAL file ({generation}, {file}) is not in the archive snapshot"
                    )))
                })?;
                let target = LiveConnectTarget {
                    path: 0,
                    nqn: archive_binding.nqn.clone(),
                    uuid: archive_binding.uuid,
                    nsid: archive_binding.nsid,
                    bytes: archive_binding.bytes,
                    block_size: binding.block_size,
                    address: archive_binding.address.clone(),
                    service: archive_binding.service,
                    transport: archive_binding.transport,
                    geometry: archive_binding.geometry,
                };
                (target, LiveNamespaceAccess::ReadOnly, true)
            };
            #[cfg(any(test, feature = "test-utils"))]
            if self.live_write_local_fixture {
                // Use the real namespace I/O and CRC checks without a kernel target.
                pool.cache_local_shared_namespace(
                    &target,
                    &config.host_nqn,
                    config.host_id,
                    &first.segment.path,
                )
                .map_err(|error| RecoveryAttemptError::io(error, pool, &target.nqn))?;
            }
            let local_fixture = {
                #[cfg(any(test, feature = "test-utils"))]
                {
                    self.live_write_local_fixture
                }
                #[cfg(not(any(test, feature = "test-utils")))]
                {
                    false
                }
            };
            let setup = LiveReadTiming::start(&self.live_counters, LiveTimingStage::NamespaceSetup);
            let (leases, acquisition) = if archived {
                let paths = if local_fixture {
                    1
                } else {
                    u32::from(config.archive_paths())
                };
                let mut leases = Vec::with_capacity(paths as usize);
                let mut acquisition = LivePoolAcquisition::Reused;
                for path in 0..paths {
                    let mut path_target = target.clone();
                    path_target.path = path;
                    let (lease, path_acquisition, _) = pool
                        .acquire_shared_with_paths(
                            &path_target,
                            &config.host_nqn,
                            config.host_id,
                            access,
                            adoption,
                            paths,
                            control.deadline(),
                        )
                        .map_err(|error| {
                            let attempt = RecoveryAttemptError::io(error, pool, &target.nqn);
                            if let Some(first) = leases.first() {
                                attempt.with_lease(first)
                            } else {
                                attempt
                            }
                        })?;
                    if matches!(path_acquisition, LivePoolAcquisition::Connected) {
                        acquisition = LivePoolAcquisition::Connected;
                    }
                    leases.push(lease);
                }
                if paths > 1 && !local_fixture {
                    leases[0]
                        .set_subsystem_iopolicy("round-robin")
                        .map_err(|error| {
                            let teardown =
                                super::controller_teardown_deadline(config.connect_timeout_ms);
                            let _ = pool.evict_archive_paths(&leases[0], teardown);
                            RecoveryAttemptError::fatal(TcpError::with_kind(
                                error.kind(),
                                format!("archive subsystem iopolicy: {error}"),
                            ))
                        })?;
                }
                (leases, acquisition)
            } else {
                let (lease, acquisition) = pool
                    .acquire_file(
                        &target,
                        &config.host_nqn,
                        config.host_id,
                        access,
                        // The first attempt adopts only a controller its intent
                        // records against this owner incarnation; a retry always
                        // retires and connects fresh.
                        adoption,
                        control.deadline(),
                        (first.segment.partition, generation, file),
                    )
                    .map(|(lease, acquisition, _)| (lease, acquisition))
                    .map_err(|error| RecoveryAttemptError::io(error, pool, &target.nqn))?;
                (vec![lease], acquisition)
            };
            let lease = leases.first().ok_or_else(|| {
                RecoveryAttemptError::fatal(TcpError::new("live controller lease missing"))
            })?;
            let (namespace, observed) = lease
                .namespace(target.nsid, target.uuid, access, control.deadline())
                .map_err(|error| {
                    RecoveryAttemptError::io(error, pool, &target.nqn).with_lease(lease)
                })?;
            drop(setup);
            if let Some(counters) = &self.live_counters
                && matches!(acquisition, LivePoolAcquisition::Connected)
            {
                counters.record_namespace_connect();
            }
            if let Some(metrics) = &self.live_metrics {
                metrics.record_route(LiveRouteEvidence {
                    transport: observed.transport,
                    address: target.address.clone(),
                    service: target.service,
                    host_nqn: config.host_nqn.clone(),
                    host_id: config.host_id,
                    writer: None,
                    namespace_identity: LiveNamespaceIdentity {
                        namespace_path: observed.namespace_path.clone(),
                        controller_instance: lease.controller_instance(),
                        nqn: observed.nqn.clone(),
                        uuid: observed.uuid,
                        nsid: observed.nsid,
                        bytes: observed.bytes,
                        block_size: observed.block_size,
                        controller: lease.evidence(),
                    },
                });
            }
            let mut io = LiveIo::new_exclusive(
                namespace,
                config.max_inflight_requests,
                config.max_inflight_bytes,
                false,
            )
            .map_err(TcpError::component)
            .map_err(RecoveryAttemptError::fatal)?;
            while index < page.entries.len() && page.entries[index].binding == *binding {
                if let Some(error) = control.check(
                    RecoveryStage::ArchiveWave,
                    self.expected.partition,
                    source_epoch,
                ) {
                    return Err(RecoveryAttemptError::fatal(error));
                }
                let start = index;
                let mut ranges = Vec::new();
                let mut charge = 0usize;
                let validation =
                    LiveReadTiming::start(&self.live_counters, LiveTimingStage::Validation);
                while index < page.entries.len()
                    && page.entries[index].binding == *binding
                    && ranges.len() < config.max_inflight_requests
                {
                    let entry = &page.entries[index];
                    let len = usize::try_from(entry.len).map_err(TcpError::component)?;
                    if len > per_batch {
                        return Err(RecoveryAttemptError::fatal(TcpError::new(
                            "live recovery frame exceeds batch limit",
                        )));
                    }
                    let block = binding.block_size as usize;
                    let offset_in_block = (entry.offset % u64::from(binding.block_size)) as usize;
                    let aligned = offset_in_block
                        .checked_add(len)
                        .and_then(|n| n.checked_add(block - 1))
                        .map(|n| n / block * block)
                        .ok_or_else(|| TcpError::new("live recovery range overflow"))?;
                    let next_charge = charge
                        .checked_add(aligned)
                        .and_then(|n| n.checked_add(block.max(4096) - 1))
                        .and_then(|n| n.checked_add(len))
                        .ok_or_else(|| TcpError::new("live recovery charge overflow"))?;
                    if next_charge > config.max_inflight_bytes {
                        if ranges.is_empty() {
                            return Err(RecoveryAttemptError::fatal(TcpError::new(
                                "live recovery frame exceeds queue byte budget",
                            )));
                        }
                        break;
                    }
                    charge = next_charge;
                    ranges.push((entry.offset, len));
                    index += 1;
                }
                drop(validation);
                let before = io.stats();
                let wave_deadline = Instant::now() + Duration::from_millis(config.io_timeout_ms);
                match io
                    .submit_reads(1, &ranges, wave_deadline)
                    .map_err(|error| {
                        RecoveryAttemptError::live_io(error, pool, &target.nqn).with_lease(lease)
                    })? {
                    LiveSubmitOutcome::Submitted => {}
                    LiveSubmitOutcome::Full => {
                        return Err(RecoveryAttemptError::fatal(TcpError::new(
                            "live recovery admission is full",
                        )));
                    }
                }
                let read_io = LiveReadTiming::start(&self.live_counters, LiveTimingStage::ReadIo);
                let records = loop {
                    let now = Instant::now();
                    if let Some(error) = control.check(
                        RecoveryStage::ArchiveWave,
                        self.expected.partition,
                        source_epoch,
                    ) {
                        let _ = io.shutdown();
                        return Err(RecoveryAttemptError::fatal(error));
                    }
                    if now >= wave_deadline {
                        let _ = io.shutdown();
                        return Err(RecoveryAttemptError::fatal(TcpError::with_kind(
                            io::ErrorKind::TimedOut,
                            "live recovery wave deadline expired",
                        )));
                    }
                    let completions = match io.progress() {
                        Ok(completions) => completions,
                        Err(error) => {
                            let _ = io.shutdown();
                            if let Some(counters) = &self.live_counters {
                                record_read_io_stats(counters, &before, &io.stats(), true);
                            }
                            return Err(RecoveryAttemptError::live_io(error, pool, &target.nqn)
                                .with_lease(lease));
                        }
                    };
                    if let Some(completion) = completions.into_iter().next() {
                        if let Some(counters) = &self.live_counters {
                            record_read_io_stats(counters, &before, &io.stats(), true);
                        }
                        if completion.id != 1 {
                            return Err(RecoveryAttemptError::fatal(TcpError::new(
                                "unexpected live recovery completion",
                            )));
                        }
                        break match completion.result {
                            Ok(LiveIoResult::Reads(records)) => records,
                            Ok(LiveIoResult::Written | LiveIoResult::Flushed) => {
                                return Err(RecoveryAttemptError::fatal(TcpError::new(
                                    "unexpected live recovery write",
                                )));
                            }
                            Err(LiveIoError::Io(error)) => {
                                return Err(RecoveryAttemptError::io(error, pool, &target.nqn)
                                    .with_lease(lease));
                            }
                            Err(error) => {
                                return Err(RecoveryAttemptError::fatal(TcpError::component(
                                    error,
                                )));
                            }
                        };
                    }
                    std::thread::yield_now();
                };
                drop(read_io);
                // The queue stats are cumulative, so use a new queue per wave.
                drop(io);
                if records.len() != index - start {
                    return Err(RecoveryAttemptError::fatal(TcpError::new(
                        "live recovery result count mismatch",
                    )));
                }
                let validation =
                    LiveReadTiming::start(&self.live_counters, LiveTimingStage::Validation);
                for (entry, frame) in page.entries[start..index].iter().zip(records) {
                    let payload = exact_frame_payload(&frame).map_err(TcpError::component)?;
                    let batch = CompleteBatch::decode_owned(
                        &self.shape,
                        payload.to_vec(),
                        self.expected.batch_limits,
                    )
                    .map_err(TcpError::component)?;
                    if batch.version().epoch != source_epoch {
                        return Err(RecoveryAttemptError::fatal(TcpError::new(
                            "live recovery source epoch mismatch",
                        )));
                    }
                    let durable =
                        self.check_receipt(&batch, Receipt::from_durable(entry.receipt))?;
                    batches.push((batch, durable));
                }
                drop(validation);
                wave_done(control).map_err(RecoveryAttemptError::fatal)?;
                if index < page.entries.len() && page.entries[index].binding == *binding {
                    let setup =
                        LiveReadTiming::start(&self.live_counters, LiveTimingStage::NamespaceSetup);
                    io = LiveIo::new_exclusive(
                        lease
                            .namespace(target.nsid, target.uuid, access, control.deadline())
                            .map_err(|error| {
                                RecoveryAttemptError::io(error, pool, &target.nqn).with_lease(lease)
                            })?
                            .0,
                        config.max_inflight_requests,
                        config.max_inflight_bytes,
                        false,
                    )
                    .map_err(TcpError::component)
                    .map_err(RecoveryAttemptError::fatal)?;
                    drop(setup);
                } else {
                    break;
                }
            }
            // Each queue and its namespace FD retire before the page pin;
            // Rust drops `io` (declared after `leases`) first.
        }
        Ok(batches)
    }
}

fn exact_frame_payload(frame: &[u8]) -> Result<&[u8], TcpError> {
    let payload = CrcFrame::read_from_slice(frame, 0)
        .map_err(|_| TcpError::new("invalid live recovery CRC frame"))?;
    if payload.len().checked_add(8) != Some(frame.len()) {
        return Err(TcpError::new("live recovery frame length mismatch"));
    }
    Ok(payload)
}

#[cfg(test)]
#[path = "live_recovery_tests.rs"]
mod tests;
