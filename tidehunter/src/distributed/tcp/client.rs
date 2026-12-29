//! A persistent control session with one storage node.

use super::*;

/// Persistent multiplexed connection with explicit TLS or trusted-TCP mode.
/// Synchronous control APIs drive the same correlated protocol as the read owner.
/// Lost replies do not imply rejected writes; failed connections are not retried in place.
pub struct Client {
    pub(super) stream: reactor::Session,
    pub(super) expected: PartitionConfig,
    pub(super) shape: KeyShape,
    pub(super) timeout: Duration,
    pub(super) broken: bool,
    pub(super) frame_limit: usize,
    pub(super) max_reads: usize,
    pub(super) page_limit: usize,
    pub(super) reactor: reactor::ClientState,
    pub(super) connected_status: Option<NodeStatus>,
    pub(super) connect_profile: ClientConnectProfile,
    /// The authenticated route of this session, kept so the read lane can
    /// rebuild an aborted session on the same owner. It carries no pin state.
    pub(super) route: connect_shared::ReconnectRoute,
    pub(super) live_config: Option<LiveClientConfig>,
    pub(super) live_exports: Option<(u64, LiveExportInfo, u64)>,
    /// The archive map of one epoch. It never changes, so sessions of one
    /// owner share it.
    pub(super) live_archive: Option<Arc<live_control::ClientLiveArchive>>,
    /// The coordinator's archive open plan for this epoch, set from the fence
    /// prepare reports before the read lanes start.
    pub(super) archive_plan: Option<live_archive::ArchiveOpenPlan>,
    /// Test-only: unit fixtures that fake the owner's permanent export have no
    /// live target to grant a real pin, so the permanent read path uses a
    /// synthetic token. Never set in production.
    #[cfg(test)]
    pub(super) synthetic_permanent_pin: bool,
    /// Test-only injected control replies, consumed in order before the real
    /// exchange. Used to exercise coordinator protocol fallbacks without an
    /// owner.
    #[cfg(test)]
    pub(super) test_replies: std::collections::VecDeque<Result<Response, TcpError>>,
    /// Test-only requests answered by `test_replies`, in order.
    #[cfg(test)]
    pub(super) test_requests: Vec<Request>,
    /// Test-only: the exchange of this session that fails.
    #[cfg(test)]
    pub(crate) fault: Option<Arc<OwnerFault>>,
    /// Counts the control sessions of this client. A replaced session starts a
    /// new value, so a live read grant opened under the old session is never
    /// reused: the owner released that session's pins when it closed.
    pub(super) read_session: u64,
    pub(super) live_pool: Option<Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>>,
    pub(super) live_writer: Option<live_client::LiveWriteQueue>,
    pub(super) live_writer_closing: bool,
    pub(super) live_leased: live_client::LeasedWriter,
    pub(super) live_write_failed: bool,
    /// Distinct packed page writes the pack layout may keep in flight per
    /// extent. The default admits two, so a rewrite of an
    /// open page overlaps a write of a fresh page above it; one reproduces the
    /// single-page-write sequence exactly.
    pub(super) packed_page_inflight: usize,
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) live_write_local_fixture: bool,
    pub(super) live_counters:
        Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>>,
    pub(super) live_metrics: Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>>,
    pub(super) progress_wait: Option<progress_wait::ClientProgressWait>,
    /// The database's refusal flag, when this client is a write worker's
    /// client: set once an owner answered that this open no longer holds its
    /// generation. A resume and a queue connect read it.
    pub(super) superseded: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Resume a leased write after a transient transport break. The
    /// database config decides; a client that is not a write worker leaves it
    /// false, so a read or control client never rebuilds itself in place.
    pub(super) resume_writes: bool,
    /// The database's one DMA reaper. A resume that detaches a dead queue hands
    /// it here instead of draining it on the worker thread: `LiveIo::shutdown`
    /// is unbounded and the kernel keep-alive can hold a lost command.
    /// Capacity: one queue per owner worker; a full reaper fails the resume.
    pub(super) resume_reaper:
        Option<std::sync::mpsc::SyncSender<Option<live_client::LiveWriteQueue>>>,
    /// Test only: stand-in for the namespace-resolution wait on the write path.
    #[cfg(test)]
    pub(super) late_namespace_wait:
        Option<std::sync::Arc<dyn Fn(Instant) -> io::Result<()> + Send + Sync>>,
}

impl Client {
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
        Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>>,
        Option<Duration>,
        Option<Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>>,
        u64,
        Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>>,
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

    /// The session of a holder check or a durable-cut poller. `setup_within`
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

    pub(crate) fn connect_profile(&self) -> ClientConnectProfile {
        self.connect_profile
    }
    pub(super) fn request(&mut self, request: Request) -> Result<Response, TcpError> {
        #[cfg(test)]
        if let Some(reply) = self.test_replies.pop_front() {
            self.test_requests.push(request);
            return reply;
        }
        self.exchange_correlated(&request)
    }

    /// Drain the reply of an accepted asynchronous control request before
    /// closing the control session, bounded by `deadline`.
    pub(crate) fn drain_pending_control(&mut self, deadline: Instant) -> Result<(), TcpError> {
        self.drain_control(deadline)
    }
    pub(super) fn wrong_response<T>(
        &mut self,
        request: &str,
        detail: impl std::fmt::Display,
    ) -> Result<T, TcpError> {
        self.broken = true;
        Err(TcpError::new(format!(
            "{request} reply failed check: {detail}"
        )))
    }
    pub(super) fn wrong_variant<T>(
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
    pub(super) fn shape_sha256(yaml: &str) -> String {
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
    pub(super) fn check_status(
        &mut self,
        request: &str,
        status: NodeStatus,
    ) -> Result<NodeStatus, TcpError> {
        if status.partition != self.expected {
            return self.wrong_response(
                request,
                "partition differs from the client partition configuration",
            );
        }
        let owner_shape =
            crate::distributed::shape_compat::parse_shape(&status.shape_yaml, "owner status shape")
                .map_err(|error| TcpError::with_kind(error.kind(), error.to_string()))?;
        if crate::distributed::shape_compat::same_compatible(&owner_shape, &self.shape).is_err() {
            let expected_shape = self.shape.to_yaml().map_err(TcpError::component)?;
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
    /// [`Self::fence_to`], sent once more on a new session when this one broke
    /// before the reply arrived. The owner answers the repeated fence of the
    /// same holder; a refusal is returned as it is.
    pub(crate) fn fence_or_repeat(
        &mut self,
        epoch: u64,
        holder: [u8; 16],
        starts: Vec<(u64, ScanStart)>,
    ) -> Result<NodeStatus, TcpError> {
        match self.fence_to(epoch, holder, starts.clone()) {
            Err(error) if self.broken => {
                // An owner that cannot be reached, restarted or is still
                // fencing refuses the new session: the first error stands.
                if self
                    .rebuild_session(Instant::now() + self.timeout, 1)
                    .is_err()
                {
                    return Err(error);
                }
                self.fence_to(epoch, holder, starts)
            }
            result => result,
        }
    }

    pub fn fence_to(
        &mut self,
        epoch: u64,
        holder: [u8; 16],
        starts: Vec<(u64, ScanStart)>,
    ) -> Result<NodeStatus, TcpError> {
        let unsynced_bytes = self
            .connected_status
            .as_ref()
            .map_or(0, |status| status.unsynced_wal_bytes);
        match self.request(Request::Fence {
            epoch,
            holder,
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
    pub(super) fn check_receipt(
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
