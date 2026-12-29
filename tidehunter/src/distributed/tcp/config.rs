//! Owner, TLS and transport settings, and the time budgets of requests.

use super::*;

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
    pub wal_member_read_policy: crate::distributed::storage::WalMemberReadPolicy,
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
    pub live_target: Option<crate::distributed::nvmeof::LiveTargetConfig>,
}

impl NodeConfig {
    /// Validate static owner settings without opening files, sockets or nvmet.
    pub fn validate(&self) -> Result<(), TcpError> {
        self.validated_shape()?;
        if let Some(target) = &self.live_target {
            crate::distributed::nvmeof::live_target::validate_config(target)
                .map_err(TcpError::component)?;
        }
        Ok(())
    }

    pub(super) fn validated_shape(&self) -> Result<KeyShape, TcpError> {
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

pub(super) fn default_wal_prewrite() -> bool {
    true
}

pub(super) fn default_async_read_policy() -> crate::distributed::storage::WalMemberReadPolicy {
    crate::distributed::storage::WalMemberReadPolicy::Async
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
pub(super) const ARCHIVE_SHARD_BUDGET: Duration = Duration::from_secs(30);

/// What `Fence` gets on top of `LIFECYCLE_TIMEOUT` for the bytes it may still
/// have to write back: one second per this many, a slow disk. A stuck owner
/// still ends with a timeout error.
pub(super) const FENCE_SYNC_BYTES_PER_SECOND: u64 = 100 << 20;

/// What a fence adds to a time limit for writing back `unsynced_bytes`: the
/// client's deadline and the owner's flush barrier both grow by it.
pub(super) fn fence_write_back(unsynced_bytes: u64) -> Duration {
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
    pub(super) stopped: AtomicBool,
    pub(super) wake: WakeFd,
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

    pub(in crate::distributed) fn wake(&self) -> &WakeFd {
        &self.wake
    }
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

#[derive(Clone)]
pub(super) struct ServerTlsConfig {
    pub(super) config: Option<Arc<ServerConfig>>,
    pub(super) verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
}

impl TlsFiles {
    pub(super) fn trusted_mode(&self) -> Result<bool, TcpError> {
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
    pub(super) fn material(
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
    pub(super) fn server_config(&self) -> Result<ServerTlsConfig, TcpError> {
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
