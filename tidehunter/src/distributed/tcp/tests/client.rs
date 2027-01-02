//! Test control of a client session and the exchange faults of maintenance
//! sessions.

use super::super::*;

/// fails one kind of exchange of the maintenance sessions.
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

impl OwnerFault {
    pub(crate) fn fire(&self) -> TcpError {
        // Relaxed: the test reads it after the pass returned.
        self.fired.fetch_add(1, Ordering::Relaxed);
        TcpError::with_kind(self.kind, self.message)
    }
}

impl Client {
    /// Break the control session, as a failed exchange does. A test whose
    /// control client also wrote drops the writer, which a control client of
    /// the read service never has.
    pub(crate) fn break_session_for_test(&mut self) {
        self.live_writer = None;
        self.broken = true;
    }

    /// Connect with a `SessionProbe` as the session's first request.
    ///
    /// Test handle on the probe handshake: the probe is answered inline, so
    /// this constructor succeeds while the owner's control queue or flusher is
    /// parked. Production code reaches the same path through
    /// `connect_shared::connect_probe`.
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

    /// Whether this client retains a locally usable session, not a live peer
    /// health probe. A broken client returns `None`: its underlying session may
    /// have been aborted or merely marked unusable, so absence is not proven.
    pub(crate) fn session_present(&self) -> Option<bool> {
        (!self.broken).then_some(true)
    }
}

impl Request {
    /// A plain lease of a new call.
    pub(crate) fn lease(epoch: u64) -> Self {
        Self::LeaseLiveExtent {
            epoch,
            request: rand::random(),
        }
    }
}

impl TlsFiles {
    pub(crate) fn client_config(&self) -> Result<Arc<ClientConfig>, TcpError> {
        self.client_config_with_identity()?
            .config
            .ok_or_else(|| TcpError::new("trusted-network transport has no TLS client config"))
    }
}

impl TcpError {
    /// True when the owner refused a current-generation file at the per-owner
    /// cap. The request changed nothing.
    pub(crate) fn is_current_file_cap_exhausted(&self) -> bool {
        self.current_file_cap
    }
}
