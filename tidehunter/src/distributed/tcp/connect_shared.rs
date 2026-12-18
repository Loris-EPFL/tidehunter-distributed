//! Client construction: the transport session and its authenticated Status
//! handshake.
//!
//! Split out of `tcp.rs` to hold that file under its length ratchet. One
//! absolute deadline bounds the TCP connect, the transport handshake and the
//! Status reply. Every stage asks for the remaining budget, so a replacement
//! cannot outlive the read deadline that asked for it, and a stage that finds
//! no budget left returns `TimedOut` without touching the network.

use super::listener;
use super::progress_wait;
use super::reactor;
use super::{
    Client, ClientConnectProfile, ClientTlsConfig, HARD_FRAME_LIMIT, KeyShape, PartitionConfig,
    PollingPolicy, TcpError, TlsFiles, WakeFd, elapsed_ns, live_client,
};
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The immutable authenticated route of one client session, kept so the read
/// lane can rebuild an aborted session on the same owner. It carries no pin
/// state: the lifetime-export model removed the export pins.
#[derive(Clone)]
pub(super) struct ReconnectRoute {
    pub(super) endpoint: String,
    pub(super) tls: TlsFiles,
    pub(super) config: ClientTlsConfig,
    pub(super) timeout: Duration,
    pub(super) expected: PartitionConfig,
    pub(super) shape: KeyShape,
}

/// The time bounds and progress handle of one session setup.
pub(super) struct SessionSetup {
    /// Absolute bound for the connect, the transport handshake and Status.
    pub(super) deadline: Instant,
    /// The session's request policy, stored in the client and its route.
    pub(super) timeout: Duration,
    /// Durable-progress stop handle; `None` for every ordinary client.
    pub(super) progress: Option<Arc<WakeFd>>,
}

/// Connect an authenticated client and run its Status handshake.
///
/// `setup.deadline` bounds every stage, including the handshake exchange whose
/// own policy is the lifecycle deadline: the constructor caps it with the
/// remaining budget at that point and clears the cap before returning.
pub(super) fn connect(
    endpoint: &str,
    tls: &TlsFiles,
    client_config: ClientTlsConfig,
    expected: PartitionConfig,
    shape: &KeyShape,
    setup: SessionSetup,
) -> Result<Client, TcpError> {
    connect_session(
        endpoint,
        tls,
        client_config,
        expected,
        shape,
        setup,
        Handshake::Status,
    )
}

/// Connect with the storage-free resume handshake.
///
/// Only a write resume's session rebuild uses this: its first request is a
/// `SessionProbe`, answered inline by the reactor, so it never waits for the
/// owner's control queue or its owner-wide flush barrier. The tag ships with a
/// protocol bump; a peer that predates it refuses at the preface, so the resume
/// fails closed before any request.
pub(super) fn connect_probe(
    endpoint: &str,
    tls: &TlsFiles,
    client_config: ClientTlsConfig,
    expected: PartitionConfig,
    shape: &KeyShape,
    setup: SessionSetup,
) -> Result<Client, TcpError> {
    connect_session(
        endpoint,
        tls,
        client_config,
        expected,
        shape,
        setup,
        Handshake::SessionProbe,
    )
}

#[derive(Clone, Copy)]
enum Handshake {
    Status,
    SessionProbe,
}

fn connect_session(
    endpoint: &str,
    tls: &TlsFiles,
    client_config: ClientTlsConfig,
    expected: PartitionConfig,
    shape: &KeyShape,
    setup: SessionSetup,
    handshake: Handshake,
) -> Result<Client, TcpError> {
    let SessionSetup {
        deadline,
        timeout,
        progress,
    } = setup;
    if timeout.is_zero() || timeout > Duration::from_secs(300) {
        return Err(TcpError::new("invalid client timeout"));
    }
    if deadline.saturating_duration_since(Instant::now()).is_zero() {
        return Err(TcpError::with_kind(
            io::ErrorKind::TimedOut,
            "client session setup deadline expired",
        ));
    }
    let route = ReconnectRoute {
        endpoint: endpoint.to_owned(),
        tls: tls.clone(),
        config: client_config.clone(),
        timeout,
        expected: expected.clone(),
        shape: shape.clone(),
    };
    expected.validate().map_err(TcpError::component)?;
    let listener::ClientSession {
        session,
        connect_ns,
        tls_ns,
        fabric_ns,
    } = listener::open_client_session(endpoint, tls, client_config, deadline, progress.is_some())?;
    let shape = shape.clone();
    let mut client = Client {
        stream: session,
        expected,
        shape,
        timeout,
        broken: false,
        frame_limit: HARD_FRAME_LIMIT,
        max_reads: 256,
        page_limit: 1024,
        diagnostics: None,
        reactor: reactor::ClientState::default(),
        connected_status: None,
        connect_profile: ClientConnectProfile {
            connect_ns,
            tls_ns,
            fabric_ns,
            status_ns: 0,
            #[cfg(feature = "experimental-fabric")]
            fabric_open: None,
        },
        polling: PollingPolicy::Adaptive,
        route,
        live_config: None,
        live_exports: None,
        live_archive: None,
        archive_plan: None,
        read_session: 1,
        #[cfg(test)]
        synthetic_permanent_pin: false,
        #[cfg(test)]
        test_replies: std::collections::VecDeque::new(),
        #[cfg(test)]
        test_requests: Vec::new(),
        live_pool: None,
        live_writer: None,
        live_writer_closing: false,
        live_leased: live_client::LeasedWriter::default(),
        live_write_failed: false,
        frame_packing: crate::distributed::remote_db::FramePacking::Off,
        packed_page_inflight: crate::distributed::remote_db::PACKED_PAGE_INFLIGHT_DEFAULT,
        #[cfg(any(test, feature = "test-utils"))]
        live_write_local_fixture: false,
        live_counters: None,
        live_metrics: None,
        progress_wait: progress.map(progress_wait::ClientProgressWait::new),
        lease_validity: None,
        resume_writes: false,
        resume_reaper: None,
        #[cfg(test)]
        lifecycle_retries: 0,
        #[cfg(test)]
        late_namespace_wait: None,
    };
    let budget = deadline.saturating_duration_since(Instant::now());
    if budget.is_zero() {
        let exchange = match handshake {
            Handshake::Status => "Status",
            Handshake::SessionProbe => "SessionProbe",
        };
        return Err(TcpError::with_kind(
            io::ErrorKind::TimedOut,
            format!("client {exchange} deadline expired"),
        ));
    }
    let began = Instant::now();
    client.reactor.control_cap = Some(budget);
    let status = match handshake {
        Handshake::Status => client.status(),
        Handshake::SessionProbe => client.session_probe(),
    };
    client.reactor.control_cap = None;
    client.connected_status = Some(status?);
    client.connect_profile.status_ns = elapsed_ns(began);
    #[cfg(feature = "experimental-fabric")]
    {
        // Provider setup may defer bounded resources until its first CQ
        // progress, inside status rather than endpoint creation.
        client.connect_profile.fabric_open = client
            .stream
            .sock
            .fabric
            .as_ref()
            .map(tidehunter_fabric::Endpoint::open_profile);
    }
    Ok(client)
}
