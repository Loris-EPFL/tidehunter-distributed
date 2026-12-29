//! Client-side transport facts: how long a connection took to set up, and the
//! credential snapshot it is opened with.

use std::sync::Arc;

use rustls::ClientConfig;

/// Primary setup spans exclude shared TLS parsing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ClientConnectProfile {
    pub connect_ns: u64,
    pub tls_ns: u64,
    /// Fresh status RPC; reuse also includes certificate/control revalidation.
    pub status_ns: u64,
}

/// Transport config and optional TLS identity built from one credential snapshot.
#[derive(Clone)]
pub(crate) struct ClientTlsConfig {
    pub config: Option<Arc<ClientConfig>>,
}
