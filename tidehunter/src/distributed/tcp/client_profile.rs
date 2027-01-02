//! The credential snapshot a client connection is opened with.

use std::sync::Arc;

use rustls::ClientConfig;

/// Transport config and optional TLS identity built from one credential snapshot.
#[derive(Clone)]
pub(crate) struct ClientTlsConfig {
    pub config: Option<Arc<ClientConfig>>,
}
