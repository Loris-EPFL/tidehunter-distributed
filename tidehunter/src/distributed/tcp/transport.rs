//! Transport selection and the per-connection progress counters of the control
//! sessions.

use serde::{Deserialize, Serialize};

/// Transport selection is explicit and never downgraded: `Tcp` authenticates
/// and encrypts with mutual TLS; `TcpTrusted` is the explicit
/// trusted-network/no-TLS mode. A no-TLS mode has no confidentiality or
/// cryptographic peer authentication and is only for an isolated network;
/// WAL integrity, fencing and durability checks remain. Never compare across
/// the two security classes as an isolated network effect.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Transport {
    #[default]
    Tcp,
    /// Explicit opt-in: plain TCP. It requires empty TLS credential paths and
    /// is never a default or fallback.
    TcpTrusted,
}

impl Transport {
    /// True for the explicit trusted-network/no-TLS mode: no TLS
    /// configuration, certificate or ALPN exists.
    #[must_use]
    pub fn is_native(&self) -> bool {
        matches!(self, Self::TcpTrusted)
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::TcpTrusted => "tcp-trusted",
        }
    }

    pub(super) fn alpn(&self) -> Vec<u8> {
        format!("tidehunter-{}-v{}", self.label(), super::PROTOCOL).into_bytes()
    }
}
