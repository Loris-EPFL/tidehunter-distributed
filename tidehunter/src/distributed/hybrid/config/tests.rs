//! Native configuration mapping.

use super::HybridIndexConfig;
use crate::compressed_batch::BatchCodec;
use crate::config::Config;
use crate::context::ReadType;
use crate::metrics::Metrics;
use crate::wal::position::{WalFileId, WalPosition};
use crate::wal::{PreparedWalWrite, Wal, WalWriter};
use std::time::Duration;

impl HybridIndexConfig {
    /// The exact native `Config::default()` index rows, not Sui's production
    /// values ([`Default`]). Tests use it for the native single-node geometry.
    pub(crate) fn native_default() -> Self {
        Self::from_native(&Config::default())
    }

    /// [`Default`] with 16 MiB index fragments, for tests that open a store.
    /// The mapper pre-faults whole fragments before it looks at a close
    /// request; with the production 1 GiB a test that closes soon after its
    /// open waits for that, past the join limit on a loaded host.
    pub(crate) fn for_tests() -> Self {
        Self {
            frag_size: 16 * 1024 * 1024,
            ..Self::default()
        }
    }
}
