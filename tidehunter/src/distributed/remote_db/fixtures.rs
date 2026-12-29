//! Opens over the ordinary-file live I/O fixture and with an injected failure,
//! for tests and external harnesses. No kernel controller or physical NVMe
//! device is qualified by these routes.

use super::hooks::OpenHooks;
use super::{LocalDbError, RemoteDatabase, RemoteDatabaseConfig};
use crate::key_shape::KeyShape;
use crate::metrics::Metrics;
use std::path::Path;
use std::sync::Arc;

impl RemoteDatabase {
    /// `open` over the rootless ordinary-file live I/O fixture (`buffered`
    /// selects buffered fixture I/O). Every client created during open selects
    /// the fixture before any live I/O, so WAL replay during open and later
    /// reads of earlier files use it too.
    pub(crate) fn open_with_local_live_fixture(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        buffered: bool,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(
            path,
            shape,
            config,
            Metrics::new(),
            OpenHooks::local_fixture(buffered),
        )
    }

    /// [`Self::open_with_local_live_fixture`] with caller-owned metrics, so a
    /// local benchmark can scrape the engine gauges from its own registry.
    #[cfg(feature = "test-utils")]
    pub(crate) fn open_with_local_live_fixture_metrics(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        buffered: bool,
        metrics: Arc<Metrics>,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(
            path,
            shape,
            config,
            metrics,
            OpenHooks::local_fixture(buffered),
        )
    }

    /// Exercise a coordinator failure after a durable Preparing epoch and a
    /// strict subset of node fences. No serving handle can escape this path.
    #[cfg(test)]
    pub(crate) fn open_fail_after_fences(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
        successful_fences: usize,
    ) -> Result<Self, LocalDbError> {
        if successful_fences == 0 || successful_fences >= config.endpoints.len() {
            return Err(LocalDbError::new(
                "fault injection needs a strict nonempty subset of fences",
            ));
        }
        Self::open_inner_with(
            path,
            shape,
            config,
            metrics,
            OpenHooks::fail_after_fences(successful_fences),
        )
    }
}
