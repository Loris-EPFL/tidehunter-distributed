//! Remote opens over the ordinary-file live I/O fixture, for tests and external
//! harnesses; never a hardware qualification route. The fixture is selected
//! before open replays the live WAL, so reopening a nonempty database never
//! touches the real route.

use super::{Db, Result};
use crate::distributed::remote_db::{RemoteDatabase, RemoteDatabaseConfig};
use crate::key_shape::KeyShape;
use std::path::Path;
use std::sync::Arc;

impl Db {
    /// The next write or batch of a remote database is submitted and then
    /// stays unconfirmed, in its caller, until the returned hold drops; later
    /// writes complete meanwhile. Drop the hold before the database, and before
    /// the outcome timeout of a write. `None` for a native database.
    #[cfg(feature = "test-utils")]
    pub fn hold_next_write_for_test(&self) -> Option<super::WriteHold> {
        match &self.backend {
            super::Backend::Native(_) => None,
            super::Backend::Remote(remote) => Some(remote.db.hold_next_write()),
        }
    }

    /// `open_remote` over the ordinary-file live I/O fixture (`buffered`
    /// selects buffered fixture I/O).
    #[cfg(feature = "test-utils")]
    pub fn open_remote_with_local_live_fixture(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
        buffered: bool,
    ) -> Result<Arc<Self>> {
        Self::open_remote_inner(path, shape, config, |path, shape, config| {
            RemoteDatabase::open_with_local_live_fixture(path, shape, config, buffered)
        })
    }

    /// [`Self::open_remote_with_local_live_fixture`] with caller-owned metrics.
    #[cfg(feature = "test-utils")]
    pub fn open_remote_with_local_live_fixture_metrics(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
        buffered: bool,
        metrics: Arc<crate::metrics::Metrics>,
    ) -> Result<Arc<Self>> {
        Self::open_remote_inner(path, shape, config, |path, shape, config| {
            RemoteDatabase::open_with_local_live_fixture_metrics(
                path, shape, config, buffered, metrics,
            )
        })
    }

    /// `open_remote` over the unbuffered ordinary-file live I/O fixture.
    pub fn open_remote_local_fixture(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
    ) -> Result<Arc<Self>> {
        Self::open_remote_inner(path, shape, config, |path, shape, config| {
            RemoteDatabase::open_with_local_live_fixture(path, shape, config, false)
        })
    }
}
