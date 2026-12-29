//! Local files in the place of kernel controllers, for tests (`test-utils`).

use super::{Client, TcpError};
use std::path::PathBuf;

/// The owner's file of a pinned WAL segment.
#[derive(Clone, Debug, Default)]
pub(crate) struct FixturePath(Option<PathBuf>);

impl FixturePath {
    pub(crate) fn of(path: PathBuf) -> Self {
        Self(Some(path))
    }
}

pub(crate) fn is_local(client: &Client) -> bool {
    client.live_write_local_fixture
}

/// Makes the controller pool serve namespace `nsid` of `nqn` from the file.
pub(crate) fn register(
    client: &Client,
    nqn: &str,
    nsid: u32,
    path: &FixturePath,
) -> Result<(), TcpError> {
    if client.live_write_local_fixture
        && let Some(path) = path.0.clone()
        && let Some(pool) = client.live_pool.as_ref()
    {
        pool.register_local_namespace(nqn, nsid, path)
            .map_err(TcpError::component)?;
    }
    Ok(())
}

/// Hands what tests set on a session to its replacement.
pub(super) fn carry(from: &mut Client, to: &mut Client) {
    to.live_write_local_fixture = from.live_write_local_fixture;
    #[cfg(test)]
    {
        to.synthetic_permanent_pin = from.synthetic_permanent_pin;
        to.reactor.control_cap = from.reactor.control_cap.take();
    }
}
