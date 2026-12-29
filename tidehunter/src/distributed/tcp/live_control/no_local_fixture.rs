//! Local files can stand in for kernel controllers in builds with `test-utils`
//! (`local_fixture.rs`). Without it there is no such path: these have no size
//! and do nothing.

use super::{Client, TcpError};
use std::path::PathBuf;

#[derive(Clone, Debug, Default)]
pub(crate) struct FixturePath;

impl FixturePath {
    #[inline]
    pub(crate) fn of(_path: PathBuf) -> Self {
        Self
    }
}

#[inline]
pub(crate) fn is_local(_client: &Client) -> bool {
    false
}

#[inline]
pub(crate) fn register(
    _client: &Client,
    _nqn: &str,
    _nsid: u32,
    _path: &FixturePath,
) -> Result<(), TcpError> {
    Ok(())
}

/// Hands what tests set on a session to its replacement.
#[inline]
pub(super) fn carry(_from: &mut Client, _to: &mut Client) {}
