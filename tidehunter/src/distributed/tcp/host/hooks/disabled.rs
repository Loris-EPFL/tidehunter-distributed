use super::super::{HostStep, TcpError};
use std::path::PathBuf;

#[derive(Default)]
pub(in crate::distributed::tcp::host) struct Hooks {}

impl Hooks {
    pub(in crate::distributed::tcp::host) fn step(&self, _step: HostStep) -> Result<(), TcpError> {
        Ok(())
    }

    /// The live target fixture directory of a test; none outside tests.
    pub(in crate::distributed::tcp::host) fn fixture_configfs(&self) -> Option<PathBuf> {
        None
    }

    pub(in crate::distributed::tcp::host) fn open_database<R>(
        &self,
        open: impl FnOnce() -> R,
    ) -> R {
        open()
    }
}
