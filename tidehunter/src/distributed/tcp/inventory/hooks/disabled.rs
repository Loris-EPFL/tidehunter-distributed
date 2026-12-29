use super::super::generations::{TrimCrashCuts, TrimTargetAccess};
use super::super::*;

#[derive(Default)]
pub(in crate::distributed::tcp) struct Hooks {}

/// A park that was not armed.
pub(in crate::distributed::tcp) struct Park;

impl Park {
    pub(in crate::distributed::tcp) fn hold(self) {}
}

impl Hooks {
    pub(in crate::distributed::tcp) fn shape_stream_adopted(
        &self,
        _adopted: usize,
    ) -> Result<(), TcpError> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn before_shape_install(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn trim_detached(&mut self) {}

    pub(in crate::distributed::tcp) fn after_empty_seal(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn after_pending_files(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn after_trim_ledger(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn after_trim_unlink(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    pub(in crate::distributed::tcp::inventory) fn trim_cuts(&mut self) -> TrimCrashCuts {
        TrimCrashCuts::default()
    }

    pub(in crate::distributed::tcp) fn take_after_revoke(&mut self) -> Park {
        Park
    }
}

impl NodeInventory {
    pub(in crate::distributed::tcp) fn park_before_serving_reserve(_: &Mutex<NodeInventory>) {}

    pub(in crate::distributed::tcp) fn park_after_serving_reserve(_: &Mutex<NodeInventory>) {}

    pub(in crate::distributed::tcp) fn sealed_retirement_pinned(
        &self,
        _log: &PartitionLog,
        _epoch: u64,
        _files: &[u64],
    ) {
    }

    pub(in crate::distributed::tcp) fn serving_retirement_deferred(
        &self,
        _log: &PartitionLog,
        _epoch: u64,
        _files: &[u64],
    ) {
    }
}

impl TrimTargetAccess<'_> {
    pub(in crate::distributed::tcp) fn after_file_step(&self) {}
}
