use super::super::RemoteCheckpoint;

#[derive(Clone, Copy, Debug)]
pub(crate) enum ScalarTestFault {
    /// A plain tombstone: `read_entry_with_resolve` returns `Ok(None)` with no
    /// re-resolve.
    Tombstone,
    /// A retired member whose bounded re-resolve ran and left nothing to
    /// serve: `Ok(None)` after the re-resolve.
    RetiredGone,
}

#[derive(Default)]
pub(crate) struct ScanHooks {
    pub(in crate::distributed::sui) scalar_fault: Option<ScalarTestFault>,
}

impl RemoteCheckpoint {
    pub(in crate::distributed::sui) fn set_scalar_fault(&mut self, fault: ScalarTestFault) {
        self.source.hooks.scalar_fault = Some(fault);
    }
}

impl ScanHooks {
    /// `Some(re_resolved)` answers the next scalar read with a missing row.
    pub(in crate::distributed::sui) fn missing_row(&self) -> Option<bool> {
        self.scalar_fault
            .map(|fault| matches!(fault, ScalarTestFault::RetiredGone))
    }
}
