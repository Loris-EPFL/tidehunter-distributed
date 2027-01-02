use super::*;

/// A cross-thread external allocation pin. Only validated adoption may release
/// it. Dropping it without release stops the tracker rather than advancing its
/// processed frontier across an uncertain WAL hole.
pub(crate) struct ExternalWalGuard {
    release: mpsc::Sender<()>,
}

impl ExternalWalGuard {
    pub(crate) fn release(self) -> Result<(), std::sync::mpsc::SendError<()>> {
        self.release.send(())
    }
}

#[cfg(test)]
impl SharedLastProcessed {
    pub(crate) fn with_value(value: LastProcessed) -> Self {
        let shared = Self::default();
        shared.set(value);
        shared
    }

    pub(crate) fn set_for_test(&self, value: LastProcessed) {
        self.set(value);
    }
}

impl WalTracker {
    pub(crate) fn allocated_external(
        &self,
        result: AllocationResult,
    ) -> Result<ExternalWalGuard, std::io::Error> {
        let (release, receiver) = mpsc::channel();
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| std::io::Error::other("WAL tracker stopped"))?;
        sender
            .send(WalTrackerMessage::ExternalAllocation {
                release: receiver,
                result,
            })
            .map_err(|_| std::io::Error::other("WAL tracker stopped"))?;
        Ok(ExternalWalGuard { release })
    }

    pub(crate) fn ensure_external_file(
        &self,
        id: crate::wal::position::WalFileId,
    ) -> std::io::Result<()> {
        self.mapper.ensure_external_file(id)
    }

    pub(crate) fn external_file_preparer(&self) -> crate::wal::ExternalFilePreparer {
        self.mapper.external_file_preparer()
    }
}
