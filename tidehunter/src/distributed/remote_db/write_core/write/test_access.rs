use super::*;

impl WriteCore {
    /// Admits a batch without waiting for its outcome.
    pub(in crate::distributed::remote_db) fn submit(
        self: &Arc<Self>,
        mutations: Vec<Mutation>,
    ) -> Result<BatchVersion, LocalDbError> {
        if mutations.is_empty() {
            self.ensure_writable()?;
            return Ok(BatchVersion::NONE);
        }
        self.enqueue_window(&mutations, false, false, WindowKind::Point)?
            .version()
    }
}
