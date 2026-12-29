use super::super::core::WriteCore;
use super::*;

impl PublisherHandle {
    pub(in crate::distributed::remote_db::write_core) fn handoffs_in_flight(&self) -> usize {
        self.shared.handoff_in_flight.load(Ordering::Acquire)
    }

    pub(in crate::distributed::remote_db::write_core) fn harvesters_in_flight(&self) -> usize {
        self.shared.harvesters_in_flight.load(Ordering::Acquire) as usize
    }

    /// Publishes one sequence on the calling thread, as `publish_one` does;
    /// also a duplicate or racing dispatch.
    pub(in crate::distributed::remote_db) fn redispatch(
        &self,
        core: &WriteCore,
        sequence: u64,
    ) -> Result<bool, LocalDbError> {
        self.publish_sequence(core, sequence, false, &mut ChargeToken::new(core))
    }
}
