use super::*;

impl WriteCore {
    /// Native `flush`: waits for the published prefix, then runs one native
    /// snapshot pass, which stores only what the owners synced. A wait that
    /// ends first is returned to the caller; any other failed pass is
    /// fail-stop, as native's snapshot thread is.
    pub(in crate::distributed::remote_db) fn flush_index(
        self: &Arc<Self>,
    ) -> Result<StoredSnapshot, LocalDbError> {
        let next = self.sequencer.next();
        self.wait_published_before(next)?;
        let never = AtomicBool::new(false);
        let mut deferral = None;
        let result = self.snapshot_with_gate(&never, &mut deferral);
        match (result, deferral) {
            (_, Some(deferral)) => Err(deferral),
            (Err(error), None) => {
                self.fail(LocalDbError::new(error.message()));
                Err(error)
            }
            (result, None) => result,
        }
    }

    /// How many times the poller of `owner` has completed its idle park (a
    /// `DurableCut` is open only on the Native tier).
    pub(in crate::distributed::remote_db) fn durable_cut_park_samples(&self, owner: usize) -> u64 {
        self.durable_cut
            .get()
            .map_or(0, |cut| cut.park_samples(owner))
    }

    pub(in crate::distributed::remote_db) fn lose_next_durable_poll_wait(&self, owner: usize) {
        if let Some(cut) = self.durable_cut.get() {
            cut.lose_next_wait(owner);
        }
    }

    pub(in crate::distributed::remote_db) fn durable_cut_park_entries(&self, owner: usize) -> u64 {
        self.durable_cut
            .get()
            .map_or(0, |cut| cut.park_entries(owner))
    }

    /// How many nudge requests `wait_through` issued to `owner`.
    pub(in crate::distributed::remote_db) fn durable_cut_owner_nudges(&self, owner: usize) -> u64 {
        self.durable_cut
            .get()
            .map_or(0, |cut| cut.owner_nudges(owner))
    }
}
