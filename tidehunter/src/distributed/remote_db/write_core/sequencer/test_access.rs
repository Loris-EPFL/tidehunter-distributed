use super::*;

impl Sequencer {
    /// [`Self::draw`] and [`Self::initialise`] in one.
    pub(in crate::distributed::remote_db::write_core) fn allocate(
        &self,
        database: [u8; 16],
        epoch: u64,
        charge: WriteGrant,
    ) -> u64 {
        let sequence = self.draw();
        self.initialise(sequence, database, epoch, charge);
        sequence
    }

    pub(in crate::distributed::remote_db::write_core) fn resolved(&self, sequence: u64) -> bool {
        // Acquire pairs with the publisher's resolution transition. A newer
        // generation proves this sequence resolved before returning its credit.
        let state = self.slot(sequence).state.load(Ordering::Acquire);
        state >> SHIFT > sequence || (state >> SHIFT == sequence && resolved(state))
    }
}
