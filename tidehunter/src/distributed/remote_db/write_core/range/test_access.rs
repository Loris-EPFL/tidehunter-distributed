use super::*;

impl RangeGate {
    /// Whether `sequence` is held: deferred behind the range, or the range
    /// itself waiting for the prefix.
    pub(in crate::distributed::remote_db::write_core) fn holds(&self, sequence: u64) -> bool {
        let state = self.state.lock();
        state.sequence == Some(sequence) || state.deferred.contains(&sequence)
    }
}
