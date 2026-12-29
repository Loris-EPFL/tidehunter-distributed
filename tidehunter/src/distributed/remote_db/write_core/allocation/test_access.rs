use super::*;

impl ExtentQueue {
    /// Queued entries.
    pub(in crate::distributed::remote_db::write_core) fn queued(&self) -> usize {
        self.pending.len()
    }

    /// The start offsets of the queued entries, oldest first.
    pub(in crate::distributed::remote_db::write_core) fn starts(&self) -> Vec<u64> {
        self.pending.iter().map(|entry| entry.offset).collect()
    }
}
