use super::*;

impl OwnerQueue {
    pub(crate) fn reserve(&self, draw: impl FnOnce() -> u64) -> (u64, u64) {
        let reserved = self.reserve_ordered(&mut self.order.lock(), draw);
        self.announce(reserved.0);
        reserved
    }

    pub(crate) fn take_ready(
        &self,
        fits: impl FnMut(&CompleteBatch) -> bool,
    ) -> Option<(u64, Arc<CompleteBatch>)> {
        self.take_ready_before(u64::MAX, fits)
    }

    /// Stable observation while the worker's client mutex prevents drain.
    pub(crate) fn snapshot(&self) -> (u64, u64, Vec<(u64, u64, usize)>) {
        let order = self.order.lock();
        let next = *order;
        let head = self.head.load(Ordering::Acquire);
        assert!(next >= head && next - head <= self.entries.len() as u64);
        let mut ready = Vec::with_capacity((next - head) as usize);
        for owner_sequence in (head..next).take(self.entries.len()) {
            let entry = self.entry(owner_sequence);
            let state = entry.state.load(Ordering::Acquire);
            if state == ((owner_sequence << 2) | READY) {
                let batch = entry.batch.lock();
                let (sequence, batch) = batch.as_ref().expect("READY owns a complete batch");
                ready.push((owner_sequence, *sequence, batch.mutations().len()));
            }
        }
        (head, next, ready)
    }
}
