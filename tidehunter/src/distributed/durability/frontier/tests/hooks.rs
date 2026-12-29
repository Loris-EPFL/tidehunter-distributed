use parking_lot::Condvar;

#[derive(Default)]
pub(in crate::distributed::durability::frontier) struct Counts {
    /// Flush waits that reached their first park.
    pub(in crate::distributed::durability::frontier) parked_flush_waits: u64,
    /// Syncer rounds that found unsynced data with nothing due.
    pub(in crate::distributed::durability::frontier) undue_rounds: u64,
    /// Completions that woke the syncer.
    pub(in crate::distributed::durability::frontier) completion_wakes: u64,
}

impl Counts {
    pub(in crate::distributed::durability::frontier) fn completion_wake(&mut self) {
        self.completion_wakes += 1;
    }

    pub(in crate::distributed::durability::frontier) fn parked_flush_wait(&mut self) {
        self.parked_flush_waits += 1;
    }

    pub(in crate::distributed::durability::frontier) fn undue_round(&mut self) {
        self.undue_rounds += 1;
    }
}

#[derive(Default)]
pub(in crate::distributed::durability::frontier) struct Signal {
    /// Notified after each counted event, under the state lock.
    pub(in crate::distributed::durability::frontier) parked: Condvar,
}

impl Signal {
    pub(in crate::distributed::durability::frontier) fn notify(&self) {
        self.parked.notify_all();
    }
}
