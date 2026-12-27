//! Owner health and the published active stream. They change in one step, so a
//! reader that takes no inventory lock never sees the stream of an unhealthy
//! owner.
use crate::distributed::storage::PartitionLog;
use arc_swap::ArcSwapOption;
use std::sync::Arc;
use std::time::Instant;

/// The active epoch and its log while the owner is healthy. `None` means: ask
/// the locked inventory. Written only under the inventory lock.
pub(in crate::distributed::tcp) type ActiveStream = Arc<ArcSwapOption<(u64, Arc<PartitionLog>)>>;

pub(super) struct Health {
    healthy: bool,
    active: ActiveStream,
    /// The first failure that only a restart clears, and when it happened.
    failure: Option<(String, Instant)>,
}

impl Health {
    /// A healthy owner without an active epoch, as every open leaves it.
    pub(super) fn new() -> Self {
        Self {
            healthy: true,
            active: Arc::default(),
            failure: None,
        }
    }

    pub(super) fn get(&self) -> bool {
        self.healthy
    }

    /// Publishes `active` for a healthy owner and withdraws it, with its log
    /// reference, for an unhealthy one.
    pub(super) fn set(&mut self, healthy: bool, active: Option<(u64, Arc<PartitionLog>)>) {
        self.healthy = healthy;
        self.active.store(active.map(Arc::new));
        if healthy {
            self.failure = None;
        }
    }

    pub(super) fn record_failure(&mut self, cause: String) {
        self.failure.get_or_insert_with(|| (cause, Instant::now()));
    }

    pub(super) fn failure(&self) -> Option<&(String, Instant)> {
        self.failure.as_ref()
    }

    pub(super) fn stream(&self) -> ActiveStream {
        Arc::clone(&self.active)
    }
}
