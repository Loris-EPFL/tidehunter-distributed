use super::super::CoordinatorLeaseCell;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

type Seam = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub(in crate::distributed::tcp::coordinator_lease) struct Hooks {
    /// Grants of the cell. A shutdown test observes renewals continuing
    /// through a held Seal.
    grants: AtomicU64,
    /// Runs between the watchdog's stop check and its park, where a notify
    /// that does not take the cell lock is lost.
    before_park: Mutex<Option<Seam>>,
}

impl Hooks {
    pub(in crate::distributed::tcp::coordinator_lease) fn granted(&self) {
        self.grants.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::distributed::tcp::coordinator_lease) fn before_park(&self) {
        let seam = self.before_park.lock().take();
        if let Some(seam) = seam {
            seam();
        }
    }
}

impl CoordinatorLeaseCell {
    /// Run `seam` under the cell lock between the stop check and the next
    /// park.
    pub(in crate::distributed::tcp) fn pause_before_next_park(
        &self,
        seam: impl FnOnce() + Send + 'static,
    ) {
        *self.hooks.before_park.lock() = Some(Box::new(seam));
    }

    /// Grants of the current cell.
    pub(in crate::distributed::tcp) fn grants(&self) -> u64 {
        self.hooks.grants.load(Ordering::Relaxed)
    }

    /// Whether the current epoch lapsed.
    pub(in crate::distributed::tcp) fn is_lapsed(&self) -> bool {
        self.state.lock().lapsed
    }
}
