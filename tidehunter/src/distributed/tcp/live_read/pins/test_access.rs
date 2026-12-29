//! What tests reach inside the owner pin set.

use super::*;

impl OwnerPins {
    /// Owner-held pin reservations: cached entries plus pending releases.
    pub(crate) fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    pub(crate) fn break_session_for_test(&self) {
        if let Ok(mut control) = self.control.lock()
            && let Some(client) = control.as_mut()
        {
            client.break_session_for_test();
        }
    }

    /// Test-only synthetic pin for a unit fixture that fakes the owner
    /// permanent export; no owner token exists, so release skips it.
    pub(crate) fn acquire_synthetic(
        self: &Arc<Self>,
        key: PinKey,
        location: PinLocation,
    ) -> PinLease {
        let mut shard = match self.shard(key).lock() {
            Ok(shard) => shard,
            Err(_) => {
                // Poisoned shard: return a lease whose drop detaches no entry.
                return PinLease {
                    pins: Arc::clone(self),
                    key,
                    armed: false,
                };
            }
        };
        if let Some(entry) = shard.get_mut(&key) {
            entry.refs += 1;
            entry.last_used = self.tick();
        } else {
            shard.insert(
                key,
                PinEntry {
                    token: [0; 16],
                    session: 0,
                    location: Arc::new(location),
                    refs: 1,
                    last_used: self.tick(),
                },
            );
            self.count.fetch_add(1, Ordering::AcqRel);
        }
        drop(shard);
        PinLease {
            pins: Arc::clone(self),
            key,
            armed: true,
        }
    }
}
