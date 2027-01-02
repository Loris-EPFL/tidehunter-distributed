//! What tests reach inside the grant cache.

use super::super::*;

impl LiveReadCache {
    /// Answer the next resolve with an error of `kind`.
    pub(crate) fn fail_next_resolve_for_test(&mut self, kind: std::io::ErrorKind) {
        self.hooks.next_resolve_fault = Some(kind);
    }

    /// Mark every cached grant's controller lost for the next direct read
    /// test, without retiring the grant yet. The failed read's rescue path
    /// must evict the lease and reopen through a fresh controller.
    pub(crate) fn force_controller_lost_for_test(&mut self) {
        for grant in &mut self.grants {
            grant.hooks.controller_lost = Some(true);
            if let Some(lease) = &grant.lease {
                lease.force_controller_lost(true);
            }
        }
    }
}
