//! Cumulative read-path counters.

use super::*;

/// Cumulative counters of the read path.
#[derive(Default)]
pub(super) struct ReadDiagnostics {
    pub(super) batch_pages: AtomicU64,
    pub(super) read_timeouts: AtomicU64,
    pub(super) read_retries: AtomicU64,
    /// Reads failed by a device error, a short read or a control error.
    pub(super) read_errors: AtomicU64,
    /// Relocation passes deferred by a filter read.
    pub(super) relocation_deferrals: AtomicU64,
    pub(super) live_exports_prefetched: AtomicU64,
    pub(super) live_exports_prefetch_failures: AtomicU64,
    pub(super) admission_wakes: AtomicU64,
    pub(super) admission_parks: AtomicU64,
}

impl ReadDiagnostics {
    pub(super) fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
        set(
            "read_profile_batch_pages",
            self.batch_pages.load(Ordering::Relaxed),
        );
        set(
            "read_profile_read_timeouts",
            self.read_timeouts.load(Ordering::Relaxed),
        );
        set(
            "read_profile_read_retries",
            self.read_retries.load(Ordering::Relaxed),
        );
        set(
            "read_profile_read_errors",
            self.read_errors.load(Ordering::Relaxed),
        );
        set(
            "read_profile_relocation_deferrals",
            self.relocation_deferrals.load(Ordering::Relaxed),
        );
        set(
            "read_profile_live_exports_prefetched",
            self.live_exports_prefetched.load(Ordering::Relaxed),
        );
        set(
            "read_profile_live_exports_prefetch_failures",
            self.live_exports_prefetch_failures.load(Ordering::Relaxed),
        );
        set(
            "read_profile_admission_wakes",
            self.admission_wakes.load(Ordering::Relaxed),
        );
        set(
            "read_profile_admission_parks",
            self.admission_parks.load(Ordering::Relaxed),
        );
        set("read_singleflight_coalesced_members", 0);
        set("read_singleflight_metadata_bytes", 0);
        set("read_singleflight_index_probe_misses", 0);
        set("read_singleflight_index_coalesced", 0);
    }
}

/// A deadline the caller observes: typed, so the value path can tell a
/// transient deadline from a broken authority and may retry the read.
pub(crate) fn deadline_error(message: &'static str) -> LocalDbError {
    LocalDbError::with_kind(std::io::ErrorKind::TimedOut, message)
}

impl State {
    /// One caller-visible read error.
    pub(super) fn note_read_error(&self) {
        self.diagnostics.read_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// One caller-visible read timeout.
    pub(super) fn note_read_timeout(&self) {
        self.diagnostics
            .read_timeouts
            .fetch_add(1, Ordering::Relaxed);
    }
}
