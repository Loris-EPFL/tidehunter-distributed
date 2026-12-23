//! Cumulative read-path counters and their lock-free monitor handle.

use super::*;

/// Cumulative diagnostics exposed by [`ReadProfileMonitor`].
#[derive(Default)]
pub(super) struct ReadDiagnostics {
    pub(super) limit: AtomicU64,
    pub(super) remaining: AtomicU64,
    /// Sampled reads that returned their members.
    pub(super) completed: AtomicU64,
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
    fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
        set("read_profile_limit", self.limit.load(Ordering::Relaxed));
        set(
            "read_profile_enabled",
            u64::from(self.limit.load(Ordering::Relaxed) != 0),
        );
        set("read_profile_selected", self.selected_count());
        set(
            "read_profile_completed",
            self.completed.load(Ordering::Relaxed),
        );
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
    }

    fn selected_count(&self) -> u64 {
        let limit = self.limit.load(Ordering::Relaxed);
        let remaining = self.remaining.load(Ordering::Relaxed);
        limit.saturating_sub(remaining)
    }

    /// True while the finite sample still selects reads.
    pub(super) fn timing(&self) -> bool {
        self.remaining.load(Ordering::Relaxed) != 0
    }

    /// One read from the owners returned: it takes one sample while the
    /// profile still selects reads. A retired member takes none: the caller
    /// resolves it again and that read takes the sample. Past the limit this is
    /// one relaxed load. Relaxed: statistics only.
    pub(super) fn record_read<T>(&self, result: &Result<T, LocalDbError>) {
        if self.timing()
            && !matches!(result, Err(error) if member_read_is_retired(error))
            && self
                .remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
            && result.is_ok()
        {
            self.completed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// A deadline the caller observes: typed, so the value path can tell a
/// transient deadline from a broken authority and may retry the read.
pub(crate) fn deadline_error(message: &'static str) -> LocalDbError {
    LocalDbError::with_kind(std::io::ErrorKind::TimedOut, message)
}

impl State {
    /// One caller-visible read error, per service and per owner partition.
    pub(super) fn note_read_error(&self, node: usize) {
        self.diagnostics.read_errors.fetch_add(1, Ordering::Relaxed);
        if let Some((_, owner)) = self.owner_diagnostics.get(node) {
            owner.read_errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// One caller-visible read timeout, per service and per owner partition.
    pub(super) fn note_read_timeout(&self, node: usize) {
        self.diagnostics
            .read_timeouts
            .fetch_add(1, Ordering::Relaxed);
        if let Some((_, owner)) = self.owner_diagnostics.get(node) {
            owner.read_timeouts.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Lock-free local snapshot handle; keeps no connection or database owner alive.
#[derive(Clone)]
pub struct ReadProfileMonitor {
    pub(super) state: Arc<State>,
}

impl ReadProfileMonitor {
    pub fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
        self.state.diagnostics.visit(set);
        set("read_singleflight_coalesced_members", 0);
        set("read_singleflight_metadata_bytes", 0);
        set("read_singleflight_index_probe_misses", 0);
        set("read_singleflight_index_coalesced", 0);
    }

    /// Visit the per-partition read-profile counters that still have an
    /// owner-local value on the direct read path.
    pub fn visit_partitions(&self, set: &mut impl FnMut(u32, &'static str, u64)) {
        for (partition, diagnostics) in &self.state.owner_diagnostics {
            diagnostics.visit(&mut |name, value| {
                if matches!(
                    name,
                    "read_profile_read_timeouts"
                        | "read_profile_read_retries"
                        | "read_profile_read_errors"
                ) {
                    set(*partition, name, value);
                }
            });
        }
    }
}
