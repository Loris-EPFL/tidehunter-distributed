//! Per-client counters for live NVMe payloads: completed work, failures and
//! recoveries. Snapshots are weakly consistent while operations run.
//! Only connection setup and evidence collection take registry locks.
use super::LiveTargetStats;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const MAX_PRODUCERS: usize = 1 << 20;

// The counters before `test_sum` are exported, as `<name>_total` with the help
// text beside them. The others are protocol events that only the tests observe:
// they do not exist in a production build. `test_peak` fields keep the largest
// value across producers instead of a sum.
macro_rules! counter_fields {
    (
        $($name:ident => $help:literal),+;
        test_sum: $($test:ident),+;
        test_peak: $($peak:ident),+
    ) => {
        #[derive(Clone, Copy, Debug, Default)]
        #[cfg_attr(test, derive(serde::Serialize))]
        pub struct LiveNvmeCounts {
            $(#[doc = $help] pub $name: u64,)+
            $(#[cfg(test)] pub $test: u64,)+
            $(#[cfg(test)] pub $peak: u64,)+
        }

        #[repr(align(64))]
        #[derive(Default)]
        pub struct LiveNvmeCounters {
            $($name: AtomicU64,)+
            $(#[cfg(test)] pub(crate) $test: AtomicU64,)+
            $(#[cfg(test)] pub(crate) $peak: AtomicU64,)+
        }

        impl LiveNvmeCounters {
            fn snapshot(&self) -> LiveNvmeCounts {
                LiveNvmeCounts {
                    $($name: self.$name.load(Ordering::Relaxed),)+
                    $(#[cfg(test)] $test: self.$test.load(Ordering::Relaxed),)+
                    $(#[cfg(test)] $peak: self.$peak.load(Ordering::Relaxed),)+
                }
            }
        }

        impl LiveNvmeCounts {
            /// Name without the prefix, value and help text of every exported
            /// counter.
            pub(super) fn exported(
                &self,
            ) -> impl IntoIterator<Item = (&'static str, u64, &'static str)> {
                [$((concat!(stringify!($name), "_total"), self.$name, $help),)+]
            }

            fn add(&mut self, other: Self) {
                $(self.$name = self.$name.saturating_add(other.$name);)+
                $(#[cfg(test)] { self.$test = self.$test.saturating_add(other.$test); })+
                $(#[cfg(test)] { self.$peak = self.$peak.max(other.$peak); })+
            }
        }
    };
}

counter_fields!(
    completed_read_ops => "Completed live read operations",
    completed_read_bytes => "Bytes completed by live read operations",
    completed_write_ops => "Completed live write operations",
    completed_write_bytes => "Bytes completed by live write operations",
    recovery_read_ops => "Completed live recovery read operations",
    recovery_read_bytes => "Bytes completed by live recovery reads",
    errors => "Live data plane errors",
    unknown_writes => "Writes with unknown outcome",
    failed_write_ops => "Negative terminal write CQEs including retirement after a timeout",
    short_write_ops => "Short terminal write CQEs including retirement after a timeout",
    leased_timed_out_writes => "Leased writes failing their I/O deadline",
    leased_full_writes => "Leased writes rejected by queue credit",
    read_eio_retries => "Read CQEs that returned EIO and were resubmitted",
    read_eio_exhausted => "Read operations that still returned EIO after every retry",
    write_eio_retries => "Write CQEs that returned EIO and were rewritten",
    write_eio_exhausted => "Write operations that still failed after every rewrite",
    resume_attempts => "Write-resume attempts that reached the reconnect",
    resume_refused => "Write resumes refused by a decision check or by the budget",
    read_controller_resumes => "Reads re-issued on a new controller after a verified controller loss",
    leased_eventfd_unavailable => "Write queues that run without a wake eventfd";
    test_sum:
    leased_frames,
    leased_bytes,
    leased_pages,
    leased_page_bytes,
    leased_packed_overlapped_writes,
    leased_packed_page_deferrals,
    leased_packed_page_overlap_waits,
    leased_skip_markers,
    lease_exchanges,
    extents_leased,
    extent_preleases,
    extent_switch_waits,
    metadata_requests,
    adoption_async_exchanges,
    adoption_async_samples,
    adoption_sync_exchanges,
    adoption_settle_samples,
    adoption_history_full_settles,
    adoption_frontier_frames,
    adoption_frontier_samples,
    control_adoption_waits,
    leased_worker_waits,
    leased_worker_wait_timeouts,
    leased_worker_spin_hits,
    leased_worker_spin_skips,
    inline_installs,
    parallel_tracker_passes;
    test_peak:
    max_leased_in_flight
);

/// Count a protocol event that the tests observe.
#[cfg(test)]
pub(crate) fn observe(
    counters: &Option<Arc<LiveNvmeCounters>>,
    event: fn(&LiveNvmeCounters) -> &AtomicU64,
    by: u64,
) {
    if let Some(counters) = counters {
        // Relaxed: test evidence publishes no other data.
        event(counters).fetch_add(by, Ordering::Relaxed);
    }
}

/// [`observe`] for a counter that keeps its largest value.
#[cfg(test)]
pub(crate) fn observe_peak(
    counters: &Option<Arc<LiveNvmeCounters>>,
    event: fn(&LiveNvmeCounters) -> &AtomicU64,
    value: u64,
) {
    if let Some(counters) = counters {
        // Relaxed: test evidence publishes no other data.
        event(counters).fetch_max(value, Ordering::Relaxed);
    }
}

// Relaxed everywhere: the counters are independent evidence and publish no
// stream, flight or queue state.
impl LiveNvmeCounters {
    pub fn record_read(&self, operations: u64, bytes: u64) {
        self.completed_read_ops
            .fetch_add(operations, Ordering::Relaxed);
        self.completed_read_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }
    pub fn record_recovery_read(&self, operations: u64, bytes: u64) {
        self.recovery_read_ops
            .fetch_add(operations, Ordering::Relaxed);
        self.recovery_read_bytes.fetch_add(bytes, Ordering::Relaxed);
    }
    pub fn record_write(&self, operations: u64, bytes: u64) {
        self.completed_write_ops
            .fetch_add(operations, Ordering::Relaxed);
        self.completed_write_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }
    /// Terminal CQE evidence, independent of the coordinator's earlier timeout.
    pub(crate) fn record_terminal_write_outcomes(&self, failed: u64, short: u64) {
        self.failed_write_ops.fetch_add(failed, Ordering::Relaxed);
        self.short_write_ops.fetch_add(short, Ordering::Relaxed);
    }
    pub(crate) fn record_timed_out_write(&self) {
        self.leased_timed_out_writes.fetch_add(1, Ordering::Relaxed);
    }
    /// A leased write the full queue refused.
    pub(crate) fn record_full_write(&self) {
        self.leased_full_writes.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_unknown_write(&self) {
        self.unknown_writes.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_read_eio(&self, retries: u64, exhausted: u64) {
        self.read_eio_retries.fetch_add(retries, Ordering::Relaxed);
        self.read_eio_exhausted
            .fetch_add(exhausted, Ordering::Relaxed);
    }
    pub fn record_write_eio(&self, retries: u64, exhausted: u64) {
        self.write_eio_retries.fetch_add(retries, Ordering::Relaxed);
        self.write_eio_exhausted
            .fetch_add(exhausted, Ordering::Relaxed);
    }
    pub(crate) fn record_resume_attempt(&self) {
        self.resume_attempts.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_resume_refused(&self) {
        self.resume_refused.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_read_controller_resume(&self) {
        self.read_controller_resumes.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_leased_eventfd_unavailable(&self) {
        self.leased_eventfd_unavailable
            .fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct Registry {
    producers: Vec<Arc<LiveNvmeCounters>>,
    /// The latest target report of each partition: its counters are
    /// cumulative, so older ones are not added to it.
    fences: BTreeMap<u32, LiveTargetStats>,
}

/// Retains closed-client counters for this database lifetime, so reconnect or
/// cache eviction cannot erase already observed phase activity.
#[derive(Default)]
pub struct LiveNvmeMetrics {
    registry: Mutex<Registry>,
}

impl LiveNvmeMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn register(&self) -> std::io::Result<Arc<LiveNvmeCounters>> {
        let mut registry = self.registry.lock();
        if registry.producers.len() == MAX_PRODUCERS {
            return Err(std::io::Error::other(
                "live NVMe metrics producer capacity exhausted",
            ));
        }
        let counters = Arc::new(LiveNvmeCounters::default());
        registry.producers.push(Arc::clone(&counters));
        Ok(counters)
    }

    /// The report `partition`'s target gave at its last fence.
    pub fn record_fence(&self, partition: u32, target: LiveTargetStats) {
        self.registry.lock().fences.insert(partition, target);
    }

    /// The counters of every producer, added up.
    pub fn counts(&self) -> LiveNvmeCounts {
        let registry = self.registry.lock();
        let mut counts = LiveNvmeCounts::default();
        for producer in &registry.producers {
            counts.add(producer.snapshot());
        }
        counts
    }

    pub(super) fn targets(&self) -> BTreeMap<u32, LiveTargetStats> {
        self.registry.lock().fences.clone()
    }
}

#[cfg(test)]
impl LiveNvmeCounters {
    /// Copy of every counter of this producer, for test deltas; the snapshot is
    /// not a barrier.
    pub(crate) fn counts(&self) -> LiveNvmeCounts {
        self.snapshot()
    }
}
