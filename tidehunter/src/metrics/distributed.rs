use super::*;

/// Cold index-memory gauges. Built only when the distributed adapter or a
/// test performs a memory walk; native startup registers none of them.
#[cfg(any(test, feature = "experimental-distributed"))]
pub(crate) struct MemoryGauges {
    pub(crate) memory_stats_walk_mcs: MetricHistogram,
    pub(crate) index_flat_bytes: MetricIntGaugeVec,
    pub(crate) index_blob_bytes: MetricIntGaugeVec,
    pub(crate) index_flat_entries: MetricIntGaugeVec,
    pub(crate) data_map_entries: MetricIntGaugeVec,
    pub(crate) data_map_key_bytes: MetricIntGaugeVec,
    pub(crate) data_map_bytes: MetricIntGaugeVec,
    pub(crate) index_resident_bytes: MetricIntGaugeVec,
    pub(crate) bloom_bytes: MetricIntGaugeVec,
    pub(crate) index_loaded_cells: MetricIntGaugeVec,
    pub(crate) index_dirty_cells: MetricIntGaugeVec,
    pub(crate) index_loaded_clean_cells: MetricIntGaugeVec,
    pub(crate) index_dirty_loaded_cells: MetricIntGaugeVec,
    pub(crate) index_dirty_unloaded_cells: MetricIntGaugeVec,
    pub(crate) index_empty_cells: MetricIntGaugeVec,
    pub(crate) index_unloaded_cells: MetricIntGaugeVec,
    pub(crate) index_loaded_bytes: MetricIntGaugeVec,
    pub(crate) index_dirty_bytes: MetricIntGaugeVec,
    pub(crate) entry_state_bytes: MetricIntGaugeVec,
    pub(crate) process_allocator_bytes: MetricIntGaugeVec,
}

#[cfg(any(test, feature = "experimental-distributed"))]
impl MemoryGauges {
    fn new(registry: &Registry, enabled: bool) -> Self {
        let memory_stats_walk_buckets = exponential_buckets(100., 2., 22).unwrap();
        Self {
            memory_stats_walk_mcs: histogram!(
                "memory_stats_walk_mcs",
                memory_stats_walk_buckets,
                registry,
                enabled
            ),
            index_flat_bytes: gauge_vec!("index_flat_bytes", &["ks"], registry, enabled),
            index_blob_bytes: gauge_vec!("index_blob_bytes", &["ks"], registry, enabled),
            index_flat_entries: gauge_vec!("index_flat_entries", &["ks"], registry, enabled),
            data_map_entries: gauge_vec!("data_map_entries", &["ks"], registry, enabled),
            data_map_key_bytes: gauge_vec!("data_map_key_bytes", &["ks"], registry, enabled),
            data_map_bytes: gauge_vec!("data_map_bytes", &["ks"], registry, enabled),
            index_resident_bytes: gauge_vec!("index_resident_bytes", &["ks"], registry, enabled),
            bloom_bytes: gauge_vec!("bloom_bytes", &["ks"], registry, enabled),
            index_loaded_cells: gauge_vec!("index_loaded_cells", &["ks"], registry, enabled),
            index_dirty_cells: gauge_vec!("index_dirty_cells", &["ks"], registry, enabled),
            index_loaded_clean_cells: gauge_vec!(
                "index_loaded_clean_cells",
                &["ks"],
                registry,
                enabled
            ),
            index_dirty_loaded_cells: gauge_vec!(
                "index_dirty_loaded_cells",
                &["ks"],
                registry,
                enabled
            ),
            index_dirty_unloaded_cells: gauge_vec!(
                "index_dirty_unloaded_cells",
                &["ks"],
                registry,
                enabled
            ),
            index_empty_cells: gauge_vec!("index_empty_cells", &["ks"], registry, enabled),
            index_unloaded_cells: gauge_vec!("index_unloaded_cells", &["ks"], registry, enabled),
            index_loaded_bytes: gauge_vec!("index_loaded_bytes", &["ks"], registry, enabled),
            index_dirty_bytes: gauge_vec!("index_dirty_bytes", &["ks"], registry, enabled),
            entry_state_bytes: gauge_vec!("entry_state_bytes", &["ks", "state"], registry, enabled),
            process_allocator_bytes: gauge_vec!(
                "process_allocator_bytes",
                &["kind"],
                registry,
                enabled
            ),
        }
    }
}

/// Process-wide glibc allocator statistics from `mallinfo2`.
///
/// These are process-level gauges, never per-database sums. They are sampled
/// only by the cold memory-stats reporter and by the metrics visitors, so the
/// allocator lock is not taken on a data path.
#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct AllocatorStats {
    pub(crate) arena: u64,
    pub(crate) in_use: u64,
    pub(crate) free: u64,
    pub(crate) mmap: u64,
}

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(test, feature = "experimental-distributed")
))]
static MALLINFO_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    test,
    feature = "experimental-distributed"
))]
pub(crate) fn allocator_stats_call_count() -> u64 {
    MALLINFO_CALLS.with(std::cell::Cell::get)
}

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    test,
    feature = "experimental-distributed"
))]
pub(crate) fn reset_allocator_stats_call_count() {
    MALLINFO_CALLS.with(|calls| calls.set(0));
}

#[cfg(any(test, feature = "experimental-distributed"))]
impl AllocatorStats {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub(crate) fn get() -> Option<Self> {
        #[cfg(test)]
        MALLINFO_CALLS.with(|calls| calls.set(calls.get() + 1));
        // Serialize reporters so two cold snapshot threads do not call
        // `mallinfo2` concurrently.
        let _guard = MALLINFO_LOCK.lock();
        // SAFETY: `mallinfo2` takes no pointers and returns a by-value snapshot
        // of the glibc allocator's bookkeeping. glibc documents it as
        // MT-Unsafe init const:mallopt: the first call initializes internal
        // accounting and it reads global state that `mallopt` may modify
        // without atomics. TideHunter never calls `mallopt`; a process that
        // links this crate must not call `mallopt` concurrently with a
        // reporter.
        let info = unsafe { libc::mallinfo2() };
        Some(Self {
            arena: u64::try_from(info.arena).unwrap_or(u64::MAX),
            in_use: u64::try_from(info.uordblks).unwrap_or(u64::MAX),
            free: u64::try_from(info.fordblks).unwrap_or(u64::MAX),
            mmap: u64::try_from(info.hblkhd).unwrap_or(u64::MAX),
        })
    }

    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    pub(crate) fn get() -> Option<Self> {
        None
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
        set("allocator_arena_bytes", self.arena);
        set("allocator_in_use_bytes", self.in_use);
        set("allocator_free_bytes", self.free);
        set("allocator_mmap_bytes", self.mmap);
    }
}

#[cfg(any(test, feature = "experimental-distributed"))]
impl Metrics {
    /// True when the underlying Prometheus metric handles exist.
    pub(crate) fn memory_stats_enabled(&self) -> bool {
        self.enabled
    }

    /// Access the cold memory gauges, initializing them on first use.
    pub(crate) fn memory_gauges(&self) -> &MemoryGauges {
        self.memory_gauges
            .get_or_init(|| MemoryGauges::new(&self.memory_registry, self.enabled))
    }

    /// Publish the process-wide glibc allocator gauges from a sample the cold
    /// periodic reporter already took; no hot path calls this.
    pub(crate) fn report_process_allocator(&self, stats: &AllocatorStats) {
        let gauges = self.memory_gauges();
        let set = |kind: &str, value: u64| {
            gauges
                .process_allocator_bytes
                .with_label_values(&[kind])
                .set(i64::try_from(value).unwrap_or(i64::MAX));
        };
        set("arena", stats.arena);
        set("in_use", stats.in_use);
        set("free", stats.free);
        set("mmap", stats.mmap);
    }
}

/// A stage timer that borrows a pre-resolved histogram handle instead of
/// cloning it per call. The scalar read path records one observation per
/// call, so the two `Arc` bumps of [`TimerExt::mcs_timer`] are avoidable
/// there; the clock is still taken only when the series is enabled. Only the
/// distributed Sui adapter uses it.
#[cfg(feature = "experimental-distributed")]
pub(crate) struct McsHistogramRefTimer<'a> {
    histogram: &'a MetricHistogram,
    start: Option<Instant>,
}

#[cfg(feature = "experimental-distributed")]
impl MetricHistogram {
    /// The borrowing form of [`TimerExt::mcs_timer`].
    pub(crate) fn mcs_timer_ref(&self) -> McsHistogramRefTimer<'_> {
        McsHistogramRefTimer {
            histogram: self,
            start: self.inner.is_some().then(Instant::now),
        }
    }
}

#[cfg(feature = "experimental-distributed")]
impl Drop for McsHistogramRefTimer<'_> {
    fn drop(&mut self) {
        if let Some(start) = self.start.take() {
            self.histogram.observe(start.elapsed().as_micros() as f64)
        }
    }
}

/// [`McsHistogramRefTimer`] for a microsecond counter.
#[cfg(feature = "experimental-distributed")]
pub(crate) struct McsCounterRefTimer<'a> {
    counter: &'a MetricIntCounter,
    start: Option<Instant>,
}

#[cfg(feature = "experimental-distributed")]
impl MetricIntCounter {
    /// The borrowing form of [`TimerExt::mcs_timer`].
    pub(crate) fn mcs_timer_ref(&self) -> McsCounterRefTimer<'_> {
        McsCounterRefTimer {
            counter: self,
            start: self.inner.is_some().then(Instant::now),
        }
    }
}

#[cfg(feature = "experimental-distributed")]
impl Drop for McsCounterRefTimer<'_> {
    fn drop(&mut self) {
        if let Some(start) = self.start.take() {
            self.counter.inc_by(start.elapsed().as_micros() as u64)
        }
    }
}
