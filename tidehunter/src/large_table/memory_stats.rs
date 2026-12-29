use super::*;

#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Default)]
pub(super) struct MemoryStatsState {
    last_walk: Option<Instant>,
    snapshot: Option<MemorySnapshot>,
    walks: u64,
}

/// One cold memory-gauge snapshot: the logical index-memory totals and the
/// process allocator state sampled in the same walk. The allocator state is
/// `None` when `mallinfo2` is unavailable.
#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MemorySnapshot {
    pub(crate) stats: MemoryStats,
    pub(crate) allocator: Option<crate::metrics::AllocatorStats>,
}

#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Clone, Copy)]
pub(super) struct MemoryCellSample {
    flat_bytes: usize,
    flat_entries: usize,
    data_entries: usize,
    data_key_bytes: usize,
    blob_frame_start: usize,
    blob_frame_count: usize,
    bloom_bits: Option<usize>,
    value_cache_bytes: usize,
    state: LargeTableEntryState,
}

/// Logical index-memory accounting for one database or keyspace.
///
/// These are cold snapshot numbers: the periodic reporter walks the cell
/// rows under their locks and sets the gauges. No data-path operation
/// updates them.
#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MemoryStats {
    pub(crate) flat_bytes: u64,
    pub(crate) flat_entries: u64,
    pub(crate) blob_bytes: u64,
    pub(crate) data_entries: u64,
    pub(crate) data_key_bytes: u64,
    /// Logical bytes of the dirty/in-flight overlay: its unique key bytes plus
    /// one inline key header and one inline position vector per key. Excludes
    /// the BTreeMap node storage, the key backing allocations, and any spilled
    /// position vectors; those are counted by the process allocator gauge and
    /// are not maintained on the insert path.
    pub(crate) data_map_bytes: u64,
    pub(crate) resident_bytes: u64,
    pub(crate) bloom_bytes: u64,
    pub(crate) value_cache_bytes: u64,
    pub(crate) loaded_cells: u64,
    pub(crate) dirty_cells: u64,
    pub(crate) loaded_clean_cells: u64,
    pub(crate) dirty_loaded_cells: u64,
    pub(crate) dirty_unloaded_cells: u64,
    pub(crate) empty_cells: u64,
    pub(crate) unloaded_cells: u64,
    pub(crate) loaded_bytes: u64,
    pub(crate) dirty_bytes: u64,
    /// Disjoint per-state cell counts in the order empty, unloaded, loaded,
    /// dirty_unloaded, dirty_loaded.
    pub(crate) state_counts: [u64; 5],
    /// Disjoint per-state resident bytes in the same state order.
    pub(crate) state_bytes: [u64; 5],
}

#[cfg(any(test, feature = "experimental-distributed"))]
pub(super) fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(any(test, feature = "experimental-distributed"))]
pub(super) fn memory_cell_sample<P: IndexPosition>(
    entry: &LargeTableEntry<P>,
    frames: &mut Vec<u32>,
    frames_capacity: usize,
) -> Option<MemoryCellSample> {
    let blob_frame_start = frames.len();
    for position in entry.levels.iter() {
        if frames.len() == frames_capacity {
            return None;
        }
        frames.push(position.frame_len_u32());
    }
    let blob_frame_count = frames.len() - blob_frame_start;
    Some(MemoryCellSample {
        flat_bytes: entry.data.flat_key_bytes(),
        flat_entries: entry.data.flat_entry_count(),
        data_entries: entry.data.data_map_entries(),
        data_key_bytes: entry.data.data_map_key_bytes(),
        blob_frame_start,
        blob_frame_count,
        bloom_bits: entry.bloom_filter.as_ref().map(|filter| filter.num_bits()),
        value_cache_bytes: entry.value_cache_bytes(),
        state: entry.state,
    })
}

/// Copy the raw per-cell counters and raw level frame lengths out of one row
/// under its lock. Returns `false` when a reusable buffer is full, without
/// allocating under the lock.
#[cfg(any(test, feature = "experimental-distributed"))]
pub(super) fn copy_memory_samples<P: IndexPosition>(
    entries: &Entries<P>,
    out: &mut Vec<MemoryCellSample>,
    frames: &mut Vec<u32>,
    samples_capacity: usize,
    frames_capacity: usize,
) -> bool {
    let mut copy = |entry: &LargeTableEntry<P>| {
        if out.len() == samples_capacity {
            return false;
        }
        let Some(sample) = memory_cell_sample(entry, frames, frames_capacity) else {
            return false;
        };
        out.push(sample);
        true
    };
    match entries {
        Entries::Array(_, arr) => arr.iter().all(&mut copy),
        Entries::Tree(tree) => tree.values().all(&mut copy),
    }
}

#[cfg(any(test, feature = "experimental-distributed"))]
pub(super) fn sample_blob_bytes(frames: &[u32], sample: &MemoryCellSample) -> u64 {
    let start = sample.blob_frame_start;
    let end = start + sample.blob_frame_count;
    frames[start..end]
        .iter()
        .map(|&frame_len| {
            u64::from(frame_len.saturating_sub(crate::crc::CrcFrame::CRC_HEADER_LENGTH as u32))
        })
        .fold(0u64, u64::saturating_add)
}

#[cfg(any(test, feature = "experimental-distributed"))]
pub(super) fn accumulate_memory_sample(
    stats: &mut MemoryStats,
    state_bytes: &mut [u64; 5],
    state_counts: &mut [u64; 5],
    sample: MemoryCellSample,
    blob_bytes: u64,
    data_map_entry_bytes: u64,
) {
    let flat_bytes = u64::try_from(sample.flat_bytes).unwrap_or(u64::MAX);
    let flat_entries = u64::try_from(sample.flat_entries).unwrap_or(u64::MAX);
    let data_entries = u64::try_from(sample.data_entries).unwrap_or(u64::MAX);
    let data_key_bytes = u64::try_from(sample.data_key_bytes).unwrap_or(u64::MAX);
    // Unique overlay key bytes plus one inline key header and one inline
    // position vector per key; BTreeMap nodes and spilled vectors are excluded
    // (the process allocator gauge covers them).
    let data_map_bytes =
        data_key_bytes.saturating_add(data_entries.saturating_mul(data_map_entry_bytes));
    let resident_bytes = flat_bytes.saturating_add(data_map_bytes);
    let bloom_bytes = sample.bloom_bits.map_or(0, |bits| {
        u64::try_from(bits.div_ceil(64).saturating_mul(8)).unwrap_or(u64::MAX)
    });
    let value_cache_bytes = u64::try_from(sample.value_cache_bytes).unwrap_or(u64::MAX);
    stats.flat_bytes = stats.flat_bytes.saturating_add(flat_bytes);
    stats.flat_entries = stats.flat_entries.saturating_add(flat_entries);
    stats.blob_bytes = stats.blob_bytes.saturating_add(blob_bytes);
    stats.data_entries = stats.data_entries.saturating_add(data_entries);
    stats.data_key_bytes = stats.data_key_bytes.saturating_add(data_key_bytes);
    stats.data_map_bytes = stats.data_map_bytes.saturating_add(data_map_bytes);
    stats.resident_bytes = stats.resident_bytes.saturating_add(resident_bytes);
    stats.bloom_bytes = stats.bloom_bytes.saturating_add(bloom_bytes);
    stats.value_cache_bytes = stats.value_cache_bytes.saturating_add(value_cache_bytes);
    let state_index = match sample.state {
        LargeTableEntryState::Empty => 0,
        LargeTableEntryState::Unloaded => 1,
        LargeTableEntryState::Loaded => 2,
        LargeTableEntryState::DirtyUnloaded => 3,
        LargeTableEntryState::DirtyLoaded => 4,
    };
    state_bytes[state_index] = state_bytes[state_index].saturating_add(resident_bytes);
    state_counts[state_index] = state_counts[state_index].saturating_add(1);
    match sample.state {
        LargeTableEntryState::Empty => {
            stats.empty_cells = stats.empty_cells.saturating_add(1);
        }
        LargeTableEntryState::Unloaded => {
            stats.unloaded_cells = stats.unloaded_cells.saturating_add(1);
        }
        LargeTableEntryState::Loaded => {
            stats.loaded_cells = stats.loaded_cells.saturating_add(1);
            stats.loaded_clean_cells = stats.loaded_clean_cells.saturating_add(1);
            stats.loaded_bytes = stats.loaded_bytes.saturating_add(resident_bytes);
        }
        LargeTableEntryState::DirtyUnloaded => {
            stats.dirty_cells = stats.dirty_cells.saturating_add(1);
            stats.dirty_unloaded_cells = stats.dirty_unloaded_cells.saturating_add(1);
            stats.dirty_bytes = stats.dirty_bytes.saturating_add(resident_bytes);
        }
        LargeTableEntryState::DirtyLoaded => {
            stats.loaded_cells = stats.loaded_cells.saturating_add(1);
            stats.dirty_cells = stats.dirty_cells.saturating_add(1);
            stats.dirty_loaded_cells = stats.dirty_loaded_cells.saturating_add(1);
            stats.loaded_bytes = stats.loaded_bytes.saturating_add(resident_bytes);
            stats.dirty_bytes = stats.dirty_bytes.saturating_add(resident_bytes);
        }
    }
}

#[cfg(any(test, feature = "experimental-distributed"))]
impl MemoryStats {
    pub(super) fn add(&mut self, other: &Self) {
        self.flat_bytes = self.flat_bytes.saturating_add(other.flat_bytes);
        self.flat_entries = self.flat_entries.saturating_add(other.flat_entries);
        self.blob_bytes = self.blob_bytes.saturating_add(other.blob_bytes);
        self.data_entries = self.data_entries.saturating_add(other.data_entries);
        self.data_key_bytes = self.data_key_bytes.saturating_add(other.data_key_bytes);
        self.data_map_bytes = self.data_map_bytes.saturating_add(other.data_map_bytes);
        self.resident_bytes = self.resident_bytes.saturating_add(other.resident_bytes);
        self.bloom_bytes = self.bloom_bytes.saturating_add(other.bloom_bytes);
        self.value_cache_bytes = self
            .value_cache_bytes
            .saturating_add(other.value_cache_bytes);
        self.loaded_cells = self.loaded_cells.saturating_add(other.loaded_cells);
        self.dirty_cells = self.dirty_cells.saturating_add(other.dirty_cells);
        self.loaded_clean_cells = self
            .loaded_clean_cells
            .saturating_add(other.loaded_clean_cells);
        self.dirty_loaded_cells = self
            .dirty_loaded_cells
            .saturating_add(other.dirty_loaded_cells);
        self.dirty_unloaded_cells = self
            .dirty_unloaded_cells
            .saturating_add(other.dirty_unloaded_cells);
        self.empty_cells = self.empty_cells.saturating_add(other.empty_cells);
        self.unloaded_cells = self.unloaded_cells.saturating_add(other.unloaded_cells);
        self.loaded_bytes = self.loaded_bytes.saturating_add(other.loaded_bytes);
        self.dirty_bytes = self.dirty_bytes.saturating_add(other.dirty_bytes);
        for index in 0..self.state_counts.len() {
            self.state_counts[index] =
                self.state_counts[index].saturating_add(other.state_counts[index]);
            self.state_bytes[index] =
                self.state_bytes[index].saturating_add(other.state_bytes[index]);
        }
    }

    /// Publish the aggregate under the names the Sui adapter visitor uses.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn visit(&self, set: &mut impl FnMut(&'static str, u64)) {
        set("index_flat_bytes", self.flat_bytes);
        set("index_blob_bytes", self.blob_bytes);
        set("index_flat_entries", self.flat_entries);
        set("data_map_entries", self.data_entries);
        set("data_map_key_bytes", self.data_key_bytes);
        set("data_map_bytes", self.data_map_bytes);
        set("index_resident_bytes", self.resident_bytes);
        set("bloom_bytes", self.bloom_bytes);
        set("value_cache_bytes", self.value_cache_bytes);
        set("index_loaded_cells", self.loaded_cells);
        set("index_dirty_cells", self.dirty_cells);
        set("index_loaded_clean_cells", self.loaded_clean_cells);
        set("index_dirty_loaded_cells", self.dirty_loaded_cells);
        set("index_dirty_unloaded_cells", self.dirty_unloaded_cells);
        set("index_empty_cells", self.empty_cells);
        set("index_unloaded_cells", self.unloaded_cells);
        set("index_loaded_bytes", self.loaded_bytes);
        set("index_dirty_bytes", self.dirty_bytes);
        const STATE_COUNT_STATS: [&str; 5] = [
            "entry_state_empty",
            "entry_state_unloaded",
            "entry_state_loaded",
            "entry_state_dirty_unloaded",
            "entry_state_dirty_loaded",
        ];
        const STATE_BYTE_STATS: [&str; 5] = [
            "entry_state_bytes_empty",
            "entry_state_bytes_unloaded",
            "entry_state_bytes_loaded",
            "entry_state_bytes_dirty_unloaded",
            "entry_state_bytes_dirty_loaded",
        ];
        for index in 0..STATE_COUNT_STATS.len() {
            set(STATE_COUNT_STATS[index], self.state_counts[index]);
            set(STATE_BYTE_STATS[index], self.state_bytes[index]);
        }
    }
}

impl<P: IndexPosition> LargeTable<P> {
    /// True when the database's metrics handles exist and the memory-gauge
    /// reporter is enabled (`memory_gauge_interval_secs > 0`).
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn memory_stats_enabled(&self) -> bool {
        self.metrics.memory_stats_enabled() && self.config.memory_gauge_interval_secs > 0
    }

    /// Refresh the cold memory snapshot when the configured interval elapsed.
    ///
    /// This is the single reporter contract: the Sui adapter calls it from
    /// its periodic scrape. Between walks it returns the last snapshot so the
    /// published gauge names and values stay stable. Disabled metrics or a
    /// zero interval return `None` without walking or calling `mallinfo2`.
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn report_memory_stats_if_due(&self) -> Option<MemorySnapshot> {
        if !self.memory_stats_enabled() {
            return None;
        }
        let interval = Duration::from_secs(self.config.memory_gauge_interval_secs);
        let mut state = self.memory_stats_state.lock();
        if let Some(last_walk) = state.last_walk
            && last_walk.elapsed() < interval
        {
            return state.snapshot;
        }
        Some(self.run_memory_stats_walk(&mut state))
    }

    /// Walk every cell once and publish the logical index-memory gauges.
    ///
    /// The per-cell fields read here are O(1): the flat buffer length and
    /// entry count, the overlay key count and key bytes, the level positions
    /// and the Bloom filter bit length. Each row lock copies those raw
    /// counters into a reusable sample buffer and is released before any
    /// aggregation, so the hold is minimal. The caller is a cold periodic
    /// reporter (the Sui adapter sampler) or a test.
    #[cfg(test)]
    pub(crate) fn report_memory_stats(&self) -> MemoryStats {
        self.report_memory_stats_with_allocator().0
    }

    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(super) fn report_memory_stats_with_allocator(
        &self,
    ) -> (MemoryStats, Option<crate::metrics::AllocatorStats>) {
        let started = Instant::now();
        let (stats, allocator) = self.collect_memory_stats();
        self.metrics
            .memory_gauges()
            .memory_stats_walk_mcs
            .observe(started.elapsed().as_micros() as f64);
        (stats, allocator)
    }

    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(super) fn run_memory_stats_walk(&self, state: &mut MemoryStatsState) -> MemorySnapshot {
        let started = Instant::now();
        let (stats, allocator) = self.report_memory_stats_with_allocator();
        let snapshot = MemorySnapshot { stats, allocator };
        state.last_walk = Some(started);
        state.snapshot = Some(snapshot);
        state.walks = state.walks.saturating_add(1);
        snapshot
    }

    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(super) fn collect_memory_stats(
        &self,
    ) -> (MemoryStats, Option<crate::metrics::AllocatorStats>) {
        let data_map_entry_bytes =
            u64::try_from(
                std::mem::size_of::<Bytes>()
                    + std::mem::size_of::<
                        crate::index::versioned_overlay::Versions<IndexWalPosition<P>>,
                    >(),
            )
            .unwrap_or(u64::MAX);
        let mut total = MemoryStats::default();
        let mut samples: Vec<MemoryCellSample> = Vec::new();
        let mut frames: Vec<u32> = Vec::new();
        let gauges = self.metrics.memory_gauges();
        for ks_table in &self.table {
            let mut stats = MemoryStats::default();
            let mut state_bytes = [0u64; 5];
            let mut state_counts = [0u64; 5];
            for mutex in ks_table.rows.mutexes() {
                loop {
                    let lock = mutex.lock();
                    samples.clear();
                    frames.clear();
                    let samples_capacity = samples.capacity();
                    let frames_capacity = frames.capacity();
                    let copied = copy_memory_samples(
                        &lock.entries,
                        &mut samples,
                        &mut frames,
                        samples_capacity,
                        frames_capacity,
                    );
                    drop(lock);
                    if copied {
                        break;
                    }
                    let next_samples = samples_capacity.saturating_mul(2).max(16);
                    let next_frames = frames_capacity.saturating_mul(2).max(16);
                    samples.clear();
                    frames.clear();
                    samples.reserve(next_samples);
                    frames.reserve(next_frames);
                }
                for sample in &samples {
                    let blob_bytes = sample_blob_bytes(&frames, sample);
                    accumulate_memory_sample(
                        &mut stats,
                        &mut state_bytes,
                        &mut state_counts,
                        *sample,
                        blob_bytes,
                        data_map_entry_bytes,
                    );
                }
            }
            stats.state_bytes = state_bytes;
            stats.state_counts = state_counts;
            let ks_name = ks_table.context.name();
            let set = |gauge: &crate::metrics::MetricIntGaugeVec, value: u64| {
                gauge
                    .with_label_values(&[ks_name])
                    .set(saturating_i64(value));
            };
            set(&gauges.index_flat_bytes, stats.flat_bytes);
            set(&gauges.index_blob_bytes, stats.blob_bytes);
            set(&gauges.index_flat_entries, stats.flat_entries);
            set(&gauges.data_map_entries, stats.data_entries);
            set(&gauges.data_map_key_bytes, stats.data_key_bytes);
            set(&gauges.data_map_bytes, stats.data_map_bytes);
            set(&gauges.index_resident_bytes, stats.resident_bytes);
            set(&gauges.bloom_bytes, stats.bloom_bytes);
            set(&gauges.index_loaded_cells, stats.loaded_cells);
            set(&gauges.index_dirty_cells, stats.dirty_cells);
            set(&gauges.index_loaded_clean_cells, stats.loaded_clean_cells);
            set(&gauges.index_dirty_loaded_cells, stats.dirty_loaded_cells);
            set(
                &gauges.index_dirty_unloaded_cells,
                stats.dirty_unloaded_cells,
            );
            set(&gauges.index_empty_cells, stats.empty_cells);
            set(&gauges.index_unloaded_cells, stats.unloaded_cells);
            set(&gauges.index_loaded_bytes, stats.loaded_bytes);
            set(&gauges.index_dirty_bytes, stats.dirty_bytes);
            let state_names = [
                "empty",
                "unloaded",
                "loaded",
                "dirty_unloaded",
                "dirty_loaded",
            ];
            for ((name, bytes), count) in state_names.iter().zip(state_bytes).zip(state_counts) {
                gauges
                    .entry_state_bytes
                    .with_label_values(&[ks_name, name])
                    .set(saturating_i64(bytes));
                self.metrics
                    .entry_state
                    .with_label_values(&[ks_name, name])
                    .set(saturating_i64(count));
            }
            total.add(&stats);
        }
        let allocator = crate::metrics::AllocatorStats::get();
        if let Some(stats) = allocator {
            self.metrics.report_process_allocator(&stats);
        }
        (total, allocator)
    }

    #[cfg(test)]
    pub(crate) fn memory_stats_walk_count(&self) -> u64 {
        self.memory_stats_state.lock().walks
    }

    #[cfg(test)]
    pub(crate) fn mark_memory_stats_due_for_test(&self) {
        self.memory_stats_state.lock().last_walk = None;
    }
}

impl<P: IndexPosition> LargeTableEntry<P> {
    /// The value-byte cadence this cell compares with the snapshot thresholds.
    /// Native uses the cut's own byte position, exactly as upstream compared
    /// `last_processed`; a version-carrying position uses its stored counter.
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(super) fn value_cache_bytes(&self) -> usize {
        if P::SEPARATE_CADENCE {
            self.extra.value_cache_bytes()
        } else {
            self.value_lru.as_ref().map_or(0, |lru| {
                lru.iter()
                    .map(|(key, (full_key, value))| key.len() + full_key.len() + value.len())
                    .sum()
            })
        }
    }
}
