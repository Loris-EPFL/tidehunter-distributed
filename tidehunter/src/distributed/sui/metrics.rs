//! What the adapter counts and times, under the names of native's `Db`.

use super::*;

/// Cumulative completed spans, including failed calls and unwinding. Nanoseconds
/// are sums across callers, not wall time or means. Recording allocates nothing.
/// Errors mean Err/unwind at that boundary.
#[derive(Default)]
pub(super) struct Stage {
    pub(super) ns: AtomicU64,
    pub(super) calls: AtomicU64,
    pub(super) errors: AtomicU64,
}
struct StageTimer<'a> {
    stage: &'a Stage,
    began: Instant,
    failed: bool,
}
impl Stage {
    fn record(&self, ns: u64, failed: bool) {
        self.ns.fetch_add(ns, Ordering::Relaxed);
        if failed {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
    }
    fn start(&self) -> StageTimer<'_> {
        StageTimer {
            stage: self,
            began: Instant::now(),
            failed: true,
        }
    }
    pub(super) fn measure<T>(&self, f: impl FnOnce() -> T) -> T {
        let mut timer = self.start();
        let result = f();
        timer.failed = false;
        result
    }
}
impl Drop for StageTimer<'_> {
    fn drop(&mut self) {
        let ns = self.began.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.stage.record(ns, self.failed);
    }
}
macro_rules! visit_stages {
    ($set:ident, $owner:expr, $($field:ident),+ $(,)?) => {
        $(
            $set(concat!(stringify!($field), "_ns"), $owner.$field.ns.load(Ordering::Relaxed));
            $set(concat!(stringify!($field), "_calls"), $owner.$field.calls.load(Ordering::Relaxed));
            $set(concat!(stringify!($field), "_errors"), $owner.$field.errors.load(Ordering::Relaxed));
        )+
    };
}

/// Engine `Db` operation metrics of the remote backend, resolved once per
/// keyspace at open: a call never looks up a label pair or allocates.
///
/// The adapter records at its API boundary, where native `Db` records for
/// its backend, so each call is observed exactly once and internal work
/// (relocation, snapshots, retries, audits) is not counted. The label values
/// are native's: `get` per key of a `multi_get`, `exists` per key of a
/// `multi_exists`, `insert` and `remove` per keyspace, and `write_batch` with
/// the native untagged `ks=""`. A committed write also counts, as native does,
/// its WAL record bytes per keyspace and kind, and a batch its puts and
/// deletes.
pub(super) struct EngineOpMetrics {
    get: Vec<MetricHistogram>,
    exists: Vec<MetricHistogram>,
    insert: Vec<MetricHistogram>,
    remove: Vec<MetricHistogram>,
    record_bytes: Vec<MetricIntCounter>,
    tombstone_bytes: Vec<MetricIntCounter>,
    batch_puts: MetricIntCounter,
    batch_deletes: MetricIntCounter,
    write_batch: MetricHistogram,
    write_batch_times: MetricIntCounter,
}

/// The WAL bytes of the native record frame of `mutation`.
pub(super) fn record_frame_bytes(mutation: &Mutation) -> u64 {
    (crate::distributed::frame::RECORD_HEADER_LEN + mutation.native_len()) as u64
}

/// What native counts for one batch, taken before the batch moves into its
/// commit and recorded only when the commit succeeds.
#[derive(Default)]
pub(super) struct BatchTally {
    puts: u64,
    deletes: u64,
    /// Record and tombstone bytes of each keyspace the batch names.
    bytes: SmallVec<[(KeySpace, u64, u64); 8]>,
}

impl BatchTally {
    pub(super) fn of(mutations: &[Mutation]) -> Self {
        let mut tally = Self::default();
        for mutation in mutations {
            let (keyspace, put) = match mutation {
                Mutation::Put { keyspace, .. } => (*keyspace, true),
                Mutation::Delete { keyspace, .. } => (*keyspace, false),
                Mutation::DropCells { .. } => continue,
            };
            let at = tally
                .bytes
                .iter()
                .position(|(known, ..)| *known == keyspace)
                .unwrap_or_else(|| {
                    tally.bytes.push((keyspace, 0, 0));
                    tally.bytes.len() - 1
                });
            let bytes = record_frame_bytes(mutation);
            if put {
                tally.puts += 1;
                tally.bytes[at].1 += bytes;
            } else {
                tally.deletes += 1;
                tally.bytes[at].2 += bytes;
            }
        }
        tally
    }
}

impl EngineOpMetrics {
    pub(super) fn new(metrics: &Metrics, shape: &KeyShape) -> Self {
        let ops = |op: DbOpKind| -> Vec<MetricHistogram> {
            shape
                .iter_ks()
                .map(|ks| {
                    metrics
                        .db_op_mcs
                        .with_label_values(&[op.as_ref(), ks.name()])
                })
                .collect()
        };
        let wal_bytes = |kind: WalEntryKind| -> Vec<MetricIntCounter> {
            shape
                .iter_ks()
                .map(|ks| {
                    metrics
                        .wal_written_bytes_type
                        .with_label_values(&[kind.as_ref(), ks.name()])
                })
                .collect()
        };
        Self {
            get: ops(DbOpKind::Get),
            exists: ops(DbOpKind::Exists),
            insert: ops(DbOpKind::Insert),
            remove: ops(DbOpKind::Remove),
            record_bytes: wal_bytes(WalEntryKind::Record),
            tombstone_bytes: wal_bytes(WalEntryKind::Tombstone),
            batch_puts: metrics
                .write_batch_operations
                .with_label_values(&["", "put"]),
            batch_deletes: metrics
                .write_batch_operations
                .with_label_values(&["", "delete"]),
            // Native's batch op carries the batch tag in the `ks` label; the
            // adapter has no tags, so it uses native's default empty tag.
            write_batch: metrics.db_op_mcs.with_label_values(&["write_batch", ""]),
            write_batch_times: metrics.write_batch_times.with_label_values(&["", "write"]),
        }
    }

    /// The scalar read timer borrows the pre-resolved per-keyspace handle:
    /// the label lookup happened at open, and a per-call clone of it is a
    /// needless pair of `Arc` bumps on a path that records every call.
    pub(super) fn get_timer(&self, ks: KeySpace) -> impl Drop + '_ {
        self.get[ks.as_usize()].mcs_timer_ref()
    }

    pub(super) fn exists_timer(&self, ks: KeySpace) -> impl Drop + '_ {
        self.exists[ks.as_usize()].mcs_timer_ref()
    }

    /// The timer of one `insert`, or of one `remove` when `delete` is set.
    pub(super) fn single_timer(&self, ks: KeySpace, delete: bool) -> impl Drop + '_ {
        let ops = if delete { &self.remove } else { &self.insert };
        ops[ks.as_usize()].mcs_timer_ref()
    }

    /// The WAL bytes of one committed `insert` or `remove`.
    pub(super) fn record_single(&self, ks: KeySpace, delete: bool, bytes: u64) {
        let counters = if delete {
            &self.tombstone_bytes
        } else {
            &self.record_bytes
        };
        counters[ks.as_usize()].inc_by(bytes);
    }

    /// The WAL bytes and operations of one committed batch.
    pub(super) fn record_batch(&self, tally: &BatchTally) {
        for &(ks, records, tombstones) in &tally.bytes {
            self.record_bytes[ks.as_usize()].inc_by(records);
            self.tombstone_bytes[ks.as_usize()].inc_by(tombstones);
        }
        self.batch_puts.inc_by(tally.puts);
        self.batch_deletes.inc_by(tally.deletes);
    }

    pub(super) fn write_batch_timer(&self) -> impl Drop + '_ {
        self.write_batch.mcs_timer_ref()
    }

    pub(super) fn write_batch_times_timer(&self) -> impl Drop + '_ {
        self.write_batch_times.mcs_timer_ref()
    }

    /// One `get` observation per key, as native's per-key `Db::get` loop does.
    /// The batch is one owner round trip, so each key gets an equal share of
    /// the measured call instead of an individually measured span.
    pub(super) fn observe_gets(&self, ks: KeySpace, keys: usize, elapsed_mcs: u128) {
        self.observe_per_key(&self.get[ks.as_usize()], keys, elapsed_mcs);
    }

    /// One `exists` observation per key, as native's per-key `Db::exists` loop.
    pub(super) fn observe_exists(&self, ks: KeySpace, keys: usize, elapsed_mcs: u128) {
        self.observe_per_key(&self.exists[ks.as_usize()], keys, elapsed_mcs);
    }

    fn observe_per_key(&self, histogram: &MetricHistogram, keys: usize, elapsed_mcs: u128) {
        if keys == 0 {
            return;
        }
        let per_key_mcs = elapsed_mcs as f64 / keys as f64;
        for _ in 0..keys {
            histogram.observe(per_key_mcs);
        }
    }
}

impl Db {
    /// Refresh the cold memory-gauge snapshot when its configured interval
    /// elapsed. A cold reporter thread calls this; there is no data-path work.
    pub fn refresh_memory_stats_if_due(&self) -> bool {
        match &self.backend {
            Backend::Native(db) => db.refresh_memory_stats_if_due(),
            Backend::Remote(remote) => remote.db.report_memory_stats_if_due().is_some(),
        }
    }

    /// Publish the cold index-memory snapshot and the process allocator state
    /// into the caller's timing-metric visitor. The caller's sampler is the
    /// single periodic reporter: the O(cells) walk and the `mallinfo2` sample
    /// run at most once per `memory_gauge_interval_secs` (0 disables both),
    /// and scrapes between walks emit the cached snapshot so gauge names and
    /// values stay stable.
    fn visit_memory_metrics(&self, set: &mut impl FnMut(&'static str, u64)) {
        let snapshot = match &self.backend {
            Backend::Native(db) => db.report_memory_stats_if_due(),
            Backend::Remote(remote) => remote.db.report_memory_stats_if_due(),
        };
        let Some(snapshot) = snapshot else {
            return;
        };
        snapshot.stats.visit(set);
        if let Some(allocator) = snapshot.allocator {
            allocator.visit(set);
        }
    }

    /// Visits local counter snapshots; no owner is asked. Scalar and commit
    /// totals include their nested engine stages: they are not additive CPU or
    /// wall-clock fractions. The return value is part of the adapter's
    /// interface and is always `Some` here.
    pub fn try_visit_timing_metrics(&self, mut set: impl FnMut(&'static str, u64)) -> Option<()> {
        self.visit_memory_metrics(&mut set);
        visit_stages!(set, self, write_gate_wait);
        set(
            "remote_timing_available",
            u64::from(self.native().is_none()),
        );
        if let Backend::Remote(remote) = &self.backend {
            set(
                "write_commit_calls",
                self.operations.load(Ordering::Relaxed),
            );
            set(
                "write_commit_errors",
                remote.write_commit_errors.load(Ordering::Relaxed),
            );
            set("recovery_cut_below_confirmed", remote.cut_below_confirmed);
            remote.db.visit_read_counters(&mut set);
            set(
                "iterator_latched_skips",
                remote.latched_skips.load(Ordering::Relaxed),
            );
            remote.iterator_metrics.visit(&mut set);
            set(
                "snapshot_latch_deferrals",
                remote.db.snapshot_latch_deferrals(),
            );
            // Pressure of the retained-generation table (owner streams against
            // the control-region bound): 1 from 75 % of the bound, where the
            // open already asked relocation to retire old generations.
            let pressure = remote.db.stream_pressure();
            set("retained_streams", pressure.streams as u64);
            set("retained_stream_pressure", u64::from(pressure.is_soft()));
            set("relocation_files_left", remote.db.relocation_files_left());
            remote.db.visit_retirement_gauges(&mut set);
            set(
                "retirement_busy_replies",
                remote.db.retirement_busy_replies(),
            );
            set("older_rows_without_end", remote.db.older_rows_without_end());
            // The value reader's cache and integrity counters: a CRC or key-binding
            // failure of a fetched member is a decode failure, counted here.
            let reader = remote.db.value_reader();
            set("value_cache_hits", reader.cache_hits());
            set("value_cache_misses", reader.cache_misses());
            set("value_decode_failures", reader.decode_failure_count());
            let snapshot = remote.db.write_metrics();
            coordinator_evidence::visit_coordinator_io(&mut set);
            let authority = snapshot.authority;
            set("write_authority_windows", authority.authority_windows);
            set("write_authority_batches", authority.authority_batches);
            let pipeline = snapshot.pipeline;
            set("write_append_requests", pipeline.append_requests);
            set("write_concurrent_admitted", pipeline.concurrent_admitted);
            set(
                "write_concurrent_pending_peak",
                pipeline.concurrent_pending_peak as u64,
            );
            set(
                "write_concurrent_queued_peak",
                pipeline.concurrent_queued_peak as u64,
            );
            set(
                "write_concurrent_queue_bytes_peak",
                pipeline.concurrent_queue_bytes_peak as u64,
            );
            let cache = snapshot.read_cache;
            set("cache_inserts", cache.inserts);
            set("cache_bypass_admission", cache.bypass_admission);
            set("cache_rejected_oversize", cache.rejected_oversize);
            set("cache_bypass_disabled", cache.bypass_disabled);
            set("cache_bypass_eviction_limit", cache.bypass_eviction_limit);
            set("cache_admitted_bytes", cache.admitted_bytes);
            set("cache_entries", cache.entries as u64);
        }
        Some(())
    }
}
