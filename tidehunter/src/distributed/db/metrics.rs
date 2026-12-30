//! What the adapter counts and times, under the names of native's `Db`.

use super::*;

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

/// Times a call into a histogram handle it borrows, so that a call never
/// clones one (two `Arc` bumps on a path that records every call).
struct HistogramTimer<'a> {
    histogram: &'a MetricHistogram,
    start: Instant,
}

impl<'a> HistogramTimer<'a> {
    fn start(histogram: &'a MetricHistogram) -> Self {
        Self {
            histogram,
            start: Instant::now(),
        }
    }
}

impl Drop for HistogramTimer<'_> {
    fn drop(&mut self) {
        self.histogram
            .observe(self.start.elapsed().as_micros() as f64);
    }
}

/// [`HistogramTimer`] for a microsecond counter.
struct CounterTimer<'a> {
    counter: &'a MetricIntCounter,
    start: Instant,
}

impl<'a> CounterTimer<'a> {
    fn start(counter: &'a MetricIntCounter) -> Self {
        Self {
            counter,
            start: Instant::now(),
        }
    }
}

impl Drop for CounterTimer<'_> {
    fn drop(&mut self) {
        self.counter.inc_by(self.start.elapsed().as_micros() as u64);
    }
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
        HistogramTimer::start(&self.get[ks.as_usize()])
    }

    pub(super) fn exists_timer(&self, ks: KeySpace) -> impl Drop + '_ {
        HistogramTimer::start(&self.exists[ks.as_usize()])
    }

    /// The timer of one `insert`, or of one `remove` when `delete` is set.
    pub(super) fn single_timer(&self, ks: KeySpace, delete: bool) -> impl Drop + '_ {
        let ops = if delete { &self.remove } else { &self.insert };
        HistogramTimer::start(&ops[ks.as_usize()])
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
        HistogramTimer::start(&self.write_batch)
    }

    pub(super) fn write_batch_times_timer(&self) -> impl Drop + '_ {
        CounterTimer::start(&self.write_batch_times)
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
    /// Visits local counter snapshots; no owner is asked. The return value is
    /// part of the adapter's interface and is always `Some` here.
    pub fn try_visit_timing_metrics(&self, mut set: impl FnMut(&'static str, u64)) -> Option<()> {
        if let Backend::Remote(remote) = &self.backend {
            set(
                "write_commit_errors",
                remote.write_commit_errors.load(Ordering::Relaxed),
            );
            set("recovery_cut_below_confirmed", remote.cut_below_confirmed);
            remote.db.visit_read_counters(&mut set);
            remote.iterator_counters.visit(&mut set);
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
            set("open_limit_used_percent", remote.db.limit_used_percent());
            remote.db.visit_retirement_gauges(&mut set);
            set(
                "retirement_busy_replies",
                remote.db.retirement_busy_replies(),
            );
            set("older_rows_without_end", remote.db.older_rows_without_end());
            // A CRC or key-binding failure of a fetched member.
            set(
                "value_decode_failures",
                remote.db.value_reader().decode_failure_count(),
            );
        }
        Some(())
    }
}
