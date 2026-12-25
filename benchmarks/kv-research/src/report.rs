use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, Opts, Registry, TextEncoder,
};
use serde::Serialize;
use std::borrow::Cow;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

use crate::backend::{BackendInfo, BackendResult};
use crate::duration_ns;
/// Raw sample queue: owner is the single `kv-research-sample-writer` thread; producers are the
/// scheduling task (completions, rejections) and snapshot flush requests.
/// Capacity: 4096 messages (about 0.5 MiB of generic samples; replay adds a fixed identity).
/// Up to 65536 admitted requests can drain one row each, so the queue can fill before recording ends.
/// Full-queue policy: old single streams wait and count the stall. Interference rows use
/// `try_send`; saturation fails the case and marks raw samples incomplete. Admission never
/// waits for telemetry in interference. Flush requests use `try_send` and are skipped when full.
/// Shutdown: `finish` drops the sender, the writer drains every queued row, flushes and syncs.
const RAW_SAMPLE_QUEUE_CAPACITY: usize = 4096;

const LATENCY_BUCKETS_SECONDS: &[f64] = &[
    0.000_001, 0.000_002, 0.000_005, 0.000_010, 0.000_020, 0.000_050, 0.000_100, 0.000_200,
    0.000_500, 0.001, 0.002, 0.005, 0.010, 0.020, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0,
    30.0,
];

/// Independent measurement populations. Old single-stream rows leave this column empty.
#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Stream {
    Read,
    Put,
}

impl Stream {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Put => "put",
        }
    }
}

#[derive(Default, Debug, Serialize)]
pub struct StreamCounts {
    pub offered: u64,
    pub admitted: u64,
    pub completed: u64,
    pub successful: u64,
    pub rejected: u64,
    /// Accepted calls without a terminal worker response at the drain boundary.
    pub failed: u64,
    pub first_dispatch_ns: Option<u64>,
    pub last_completion_ns: Option<u64>,
}

#[derive(Serialize)]
pub struct InterferenceResult {
    pub schema_version: u32,
    pub case_id: String,
    pub read: StreamCounts,
    pub put: StreamCounts,
    pub measurement_drained: bool,
    pub read_offered_per_second: u64,
    pub measurement_elapsed_ns: u64,
    pub window_start_ns: u64,
    pub window_end_ns: u64,
}

#[derive(Clone, Debug)]
pub struct Sample {
    pub stream: Option<Stream>,
    pub phase: &'static str,
    pub operation: &'static str,
    pub outcome: &'static str,
    pub caller_sample_id: Option<u64>,
    pub scheduled_ns: u64,
    pub dispatched_ns: u64,
    pub dispatch_observed: bool,
    pub completed_ns: u64,
    pub api_ns: u64,
    pub response_ns: u64,
    pub scheduling_ns: u64,
    /// Benchmark worker release: end of oracle verification, on the same origin clock as
    /// `completed_ns`. `completed_ns` stays the API boundary; the difference is oracle cost.
    pub released_ns: u64,
    pub logical_keys: u64,
    pub bytes: u64,
    pub error_kind: Cow<'static, str>,
}

#[derive(Serialize)]
pub struct DistributionSummary {
    pub count: u64,
    pub min_ns: Option<u64>,
    pub max_ns: Option<u64>,
    /// Arithmetic mean of the population. The scheduling population carries the
    /// per-call queue-wait term that the no-waiting latency rule qualifies on.
    pub mean_ns: Option<u64>,
    pub p50_upper_bound_ns: Option<u64>,
    pub p90_upper_bound_ns: Option<u64>,
    pub p99_upper_bound_ns: Option<u64>,
    pub p999_upper_bound_ns: Option<u64>,
    pub quantile_method: &'static str,
}

/// The histogram of a whole population: a bucket is at most 1/128 of its value.
type LatencyAccumulator = Histogram<7>;
/// The histogram of one second of the rate trace: one bucket per power of two,
/// so an hour of seconds stays small.
type SecondHistogram = Histogram<0>;

/// Log-linear histogram with `2^S` buckets per power of two. Values below
/// `2^(S+1)` have a bucket of their own. `bins` grows to the largest value seen.
#[derive(Default)]
struct Histogram<const S: u32> {
    count: u64,
    sum_ns: u64,
    min_ns: u64,
    max_ns: u64,
    bins: Vec<u64>,
}

impl<const S: u32> Histogram<S> {
    fn index(value: u64) -> usize {
        let exponent = u64::BITS - value.max(1).leading_zeros() - 1;
        if exponent <= S {
            value as usize
        } else {
            let shift = exponent - S;
            ((shift as usize) << S) + (value >> shift) as usize
        }
    }

    /// The largest value of bucket `index`.
    fn upper_bound(index: usize) -> u64 {
        if index < 2 << S {
            return index as u64;
        }
        let shift = (index >> S) - 1;
        let base = (index - (shift << S)) as u128;
        u64::try_from(((base + 1) << shift) - 1).unwrap_or(u64::MAX)
    }

    fn grow(&mut self, len: usize) {
        if self.bins.len() < len {
            self.bins.resize(len, 0);
        }
    }

    fn merge(&mut self, other: Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            self.min_ns = other.min_ns;
            self.max_ns = other.max_ns;
        } else {
            self.min_ns = self.min_ns.min(other.min_ns);
            self.max_ns = self.max_ns.max(other.max_ns);
        }
        self.count += other.count;
        self.sum_ns = self.sum_ns.saturating_add(other.sum_ns);
        self.grow(other.bins.len());
        for (bin, count) in self.bins.iter_mut().zip(other.bins) {
            *bin += count;
        }
    }

    fn observe(&mut self, value: u64) {
        if self.count == 0 {
            self.min_ns = value;
            self.max_ns = value;
        } else {
            self.min_ns = self.min_ns.min(value);
            self.max_ns = self.max_ns.max(value);
        }
        self.count += 1;
        self.sum_ns = self.sum_ns.saturating_add(value);
        let index = Self::index(value);
        self.grow(index + 1);
        self.bins[index] += 1;
    }

    fn quantile_upper_bound(&self, numerator: u64, denominator: u64) -> Option<u64> {
        if self.count == 0 {
            return None;
        }
        // Count is bounded by admitted run operations; integer ranks avoid floating rounding.
        let target = (self.count * numerator).div_ceil(denominator);
        let mut cumulative = 0;
        for (index, count) in self.bins.iter().enumerate() {
            cumulative += count;
            if cumulative >= target.max(1) {
                return Some(Self::upper_bound(index));
            }
        }
        Some(self.max_ns)
    }

    /// The whole population, so that the populations of two client machines
    /// can be added: their quantiles cannot be.
    fn export(&self) -> serde_json::Value {
        let bins: Vec<(usize, u64)> = self
            .bins
            .iter()
            .copied()
            .enumerate()
            .filter(|&(_, count)| count > 0)
            .collect();
        serde_json::json!({
            "sub_bucket_bits": S,
            "count": self.count,
            "sum_ns": self.sum_ns,
            "min_ns": self.min_ns,
            "max_ns": self.max_ns,
            "bins": bins,
        })
    }

    fn summary(&self) -> DistributionSummary {
        DistributionSummary {
            count: self.count,
            min_ns: (self.count > 0).then_some(self.min_ns),
            max_ns: (self.count > 0).then_some(self.max_ns),
            mean_ns: (self.count > 0).then(|| self.sum_ns / self.count),
            p50_upper_bound_ns: self.quantile_upper_bound(50, 100),
            p90_upper_bound_ns: self.quantile_upper_bound(90, 100),
            p99_upper_bound_ns: self.quantile_upper_bound(99, 100),
            p999_upper_bound_ns: self.quantile_upper_bound(999, 1000),
            quantile_method: "upper bound of a log-linear nanosecond histogram bucket, at most 1/128 above the value",
        }
    }
}

#[derive(Serialize)]
pub struct RunSummary {
    pub status: String,
    /// Durability contract and matched comparison cohort; tiers are never mixed in a comparison.
    pub durability: serde_json::Value,
    pub started_unix_seconds: f64,
    pub finished_unix_seconds: f64,
    pub backend: BackendInfo,
    pub execution: serde_json::Value,
    pub phase_counts: serde_json::Value,
    /// Post-measurement relocation fuel: the bounded rewrite stream that keeps
    /// the pass's scan cut behind the published tip. `None` when no relocation
    /// was requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relocation_fuel: Option<serde_json::Value>,
    /// Presence rule the run applied to absent reads. `None` when the run has no
    /// synthetic oracle (trace replay).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oracle_presence: Option<crate::config::OraclePresence>,
    pub distributions: serde_json::Value,
    /// First-half against second-half completion rate of a time-bound measured
    /// window, with the steady verdict. Absent for a count-bound phase.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub steady_state: Option<serde_json::Value>,
    pub limitations: Vec<String>,
}

/// Replay-only identity, attached to a real get or the parent atomic batch call.
#[derive(Clone, Debug, Serialize)]
pub struct ReplayIdentity {
    pub source_checkpoint: u64,
    pub source_tx: Option<u32>,
    pub repetition: u64,
    pub db: u16,
    pub table: Option<u16>,
    pub batch_phase: Option<u16>,
    pub parent_batch: Option<u64>,
    pub members: u64,
}

/// Raw rows and flush requests share one bounded queue so the writer needs no timer.
enum WriterMessage {
    Row(Sample),
    ReplayRow(Sample, ReplayIdentity),
    Flush,
}

/// Result of one bounded admission. `stalled_ns` is `Some` when the queue was full and the
/// sender had to wait for capacity.
struct Admission {
    stalled_ns: Option<u64>,
    delivered: bool,
}

/// Never blocks the calling thread: a full queue suspends only this task until the writer
/// frees capacity. A message is never dropped; a stopped writer is reported as not delivered.
async fn send_bounded(sender: &mpsc::Sender<WriterMessage>, message: WriterMessage) -> Admission {
    match sender.try_send(message) {
        Ok(()) => Admission {
            stalled_ns: None,
            delivered: true,
        },
        Err(mpsc::error::TrySendError::Full(message)) => {
            let started = Instant::now();
            let delivered = sender.send(message).await.is_ok();
            Admission {
                stalled_ns: Some(duration_ns(started.elapsed())),
                delivered,
            }
        }
        Err(mpsc::error::TrySendError::Closed(_)) => Admission {
            stalled_ns: None,
            delivered: false,
        },
    }
}

/// `(operation, outcome, phase)` label values of one metric child set. The backend
/// label is constant per reporter, so it is not part of the key.
type LabelKey = (&'static str, &'static str, &'static str);

/// Pre-resolved children of the labelled metric families for one [`LabelKey`].
///
/// A `with_label_values` call hashes the four label values and takes the metric
/// vector's lock. One read cell records about twenty samples per completion, so
/// each worker resolves the children once and reuses them. A family is resolved
/// only for the outcomes that record it, so the exported series stay the same.
#[derive(Default)]
struct LabelHandles {
    offered: Option<prometheus::IntCounter>,
    keys_offered: Option<prometheus::IntCounter>,
    rejected: Option<prometheus::IntCounter>,
    keys_rejected: Option<prometheus::IntCounter>,
    completed: Option<prometheus::IntCounter>,
    succeeded: Option<prometheus::IntCounter>,
    keys_completed: Option<prometheus::IntCounter>,
    timeout: Option<prometheus::IntCounter>,
    error: Option<prometheus::IntCounter>,
    response_latency: Option<prometheus::Histogram>,
    /// Resolved on the first dispatch-observed sample of this key, because a
    /// pre-dispatch timeout records no API or scheduling observation.
    api_latency: Option<prometheus::Histogram>,
    scheduling_delay: Option<prometheus::Histogram>,
}

impl LabelHandles {
    fn scheduled(
        offered: &IntCounterVec,
        keys_offered: &IntCounterVec,
        labels: &[&str; 4],
    ) -> Self {
        Self {
            offered: Some(offered.with_label_values(labels)),
            keys_offered: Some(keys_offered.with_label_values(labels)),
            ..Self::default()
        }
    }

    fn rejected(
        rejected: &IntCounterVec,
        keys_rejected: &IntCounterVec,
        response_latency: &HistogramVec,
        labels: &[&str; 4],
    ) -> Self {
        Self {
            rejected: Some(rejected.with_label_values(labels)),
            keys_rejected: Some(keys_rejected.with_label_values(labels)),
            response_latency: Some(response_latency.with_label_values(labels)),
            ..Self::default()
        }
    }

    // One outcome resolves the counters that the recording path increments for it.
    #[allow(clippy::too_many_arguments)]
    fn completed(
        completed: &IntCounterVec,
        succeeded: &IntCounterVec,
        keys_completed: &IntCounterVec,
        timeout: &IntCounterVec,
        error: &IntCounterVec,
        response_latency: &HistogramVec,
        labels: &[&str; 4],
        outcome: &str,
    ) -> Self {
        Self {
            completed: Some(completed.with_label_values(labels)),
            succeeded: (outcome == "success").then(|| succeeded.with_label_values(labels)),
            keys_completed: Some(keys_completed.with_label_values(labels)),
            timeout: matches!(outcome, "timeout" | "unknown_mutation")
                .then(|| timeout.with_label_values(labels)),
            error: matches!(outcome, "error" | "wrong_value" | "unexpected_present")
                .then(|| error.with_label_values(labels)),
            response_latency: Some(response_latency.with_label_values(labels)),
            ..Self::default()
        }
    }
}

/// Outcome counts of one phase. A capacity-ladder step judges only its measured
/// window, so the global totals, which also hold preload and warmup arrivals,
/// cannot answer whether that step was sustained.
#[derive(Clone, Copy, Debug, Default)]
pub struct PhaseTotals {
    pub offered: u64,
    pub completed: u64,
    pub succeeded: u64,
    pub rejected: u64,
    pub timeout: u64,
    pub error: u64,
}

/// Bounded per-second trace of the measured window. The plan needs evidence
/// for the steady-state verdict, not a second copy of `samples.csv`, so the
/// trace keeps one fixed histogram per second and drops (and flags) the tail
/// beyond the bound instead of growing with the run.
const RATE_TRACE_MAX_SECONDS: u64 = 3_600;

/// Completion and latency counts of one measured second.
#[derive(Default)]
struct SecondBucket {
    success: u64,
    timeout: u64,
    error: u64,
    rejected: u64,
    api: SecondHistogram,
    response: SecondHistogram,
}

impl SecondBucket {
    fn completed(&self) -> u64 {
        self.success + self.timeout + self.error
    }
}

/// Per-second completion counts and latency quantiles of one measured window.
struct RateTrace {
    /// Measurement-epoch offset on the run origin clock, in nanoseconds.
    epoch_ns: u64,
    window_seconds: u64,
    buckets: std::collections::BTreeMap<u64, SecondBucket>,
    truncated: bool,
}

impl RateTrace {
    fn new(epoch_ns: u64, window_seconds: u64) -> Self {
        Self {
            epoch_ns,
            window_seconds,
            buckets: std::collections::BTreeMap::default(),
            truncated: false,
        }
    }

    /// Second of one sample, or `None` before the window opened. Samples past
    /// the retention bound stay out of the artifact and mark it truncated.
    fn second(&mut self, completed_ns: u64) -> Option<u64> {
        let second = completed_ns.saturating_sub(self.epoch_ns) / 1_000_000_000;
        if second >= RATE_TRACE_MAX_SECONDS {
            self.truncated = true;
            return None;
        }
        Some(second)
    }

    fn observe_completion(&mut self, sample: &Sample) {
        if sample.phase != "measurement" {
            return;
        }
        let Some(second) = self.second(sample.completed_ns) else {
            return;
        };
        let bucket = self.buckets.entry(second).or_default();
        match sample.outcome {
            "success" => bucket.success += 1,
            "timeout" | "unknown_mutation" => bucket.timeout += 1,
            "error" | "wrong_value" | "unexpected_present" => bucket.error += 1,
            _ => {}
        }
        if sample.dispatch_observed {
            bucket.api.observe(sample.api_ns);
        }
        bucket.response.observe(sample.response_ns);
    }

    fn observe_rejection(&mut self, sample: &Sample) {
        if sample.phase != "measurement" {
            return;
        }
        let Some(second) = self.second(sample.completed_ns) else {
            return;
        };
        self.buckets.entry(second).or_default().rejected += 1;
    }

    fn merge(&mut self, other: Self) {
        if other.epoch_ns != self.epoch_ns || other.window_seconds != self.window_seconds {
            // Client shards share one phase epoch; a mismatch would make the
            // merged trace meaningless, so keep only the earlier trace.
            return;
        }
        self.truncated |= other.truncated;
        for (second, bucket) in other.buckets {
            let target = self.buckets.entry(second).or_default();
            target.success += bucket.success;
            target.timeout += bucket.timeout;
            target.error += bucket.error;
            target.rejected += bucket.rejected;
            target.api.merge(bucket.api);
            target.response.merge(bucket.response);
        }
    }

    /// First-half against second-half completion rate over the measured window.
    ///
    /// Only whole seconds inside `[0, window_seconds)` enter either half, so a
    /// drain that completes after the bound cannot bias the verdict.
    #[allow(clippy::cast_precision_loss)]
    fn steady_state(&self) -> Option<serde_json::Value> {
        if self.window_seconds < 2 {
            return None;
        }
        let first_seconds = self.window_seconds / 2;
        let second_seconds = self.window_seconds - first_seconds;
        let mut first = 0_u64;
        let mut second = 0_u64;
        let mut drain = 0_u64;
        for (offset, bucket) in &self.buckets {
            if *offset >= self.window_seconds {
                drain += bucket.completed();
            } else if *offset < first_seconds {
                first += bucket.completed();
            } else {
                second += bucket.completed();
            }
        }
        let first_rate = first as f64 / first_seconds as f64;
        let second_rate = second as f64 / second_seconds as f64;
        let mut reasons = Vec::new();
        let ratio = if second_rate > 0.0 {
            Some(first_rate / second_rate)
        } else {
            reasons.push("second_half_without_completions");
            None
        };
        if first == 0 {
            reasons.push("first_half_without_completions");
        }
        if self.truncated {
            reasons.push("per_second_trace_truncated");
        }
        if let Some(ratio) = ratio
            && (ratio - 1.0).abs() > 0.2
        {
            reasons.push("half_rate_ratio_exceeds_20_percent");
        }
        let steady = reasons.is_empty();
        // The measured window's per-second completions stay in the summary as
        // well as the bounded trace, so one artifact answers the plan's
        // steady-state question without a second CSV join.
        let per_second_completions = (0..self.window_seconds)
            .map(|second| self.buckets.get(&second).map_or(0, SecondBucket::completed))
            .collect::<Vec<_>>();
        Some(serde_json::json!({
            "window_seconds": self.window_seconds,
            "per_second_completions": per_second_completions,
            "first_half_seconds": first_seconds,
            "second_half_seconds": second_seconds,
            "first_half_completions": first,
            "second_half_completions": second,
            "drain_completions": drain,
            "first_half_rate_per_second": first_rate,
            "second_half_rate_per_second": second_rate,
            "ratio": ratio,
            "tolerance": 0.2,
            "steady": steady,
            "reasons": reasons,
            "truncated": self.truncated,
            "rule": "steady when the second-half completion rate stays within 20 percent of the first-half rate over the measured window; completions after the window are drain and are excluded",
        }))
    }

    /// Rows of `rate-trace.csv`, one per second from 0 through the last second
    /// that has a completion or rejection. Empty seconds are zero rows so a
    /// stalled second is visible instead of missing.
    #[allow(clippy::cast_possible_truncation)]
    fn rows(&self) -> Vec<RateTraceRow> {
        let last = self.buckets.keys().next_back().copied().unwrap_or(0);
        // A count-bound trace can be shorter than its configured window; the
        // configured window is a bound, so no rows are invented past the data.
        let end = last.min(RATE_TRACE_MAX_SECONDS - 1);
        let mut rows = Vec::with_capacity(usize::try_from(end).unwrap_or(0) + 1);
        for second in 0..=end {
            let bucket = self.buckets.get(&second);
            rows.push(RateTraceRow {
                second,
                success: bucket.map_or(0, |bucket| bucket.success),
                timeout: bucket.map_or(0, |bucket| bucket.timeout),
                error: bucket.map_or(0, |bucket| bucket.error),
                rejected: bucket.map_or(0, |bucket| bucket.rejected),
                completed: bucket.map_or(0, SecondBucket::completed),
                api_p50_ns: bucket.and_then(|bucket| bucket.api.quantile_upper_bound(50, 100)),
                api_p99_ns: bucket.and_then(|bucket| bucket.api.quantile_upper_bound(99, 100)),
                response_p50_ns: bucket
                    .and_then(|bucket| bucket.response.quantile_upper_bound(50, 100)),
                response_p99_ns: bucket
                    .and_then(|bucket| bucket.response.quantile_upper_bound(99, 100)),
            });
        }
        rows
    }
}

struct RateTraceRow {
    second: u64,
    success: u64,
    timeout: u64,
    error: u64,
    rejected: u64,
    completed: u64,
    api_p50_ns: Option<u64>,
    api_p99_ns: Option<u64>,
    response_p50_ns: Option<u64>,
    response_p99_ns: Option<u64>,
}

impl RateTraceRow {
    fn write<W: Write>(&self, out: &mut W) -> std::io::Result<()> {
        let field = |value: Option<u64>| -> String {
            value.map_or_else(String::new, |value| value.to_string())
        };
        writeln!(
            out,
            "{},{},{},{},{},{},{},{},{},{}",
            self.second,
            self.success,
            self.timeout,
            self.error,
            self.rejected,
            self.completed,
            field(self.api_p50_ns),
            field(self.api_p99_ns),
            field(self.response_p50_ns),
            field(self.response_p99_ns),
        )
    }
}

const RATE_TRACE_HEADER: &str = "second,success,timeout,error,rejected,completed,api_p50_ns,api_p99_ns,response_p50_ns,response_p99_ns";

pub struct Reporter {
    output: PathBuf,
    samples: Option<mpsc::Sender<WriterMessage>>,
    sample_writer: Option<JoinHandle<std::io::Result<()>>>,
    client_shard: bool,
    raw_samples: bool,
    /// Shared with every client fork; `None` lets a phase run through failures.
    halt: Option<Arc<AtomicBool>>,
    registry: Registry,
    pub backend_label: String,
    status: IntGauge,
    snapshot_timestamp: prometheus::Gauge,
    current_phase: IntGauge,
    offered: IntCounterVec,
    completed: IntCounterVec,
    rejected: IntCounterVec,
    timeout: IntCounterVec,
    error: IntCounterVec,
    keys_completed: IntCounterVec,
    keys_offered: IntCounterVec,
    keys_rejected: IntCounterVec,
    succeeded: IntCounterVec,
    api_latency: HistogramVec,
    response_latency: HistogramVec,
    scheduling_delay: HistogramVec,
    offered_total: u64,
    offered_operations: std::collections::BTreeMap<(&'static str, &'static str), u64>,
    phase_totals: std::collections::BTreeMap<&'static str, PhaseTotals>,
    completed_total: u64,
    rejected_total: u64,
    timeout_total: u64,
    error_total: u64,
    keys_completed_total: u64,
    keys_offered_total: u64,
    keys_rejected_total: u64,
    succeeded_total: u64,
    sample_backpressure_ns: u64,
    sample_backpressure_events: u64,
    sample_submit_errors: u64,
    release_samples: u64,
    release_oracle_ns_sum: u64,
    release_oracle_ns_max: u64,
    /// Metric children resolved per label set; see [`LabelHandles`].
    handles: std::collections::HashMap<LabelKey, LabelHandles>,
    distributions: std::collections::BTreeMap<
        (
            &'static str,
            &'static str,
            &'static str,
            &'static str,
            &'static str,
        ),
        LatencyAccumulator,
    >,
    /// Per-second trace of the measured window; `None` outside a measurement.
    rate_trace: Option<RateTrace>,
}

impl Reporter {
    // Register the complete bounded metric schema and its writer lifecycle in one place.
    #[allow(clippy::too_many_lines)]
    pub fn create(output: &Path, registry: Registry, backend_label: String) -> BackendResult<Self> {
        fs::create_dir_all(output)?;
        if fs::read_dir(output)?.next().is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "output directory must be fresh",
            )
            .into());
        }
        let samples_path = output.join("samples.csv.tmp");
        let samples_file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(samples_path)?;
        let (sample_sender, mut sample_receiver) =
            mpsc::channel::<WriterMessage>(RAW_SAMPLE_QUEUE_CAPACITY);
        let sample_writer = thread::Builder::new().name("kv-research-sample-writer".to_owned()).spawn(move || {
            let mut samples = BufWriter::new(samples_file);
            writeln!(samples, "phase,operation,outcome,scheduled_ns,dispatched_ns,dispatch_observed,completed_ns,api_ns,response_ns,scheduling_ns,logical_keys,bytes,error_kind,caller_sample_id,released_ns,stream,source_checkpoint,source_tx,repetition,db,table,batch_phase,parent_batch,members")?;
            let mut next_flush = Instant::now() + Duration::from_secs(1);
            // This dedicated OS thread owns the receiver; blocking here never touches a runtime thread.
            while let Some(message) = sample_receiver.blocking_recv() {
                match message {
                    WriterMessage::Row(sample) => write_sample_row(&mut samples, &sample)?,
                    WriterMessage::ReplayRow(sample, identity) => write_replay_sample_row(&mut samples, &sample, Some(&identity))?,
                    WriterMessage::Flush => samples.flush()?,
                }
                if Instant::now() >= next_flush {
                    samples.flush()?;
                    next_flush = Instant::now() + Duration::from_secs(1);
                }
            }
            samples.flush()?;
            samples.get_ref().sync_all()
        })?;
        let labels = &["backend", "operation", "outcome", "phase"];
        let status = IntGauge::with_opts(Opts::new(
            "kv_comparison_run_status",
            "Run state: 0=running, 1=completed, 2=failed",
        ))?;
        let snapshot_timestamp = prometheus::Gauge::with_opts(Opts::new(
            "kv_comparison_snapshot_timestamp_seconds",
            "Unix time of the last complete metric snapshot",
        ))?;
        let current_phase = IntGauge::with_opts(Opts::new(
            "kv_comparison_current_phase",
            "Active phase code: qualification=1, preload=2, warmup=3, aging=4, measurement=5, drain=6",
        ))?;
        let offered = IntCounterVec::new(
            Opts::new(
                "kv_comparison_offered_total",
                "Scheduled operation arrivals",
            ),
            labels,
        )?;
        let completed = IntCounterVec::new(
            Opts::new(
                "kv_comparison_completed_total",
                "Terminal accepted operations, including timeout and error outcomes",
            ),
            labels,
        )?;
        let rejected = IntCounterVec::new(
            Opts::new(
                "kv_comparison_rejected_total",
                "Open-loop arrivals rejected at bounded admission",
            ),
            labels,
        )?;
        let timeout = IntCounterVec::new(
            Opts::new(
                "kv_comparison_timeout_total",
                "Timed-out or unresolved operations",
            ),
            labels,
        )?;
        let error = IntCounterVec::new(
            Opts::new(
                "kv_comparison_error_total",
                "Failed or correctness-invalid operations",
            ),
            labels,
        )?;
        let keys_completed = IntCounterVec::new(
            Opts::new(
                "kv_comparison_keys_completed_total",
                "Logical keys terminally completed",
            ),
            labels,
        )?;
        let keys_offered = IntCounterVec::new(
            Opts::new(
                "kv_comparison_keys_offered_total",
                "Logical keys in scheduled operations",
            ),
            labels,
        )?;
        let keys_rejected = IntCounterVec::new(
            Opts::new(
                "kv_comparison_keys_rejected_total",
                "Logical keys in rejected arrivals",
            ),
            labels,
        )?;
        let succeeded = IntCounterVec::new(
            Opts::new(
                "kv_comparison_succeeded_total",
                "Operations with successful KV outcomes",
            ),
            labels,
        )?;
        let histogram = |name: &str, help: &str| {
            HistogramVec::new(
                HistogramOpts::new(name, help).buckets(LATENCY_BUCKETS_SECONDS.to_vec()),
                labels,
            )
        };
        let api_latency = histogram(
            "kv_comparison_api_latency_seconds",
            "Backend API-call latency through materialized response",
        )?;
        let response_latency = histogram(
            "kv_comparison_response_latency_seconds",
            "Scheduled-arrival to completed-response latency",
        )?;
        let scheduling_delay = histogram(
            "kv_comparison_scheduling_delay_seconds",
            "Scheduled-arrival to backend dispatch delay",
        )?;
        for collector in [
            Box::new(status.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(snapshot_timestamp.clone()),
            Box::new(current_phase.clone()),
            Box::new(offered.clone()),
            Box::new(completed.clone()),
            Box::new(rejected.clone()),
            Box::new(timeout.clone()),
            Box::new(error.clone()),
            Box::new(keys_completed.clone()),
            Box::new(keys_offered.clone()),
            Box::new(keys_rejected.clone()),
            Box::new(succeeded.clone()),
            Box::new(api_latency.clone()),
            Box::new(response_latency.clone()),
            Box::new(scheduling_delay.clone()),
        ] {
            registry.register(collector)?;
        }
        status.set(0);
        snapshot_timestamp.set(unix_seconds());
        Ok(Self {
            output: output.to_owned(),
            samples: Some(sample_sender),
            sample_writer: Some(sample_writer),
            client_shard: false,
            raw_samples: true,
            halt: None,
            registry,
            backend_label,
            status,
            snapshot_timestamp,
            current_phase,
            offered,
            completed,
            rejected,
            timeout,
            error,
            keys_completed,
            keys_offered,
            keys_rejected,
            succeeded,
            api_latency,
            response_latency,
            scheduling_delay,
            offered_total: 0,
            offered_operations: std::collections::BTreeMap::default(),
            completed_total: 0,
            rejected_total: 0,
            timeout_total: 0,
            error_total: 0,
            keys_completed_total: 0,
            keys_offered_total: 0,
            keys_rejected_total: 0,
            succeeded_total: 0,
            sample_backpressure_ns: 0,
            sample_backpressure_events: 0,
            sample_submit_errors: 0,
            release_samples: 0,
            release_oracle_ns_sum: 0,
            release_oracle_ns_max: 0,
            handles: std::collections::HashMap::default(),
            distributions: std::collections::BTreeMap::default(),
            phase_totals: std::collections::BTreeMap::default(),
            rate_trace: None,
        })
    }

    /// A client owns its counters and distributions. Only metric handles and the bounded
    /// raw-row sender are shared; the original reporter owns snapshots and writer shutdown.
    pub(crate) fn fork_client(&self) -> Self {
        Self {
            output: self.output.clone(),
            samples: self.samples.clone(),
            sample_writer: None,
            client_shard: true,
            raw_samples: self.raw_samples,
            halt: self.halt.clone(),
            registry: self.registry.clone(),
            backend_label: self.backend_label.clone(),
            status: self.status.clone(),
            snapshot_timestamp: self.snapshot_timestamp.clone(),
            current_phase: self.current_phase.clone(),
            offered: self.offered.clone(),
            completed: self.completed.clone(),
            rejected: self.rejected.clone(),
            timeout: self.timeout.clone(),
            error: self.error.clone(),
            keys_completed: self.keys_completed.clone(),
            keys_offered: self.keys_offered.clone(),
            keys_rejected: self.keys_rejected.clone(),
            succeeded: self.succeeded.clone(),
            api_latency: self.api_latency.clone(),
            response_latency: self.response_latency.clone(),
            scheduling_delay: self.scheduling_delay.clone(),
            offered_total: 0,
            offered_operations: std::collections::BTreeMap::default(),
            completed_total: 0,
            rejected_total: 0,
            timeout_total: 0,
            error_total: 0,
            keys_completed_total: 0,
            keys_offered_total: 0,
            keys_rejected_total: 0,
            succeeded_total: 0,
            sample_backpressure_ns: 0,
            sample_backpressure_events: 0,
            sample_submit_errors: 0,
            release_samples: 0,
            release_oracle_ns_sum: 0,
            release_oracle_ns_max: 0,
            handles: std::collections::HashMap::default(),
            distributions: std::collections::BTreeMap::default(),
            phase_totals: std::collections::BTreeMap::default(),
            rate_trace: None,
        }
    }

    pub(crate) fn merge_client(&mut self, client: Self) {
        self.offered_total += client.offered_total;
        for (phase, totals) in client.phase_totals {
            let merged = self.phase_totals.entry(phase).or_default();
            merged.offered += totals.offered;
            merged.completed += totals.completed;
            merged.succeeded += totals.succeeded;
            merged.rejected += totals.rejected;
            merged.timeout += totals.timeout;
            merged.error += totals.error;
        }
        for (population, count) in client.offered_operations {
            *self.offered_operations.entry(population).or_default() += count;
        }
        self.completed_total += client.completed_total;
        self.rejected_total += client.rejected_total;
        self.timeout_total += client.timeout_total;
        self.error_total += client.error_total;
        self.keys_completed_total += client.keys_completed_total;
        self.keys_offered_total += client.keys_offered_total;
        self.keys_rejected_total += client.keys_rejected_total;
        self.succeeded_total += client.succeeded_total;
        self.sample_backpressure_ns += client.sample_backpressure_ns;
        self.sample_backpressure_events += client.sample_backpressure_events;
        self.sample_submit_errors += client.sample_submit_errors;
        self.release_samples += client.release_samples;
        self.release_oracle_ns_sum += client.release_oracle_ns_sum;
        self.release_oracle_ns_max = self.release_oracle_ns_max.max(client.release_oracle_ns_max);
        for (population, values) in client.distributions {
            self.distributions
                .entry(population)
                .or_default()
                .merge(values);
        }
        if let Some(trace) = client.rate_trace {
            match &mut self.rate_trace {
                Some(current) => current.merge(trace),
                None => self.rate_trace = Some(trace),
            }
        }
    }

    /// Keep no raw row; the histograms stay. Call before the first client fork.
    pub(crate) fn disable_raw_samples(&mut self) {
        self.raw_samples = false;
    }

    /// Make [`Self::halted`] report the first failed or rejected call of this
    /// reporter or of any client forked from it. Call before the first fork.
    pub(crate) fn stop_at_first_failure(&mut self) {
        self.halt = Some(Arc::default());
    }

    /// Whether a phase must offer no further call.
    pub(crate) fn halted(&self) -> bool {
        // A lone flag that publishes nothing: the counts travel with the join.
        self.halt
            .as_ref()
            .is_some_and(|halt| halt.load(Ordering::Relaxed))
    }

    /// The first failure of a run that stops at it is printed with its cause:
    /// the counts alone do not say what a store answered.
    fn note_failure(&self, operation: &str, outcome: &str, cause: &str) {
        if let Some(halt) = &self.halt
            // A lone flag that publishes nothing.
            && !halt.swap(true, Ordering::Relaxed)
        {
            eprintln!("first failed call: {operation} {outcome}: {cause}");
        }
    }

    /// Close one timed cell: its populations, its outcome counts and its
    /// per-second trace, which then leave the run-wide measurement state.
    pub(crate) fn end_cell(&mut self, name: &str) -> BackendResult<serde_json::Value> {
        let mut distributions = serde_json::Map::new();
        let mut histograms = serde_json::Map::new();
        self.distributions
            .retain(|(phase, _, operation, metric, outcome), values| {
                if *phase == "measurement" {
                    let population = format!("{operation}.{metric}.{outcome}");
                    histograms.insert(population.clone(), values.export());
                    distributions.insert(population, serde_json::json!(values.summary()));
                }
                *phase != "measurement"
            });
        let totals = self.phase_totals.remove("measurement").unwrap_or_default();
        let trace = self.rate_trace.take();
        // A trace is a rate over time: a failed cell leaves none.
        if let Some(trace) = trace.as_ref().filter(|_| !self.halted()) {
            self.write_rate_trace(trace, &format!("rate-trace-{name}.csv"))?;
        }
        Ok(serde_json::json!({
            "offered": totals.offered,
            "completed": totals.completed,
            "succeeded": totals.succeeded,
            "rejected": totals.rejected,
            "timeouts_or_unknown_mutations": totals.timeout,
            "errors_or_wrong_values": totals.error,
            "distributions": distributions,
            "histograms": histograms,
            "steady_state": trace.as_ref().and_then(RateTrace::steady_state),
        }))
    }

    fn write_rate_trace(&self, trace: &RateTrace, file: &str) -> BackendResult<()> {
        let mut rows = Vec::with_capacity(64 * 1024);
        rows.extend_from_slice(RATE_TRACE_HEADER.as_bytes());
        rows.push(b'\n');
        for row in trace.rows() {
            row.write(&mut rows)?;
        }
        atomic_write(&self.output.join(file), &rows)?;
        Ok(())
    }

    pub fn set_phase(&self, phase: &str) {
        if self.client_shard {
            return;
        }
        self.current_phase.set(match phase {
            "qualification" => 1,
            "preload" => 2,
            "warmup" => 3,
            "aging" => 4,
            "measurement" => 5,
            "drain" => 6,
            _ => 0,
        });
    }

    /// Start the per-second trace of the measured window. `epoch_ns` is the
    /// window opening on the run origin clock that every sample uses.
    pub(crate) fn begin_rate_trace(&mut self, epoch_ns: u64, window_seconds: u64) {
        self.rate_trace = Some(RateTrace::new(epoch_ns, window_seconds));
    }

    /// First-half against second-half rate verdict of the measured window.
    /// A count-bound phase, or a window shorter than two seconds, has no
    /// steady-state verdict.
    #[must_use]
    pub fn steady_state(&self) -> Option<serde_json::Value> {
        self.rate_trace.as_ref().and_then(RateTrace::steady_state)
    }

    #[cfg(test)]
    pub(crate) fn stall_sample_writer_for_test(&mut self) -> impl Send + use<> {
        self.samples.take();
        if let Some(writer) = self.sample_writer.take() {
            writer.join().unwrap().unwrap();
        }
        let (sender, receiver) = mpsc::channel::<WriterMessage>(1);
        self.samples = Some(sender);
        receiver
    }

    pub fn offered(&mut self, phase: &'static str, operation: &'static str, logical_keys: u64) {
        {
            let Reporter {
                backend_label,
                offered,
                keys_offered,
                handles,
                ..
            } = self;
            let labels = [backend_label.as_str(), operation, "scheduled", phase];
            let handles = handles
                .entry((operation, "scheduled", phase))
                .or_insert_with(|| LabelHandles::scheduled(offered, keys_offered, &labels));
            if let Some(counter) = &handles.offered {
                counter.inc();
            }
            if let Some(counter) = &handles.keys_offered {
                counter.inc_by(logical_keys);
            }
        }
        self.offered_total += 1;
        self.phase_totals.entry(phase).or_default().offered += 1;
        *self
            .offered_operations
            .entry((phase, operation))
            .or_default() += 1;
        self.keys_offered_total += logical_keys;
    }

    pub async fn rejected(&mut self, sample: Sample) -> BackendResult<()> {
        {
            let Reporter {
                backend_label,
                rejected,
                keys_rejected,
                response_latency,
                handles,
                ..
            } = self;
            let labels = [
                backend_label.as_str(),
                sample.operation,
                "rejected",
                sample.phase,
            ];
            let entry = handles
                .entry((sample.operation, "rejected", sample.phase))
                .or_insert_with(|| {
                    LabelHandles::rejected(rejected, keys_rejected, response_latency, &labels)
                });
            if let Some(counter) = &entry.rejected {
                counter.inc();
            }
            if let Some(counter) = &entry.keys_rejected {
                counter.inc_by(sample.logical_keys);
            }
            if let Some(histogram) = &entry.response_latency {
                histogram.observe(Duration::from_nanos(sample.response_ns).as_secs_f64());
            }
        }
        self.note_failure(sample.operation, "rejected", &sample.error_kind);
        self.rejected_total += 1;
        self.phase_totals.entry(sample.phase).or_default().rejected += 1;
        self.keys_rejected_total += sample.logical_keys;
        self.distributions
            .entry((
                sample.phase,
                sample.stream.map_or("", Stream::as_str),
                sample.operation,
                "response",
                "rejected",
            ))
            .or_default()
            .observe(sample.response_ns);
        if let Some(trace) = self.rate_trace.as_mut() {
            trace.observe_rejection(&sample);
        }
        self.write_sample(sample).await
    }

    pub async fn record(&mut self, sample: Sample) -> BackendResult<()> {
        self.record_with_identity(sample, None).await
    }

    pub async fn record_replay(
        &mut self,
        sample: Sample,
        identity: ReplayIdentity,
    ) -> BackendResult<()> {
        self.record_with_identity(sample, Some(identity)).await
    }

    async fn record_with_identity(
        &mut self,
        sample: Sample,
        identity: Option<ReplayIdentity>,
    ) -> BackendResult<()> {
        if sample.outcome != "success" {
            self.note_failure(sample.operation, sample.outcome, &sample.error_kind);
        }
        self.record_metrics(&sample);
        self.write_sample_with_identity(sample, identity).await
    }

    /// Record one completion into its labelled metric children and distributions.
    /// The children are resolved once per label set; every later completion of the
    /// same `(operation, outcome, phase)` reuses them.
    fn record_metrics(&mut self, sample: &Sample) {
        let Reporter {
            backend_label,
            completed,
            succeeded,
            keys_completed,
            timeout,
            error,
            response_latency,
            api_latency,
            scheduling_delay,
            completed_total,
            timeout_total,
            error_total,
            keys_completed_total,
            succeeded_total,
            release_samples,
            release_oracle_ns_sum,
            release_oracle_ns_max,
            handles,
            distributions,
            phase_totals,
            ..
        } = self;
        let labels = [
            backend_label.as_str(),
            sample.operation,
            sample.outcome,
            sample.phase,
        ];
        let key = (sample.operation, sample.outcome, sample.phase);
        let handles = handles.entry(key).or_insert_with(|| {
            LabelHandles::completed(
                completed,
                succeeded,
                keys_completed,
                timeout,
                error,
                response_latency,
                &labels,
                sample.outcome,
            )
        });
        if let Some(counter) = &handles.completed {
            counter.inc();
        }
        *completed_total += 1;
        let phase = phase_totals.entry(sample.phase).or_default();
        phase.completed += 1;
        if sample.outcome == "success" {
            if let Some(counter) = &handles.succeeded {
                counter.inc();
            }
            *succeeded_total += 1;
            phase.succeeded += 1;
        }
        if let Some(counter) = &handles.keys_completed {
            counter.inc_by(sample.logical_keys);
        }
        *keys_completed_total += sample.logical_keys;
        if sample.outcome == "timeout" || sample.outcome == "unknown_mutation" {
            if let Some(counter) = &handles.timeout {
                counter.inc();
            }
            *timeout_total += 1;
            phase.timeout += 1;
        }
        if sample.outcome == "error"
            || sample.outcome == "wrong_value"
            || sample.outcome == "unexpected_present"
        {
            if let Some(counter) = &handles.error {
                counter.inc();
            }
            *error_total += 1;
            phase.error += 1;
        }
        if let Some(histogram) = &handles.response_latency {
            histogram.observe(Duration::from_nanos(sample.response_ns).as_secs_f64());
        }
        distributions
            .entry((
                sample.phase,
                sample.stream.map_or("", Stream::as_str),
                sample.operation,
                "response",
                sample.outcome,
            ))
            .or_default()
            .observe(sample.response_ns);
        if sample.dispatch_observed {
            let api = handles
                .api_latency
                .get_or_insert_with(|| api_latency.with_label_values(&labels));
            api.observe(Duration::from_nanos(sample.api_ns).as_secs_f64());
            let scheduling = handles
                .scheduling_delay
                .get_or_insert_with(|| scheduling_delay.with_label_values(&labels));
            scheduling.observe(Duration::from_nanos(sample.scheduling_ns).as_secs_f64());
            distributions
                .entry((
                    sample.phase,
                    sample.stream.map_or("", Stream::as_str),
                    sample.operation,
                    "api",
                    sample.outcome,
                ))
                .or_default()
                .observe(sample.api_ns);
            distributions
                .entry((
                    sample.phase,
                    sample.stream.map_or("", Stream::as_str),
                    sample.operation,
                    "scheduling",
                    sample.outcome,
                ))
                .or_default()
                .observe(sample.scheduling_ns);
        }
        let oracle_ns = sample.released_ns.saturating_sub(sample.completed_ns);
        *release_samples = release_samples.saturating_add(1);
        *release_oracle_ns_sum = release_oracle_ns_sum.saturating_add(oracle_ns);
        *release_oracle_ns_max = (*release_oracle_ns_max).max(oracle_ns);
        if sample.dispatch_observed {
            distributions
                .entry((
                    sample.phase,
                    sample.stream.map_or("", Stream::as_str),
                    sample.operation,
                    "oracle",
                    sample.outcome,
                ))
                .or_default()
                .observe(oracle_ns);
        }
        if let Some(trace) = self.rate_trace.as_mut() {
            trace.observe_completion(sample);
        }
    }

    async fn write_sample(&mut self, sample: Sample) -> BackendResult<()> {
        self.write_sample_with_identity(sample, None).await
    }

    async fn write_sample_with_identity(
        &mut self,
        sample: Sample,
        identity: Option<ReplayIdentity>,
    ) -> BackendResult<()> {
        if !self.raw_samples {
            return Ok(());
        }
        let sender = self.samples.as_ref().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "sample writer already stopped",
            )
        })?;
        let interference = sample.stream.is_some();
        let message = match identity {
            Some(identity) => WriterMessage::ReplayRow(sample, identity),
            None => WriterMessage::Row(sample),
        };
        // The arrival clock must not wait for telemetry. A full writer queue invalidates
        // interference instead of delaying admission or losing a row without an error.
        if interference {
            return match sender.try_send(message) {
                Ok(()) => Ok(()),
                Err(error) => {
                    self.sample_submit_errors = self.sample_submit_errors.saturating_add(1);
                    Err(std::io::Error::other(format!(
                        "interference telemetry admission failed: {error}"
                    ))
                    .into())
                }
            };
        }
        let admission = send_bounded(sender, message).await;
        if let Some(stalled_ns) = admission.stalled_ns {
            self.sample_backpressure_events = self.sample_backpressure_events.saturating_add(1);
            self.sample_backpressure_ns = self.sample_backpressure_ns.saturating_add(stalled_ns);
        }
        if admission.delivered {
            Ok(())
        } else {
            self.sample_submit_errors = self.sample_submit_errors.saturating_add(1);
            Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "raw sample writer stopped; current sample was not persisted",
            )
            .into())
        }
    }

    pub fn snapshot(&mut self) -> BackendResult<()> {
        if self.client_shard {
            return Ok(());
        }
        // A full queue means rows are flowing and the writer flushes by elapsed time.
        if let Some(sender) = &self.samples {
            let _ = sender.try_send(WriterMessage::Flush);
        }
        self.snapshot_timestamp.set(unix_seconds());
        let mut encoded = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut encoded)?;
        atomic_write(&self.output.join("live.prom"), &encoded)?;
        Ok(())
    }

    pub fn finish(
        mut self,
        summary: &RunSummary,
        failed: bool,
        manifest_extra: &serde_json::Value,
    ) -> BackendResult<()> {
        self.samples.take();
        let writer_error = match self.sample_writer.take().map(JoinHandle::join) {
            Some(Ok(Ok(()))) | None => None,
            Some(Ok(Err(error))) => Some(error.to_string()),
            Some(Err(_)) => Some("sample writer thread panicked".to_owned()),
        };
        let mut sample_error = writer_error;
        if let Err(error) = fs::rename(
            self.output.join("samples.csv.tmp"),
            self.output.join("samples.csv"),
        ) {
            sample_error = Some(sample_error.map_or_else(
                || error.to_string(),
                |previous| format!("{previous}; samples.csv rename failed: {error}"),
            ));
        }
        if self.sample_submit_errors > 0 {
            sample_error = Some(sample_error.map_or_else(
                || format!("{} sample submissions failed", self.sample_submit_errors),
                |previous| {
                    format!(
                        "{previous}; {} sample submissions failed",
                        self.sample_submit_errors
                    )
                },
            ));
        }
        let raw_samples_complete = sample_error.is_none();
        let failed = failed || !raw_samples_complete;
        self.status.set(if failed { 2 } else { 1 });
        self.current_phase.set(0);
        self.snapshot_timestamp.set(unix_seconds());
        let mut encoded = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut encoded)?;
        if let Some(trace) = &self.rate_trace {
            self.write_rate_trace(trace, "rate-trace.csv")?;
        }
        let mut summary_value = serde_json::to_value(summary)?;
        summary_value["status"] = serde_json::json!(if failed { "failed" } else { "completed" });
        atomic_write(
            &self.output.join("summary.json"),
            &serde_json::to_vec_pretty(&summary_value)?,
        )?;
        let manifest = serde_json::json!({
            "schema_version": 1,
            "summary": "summary.json",
            "samples": "samples.csv",
            "metrics": "metrics.prom",
            "live_metrics": "live.prom",
            "status": if failed { "failed" } else { "completed" },
            "backend_info": summary.backend,
            "durability": summary.durability,
            "offered_operations": self.offered_total,
            "completed_operations": self.completed_total,
            "succeeded_operations": self.succeeded_total,
            "rejected_arrivals": self.rejected_total,
            "sample_writer_queue_capacity": RAW_SAMPLE_QUEUE_CAPACITY,
            "timeouts_or_unknown_mutations": self.timeout_total,
            "errors_or_wrong_values": self.error_total,
            "logical_keys_offered": self.keys_offered_total,
            "logical_keys_completed": self.keys_completed_total,
            "logical_keys_rejected": self.keys_rejected_total,
            "rate_trace": self.rate_trace.as_ref().map(|trace| {
                serde_json::json!({
                    "path": "rate-trace.csv",
                    "columns": RATE_TRACE_HEADER,
                    "max_seconds": RATE_TRACE_MAX_SECONDS,
                    "window_seconds": trace.window_seconds,
                    "truncated": trace.truncated,
                    "clock": "second offsets from the measurement epoch on the run origin clock",
                })
            }),
            "raw_samples_complete": raw_samples_complete,
            "raw_sample_writer_error": sample_error,
            "sample_writer_backpressure_ns": self.sample_backpressure_ns,
            "sample_writer_backpressure_events": self.sample_backpressure_events,
            "sample_writer_admission": {
                "mode": if manifest_extra.get("interference").is_some() {
                    "interference rows use bounded try_send; saturation fails the case and marks raw samples incomplete; other rows wait"
                } else {
                    "tokio bounded mpsc; a full queue suspends only the sending task, no runtime thread blocks, no sample is dropped"
                },
                "queue_capacity": RAW_SAMPLE_QUEUE_CAPACITY,
                "stall_total_ns": self.sample_backpressure_ns,
                "stall_events": self.sample_backpressure_events,
                "submit_errors": self.sample_submit_errors,
            },
            "worker_release": {
                "clock": "released_ns column: benchmark worker release after oracle verification; completed_ns stays the API response boundary",
                "samples": self.release_samples,
                "oracle_ns_sum": self.release_oracle_ns_sum,
                "oracle_ns_max": self.release_oracle_ns_max,
            },
            "run": manifest_extra,
        });
        atomic_write(
            &self.output.join("manifest.json"),
            &serde_json::to_vec(&manifest)?,
        )?;
        atomic_write(&self.output.join("metrics.prom"), &encoded)?;
        atomic_write(&self.output.join("live.prom"), &encoded)?;
        if !raw_samples_complete {
            return Err(std::io::Error::other("raw sample artifact incomplete").into());
        }
        Ok(())
    }

    /// Actual offered mix includes rejected arrivals. Probabilities, not a realized
    /// random sequence, are preserved when the number of independent clients changes.
    #[allow(clippy::cast_precision_loss)]
    pub(crate) fn realized_mix(&self) -> serde_json::Value {
        let mut phases = std::collections::BTreeMap::new();
        for ((phase, _), count) in &self.offered_operations {
            *phases.entry(*phase).or_insert(0_u64) += count;
        }
        serde_json::Value::Object(
            self.offered_operations
                .iter()
                .map(|((phase, operation), count)| {
                    (
                        format!("{phase}.{operation}"),
                        serde_json::json!({
                            "offered": count,
                            "fraction": *count as f64 / phases[phase] as f64,
                        }),
                    )
                })
                .collect(),
        )
    }

    /// Outcome counts of one phase; a phase without arrivals reports zero.
    #[must_use]
    pub fn phase_totals(&self, phase: &str) -> PhaseTotals {
        self.phase_totals.get(phase).copied().unwrap_or_default()
    }

    pub fn totals(&self) -> (u64, u64, u64, u64, u64, u64, u64, u64, u64) {
        (
            self.offered_total,
            self.completed_total,
            self.rejected_total,
            self.timeout_total,
            self.error_total,
            self.keys_completed_total,
            self.succeeded_total,
            self.keys_offered_total,
            self.keys_rejected_total,
        )
    }

    #[must_use]
    pub fn distribution_summaries(&self) -> serde_json::Value {
        serde_json::Value::Object(
            self.distributions
                .iter()
                .map(|((phase, stream, operation, metric, outcome), values)| {
                    (
                        if stream.is_empty() {
                            format!("{phase}.{operation}.{metric}.{outcome}")
                        } else {
                            format!("{phase}.{stream}.{operation}.{metric}.{outcome}")
                        },
                        serde_json::json!(values.summary()),
                    )
                })
                .collect(),
        )
    }
}
fn write_sample_row<W: Write>(samples: &mut W, sample: &Sample) -> std::io::Result<()> {
    write_replay_sample_row(samples, sample, None)
}

fn write_replay_sample_row<W: Write>(
    samples: &mut W,
    sample: &Sample,
    identity: Option<&ReplayIdentity>,
) -> std::io::Result<()> {
    write!(
        samples,
        "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
        csv(sample.phase),
        csv(sample.operation),
        csv(sample.outcome),
        sample.scheduled_ns,
        sample.dispatched_ns,
        sample.dispatch_observed,
        sample.completed_ns,
        sample.api_ns,
        sample.response_ns,
        sample.scheduling_ns,
        sample.logical_keys,
        sample.bytes,
        csv(sample.error_kind.as_ref()),
        sample
            .caller_sample_id
            .map_or_else(String::new, |id| id.to_string()),
        sample.released_ns,
        sample.stream.map_or("", Stream::as_str)
    )?;
    if let Some(identity) = identity {
        write!(samples, ",{},", identity.source_checkpoint)?;
        if let Some(tx) = identity.source_tx {
            write!(samples, "{tx}")?;
        }
        write!(samples, ",{},{}", identity.repetition, identity.db)?;
        for value in [
            identity.table.map(u64::from),
            identity.batch_phase.map(u64::from),
            identity.parent_batch,
            Some(identity.members),
        ] {
            write!(samples, ",")?;
            if let Some(value) = value {
                write!(samples, "{value}")?;
            }
        }
        writeln!(samples)
    } else {
        writeln!(samples, ",,,,,,,,")
    }
}

fn csv(value: &str) -> Cow<'_, str> {
    if value
        .bytes()
        .any(|b| b == b',' || b == b'"' || b == b'\n' || b == b'\r')
    {
        Cow::Owned(format!("\"{}\"", value.replace('"', "\"\"")))
    } else {
        Cow::Borrowed(value)
    }
}

fn unix_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |duration| duration.as_secs_f64())
}

fn atomic_write(path: &Path, contents: &[u8]) -> BackendResult<()> {
    let temporary = path.with_extension(format!(
        "{}.tmp",
        path.extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("file")
    ));
    {
        let mut file = File::create(&temporary)?;
        file.write_all(contents)?;
        file.sync_all()?;
    }
    fs::rename(temporary, path)?;
    Ok(())
}

#[cfg(test)]
mod tests;
