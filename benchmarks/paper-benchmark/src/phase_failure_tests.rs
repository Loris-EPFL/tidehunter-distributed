//! A store failure ends a phase: every loop stops at its first failed call,
//! counts and times no failed call, and the phase has no result.

use super::{Report, Stress, StressThread, run_digest, run_measure_open};
use crate::configs::{ReadMode, StressClientParameters, StressTestConfigs};
use crate::metrics::BenchmarkMetrics;
use crate::storage::Storage;
use minibytes::Bytes;
use prometheus::Registry;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const FAILURE: &str = "injected store failure";
const KEY_LEN: usize = 32;
const VALUE_LEN: usize = 16;

/// A store that answers `good_calls` calls and fails every later one, as the
/// distributed backend does: a neutral answer and a latched failure.
struct FailingStorage {
    good_calls: usize,
    /// Panic at a bad call instead, as the native backends do.
    panics: bool,
    calls: AtomicUsize,
    failed: AtomicBool,
}

impl FailingStorage {
    fn new(good_calls: usize, panics: bool) -> Arc<Self> {
        Arc::new(Self {
            good_calls,
            panics,
            calls: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
        })
    }

    /// One store call; `true` when it succeeds.
    fn call(&self) -> bool {
        let good = self.calls.fetch_add(1, Ordering::SeqCst) < self.good_calls;
        if !good {
            assert!(!self.panics, "injected store panic");
            self.failed.store(true, Ordering::SeqCst);
        }
        good
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Storage for FailingStorage {
    fn insert(&self, _k: Bytes, _v: Bytes) {
        self.call();
    }
    fn insert_batch(&self, _items: Vec<(Bytes, Bytes)>) {
        self.call();
    }
    fn delete_batch(&self, _keys: Vec<Bytes>) {
        self.call();
    }
    fn get(&self, _k: &[u8]) -> Option<Bytes> {
        self.call();
        None
    }
    fn get_many(&self, keys: &[Vec<u8>]) -> Vec<Option<Bytes>> {
        self.call();
        vec![None; keys.len()]
    }
    fn get_lt(&self, _k: &[u8], _iterations: usize) -> Vec<Bytes> {
        self.call();
        Vec::new()
    }
    fn exists(&self, _k: &[u8]) -> bool {
        self.call()
    }
    fn delete(&self, _k: Bytes) {
        self.call();
    }
    fn name(&self) -> &'static str {
        "failing"
    }
    fn failure(&self) -> Option<String> {
        self.failed().then(|| FAILURE.to_owned())
    }
    fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }
}

fn parameters() -> StressClientParameters {
    StressClientParameters {
        write_threads: 1,
        writes: 100,
        write_size: VALUE_LEN,
        key_len: KEY_LEN,
        ..Default::default()
    }
}

fn stress(storage: &Arc<FailingStorage>, parameters: StressClientParameters) -> Stress {
    let configs = StressTestConfigs {
        stress_client_parameters: parameters.clone(),
        ..Default::default()
    };
    Stress {
        storage: storage.clone(),
        benchmark_metrics: BenchmarkMetrics::new_in(&Registry::new(), &configs),
        parameters: Arc::new(parameters),
        app_bytes_written: Arc::new(AtomicU64::new(0)),
        worker_failed: AtomicBool::new(false),
    }
}

/// The calls the latency histograms timed.
fn timed(stress: &Stress) -> u64 {
    let metrics = &stress.benchmark_metrics;
    [
        &metrics.bench_reads,
        &metrics.bench_writes,
        &metrics.bench_deletes,
    ]
    .iter()
    .map(|histogram| histogram.with_label_values(&["failing"]).get_sample_count())
    .sum()
}

/// Runs one phase that must fail with `expected` and print no result line.
fn assert_failed_phase(
    stress: &Stress,
    threads: usize,
    phase: fn(StressThread),
    expected: &str,
) {
    let mut report = Report::default();
    match stress.measure(threads, phase, &mut report) {
        Err(failure) => assert_eq!(failure, expected, "the phase names its failure"),
        Ok(measured) => panic!("the phase has a result of {} calls", measured.calls),
    }
    assert_eq!(report.lines, "", "a failed phase prints no result line");
}

#[test]
fn a_write_phase_stops_at_the_first_failure_and_has_no_result() {
    const THREADS: usize = 4;
    const GOOD: usize = 10;
    for write_batch_size in [1, 8] {
        let store = FailingStorage::new(GOOD, false);
        let stress = stress(
            &store,
            StressClientParameters {
                write_threads: THREADS,
                writes: 10_000,
                write_batch_size,
                ..parameters()
            },
        );
        assert_failed_phase(&stress, THREADS, StressThread::run_writes, FAILURE);
        // Each thread may have one call under way when the store fails.
        assert!(
            store.calls() <= GOOD + THREADS,
            "batch {write_batch_size}: {} calls after {GOOD} good ones",
            store.calls()
        );
        let timed = timed(&stress);
        assert!(
            timed <= GOOD as u64,
            "batch {write_batch_size}: {timed} calls timed, {GOOD} succeeded"
        );
        assert_eq!(
            stress.app_bytes_written.load(Ordering::SeqCst),
            timed * (write_batch_size * (KEY_LEN + VALUE_LEN)) as u64,
            "batch {write_batch_size}: only the timed calls are counted"
        );
    }
}

#[test]
fn every_mixed_loop_stops_at_the_first_failure() {
    const GOOD: usize = 5;
    // (read percentage, read mode, read batch, write batch, delete ratio)
    let cases = [
        (100, ReadMode::Get, 1, 1, 0.0),
        (100, ReadMode::Get, 4, 1, 0.0),
        (100, ReadMode::Lt(2), 1, 1, 0.0),
        (100, ReadMode::Exists, 1, 1, 0.0),
        (0, ReadMode::Get, 1, 1, 0.0),
        (0, ReadMode::Get, 1, 4, 0.0),
        (0, ReadMode::Get, 1, 1, 1.0),
        (0, ReadMode::Get, 1, 4, 1.0),
    ];
    for (case, (read_percentage, read_mode, read_batch_size, write_batch_size, delete_ratio)) in
        cases.into_iter().enumerate()
    {
        let lt = matches!(read_mode, ReadMode::Lt(_));
        let store = FailingStorage::new(GOOD, false);
        let stress = stress(
            &store,
            StressClientParameters {
                read_percentage,
                read_mode,
                read_batch_size,
                write_batch_size,
                delete_ratio,
                // Only the failure ends the phase this early.
                mixed_duration_secs: 5,
                ..parameters()
            },
        );
        assert_failed_phase(&stress, 1, StressThread::run_mixed_operations, FAILURE);
        assert_eq!(store.calls(), GOOD + 1, "case {case}: calls");
        assert_eq!(timed(&stress), GOOD as u64, "case {case}: timed calls");
        if lt {
            assert_eq!(
                stress
                    .benchmark_metrics
                    .get_lt_result
                    .with_label_values(&["not_found"])
                    .get(),
                GOOD as u64,
                "case {case}: the failed iterator call is no result"
            );
        }
    }
}

#[test]
fn background_writes_stop_at_the_first_failure() {
    const GOOD: usize = 3;
    let store = FailingStorage::new(GOOD, false);
    let stress = stress(
        &store,
        StressClientParameters {
            background_writes: 1_000,
            ..parameters()
        },
    );
    let (manual_stop, threads) = stress.background(1, StressThread::run_background_writes);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !threads.iter().all(JoinHandle::is_finished) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    let stopped = threads.iter().all(JoinHandle::is_finished);
    manual_stop.store(true, Ordering::SeqCst);
    for thread in threads {
        thread.join().expect("background writer");
    }
    assert!(stopped, "the writer went on after {} calls", store.calls());
    assert_eq!(store.calls(), GOOD + 1, "calls");
    assert_eq!(
        stress.app_bytes_written.load(Ordering::SeqCst),
        (GOOD * (KEY_LEN + VALUE_LEN)) as u64,
        "only the writes that succeeded are counted"
    );
}

#[test]
fn a_phase_whose_worker_panics_has_no_result() {
    let store = FailingStorage::new(10, true);
    let stress = stress(&store, parameters());
    assert_failed_phase(
        &stress,
        1,
        StressThread::run_writes,
        "benchmark worker thread panicked",
    );
}

#[test]
fn a_failed_first_read_sample_has_no_result_line() {
    const GOOD: usize = 3;
    let store = FailingStorage::new(GOOD, false);
    let storage: Arc<dyn Storage> = store.clone();
    let mut report = Report::default();
    run_measure_open(
        &storage,
        Duration::ZERO,
        &StressClientParameters {
            first_read_samples: 100,
            ..parameters()
        },
        &mut report,
    );
    assert_eq!(store.calls(), GOOD + 1, "the reads stop at the failed one");
    assert!(
        !report.lines.contains("FIRST_READ"),
        "a failed sample has no result: {}",
        report.lines
    );
}

#[test]
fn a_failed_digest_query_writes_no_digest() {
    // Four filled and 64 missing keys: 68 gets, 68 exists, then five iterators.
    for good in [5, 70, 137] {
        let store = FailingStorage::new(good, false);
        let storage: Arc<dyn Storage> = store.clone();
        let directory = tempdir::TempDir::new("paper-phase-failure").expect("temp directory");
        let mut report = Report::default();
        let result = run_digest(
            &storage,
            &StressClientParameters {
                writes: 4,
                ..parameters()
            },
            directory.path().to_str().expect("utf-8 path"),
            &mut report,
        );
        assert_eq!(result, Err(FAILURE.to_owned()), "after {good} good calls");
        assert_eq!(store.calls(), good + 1, "queries after {good} good calls");
        assert!(
            !directory.path().join("digest.sha256").exists(),
            "no digest of neutral answers after {good} good calls"
        );
    }
}
