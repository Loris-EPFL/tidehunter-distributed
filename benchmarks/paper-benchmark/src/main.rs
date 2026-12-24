use crate::configs::METRICS_PORT;
use crate::metrics::BenchmarkMetrics;
use crate::storage::Storage;
use crate::storage::distributed::DistributedTidehunter;
#[cfg(feature = "rocksdb-backends")]
use crate::storage::rocks::RocksStorage;
use ::prometheus::Registry;
use bytes::BufMut;
use clap::Parser;
use configs::{
    Backend, EpochFilterMode, KeyLayout, ReadMode, RelocationConfig, StressArgs,
    StressClientParameters, StressTestConfigs,
};
use histogram::AtomicHistogram;
use minibytes::Bytes;
use parking_lot::RwLock;
use rand::rngs::{StdRng, ThreadRng};
use rand::{Rng, RngCore, SeedableRng};
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};
use std::{fs, thread};
use tidehunter::key_shape::{KeyShape, KeySpaceConfig, KeyType};
use tidehunter::{Decision, RelocationStrategy, compute_target_position_from_ratio};

mod batch;
mod configs;
mod metrics;
mod occupancy;

/// Maximum value power for the latency histogram (max recordable value is 2^26 microseconds ≈ 67s)
const LATENCY_HISTOGRAM_MAX_VALUE_POWER: u8 = 26;
#[allow(dead_code)]
mod prometheus;
mod storage;

#[cfg(test)]
mod digest_tests;
#[cfg(test)]
mod phase_failure_tests;

macro_rules! report {
    ($report: expr, $($arg:tt)*) => {
        let timestamp = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let line = format!("[{}] {}", timestamp, format!($($arg)*));
        println!("{line}");
        $report.lines.push('\n');
        $report.lines.push_str(&line);
    };
}

pub fn main() {
    #[cfg(all(feature = "local-fixture", target_os = "linux"))]
    match kv_research::backends::tidehunter::maybe_run_leased_fixture_owner() {
        Ok(true) => return,
        Ok(false) => {}
        Err(error) => {
            eprintln!("paper-benchmark owner child: {error}");
            std::process::exit(1);
        }
    }
    let start_time = SystemTime::now();
    let mut report = Report::default();

    report!(report, "BENCHMARK_START");

    let args: StressArgs = StressArgs::parse();
    let default_config = if let Some(parameters_path) = &args.parameters_path {
        report!(report, "Loading default configs from {}", parameters_path);
        StressTestConfigs::from_yml(parameters_path).unwrap()
    } else {
        StressTestConfigs::default()
    };
    let config = configs::override_default_args(args, default_config);
    if let Err(error) = crate::batch::validate_batch_config(&config.stress_client_parameters) {
        eprintln!("Error: {error}");
        std::process::exit(1);
    }

    report!(report, "DB parameters: {:#?}", &config.db_parameters);
    println!(
        "Stress client parameters: {:#?}",
        &config.stress_client_parameters
    );

    if config.stress_client_parameters.reuse.is_some()
        && config.stress_client_parameters.db_path.is_some()
    {
        panic!("--reuse and --db-path are mutually exclusive");
    }
    let temp_dir = if let Some(path) = &config.stress_client_parameters.path {
        tempdir::TempDir::new_in(path, "stress").unwrap()
    } else {
        tempdir::TempDir::new("stress").unwrap()
    };

    let path = if let Some(reuse) = &config.stress_client_parameters.reuse {
        reuse.parse().unwrap()
    } else if let Some(db_path) = &config.stress_client_parameters.db_path {
        let p: std::path::PathBuf = db_path.parse().unwrap();
        fs::create_dir_all(&p).expect("failed to create db_path");
        p
    } else {
        temp_dir.path().to_path_buf()
    };

    let hostname = hostname::get()
        .map(|h| h.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "<unknown>".to_string());
    report!(report, "Hostname: {}", hostname);
    report!(report, "Path to storage: {}", path.display());
    report!(
        report,
        "Using {:?} key layout",
        config.stress_client_parameters.key_layout
    );
    report!(
        report,
        "Using {:?} read mode",
        config.stress_client_parameters.read_mode
    );
    let print_report = config.stress_client_parameters.report;
    let measure_open = config.stress_client_parameters.measure_open;
    // Both Tidehunter backends own the open they measure: the in-process
    // native engine and the coordinator of the distributed client.
    if measure_open
        && !matches!(
            config.stress_client_parameters.backend,
            Backend::Tidehunter | Backend::Dist
        )
    {
        panic!("--measure-open is only supported for the Tidehunter backends");
    }
    if measure_open && config.stress_client_parameters.crash_after_secs.is_some() {
        panic!("--measure-open and --crash-after-secs are mutually exclusive");
    }
    if let Some(secs) = config.stress_client_parameters.crash_after_secs {
        report!(
            report,
            "CRASH: scheduled simulated crash via process::exit(137) at +{secs}s"
        );
        thread::spawn(move || {
            thread::sleep(Duration::from_secs(secs));
            // process::exit bypasses Drop and stack unwinding (running only
            // atexit hooks + stdio flush), simulating SIGKILL for recovery
            // tests. The Db is never drop()-ped, so no in-flight WAL fsync
            // or relocation cleanup runs.
            eprintln!("[crash-after-{secs}s] exiting via process::exit(137)");
            std::process::exit(137);
        });
    }
    let registry = Registry::new();
    let benchmark_metrics = BenchmarkMetrics::new_in(&registry, &config);
    prometheus::start_prometheus_server(
        format!("0.0.0.0:{METRICS_PORT}").parse().unwrap(),
        &registry,
    );

    // Cumulative count of foreground (app-side) bytes written. Incremented
    // by writer threads on each insert; consumed by the relocation driver
    // (when `epoch_budget_bytes` is set) to decide when to trigger the next
    // pass, and reported at the end as the denominator for foreground WA.
    let app_bytes_written: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
    // Bytes the relocation filter has seen during the current pass. Reset
    // to 0 by the relocation driver at the start of each pass; incremented
    // by the filter closure on each WAL entry visited in Phase A.
    let bytes_seen_in_pass: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));

    // Second element: elapsed wall time of the Tidehunter open. This
    // workspace's `tidehunter` revision has no phase-level
    // `RecoveryTimings`, so `--measure-open` reports the total only (see
    // `README.md`, Adaptations).
    let (mut storage, open_elapsed): (Arc<dyn Storage>, Duration) = match config
        .stress_client_parameters
        .backend
    {
        Backend::Tidehunter => {
            if config.db_parameters.direct_io {
                report!(report, "Using **direct IO**");
            }
            use crate::storage::tidehunter::TidehunterStorage;
            let mutexes = config
                .stress_client_parameters
                .num_mutexes
                .unwrap_or(4096 * 32);
            report!(report, "Num mutexes: **{mutexes}**");
            let bloom = match (
                config.stress_client_parameters.bloom_filter_rate,
                config.stress_client_parameters.bloom_filter_count,
            ) {
                (Some(rate), Some(count)) => {
                    report!(
                        report,
                        "Bloom filter **enabled** (rate={rate}, count={count})"
                    );
                    Some((rate, count))
                }
                (None, None) => None,
                _ => panic!(
                    "bloom_filter_rate and bloom_filter_count must both be set or both be unset"
                ),
            };
            let cells_per_mutex = config.stress_client_parameters.cells_per_mutex.unwrap_or(1);
            if config.stress_client_parameters.cells_per_mutex.is_some()
                && !matches!(
                    config.stress_client_parameters.key_layout,
                    KeyLayout::Uniform
                )
            {
                panic!("cells_per_mutex only applies to key_layout: Uniform");
            }
            report!(report, "Cells per mutex: **{cells_per_mutex}**");
            let epoch_filter = config
                .stress_client_parameters
                .epoch_budget_bytes
                .map(|budget| {
                    report!(
                        report,
                        "Epoch filter **enabled** (budget={} bytes, mode={:?})",
                        budget,
                        config.stress_client_parameters.epoch_filter_mode
                    );
                    EpochFilterArgs {
                        bytes_seen: bytes_seen_in_pass.clone(),
                        budget,
                        mode: config.stress_client_parameters.epoch_filter_mode,
                    }
                });
            let key_shape = paper_key_shape(&config.stress_client_parameters, bloom, epoch_filter);
            let open_start = Instant::now();
            // ADAPTATION: `KeyShape::new_single_config` returns the shape only
            // in this revision; the driver takes the `root` keyspace handle
            // from the opened database (`Db::single_ks`) inside `open`.
            let storage =
                TidehunterStorage::open(&registry, config.db_parameters, &path, key_shape);
            let open_elapsed = open_start.elapsed();
            report!(report, "Native effective configuration: single-host");
            if !measure_open {
                if !config.stress_client_parameters.no_snapshot {
                    report!(report, "Periodic snapshot **enabled**");
                    storage.db.start_periodic_snapshot();
                } else {
                    report!(report, "Periodic snapshot **disabled**");
                }

                // Start continuous relocation if enabled
                if let Some(ref relocation_config) = config.stress_client_parameters.relocation {
                    let epoch_budget = config.stress_client_parameters.epoch_budget_bytes;
                    report!(
                        report,
                        "Starting continuous {:?} relocation (trigger: {})",
                        relocation_config,
                        match epoch_budget {
                            Some(b) => format!("every {b} app bytes written"),
                            None => "every 30s".to_string(),
                        }
                    );
                    let db_clone = storage.db.clone();
                    let relocation_config = relocation_config.clone();
                    let app_bytes_clone = app_bytes_written.clone();
                    let bytes_seen_clone = bytes_seen_in_pass.clone();
                    thread::spawn(move || {
                        let mut last_trigger_bytes = 0u64;
                        loop {
                            // Wait for the next trigger.
                            match epoch_budget {
                                Some(budget) => {
                                    // Bytes-based: poll until the writer has
                                    // produced `budget` more bytes since the
                                    // last pass, then reset the filter's
                                    // pass-local counter.
                                    loop {
                                        let cur = app_bytes_clone.load(Ordering::Relaxed);
                                        if cur.saturating_sub(last_trigger_bytes) >= budget {
                                            last_trigger_bytes = cur;
                                            break;
                                        }
                                        thread::sleep(Duration::from_secs(5));
                                    }
                                    bytes_seen_clone.store(0, Ordering::Relaxed);
                                }
                                None => {
                                    // Time-based: existing behavior. The
                                    // sleep happens *after* the pass below so
                                    // the first pass starts immediately.
                                }
                            }

                            // Convert RelocationConfig to RelocationStrategy for this iteration
                            let strategy = match &relocation_config {
                                RelocationConfig::Wal => RelocationStrategy::WalBased,
                                RelocationConfig::Index { ratio: None } => {
                                    RelocationStrategy::IndexBased(None)
                                }
                                RelocationConfig::Index { ratio: Some(r) } => {
                                    // Compute fresh target position from ratio each iteration
                                    let target_position =
                                        compute_target_position_from_ratio(&db_clone, *r);
                                    RelocationStrategy::IndexBased(target_position)
                                }
                            };

                            // Start relocation and let it run to completion
                            db_clone.start_blocking_relocation_with_strategy(strategy);

                            if epoch_budget.is_none() {
                                // Take a 30 second break between relocations
                                thread::sleep(Duration::from_secs(30));
                            }
                        }
                    });
                }
            }

            (Arc::new(storage), open_elapsed)
        }
        Backend::Dist => {
            let parameters = &config.stress_client_parameters;
            let mutexes = parameters.num_mutexes.unwrap_or(4096 * 32);
            report!(report, "Num mutexes: **{mutexes}**");
            let cells_per_mutex = parameters.cells_per_mutex.unwrap_or(1);
            report!(report, "Cells per mutex: **{cells_per_mutex}**");
            // The coordinator takes the snapshot cadence from the index rows
            // (`snapshot_written_bytes`); the native `--no-snapshot` switch has
            // no distributed equivalent and is refused below.
            if config.db_parameters.snapshot_written_bytes == u64::MAX {
                report!(
                    report,
                    "Periodic snapshot **disabled** (coordinator snapshot_written_bytes is u64::MAX)"
                );
            } else {
                report!(
                    report,
                    "Periodic snapshot **enabled** (coordinator snapshot_written_bytes={})",
                    config.db_parameters.snapshot_written_bytes
                );
            }
            // Rows with no distributed equivalent are refused rather than
            // silently dropped: a run must not claim a setting it did not use.
            if parameters.bloom_filter_rate.is_some() || parameters.bloom_filter_count.is_some() {
                eprintln!("bloom filters have no distributed equivalent; remove them");
                std::process::exit(1);
            }
            if parameters.epoch_budget_bytes.is_some() {
                eprintln!("epoch_budget_bytes has no distributed equivalent; remove it");
                std::process::exit(1);
            }
            if parameters.relocation.is_some() {
                eprintln!(
                    "driver-driven continuous relocation is native-only; remove the relocation setting"
                );
                std::process::exit(1);
            }
            if parameters.no_snapshot {
                eprintln!(
                    "--no-snapshot has no distributed switch; set snapshot_written_bytes in db_parameters"
                );
                std::process::exit(1);
            }
            let Some(config_path) = parameters.distributed_config.as_deref() else {
                eprintln!("backend 'dist' requires --distributed-config");
                std::process::exit(1);
            };
            // The `Storage used` line measures `--db-path`; require it to name
            // the coordinator directory the prepared document names.
            let prepared =
                DistributedTidehunter::coordinator_path(std::path::Path::new(config_path))
                    .unwrap_or_else(|error| {
                        eprintln!("{error}");
                        std::process::exit(1);
                    });
            let absolute = |candidate: &std::path::Path| {
                std::path::absolute(candidate).unwrap_or_else(|error| {
                    eprintln!("resolve {}: {error}", candidate.display());
                    std::process::exit(1);
                })
            };
            if absolute(&path) != absolute(std::path::Path::new(&prepared)) {
                eprintln!(
                    "--db-path/--reuse ({}) must name the prepared coordinator directory ({prepared})",
                    path.display()
                );
                std::process::exit(1);
            }
            let shape = paper_key_shape(parameters, None, None);
            let open_started = Instant::now();
            let storage = DistributedTidehunter::open(
                std::path::Path::new(config_path),
                &config.db_parameters,
                shape,
                &registry,
            )
            .unwrap_or_else(|error| {
                eprintln!("{error}");
                std::process::exit(1);
            });
            let open_elapsed = open_started.elapsed();
            if let Some(effective) = storage.effective_configuration() {
                report!(report, "Distributed effective configuration: {effective}");
            }
            report!(
                report,
                "Distributed acknowledgement contract: native (owner page cache)"
            );
            (Arc::new(storage), open_elapsed)
        }
        Backend::Rocksdb => {
            #[cfg(feature = "rocksdb-backends")]
            {
                let storage =
                    RocksStorage::open(&path, false, config.db_parameters.metrics_enabled);
                (Arc::new(storage), Duration::ZERO)
            }
            #[cfg(not(feature = "rocksdb-backends"))]
            {
                eprintln!("backend 'rocks' is not built; rebuild with --features rocksdb-backends");
                std::process::exit(1);
            }
        }
        Backend::Blobdb => {
            #[cfg(feature = "rocksdb-backends")]
            {
                let storage = RocksStorage::open(&path, true, config.db_parameters.metrics_enabled);
                (Arc::new(storage), Duration::ZERO)
            }
            #[cfg(not(feature = "rocksdb-backends"))]
            {
                eprintln!(
                    "backend 'blobdb' is not built; rebuild with --features rocksdb-backends"
                );
                std::process::exit(1);
            }
        }
    };
    if let Some(limits) = storage.frame_limits() {
        let params = &config.stress_client_parameters;
        let max_batch =
            crate::batch::max_write_batch_size(&limits, params.key_len, params.write_size);
        let frame_max_batch =
            crate::batch::frame_max_write_batch_size(&limits, params.key_len, params.write_size);
        report!(
            report,
            "FRAME_CAP max_frame_bytes={} group_max_encoded_bytes={} batch_max_encoded_bytes={} batch_max_operations={} fragment_bytes={} key_len={} value_size={} max_write_batch_size={} frame_max_write_batch_size={}",
            limits.max_frame_bytes,
            limits.group_max_encoded_bytes,
            limits.batch_max_encoded_bytes,
            limits.batch_max_operations,
            limits.fragment_bytes,
            params.key_len,
            params.write_size,
            max_batch,
            frame_max_batch,
        );
        if let Err(error) = crate::batch::check_write_batch(
            &limits,
            params.write_batch_size,
            params.key_len,
            params.write_size,
        ) {
            eprintln!("{error}");
            // The coordinator is already open: close it and its owner
            // sessions before exiting so a refused batch leaves no leaked
            // fabrics and the log records the close result.
            let distributed = matches!(config.stress_client_parameters.backend, Backend::Dist);
            let closed = close_distributed_storage(&mut storage, distributed, &mut report);
            drop(storage);
            if distributed {
                report!(report, "BENCHMARK_END");
            }
            if !closed {
                eprintln!("distributed close failed after frame-cap refusal");
            }
            std::process::exit(1);
        }
    }
    let distributed = matches!(config.stress_client_parameters.backend, Backend::Dist);
    if measure_open {
        run_measure_open(
            &storage,
            open_elapsed,
            &config.stress_client_parameters,
            &mut report,
        );
        let clean_path = if config.stress_client_parameters.clean_after_measure {
            config.stress_client_parameters.reuse.clone()
        } else {
            None
        };
        // Close exactly as a measured run does: the distributed owner deletes
        // its NVMe-oF controllers on close, so a probe cannot leak them, and
        // the runner sees the same close marker and BENCHMARK_END.
        let mut failure = storage.failure();
        if failure.is_none() {
            match storage.save_index_at_phase_end() {
                Ok(Some(elapsed)) => {
                    report!(report, "INDEX_SAVE: total_ms={}", elapsed.as_millis());
                }
                Ok(None) => {}
                Err(error) => failure = Some(error),
            }
        }
        let result = finalize_distributed_run(&mut storage, distributed, failure, &mut report);
        report!(report, "BENCHMARK_END");
        // Release the database handle (lock and mmaps) before the clean step
        // deletes its files; a closed distributed handle drops harmlessly.
        drop(storage);
        if let Some(p) = clean_path {
            report!(report, "CLEAN: removing {p}");
            if let Err(e) = fs::remove_dir_all(&p) {
                eprintln!("clean_after_measure: failed to remove {p}: {e}");
            }
        }
        if print_report {
            report!(report, "Writing report file");
            if let Err(error) = fs::write("report.txt", &report.lines) {
                eprintln!("report.txt: {error}");
            }
        }
        if let Err(error) = result {
            eprintln!("{error}");
            std::process::exit(1);
        }
        if config.stress_client_parameters.preserve {
            temp_dir.into_path();
        }
        return;
    }
    let mut stress = Stress {
        storage,
        parameters: Arc::new(config.stress_client_parameters),
        benchmark_metrics,
        app_bytes_written: app_bytes_written.clone(),
        worker_failed: AtomicBool::new(false),
    };
    let mut run_failure = None;
    report!(report, "Starting write test");
    let write_sec = if run_failure.is_some() {
        String::new()
    } else if stress.parameters.reuse.is_none() {
        match stress.measure(
            stress.parameters.write_threads,
            StressThread::run_writes,
            &mut report,
        ) {
            Ok(measured) => {
                let elapsed = measured.elapsed;
                let written = stress.parameters.writes * stress.parameters.write_threads;
                let written_bytes = written * stress.parameters.write_size;
                let msecs = (elapsed.as_millis() as usize).max(1);
                let write_sec = dec_div(written / msecs * 1000);
                report!(
                    report,
                    "Write test done in {elapsed:?}: {} writes/s, {}/sec",
                    write_sec,
                    byte_div(written_bytes / msecs * 1000)
                );
                let phase_report = crate::batch::PhaseReport {
                    phase: "write",
                    calls: measured.calls as u64,
                    keys: measured.keys as u64,
                    elapsed_ns: elapsed.as_nanos().min(u64::MAX as u128) as u64,
                    write_batch_size: stress.parameters.write_batch_size,
                    read_batch_size: stress.parameters.read_batch_size,
                    mean_latency_micros: measured.mean_micros,
                    percentiles_micros: measured.percentiles_micros,
                    read_strategy: stress.storage.read_strategy(),
                    occupancy: measured.occupancy.as_ref(),
                };
                report!(report, "{}", phase_report.raw_line());
                write_sec
            }
            Err(failure) => {
                report!(report, "Write test failed: {failure}");
                run_failure = Some(failure);
                String::new()
            }
        }
    } else {
        report!(report, "Skipping writes because reuse is specified");
        String::new()
    };
    if run_failure.is_none()
        && let Some(digest_dir) = &stress.parameters.digest_dir
    {
        if stress.parameters.mixed_duration_secs != 0 {
            run_failure = Some("--digest-dir requires --mixed-duration-secs 0".to_owned());
        } else {
            if let Err(error) =
                run_digest(&stress.storage, &stress.parameters, digest_dir, &mut report)
            {
                run_failure = Some(error);
            }
            if let Some(failure) = stress.storage.failure() {
                run_failure = Some(failure);
            }
        }
    }
    {
        let storage_len = match fs_extra::dir::get_size(&path) {
            Ok(len) => len,
            Err(error) => {
                if run_failure.is_none() {
                    run_failure = Some(format!("storage size {}: {error}", path.display()));
                }
                0
            }
        };
        report!(
            report,
            "Storage used {:.1} Gb",
            storage_len as f64 / 1024. / 1024. / 1024.
        );
    }
    let ops_sec = if run_failure.is_some() {
        report!(report, "Mixed phase skipped after storage failure");
        String::new()
    } else if stress.parameters.mixed_duration_secs == 0 {
        // Skip the mixed phase entirely. Running it with duration 0 produces
        // an empty latency histogram, and `Stress::measure`'s percentile
        // extraction unwraps a `None` and panics. Used by R6 fill-only entries
        // and any other "fill, then exit" workflow.
        report!(report, "Mixed phase skipped (mixed_duration_secs = 0)");
        String::new()
    } else {
        if stress.parameters.pause_between_phases_secs > 0 {
            report!(
                report,
                "Pausing for {} seconds between phases",
                stress.parameters.pause_between_phases_secs
            );
            thread::sleep(Duration::from_secs(
                stress.parameters.pause_between_phases_secs,
            ));
        }
        report!(
            report,
            "Starting mixed read/write test for {} seconds ({}% reads, {}% writes)",
            stress.parameters.mixed_duration_secs,
            stress.parameters.read_percentage,
            100 - stress.parameters.read_percentage
        );
        let (manual_stop, background_threads) = if stress.parameters.background_writes > 0 {
            stress.background(
                stress.parameters.write_threads,
                StressThread::run_background_writes,
            )
        } else {
            (Default::default(), Vec::new())
        };
        let measured = stress.measure(
            stress.parameters.mixed_threads,
            StressThread::run_mixed_operations,
            &mut report,
        );
        manual_stop.store(true, Ordering::Relaxed);
        for thread in background_threads {
            if thread.join().is_err() {
                stress.worker_failed.store(true, Ordering::Relaxed);
            }
        }
        // A background write can fail after the measured threads ended.
        match measured.and_then(|measured| stress.failure().map_or(Ok(measured), Err)) {
            Ok(measured) => {
                let elapsed = measured.elapsed;
                let total_calls = measured.calls;
                let total_keys = measured.keys;
                let total_bytes = total_keys * stress.parameters.write_size;
                let msecs = (elapsed.as_millis() as usize).max(1);
                let ops_sec = dec_div(total_calls / msecs * 1000);
                report!(
                    report,
                    "Mixed test done in {elapsed:?}: {} ops/s, {}/sec",
                    ops_sec,
                    byte_div(total_bytes / msecs * 1000),
                );
                let phase_report = crate::batch::PhaseReport {
                    phase: "mixed",
                    calls: measured.calls as u64,
                    keys: measured.keys as u64,
                    elapsed_ns: elapsed.as_nanos().min(u64::MAX as u128) as u64,
                    write_batch_size: stress.parameters.write_batch_size,
                    read_batch_size: stress.parameters.read_batch_size,
                    mean_latency_micros: measured.mean_micros,
                    percentiles_micros: measured.percentiles_micros,
                    read_strategy: stress.storage.read_strategy(),
                    occupancy: measured.occupancy.as_ref(),
                };
                report!(report, "{}", phase_report.raw_line());
                ops_sec
            }
            Err(failure) => {
                report!(report, "Mixed test failed: {failure}");
                run_failure = Some(failure);
                String::new()
            }
        }
    };
    {
        let total_app_bytes = stress.app_bytes_written.load(Ordering::Relaxed);
        report!(
            report,
            "App bytes written total: {} ({})",
            total_app_bytes,
            byte_div(total_app_bytes as usize)
        );
    }
    if print_report {
        report!(report, "Writing report file");
        if let Err(error) = fs::write("report.txt", &report.lines)
            && run_failure.is_none()
        {
            run_failure = Some(format!("report.txt: {error}"));
        }
    }
    if !stress.parameters.tldr.is_empty() {
        let write_tldr = || -> Result<(), String> {
            let mut file = OpenOptions::new()
                .append(true)
                .create(true)
                .open("tldr.txt")
                .map_err(|error| format!("tldr.txt: {error}"))?;
            let start_time = start_time
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_err(|error| format!("start time: {error}"))?
                .as_millis();
            let end_time = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_err(|error| format!("end time: {error}"))?
                .as_millis();
            writeln!(
                file,
                "{: <15}|{: <15}|{: <24}|{: <8}|{: <8}",
                start_time, end_time, stress.parameters.tldr, write_sec, ops_sec
            )
            .map_err(|error| format!("tldr.txt: {error}"))?;
            Ok(())
        };
        if let Err(error) = write_tldr()
            && run_failure.is_none()
        {
            run_failure = Some(error);
        }
    }
    if run_failure.is_none() && stress.storage.failure().is_none() {
        match stress.storage.save_index_at_phase_end() {
            Ok(Some(elapsed)) => {
                report!(report, "INDEX_SAVE: total_ms={}", elapsed.as_millis());
            }
            Ok(None) => {}
            Err(error) => run_failure = Some(error),
        }
    }
    // Graceful close at a known point: the run never exits unclean after a
    // workload. A latched operation failure is reported only after all worker
    // threads have joined and close still runs.
    let failure = run_failure.or_else(|| stress.failure());
    let result = finalize_distributed_run(
        &mut stress.storage,
        matches!(stress.parameters.backend, Backend::Dist),
        failure,
        &mut report,
    );
    report!(report, "BENCHMARK_END");

    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(1);
    }

    if stress.parameters.preserve {
        temp_dir.into_path();
    }
}

/// Closes a distributed database before process exit and records the same
/// close markers as the end-of-run path. Returns true when nothing needed
/// closing or the close succeeded.
fn finalize_distributed_run(
    storage: &mut Arc<dyn Storage>,
    distributed: bool,
    failure: Option<String>,
    report: &mut Report,
) -> Result<(), String> {
    let closed = close_distributed_storage(storage, distributed, report);
    if let Some(failure) = failure {
        return Err(format!("distributed storage failed: {failure}"));
    }
    if !closed {
        return Err("distributed close failed".to_owned());
    }
    Ok(())
}

fn close_distributed_storage(
    storage: &mut Arc<dyn Storage>,
    distributed: bool,
    report: &mut Report,
) -> bool {
    if !distributed {
        return true;
    }
    match Arc::get_mut(storage) {
        None => {
            report!(
                report,
                "DISTRIBUTED_CLOSE_FAILED: storage handle still shared"
            );
            false
        }
        Some(inner) => match inner.close() {
            Ok(()) => {
                report!(report, "DISTRIBUTED_CLOSE_OK");
                true
            }
            Err(error) => {
                report!(report, "DISTRIBUTED_CLOSE_FAILED: {error}");
                false
            }
        },
    }
}

fn pos_to_key_value(
    pos: u64,
    key_len: usize,
    value_len: usize,
    layout: &KeyLayout,
) -> (Vec<u8>, Vec<u8>) {
    // Mirror StressThread::key_value exactly: a single pos-seeded RNG fills
    // the key bytes first, then the value bytes. The key prefix is rewritten
    // by the layout *after* RNG consumption, so the value bytes are
    // determined by the RNG state after `key_len` bytes have been drawn.
    let mut seed = <StdRng as SeedableRng>::Seed::default();
    {
        let mut writer = &mut seed[..];
        writer.put_u64(pos);
    }
    let mut rng = StdRng::from_seed(seed);
    let mut key = vec![0u8; key_len];
    rng.fill_bytes(&mut key);
    match layout {
        KeyLayout::Uniform => {}
        KeyLayout::SequenceChoice => {
            key[..8].copy_from_slice(&u64::to_be_bytes(pos / 256));
            key[8..16].copy_from_slice(&u64::to_be_bytes(pos % 256));
        }
        KeyLayout::ChoiceSequence => {
            key[..8].copy_from_slice(&u64::to_be_bytes(pos % 256));
            key[8..16].copy_from_slice(&u64::to_be_bytes(pos / 256));
        }
    }
    let mut value = vec![0u8; value_len];
    rng.fill_bytes(&mut value);
    (key, value)
}

fn run_measure_open(
    storage: &Arc<dyn Storage>,
    open_elapsed: Duration,
    params: &StressClientParameters,
    report: &mut Report,
) {
    // ADAPTATION: this workspace's `tidehunter` revision has no
    // `Db::open_with_timings`, so only the total open time is available. The
    // upstream phase breakdown (lock_acquire_ms ... entries_replayed) is not
    // reported rather than reported as zeros.
    report!(report, "RECOVERY: total_ms={}", open_elapsed.as_millis());

    let n = params.first_read_samples;
    if n == 0 {
        return;
    }
    let total_keys = (params.writes as u64).saturating_mul(params.write_threads as u64);
    if total_keys == 0 {
        report!(
            report,
            "FIRST_READ: skipped (writes * write_threads = 0; set --writes and --write-threads to match the original fill)"
        );
        return;
    }
    let mut rng = StdRng::seed_from_u64(0x5236_4649_5253_5400u64.wrapping_add(n as u64));
    let mut latencies_us: Vec<u64> = Vec::with_capacity(n);
    let mut hits: usize = 0;
    let mut mismatches: usize = 0;
    // Collect miss diagnostics so R6's `hits<samples` cases are debuggable
    // without re-running. The deterministic RNG seed means `i` is reproducible
    // across runs: a miss at the same `i` in two runs points at the same key
    // position, which lets us correlate against unload/relocation activity.
    let mut misses: Vec<(usize, u64, Vec<u8>)> = Vec::new();
    for i in 0..n {
        let pos = rng.gen_range(0..total_keys);
        let (key, expected) =
            pos_to_key_value(pos, params.key_len, params.write_size, &params.key_layout);
        let t = Instant::now();
        let found = storage.get(&key);
        let elapsed = t.elapsed();
        if storage.failed() {
            // The caller reports the failure; a partial sample is no result.
            return;
        }
        latencies_us.push(elapsed.as_micros() as u64);
        if let Some(actual) = found {
            hits += 1;
            // After a clean reopen every key we check should round-trip exactly;
            // a mismatch points to recovery corruption (the bar that R6's
            // crash-during-relocation experiment is meant to clear).
            if actual.as_ref() != expected.as_slice() {
                mismatches += 1;
            }
        } else {
            misses.push((i, pos, key));
        }
    }
    latencies_us.sort_unstable();
    let pct = |q: f64| -> u64 {
        let idx = ((latencies_us.len() as f64 * q) as usize).min(latencies_us.len() - 1);
        latencies_us[idx]
    };
    let avg_us = latencies_us.iter().copied().sum::<u64>() / latencies_us.len() as u64;
    report!(
        report,
        "FIRST_READ: samples={} hits={} mismatches={} avg_us={} p50_us={} p99_us={} p999_us={}",
        n,
        hits,
        mismatches,
        avg_us,
        pct(0.50),
        pct(0.99),
        pct(0.999),
    );
    for (i, pos, key) in &misses {
        let key_hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
        report!(report, "MISSING_KEY: i={i} pos={pos} key_hex={key_hex}");
    }
    if mismatches > 0 {
        eprintln!(
            "RECOVERY CORRUPTION: {mismatches}/{hits} sampled values disagree with the writer's deterministic value"
        );
    }
}

/// The E7 deterministic equivalence check: a fixed query set over the filled
/// dataset, serialized in a fixed order and hashed. No RNG is involved: the
/// query positions and the key derivation (`pos_to_key_value`) are fixed, so
/// two backends over the same dataset produce byte-identical answers. The
/// measured path never calls this; it runs only under `--digest-dir`.
fn run_digest(
    storage: &Arc<dyn Storage>,
    params: &StressClientParameters,
    digest_dir: &str,
    report: &mut Report,
) -> Result<(), String> {
    let total_keys = (params.writes as u64).saturating_mul(params.write_threads as u64);
    // Missing keys beyond the fill: probes whose answers must be absent on
    // both backends.
    let missing = 64u64;
    // Bounded reverse iterators over filled keys plus one missing key.
    let lt_positions = total_keys.min(64);
    let lt_iterations = 4usize;
    let key_at =
        |pos: u64| pos_to_key_value(pos, params.key_len, params.write_size, &params.key_layout).0;
    // A failed query ends the check: no digest of neutral answers is written.
    let checked = || match storage.failure() {
        Some(failure) => Err(failure),
        None => Ok(()),
    };
    let mut answers: Vec<u8> = Vec::new();
    // Get block: tag 0 absent; tag 1 present + u64 length + value.
    for pos in 0..total_keys + missing {
        match storage.get(&key_at(pos)) {
            Some(value) => {
                answers.push(1);
                answers.extend_from_slice(&(value.len() as u64).to_le_bytes());
                answers.extend_from_slice(&value);
            }
            None => answers.push(0),
        }
        checked()?;
    }
    // Exists block: tag 0 false, tag 1 true.
    for pos in 0..total_keys + missing {
        answers.push(u8::from(storage.exists(&key_at(pos))));
        checked()?;
    }
    // Lt block: tag 2 + u32 count + each u64 length + value.
    let mut lt = |pos: u64| {
        answers.push(2);
        let rows = storage.get_lt(&key_at(pos), lt_iterations);
        answers.extend_from_slice(&(rows.len() as u32).to_le_bytes());
        for value in &rows {
            answers.extend_from_slice(&(value.len() as u64).to_le_bytes());
            answers.extend_from_slice(value);
        }
        checked()
    };
    for pos in 0..lt_positions {
        lt(pos)?;
    }
    lt(total_keys)?;
    let queries = 2 * (total_keys + missing) + lt_positions + 1;
    let digest = ring::digest::digest(&ring::digest::SHA256, &answers);
    let hex: String = digest
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let directory = std::path::Path::new(digest_dir);
    fs::create_dir_all(directory)
        .map_err(|error| format!("digest directory {digest_dir}: {error}"))?;
    for (name, bytes) in [
        ("digest-answers.bin", answers.as_slice()),
        ("digest.sha256", hex.as_bytes()),
    ] {
        fs::write(directory.join(name), bytes)
            .map_err(|error| format!("digest {name}: {error}"))?;
    }
    report!(
        report,
        "DIGEST: queries={queries} answers_bytes={} sha256={hex}",
        answers.len()
    );
    Ok(())
}

/// Args for the byte-counting relocation filter (R2-D6).
#[derive(Clone)]
struct EpochFilterArgs {
    /// Shared with the relocation driver so it can reset to 0 before each pass.
    bytes_seen: Arc<AtomicU64>,
    /// Per-pass byte budget. Once `bytes_seen >= budget` and `mode == Stop`,
    /// the filter returns `Decision::StopRelocation`.
    budget: u64,
    /// `Stop` is the production-canonical short-circuit. `Keep` is the
    /// ablation that disables the short-circuit.
    mode: EpochFilterMode,
}

fn key_space_config(
    bloom: Option<(f32, u32)>,
    epoch_filter: Option<EpochFilterArgs>,
) -> KeySpaceConfig {
    use tidehunter::index::index_format::IndexFormatType;
    use tidehunter::index::uniform_lookup::UniformLookupIndex;
    let mut cfg = KeySpaceConfig::new()
        .with_index_format(IndexFormatType::Uniform(
            UniformLookupIndex::new_with_window_size(744),
        ))
        .with_unloaded_iterator(true);
    if let Some((rate, count)) = bloom {
        cfg = cfg.with_bloom_filter(rate, count);
    }
    if let Some(args) = epoch_filter {
        let EpochFilterArgs {
            bytes_seen,
            budget,
            mode,
        } = args;
        cfg = cfg.with_relocation_filter(move |key: &[u8], value: &[u8]| {
            let prev = bytes_seen.fetch_add((key.len() + value.len()) as u64, Ordering::Relaxed);
            if prev >= budget && mode == EpochFilterMode::Stop {
                Decision::StopRelocation
            } else {
                // Keep is fine here even though entries are about to be
                // bulk-dropped: WAL-based relocation only consults the filter
                // for StopRelocation in Phase A; Keep/Remove are silently
                // ignored. See tidehunter/src/relocation/mod.rs:333-338.
                Decision::Keep
            }
        });
    }
    cfg
}

/// The paper's key shape: one `root` keyspace, `key_len`-byte keys, the
/// configured mutex count and cells per mutex, the layout's key type.
/// Native and distributed runs must build the same shape.
fn paper_key_shape(
    parameters: &StressClientParameters,
    bloom: Option<(f32, u32)>,
    epoch_filter: Option<EpochFilterArgs>,
) -> KeyShape {
    let key_len = parameters.key_len;
    let mutexes = parameters.num_mutexes.unwrap_or(4096 * 32);
    let cells_per_mutex = parameters.cells_per_mutex.unwrap_or(1);
    match parameters.key_layout {
        KeyLayout::Uniform => KeyShape::new_single_config(
            key_len,
            mutexes,
            KeyType::uniform(cells_per_mutex),
            key_space_config(bloom, epoch_filter),
        ),
        KeyLayout::SequenceChoice => {
            let key_type = KeyType::prefix_uniform(8, 2);
            KeyShape::new_single_config(
                key_len,
                mutexes,
                key_type,
                key_space_config(bloom, epoch_filter),
            )
        }
        KeyLayout::ChoiceSequence => {
            let key_type = KeyType::prefix_uniform(15, 5);
            KeyShape::new_single_config(
                key_len,
                mutexes,
                key_type,
                key_space_config(bloom, epoch_filter),
            )
        }
    }
}

struct Stress {
    storage: Arc<dyn Storage>,
    parameters: Arc<StressClientParameters>,
    benchmark_metrics: Arc<BenchmarkMetrics>,
    /// Cumulative app-side bytes written across all writer threads.
    /// Read by the relocation driver (bytes-based trigger) and reported
    /// at end-of-run as the foreground-WA denominator.
    app_bytes_written: Arc<AtomicU64>,
    /// A measured worker panicked; main still joins every thread and closes
    /// storage before reporting the failure.
    worker_failed: AtomicBool,
}

#[derive(Default)]
struct Report {
    lines: String,
}

struct MeasuredPhase {
    elapsed: Duration,
    calls: usize,
    keys: usize,
    mean_micros: f64,
    percentiles_micros: [u64; 6],
    occupancy: Option<crate::occupancy::OccupancySummary>,
}

impl Stress {
    pub fn background<F: FnOnce(StressThread) + Clone + Send + 'static>(
        &self,
        n: usize,
        f: F,
    ) -> (Arc<AtomicBool>, Vec<JoinHandle<()>>) {
        let (threads, manual_stop, _, _, _, _, _) = self.start_threads(n, f);
        (manual_stop, threads)
    }

    /// Why the running phase failed: the backend's first failure, or a
    /// panicked worker.
    fn failure(&self) -> Option<String> {
        self.storage.failure().or_else(|| {
            self.worker_failed
                .load(Ordering::Relaxed)
                .then(|| "benchmark worker thread panicked".to_owned())
        })
    }

    /// Runs one phase on `n` threads. A failed phase has no result and prints
    /// no result line.
    pub fn measure<F: FnOnce(StressThread) + Clone + Send + 'static>(
        &self,
        n: usize,
        f: F,
        report: &mut Report,
    ) -> Result<MeasuredPhase, String> {
        let storage = self.storage.clone();
        let sampler = crate::occupancy::OccupancySampler::start(
            move || storage.occupancy_snapshot(),
            crate::occupancy::OCCUPANCY_SAMPLE_INTERVAL,
        );
        let (threads, _, latency, latency_errors, operations_counter, keys_counter, latency_sums) =
            self.start_threads(n, f);
        let start = Instant::now();
        for t in threads {
            if t.join().is_err() {
                self.worker_failed.store(true, Ordering::Relaxed);
            }
        }
        let elapsed = start.elapsed();
        let occupancy = sampler.map(crate::occupancy::OccupancySampler::finish);
        if let Some(failure) = self.failure() {
            return Err(failure);
        }
        let total_ops = operations_counter.load(Ordering::Relaxed);
        let total_keys = keys_counter.load(Ordering::Relaxed);
        let latency = latency.drain();
        let percentiles = latency
            .percentiles(&[50., 90., 99., 99.9, 99.99, 99.999])
            .ok()
            .flatten();
        let p = |i: usize| {
            percentiles
                .as_ref()
                .and_then(|percentiles| percentiles.get(i))
                .map(|(_, range)| range.range())
                .unwrap_or(0..=0)
        };
        let p_upper = |i: usize| {
            percentiles
                .as_ref()
                .and_then(|percentiles| percentiles.get(i))
                .map(|(_, range)| *range.range().end())
                .unwrap_or(0)
        };
        // The mean is the exact closed-loop in-flight source: Little's law
        // states in-flight = ops/s x mean latency. Each thread adds its exact
        // microsecond sum at the record site; the log-linear histogram buckets
        // cannot reproduce it. It is reported on its own line so the
        // percentile consumers keep their format.
        let nanos_sum: u64 = latency_sums
            .iter()
            .map(|slot| slot.load(Ordering::Relaxed))
            .sum();
        // The sum is in nanoseconds: a cached 1 KiB read is a few microseconds,
        // so truncating to whole microseconds would bias the mean the derived
        // in-flight gate reads.
        let mean_micros = if total_ops > 0 {
            nanos_sum as f64 / total_ops as f64 / 1000.0
        } else {
            0.0
        };
        report!(report, "Mean latency(mcs): {mean_micros:.3}");
        let latency_errors = latency_errors.load(Ordering::Relaxed);
        let latency_errors = if latency_errors > 0 {
            format!(", {latency_errors} out of bound")
        } else {
            "".to_string()
        };
        report!(
            report,
            "Latency(mcs): p50: {:?}, p90: {:?}, p99: {:?}, p99.9: {:?}, p99.99: {:?}, p99.999: {:?}{latency_errors}",
            p(0),
            p(1),
            p(2),
            p(3),
            p(4),
            p(5)
        );
        Ok(MeasuredPhase {
            elapsed,
            calls: total_ops,
            keys: total_keys,
            mean_micros,
            percentiles_micros: [
                p_upper(0),
                p_upper(1),
                p_upper(2),
                p_upper(3),
                p_upper(4),
                p_upper(5),
            ],
            occupancy,
        })
    }

    #[allow(clippy::type_complexity)]
    fn start_threads<F: FnOnce(StressThread) + Clone + Send + 'static>(
        &self,
        n: usize,
        f: F,
    ) -> (
        Vec<JoinHandle<()>>,
        Arc<AtomicBool>,
        Arc<AtomicHistogram>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
        Arc<Vec<AtomicU64>>,
    ) {
        let mut threads = Vec::with_capacity(n);
        let start_lock = Arc::new(RwLock::new(()));
        let start_w = start_lock.write();
        let manual_stop = Arc::new(AtomicBool::new(false));
        let latency = AtomicHistogram::new(12, LATENCY_HISTOGRAM_MAX_VALUE_POWER).unwrap();
        let latency = Arc::new(latency);
        let latency_errors = Arc::new(AtomicUsize::default());
        let operations_counter = Arc::new(AtomicUsize::new(0));
        let keys_counter = Arc::new(AtomicUsize::new(0));
        let latency_sums = Arc::new((0..n).map(|_| AtomicU64::new(0)).collect::<Vec<_>>());
        for index in 0..n {
            let thread = StressThread {
                db: self.storage.clone(),
                start_lock: start_lock.clone(),
                parameters: self.parameters.clone(),
                index: index as u64,
                manual_stop: manual_stop.clone(),

                latency: latency.clone(),
                latency_errors: latency_errors.clone(),
                latency_sums: latency_sums.clone(),
                benchmark_metrics: self.benchmark_metrics.clone(),
                operations_counter: operations_counter.clone(),
                keys_counter: keys_counter.clone(),
                app_bytes_written: self.app_bytes_written.clone(),
            };
            let f = f.clone();
            let thread = thread::spawn(move || f(thread));
            threads.push(thread);
        }
        drop(start_w);
        (
            threads,
            manual_stop,
            latency,
            latency_errors,
            operations_counter,
            keys_counter,
            latency_sums,
        )
    }
}

fn dec_div(n: usize) -> String {
    const M: usize = 1_000_000;
    const K: usize = 1_000;
    if n > M {
        format!("{:.2}M", n as f64 / M as f64)
    } else if n > K {
        format!("{:.2}K", n as f64 / K as f64)
    } else {
        format!("{n}")
    }
}

fn byte_div(n: usize) -> String {
    const K: usize = 1_024;
    const M: usize = K * K;
    if n > M {
        format!("{}Mb", n / M)
    } else if n > K {
        format!("{}Kb", n / K)
    } else {
        format!("{n}")
    }
}

struct StressThread {
    db: Arc<dyn Storage>,
    start_lock: Arc<RwLock<()>>,
    parameters: Arc<StressClientParameters>,
    index: u64,
    manual_stop: Arc<AtomicBool>,

    latency: Arc<AtomicHistogram>,
    latency_errors: Arc<AtomicUsize>,
    /// One slot per measured thread holds that thread's exact latency sum in
    /// nanoseconds. A thread writes its slot once at exit, so the hot loop pays
    /// one register add and no shared atomic.
    latency_sums: Arc<Vec<AtomicU64>>,
    benchmark_metrics: Arc<BenchmarkMetrics>,
    operations_counter: Arc<AtomicUsize>,
    /// Total keys processed by the timed calls (sum of batch sizes).
    keys_counter: Arc<AtomicUsize>,
    app_bytes_written: Arc<AtomicU64>,
}

impl StressThread {
    /// Select an existing key position using either uniform or zipf distribution
    fn select_existing_key<R: Rng>(&self, rng: &mut R, highest_local_pos: usize) -> u64 {
        let upper_bound = self.global_pos(highest_local_pos) + 1;
        // Uniform or Zipf over the same range rule as a single write.
        crate::batch::select_one_existing(rng, upper_bound, self.parameters.zipf_exponent)
    }

    /// Select `count` distinct existing positions in the same range as a
    /// single write, deterministic for a given RNG state.
    fn select_existing_keys<R: Rng>(
        &self,
        rng: &mut R,
        highest_local_pos: usize,
        count: usize,
    ) -> Vec<u64> {
        let upper_bound = crate::batch::global_upper_bound(
            highest_local_pos,
            self.parameters.write_threads,
            self.index,
        );
        crate::batch::select_distinct_existing(
            rng,
            upper_bound,
            self.parameters.zipf_exponent,
            count,
        )
    }

    pub fn run_writes(self) {
        #[allow(clippy::let_underscore_lock)] // RWLock here acts as a barrier
        let _ = self.start_lock.read();
        let batch_size = self.parameters.write_batch_size.max(1);
        let bytes_per_key = (self.parameters.key_len + self.parameters.write_size) as u64;
        let mut latency_sum: u64 = 0;
        let mut pos = 0usize;
        while pos < self.parameters.writes {
            let count = batch_size.min(self.parameters.writes - pos);
            let timer;
            if count == 1 {
                let global = self.global_pos(pos);
                let (key, value) = self.key_value(global);
                timer = Instant::now();
                self.db.insert(key.into(), value.into());
            } else {
                let items: Vec<(Bytes, Bytes)> = (0..count)
                    .map(|offset| {
                        let global = self.global_pos(pos + offset);
                        let (key, value) = self.key_value(global);
                        (key.into(), value.into())
                    })
                    .collect();
                timer = Instant::now();
                self.db.insert_batch(items);
            }
            let elapsed = timer.elapsed();
            if self.db.failed() {
                break;
            }
            let latency_ns = elapsed.as_nanos() as u64;
            // Clamp to the histogram's max recordable value (2^LATENCY_HISTOGRAM_MAX_VALUE_POWER)
            let latency = elapsed
                .as_micros()
                .min((1u128 << LATENCY_HISTOGRAM_MAX_VALUE_POWER) - 1);
            self.benchmark_metrics
                .bench_writes
                .with_label_values(&[self.db.name()])
                .observe(latency as f64);
            if self.latency.increment(latency as u64).is_err() {
                self.latency_errors.fetch_add(1, Ordering::Relaxed);
            }
            latency_sum += latency_ns;
            self.operations_counter.fetch_add(1, Ordering::Relaxed);
            self.keys_counter.fetch_add(count, Ordering::Relaxed);
            self.app_bytes_written
                .fetch_add(bytes_per_key * count as u64, Ordering::Relaxed);
            pos += count;
        }
        self.latency_sums[self.index as usize].store(latency_sum, Ordering::Relaxed);
    }

    pub fn run_background_writes(self) {
        let writes_per_thread = self.parameters.background_writes / self.parameters.write_threads;
        let delay = Duration::from_micros(1_000_000 / writes_per_thread as u64);
        let mut deadline = Instant::now();
        let mut pos = u32::MAX;
        let bytes_per_op = (self.parameters.key_len + self.parameters.write_size) as u64;
        while !self.manual_stop.load(Ordering::Relaxed) {
            deadline += delay;
            pos -= 1;
            let pos = self.global_pos(pos as usize);
            let (key, value) = self.key_value(pos);
            self.db.insert(key.into(), value.into());
            if self.db.failed() {
                break;
            }
            self.app_bytes_written
                .fetch_add(bytes_per_op, Ordering::Relaxed);
            thread::sleep(
                deadline
                    .checked_duration_since(Instant::now())
                    .unwrap_or_default(),
            )
        }
    }

    pub fn run_mixed_operations(self) {
        #[allow(clippy::let_underscore_lock)] // RWLock here acts as a barrier
        let _ = self.start_lock.read();
        let mut thread_rng = ThreadRng::default();
        let read_percentage = self.parameters.read_percentage;
        let read_batch_size = self.parameters.read_batch_size;
        let write_batch_size = self.parameters.write_batch_size.max(1);

        // Start writing new keys just after the ones written in the initial phase.
        let mut local_write_pos_counter = self.parameters.writes;

        let deadline = Instant::now() + Duration::from_secs(self.parameters.mixed_duration_secs);
        let mut latency_sum: u64 = 0;

        loop {
            if Instant::now() >= deadline {
                break;
            }

            // Randomly decide whether to read or write based on percentage
            let do_read = thread_rng.gen_range(0..100) < read_percentage;

            if do_read {
                // Read from the whole keyspace, which expands as writes are made. The highest
                // key position this thread can read is determined by the latest key it has written.
                let highest_local_pos = local_write_pos_counter.saturating_sub(1);
                let (elapsed, keys_this_op) = match self.parameters.read_mode {
                    ReadMode::Get if read_batch_size > 1 => {
                        let positions = self.select_existing_keys(
                            &mut thread_rng,
                            highest_local_pos,
                            read_batch_size,
                        );
                        let keys: Vec<Vec<u8>> =
                            positions.iter().map(|&pos| self.key(pos)).collect();
                        let timer = Instant::now();
                        let values = self.db.get_many(&keys);
                        let elapsed = timer.elapsed();
                        // Verify after the timed call: expected values are deterministic
                        // from the key position and must not inflate per-call latency.
                        let mut expected = vec![0u8; self.parameters.write_size];
                        for (&pos, found) in positions.iter().zip(values) {
                            if let Some(found_value) = found {
                                let (_, mut rng) = self.key_and_rng(pos);
                                rng.fill_bytes(&mut expected);
                                assert_eq!(
                                    expected.as_slice(),
                                    found_value.as_ref(),
                                    "Found value does not match expected value"
                                );
                            }
                            // A missing key is allowed: the range includes positions owned
                            // by other threads that may not have been written yet.
                        }
                        (elapsed, positions.len())
                    }
                    ReadMode::Get => {
                        let pos = self.select_existing_key(&mut thread_rng, highest_local_pos);
                        let (key, value) = self.key_value(pos);
                        let timer = Instant::now();
                        if let Some(found_value) = self.db.get(&key) {
                            assert_eq!(
                                &value[..],
                                &found_value[..],
                                "Found value does not match expected value"
                            );
                        }
                        (timer.elapsed(), 1)
                    }
                    ReadMode::Lt(iterations) => {
                        // Keep the single-write RNG draw before the iterator probe.
                        let _pos = self.select_existing_key(&mut thread_rng, highest_local_pos);
                        let mut key = vec![0u8; self.parameters.key_len];
                        thread_rng.fill(&mut key[..]);
                        let timer = Instant::now();
                        let result = self.db.get_lt(&key, iterations);
                        if self.db.failed() {
                            break;
                        }
                        let result = if result.len() == iterations {
                            "found"
                        } else if result.is_empty() {
                            "not_found"
                        } else {
                            "partial"
                        };
                        self.benchmark_metrics
                            .get_lt_result
                            .with_label_values(&[result])
                            .inc();
                        (timer.elapsed(), 1)
                    }
                    ReadMode::Exists => {
                        let pos = self.select_existing_key(&mut thread_rng, highest_local_pos);
                        let (key, _) = self.key_value(pos);
                        let timer = Instant::now();
                        let exists = self.db.exists(&key);
                        // For exists mode, we expect the key to exist if pos < self.parameters.writes
                        // since those were written in the initial write phase
                        if pos < self.global_pos(self.parameters.writes - 1) {
                            assert!(
                                exists || self.db.failed(),
                                "Key should exist but was not found"
                            );
                        }
                        (timer.elapsed(), 1)
                    }
                };
                if self.db.failed() {
                    break;
                }
                let latency_ns = elapsed.as_nanos() as u64;
                // Clamp to the histogram's max recordable value (2^LATENCY_HISTOGRAM_MAX_VALUE_POWER)
                let latency = elapsed
                    .as_micros()
                    .min((1u128 << LATENCY_HISTOGRAM_MAX_VALUE_POWER) - 1);
                self.benchmark_metrics
                    .bench_reads
                    .with_label_values(&[self.db.name()])
                    .observe(latency as f64);
                if self.latency.increment(latency as u64).is_err() {
                    self.latency_errors.fetch_add(1, Ordering::Relaxed);
                }
                latency_sum += latency_ns;
                self.keys_counter.fetch_add(keys_this_op, Ordering::Relaxed);
            } else {
                // Pick one of: delete an existing key, overwrite an existing key, or
                // insert a fresh key. The two ratios share a single random draw so
                // their sum is the probability of touching an existing key.
                let r: f64 = thread_rng.r#gen::<f64>();
                let has_existing_keys = local_write_pos_counter > 0;
                let do_delete = has_existing_keys && r < self.parameters.delete_ratio;
                let do_overwrite = has_existing_keys
                    && !do_delete
                    && r < self.parameters.delete_ratio + self.parameters.overwrite_ratio;

                let (histogram, elapsed, bytes_this_op, keys_this_op) = if do_delete {
                    let highest_local_pos = local_write_pos_counter.saturating_sub(1);
                    let positions = if write_batch_size > 1 {
                        self.select_existing_keys(
                            &mut thread_rng,
                            highest_local_pos,
                            write_batch_size,
                        )
                    } else {
                        vec![self.select_existing_key(&mut thread_rng, highest_local_pos)]
                    };
                    let keys: Vec<Bytes> =
                        positions.iter().map(|&pos| self.key(pos).into()).collect();
                    let len = keys.len();
                    let bytes_this_op = (self.parameters.key_len * len) as u64;
                    let timer = Instant::now();
                    if len == 1 {
                        if let Some(key) = keys.into_iter().next() {
                            self.db.delete(key);
                        }
                    } else {
                        self.db.delete_batch(keys);
                    }
                    (
                        &self.benchmark_metrics.bench_deletes,
                        timer.elapsed(),
                        bytes_this_op,
                        len,
                    )
                } else {
                    let positions = if do_overwrite {
                        let highest_local_pos = local_write_pos_counter.saturating_sub(1);
                        if write_batch_size > 1 {
                            self.select_existing_keys(
                                &mut thread_rng,
                                highest_local_pos,
                                write_batch_size,
                            )
                        } else {
                            vec![self.select_existing_key(&mut thread_rng, highest_local_pos)]
                        }
                    } else {
                        let count = write_batch_size;
                        let positions: Vec<u64> = (0..count)
                            .map(|offset| self.global_pos(local_write_pos_counter + offset))
                            .collect();
                        local_write_pos_counter += count;
                        positions
                    };
                    let items: Vec<(Bytes, Bytes)> = positions
                        .iter()
                        .map(|&pos| {
                            let (key, value) = self.key_value(pos);
                            (key.into(), value.into())
                        })
                        .collect();
                    let len = items.len();
                    let bytes_this_op =
                        ((self.parameters.key_len + self.parameters.write_size) * len) as u64;
                    let timer = Instant::now();
                    if len == 1 {
                        if let Some((key, value)) = items.into_iter().next() {
                            self.db.insert(key, value);
                        }
                    } else {
                        self.db.insert_batch(items);
                    }
                    (
                        &self.benchmark_metrics.bench_writes,
                        timer.elapsed(),
                        bytes_this_op,
                        len,
                    )
                };
                if self.db.failed() {
                    break;
                }

                let latency_ns = elapsed.as_nanos() as u64;
                // Clamp to the histogram's max recordable value (2^LATENCY_HISTOGRAM_MAX_VALUE_POWER)
                let latency = elapsed
                    .as_micros()
                    .min((1u128 << LATENCY_HISTOGRAM_MAX_VALUE_POWER) - 1);
                histogram
                    .with_label_values(&[self.db.name()])
                    .observe(latency as f64);
                if self.latency.increment(latency as u64).is_err() {
                    self.latency_errors.fetch_add(1, Ordering::Relaxed);
                }
                latency_sum += latency_ns;
                self.keys_counter.fetch_add(keys_this_op, Ordering::Relaxed);
                self.app_bytes_written
                    .fetch_add(bytes_this_op, Ordering::Relaxed);
            }

            // Track operations for reporting
            self.operations_counter.fetch_add(1, Ordering::Relaxed);
        }
        self.latency_sums[self.index as usize].store(latency_sum, Ordering::Relaxed);
    }

    #[allow(dead_code)]
    fn key(&self, pos: u64) -> Vec<u8> {
        let (key, _) = self.key_and_rng(pos);
        key
    }

    fn key_and_rng(&self, pos: u64) -> (Vec<u8>, StdRng) {
        let mut rng = Self::rng_at(pos);
        let mut key = vec![0u8; self.parameters.key_len];
        rng.fill_bytes(&mut key);
        match self.parameters.key_layout {
            KeyLayout::Uniform => {}
            KeyLayout::SequenceChoice => {
                // the first 16 bytes of a key are not random anymore
                // First 8 bytes are a sequentially growing value (like consensus round)
                key[..8].copy_from_slice(&u64::to_be_bytes(pos / 256));
                // Next 8 bytes are choice of value in range 0..255 (like consensus validator index)
                key[8..16].copy_from_slice(&u64::to_be_bytes(pos % 256));
            }
            KeyLayout::ChoiceSequence => {
                // Doing the same as above in different order
                key[..8].copy_from_slice(&u64::to_be_bytes(pos % 256));
                key[8..16].copy_from_slice(&u64::to_be_bytes(pos / 256));
            }
        }
        (key, rng)
    }

    fn key_value(&self, pos: u64) -> (Vec<u8>, Vec<u8>) {
        let (key, mut rng) = self.key_and_rng(pos);
        let mut value = vec![0u8; self.parameters.write_size];
        rng.fill_bytes(&mut value);
        (key, value)
    }

    /// Maps local index into continuous global space
    fn global_pos(&self, pos: usize) -> u64 {
        (pos * self.parameters.write_threads) as u64 + self.index
    }

    fn rng_at(pos: u64) -> StdRng {
        let mut seed = <StdRng as SeedableRng>::Seed::default();
        let mut writer = &mut seed[..];
        writer.put_u64(pos);
        StdRng::from_seed(seed)
    }
}
