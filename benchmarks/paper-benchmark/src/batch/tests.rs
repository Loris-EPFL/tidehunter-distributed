use super::*;
use crate::Report;
use crate::configs::{
    StressArgs, StressClientParameters, StressTestConfigs, override_default_args,
};
use crate::occupancy::OccupancySummary;
use crate::storage::Storage;
use clap::Parser;
use minibytes::Bytes;
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn default_effective_limits() -> serde_json::Value {
    serde_json::json!({
        "owner_limits": {
            "batch_max_operations": 32,
            "batch_max_encoded_bytes": 3 * 1024 * 1024,
            "group_max_batches": 32,
            "group_max_encoded_bytes": 4 * 1024 * 1024 - 8,
            "fragment_bytes": 1024 * 1024 * 1024 - 4096
        }
    })
}

#[test]
fn memory_gauge_interval_flag_reaches_db_parameters() {
    let args = StressArgs::try_parse_from(["paper-benchmark"]).expect("parse defaults");
    let config = override_default_args(args, StressTestConfigs::default());
    assert_eq!(
        config.db_parameters.memory_gauge_interval_secs, 0,
        "an omitted flag keeps the 0 s default (walk off)"
    );
    let args =
        StressArgs::try_parse_from(["paper-benchmark", "--memory-gauge-interval-secs", "30"])
            .expect("parse the memory gauge interval flag");
    let config = override_default_args(args, StressTestConfigs::default());
    assert_eq!(
        config.db_parameters.memory_gauge_interval_secs, 30,
        "an explicit interval enables the memory-gauge walk"
    );
    let args = StressArgs::try_parse_from(["paper-benchmark", "--memory-gauge-interval-secs", "0"])
        .expect("parse the memory gauge interval flag");
    let config = override_default_args(args, StressTestConfigs::default());
    assert_eq!(
        config.db_parameters.memory_gauge_interval_secs, 0,
        "the flag disables the memory-gauge walk"
    );
}

#[test]
fn batch_flags_default_to_one_and_override_config() {
    let args = StressArgs::try_parse_from(["paper-benchmark"]).expect("parse defaults");
    let config = override_default_args(args, StressTestConfigs::default());
    assert_eq!(
        config.stress_client_parameters.write_batch_size, 1,
        "an omitted --write-batch-size must keep the single-key path"
    );
    assert_eq!(
        config.stress_client_parameters.read_batch_size, 1,
        "an omitted --read-batch-size must keep the single-key path"
    );
    let args = StressArgs::try_parse_from([
        "paper-benchmark",
        "--write-batch-size",
        "16",
        "--read-batch-size",
        "8",
    ])
    .expect("parse batch flags");
    let config = override_default_args(args, StressTestConfigs::default());
    assert_eq!(
        config.stress_client_parameters.write_batch_size, 16,
        "the write batch flag must reach the client parameters"
    );
    assert_eq!(
        config.stress_client_parameters.read_batch_size, 8,
        "the read batch flag must reach the client parameters"
    );
    validate_batch_config(&config.stress_client_parameters).expect("16/8 is a valid configuration");

    let params: StressClientParameters = serde_yaml::from_str("{}").expect("parse yaml defaults");
    assert_eq!(params.write_batch_size, 1, "yaml default write batch");
    assert_eq!(params.read_batch_size, 1, "yaml default read batch");
    let params: StressClientParameters =
        serde_yaml::from_str("write_batch_size: 16\nread_batch_size: 8\n")
            .expect("parse yaml batch sizes");
    assert_eq!(params.write_batch_size, 16, "yaml write batch size");
    assert_eq!(params.read_batch_size, 8, "yaml read batch size");
}

#[test]
fn validate_batch_config_refuses_invalid_sizes_and_batched_non_get() {
    let mut params = StressClientParameters::default();
    for (write, read, name) in [
        (0usize, 1usize, "write"),
        (MAX_BATCH_SIZE + 1, 1, "write"),
        (1, 0, "read"),
        (1, MAX_BATCH_SIZE + 1, "read"),
    ] {
        params.write_batch_size = write;
        params.read_batch_size = read;
        let error =
            validate_batch_config(&params).expect_err("out-of-range batch size must be refused");
        assert!(
            error.contains(name) && error.contains(&format!("1..={MAX_BATCH_SIZE}")),
            "error must name the flag and range: {error}"
        );
    }
    params.write_batch_size = 1;
    params.read_batch_size = 2;
    params.read_mode = ReadMode::Lt(4);
    let error = validate_batch_config(&params)
        .expect_err("batched read with lt mode has no multi-key call");
    assert!(
        error.contains("read_mode") && error.contains("get"),
        "error must name the read mode requirement: {error}"
    );
    params.read_mode = ReadMode::Get;
    validate_batch_config(&params).expect("batched get is admitted");
}

#[test]
fn batch_key_generation_is_distinct_deterministic_and_in_range() {
    let upper_bound = 10_000u64;
    let mut first_rng = StdRng::seed_from_u64(0x5eed);
    let first = select_distinct_existing(&mut first_rng, upper_bound, 0.0, 16);
    let mut second_rng = StdRng::seed_from_u64(0x5eed);
    let second = select_distinct_existing(&mut second_rng, upper_bound, 0.0, 16);
    assert_eq!(first, second, "same seed must select the same positions");
    assert_eq!(first.len(), 16, "a batch must generate k positions");
    let unique: HashSet<u64> = first.iter().copied().collect();
    assert_eq!(unique.len(), 16, "batch positions must be distinct");
    assert!(
        first.iter().all(|&pos| pos < upper_bound),
        "every batch position must stay inside the single-write range"
    );

    let mut rng = StdRng::seed_from_u64(7);
    let clamped = select_distinct_existing(&mut rng, 5, 0.0, 16);
    assert_eq!(
        clamped.len(),
        5,
        "a smaller range yields all distinct positions"
    );
    assert_eq!(
        clamped.iter().copied().collect::<HashSet<_>>(),
        (0..5).collect::<HashSet<_>>(),
        "the clamped batch covers the existing range"
    );

    for zipf in [0.0, 1.0] {
        let mut single_rng = StdRng::seed_from_u64(99);
        let single = select_one_existing(&mut single_rng, 500, zipf);
        let mut batch_rng = StdRng::seed_from_u64(99);
        let batch = select_distinct_existing(&mut batch_rng, 500, zipf, 1);
        assert_eq!(
            batch,
            vec![single],
            "a one-key batch must use the same range rule as a single write"
        );
    }

    let mut zipf_rng = StdRng::seed_from_u64(0xabc);
    let zipf_positions = select_distinct_existing(&mut zipf_rng, 500, 1.0, 8);
    assert_eq!(zipf_positions.len(), 8, "zipf batch size");
    assert_eq!(
        zipf_positions.iter().copied().collect::<HashSet<_>>().len(),
        8,
        "zipf batch positions must be distinct"
    );
    assert!(
        zipf_positions.iter().all(|&pos| pos < 500),
        "zipf batch positions stay in range"
    );
    let mut zipf_rng_again = StdRng::seed_from_u64(0xabc);
    assert_eq!(
        zipf_positions,
        select_distinct_existing(&mut zipf_rng_again, 500, 1.0, 8),
        "zipf batch selection is deterministic"
    );

    assert_eq!(
        global_upper_bound(3, 4, 2),
        3 * 4 + 2 + 1,
        "the batch range must use the same global upper bound as a single write"
    );
}

#[test]
fn phase_report_records_batch_sizes_rates_and_native_label() {
    let occupancy = OccupancySummary {
        mean_frames_in_flight_per_owner: 1.5,
        max_frames_in_flight_per_owner: 4,
        engine_samples: 100,
        write_window: Some(8),
        write_window_bound: Some(8),
        leased_packed_page_deferrals: 7,
        leased_packed_page_deferral_ns: 1_250,
        leased_packed_page_overlap_waits: 3,
        leased_packed_page_overlap_wait_ns: 640,
        leased_write_ns: 9_000,
        leased_write_samples: 25,
        read_inline_fallback_drain: 1,
        read_inline_fallback_busy: 2,
        read_inline_fallback_ring: 3,
        read_inline_fallback_grant: 4,
        read_inline_fallback_credit: 5,
        read_inline_fallback_paused: 6,
        read_inline_fallback_coalesced: 7,
        read_inline_fallbacks: 28,
        live_inline_reap_contentions: 11,
        live_inline_reap_handoffs: 3,
    };
    let report = PhaseReport {
        phase: "mixed",
        calls: 500,
        keys: 8_000,
        elapsed_ns: 2_000_000_000,
        write_batch_size: 16,
        read_batch_size: 16,
        mean_latency_micros: 123.456,
        percentiles_micros: [10, 20, 30, 40, 50, 60],
        read_strategy: "native_sequential_get",
        occupancy: Some(&occupancy),
    };
    let line = report.raw_line();
    assert!(
        line.starts_with("RAW phase=mixed ops=500 elapsed_ns=2000000000 keys=8000 "),
        "the legacy RAW prefix must stay first: {line}"
    );
    for field in [
        "write_batch_size=16",
        "read_batch_size=16",
        "calls_per_second=250.000",
        "keys_per_second=4000.000",
        "mean_latency_micros=123.456",
        "p50_micros=10",
        "p90_micros=20",
        "p99_micros=30",
        "p999_micros=40",
        "p9999_micros=50",
        "p99999_micros=60",
        "read_strategy=native_sequential_get",
        "leased_write_window=8",
        "leased_window_bound=8",
        "leased_window_frames_mean=1.500",
        "leased_window_frames_max=4",
        "leased_window_samples=100",
        "leased_packed_page_deferrals=7",
        "leased_packed_page_deferral_ns=1250",
        "leased_packed_page_overlap_waits=3",
        "leased_packed_page_overlap_wait_ns=640",
        "leased_write_ns=9000",
        "leased_write_samples=25",
        "read_inline_fallback_drain=1",
        "read_inline_fallback_busy=2",
        "read_inline_fallback_ring=3",
        "read_inline_fallback_grant=4",
        "read_inline_fallback_credit=5",
        "read_inline_fallback_paused=6",
        "read_inline_fallback_coalesced=7",
        "read_inline_fallbacks=28",
        "live_inline_reap_contentions=11",
        "live_inline_reap_handoffs=3",
    ] {
        assert!(line.contains(field), "missing {field} in {line}");
    }
    assert!(
        (report.keys_per_second() - report.calls_per_second() * 16.0).abs() < 1e-6,
        "uniform k keys/s must equal calls/s times k"
    );

    let native = PhaseReport {
        occupancy: None,
        phase: "mixed",
        ..report
    };
    let native_line = native.raw_line();
    assert!(
        !native_line.contains("leased_window_frames_mean"),
        "native rows must not claim distributed occupancy: {native_line}"
    );
    assert!(
        native_line.contains("read_strategy=native_sequential_get"),
        "native reads must be labelled native_sequential_get"
    );
}

struct CloseFixture {
    closed: Arc<AtomicBool>,
    failure: Option<String>,
}

impl Storage for CloseFixture {
    fn insert(&self, _key: Bytes, _value: Bytes) {}
    fn get(&self, _key: &[u8]) -> Option<Bytes> {
        None
    }
    fn get_lt(&self, _key: &[u8], _iterations: usize) -> Vec<Bytes> {
        Vec::new()
    }
    fn exists(&self, _key: &[u8]) -> bool {
        false
    }
    fn delete(&self, _key: Bytes) {}
    fn name(&self) -> &'static str {
        "close-fixture"
    }
    fn close(&mut self) -> Result<(), String> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn failure(&self) -> Option<String> {
        self.failure.clone()
    }
}

#[test]
fn frame_cap_refusal_closes_distributed_storage() {
    let closed = Arc::new(AtomicBool::new(false));
    let mut storage: Arc<dyn Storage> = Arc::new(CloseFixture {
        closed: Arc::clone(&closed),
        failure: None,
    });
    let mut report = Report::default();
    assert!(
        crate::close_distributed_storage(&mut storage, true, &mut report),
        "an exclusively owned distributed storage must close cleanly"
    );
    assert!(
        closed.load(Ordering::SeqCst),
        "the refusal path must invoke Storage::close"
    );
    assert!(
        report.lines.contains("DISTRIBUTED_CLOSE_OK"),
        "the close marker must be recorded: {}",
        report.lines
    );

    let mut native_report = Report::default();
    assert!(
        crate::close_distributed_storage(&mut storage, false, &mut native_report),
        "non-distributed backends need no close"
    );
    assert!(
        !native_report.lines.contains("DISTRIBUTED_CLOSE"),
        "native close path must not print distributed markers"
    );

    let shared: Arc<dyn Storage> = Arc::new(CloseFixture {
        closed: Arc::new(AtomicBool::new(false)),
        failure: None,
    });
    let keep = Arc::clone(&shared);
    let mut shared_storage = shared;
    let mut shared_report = Report::default();
    assert!(
        !crate::close_distributed_storage(&mut shared_storage, true, &mut shared_report),
        "a still-shared handle cannot be closed and must report failure"
    );
    assert!(
        shared_report
            .lines
            .contains("DISTRIBUTED_CLOSE_FAILED: storage handle still shared"),
        "shared handle failure marker must be recorded"
    );
    drop(keep);
}

#[test]
fn a_latched_operation_failure_still_closes_distributed_storage() {
    let closed = Arc::new(AtomicBool::new(false));
    let mut storage: Arc<dyn Storage> = Arc::new(CloseFixture {
        closed: Arc::clone(&closed),
        failure: Some("injected operation failure".to_owned()),
    });
    let failure = storage.failure();
    let mut report = Report::default();
    let result = crate::finalize_distributed_run(&mut storage, true, failure, &mut report);
    assert!(
        closed.load(Ordering::SeqCst),
        "close must run even when an operation latched a failure"
    );
    assert!(
        report.lines.contains("DISTRIBUTED_CLOSE_OK"),
        "the close marker must still be recorded: {}",
        report.lines
    );
    let message = result.expect_err("a latched failure must fail the run");
    assert!(
        message.contains("injected operation failure"),
        "the latched failure must be reported: {message}"
    );
}

#[test]
fn frame_cap_and_max_batch_sizes_match_owner_geometry() {
    let effective = default_effective_limits();
    let limits =
        FrameLimits::from_effective_configuration(&effective).expect("parse default owner limits");
    assert_eq!(
        limits.max_frame_bytes,
        4 * 1024 * 1024,
        "the frame cap is the 4 KiB-rounded group bound"
    );
    assert_eq!(limits.group_max_encoded_bytes, 4 * 1024 * 1024 - 8);
    assert_eq!(limits.batch_max_encoded_bytes, 3 * 1024 * 1024);
    assert_eq!(limits.batch_max_operations, 32);
    assert_eq!(
        frame_cap_bytes(4 * 1024 * 1024 - 8),
        4 * 1024 * 1024,
        "frame cap formula"
    );
    assert_eq!(
        batch_encoded_bytes(64, 32, 16 * 1024),
        96 + 64 * (12 + 32 + 16 * 1024),
        "batch byte formula matches codec header and member lengths"
    );
    assert_eq!(
        group_encoded_bytes(1_051_488),
        1_051_512,
        "group byte formula aligns the batch frame to 8 bytes"
    );

    for (value_size, frame_max_k, effective_max_k) in
        [(1024, 256, 32), (4096, 256, 32), (16 * 1024, 255, 32)]
    {
        assert_eq!(
            frame_max_write_batch_size(&limits, 32, value_size),
            frame_max_k,
            "frame/group k for {value_size}-byte values"
        );
        assert_eq!(
            max_write_batch_size(&limits, 32, value_size),
            effective_max_k,
            "effective k under default batch limits for {value_size}-byte values"
        );
        assert!(
            check_write_batch(&limits, frame_max_k.min(32), 32, value_size).is_ok(),
            "k within all limits must be admitted"
        );
    }
    assert_eq!(
        max_write_batch_size(&limits, 32, 16 * 1024),
        32,
        "the default owner max_operations bounds k to 32"
    );

    let mut raised_ops = effective.clone();
    raised_ops["owner_limits"]["batch_max_operations"] = serde_json::json!(256);
    let raised = FrameLimits::from_effective_configuration(&raised_ops).expect("parse raised ops");
    assert_eq!(
        max_write_batch_size(&raised, 32, 16 * 1024),
        191,
        "16 KiB is bounded by the 3 MiB batch byte limit"
    );
    assert_eq!(
        max_write_batch_size(&raised, 32, 4 * 1024),
        256,
        "4 KiB reaches the CLI cap with raised max_operations"
    );
    assert!(
        check_write_batch(&raised, 191, 32, 16 * 1024).is_ok(),
        "k=191 16 KiB fits"
    );
    let error = check_write_batch(&raised, 192, 32, 16 * 1024)
        .expect_err("k=192 16 KiB exceeds the batch byte limit");
    assert!(
        error.contains("batch max_encoded_bytes") && error.contains("max_write_batch_size=191"),
        "the refusal must name the failed batch bound and largest k: {error}"
    );

    let mut raised_bytes = raised_ops.clone();
    raised_bytes["owner_limits"]["batch_max_encoded_bytes"] = serde_json::json!(8 * 1024 * 1024);
    let frame_limited =
        FrameLimits::from_effective_configuration(&raised_bytes).expect("parse raised bytes");
    assert!(
        check_write_batch(&frame_limited, 255, 32, 16 * 1024).is_ok(),
        "k=255 16 KiB fits the group/frame cap"
    );
    let error = check_write_batch(&frame_limited, 256, 32, 16 * 1024)
        .expect_err("k=256 16 KiB exceeds the owner frame cap");
    assert!(
        error.contains("owner frame cap")
            && error.contains("max_frame_bytes=4194304")
            && error.contains("value_size=16384")
            && error.contains("max_write_batch_size=255"),
        "the refusal must name the frame cap, value size and bound: {error}"
    );

    assert!(
        FrameLimits::from_effective_configuration(&serde_json::json!({})).is_err(),
        "an effective configuration without owner_limits must be refused"
    );
}
