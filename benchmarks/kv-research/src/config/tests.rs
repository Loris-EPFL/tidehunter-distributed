#[test]
fn client_shards_auto_size_and_are_bounded_by_callers() {
    let valid = config();
    let mut value = serde_json::to_value(&valid).unwrap();
    value["execution"]
        .as_object_mut()
        .unwrap()
        .remove("client_shards");
    let decoded: RunConfig = serde_json::from_value(value).unwrap();
    assert_eq!(decoded.execution.client_shards, None);
    assert_eq!(
        decoded.execution.effective_client_shards(),
        decoded
            .execution
            .concurrency
            .min(tidehunter::parallelism::available())
    );
    decoded.validate().unwrap();
    for clients in [0, 3] {
        let mut invalid = valid.clone();
        invalid.execution.client_shards = Some(clients);
        assert!(
            invalid
                .validate()
                .unwrap_err()
                .to_string()
                .contains("client_shards")
        );
    }
    let mut sharded = valid;
    sharded.execution.client_shards = Some(2);
    assert_eq!(sharded.execution.effective_client_shards(), 2);
    sharded.validate().unwrap();
    sharded.execution.mode = ExecutionMode::Interference;
    assert!(
        sharded
            .validate()
            .unwrap_err()
            .to_string()
            .contains("client_shards=1")
    );
    sharded.execution.client_shards = None;
    assert_eq!(sharded.execution.effective_client_shards(), 1);
    sharded.execution.client_shards = Some(1);
    assert_eq!(sharded.execution.effective_client_shards(), 1);
}

#[test]
fn measurement_seconds_bounds_closed_and_open_loop_phases() {
    let mut valid = config();
    valid.phases.measurement_seconds = 10;
    valid.limits.max_operations = 1000;
    valid.validate().unwrap();
    let mut open = valid.clone();
    open.execution.mode = ExecutionMode::OpenLoop;
    open.execution.offered_ops_per_second = Some(1000.0);
    open.phases.measurement_operations = 10_001;
    open.limits.max_operations = 20_000;
    open.validate().unwrap();
    let mut short_ceiling = open.clone();
    short_ceiling.phases.measurement_operations = 10_000;
    assert!(
        short_ceiling
            .validate()
            .unwrap_err()
            .to_string()
            .contains("measurement_operations"),
        "an open-loop ceiling must cover every call its window offers"
    );
    let mut beyond_deadline = valid.clone();
    beyond_deadline.phases.measurement_seconds = beyond_deadline.limits.deadline_seconds;
    assert!(
        beyond_deadline
            .validate()
            .unwrap_err()
            .to_string()
            .contains("measurement_seconds"),
        "the window must end before the run deadline"
    );
    let mut serialized = serde_json::to_value(config()).unwrap();
    assert!(
        serialized["phases"].get("measurement_seconds").is_none(),
        "a count-bound config stays byte-identical to an older one"
    );
    serialized["phases"]["measurement_seconds"] = serde_json::json!(10);
    let decoded: RunConfig = serde_json::from_value(serialized).unwrap();
    assert_eq!(decoded.phases.measurement_seconds, 10);
}

#[test]
fn warmup_seconds_is_time_bound_and_needs_a_ceiling() {
    let mut valid = config();
    valid.phases.warmup_seconds = 5;
    valid.validate().unwrap();
    let mut without_ceiling = valid.clone();
    without_ceiling.phases.warmup_operations = 0;
    assert!(
        without_ceiling
            .validate()
            .unwrap_err()
            .to_string()
            .contains("warmup_seconds"),
        "a warm-up window without an operation ceiling must be refused"
    );
    let mut open = valid.clone();
    open.execution.mode = ExecutionMode::OpenLoop;
    open.execution.offered_ops_per_second = Some(10.0);
    open.limits.max_operations = 1000;
    open.phases.warmup_operations = 50;
    assert!(
        open.validate()
            .unwrap_err()
            .to_string()
            .contains("warmup_operations"),
        "an open-loop warm-up ceiling must cover every call its window offers"
    );
    open.phases.warmup_operations = 51;
    open.validate().unwrap();
    let serialized = serde_json::to_value(config()).unwrap();
    assert!(
        serialized["phases"].get("warmup_seconds").is_none(),
        "a count-bound warm-up stays byte-identical to an older one"
    );
    let decoded: RunConfig = serde_json::from_value(serialized).unwrap();
    assert_eq!(decoded.phases.warmup_seconds, 0);
}

use super::*;

fn config() -> RunConfig {
    RunConfig {
        schema_version: 1,
        case_id: None,
        interference: None,
        backend: BackendSpec {
            kind: "native".to_owned(),
            options: serde_json::json!({}),
        },
        seed: 1,
        namespace: Some("test".to_owned()),
        key_namespace_hex: None,
        dataset: DatasetConfig {
            keys: 100,
            value_size: 256,
            entropy: 1.0,
        },
        workload: WorkloadConfig {
            kind: SyntheticKind::Synthetic,
            distribution: KeyDistribution::Uniform,
            mix: OperationMix {
                read: 1,
                ..OperationMix::default()
            },
            batch_size: 32,
            group: None,
            key_range: None,
            put_key_policy: PutKeyPolicy::Overwrite,
            oracle_presence: OraclePresence::Strict,
            capacity_step: None,
        },
        execution: ExecutionConfig {
            mode: ExecutionMode::ClosedLoop,
            concurrency: 2,
            client_shards: Some(1),
            queue_capacity: 4,
            request_timeout_ms: 1000,
            offered_ops_per_second: None,
            caller_dispatch: false,
            generator_stream: 0,
            paced_ops_per_second: None,
        },
        phases: PhaseConfig {
            preload_batch: None,
            key_range: None,
            cell_gate_stdio: false,
            preload: true,
            verify_existing_dataset: false,
            reopen_unverified: false,
            evict_mapped_wal_before_measurement: false,
            warmup_operations: 1,
            warmup_seconds: 0,
            warmup_key_sweep: false,
            measurement_key_sweep: false,
            aging_operations: 0,
            measurement_operations: 2,
            measurement_seconds: 0,
            cells: Vec::new(),
            relocation: RelocationPhase::Enabled(false),
        },
        qualification_only: false,
        source_revision: None,
        measurement_gate: None,
        measurement_completion_gate: None,
        diagnostics: DiagnosticsConfig::default(),
        limits: LimitsConfig {
            max_keys: 100,
            max_bytes: 25_600,
            max_operations: 103,
            deadline_seconds: 60,
            shutdown_grace_seconds: 5,
        },
        raw_samples: true,
    }
}

#[test]
fn cells_validate_each_cell_and_budget_every_cells_calls() {
    let cell = |name: &str, concurrency| CellConfig {
        name: name.to_owned(),
        concurrency,
        seconds: 1,
        mix: OperationMix {
            get_many: 1,
            ..OperationMix::default()
        },
        batch_size: Some(4),
        group: None,
        distribution: None,
        offered_ops_per_second: None,
        key_range: None,
    };
    let mut two = config();
    two.phases.cells = vec![cell("batch-c2", 2), cell("batch-c4", 4)];
    // 1 warm-up + 100 prepared keys + 2 calls for each of the two cells.
    two.limits.max_operations = 105;
    two.validate().unwrap();
    let one = two.cell_config(&two.phases.cells[1]);
    assert_eq!((one.execution.concurrency, one.workload.batch_size), (4, 4));
    assert!(one.phases.cells.is_empty());

    let mut short = two.clone();
    short.limits.max_operations = 104;
    assert!(short.validate().is_err(), "every cell's calls are budgeted");
    let mut twice = two.clone();
    twice.phases.cells[1].name = "batch-c2".to_owned();
    assert!(twice.validate().is_err(), "cell names are distinct");
    let mut over = two.clone();
    over.phases.cells[1].concurrency = 5;
    assert!(over.validate().is_err(), "callers stay within the queue");
    let mut unprepared = two;
    unprepared.phases.preload = false;
    assert!(
        unprepared.validate().is_err(),
        "cells need a prepared dataset"
    );
}

#[test]
fn a_cell_with_a_rate_is_paced_with_a_caller_per_shard_and_only_it() {
    let mut run = config();
    run.execution.queue_capacity = 64;
    run.execution.concurrency = 64;
    run.execution.client_shards = Some(16);
    run.execution.caller_dispatch = true;
    run.phases.warmup_operations = 0;
    run.phases.measurement_operations = 1_000_000;
    run.limits.max_operations = 10_000_000;
    let closed = CellConfig {
        name: "closed".to_owned(),
        concurrency: 64,
        seconds: 1,
        mix: OperationMix {
            read: 1,
            ..OperationMix::default()
        },
        batch_size: None,
        group: None,
        distribution: None,
        offered_ops_per_second: None,
        key_range: None,
    };
    let offered = CellConfig {
        name: "offered".to_owned(),
        distribution: Some(KeyDistribution::Zipf { exponent: 0.99 }),
        offered_ops_per_second: Some(500.0),
        ..closed.clone()
    };
    run.phases.cells = vec![closed.clone(), offered.clone()];
    run.validate().unwrap();

    let one = run.cell_config(&closed);
    assert_eq!(one.execution.paced_ops_per_second, None);
    assert_eq!(one.execution.client_shards, Some(16));
    assert!(matches!(
        one.workload.distribution,
        KeyDistribution::Uniform
    ));

    let one = run.cell_config(&offered);
    assert_eq!(one.execution.mode, ExecutionMode::ClosedLoop);
    assert_eq!(one.execution.paced_ops_per_second, Some(500.0));
    assert!(one.execution.caller_dispatch);
    assert_eq!(one.execution.client_shards, Some(64));
    assert!(matches!(
        one.workload.distribution,
        KeyDistribution::Zipf { .. }
    ));
}

#[test]
fn an_unverified_reopen_runs_write_cells_only() {
    let cell = |mix| CellConfig {
        name: "cell".to_owned(),
        concurrency: 2,
        seconds: 1,
        mix,
        batch_size: Some(4),
        group: None,
        distribution: None,
        offered_ops_per_second: None,
        key_range: None,
    };
    let writes = OperationMix {
        read: 0,
        put_batch: 1,
        ..OperationMix::default()
    };
    let read = OperationMix {
        read: 1,
        put_batch: 0,
        ..OperationMix::default()
    };
    let mut reopened = config();
    reopened.phases.preload = false;
    reopened.phases.reopen_unverified = true;
    reopened.phases.cells = vec![cell(writes.clone())];
    reopened.validate().unwrap();

    let mut reads = reopened.clone();
    reads.phases.cells = vec![cell(read)];
    assert!(reads.validate().is_err(), "nothing checked what it reads");
    let mut twice = reopened;
    twice.phases.preload = true;
    assert!(twice.validate().is_err(), "a fill is not a reopen");
}

#[test]
fn a_cell_draws_only_its_key_range_and_without_one_the_same_keys_as_before() {
    let draw = |range| {
        let mut generator = crate::workload::WorkloadGenerator::new(
            7,
            256,
            OperationMix {
                read: 1,
                get_many: 1,
                ..OperationMix::default()
            },
            4,
            KeyDistribution::Uniform,
            PutKeyPolicy::Overwrite,
            std::sync::Arc::default(),
        )
        .with_group(Some(64))
        .with_key_range(range);
        (0..200)
            .flat_map(|_| generator.next_item().unwrap().keys)
            .collect::<Vec<_>>()
    };
    let half = draw(Some([128, 256]));
    assert!(half.iter().all(|key| (128..256).contains(key)));
    assert_eq!(draw(None), draw(Some([0, 256])));
    assert!(draw(None).iter().any(|key| *key < 128));
}

#[test]
fn oracle_presence_defaults_to_strict_and_keeps_the_serialized_config_unchanged() {
    let strict = config();
    let serialized = serde_json::to_value(&strict).unwrap();
    assert!(
        serialized["workload"].get("oracle_presence").is_none(),
        "a strict workload must not add the presence field: {serialized}"
    );
    let decoded: RunConfig = serde_json::from_value(serialized.clone()).unwrap();
    assert_eq!(
        decoded.workload.oracle_presence,
        OraclePresence::Strict,
        "an absent field must decode as strict"
    );
    assert_eq!(
        serde_json::to_value(&decoded).unwrap(),
        serialized,
        "a strict config must be a serialization fixed point"
    );
    assert!(decoded.validate().is_ok());

    let example: RunConfig = serde_json::from_str(include_str!("../../example.json")).unwrap();
    assert_eq!(example.workload.oracle_presence, OraclePresence::Strict);

    let mut legacy = strict;
    legacy.workload.mix.delete = 1;
    legacy.workload.oracle_presence = OraclePresence::Legacy;
    let serialized = serde_json::to_value(&legacy).unwrap();
    assert_eq!(serialized["workload"]["oracle_presence"], "legacy");
    let decoded: RunConfig = serde_json::from_value(serialized).unwrap();
    assert_eq!(decoded.workload.oracle_presence, OraclePresence::Legacy);
    assert!(decoded.validate().is_ok());

    let mut unknown = serde_json::to_value(config()).unwrap();
    unknown["workload"]["oracle_presence"] = serde_json::json!("bogus");
    assert!(
        serde_json::from_value::<RunConfig>(unknown).is_err(),
        "an unknown presence rule must be rejected"
    );
}

#[test]
fn capacity_step_is_an_explicit_optional_workload_field() {
    let strict = config();
    let serialized = serde_json::to_value(&strict).unwrap();
    assert!(
        serialized["workload"].get("capacity_step").is_none(),
        "a non-ladder config must not carry the field"
    );
    let mut ladder = serialized;
    ladder["workload"]["capacity_step"] = serde_json::json!({"operation": "read"});
    let decoded: RunConfig = serde_json::from_value(ladder.clone()).unwrap();
    assert_eq!(
        decoded.workload.capacity_step,
        Some(crate::config::CapacityStep {
            operation: crate::config::CapacityOperation::Read,
        })
    );
    assert!(decoded.validate().is_ok());
    ladder["workload"]["capacity_step"] = serde_json::json!({"operation": "scan"});
    assert!(
        serde_json::from_value::<RunConfig>(ladder).is_err(),
        "an unknown capacity operation must be rejected"
    );
}

#[test]
fn legacy_oracle_presence_requires_a_delete_in_the_mix() {
    let mut config = config();
    config.workload.oracle_presence = OraclePresence::Legacy;
    let error = config.validate().unwrap_err().to_string();
    assert!(
        error.contains("workload.oracle_presence"),
        "the error must name the field: {error}"
    );
    config.workload.mix.delete = 1;
    assert!(config.validate().is_ok());
    config.workload.mix.delete = 0;
    config.workload.oracle_presence = OraclePresence::Strict;
    assert!(config.validate().is_ok());
}

#[test]
fn put_key_policy_defaults_to_overwrite_and_rejects_unknown_values() {
    let mut json = serde_json::to_value(config()).unwrap();
    json["workload"]
        .as_object_mut()
        .unwrap()
        .remove("put_key_policy");
    let c: RunConfig = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(c.workload.put_key_policy, PutKeyPolicy::Overwrite);
    assert!(c.validate().is_ok());
    for policy in ["overwrite", "new"] {
        json["workload"]["put_key_policy"] = serde_json::json!(policy);
        let c: RunConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(c).unwrap()["workload"]["put_key_policy"],
            policy
        );
    }
    json["workload"]["put_key_policy"] = serde_json::json!("insert");
    assert!(serde_json::from_value::<RunConfig>(json).is_err());
}

#[test]
fn new_put_keys_require_a_put_only_mix_without_measurement_sweep_or_interference() {
    for (put, put_batch) in [(1, 0), (0, 1), (1, 1)] {
        let mut c = config();
        c.workload.put_key_policy = PutKeyPolicy::New;
        c.workload.mix = OperationMix {
            put,
            put_batch,
            ..OperationMix::default()
        };
        assert!(c.validate().is_ok());
        for field in ["read", "get_many", "missing_read", "delete"] {
            let mut json = serde_json::to_value(&c).unwrap();
            json["workload"]["mix"][field] = serde_json::json!(1);
            let bad: RunConfig = serde_json::from_value(json).unwrap();
            assert!(
                bad.validate()
                    .unwrap_err()
                    .to_string()
                    .contains("put_key_policy")
            );
        }
        c.phases.measurement_key_sweep = true;
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("measurement_key_sweep")
        );
    }
    let mut c = config();
    c.workload.put_key_policy = PutKeyPolicy::New;
    assert!(c.validate().is_err());
    c.workload.mix = OperationMix::default();
    assert!(c.validate().is_err());
    let mut c = interference_config();
    c.workload.put_key_policy = PutKeyPolicy::New;
    assert!(
        c.validate()
            .unwrap_err()
            .to_string()
            .contains("interference")
    );
}

#[test]
fn explicit_high_concurrency_capacity_preserves_existing_bounds() {
    for concurrency in [64, 256] {
        let mut c = config();
        c.execution.concurrency = concurrency;
        c.execution.queue_capacity = concurrency;
        assert!(c.validate().is_ok());
        c.execution.queue_capacity = concurrency - 1;
        assert!(c.validate().is_err());
        c.execution.queue_capacity = 65_537;
        assert!(c.validate().is_err());
        c.execution.queue_capacity = 65_536;
        assert!(c.validate().is_ok());
    }
}

fn interference_config() -> RunConfig {
    let mut c = config();
    c.case_id = Some("interference-test".into());
    c.execution.mode = ExecutionMode::Interference;
    c.execution.queue_capacity = 18;
    c.phases.warmup_operations = 0;
    c.phases.measurement_operations = 30_000;
    c.limits.max_operations = 40_000;
    c.limits.max_bytes = 20_000_000;
    c.interference = Some(InterferenceConfig {
        read_offered_per_second: 1000,
        read_queue_capacity: 4096,
        put_concurrency: 16,
        duration_seconds: 20,
        key_policy: InterferenceKeyPolicy::DisjointReadPut,
    });
    c
}

#[test]
fn interference_requires_explicit_consistent_bounded_settings() {
    let c = interference_config();
    assert!(c.validate().is_ok());
    let mut bad = c.clone();
    bad.interference = None;
    assert!(bad.validate().is_err());
    let mut bad = c.clone();
    bad.execution.mode = ExecutionMode::ClosedLoop;
    assert!(bad.validate().is_err());
    for field in [
        "read_offered_per_second",
        "read_queue_capacity",
        "put_concurrency",
        "duration_seconds",
    ] {
        let mut json = serde_json::to_value(&c).unwrap();
        json["interference"][field] = serde_json::json!(0);
        let bad: RunConfig = serde_json::from_value(json).unwrap();
        assert!(bad.validate().is_err(), "{field}");
    }
    for mutate in [
        |c: &mut RunConfig| c.execution.queue_capacity = 17,
        |c: &mut RunConfig| c.execution.queue_capacity = 65_537,
        |c: &mut RunConfig| c.interference.as_mut().unwrap().read_queue_capacity = 1,
        |c: &mut RunConfig| c.interference.as_mut().unwrap().read_queue_capacity = 65_537,
        |c: &mut RunConfig| c.interference.as_mut().unwrap().put_concurrency = usize::MAX,
        |c: &mut RunConfig| c.interference.as_mut().unwrap().read_offered_per_second = u64::MAX,
        |c: &mut RunConfig| c.interference.as_mut().unwrap().duration_seconds = 60,
        |c: &mut RunConfig| c.phases.measurement_operations = 20_000,
        |c: &mut RunConfig| c.limits.max_bytes = 25_600,
        |c: &mut RunConfig| c.phases.warmup_operations = 1,
        |c: &mut RunConfig| c.phases.preload = false,
        |c: &mut RunConfig| c.workload.mix.put = 1,
        |c: &mut RunConfig| c.execution.offered_ops_per_second = Some(1000.0),
        |c: &mut RunConfig| c.case_id = Some("../bad".into()),
    ] {
        let mut bad = c.clone();
        mutate(&mut bad);
        assert!(bad.validate().is_err());
    }
}

#[test]
fn interference_serde_rejects_missing_unknown_and_noninteger_fields() {
    let c = serde_json::to_value(interference_config()).unwrap();
    for field in [
        "read_offered_per_second",
        "read_queue_capacity",
        "put_concurrency",
        "duration_seconds",
        "key_policy",
    ] {
        let mut bad = c.clone();
        bad["interference"].as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<RunConfig>(bad).is_err());
    }
    for value in [
        serde_json::json!(true),
        serde_json::json!(1.5),
        serde_json::json!(-1),
    ] {
        let mut bad = c.clone();
        bad["interference"]["read_queue_capacity"] = value;
        assert!(serde_json::from_value::<RunConfig>(bad).is_err());
    }
    let mut bad = c.clone();
    bad["interference"]["extra"] = serde_json::json!(1);
    assert!(serde_json::from_value::<RunConfig>(bad).is_err());
    let mut bad = c;
    bad["interference"]["key_policy"] = serde_json::json!("shared");
    assert!(serde_json::from_value::<RunConfig>(bad).is_err());
}

#[test]
fn accepts_bounded_valid_configuration_and_counts_preload_operations() {
    assert!(config().validate().is_ok());
    let mut too_few = config();
    too_few.limits.max_operations = 102;
    assert!(too_few.validate().is_err());
}

#[test]
fn mapped_wal_eviction_is_opt_in_and_rejects_unsupported_backends() {
    let mut c = config();
    c.phases.evict_mapped_wal_before_measurement = true;
    c.backend.kind = "valkey_tcp".into();
    assert!(c.validate().is_err());
    c.backend.kind = "native".into();
    assert_eq!(
        c.validate().is_ok(),
        cfg!(all(target_os = "linux", feature = "test-utils"))
    );
    c.qualification_only = true;
    assert!(c.validate().is_err());
}

#[test]
fn warmup_sweep_rejects_partial_or_mutating_working_sets() {
    let mut config = config();
    config.phases.warmup_key_sweep = true;
    assert!(config.validate().is_err());
    config.phases.warmup_operations = config.dataset.keys;
    config.limits.max_operations = 1000;
    assert!(config.validate().is_ok());
    config.workload.mix.put = 1;
    assert!(config.validate().is_err());
    config.workload.mix.put = 0;
    config.phases.preload = false;
    assert!(config.validate().is_err());
    config.phases.preload = true;
    config.workload.mix.read = 0;
    config.workload.mix.get_many = 1;
    config.phases.warmup_operations = config.dataset.keys.div_ceil(32);
    assert!(config.validate().is_ok());
    config.phases.warmup_operations -= 1;
    assert!(config.validate().is_err());
}

#[test]
fn measurement_sweep_rejects_wrap_mutation_and_nonclosed_loop() {
    let mut config = config();
    config.phases.measurement_key_sweep = true;
    assert!(config.validate().is_ok());
    config.phases.measurement_operations = config.dataset.keys + 1;
    config.limits.max_operations = 1000;
    assert!(config.validate().is_err());
    config.phases.measurement_operations = 2;
    config.workload.mix.get_many = 1;
    config.workload.batch_size = 64;
    assert!(config.validate().is_err());
    config.workload.batch_size = 32;
    assert!(config.validate().is_ok());
    config.workload.mix.put = 1;
    assert!(config.validate().is_err());
    config.workload.mix.put = 0;
    config.phases.preload = false;
    assert!(config.validate().is_err());
    config.phases.preload = true;
    config.execution.mode = ExecutionMode::OpenLoop;
    assert!(config.validate().is_err());
}

#[test]
fn reused_key_namespace_requires_full_preload_and_exact_hex_identity() {
    let mut reused = config();
    reused.key_namespace_hex = Some("00112233445566778899aabbccddeeff".to_owned());
    assert!(reused.validate().is_ok());
    reused.phases.preload = false;
    assert!(reused.validate().is_err());
    reused.phases.preload = true;
    for malformed in [
        "0",
        "00112233445566778899aabbccddeeff00",
        "00112233445566778899AABBCCDDEEFF",
    ] {
        reused.key_namespace_hex = Some(malformed.to_owned());
        assert!(reused.validate().is_err());
    }
}

#[test]
fn rejects_unbounded_or_invalid_execution_shapes() {
    let mut invalid = config();
    invalid.execution.queue_capacity = 1;
    assert!(invalid.validate().is_err());
    invalid = config();
    invalid.execution.request_timeout_ms = 0;
    assert!(invalid.validate().is_err());
    invalid = config();
    invalid.dataset.entropy = f64::NAN;
    assert!(invalid.validate().is_err());
}

#[test]
fn open_loop_requires_finite_bounded_arrival_rate() {
    let mut config = config();
    config.execution.mode = ExecutionMode::OpenLoop;
    config.execution.offered_ops_per_second = Some(100.0);
    assert!(config.validate().is_ok());
    config.execution.offered_ops_per_second = Some(f64::INFINITY);
    assert!(config.validate().is_err());
}

#[test]
fn tidehunter_durability_tier_defaults_to_native_and_rejects_other_values() {
    let mut c = config();
    assert_eq!(c.durability_tier().unwrap(), None);
    c.backend.kind = "tidehunter".to_owned();
    c.backend.options = serde_json::json!({});
    assert_eq!(c.durability_tier().unwrap(), Some(DurabilityTier::Native));
    for bad in [
        serde_json::json!("synchronous"),
        serde_json::json!("sync"),
        serde_json::json!(1),
    ] {
        c.backend.options = serde_json::json!({"durability_tier": bad});
        assert!(c.validate().is_err());
    }
}

#[test]
fn removed_visibility_and_recovery_keys_are_refused() {
    let mut c = config();
    c.backend.kind = "tidehunter".to_owned();
    for (key, options) in [
        (
            "visibility",
            serde_json::json!({"visibility": "global_prefix"}),
        ),
        (
            "visibility",
            serde_json::json!({"external_remote_config": {"visibility": "native"}}),
        ),
        ("recovery", serde_json::json!({"recovery": "native"})),
        (
            "recovery",
            serde_json::json!({"external_remote_config": {"recovery": "committed_witness"}}),
        ),
    ] {
        c.backend.options = options;
        let error = c
            .validate()
            .expect_err("the removed mode key must be refused");
        assert!(
            error.to_string().contains(&format!(
                "backend.options.{key} was removed from the main line"
            )),
            "unexpected error: {error}"
        );
    }
}

#[test]
fn rejects_unknown_json_configuration_fields() {
    let decoded =
        serde_json::from_str::<BackendSpec>(r#"{"kind":"native","options":{},"secret":"x"}"#);
    assert!(decoded.is_err());
}
#[test]
fn admits_only_value_sizes_and_tidehunter_batch_limits_that_fit() {
    let mut config = config();
    for size in [64, 128, 512, 4096, 16_384, 65_536] {
        config.dataset.value_size = size;
        config.limits.max_bytes = config.dataset.keys * size as u64;
        assert!(config.validate().is_ok(), "value size {size}");
    }
    config.dataset.value_size = 2048;
    config.limits.max_bytes = config.dataset.keys * 2048;
    assert!(config.validate().is_err());

    config.backend.kind = "tidehunter".to_owned();
    config.backend.options = serde_json::json!({});
    config.dataset.value_size = 8192;
    config.limits.max_bytes = config.dataset.keys * 8192;
    config.workload.mix.put_batch = 1;
    config.workload.batch_size = 32;
    assert!(config.validate().is_ok());

    config.dataset.value_size = 65_536;
    config.limits.max_bytes = config.dataset.keys * 65_536;
    config.workload.mix.put_batch = 0;
    assert!(config.validate().is_ok());
    config.workload.mix.put_batch = 1;
    config.workload.batch_size = 32;
    assert!(config.validate().is_err());
    config.workload.batch_size = 4;
    assert!(config.validate().is_ok());
    config.backend.options = serde_json::json!({
        "external_remote_config": {
            "storage": {
                "batch_limits": {
                    "max_operations": 3,
                    "max_encoded_bytes": 320 * 1024
                }
            }
        }
    });
    assert!(config.validate().is_err());
    config.workload.batch_size = 1;
    config.backend.options["external_remote_config"]["storage"]["batch_limits"]["max_operations"] =
        serde_json::json!(1);
    assert!(config.validate().is_err());
}

#[test]
fn read_profile_is_bounded_and_requires_distributed_tidehunter() {
    let mut config = config();
    assert_eq!(config.diagnostics.read_profile_limit, 0);
    config.diagnostics.read_profile_limit = 1;
    assert!(config.validate().is_err());
    config.backend.kind = "tidehunter".to_owned();
    assert!(config.validate().is_ok());
    config.diagnostics.read_profile_limit = 65_536;
    assert!(config.validate().is_ok());
    config.diagnostics.read_profile_limit = 65_537;
    assert!(config.validate().is_err());
    assert_eq!(
        serde_json::from_str::<DiagnosticsConfig>(r#"{"write_profile_limit":0}"#)
            .unwrap()
            .read_profile_limit,
        0
    );
}

#[test]
fn write_timeline_requires_tidehunter_and_is_bounded_independently() {
    let mut config = config();
    assert_eq!(config.diagnostics.write_timeline_limit, 0);
    assert_eq!(config.diagnostics.write_timeline_sample_every, 1);
    assert_eq!(
        serde_json::from_str::<DiagnosticsConfig>("{}")
            .unwrap()
            .write_timeline_sample_every,
        1
    );
    config.diagnostics.write_timeline_sample_every = 0;
    assert!(config.validate().is_err());
    config.diagnostics.write_timeline_sample_every = 1;
    config.diagnostics.write_timeline_limit = 1;
    assert!(config.validate().is_err());
    config.backend.kind = "tidehunter".to_owned();
    assert!(config.validate().is_ok());
    config.diagnostics.write_timeline_limit = 65_536;
    assert!(config.validate().is_ok());
    config.diagnostics.write_timeline_limit = 65_537;
    assert!(config.validate().is_err());
    config.diagnostics.write_timeline_limit = 1;
    config.diagnostics.write_profile_limit = 1;
    assert!(config.validate().is_err());
    assert_eq!(
        serde_json::from_str::<DiagnosticsConfig>("{}")
            .unwrap()
            .write_timeline_limit,
        0
    );
}

#[test]
fn valkey_profile_requires_the_matched_client_and_bounded_records() {
    let mut config = config();
    config.diagnostics.valkey_profile_limit = 1;
    assert!(config.validate().is_err());
    config.backend.kind = "valkey_tcp".to_owned();
    assert!(config.validate().is_err());
    config.backend.options = serde_json::json!({"client": "libvalkey"});
    assert!(config.validate().is_ok());
    config.diagnostics.valkey_profile_limit = 65_536;
    assert!(config.validate().is_ok());
    config.diagnostics.valkey_profile_limit = 65_537;
    assert!(config.validate().is_err());
    config.backend.kind = "valkey_rdma".to_owned();
    config.diagnostics.valkey_profile_limit = 1;
    assert!(config.validate().is_ok());
}

#[test]
fn validates_optional_measurement_gate_paths_and_timeout() {
    let mut config = config();
    config.measurement_gate = Some(MeasurementGateConfig {
        ready_file: PathBuf::from("/tmp/kv-ready"),
        release_file: PathBuf::from("/tmp/kv-release"),
        timeout_seconds: 60,
    });
    assert!(config.validate().is_ok());
    config.measurement_completion_gate = config.measurement_gate.clone();
    assert!(config.validate().is_err());
    config
        .measurement_completion_gate
        .as_mut()
        .unwrap()
        .ready_file = PathBuf::from("/tmp/kv-completion-ready");
    config
        .measurement_completion_gate
        .as_mut()
        .unwrap()
        .release_file = PathBuf::from("/tmp/kv-completion-release");
    assert!(config.validate().is_ok());
    for gate in [
        config.measurement_gate.as_mut().unwrap(),
        config.measurement_completion_gate.as_mut().unwrap(),
    ] {
        gate.timeout_seconds = 240;
    }
    assert!(config.validate().is_ok());
    for completion in [false, true] {
        for invalid in [0, 301] {
            let gate = if completion {
                config.measurement_completion_gate.as_mut().unwrap()
            } else {
                config.measurement_gate.as_mut().unwrap()
            };
            gate.timeout_seconds = invalid;
            assert!(config.validate().is_err());
        }
        if completion {
            config
                .measurement_completion_gate
                .as_mut()
                .unwrap()
                .timeout_seconds = 240;
        } else {
            config.measurement_gate.as_mut().unwrap().timeout_seconds = 240;
        }
    }
    config
        .measurement_completion_gate
        .as_mut()
        .unwrap()
        .release_file = PathBuf::from("relative");
    assert!(config.validate().is_err());
    config
        .measurement_completion_gate
        .as_mut()
        .unwrap()
        .release_file = PathBuf::from("/tmp/kv-completion-release");
    config.diagnostics.write_profile_limit = 65_537;
    assert!(config.validate().is_err());
}

#[test]
fn relocation_phase_requires_a_completion_gate() {
    let mut config = config();
    config.phases.relocation = RelocationPhase::Enabled(true);
    assert!(config.validate().is_err());
    config.measurement_completion_gate = Some(MeasurementGateConfig {
        ready_file: PathBuf::from("/tmp/kv-completion-ready"),
        release_file: PathBuf::from("/tmp/kv-completion-release"),
        timeout_seconds: 240,
    });
    assert!(config.validate().is_ok());
}

#[test]
fn relocation_phase_accepts_a_bool_or_an_explicit_fuel_bound() {
    let off: RelocationPhase = serde_json::from_str("false").unwrap();
    assert!(!off.requested());
    assert_eq!(off.fuel(), None);
    assert_eq!(serde_json::to_string(&off).unwrap(), "false");

    let on: RelocationPhase = serde_json::from_str("true").unwrap();
    assert!(on.requested());
    assert_eq!(on.fuel(), Some(RelocationFuelConfig::default()));
    assert_eq!(serde_json::to_string(&on).unwrap(), "true");

    let tuned: RelocationPhase =
        serde_json::from_str(r#"{"puts_per_second":128,"max_seconds":30,"retry_seconds":5}"#)
            .unwrap();
    assert!(tuned.requested());
    assert_eq!(
        tuned.fuel(),
        Some(RelocationFuelConfig {
            puts_per_second: 128,
            max_seconds: 30,
            retry_seconds: 5,
        })
    );
    // Omitted fields take the documented defaults, not zero.
    let partial: RelocationPhase = serde_json::from_str(r#"{"puts_per_second":64}"#).unwrap();
    assert_eq!(
        partial.fuel(),
        Some(RelocationFuelConfig {
            puts_per_second: 64,
            max_seconds: 300,
            retry_seconds: 10,
        })
    );
}

#[test]
fn relocation_fuel_bounds_are_validated() {
    let mut config = config();
    config.measurement_completion_gate = Some(MeasurementGateConfig {
        ready_file: PathBuf::from("/tmp/kv-completion-ready"),
        release_file: PathBuf::from("/tmp/kv-completion-release"),
        timeout_seconds: 240,
    });
    for fuel in [
        RelocationFuelConfig {
            puts_per_second: 0,
            ..RelocationFuelConfig::default()
        },
        RelocationFuelConfig {
            puts_per_second: 4_097,
            ..RelocationFuelConfig::default()
        },
        RelocationFuelConfig {
            max_seconds: 0,
            ..RelocationFuelConfig::default()
        },
        RelocationFuelConfig {
            max_seconds: 601,
            ..RelocationFuelConfig::default()
        },
        RelocationFuelConfig {
            retry_seconds: 0,
            ..RelocationFuelConfig::default()
        },
        RelocationFuelConfig {
            retry_seconds: 601,
            ..RelocationFuelConfig::default()
        },
    ] {
        config.phases.relocation = RelocationPhase::Fuel(fuel);
        assert!(config.validate().is_err(), "{fuel:?} must be refused");
    }
    config.phases.relocation = RelocationPhase::Fuel(RelocationFuelConfig {
        puts_per_second: 4_096,
        max_seconds: 600,
        retry_seconds: 600,
    });
    assert!(config.validate().is_ok());
    config.phases.relocation = RelocationPhase::Fuel(RelocationFuelConfig {
        puts_per_second: 1,
        max_seconds: 1,
        retry_seconds: 1,
    });
    assert!(config.validate().is_ok());
}

#[test]
fn existing_dataset_verification_requires_read_only_owned_namespace() {
    let mut config = config();
    config.phases.preload = false;
    config.phases.verify_existing_dataset = true;
    assert!(config.validate().is_err());
    config.key_namespace_hex = Some("09090909090909090909090909090909".into());
    assert!(config.validate().is_ok());
    config.phases.preload = true;
    assert!(config.validate().is_err());
    config.phases.preload = false;
    config.phases.aging_operations = 1;
    assert!(config.validate().is_err());
    config.phases.aging_operations = 0;
    config.workload.mix.put = 1;
    assert!(config.validate().is_err());
    config.workload.mix.put = 0;
    config.limits.max_operations = 102;
    assert!(
        config.validate().is_err(),
        "existing-data checks consume the operation budget"
    );
}

#[test]
fn a_cell_may_write_the_dataset_that_was_verified_first() {
    let mut config = config();
    config.phases.preload = false;
    config.phases.verify_existing_dataset = true;
    config.key_namespace_hex = Some("09090909090909090909090909090909".into());
    config.phases.warmup_operations = 0;
    config.phases.cells = vec![CellConfig {
        name: "overwrite".to_owned(),
        concurrency: 1,
        seconds: 1,
        mix: OperationMix {
            put: 1,
            ..OperationMix::default()
        },
        batch_size: None,
        group: None,
        distribution: None,
        offered_ops_per_second: None,
        key_range: None,
    }];
    config.validate().unwrap();
    // The run's own mix still may not write.
    config.workload.mix.put = 1;
    assert!(config.validate().is_err());
}

/// Caller dispatch is opt-in per cell and only meaningful in closed loop; the
/// default keeps every earlier cell on the worker path.
#[test]
fn caller_dispatch_is_opt_in_closed_loop_only() {
    let mut config = config();
    assert!(
        !config.execution.caller_dispatch,
        "the absent field must default to the worker path"
    );
    config.validate().unwrap();
    config.execution.caller_dispatch = true;
    config.validate().unwrap();
    for mode in [ExecutionMode::OpenLoop, ExecutionMode::Interference] {
        let mut invalid = config.clone();
        invalid.execution.mode = mode;
        let error = invalid.validate().unwrap_err().to_string();
        assert!(
            error.contains("execution.caller_dispatch"),
            "{mode:?} must reject caller dispatch, got: {error}"
        );
    }
    let mut value = serde_json::to_value(config).unwrap();
    value["execution"]
        .as_object_mut()
        .unwrap()
        .remove("caller_dispatch");
    let decoded: RunConfig = serde_json::from_value(value.clone()).unwrap();
    assert!(
        !decoded.execution.caller_dispatch,
        "an absent field decodes as false"
    );
    value["execution"]["caller_dispatch"] = serde_json::json!(true);
    let decoded: RunConfig = serde_json::from_value(value).unwrap();
    assert!(
        decoded.execution.caller_dispatch,
        "an explicit field decodes as true"
    );
}
