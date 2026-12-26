use super::*;

#[tokio::test]
async fn native_read_width_parallel_get_preserves_order_and_label() {
    let guard = tempfile::TempDir::with_prefix("kv-research-native-parallel-").expect("test tree");
    let root = guard.path().to_path_buf();
    let options = serde_json::json!({
        "path": root,
        "durability": "page_cache",
        "native_read_width": 4
    });
    let registry = prometheus::Registry::new();
    let mut backend = open(&options, &registry).await.unwrap();
    backend.set_read_width(2).unwrap();
    let info = backend.info();
    assert_eq!(info.configuration["native_read_width"], 4);
    assert_eq!(info.configuration["native_get_many"], "native_parallel_get");
    assert!(info.get_many_strategy.starts_with("native_parallel_get:"));
    let keys: Vec<Bytes> = (0_u8..9)
        .map(|index| {
            let mut key = [0_u8; 32];
            key[0] = index;
            Bytes::from(key.to_vec())
        })
        .collect();
    for (position, key) in keys.iter().enumerate() {
        backend
            .put(
                key.clone(),
                Bytes::from(format!("value-{position}").into_bytes()),
            )
            .await
            .unwrap();
    }
    let values = backend.get_many(&keys).await.unwrap();
    assert_eq!(values.len(), keys.len());
    for (position, value) in values.iter().enumerate() {
        assert_eq!(
            value.as_deref(),
            Some(format!("value-{position}").as_bytes())
        );
    }
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn sampled_native_scalar_write_reports_real_append_and_index_stages() {
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-write-profile-").expect("test tree");
    let root = guard.path().to_path_buf();
    let backend = open(
        &serde_json::json!({"path": root.clone(), "durability": "page_cache"}),
        &prometheus::Registry::new(),
    )
    .await
    .unwrap();
    backend.arm_write_profile(1).unwrap();
    const KEY: [u8; 32] = [7; 32];
    backend
        .profiled_put(Bytes::from_static(&KEY), Bytes::from_static(b"value"))
        .await
        .unwrap();
    assert_eq!(backend.get(&KEY).await.unwrap().unwrap().as_ref(), b"value");
    let evidence = backend.finish_write_profile().await.unwrap();
    assert_eq!(evidence["selected_operations"], 1);
    assert!(evidence["stages"]["wal_append_ns"].as_u64().unwrap() > 0);
    assert!(evidence["stages"]["index_apply_ns"].as_u64().unwrap() > 0);
    assert_eq!(
        evidence["value_wal_persistence"]["status"],
        "not_applicable"
    );
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_barrier_profile_reports_inventory_and_layout() {
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-barrier-inventory-").expect("test tree");
    let root = guard.path().to_path_buf();
    let backend = open(
        &serde_json::json!({"path": root.clone(), "durability": "value_wal_barrier"}),
        &prometheus::Registry::new(),
    )
    .await
    .unwrap();
    backend.arm_write_profile(1).unwrap();
    const KEY: [u8; 32] = [8; 32];
    backend
        .profiled_put(Bytes::from_static(&KEY), Bytes::from_static(b"value"))
        .await
        .unwrap();
    let evidence = backend.finish_write_profile().await.unwrap();
    assert_eq!(evidence["value_wal_inventory"]["start"]["available"], true);
    assert_eq!(evidence["value_wal_inventory"]["end"]["available"], true);
    let persistence = &evidence["value_wal_persistence"];
    assert_eq!(persistence["profiled_barriers"], 1);
    assert_eq!(persistence["barrier_errors"], 0);
    assert_eq!(
        persistence["sampled_registered_files_min"],
        persistence["sampled_registered_files_max"]
    );
    assert_eq!(
        persistence["sampled_registered_files_min"],
        persistence["file_calls"]
    );
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn owner_matched_native_geometry_keeps_barrier_and_reads() {
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-owner-geometry-").expect("test tree");
    let root = guard.path().to_path_buf();
    let backend = open(
        &serde_json::json!({
            "path": root.clone(),
            "durability": "value_wal_barrier",
            "native_wal_geometry": "owner_matched"
        }),
        &prometheus::Registry::new(),
    )
    .await
    .unwrap();
    let info = backend.info();
    assert_eq!(info.configuration["native_wal_geometry"], "owner_matched");
    assert_eq!(info.configuration["value_wal_fragment_bytes"], 4_194_304);
    assert_eq!(
        info.configuration["value_wal_file_bytes"],
        1_073_741_824_u64
    );
    assert_eq!(info.configuration["durability"], "value_wal_barrier");
    backend.arm_write_profile(1).unwrap();
    const KEY: [u8; 32] = [9; 32];
    backend
        .profiled_put(Bytes::from_static(&KEY), Bytes::from(vec![3; 65_536]))
        .await
        .unwrap();
    assert_eq!(
        backend.get(&KEY).await.unwrap().unwrap().as_ref(),
        &[3; 65_536]
    );
    let evidence = backend.finish_write_profile().await.unwrap();
    assert_eq!(evidence["value_wal_persistence"]["profiled_barriers"], 1);
    assert_eq!(evidence["value_wal_persistence"]["barrier_errors"], 0);
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn reopening_native_with_mismatched_geometry_is_rejected() {
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-geometry-mismatch-").expect("test tree");
    let root = guard.path().to_path_buf();
    let registry = prometheus::Registry::new();
    let options = serde_json::json!({
        "path": root.clone(),
        "durability": "value_wal_barrier",
        "native_wal_geometry": "small"
    });
    let backend = open(&options, &registry).await.unwrap();
    const KEY: [u8; 32] = [10; 32];
    backend
        .put(Bytes::from_static(&KEY), Bytes::from_static(b"preserved"))
        .await
        .unwrap();
    backend.shutdown().await.unwrap();
    for geometry in ["large_files", "owner_matched", "native_default"] {
        let mismatch = serde_json::json!({
            "path": root.clone(), "native_wal_geometry": geometry
        });
        let error = open(&mismatch, &prometheus::Registry::new())
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("WAL geometry mismatch"));
    }
    let reopened = open(&options, &prometheus::Registry::new()).await.unwrap();
    assert_eq!(
        reopened.get(&KEY).await.unwrap().unwrap().as_ref(),
        b"preserved"
    );
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn large_files_native_geometry_keeps_barrier_and_reads() {
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-large-files-").expect("test tree");
    let root = guard.path().to_path_buf();
    let backend = open(
        &serde_json::json!({
            "path": root.clone(),
            "durability": "value_wal_barrier",
            "native_wal_geometry": "large_files"
        }),
        &prometheus::Registry::new(),
    )
    .await
    .unwrap();
    backend.arm_write_profile(1).unwrap();
    const KEY: [u8; 32] = [11; 32];
    backend
        .profiled_put(Bytes::from_static(&KEY), Bytes::from(vec![4; 65_536]))
        .await
        .unwrap();
    assert_eq!(
        backend.get(&KEY).await.unwrap().unwrap().as_ref(),
        &[4; 65_536]
    );
    let evidence = backend.finish_write_profile().await.unwrap();
    assert_eq!(evidence["value_wal_persistence"]["profiled_barriers"], 1);
    assert_eq!(evidence["value_wal_persistence"]["barrier_errors"], 0);
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_benchmark_rejects_nonempty_path_without_geometry_witness() {
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-unwitnessed-").expect("test tree");
    let root = guard.path().to_path_buf();
    std::fs::write(root.join("wal_0000000000000000"), b"existing").unwrap();
    let error = open(
        &serde_json::json!({"path": root.clone(), "native_wal_geometry": "large_files"}),
        &prometheus::Registry::new(),
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("no WAL geometry witness"));
    assert_eq!(
        std::fs::read(root.join("wal_0000000000000000")).unwrap(),
        b"existing"
    );
}

#[tokio::test]
async fn grouped_barrier_covers_concurrent_mutations_and_exports_metrics() {
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-group-barrier-").expect("test tree");
    let root = guard.path().to_path_buf();
    let options = serde_json::json!({
        "path": root,
        "durability": "value_wal_group_barrier",
        "native_wal_geometry": "small",
    });
    validate_options(&options).unwrap();
    let registry = prometheus::Registry::new();
    let backend = open(&options, &registry).await.unwrap();
    let info = backend.info();
    assert_eq!(info.configuration["durability"], "value_wal_group_barrier");
    assert_eq!(
        info.acknowledgement,
        "native write acknowledgement followed by a shared Value-WAL file persistence barrier that started after this operation returned"
    );
    assert_eq!(
        info.measurement_boundary,
        "foreground native Db operation on a dedicated benchmark worker, including a Value-WAL persistence barrier shared with concurrent callers"
    );
    let start = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for worker in 0..8_u32 {
            let backend = &backend;
            let start = &start;
            scope.spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                start.wait();
                runtime.block_on(async {
                    for offset in 0..64 {
                        let mut key = [0; 32];
                        key[..4].copy_from_slice(&(worker * 64 + offset).to_le_bytes());
                        backend
                            .put(Bytes::copy_from_slice(&key), Bytes::from_static(b"value"))
                            .await
                            .unwrap();
                    }
                });
            });
        }
    });
    for id in 0..512_u32 {
        let mut key = [0; 32];
        key[..4].copy_from_slice(&id.to_le_bytes());
        assert_eq!(backend.get(&key).await.unwrap().unwrap().as_ref(), b"value");
    }
    // Whole-case counters retain the unprofiled writes when profiling is armed.
    backend.arm_write_profile(2).unwrap();
    let key = Bytes::from_static(&[254; 32]);
    backend
        .profiled_put(key.clone(), Bytes::from_static(b"profiled"))
        .await
        .unwrap();
    backend.profiled_delete(key.clone()).await.unwrap();
    assert!(backend.get(&key).await.unwrap().is_none());
    backend
        .put_batch(&[(key.clone(), Bytes::from_static(b"batch"))])
        .await
        .unwrap();
    assert_eq!(backend.get(&key).await.unwrap().unwrap().as_ref(), b"batch");
    backend.delete(key.clone()).await.unwrap();
    assert!(backend.get(&key).await.unwrap().is_none());
    backend.put_batch(&[]).await.unwrap();
    let profile = backend.finish_write_profile().await.unwrap();
    assert_eq!(profile["selected_operations"], 2);
    assert!(profile["stages"]["wal_append_ns"].as_u64().unwrap() > 0);
    assert!(profile["stages"]["index_apply_ns"].as_u64().unwrap() > 0);
    let persistence = &profile["value_wal_persistence"];
    assert_eq!(persistence["status"], "grouped");
    assert_eq!(
        persistence["reason"],
        "concurrent callers share barrier runs; per-operation file and namespace calls are not attributable"
    );
    assert!(persistence.get("file_calls").is_none());
    let snapshot = backend.shards[0].group_barrier.snapshot();
    assert_eq!(snapshot.callers_covered, 516);
    assert!(snapshot.runs > 0 && snapshot.runs <= snapshot.callers_covered);
    assert!(snapshot.max_group_size > 0 && snapshot.max_group_size <= 8);
    assert_eq!(snapshot.errors, 0);
    assert_eq!(
        persistence["group_barrier"],
        serde_json::to_value(&snapshot).unwrap()
    );
    let metrics = registry.gather();
    let metric = |name: &str| {
        metrics
            .iter()
            .find(|family| family.name() == name)
            .unwrap()
            .get_metric()[0]
            .clone()
    };
    assert_eq!(
        metric("kv_research_native_group_barrier_runs_total")
            .get_counter()
            .value(),
        snapshot.runs as f64
    );
    assert_eq!(
        metric("kv_research_native_group_barrier_callers_total")
            .get_counter()
            .value(),
        516.0
    );
    assert_eq!(
        metric("kv_research_native_group_barrier_errors_total")
            .get_counter()
            .value(),
        0.0
    );
    let histogram = metric("kv_research_native_group_barrier_group_size")
        .get_histogram()
        .clone();
    assert_eq!(histogram.sample_count(), snapshot.runs);
    assert_eq!(histogram.sample_sum(), 516.0);
    assert_eq!(
        histogram
            .get_bucket()
            .iter()
            .map(|bucket| bucket.upper_bound())
            .collect::<Vec<_>>(),
        vec![1., 2., 3., 4., 6., 8., 12., 16., 24., 32., 64.]
    );
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn group_barrier_metric_registration_error_propagates_from_open() {
    let registry = prometheus::Registry::new();
    let _barrier = GroupBarrier::new(&registry).unwrap();
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-unused-path-").expect("test tree");
    let error = open(
        &serde_json::json!({
            "path": guard.path().join("database"),
            "durability": "value_wal_group_barrier"
        }),
        &registry,
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("Duplicate"));
}

/// A panicking test must not leave its fixture tree behind. Every fixture in
/// this crate holds a `TempDir`, whose `Drop` runs while the panic unwinds;
/// this contains that unwind so the property is observable in a passing test.
#[test]
fn fixture_tree_is_removed_when_a_test_panics() {
    let mut seen = std::path::PathBuf::new();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let guard = tempfile::TempDir::with_prefix("kv-research-panic-cleanup-").unwrap();
        seen = guard.path().to_path_buf();
        panic!("simulated test failure");
    }));
    assert!(outcome.is_err(), "the simulated failure must unwind");
    assert!(
        !seen.as_os_str().is_empty(),
        "the fixture tree must exist before the simulated panic"
    );
    assert!(
        !seen.exists(),
        "fixture tree {} must be removed when its test panics",
        seen.display()
    );
}

/// What the comparison claims for its write cells: passes on the client's
/// schedule move live values and free value WAL files, and every key still
/// reads its newest value.
#[tokio::test]
async fn relocation_passes_move_and_free_bytes_and_keep_every_value() {
    const KEYS: u32 = 2_000;
    const VALUE: usize = 64 * 1024;
    fn key(index: u32) -> Bytes {
        let mut key = [0_u8; 32];
        key[..4].copy_from_slice(&index.wrapping_mul(0x9E37_79B9).to_be_bytes());
        Bytes::copy_from_slice(&key)
    }
    fn value(index: u32, round: u8) -> Bytes {
        let mut value = vec![round; VALUE];
        value[..4].copy_from_slice(&index.to_be_bytes());
        Bytes::from(value)
    }
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-relocation-").expect("test tree");
    let start_file = guard.path().join("start");
    let options = serde_json::json!({
        "path": guard.path().join("database"),
        "native_wal_geometry": "small",
        "relocation": {"interval_seconds": 1, "start_file": start_file},
        "engine": {"mutexes": 16, "cells_per_mutex": 4, "flushers": 2, "max_dirty_keys": 64,
                   "snapshot_written_bytes": 8 * 1024 * 1024,
                   "snapshot_unload_threshold": 8 * 1024 * 1024},
    });
    let backend = open(&options, &prometheus::Registry::new()).await.unwrap();
    for index in 0..KEYS {
        backend.put(key(index), value(index, 1)).await.unwrap();
    }
    // Every second key is overwritten: the old files hold dead and live values.
    for index in (0..KEYS).step_by(2) {
        backend.put(key(index), value(index, 2)).await.unwrap();
    }
    let before = backend.cell_counters().expect("one database");
    assert_eq!(before["wal_retired_files"], 0);
    fs::write(&start_file, b"").unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    // A pass finds its end only behind a writer: the client's writers go on.
    let mut index = 0;
    let after = loop {
        let round = if index % 2 == 0 { 2 } else { 1 };
        backend.put(key(index), value(index, round)).await.unwrap();
        index = (index + 1) % KEYS;
        std::thread::sleep(std::time::Duration::from_millis(5));
        let counters = backend.cell_counters().expect("one database");
        if counters["relocation_written_bytes"].as_f64() > Some(0.0)
            && counters["wal_retired_files"].as_u64() > Some(0)
        {
            break counters;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "nothing moved and freed: {counters}"
        );
    };
    assert!(after["wal_retired_bytes"].as_u64() > Some(0), "{after}");
    for index in 0..KEYS {
        let round = if index % 2 == 0 { 2 } else { 1 };
        assert_eq!(
            backend.get(&key(index)).await.unwrap(),
            Some(value(index, round)),
            "key {index}"
        );
    }
    backend.shutdown().await.unwrap();
}

/// Snapshots are taken while the client writes (the engine looks once a
/// minute) and a clean close leaves nothing for the next open to replay.
#[tokio::test]
async fn snapshots_are_taken_while_open_and_a_reopen_replays_nothing() {
    const KEYS: u64 = 2_000;
    let guard = tempfile::TempDir::with_prefix("kv-research-native-snapshot-").expect("test tree");
    let control_region = guard.path().join("database").join("cr");
    let options = serde_json::json!({
        "path": guard.path().join("database"),
        "native_wal_geometry": "small",
        "engine": {"mutexes": 16, "cells_per_mutex": 4, "flushers": 2, "max_dirty_keys": 64,
                   "snapshot_written_bytes": 1024 * 1024,
                   "snapshot_unload_threshold": 1024 * 1024},
    });
    let backend = open(&options, &prometheus::Registry::new()).await.unwrap();
    // Absent or empty until the first snapshot stores it.
    let at_open = fs::read(&control_region).ok();
    for index in 0..KEYS {
        let mut key = [0_u8; 32];
        key[..8].copy_from_slice(&index.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        backend
            .put(Bytes::copy_from_slice(&key), Bytes::from(vec![7; 4096]))
            .await
            .unwrap();
    }
    std::thread::sleep(std::time::Duration::from_secs(70));
    assert_ne!(
        fs::read(&control_region).ok(),
        at_open,
        "no periodic snapshot"
    );
    backend.shutdown().await.unwrap();
    let registry = prometheus::Registry::new();
    let backend = open(&options, &registry).await.unwrap();
    let replayed = registry
        .gather()
        .iter()
        .find(|family| family.name() == "replayed_wal_records")
        .map(|family| family.get_metric()[0].get_counter().value())
        .expect("the engine counts what it replays");
    assert_eq!(replayed, 0.0, "a clean close leaves nothing to replay");
    backend.shutdown().await.unwrap();
}

/// The A/B arm of the index layout: every key reads back from flushed blobs.
#[tokio::test]
async fn optimistic_index_format_runs_and_reads_every_key_back() {
    const KEYS: u64 = 4_000;
    let guard = tempfile::TempDir::with_prefix("kv-research-native-uniform-").expect("test tree");
    let options = serde_json::json!({
        "path": guard.path().join("database"),
        "native_wal_geometry": "small",
        "engine": {"mutexes": 4, "cells_per_mutex": 1, "flushers": 2, "max_dirty_keys": 64,
                   "snapshot_written_bytes": 1024 * 1024 * 1024,
                   "snapshot_unload_threshold": 1024 * 1024 * 1024,
                   "index_format": "uniform-744"},
    });
    let key = |index: u64| {
        let mut key = [0_u8; 32];
        key[..8].copy_from_slice(&index.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        Bytes::copy_from_slice(&key)
    };
    let backend = open(&options, &prometheus::Registry::new()).await.unwrap();
    assert_eq!(
        backend.info().configuration["keyshape_index_format"],
        "uniform-744"
    );
    for index in 0..KEYS {
        backend
            .put(key(index), Bytes::from(index.to_be_bytes().to_vec()))
            .await
            .unwrap();
    }
    // The close flushes and unloads; the reopened cells read the blobs.
    backend.shutdown().await.unwrap();
    let backend = open(&options, &prometheus::Registry::new()).await.unwrap();
    for index in 0..KEYS {
        assert_eq!(
            backend.get(&key(index)).await.unwrap().as_deref(),
            Some(&index.to_be_bytes()[..]),
            "key {index}"
        );
    }
    assert_eq!(backend.get(&key(KEYS + 1)).await.unwrap(), None);
    backend.shutdown().await.unwrap();
}

#[test]
fn value_cache_budget_is_split_across_the_keyspace_cells() {
    // TideHunter bounds each of the 1024 cell LRUs separately; the keyspace
    // total must stay within the stated budget plus rounding.
    for (budget, per_cell) in [(0, 0), (1_000, 1), (1_000_000, 977)] {
        let shape = keyspace_shape(budget, None);
        let document = serde_json::to_value(&shape).expect("keyspace shape serializes");
        assert_eq!(
            document["key_spaces"][0]["inner"]["config"]["value_cache_size"],
            serde_json::json!(per_cell)
        );
    }
}

#[tokio::test]
async fn value_cache_option_is_admitted_recorded_and_bounded() {
    let guard =
        tempfile::TempDir::with_prefix("kv-research-native-value-cache-").expect("test tree");
    let backend = open(
        &serde_json::json!({"path": guard.path(), "value_cache_size": 1_000}),
        &prometheus::Registry::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        backend.info().configuration["value_cache_entries_per_keyspace"],
        serde_json::json!(1_000)
    );
    backend.shutdown().await.unwrap();
    let error = open(
        &serde_json::json!({"path": guard.path().join("bounded"), "value_cache_size": 1_000_001}),
        &prometheus::Registry::new(),
    )
    .await
    .err()
    .expect("an oversized value cache must be rejected");
    assert!(error.to_string().contains("value_cache_size"), "{error}");
}

/// Cap for background WAL mapping to settle before the residency sample.
#[cfg(all(target_os = "linux", feature = "test-utils"))]
const RESIDENCY_SETTLE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// Background WAL mapping can extend registered files after a write. Wait for
/// two consecutive samples to agree, so the non-destructive assertion does not
/// race the mapper.
#[cfg(all(target_os = "linux", feature = "test-utils"))]
async fn stable_read_observation(
    backend: &NativeBackend,
) -> (serde_json::Value, serde_json::Value) {
    let deadline = std::time::Instant::now() + RESIDENCY_SETTLE_DEADLINE;
    loop {
        let first = backend.read_observation().unwrap();
        let second = backend.read_observation().unwrap();
        if first["file_bytes"] == second["file_bytes"] && first["wal_files"] == second["wal_files"]
        {
            return (first, second);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "native WAL inventory did not settle: {first} then {second}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[cfg(all(target_os = "linux", feature = "test-utils"))]
#[tokio::test]
async fn read_observation_reports_the_page_cache_residency_of_the_open_wal() {
    let guard = tempfile::TempDir::with_prefix("kv-research-native-residency-").expect("test tree");
    let root = guard.path().to_path_buf();
    let backend = open(
        &serde_json::json!({"path": root, "durability": "page_cache",
                            "native_wal_geometry": "small"}),
        &prometheus::Registry::new(),
    )
    .await
    .unwrap();
    const KEY: [u8; 32] = [9; 32];
    backend
        .put(
            Bytes::from_static(&KEY),
            Bytes::from_static(b"resident value"),
        )
        .await
        .unwrap();
    let (observation, again) = stable_read_observation(&backend).await;
    assert_eq!(observation["available"], true);
    assert_eq!(observation["backend"], "native");
    let files = observation["wal_files"].as_u64().unwrap();
    let bytes = observation["file_bytes"].as_u64().unwrap();
    let resident = observation["resident_bytes"].as_u64().unwrap();
    assert!(
        files >= 1,
        "an open native database has a registered Value WAL"
    );
    assert!(bytes > 0, "the WAL file has a length");
    assert!(resident <= bytes, "residency is a whole-file bound");
    assert!(
        resident > 0,
        "a value written through the mapping is resident at the boundary"
    );
    let fraction = observation["resident_fraction"].as_f64().unwrap();
    assert!(
        (0.0..=1.0).contains(&fraction),
        "invalid residency fraction"
    );
    let shard = &observation["shards"][0];
    assert_eq!(shard["registered_files"], files);
    assert_eq!(shard["resident_bytes"], resident);
    assert!(observation["process"]["read_bytes"].as_u64().is_some());
    // Observation is non-destructive: a second sample sees the same file bytes.
    assert_eq!(again["file_bytes"], observation["file_bytes"]);
    assert_eq!(again["wal_files"], observation["wal_files"]);
    backend.shutdown().await.unwrap();
}
