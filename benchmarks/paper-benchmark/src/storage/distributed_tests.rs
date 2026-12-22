//! Adapter gates over a native `sui::Db` of the same type.
//!
//! The distributed adapter is a thin layer over `sui::Db`; the owner process
//! and NVMe-oF route that a real distributed open needs are exercised by
//! kv-research's leased fixture, not here. These gates open the same
//! `sui::Db` type natively (no owners, one temp directory) and check the
//! adapter's own contribution: key shape handling, the `get_lt` bound and
//! reversal semantics shared with the native backend, and delete/overwrite.

use super::*;
use crate::storage::Storage;
use std::time::{Duration, Instant};
use tidehunter::config::Config;
use tidehunter::key_shape::{KeySpaceConfig, KeyType};
use tidehunter::metrics::Metrics;

/// Fixed-length keys: the keyspace is `KeyIndexing::fixed(KEY_BYTES)`.
const KEY_BYTES: usize = 8;

fn key(index: u8) -> Vec<u8> {
    format!("key-{index:04}").into_bytes()
}

fn gauge_value(registry: &Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(|family| family.metric.iter())
        .filter_map(|metric| metric.gauge.as_ref())
        .map(|gauge| gauge.value())
        .sum()
}

fn open_fixture() -> (tempdir::TempDir, Arc<DistributedTidehunter>, Registry) {
    let directory = tempdir::TempDir::new("paper-distributed").expect("temp directory");
    let registry = Registry::new();
    let config = Arc::new(Config::small());
    let metrics = Metrics::from_config_registry(&registry, &config);
    let shape =
        KeyShape::new_single_config(KEY_BYTES, 4, KeyType::uniform(1), KeySpaceConfig::default());
    let db = SuiDb::open_native(directory.path(), shape, config, metrics)
        .expect("open native sui database");
    (
        directory,
        Arc::new(DistributedTidehunter::from_native_parts(db)),
        registry,
    )
}

#[test]
fn default_config_spawns_no_memory_reporter() {
    let (_directory, storage, _registry) = open_fixture();
    assert!(
        storage._memory_reporter.is_none(),
        "the default config must not spawn a memory-gauge reporter thread"
    );
}

#[test]
fn memory_gauge_reporter_publishes_index_gauges_after_one_interval() {
    let directory = tempdir::TempDir::new("paper-distributed-memory").expect("temp directory");
    let registry = Registry::new();
    let mut config = Config::small();
    config.memory_gauge_interval_secs = 1;
    let config = Arc::new(config);
    let metrics = Metrics::from_config_registry(&registry, &config);
    let shape =
        KeyShape::new_single_config(KEY_BYTES, 4, KeyType::uniform(1), KeySpaceConfig::default());
    let db = SuiDb::open_native(directory.path(), shape, config, metrics)
        .expect("open native sui database");
    let storage = Arc::new(DistributedTidehunter::from_native_parts_with_interval(
        db, 1,
    ));
    for index in 1..=4u8 {
        storage.insert(key(index).into(), vec![index; 8].into());
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let entries = gauge_value(&registry, "data_map_entries");
        if entries > 0.0 {
            let resident = gauge_value(&registry, "index_resident_bytes");
            assert!(
                resident > 0.0,
                "the resident-bytes gauge must be non-zero after one interval: {resident}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the memory gauge stayed zero after one interval: data_map_entries={entries}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn round_trip_and_overwrite() {
    let (_directory, storage, _registry) = open_fixture();
    for index in 1..=3u8 {
        storage.insert(key(index).into(), vec![index; 8].into());
    }
    for index in 1..=3u8 {
        let expected = vec![index; 8];
        assert_eq!(
            storage.get(&key(index)).as_deref(),
            Some(expected.as_slice()),
            "key {index} must read back the inserted value"
        );
    }
    let overwrite = key(1);
    storage.insert(overwrite.clone().into(), vec![9u8; 8].into());
    let expected = vec![9u8; 8];
    assert_eq!(
        storage.get(&overwrite).as_deref(),
        Some(expected.as_slice()),
        "an overwrite must be visible to the next read"
    );
}

#[test]
fn exists_tracks_insert_and_delete() {
    let (_directory, storage, _registry) = open_fixture();
    let probe = key(7);
    assert!(!storage.exists(&probe), "a fresh keyspace has no key");
    storage.insert(probe.clone().into(), b"value".to_vec().into());
    assert!(storage.exists(&probe), "an inserted key exists");
    storage.delete(probe.clone().into());
    assert!(!storage.exists(&probe), "a deleted key does not exist");
    assert_eq!(storage.get(&probe), None, "a deleted key does not read");
}

#[test]
fn get_lt_is_strictly_below_and_reversed() {
    let (_directory, storage, _registry) = open_fixture();
    for index in 1..=4u8 {
        storage.insert(key(index).into(), vec![index; 4].into());
    }
    let found = storage.get_lt(b"key-0003", 8);
    assert_eq!(
        found,
        vec![vec![2u8; 4], vec![1u8; 4]],
        "bounded walk returns the keys strictly below the bound, in reverse"
    );
    let all = storage.get_lt(b"key-9999", 2);
    assert_eq!(
        all,
        vec![vec![4u8; 4], vec![3u8; 4]],
        "the iteration count bounds the result and the walk starts at the highest key"
    );
    assert!(
        storage.get_lt(b"key-0001", 4).is_empty(),
        "a bound at or below every key returns nothing"
    );
}

#[test]
fn batch_write_and_multi_key_read_round_trip() {
    let (_directory, storage, _registry) = open_fixture();
    let items: Vec<(minibytes::Bytes, minibytes::Bytes)> = (1..=3u8)
        .map(|index| (key(index).into(), vec![index; 8].into()))
        .collect();
    storage.insert_batch(items);
    let keys: Vec<Vec<u8>> = vec![key(1), key(2), key(3), key(9)];
    let values = storage.get_many(&keys);
    assert_eq!(values.len(), 4, "one result per requested key");
    assert_eq!(
        values[0].as_deref(),
        Some([1u8; 8].as_slice()),
        "first multit-key value"
    );
    assert_eq!(
        values[1].as_deref(),
        Some([2u8; 8].as_slice()),
        "second multi-key value"
    );
    assert_eq!(
        values[2].as_deref(),
        Some([3u8; 8].as_slice()),
        "third multi-key value"
    );
    assert_eq!(values[3], None, "absent key stays absent");
    assert_eq!(
        storage.read_strategy(),
        "distributed_get_many",
        "distributed multi-key read strategy label"
    );
    storage.delete_batch(vec![key(2).into()]);
    assert_eq!(storage.get(&key(2)), None, "batched delete removes the key");
}

#[test]
fn an_operation_failure_latches_and_returns_neutral_values() {
    let (_directory, mut storage, _registry) = open_fixture();
    Arc::get_mut(&mut storage)
        .expect("fixture handle is exclusive")
        .close()
        .expect("fixture closes");
    assert_eq!(storage.get(b"key-0001"), None);
    let failure = storage
        .failure()
        .expect("the closed database latches a failure");
    assert!(
        failure.contains("database is closed"),
        "the latch names the failed operation: {failure}"
    );
    assert_eq!(
        storage.get_many(&[b"key-0001".to_vec(), b"key-0002".to_vec()]),
        vec![None, None],
        "later operations fail fast with neutral values"
    );
    assert!(!storage.exists(b"key-0001"));
    assert!(storage.get_lt(b"key-0003", 4).is_empty());
    storage.insert(b"key-0001".to_vec().into(), vec![1u8; 8].into());
    storage.delete(b"key-0001".to_vec().into());
}

#[test]
fn contract_modes_default_native_and_honour_explicit_visibility() {
    assert_eq!(
        contract_modes(&serde_json::json!({})).unwrap(),
        "native",
        "an absent key must keep the single-host contract"
    );
    assert_eq!(
        contract_modes(&serde_json::json!({"visibility": "global_prefix"})).unwrap(),
        "global_prefix",
        "an explicit visibility arm must be recorded, not refused"
    );
    assert_eq!(
        contract_modes(&serde_json::json!({
            "external_remote_config": {"visibility": "global_prefix"}
        }))
        .unwrap(),
        "global_prefix",
        "the prepared document decides when the run does not override it"
    );
    assert_eq!(
        contract_modes(&serde_json::json!({
            "visibility": "native",
            "external_remote_config": {"visibility": "global_prefix"}
        }))
        .unwrap(),
        "native",
        "an explicit run key must win over the prepared document"
    );
    for bad in [
        serde_json::json!({"visibility": "owner_prefix"}),
        serde_json::json!({"visibility": 1}),
    ] {
        assert!(
            contract_modes(&bad).is_err(),
            "an unknown or mistyped mode must be refused: {bad}"
        );
    }
    for removed in [
        serde_json::json!({"recovery": "native"}),
        serde_json::json!({"recovery": "committed_witness"}),
        serde_json::json!({"external_remote_config": {"recovery": "native"}}),
    ] {
        let error = contract_modes(&removed).expect_err("the removed recovery key must be refused");
        assert!(
            error.contains("prepared case recovery was removed from the main line"),
            "unexpected error: {error}"
        );
    }
}
