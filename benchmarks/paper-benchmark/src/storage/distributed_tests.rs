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
use tidehunter::config::Config;
use tidehunter::key_shape::{KeySpaceConfig, KeyType};
use tidehunter::metrics::Metrics;

/// Fixed-length keys: the keyspace is `KeyIndexing::fixed(KEY_BYTES)`.
const KEY_BYTES: usize = 8;

fn key(index: u8) -> Vec<u8> {
    format!("key-{index:04}").into_bytes()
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
fn contract_modes_default_native_and_honour_explicit_arms() {
    assert_eq!(
        contract_modes(&serde_json::json!({})).unwrap(),
        ("native", "native"),
        "an absent key must keep the single-host contract"
    );
    assert_eq!(
        contract_modes(&serde_json::json!({
            "visibility": "global_prefix", "recovery": "committed_witness"
        }))
        .unwrap(),
        ("global_prefix", "committed_witness"),
        "explicit opt-in arms must be recorded, not refused"
    );
    assert_eq!(
        contract_modes(&serde_json::json!({
            "external_remote_config": {"visibility": "global_prefix"}
        }))
        .unwrap(),
        ("global_prefix", "native"),
        "the prepared document decides when the run does not override it"
    );
    assert_eq!(
        contract_modes(&serde_json::json!({
            "visibility": "native", "recovery": "native",
            "external_remote_config": {"visibility": "global_prefix", "recovery": "committed_witness"}
        }))
        .unwrap(),
        ("native", "native"),
        "an explicit run key must win over the prepared document"
    );
    for bad in [
        serde_json::json!({"visibility": "owner_prefix"}),
        serde_json::json!({"visibility": 1}),
        serde_json::json!({"recovery": "witness"}),
        serde_json::json!({"recovery": true}),
    ] {
        assert!(
            contract_modes(&bad).is_err(),
            "an unknown or mistyped mode must be refused: {bad}"
        );
    }
}
