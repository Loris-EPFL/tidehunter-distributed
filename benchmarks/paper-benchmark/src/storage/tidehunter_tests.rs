use super::*;
use crate::storage::Storage;
use minibytes::Bytes;
use prometheus::Registry;
use std::time::{Duration, Instant};
use tidehunter::config::Config;
use tidehunter::key_shape::{KeyShape, KeySpaceConfig, KeyType};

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

fn open_fixture() -> (tempdir::TempDir, Arc<TidehunterStorage>) {
    let directory = tempdir::TempDir::new("paper-native").expect("temp directory");
    let registry = Registry::new();
    let shape =
        KeyShape::new_single_config(KEY_BYTES, 4, KeyType::uniform(1), KeySpaceConfig::default());
    let storage = TidehunterStorage::open(&registry, Config::small(), directory.path(), shape);
    (directory, storage)
}

#[test]
fn default_config_spawns_no_memory_reporter() {
    let (_directory, storage) = open_fixture();
    assert!(
        storage._memory_reporter.is_none(),
        "the default config must not spawn a memory-gauge reporter thread"
    );
}

#[test]
fn phase_end_index_save_rebuilds_the_native_control_region() {
    let (directory, storage) = open_fixture();
    storage.insert(key(1).into(), vec![1u8; 8].into());
    let elapsed = storage
        .save_index_at_phase_end()
        .expect("native phase-end index save")
        .expect("native reports the save duration");
    assert!(elapsed <= Duration::from_secs(60));
    assert!(
        directory.path().join("shape_v2.yaml").is_file(),
        "the native shape file remains beside the saved index"
    );
    assert_eq!(storage.get(&key(1)).as_deref(), Some([1u8; 8].as_slice()));
}

#[test]
fn batch_write_and_multi_key_read_round_trip() {
    let (_directory, storage) = open_fixture();
    let items: Vec<(Bytes, Bytes)> = (1..=3u8)
        .map(|index| (key(index).into(), vec![index; 8].into()))
        .collect();
    storage.insert_batch(items);
    let keys: Vec<Vec<u8>> = vec![key(1), key(2), key(3), key(9)];
    let values = storage.get_many(&keys);
    assert_eq!(
        values[0].as_deref(),
        Some([1u8; 8].as_slice()),
        "first batched value"
    );
    assert_eq!(
        values[1].as_deref(),
        Some([2u8; 8].as_slice()),
        "second batched value"
    );
    assert_eq!(
        values[2].as_deref(),
        Some([3u8; 8].as_slice()),
        "third batched value"
    );
    assert_eq!(values[3], None, "an absent key stays absent in the batch");
    assert_eq!(
        storage.read_strategy(),
        "native_sequential_get",
        "native multi-key read must be labelled native_sequential_get"
    );

    storage.insert_batch(vec![(key(2).into(), vec![9u8; 8].into())]);
    assert_eq!(
        storage.get(&key(2)).as_deref(),
        Some([9u8; 8].as_slice()),
        "a batched overwrite is visible"
    );

    storage.delete_batch(vec![key(1).into(), key(3).into()]);
    let deleted = storage.get_many(&[key(1), key(3)]);
    assert!(
        deleted.iter().all(Option::is_none),
        "batched deletes remove every key"
    );
}

#[test]
fn memory_gauge_reporter_publishes_index_gauges_after_one_interval() {
    let directory = tempdir::TempDir::new("paper-native-memory").expect("temp directory");
    let registry = Registry::new();
    let shape =
        KeyShape::new_single_config(KEY_BYTES, 4, KeyType::uniform(1), KeySpaceConfig::default());
    let mut config = Config::small();
    config.memory_gauge_interval_secs = 1;
    let storage = TidehunterStorage::open(&registry, config, directory.path(), shape);
    for index in 1..=4u8 {
        storage.insert(key(index).into(), vec![index; 8].into());
    }
    // Hang guard only; the loop ends at the reporter's first publication.
    let deadline = Instant::now() + Duration::from_secs(120);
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
