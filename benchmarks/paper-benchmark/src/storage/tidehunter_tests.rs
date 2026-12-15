use super::*;
use crate::storage::Storage;
use minibytes::Bytes;
use prometheus::Registry;
use tidehunter::config::Config;
use tidehunter::key_shape::{KeyShape, KeySpaceConfig, KeyType};

const KEY_BYTES: usize = 8;

fn key(index: u8) -> Vec<u8> {
    format!("key-{index:04}").into_bytes()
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
