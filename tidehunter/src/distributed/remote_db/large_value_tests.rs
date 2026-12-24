//! Values far above the page write size: put, read back, reopen, and writes
//! whose queue or page command fails once. And with the Sui deployment's
//! limits, the values native takes with its default settings.

use super::RemoteDatabase;
use super::pipeline_tests::Fixture;
use crate::config::Config;
use crate::crc::CrcFrame;
use crate::db::WalEntry;
use crate::distributed::codec::Mutation;
use crate::distributed::sui::Db;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use crate::metrics::Metrics;
use minibytes::Bytes;
use std::sync::Arc;

const MIB: usize = 1024 * 1024;

fn value(key: u32, len: usize) -> Bytes {
    (0..len)
        .map(|index| (index * 31 + index / 4096 + key as usize) as u8)
        .collect::<Vec<_>>()
        .into()
}

fn put(db: &mut RemoteDatabase, key: u32, len: usize) {
    db.write_batch(vec![Mutation::Put {
        keyspace: KeySpace(0),
        key: Bytes::copy_from_slice(&key.to_be_bytes()),
        value: value(key, len),
    }])
    .expect("put");
}

fn check(db: &mut RemoteDatabase, key: u32, len: usize) {
    let stored = db
        .get(KeySpace(0), &key.to_be_bytes())
        .expect("read")
        .expect("present");
    assert!(
        stored[..] == value(key, len)[..],
        "key {key} of {len} bytes"
    );
}

/// One value of `len` bytes at a time.
fn round_trip(len: usize) {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("large-value").expect("scratch directory"),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            let group = len + 128 * 1024;
            config.storage.batch_limits.max_encoded_bytes = len + 64 * 1024;
            config.storage.group_limits.max_encoded_bytes = group;
            config.storage.fragment_bytes = (group + 8192).next_multiple_of(MIB) as u64;
            config.storage.wal_file_bytes = 2 * config.storage.fragment_bytes;
            // Recovery reads a whole batch.
            config.live_nvme.max_inflight_bytes = 2 * len + 32 * MIB;
        },
        |_| {},
    );
    let mut db = fixture.open();
    db.core.clients[0]
        .client
        .lock()
        .leased_test_fail_next_queue_open();
    put(&mut db, 1, len);
    check(&mut db, 1, len);
    db.core.clients[0]
        .client
        .lock()
        .leased_test_fail_write_once(-libc::EIO);
    put(&mut db, 2, len);
    let counts = db.live_nvmeof_stats().expect("live counters").counts;
    assert!(
        counts.resume_attempts >= 1 && counts.write_eio_retries >= 1,
        "the queue open and the page command failed once: {counts:?}"
    );
    drop(db);

    let mut db = fixture.open();
    check(&mut db, 1, len);
    check(&mut db, 2, len);
    put(&mut db, 3, len);
    check(&mut db, 3, len);
}

/// One value of `len` bytes that native takes with its default settings, taken
/// through the Sui adapter with the limits of
/// `experiments/sui-checkpoint/deployment.py`, and read back after a reopen.
fn sui_takes_what_native_takes(len: usize) {
    let shape = KeyShape::new_single(4, 1, KeyType::uniform(1));
    let (ks, key, value) = (KeySpace(0), 1u32.to_be_bytes(), value(1, len));
    let native_dir = tempdir::TempDir::new("native-value").expect("scratch directory");
    let native = crate::db::Db::open(
        native_dir.path(),
        shape.clone(),
        Arc::new(Config::default()),
        Metrics::new(),
    )
    .expect("open native");
    native
        .insert(ks, key.to_vec(), value.clone())
        .expect("native takes it");

    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("sui-value").expect("scratch directory"),
        1,
        1_000_000,
        shape.clone(),
        64,
        |config| {
            let batch = 128 * MIB + 4096;
            config.storage.batch_limits.max_operations = 65536;
            config.storage.batch_limits.max_encoded_bytes = batch;
            config.storage.group_limits.max_encoded_bytes = batch + 4096;
            config.storage.fragment_bytes = 160 * MIB as u64;
            config.storage.wal_file_bytes = 320 * MIB as u64;
            config.max_pending_bytes = 256 * MIB;
            config.live_nvme.max_inflight_bytes =
                (2 * (batch + 8) + 3 * 4095).next_multiple_of(4096);
        },
        |_| {},
    );
    let path = fixture.temp.path().join("authority");
    let open = || {
        Db::open_remote_local_fixture(&path, shape.clone(), fixture.config.clone())
            .expect("open the distributed adapter")
    };
    let db = open();
    db.insert(ks, key.to_vec(), value.clone())
        .expect("the adapter takes it");
    let check = |db: &Db| {
        let stored = db.get(ks, &key).expect("get").expect("present");
        assert!(stored[..] == value[..], "{len} bytes");
    };
    check(&db);
    db.wait_for_background_threads_to_finish()
        .expect("close the distributed adapter");
    let db = open();
    check(&db);
    db.wait_for_background_threads_to_finish()
        .expect("close the distributed adapter");
}

#[test]
fn the_sui_adapter_takes_a_16_mib_value() {
    sui_takes_what_native_takes(16 * MIB);
}

#[test]
#[ignore = "large values; run in the crash sweep workflow"]
fn the_sui_adapter_takes_the_largest_native_default_value() {
    // The entry and its CRC header fill one default fragment exactly.
    let entry = WalEntry::record_len(&1u32.to_be_bytes(), &[]);
    let largest = Config::default().frag_size as usize - CrcFrame::CRC_HEADER_LENGTH - entry;
    sui_takes_what_native_takes(largest);
}

#[test]
fn a_16_mib_value_is_written_read_and_recovered() {
    round_trip(16 * MIB);
}

#[test]
#[ignore = "large values; run in the crash sweep workflow"]
fn values_of_64_and_256_mib_are_written_read_and_recovered() {
    round_trip(64 * MIB);
    round_trip(256 * MIB);
}
