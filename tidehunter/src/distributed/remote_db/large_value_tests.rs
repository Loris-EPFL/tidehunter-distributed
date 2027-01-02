//! Values far above the page write size: put, read back, reopen, and writes
//! whose queue or page command fails once. And with the Sui deployment's
//! limits, the values native takes with its default settings.

use super::RemoteDatabase;
use super::pipeline_tests::Fixture;
use crate::config::Config;
use crate::crc::CrcFrame;
use crate::db::WalEntry;
use crate::distributed::codec::Mutation;
use crate::distributed::db::Db;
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

/// A record that ends at the end of a fragment inside a WAL file: the row holds
/// its length rounded up, and the first read of the file asks the owner for the
/// rounded range.
#[test]
fn a_record_that_ends_at_a_fragment_end_reads_back() {
    const FRAGMENT: usize = 32 * MIB;
    let len = FRAGMENT - 40;
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("large-value").expect("scratch directory"),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.storage.batch_limits.max_encoded_bytes = FRAGMENT - 8;
            config.storage.group_limits.max_encoded_bytes = FRAGMENT - 8;
            config.storage.fragment_bytes = FRAGMENT as u64;
            config.storage.wal_file_bytes = 2 * FRAGMENT as u64;
            config.live_nvme.max_inflight_bytes = 2 * FRAGMENT + 32 * MIB;
            config.read_cache_bytes = 0;
        },
        |_| {},
    );
    let mut db = fixture.open();
    put(&mut db, 1, len);
    check(&mut db, 1, len);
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
    let counts = db.live_nvmeof_stats().expect("live counters");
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
/// through the adapter with the limits of a Sui deployment, and read back
/// after a reopen.
fn db_takes_what_native_takes(len: usize) {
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
        tempdir::TempDir::new("db-value").expect("scratch directory"),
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
fn the_db_adapter_takes_a_16_mib_value() {
    db_takes_what_native_takes(16 * MIB);
}

#[test]
#[ignore = "large values; run in the crash sweep workflow"]
fn the_db_adapter_takes_the_largest_native_default_value() {
    // The entry and its CRC header fill one default fragment exactly.
    let entry = WalEntry::record_len(&1u32.to_be_bytes(), &[]);
    let largest = Config::default().frag_size as usize - CrcFrame::CRC_HEADER_LENGTH - entry;
    db_takes_what_native_takes(largest);
}

#[test]
fn a_16_mib_value_is_written_read_and_recovered() {
    round_trip(16 * MIB);
}

/// A position holds the length of a record of 16 MiB or more rounded up to 64
/// bytes. Records just around that bound read back beside their small
/// neighbours, whose reads they merge with, and again after a relocation pass
/// copied them and after a reopen.
#[cfg(feature = "test_methods")]
#[test]
fn records_around_16_mib_read_back_beside_small_ones() {
    use crate::Decision;
    use crate::distributed::hybrid::position::LARGE_LEN;
    use crate::distributed::types::BatchVersion;
    use crate::key_shape::{KeyShapeBuilder, KeySpaceConfig};
    use std::time::{Duration, Instant};

    // A record is its header, the put header, the 4-byte key and the value.
    const OVERHEAD: usize = 8 + 4 + 4;
    let large = LARGE_LEN as usize;
    let sizes: Vec<usize> = [large - 1, large, large + 1, large + 63, large + 64]
        .into_iter()
        .flat_map(|record| [record - OVERHEAD, 100])
        .collect();
    // The write of the second keyspace is where the pass stops: what lies
    // below it is copied and reclaimed.
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("v", 4, 1, KeyType::uniform(1));
    builder.add_key_space_config(
        "stop",
        4,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_relocation_filter(|_: &[u8], _: &[u8]| Decision::StopRelocation),
    );
    let shape = builder.build();
    let (ks, stop) = (KeySpace(0), KeySpace(1));
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("rounded-length").expect("scratch directory"),
        1,
        1_000_000,
        shape.clone(),
        64,
        |config| {
            let batch = large + 64 * 1024;
            config.storage.batch_limits.max_encoded_bytes = batch;
            config.storage.group_limits.max_encoded_bytes = batch + 4096;
            config.storage.fragment_bytes = 48 * MIB as u64;
            config.storage.wal_file_bytes = 96 * MIB as u64;
            config.max_pending_bytes = 256 * MIB;
            config.live_nvme.max_inflight_bytes = 2 * batch + 32 * MIB;
            config.index.relocation_max_reclaim_pct = 100;
        },
        |_| {},
    );
    let path = fixture.temp.path().join("authority");
    let open = || {
        Db::open_remote_local_fixture(&path, shape.clone(), fixture.config.clone())
            .expect("open the distributed adapter")
    };
    let keys: Vec<[u8; 4]> = (0..sizes.len() as u32).map(u32::to_be_bytes).collect();
    let check = |db: &Db| {
        for (key, stored) in keys.iter().zip(db.multi_get(ks, &keys)) {
            let id = u32::from_be_bytes(*key);
            let stored = stored.expect("multi_get").expect("present");
            assert!(stored[..] == value(id, sizes[id as usize])[..], "key {id}");
        }
    };
    let offset = |db: &Db, key: &[u8; 4]| {
        let table = db.remote_for_test().hybrid_table();
        table
            .get(ks, key, table.current())
            .expect("index read")
            .map(|position| position.offset())
    };
    let db = open();
    for (key, &len) in keys.iter().zip(&sizes) {
        let id = u32::from_be_bytes(*key);
        db.insert(ks, key.to_vec(), value(id, len)).expect("put");
    }
    check(&db);
    // Dead values behind them, so the pass finds whole files below its end.
    for _ in 0..12 {
        db.insert(ks, 100u32.to_be_bytes().to_vec(), value(100, large))
            .expect("put");
    }
    db.insert(stop, 101u32.to_be_bytes().to_vec(), value(101, 100))
        .expect("put");
    db.flush().expect("flush");
    // The pass scans only what the index applied.
    let core = db.remote_for_test().write_core();
    let deadline = Instant::now() + Duration::from_secs(60);
    while core.table.last_processed()
        != (BatchVersion {
            epoch: core.epoch,
            sequence: core.published_next(),
        })
    {
        assert!(Instant::now() < deadline, "the index never caught up");
        std::thread::yield_now();
    }
    let before = offset(&db, &keys[2]).expect("indexed");
    let (observation, _) = db
        .start_relocation_for_test(Instant::now() + Duration::from_secs(120))
        .expect("relocate");
    let after = offset(&db, &keys[2]);
    // The observation's callbacks hold whole values: only the streams print.
    assert!(
        after.is_some_and(|after| after != before),
        "the pass copied the record from {before} to {after:?}: {:?} {} {:?}",
        observation.gate,
        observation.copied_survivors,
        observation.streams
    );
    check(&db);
    db.wait_for_background_threads_to_finish()
        .expect("close the distributed adapter");
    let db = open();
    check(&db);
    db.wait_for_background_threads_to_finish()
        .expect("close the distributed adapter");
}

#[test]
#[ignore = "large values; run in the crash sweep workflow"]
fn values_of_64_and_256_mib_are_written_read_and_recovered() {
    round_trip(64 * MIB);
    round_trip(256 * MIB);
}
