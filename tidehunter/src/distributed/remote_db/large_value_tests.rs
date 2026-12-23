//! Values far above the page write size: put, read back, reopen, and writes
//! whose queue or page command fails once.

use super::RemoteDatabase;
use super::pipeline_tests::Fixture;
use crate::distributed::codec::Mutation;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use minibytes::Bytes;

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
