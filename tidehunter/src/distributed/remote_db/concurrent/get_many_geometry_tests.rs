//! A 64-key `get_many` of 64 KiB values against the stock write batch limits.
//!
//! The rejected perflab cell (`abba-readmany-b64-65536-c16`) set the owner's
//! complete-batch admission bound to ~4 MiB for a READ cell. The engine then
//! refused the prepared configuration: the group must hold one encoded member
//! of `batch_limits.max_encoded_bytes` (`storage.rs` `PartitionConfig::validate`,
//! `group.rs` `encoded_member_len`), and the harness fixes the group bound at
//! `RESEARCH_FRAGMENT_BYTES - 8`. The read path never consults the write batch
//! limits: a batch read pages at 256 rows and splits a wave above the read
//! byte gate (`remote_db/read.rs` `get_many_at_cut`, `hybrid/read.rs` `read_many`,
//! `pending_read.rs` `read_members_before`).
//!
//! This fixture proves the intended geometry: stock 3 MiB batch limits with a
//! 4 MiB fragment, 64 x 64 KiB values written and read back through one
//! `get_many` call. It must pass with the limits the engine admits; a read
//! cell that raises the write limit is rejected before measurement, and this
//! test is the guard that keeps the read path independent of that limit.
use super::super::pipeline_tests::Fixture;
use super::super::write_core::write::owner_pin::on_owner;
use super::*;

/// Stock research write limits: 3 MiB per complete batch, one 4 MiB fragment.
const BATCH_MAX_ENCODED_BYTES: usize = 3 * 1024 * 1024;
const FRAGMENT_BYTES: u64 = 4 * 1024 * 1024;
const WAL_FILE_BYTES: u64 = 16 * 1024 * 1024;
const VALUE_BYTES: usize = 64 * 1024;

fn large_put(key: u32) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![key as u8; VALUE_BYTES].into(),
    }
}

/// The stock-limit fixture: 3 MiB batch bounds, a 4 MiB fragment, a 16 MiB WAL
/// file and a 64 MiB pending-read credit (the engine's `RESEARCH` cell shape,
/// reduced so the fixture stays small).
fn stock_limit_fixture() -> Fixture {
    Fixture::new_with_config(
        128,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        16,
        |config| {
            // Stock shape: 32 operations per complete batch, 3 MiB encoded.
            config.storage.batch_limits.max_operations = 32;
            config.storage.batch_limits.max_encoded_bytes = BATCH_MAX_ENCODED_BYTES;
            config.storage.group_limits.max_encoded_bytes = FRAGMENT_BYTES as usize - 8;
            config.storage.fragment_bytes = FRAGMENT_BYTES;
            config.storage.wal_file_bytes = WAL_FILE_BYTES;
            config.max_pending_bytes = 64 * 1024 * 1024;
            config.live_nvme.max_inflight_bytes = 16 * 1024 * 1024;
            // The lane charge is 2 lanes x 5 owners x 8 grants x the ring
            // bytes per grant plus the pending credit; keep the fixture's
            // default 512 MiB allowance above it.
            config.read_memory_allowance_bytes = 2 * 1024 * 1024 * 1024;
        },
    )
}

/// 64 keys of 64 KiB values, written as two 32-member batches, read back in
/// one `get_many` call. The batch read pages at 256 rows and splits each
/// owner's wave by the pending-read credit; neither bound consults the write
/// batch limits, so the stock 3 MiB limit must not reject this read.
#[test]
fn get_many_64_of_64kib_reads_with_stock_batch_limits() {
    let fixture = stock_limit_fixture();
    let original = fixture.open();
    // One owner serves every partition the fixture maps to; write 64 keys as
    // two 32-member batches (each under the stock 3 MiB bound: 32 * 64 KiB
    // plus framing stays below it).
    for chunk in [0..32u32, 32..64] {
        let mutations: Vec<Mutation> = chunk.map(large_put).collect();
        on_owner(0, || original.write_batch(mutations)).unwrap();
    }
    original.drain().unwrap();
    drop(original);

    let db = ConcurrentRemoteDatabase::new(fixture.open()).unwrap();
    let keys: Vec<Vec<u8>> = (0..64u32).map(|key| key.to_be_bytes().to_vec()).collect();
    let values = db.get_many(KeySpace(0), &keys).unwrap();
    assert_eq!(values.len(), 64, "one result per requested key");
    for (slot, value) in values.iter().enumerate() {
        let expected = vec![slot as u8; VALUE_BYTES];
        assert_eq!(
            value.as_ref().unwrap().as_deref(),
            Some(expected.as_slice()),
            "key {slot} must read its own 64 KiB value"
        );
    }
    db.shutdown().unwrap();
}

/// The exact bound cloud_controller derives for this cell when a read-many
/// job carries no explicit limits: (65536 + 64) * 64 + 96 + 4096 = 4,202,592
/// bytes at 64 operations. It does not fit the prepared group bound (4 MiB -
/// 8), so the engine refuses the configuration before measurement. This is
/// the rejection the read cell produced (storage.rs
/// `PartitionConfig::validate`); the stock bound must validate.
#[test]
fn the_derived_read_cell_batch_bound_is_refused_by_the_partition_layout() {
    let stock = stock_limit_fixture();
    assert!(
        stock.config.validate().is_ok(),
        "the stock geometry must validate"
    );
    let mut config = stock.config.clone();
    config.storage.batch_limits.max_operations = 64;
    config.storage.batch_limits.max_encoded_bytes = (65_536 + 64) * 64 + 96 + 4096;
    let error = config.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("invalid partition capacity or WAL layout"),
        "the derived bound must be refused as an invalid layout: {error}"
    );
}

/// A layout that cannot hold the largest frame is refused at open, naming the
/// setting to change, not at the first large write.
#[test]
fn a_fragment_below_the_group_limit_is_refused_by_name() {
    let stock = stock_limit_fixture();
    let mut config = stock.config.clone();
    config.storage.group_limits.max_encoded_bytes = 16 * 1024 * 1024;
    config.storage.fragment_bytes = 8 * 1024 * 1024;
    config.live_nvme.max_inflight_bytes = 64 * 1024 * 1024;
    let error = config.validate().unwrap_err().to_string();
    assert!(error.contains("fragment_bytes"), "{error}");
}
