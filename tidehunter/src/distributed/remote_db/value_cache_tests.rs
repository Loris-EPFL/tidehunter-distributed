//! The coordinator value cache end to end: the native per-cell LRU that Sui
//! enables with `value_cache_size`.
//!
//! These tests go through the real read path over fixture owners, so they cover
//! what the index-level tests cannot: a resident value of a loaded cell costs no
//! owner round trip, a value fetched after a reopen refills the LRU, a
//! checkpoint read serves the as-of value without seeding the LRU with it, a
//! refused write leaves nothing resident, and a cached database answers exactly
//! like an uncached one through a mixed workload and a reopen.
//!
//! Every read is resolved at a sampled cut: the LRU answers a loaded cell only
//! while the key is unchanged since that cut, and an unloaded cell while the
//! cut covers its flushed prefix (see `docs/distributed/ARCHITECTURE.md`).
//!
//! The scalar cases use the exclusive [`RemoteDatabase`], whose value reader
//! counts identity-cache misses: a miss is exactly a read that fetches from an
//! owner, so it measures what a read costs without asserting anything about
//! timing. The mixed workload uses the Sui-facing [`Db`], which owns the batch
//! reads, the iterator and the range drop.

use super::pipeline_tests::Fixture;
use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::cell::CellId;
use crate::distributed::codec::Mutation;
use crate::distributed::hybrid::table::{RelocationApply, ResolvedValue};
use crate::distributed::sui::Db;
use crate::index::index_format::IndexIterCaches;
use crate::key_shape::{KeyShape, KeySpaceConfig, KeyType};
use crate::relocation::Decision;
use minibytes::Bytes;
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// 4-byte keys over 16 uniform cells (one cell per 4-bit prefix), with a native
/// per-cell value cache of `cache` entries. `cache = 0` is native's "no cache".
fn cached_shape(cache: usize) -> KeyShape {
    KeyShape::new_single_config(
        4,
        4,
        KeyType::uniform(4),
        KeySpaceConfig::new().with_value_cache_size(cache),
    )
}

/// A two-owner fixture: the value cache has nothing to do with owner count, and
/// the suite already pays for enough five-owner fixtures.
fn fixture(name: &str, shape: KeyShape) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new(name).expect("scratch directory"),
        2,
        128,
        shape,
        2,
        |_| {},
        |_| {},
    )
}

fn open(fixture: &Fixture) -> Arc<Db> {
    Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .expect("open the fixture database")
}

/// The key of cell `cell` in the fixture shape.
fn key(cell: u32) -> Vec<u8> {
    (cell << 28).to_be_bytes().to_vec()
}

fn put(key: &[u8], value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: Bytes::copy_from_slice(key),
        value: Bytes::from(vec![value; 8]),
    }
}

/// The value reader's identity-cache miss count: one miss is one owner fetch.
fn owner_fetches(db: &RemoteDatabase) -> u64 {
    db.reader.cache_misses()
}

#[test]
fn a_published_value_is_resident_and_costs_no_owner_read() {
    let fixture = fixture("remote-cache-resident", cached_shape(16));
    let mut db = fixture.open();
    db.write_batch(vec![put(&key(1), 1)]).expect("write");
    db.drain().expect("drain");
    db.core.wait_settled().expect("settled");
    let published = db.stats().published_batches;
    super::pipeline_tests::wait_publication_tails(&db.core, published);

    // Drop the derivative position cache the publication warmed, so only the
    // native per-cell LRU can answer the next reads.
    db.clear_read_cache();
    let before = owner_fetches(&db);
    assert_eq!(
        db.get(KeySpace(0), &key(1)).unwrap().as_deref(),
        Some(&[1u8; 8][..]),
        "the value the write published is served",
    );
    assert_eq!(
        owner_fetches(&db),
        before,
        "a resident value needed no owner fetch",
    );
    assert!(
        db.exists(KeySpace(0), &key(1)).unwrap(),
        "the key is present",
    );
    assert_eq!(
        owner_fetches(&db),
        before,
        "exists also answered from the LRU",
    );
}

#[test]
fn a_reopen_refills_the_cache_from_the_owner() {
    let fixture = fixture("remote-cache-refill", cached_shape(16));
    let ks = KeySpace(0);
    {
        let db = fixture.open();
        db.write_batch(vec![put(&key(1), 1)]).expect("write");
        db.drain().expect("drain");
        db.shutdown().expect("shutdown");
    }

    let mut db = fixture.open();
    let before = owner_fetches(&db);
    assert_eq!(
        db.get(ks, &key(1)).unwrap().as_deref(),
        Some(&[1u8; 8][..]),
        "the first read after a reopen fetches the value from its owner",
    );
    let after_fetch = owner_fetches(&db);
    assert_eq!(
        after_fetch,
        before + 1,
        "a cold value cache means exactly one owner fetch",
    );
    // Drop the derivative position cache so the value LRU is the only cache that
    // can answer; the read must still cost no owner contact.
    let published = db.stats().published_batches;
    super::pipeline_tests::wait_publication_tails(&db.core, published);
    db.clear_read_cache();
    assert_eq!(db.get(ks, &key(1)).unwrap().as_deref(), Some(&[1u8; 8][..]),);
    assert_eq!(
        owner_fetches(&db),
        after_fetch,
        "the live read refilled the LRU from its owner fetch",
    );
}

/// As native, a read of a key that only the on-disk index holds fills the
/// cache: the next read asks no owner, scalar and batched alike.
#[test]
fn a_read_of_a_disk_only_key_fills_the_cache() {
    let fixture = fixture("remote-cache-refill-disk", cached_shape(1));
    let ks = KeySpace(0);
    // Two keys of one cell: the one-entry cache holds only one of them.
    let (a, b) = (key(1), {
        let mut b = key(1);
        b[3] = 1;
        b
    });
    let mut db = fixture.open();
    db.write_batch(vec![put(&a, 1)]).expect("write");
    db.write_batch(vec![put(&b, 2)]).expect("write");
    db.drain().expect("drain");
    db.core.wait_settled().expect("settled");
    let published = db.stats().published_batches;
    super::pipeline_tests::wait_publication_tails(&db.core, published);
    // The forced rebuild: every dirty cell is flushed and unloaded.
    db.core
        .snapshot_table_for_relocation(db.core.table.last_processed(), &AtomicBool::new(false))
        .expect("forced flush");
    db.clear_read_cache();
    let table = &db.core.table;
    assert_eq!(
        table.large_table().entry_state_for_test(
            table.contexts().ks_context(ks),
            &table.shape().ks(ks).cell_id(&a),
        ),
        "Unloaded",
        "premise: only the on-disk index holds the keys",
    );

    let value_a = Some(Bytes::from(vec![1u8; 8]));
    let before = owner_fetches(&db);
    assert_eq!(db.get(ks, &a).unwrap(), value_a);
    assert_eq!(owner_fetches(&db), before + 1, "premise: a is not cached");
    db.clear_read_cache();
    assert_eq!(db.get(ks, &a).unwrap(), value_a);
    assert_eq!(
        owner_fetches(&db),
        before + 1,
        "the read cached the disk-only key"
    );

    let keys = vec![b];
    let values_b = vec![Some(Bytes::from(vec![2u8; 8]))];
    let before = db.core.reads.live_read_submissions_for_test();
    assert_eq!(db.get_many(ks, &keys).unwrap(), values_b);
    let fetched = db.core.reads.live_read_submissions_for_test();
    assert!(fetched > before, "premise: b is not cached");
    db.clear_read_cache();
    assert_eq!(db.get_many(ks, &keys).unwrap(), values_b);
    assert_eq!(
        db.core.reads.live_read_submissions_for_test(),
        fetched,
        "the batch read cached the disk-only key"
    );
}

/// A batch read fills the per-cell cache under the index key and the full key it
/// borrowed from the caller, so that a hashed or reducing keyspace answers the
/// next batch from it.
#[test]
fn a_batch_refills_the_cache_of_hashed_and_reduced_keyspaces() {
    use crate::key_shape::KeyIndexing;
    for (name, indexing) in [
        ("remote-cache-batch-hash", KeyIndexing::Hash),
        (
            "remote-cache-batch-reduced",
            KeyIndexing::key_reduction(4, 0..2),
        ),
    ] {
        let shape = KeyShape::new_single_config_indexing(
            indexing,
            1,
            KeyType::uniform(1),
            KeySpaceConfig::new().with_value_cache_size(16),
        );
        let fixture = fixture(name, shape);
        let ks = KeySpace(0);
        let keys = vec![vec![1u8, 2, 3, 4], vec![5u8, 6, 7, 8]];
        {
            let db = fixture.open();
            db.write_batch(vec![put(&keys[0], 1), put(&keys[1], 2)])
                .expect("write");
            db.drain().expect("drain");
            db.shutdown().expect("shutdown");
        }
        let mut db = fixture.open();
        let expected = vec![
            Some(Bytes::from(vec![1u8; 8])),
            Some(Bytes::from(vec![2u8; 8])),
        ];
        let before = db.core.reads.live_read_submissions_for_test();
        assert_eq!(db.get_many(ks, &keys).unwrap(), expected, "{name}");
        let fetched = db.core.reads.live_read_submissions_for_test();
        assert!(fetched > before, "{name}: a cold cache asks an owner");
        assert_eq!(db.get_many(ks, &keys).unwrap(), expected, "{name}");
        assert_eq!(
            db.core.reads.live_read_submissions_for_test(),
            fetched,
            "{name}: the batch refilled the cache"
        );
    }
}

/// Wait until `key` reads `value` through the public path: a write becomes
/// visible (index row and resident value) only when it publishes, and that is
/// the state the assertions below need. Waits on observed progress, never a
/// fixed sleep.
fn wait_visible(db: &mut RemoteDatabase, ks: KeySpace, key: &[u8], value: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while db.get(ks, key).expect("read").as_deref() != Some(value) {
        db.core.ensure_healthy().expect("owner append failed");
        assert!(
            Instant::now() < deadline,
            "the write to {key:?} did not become visible",
        );
        std::thread::yield_now();
    }
}

#[test]
fn a_checkpoint_read_serves_the_as_of_value_without_refilling() {
    let fixture = fixture("remote-cache-checkpoint", cached_shape(16));
    let ks = KeySpace(0);
    let mut db = fixture.open();
    db.write_batch(vec![put(&key(1), 1)]).expect("first write");
    wait_visible(&mut db, ks, &key(1), &[1; 8]);
    let checkpoint = db.checkpoint().expect("checkpoint");
    db.write_batch(vec![put(&key(1), 2)]).expect("second write");
    wait_visible(&mut db, ks, &key(1), &[2; 8]);
    // Only the native per-cell LRU (holding the newer value) and the owners can
    // answer now.
    db.clear_read_cache();

    let before = owner_fetches(&db);
    assert_eq!(
        db.get_at(ks, &key(1), &checkpoint).unwrap().as_deref(),
        Some(&[1u8; 8][..]),
        "the latched read sees the value as of its cut, not the newer resident one",
    );
    assert_eq!(
        owner_fetches(&db),
        before + 1,
        "the as-of value came from its owner",
    );
    assert_eq!(
        db.get(ks, &key(1)).unwrap().as_deref(),
        Some(&[2u8; 8][..]),
        "the live read still sees the newer value",
    );
    assert_eq!(
        owner_fetches(&db),
        before + 1,
        "a checkpoint read did not seed the LRU with its as-of value",
    );
}

#[test]
fn a_refused_write_leaves_no_resident_value() {
    let fixture = fixture("remote-cache-refused", cached_shape(16));
    let ks = KeySpace(0);
    let mut db = fixture.open();
    // The fixture admits at most 2048 encoded bytes per batch.
    db.write_batch(vec![Mutation::Put {
        keyspace: ks,
        key: Bytes::copy_from_slice(&key(1)),
        value: Bytes::from(vec![7; 8192]),
    }])
    .expect_err("an oversized member is refused before admission");
    assert_eq!(
        db.get(ks, &key(1)).unwrap(),
        None,
        "a write that never published leaves nothing readable",
    );
    db.write_batch(vec![put(&key(1), 8)]).expect("write");
    db.drain().expect("drain");
    assert_eq!(
        db.get(ks, &key(1)).unwrap().as_deref(),
        Some(&[8u8; 8][..]),
        "the next write is served from its own value",
    );
}

/// The observable reads of the mixed workload, in call order.
fn mixed_reads(db: &Arc<Db>) -> Vec<String> {
    let ks = db.ks("root");
    let mut seen = Vec::new();
    for cell in 0..8u32 {
        seen.push(format!("get {cell}: {:?}", db.get(ks, &key(cell)).unwrap()));
    }
    for cell in 0..8u32 {
        seen.push(format!(
            "exists {cell}: {:?}",
            db.exists(ks, &key(cell)).unwrap()
        ));
    }
    let mut scanned = Vec::new();
    for row in db.iterator(ks) {
        let (key, value) = row.expect("iterate");
        scanned.push(format!("{:?}={:?}", key.as_ref(), value.as_ref()));
    }
    seen.push(format!("scan: {scanned:?}"));
    seen
}

/// Writes, overwrites, a delete, a range drop, batch reads and scans: one
/// shape-independent workload both databases run.
fn mixed_workload(db: &Arc<Db>) -> Vec<String> {
    let ks = db.ks("root");
    let mut seen = Vec::new();
    for cell in 0..8u32 {
        db.insert(ks, key(cell), vec![cell as u8; 8]).unwrap();
    }
    seen.extend(mixed_reads(db));
    db.insert(ks, key(1), vec![0xAA; 8]).unwrap();
    db.remove(ks, key(2)).unwrap();
    let keys: Vec<Vec<u8>> = (0..8u32).map(key).collect();
    let batch: Vec<_> = db
        .multi_get(ks, &keys)
        .into_iter()
        .map(|value| format!("{:?}", value.expect("multi_get")))
        .collect();
    seen.push(format!("multi_get: {batch:?}"));
    let (from, to) = {
        let descriptor = db.shape().ks(ks);
        (
            descriptor.cell_range(&CellId::Integer(0)).0,
            descriptor.cell_range(&CellId::Integer(3)).1,
        )
    };
    db.drop_cells_in_range(ks, &from, &to).unwrap();
    seen.extend(mixed_reads(db));
    seen
}

#[test]
fn a_cached_and_an_uncached_database_answer_identically() {
    let cached = fixture("remote-cache-on", cached_shape(16));
    let uncached = fixture("remote-cache-off", cached_shape(0));
    let cached_db = open(&cached);
    let uncached_db = open(&uncached);
    let cached_seen = mixed_workload(&cached_db);
    let uncached_seen = mixed_workload(&uncached_db);
    assert_eq!(
        cached_seen, uncached_seen,
        "cache-on and cache-off answer the same through the workload",
    );

    // Reopen both: the cache is empty again and must not change an answer.
    drop(cached_db);
    drop(uncached_db);
    let cached_reopened = open(&cached);
    let uncached_reopened = open(&uncached);
    let cached_after = mixed_reads(&cached_reopened);
    let uncached_after = mixed_reads(&uncached_reopened);
    assert_eq!(
        cached_after, uncached_after,
        "cache-on and cache-off answer the same after a reopen",
    );
    assert_eq!(
        cached_after,
        mixed_reads(&cached_reopened),
        "a second read of the reopened database is stable",
    );
}

/// After a flush folds the dirty overlay into a blob and unloads the cell, a
/// cut covering the flushed prefix serves the resident value from the LRU with
/// no owner round trip, as native `Db::get` does.
#[test]
fn an_unloaded_cell_serves_its_resident_value() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("remote-cache-unloaded").expect("scratch directory"),
        2,
        128,
        cached_shape(16),
        2,
        // Every dirty cell is stale: the next snapshot pass flushes and unloads.
        |config| config.index.snapshot_unload_threshold = 0,
        |_| {},
    );
    let ks = KeySpace(0);
    let mut db = fixture.open();
    db.write_batch(vec![put(&key(1), 1)]).expect("write");
    db.drain().expect("drain");
    db.core.wait_settled().expect("settled");
    db.flush_index()
        .expect("flush the dirty cell into an index blob");
    let cell = fixture.shape.ks(ks).cell_id(&key(1));
    assert_eq!(
        db.core
            .table
            .large_table()
            .entry_state_for_test(db.core.table.contexts().ks_context(ks), &cell,),
        "Unloaded",
        "premise: the flush unloaded the cell and kept its value LRU",
    );

    // Drop the derivative position cache so the read cannot answer from it.
    let published = db.stats().published_batches;
    super::pipeline_tests::wait_publication_tails(&db.core, published);
    db.clear_read_cache();
    let before = owner_fetches(&db);
    assert_eq!(
        db.get(ks, &key(1)).unwrap().as_deref(),
        Some(&[1u8; 8][..]),
        "the read answers the resident value the unloaded cell still holds",
    );
    assert_eq!(
        owner_fetches(&db),
        before,
        "the unloaded cell's resident value needs no owner fetch",
    );
    assert!(db.exists(ks, &key(1)).unwrap(), "the key is present",);
    assert_eq!(
        owner_fetches(&db),
        before,
        "exists is answered by the index alone, with no owner fetch",
    );
}

/// The same shape with a relocation filter: a filter drop removes the key and
/// its resident value too, so a read cannot resurrect it after unload.
fn filtered_shape(cache: usize) -> KeyShape {
    KeyShape::new_single_config(
        4,
        4,
        KeyType::uniform(4),
        KeySpaceConfig::new()
            .with_value_cache_size(cache)
            .with_relocation_filter(|_, _| Decision::Keep),
    )
}

/// A batch whose keys all live in unloaded cells answers every slot from the
/// resident value cache and touches no owner.
#[test]
fn a_batch_of_unloaded_cells_answers_from_the_cache() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("remote-cache-batch-unloaded").expect("scratch directory"),
        2,
        128,
        cached_shape(16),
        2,
        // Every dirty cell is stale: the forced pass flushes and unloads.
        |config| config.index.snapshot_unload_threshold = 0,
        |_| {},
    );
    let ks = KeySpace(0);
    let db = open(&fixture);
    for cell in [1u32, 2] {
        db.insert(ks, key(cell), vec![cell as u8; 8])
            .expect("write");
    }

    let core = db.remote_for_test().write_core();
    core.wait_settled().expect("settled");
    let table = db.remote_for_test().hybrid_table();
    core.flush_index()
        .expect("flush the dirty cell into an index blob");
    for cell in [1u32, 2] {
        let entry = fixture.shape.ks(ks).cell_id(&key(cell));
        assert_eq!(
            table
                .large_table()
                .entry_state_for_test(table.contexts().ks_context(ks), &entry),
            "Unloaded",
            "premise: the forced flush unloaded cell {cell} and kept its value LRU",
        );
    }

    let remote = db.remote_for_test();
    remote.cache.clear();
    let cut = remote.published_cut().unwrap();
    let keys = [key(1), key(2)];
    for key in &keys {
        match table.get_value(ks, key, cut) {
            Ok(Some(ResolvedValue::Resident { value, .. })) => assert_eq!(
                value.len(),
                8,
                "premise: the unloaded cell's resident value is the written value"
            ),
            other => panic!("premise: key {key:?} has a resident value, got {other:?}"),
        }
    }
    let submissions = remote.live_read_submission_count();
    let fetches = remote.reader.cache_misses();
    let values = db.multi_get(ks, &keys);
    for (slot, cell) in [1u8, 2].into_iter().enumerate() {
        assert_eq!(
            values[slot].as_ref().unwrap().as_deref(),
            Some([cell; 8].as_slice()),
            "the unloaded cell's resident value is served",
        );
    }
    assert_eq!(
        remote.reader.cache_misses() - fetches,
        0,
        "the resident unloaded cells needed no owner fetch",
    );
    assert_eq!(
        remote.live_read_submission_count() - submissions,
        0,
        "no batched owner read was submitted",
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A mixed batch serves the resident value and fetches the misses in one
/// batched owner read per owner. Both owners are covered, duplicate keys are
/// folded into the same batch, and an absent key costs nothing.
#[test]
fn a_mixed_batch_fetches_each_owner_once_for_the_misses_only() {
    let fixture = fixture("remote-cache-batch-mixed", cached_shape(16));
    let ks = KeySpace(0);
    let db = open(&fixture);
    for cell in 0..4u32 {
        on_owner(cell % 2, || db.insert(ks, key(cell), vec![cell as u8; 8])).expect("write");
    }
    db.wait_for_background_threads_to_finish()
        .expect("shut down before the reopen");
    let db = open(&fixture);
    // The reopen leaves the LRU and the derivative cache empty. Read one key so
    // it is the only resident value; the other keys are misses.
    assert_eq!(
        db.get(ks, &key(0)).unwrap().as_deref(),
        Some(&[0u8; 8][..]),
        "the reopened value is fetched and refills the LRU",
    );
    let remote = db.remote_for_test();
    remote.cache.clear();
    let cut = remote.published_cut().unwrap();
    let misses: Vec<Vec<u8>> = (1..4u32).map(key).collect();
    let owners: BTreeSet<u32> = misses
        .iter()
        .map(|key| match remote.hybrid_table().get_value(ks, key, cut) {
            Ok(Some(ResolvedValue::Position(position))) => {
                remote
                    .hybrid_table()
                    .locations()
                    .resolve(position.location_id())
                    .expect("the position names a location")
                    .partition
            }
            other => panic!("premise: key {key:?} has an owner position, got {other:?}"),
        })
        .collect();
    assert!(
        owners.len() >= 2,
        "premise: the misses span both owners, got {owners:?}",
    );

    let submissions = remote.live_read_submission_count();
    let fetches = remote.reader.cache_misses();
    let keys: Vec<Vec<u8>> = (0..4u32).map(key).chain(std::iter::once(key(9))).collect();
    let values = db.multi_get(ks, &keys);
    for (slot, cell) in (0..4u32).enumerate() {
        assert_eq!(
            values[slot].as_ref().unwrap().as_deref(),
            Some([cell as u8; 8].as_slice()),
            "slot {slot} is the value cell {cell} wrote",
        );
    }
    assert!(
        values[4].as_ref().unwrap().is_none(),
        "an absent key answers not-found",
    );
    assert_eq!(
        remote.reader.cache_misses() - fetches,
        misses.len() as u64,
        "only the misses touched an owner, the resident key did not",
    );
    assert_eq!(
        remote.live_read_submission_count() - submissions,
        owners.len() as u64,
        "the misses went out as one batched read per owner",
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The live batch answers exactly what native `multi_get` answers for the same
/// data, with the cache on and off. Native runs one `Db::get` per key, so the
/// batch result is per-slot and order-preserving, duplicates included.
#[test]
fn a_batch_matches_native_multi_get_with_the_cache_on_and_off() {
    /// Puts, an overwrite, a remove, then a batch with duplicates and an absent
    /// key: the whole per-slot answer, formatted for comparison.
    fn workload(db: &Arc<Db>) -> Vec<String> {
        let ks = db.ks("root");
        for cell in 0..4u32 {
            db.insert(ks, key(cell), vec![cell as u8; 8]).expect("put");
        }
        db.insert(ks, key(1), vec![0xAA; 8]).expect("overwrite");
        db.remove(ks, key(2)).expect("remove");
        let keys: Vec<Vec<u8>> = [0u32, 1, 2, 3, 9, 1].into_iter().map(key).collect();
        db.multi_get(ks, &keys)
            .into_iter()
            .map(|value| format!("{:?}", value.expect("multi_get")))
            .collect()
    }

    let cached = fixture("remote-cache-batch-parity-on", cached_shape(16));
    let uncached = fixture("remote-cache-batch-parity-off", cached_shape(0));
    let cached_db = open(&cached);
    let uncached_db = open(&uncached);
    let native_dir = tempdir::TempDir::new("native-cache-batch-parity").expect("scratch directory");
    let native = Db::open_native(
        native_dir.path(),
        cached_shape(0),
        Arc::new(crate::config::Config::small()),
        super::tests::recovery_metrics(),
    )
    .expect("open native");
    let expected = workload(&native);
    assert_eq!(
        workload(&cached_db),
        expected,
        "the cache-on hybrid answers every batch slot like native multi_get",
    );
    assert_eq!(
        workload(&uncached_db),
        expected,
        "the cache-off hybrid answers every batch slot like native multi_get",
    );
}

/// Per-key live semantics of a batch: a slot never returns a state older than
/// the newest one published when the call started. Keys are published with
/// increasing values, then removed. A slot may observe a concurrent overwrite
/// or the remove (the value it returns was visible when the call started), but
/// a slot never rewinds, and a completed remove before the call answers
/// not-found.
#[test]
fn a_concurrent_overwrite_and_remove_never_rewinds_a_batch_slot() {
    const LAST: u64 = 64;
    const READS: usize = 4_000;
    let fixture = fixture("remote-cache-batch-race", cached_shape(16));
    let ks = KeySpace(0);
    let db = open(&fixture);
    let raw = key(0);
    db.insert(ks, raw.clone(), 0u64.to_be_bytes().to_vec())
        .expect("seed");
    let floor = AtomicU64::new(0);
    let removed = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let db = &db;
        let raw = &raw;
        let floor = &floor;
        let removed = &removed;
        let writer = scope.spawn(move || {
            for sequence in 1..=LAST {
                db.insert(ks, raw.clone(), sequence.to_be_bytes().to_vec())
                    .expect("overwrite");
                // The value is installed before the acknowledgement returns, so
                // `floor` only names a value every later read can see.
                floor.store(sequence, Ordering::Release);
            }
            db.remove(ks, raw.clone()).expect("remove");
            removed.store(true, Ordering::Release);
        });
        let reader = scope.spawn(move || {
            let mut last = 0u64;
            for _ in 0..READS {
                // Both facts are read before the call: a value at or above
                // `floor` was published, and a set `removed` completed first.
                let visible = floor.load(Ordering::Acquire);
                let removed_before = removed.load(Ordering::Acquire);
                let values = db.multi_get(ks, std::slice::from_ref(raw));
                let slot = values
                    .into_iter()
                    .next()
                    .expect("one slot")
                    .expect("batch read");
                if removed_before {
                    assert!(
                        slot.is_none(),
                        "a remove completed before the batch, yet the slot held {slot:?}",
                    );
                }
                let Some(value) = slot else {
                    continue;
                };
                let seen = u64::from_be_bytes(
                    value
                        .as_ref()
                        .try_into()
                        .expect("the fixture publishes eight-byte values"),
                );
                assert!(
                    seen >= visible,
                    "a batch slot returned {seen} older than the value {visible} visible when the call started",
                );
                assert!(
                    seen >= last,
                    "batch slots regressed from {last} to {seen}",
                );
                last = seen;
            }
        });
        writer.join().expect("the writer thread must not panic");
        reader.join().expect("the reader thread must not panic");
    });
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A relocation-filtered keyspace hides a dropped key: the filter drop removes
/// the dropped key's resident value too.
#[test]
fn a_filtered_keyspace_batch_stays_index_first() {
    let fixture = fixture("remote-cache-batch-filtered", filtered_shape(16));
    let ks = KeySpace(0);
    let db = open(&fixture);
    let raw = key(1);
    db.insert(ks, raw.clone(), vec![7; 8]).expect("write");
    assert_eq!(
        db.multi_get(ks, std::slice::from_ref(&raw))[0]
            .as_ref()
            .unwrap()
            .as_deref(),
        Some(&[7u8; 8][..]),
        "the published value is readable",
    );

    let table = db.remote_for_test().hybrid_table();
    // A latched index walk never consults the value LRU, so it names the member
    // position even though the published value is still resident.
    let mut caches = IndexIterCaches::new();
    let mut cell = table.ks_desc(ks).first_cell();
    let mut previous = None;
    let position = loop {
        let entry = table
            .next_entry(
                ks,
                cell,
                previous,
                &None,
                false,
                &mut caches,
                Some(table.live_cut()),
            )
            .expect("index walk")
            .expect("the published key has an index entry");
        cell = entry.cell.expect("an index entry names its cell");
        if entry.key.as_ref() == raw.as_slice() {
            match entry.value {
                ResolvedValue::Position(position) => break position,
                other => panic!("a latched walk answered from the value cache: {other:?}"),
            }
        }
        previous = Some(entry.key);
    };
    let cell = table.shape().ks(ks).cell_id(&raw);
    let location = *table
        .locations()
        .resolve(position.location_id())
        .expect("the position names a location");
    let target = [(
        location.partition,
        location.generation,
        position.offset() + 1,
    )];
    table
        .relocation_apply(ks, &cell, RelocationApply::Drop, &target)
        .expect("filter drop");

    let submissions = db.remote_for_test().live_read_submission_count();
    assert!(
        db.multi_get(ks, std::slice::from_ref(&raw))[0]
            .as_ref()
            .unwrap()
            .is_none(),
        "a filtered drop answers not-found without serving a stale resident value",
    );
    assert_eq!(
        db.remote_for_test().live_read_submission_count(),
        submissions,
        "the filtered batch resolved at the index with no owner read",
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

/// One owner that stops answering costs one page deadline per call: its keys
/// of later pages fail at once, while the other owner keeps serving.
#[test]
fn a_dead_owner_is_waited_for_once_per_multi_get() {
    // The warmed keys must stay resident while the call fills the live owner's
    // keys. The read cache places an entry in one of four ways of a set, so the
    // fixture's small budget loses a warmed key to a full set in some runs.
    let slot_fixture = Fixture::new_with_root(
        tempdir::TempDir::new("remote-cache-dead-owner").expect("scratch directory"),
        2,
        128,
        cached_shape(0),
        2,
        |config| config.read_cache_bytes = 8 * 1024 * 1024,
        |_| {},
    );
    let ks = KeySpace(0);
    // Three pages of 256 keys over all cells, so both owners hold some.
    let keys: Vec<Vec<u8>> = (0..768u32)
        .map(|index| (index.reverse_bits()).to_be_bytes().to_vec())
        .collect();
    {
        let db = open(&slot_fixture);
        for (index, key) in keys.iter().enumerate() {
            db.insert(ks, key.clone(), vec![(index % 251) as u8; 8])
                .expect("write");
        }
        db.wait_for_background_threads_to_finish()
            .expect("shut down before the reopen");
    }
    let db = open(&slot_fixture);
    let reader = &db.remote_for_test().reader;
    let owners = owners_of(&db, &keys);
    // The first keys of each page are read before the owner dies, twice so that
    // the read cache admits them.
    let cached = |index: usize| index % 256 < 8;
    for index in (0..keys.len()).filter(|&index| cached(index)) {
        for _ in 0..2 {
            db.get(ks, &keys[index]).expect("warm the read cache");
        }
    }
    let hits = reader.cache_hits();
    db.get(ks, &keys[0]).expect("read a warm key");
    assert_eq!(
        reader.cache_hits(),
        hits + 1,
        "the read cache holds the key"
    );
    reader.set_dead_owner_for_test(Some(1));
    let values = db.multi_get(ks, &keys);
    assert_eq!(
        reader.dead_owner_batches_for_test(),
        1,
        "neither the retry nor later pages ask the dead owner"
    );
    reader.set_dead_owner_for_test(None);
    for (index, value) in values.iter().enumerate() {
        if owners[index] == 1 && !cached(index) {
            assert!(value.is_err(), "key {index} needed the dead owner");
        } else {
            assert_eq!(
                value
                    .as_ref()
                    .unwrap_or_else(|error| panic!(
                        "key {index} of owner {} is cached or of the live owner: {error:?}",
                        owners[index]
                    ))
                    .as_deref(),
                Some([(index % 251) as u8; 8].as_slice()),
                "key {index}"
            );
        }
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The owner of each key's value, from the index. Call it before the keys are
/// read: a cached value names no owner.
fn owners_of(db: &Db, keys: &[Vec<u8>]) -> Vec<usize> {
    let remote = db.remote_for_test();
    let table = remote.hybrid_table();
    let cut = table.live_cut();
    keys.iter()
        .map(|key| {
            let resolved = table.resolve_value(KeySpace(0), key, cut).expect("index");
            let Some(ResolvedValue::Position(position)) = resolved else {
                panic!("a loaded value instead of a position");
            };
            remote
                .reader
                .owner_to_fetch(KeySpace(0), position, false)
                .expect("not cached yet")
        })
        .collect()
}

#[test]
fn a_wait_for_the_rings_of_one_owner_fails_only_its_keys() {
    let slot_fixture = Fixture::new_with_root(
        tempdir::TempDir::new("remote-cache-owner-rings").expect("scratch directory"),
        2,
        128,
        cached_shape(0),
        2,
        |config| config.timeout = Duration::from_secs(2),
        |_| {},
    );
    let ks = KeySpace(0);
    // Three pages over all cells, so both owners hold some of each.
    let keys: Vec<Vec<u8>> = (0..768u32)
        .map(|index| (index.reverse_bits()).to_be_bytes().to_vec())
        .collect();
    {
        let db = open(&slot_fixture);
        for (index, key) in keys.iter().enumerate() {
            db.insert(ks, key.clone(), vec![(index % 251) as u8; 8])
                .expect("write");
        }
        db.wait_for_background_threads_to_finish()
            .expect("shut down before the reopen");
    }
    let db = open(&slot_fixture);
    let reader = &db.remote_for_test().reader;
    let owners = owners_of(&db, &keys);
    // Reads of owner 0 that do not end hold every ring it may claim: a page
    // with its keys times out waiting, and the deadline names no owner.
    let held = reader.service_for_test().hold_rings_for_test(0);
    let values = db.multi_get(ks, &keys);
    drop(held);
    for (index, value) in values.iter().enumerate() {
        if owners[index] == 0 {
            assert!(value.is_err(), "key {index} needed a ring of owner 0");
        } else {
            assert_eq!(
                value
                    .as_ref()
                    .expect("owner 1 reads over its own rings")
                    .as_deref(),
                Some([(index % 251) as u8; 8].as_slice()),
                "key {index}"
            );
        }
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A short read of a page re-reads each key, and counts one read error.
#[test]
fn a_short_read_in_a_multi_get_page_fails_no_other_key() {
    let slot_fixture = fixture("remote-cache-short-page", cached_shape(0));
    let ks = KeySpace(0);
    {
        let db = open(&slot_fixture);
        for cell in 1..=4u32 {
            db.insert(ks, key(cell), vec![cell as u8; 8])
                .expect("write");
        }
        db.wait_for_background_threads_to_finish()
            .expect("shut down before the reopen");
    }
    let db = open(&slot_fixture);
    let service = db.remote_for_test().reader.service_for_test();
    let keys = [key(1), key(2), key(3), key(4)];
    service.arm_next_completion_result_for_test(512);
    let values = db.multi_get(ks, &keys);
    for (slot, cell) in [1u8, 2, 3, 4].into_iter().enumerate() {
        assert_eq!(
            values[slot].as_ref().unwrap().as_deref(),
            Some([cell; 8].as_slice()),
            "the key is read again after the short page read"
        );
    }
    assert_eq!(
        service.read_errors_for_test(),
        1,
        "the short read is counted"
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A failed batched fetch re-reads every slot through the scalar path, so a
/// retired member or another read error fails only its own key. A deadline
/// fails the keys of its page as they are: the re-reads would wait it out once
/// per slot. Keys answered without that page keep their values.
#[test]
fn a_failed_batch_page_falls_back_per_slot_and_a_deadline_fails_its_keys() {
    let slot_fixture = fixture("remote-cache-batch-fallback", cached_shape(16));
    let ks = KeySpace(0);
    let db = open(&slot_fixture);
    for cell in 1..=4u32 {
        db.insert(ks, key(cell), vec![cell as u8; 8])
            .expect("write");
    }
    db.wait_for_background_threads_to_finish()
        .expect("shut down before the reopen");
    // The reopen leaves the LRU and the derivative cache cold, so each batch
    // must reach the injected batched-fetch failure.
    let db = open(&slot_fixture);
    let reader = &db.remote_for_test().reader;

    // (a) A retired member: every slot answers through the scalar path.
    let keys = [key(1), key(2)];
    reader.set_read_many_fault_for_test(Some(io::ErrorKind::NotFound));
    let values = db.multi_get(ks, &keys);
    reader.set_read_many_fault_for_test(None);
    for (slot, cell) in [1u8, 2].into_iter().enumerate() {
        assert_eq!(
            values[slot].as_ref().unwrap().as_deref(),
            Some([cell; 8].as_slice()),
            "the scalar fallback answers slot {slot}",
        );
    }

    // (b) A deadline fails the slots of the page. Cells 3 and 4 are still
    // cold: (a) read only cells 1 and 2, which are resident now.
    let keys = [key(3), key(4), key(1)];
    reader.set_read_many_fault_for_test(Some(io::ErrorKind::TimedOut));
    let values = db.multi_get(ks, &keys);
    reader.set_read_many_fault_for_test(None);
    for (slot, value) in values.iter().take(2).enumerate() {
        assert!(value.is_err(), "a page deadline fails slot {slot}");
    }
    assert_eq!(
        values[2].as_ref().unwrap().as_deref(),
        Some([1; 8].as_slice()),
        "a resident value needs no page and keeps its answer"
    );
    let keys = [key(3), key(4)];

    // (c) Any other read error falls back too. (b) fetched nothing, so cells 3
    // and 4 are still cold.
    reader.set_read_many_fault_for_test(Some(io::ErrorKind::PermissionDenied));
    let values = db.multi_get(ks, &keys);
    reader.set_read_many_fault_for_test(None);
    for (slot, cell) in [3u8, 4].into_iter().enumerate() {
        assert_eq!(
            values[slot].as_ref().unwrap().as_deref(),
            Some([cell; 8].as_slice()),
            "the scalar fallback answers slot {slot}",
        );
    }

    // (d) The cut batch has the same rule. The write filled the read cache: its
    // values answer past a page deadline, and without them both keys fail.
    let cut_fixture = fixture("remote-cache-batch-fallback-cut", cached_shape(0));
    let mut cut_db = cut_fixture.open();
    cut_db
        .write_batch(vec![put(&key(1), 1), put(&key(2), 2)])
        .expect("write");
    cut_db.drain().expect("drain");
    let cut = cut_db.core.table.current();
    cut_db
        .reader
        .set_read_many_fault_for_test(Some(io::ErrorKind::TimedOut));
    let outcome = cut_db
        .get_many_at_cut(ks, &[key(1), key(2)], cut, None, false)
        .expect("a page deadline leaves the call answered");
    for (slot, cell) in [1u8, 2].into_iter().enumerate() {
        assert_eq!(
            outcome[slot].as_ref().unwrap().as_deref(),
            Some([cell; 8].as_slice()),
            "the read cache answers cut slot {slot}",
        );
    }
    cut_db.clear_read_cache();
    let outcome = cut_db
        .get_many_at_cut(ks, &[key(1), key(2)], cut, None, false)
        .expect("a page deadline leaves the call answered");
    assert!(
        outcome.iter().all(Result::is_err),
        "a page deadline fails the keys of its page"
    );
    cut_db
        .reader
        .set_read_many_fault_for_test(Some(io::ErrorKind::NotFound));
    let outcome = cut_db.get_many_at_cut(ks, &[key(1), key(2)], cut, None, false);
    cut_db.reader.set_read_many_fault_for_test(None);
    let values = outcome.expect("a member error leaves the cut batch answered");
    for (slot, cell) in [1u8, 2].into_iter().enumerate() {
        assert_eq!(
            values[slot].as_ref().unwrap().as_deref(),
            Some([cell; 8].as_slice()),
            "the scalar fallback answers cut slot {slot}",
        );
    }

    db.wait_for_background_threads_to_finish().unwrap();
    cut_db.shutdown().unwrap();
}
