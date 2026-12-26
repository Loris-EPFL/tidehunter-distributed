//! Relocation must re-point an entry that lives only in the cell's on-disk
//! levels. `IndexTable::apply_update` searches only the in-memory table, so a
//! post-promote `[INVALID, L1]` cell (or a sharded one) hides every entry from
//! the compare-and-set unless the pass pre-loads the L1/shard rows first, as
//! native `flusher.rs` `handle_command` does before `RelocationUpdates::apply`.
//!
//! The fixture makes that state deterministic instead of incidental: with
//! `l0_max_entries = 2` the single cell of the one-key-space shape promotes to
//! L1 on its first store (`[INVALID, L1]`) and unloads, so nothing of it is in
//! memory when the pass runs.
//!
//! Negative control (mutation run): delete the L1/shard pre-load in
//! `TableInner::relocation_apply`;
//! `a_promoted_l1_entry_is_repointed_before_its_file_is_retired` fails because
//! the entry keeps its old address while the file that holds it is retired.

use super::super::pipeline_tests::{Fixture, newest_cut};
use super::super::retained_generation_tests::{FILE, FRAGMENT, VALUE, WRITES, key, shape};
use crate::distributed::codec::BatchLimits;
use crate::distributed::group::GroupLimits;
use crate::distributed::sui::Db;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

/// Bound of every coordinator and owner operation; only a stuck operation
/// turns into a failure, no test relies on it expiring.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(60);
/// The key whose old address the pass must move. Its first write is the first
/// frame of the serving stream, so it sits in WAL file 0.
const KEY: u64 = 0;

/// The eager fixture with one promotion trigger: every cell holding more than
/// two keys flushes as L1 rather than as L0.
fn promoted_fixture() -> Fixture {
    fixture_with_shards(None)
}

/// [`promoted_fixture`]; with `shard_threshold` the promoted L1 is sharded.
fn fixture_with_shards(shard_threshold: Option<usize>) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("hybrid-promoted-l1").expect("temp dir"),
        1,
        8192,
        shape(),
        32,
        move |config| {
            if shard_threshold.is_some() {
                config.index.index_auto_shard_threshold = shard_threshold;
            }
            // Zero stale window: every dirty cell is flushed by `flush_index`,
            // so the promotion happens on that store and is observable.
            config.index.snapshot_unload_threshold = 0;
            config.index.relocation_max_reclaim_pct = 100;
            config.index.l0_max_entries = Some(2);
            config.storage.batch_limits = BatchLimits {
                max_operations: 32,
                max_encoded_bytes: 64 * 1024,
            };
            config.storage.group_limits = GroupLimits {
                max_batches: 32,
                max_encoded_bytes: 256 * 1024,
            };
            config.storage.fragment_bytes = FRAGMENT;
            config.storage.wal_file_bytes = FILE;
            config.timeout = OPERATION_TIMEOUT;
        },
        |_| {},
    )
}

fn open(fixture: &Fixture) -> Arc<Db> {
    Db::open_remote_local_fixture(
        &fixture.authority(),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .expect("open")
}

/// Writes the data set, then certifies and stores it: the store's flush
/// promotes the single cell to L1 and unloads it.
fn fill_and_promote(db: &Arc<Db>) {
    let ks = db.ks("a");
    for sequence in 0..WRITES {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), vec![(sequence % 251) as u8; VALUE]);
        batch.commit().expect("write");
    }
    // The Stop above the data set gives the pass a whole-file target.
    super::retained_generation_tests::stop_marker(db);
    let core = db.remote_for_test().write_core();
    core.flush_durable().expect("certify the data set");
    core.flush_index().expect("promote store");
}

/// Sorted WAL file indexes of `generation` on owner `owner`.
fn wal_files(fixture: &Fixture, owner: usize, generation: u64) -> Vec<u64> {
    let directory = fixture
        .owner_database_root(owner)
        .join(format!("epoch_{generation:016x}"));
    let mut files: Vec<u64> = fs::read_dir(directory)
        .expect("owner generation directory")
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            u64::from_str_radix(name.strip_prefix("wal_")?, 16).ok()
        })
        .collect();
    files.sort_unstable();
    files
}

/// A checkpoint's as-of entry lives only in the cell's on-disk level, under
/// newer writes and a delete that live in memory. The pass re-points that older
/// version too, so the checkpoint keeps reading it after its file is gone.
fn a_checkpoint_keeps_promoted_values_under_newer_writes(shard_threshold: Option<usize>) {
    let fixture = fixture_with_shards(shard_threshold);
    let db = open(&fixture);
    let generation = db.remote_for_test().write_core().epoch;
    let ks = db.ks("a");
    fill_and_promote(&db);
    let (cut, pin) = db.remote_for_test().hybrid_table().pin_checkpoint();
    let mut batch = db.write_batch();
    batch.write(ks, key(KEY), vec![0xEE; VALUE]);
    batch.delete(ks, key(KEY + 1));
    batch.commit().expect("write above the checkpoint");
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify the writes above the checkpoint");

    let report = db
        .remote_for_test()
        .relocation_pass(false, &AtomicBool::new(false))
        .expect("relocation pass");
    assert!(!report.deferred, "{report:?}");
    assert!(
        !wal_files(&fixture, 0, generation).contains(&0),
        "premise: file 0 was reclaimed: {report:?}"
    );
    for sequence in 0..WRITES {
        let read = super::super::pipeline_tests::read_at_cut(
            db.remote_for_test(),
            ks,
            &key(sequence),
            cut,
        )
        .expect("checkpoint read");
        assert_eq!(
            read.map(|bytes| bytes.to_vec()),
            Some(vec![(sequence % 251) as u8; VALUE]),
            "key {sequence} at the checkpoint"
        );
    }
    drop(pin);
    db.wait_for_background_threads_to_finish().expect("settle");
    drop(fixture);
}

#[test]
fn a_checkpoint_keeps_its_l1_values_under_newer_writes_across_a_pass() {
    a_checkpoint_keeps_promoted_values_under_newer_writes(None);
}

#[test]
fn a_checkpoint_keeps_its_sharded_values_under_newer_writes_across_a_pass() {
    a_checkpoint_keeps_promoted_values_under_newer_writes(Some(1024));
}

/// The pass copies the promoted cell's as-of entry, re-points it and stores
/// the re-point; the file that held the old position is reclaimed only after
/// that, so the entry never names a retired file.
#[test]
fn a_promoted_l1_entry_is_repointed_before_its_file_is_retired() {
    let fixture = promoted_fixture();
    let db = open(&fixture);
    let generation = db.remote_for_test().write_core().epoch;
    let ks = db.ks("a");
    fill_and_promote(&db);
    let before = db
        .remote_for_test()
        .hybrid_table()
        .get(ks, &key(KEY), newest_cut())
        .expect("index read")
        .expect("the promoted cell holds every key");
    let old_file = before.offset() / FILE;
    let before_generation = db
        .remote_for_test()
        .hybrid_table()
        .locations()
        .resolve(before.location_id())
        .expect("the position names a location")
        .generation;
    assert_eq!(
        before_generation, generation,
        "premise: the entry is in the serving stream"
    );
    assert_eq!(old_file, 0, "premise: the first write is in WAL file 0");
    assert!(
        wal_files(&fixture, 0, generation).contains(&old_file),
        "premise: file 0 exists before the pass"
    );

    let report = db
        .remote_for_test()
        .relocation_pass(false, &AtomicBool::new(false))
        .expect("relocation pass");
    assert!(
        report.copied_survivors > 0,
        "the pass copied the promoted cell's survivors: {report:?}"
    );
    assert!(
        !report.deferred,
        "the pass stored its re-points: {report:?}"
    );

    let after = db
        .remote_for_test()
        .hybrid_table()
        .get(ks, &key(KEY), newest_cut())
        .expect("index read")
        .expect("the key stays indexed");
    assert!(
        after.location_id() != before.location_id()
            || after.offset() != before.offset()
            || after.len() != before.len(),
        "the promoted L1 entry was not re-pointed: {before:?} -> {after:?}"
    );
    assert_eq!(
        after.batch(),
        before.batch(),
        "a re-point keeps the logical version: {before:?} -> {after:?}"
    );
    assert!(
        !wal_files(&fixture, 0, generation).contains(&old_file),
        "the file below the advanced watermark was not reclaimed: {report:?}"
    );
    db.wait_for_background_threads_to_finish().expect("settle");
    drop(fixture);
}
