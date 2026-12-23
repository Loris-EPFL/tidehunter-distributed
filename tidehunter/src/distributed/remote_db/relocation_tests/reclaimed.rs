//! A key a relocation filter removed stays in an L1 index blob after its file is
//! deleted. Every read answers it absent, as native does for an unreachable
//! position, while a record missing above the retired start stays an error.

use super::*;
use crate::distributed::hybrid::table::ResolvedValue;
use crate::distributed::sui::DbIterator;
use std::ops::Range;

const WRITES: u64 = 130;

/// One owner whose single cell of `keyspaces` promotes to L1 and unloads on
/// every index store.
fn promoting_fixture(policy: &Arc<Policy>, keyspaces: &[&str]) -> Fixture {
    let mut fixture = Fixture::new(1, shape(policy, keyspaces));
    fixture.config.index.l0_max_entries = Some(2);
    fixture.config.index.snapshot_unload_threshold = 0;
    fixture
}

/// Writes two-member batches `sequences` to keyspace `a` and stores the index.
fn write_and_promote(db: &Arc<Db>, sequences: Range<u64>) {
    let a = db.ks("a");
    for sequence in sequences {
        write(db, sequence, &[a, a]);
    }
    let core = db.remote_for_test().write_core();
    core.flush_durable().unwrap();
    core.flush_index().unwrap();
}

/// The first sequence of WAL file 1, the Stop of a pass that reclaims file 0.
fn first_of_file_one(db: &Db) -> u64 {
    let a = db.ks("a");
    (0..WRITES)
        .find(|&sequence| address(db, a, sequence).offset >= FILE)
        .expect("the writes reach file 1")
}

/// Whether the index still names member 0 of `sequence` of keyspace `a`.
fn indexed(db: &Db, sequence: u64) -> bool {
    let table = db.remote_for_test().hybrid_table();
    table
        .get(db.ks("a"), &key(sequence, 0), table.live_cut())
        .unwrap()
        .is_some()
}

fn scanned(iterator: DbIterator) -> Vec<Vec<u8>> {
    iterator.map(|row| row.unwrap().0.to_vec()).collect()
}

fn keys(sequences: Range<u64>) -> Vec<Vec<u8>> {
    sequences
        .flat_map(|sequence| [key(sequence, 0), key(sequence, 1)])
        .collect()
}

/// Every read of keyspace `a` answers the sequences below `removed` absent and
/// those from `removed` to `end` present.
fn assert_removed_below(db: &Arc<Db>, removed: u64, end: u64, case: &str) {
    let a = db.ks("a");
    let mut wanted = Vec::new();
    let mut found = Vec::new();
    for sequence in 0..end {
        let key = key(sequence, 0);
        let expected = (sequence >= removed).then(|| value(sequence, 0));
        let read = db.get(a, &key).unwrap().map(|read| read.to_vec());
        assert_eq!(read, expected, "{case}: get {sequence}");
        assert_eq!(
            db.exists(a, &key).unwrap(),
            sequence >= removed,
            "{case}: exists {sequence}"
        );
        found.push(key);
        wanted.push(expected);
    }
    let page: Vec<_> = db
        .multi_get(a, &found)
        .into_iter()
        .map(|read| read.unwrap().map(|read| read.to_vec()))
        .collect();
    assert_eq!(page, wanted, "{case}: multi_get");
    assert_eq!(
        scanned(db.iterator(a)),
        keys(removed..end),
        "{case}: live iterator"
    );
    assert_eq!(
        scanned(db.checkpoint().iterator(a)),
        keys(removed..end),
        "{case}: checkpoint iterator"
    );
}

#[test]
fn a_reclaimed_l1_entry_reads_as_absent() {
    let policy = Policy::new();
    let fixture = promoting_fixture(&policy, &["a"]);
    let db = fixture.open();
    let a = db.ks("a");
    write_and_promote(&db, 0..WRITES);
    let generation = db.remote_for_test().write_core().epoch;
    let stop = first_of_file_one(&db);
    let before = db.checkpoint();
    policy.set(Some((stop, 0)), stop);
    observe(&db);
    assert!(
        !fixture.wal_file_exists(0, generation, 0),
        "premise: the pass reclaimed file 0"
    );
    assert!(
        indexed(&db, 0),
        "premise: the L1 entry of a removed key stays"
    );
    assert_eq!(
        scanned(before.iterator(a)),
        keys(stop..WRITES),
        "a checkpoint from before the pass"
    );
    assert_removed_below(&db, stop, WRITES, "after the pass");
    db.wait_for_background_threads_to_finish().unwrap();

    let db = fixture.open();
    assert_removed_below(&db, stop, WRITES, "after a reopen");
    // The next promotion drops what the pass reclaimed, and only that.
    write_and_promote(&db, WRITES..WRITES + 3);
    assert!(!indexed(&db, 0), "the promotion kept a reclaimed entry");
    assert!(indexed(&db, stop), "the promotion dropped a live entry");

    // A Stop in the new generation reclaims the whole old one, and the next
    // open trims it: its entries stay absent without a stored start.
    let serving = db.remote_for_test().write_core().epoch;
    assert_ne!(serving, generation, "premise: a new generation serves");
    policy.set(Some((WRITES, 0)), WRITES);
    // The budget of one pass is whole files: the second takes the partial
    // last file.
    observe(&db);
    observe(&db);
    assert!(
        !fixture.wal_file_exists(0, generation, 2),
        "premise: the old generation is reclaimed"
    );
    assert!(
        indexed(&db, stop),
        "premise: an L1 entry names the old generation"
    );
    assert_removed_below(&db, WRITES, WRITES + 3, "after the old generation");
    db.wait_for_background_threads_to_finish().unwrap();
    let db = fixture.open();
    assert!(
        !fixture.node_roots[0]
            .join(format!("epoch_{generation:016x}"))
            .exists(),
        "premise: the open trimmed the old generation"
    );
    assert_removed_below(&db, WRITES, WRITES + 3, "after the trim");
    db.wait_for_background_threads_to_finish().unwrap();
    drop(fixture);
}

/// A key moved twice during one read: the second address is reclaimed before it
/// is read, so only the third lookup finds the live copy. Native answers absent
/// only after a lookup repeats the position.
#[test]
fn a_key_moved_again_during_a_read_is_not_absent() {
    let policy = Policy::new();
    let fixture = promoting_fixture(&policy, &["a"]);
    let db = fixture.open();
    let a = db.ks("a");
    write_and_promote(&db, 0..WRITES);
    let stop = first_of_file_one(&db);
    let table = db.remote_for_test().hybrid_table();
    let position = |sequence| {
        table
            .get(a, &key(sequence, 0), table.live_cut())
            .unwrap()
            .expect("the written key is indexed")
    };
    // Two addresses the pass reclaims, and the live one of the key read.
    let (first, second, live) = (position(0), position(1), position(stop));
    policy.set(Some((stop, 0)), stop);
    observe(&db);

    let reader = db.remote_for_test().value_reader();
    let mut lookups = [second, live].into_iter();
    let read = reader
        .read_with_resolve(a, &key(stop, 0), first, || {
            Ok(lookups.next().map(ResolvedValue::Position))
        })
        .unwrap();
    assert_eq!(read.map(|read| read.to_vec()), Some(value(stop, 0)));
    let repeated = reader
        .read_with_resolve(a, &key(stop, 0), first, || {
            Ok(Some(ResolvedValue::Position(second)))
        })
        .unwrap();
    assert_eq!(repeated, None, "a reclaimed address the lookup repeats");
    db.wait_for_background_threads_to_finish().unwrap();
    drop(fixture);
}

#[test]
fn a_record_lost_above_the_retired_start_is_an_error() {
    let policy = Policy::new();
    let fixture = promoting_fixture(&policy, &["a"]);
    let db = fixture.open();
    let a = db.ks("a");
    write_and_promote(&db, 0..WRITES);
    let generation = db.remote_for_test().write_core().epoch;
    let stop = first_of_file_one(&db);
    policy.set(Some((stop, 0)), stop);
    observe(&db);
    db.wait_for_background_threads_to_finish().unwrap();
    std::fs::remove_file(
        fixture.node_roots[0]
            .join(format!("epoch_{generation:016x}"))
            .join(format!("wal_{:016x}", 1)),
    )
    .unwrap();

    let db = fixture.open();
    let lost = key(stop + 1, 0);
    let error = db.get(a, &lost).expect_err("get of a lost record");
    assert!(format!("{error:?}").contains("evicted"), "{error:?}");
    assert!(
        db.multi_get(a, &[&lost])[0].is_err(),
        "multi_get of a lost record"
    );
    assert!(
        db.iterator(a).any(|row| row.is_err()),
        "the live iterator passed a lost record"
    );
    assert!(
        db.checkpoint().iterator(a).any(|row| row.is_err()),
        "the checkpoint iterator passed a lost record"
    );
    assert_eq!(db.get(a, &key(0, 0)).unwrap(), None);
    db.wait_for_background_threads_to_finish().unwrap();
    drop(fixture);
}

/// Native skips an unreachable entry when it relocates. Without the filter that
/// removed it, the pass meets the entry as a survivor and must not let it hold
/// the stream back.
#[test]
fn a_pass_skips_a_reclaimed_entry_of_a_keyspace_that_lost_its_filter() {
    let policy = Policy::new();
    let mut fixture = promoting_fixture(&policy, &["a", "b"]);
    let db = fixture.open();
    write_and_promote(&db, 0..WRITES);
    let generation = db.remote_for_test().write_core().epoch;
    let stop = first_of_file_one(&db);
    policy.set(Some((stop, 0)), stop);
    observe(&db);
    db.wait_for_background_threads_to_finish().unwrap();

    // Keyspace `a` without a filter; `b` keeps one, to give a Stop.
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config("a", 8, 1, KeyType::uniform(1), KeySpaceConfig::new());
    let filtered = Arc::clone(&policy);
    builder.add_key_space_config(
        "b",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new()
            .with_relocation_filter(move |_: &[u8], value: &[u8]| filtered.decide(value)),
    );
    fixture.shape = builder.build();
    let db = fixture.open();
    let b = db.ks("b");
    write(&db, WRITES, &[b, b]);
    db.flush().unwrap();
    policy.set(Some((WRITES, 0)), WRITES);
    let report = db
        .remote_for_test()
        .relocation_pass(false, &AtomicBool::new(false))
        .expect("relocation pass");
    assert_eq!(
        report.rejected_survivors, 0,
        "a stale entry was rejected: {report:?}"
    );
    assert!(
        !fixture.wal_file_exists(0, generation, 1),
        "the stale entry held the old generation"
    );
    assert_removed_below(&db, stop, WRITES, "after the pass");
    db.wait_for_background_threads_to_finish().unwrap();
    drop(fixture);
}
