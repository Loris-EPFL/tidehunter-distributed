//! Retained older fencing generations: the control region a later generation
//! stores must name every retained older generation, with a replay start the
//! cover rule justifies.
//!
//! Without the retained rows the first store of generation G named only G:
//! every older generation lost its row, so `generation_unused` could never cover
//! it, its files never retired, and every open replayed it from its first byte.
//!
//! Every test prints the rows, the verdict of `generation_unused` and the
//! replay volume at each step, then asserts. Each test names its negative
//! control.
//!
//! Cover rule under test: epoch and fencing generation are one counter, so every
//! version of generation `k` is below `{k + 1, 0}`. A store at `cut` with
//! `cut.epoch > k` has every batch of `k` in the stored blobs, so the row of
//! `k` is its owner `durable_end`; below that cut the row only carries what was
//! stored before (0 for a first row) and never moves back.

use super::fencing_generations::generation_unused;
use super::pipeline_tests::{Fixture, newest_cut};
use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::Decision;
use crate::distributed::codec::BatchLimits;
use crate::distributed::db::Db;
use crate::distributed::group::GroupLimits;
use crate::distributed::hybrid::{RelocationApply, SnapshotBoundary, inject_snapshot_fault};
use crate::key_shape::{KeyShapeBuilder, KeySpaceConfig, KeyType};
use std::ops::Range;

// Support of the engine-level tests of this part: the leased ordinary-file
// fixture with the proven relocation geometry, a one-key-space data set,
// relocation passes and the stored-front accessors. `retained_generation_counter_tests`
// imports the same items from here.

pub(super) const KIB: u64 = 1024;
pub(super) const FILE: u64 = 1024 * KIB;
/// The geometry of the proven relocation fixture (`relocation_tests.rs`): two
/// fragments per 1 MiB file, batch and group limits below the fragment.
pub(super) const FRAGMENT: u64 = 512 * KIB;
pub(super) const VALUE: usize = 8 * KIB as usize;
/// About 2.4 MiB of 8 KiB values: more than two whole 1 MiB files, so a pass
/// has a complete file to reclaim.
pub(super) const WRITES: u64 = 300;
/// Bound of every coordinator and owner operation of the fixture. It only
/// turns a stuck operation into a failure; no test relies on it expiring.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(60);
/// Hang guard of the pause hooks: a hook that never engages fails the test
/// after this bound. No test relies on it expiring.
pub(super) const WAIT: Duration = Duration::from_secs(120);

/// One keyspace with no relocation filter: the WAL-based pass copies every
/// live entry below its stream's target and re-points it, which is what these
/// tests observe. A filtered keyspace copies nothing at the parity tip (D24),
/// so a filter would empty the copy path under test.
pub(super) fn shape() -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config("a", 8, 1, KeyType::uniform(1), KeySpaceConfig::new());
    // The pass stops at the first record of this filtered keyspace, so the
    // unfiltered data set gets a whole-file target: a pass with no Stop and no
    // record at or above its scan cut does nothing, as native does.
    builder.add_key_space_config(
        "s",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_relocation_filter(|_: &[u8], _: &[u8]| Decision::StopRelocation),
    );
    builder.build()
}

/// Key inside [`shape`]'s filtered keyspace that carries the Stop record.
pub(super) const STOP_MARKER: u64 = 1;

/// Appends the scan's Stop above the data set written so far.
pub(super) fn stop_marker(db: &Arc<Db>) {
    let mut batch = db.write_batch();
    batch.write(
        db.ks("s"),
        key(STOP_MARKER),
        vec![(STOP_MARKER % 251) as u8; VALUE],
    );
    batch.commit().expect("write the stop marker");
}

/// A zero stale-unload window: every dirty cell is stale, so the ordinary
/// cadence store (`flush_index`) flushes the cells a replay dirtied and its cut
/// advances to the head. With the production window (7.5 GiB) such a cell
/// holds the cut back at the replay start, which is the native lag and not what
/// the retained-generation tests exercise.
pub(super) fn fixture_eager() -> Fixture {
    fixture_eager_on(1)
}

fn fixture_eager_on(owners: usize) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("hybrid-retained-generation").unwrap(),
        owners,
        8192,
        shape(),
        32,
        |config| {
            config.index.snapshot_unload_threshold = 0;
            // These fixtures expect budget-independent pass progress, as
            // before the production default moved to native's 5%.
            config.index.relocation_max_reclaim_pct = 100;
            config.storage.batch_limits = BatchLimits {
                max_operations: 32,
                max_encoded_bytes: 64 * KIB as usize,
            };
            config.storage.group_limits = GroupLimits {
                max_batches: 32,
                max_encoded_bytes: 256 * KIB as usize,
            };
            config.storage.fragment_bytes = FRAGMENT;
            config.storage.wal_file_bytes = FILE;
            config.timeout = OPERATION_TIMEOUT;
        },
        |_| {},
    )
}

pub(super) fn open(fixture: &Fixture) -> Arc<Db> {
    let db = Db::open_remote_local_fixture(
        &fixture.authority(),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .expect("open");
    // `pass()` calls `relocation_pass` directly, so the relocator worker must be
    // idle: open only starts it when stream pressure is soft (db.rs:726-734),
    // and no test in these modules calls `Db::start_relocation`. A fixture that
    // becomes soft at open must not use `pass()`; it needs the Busy-serialized
    // `run_for_test` route instead.
    assert!(
        !db.remote_for_test().stream_pressure().is_soft(),
        "fixture open at soft stream pressure: the relocator worker is live, so `pass()` \
         (a direct `relocation_pass`) can overlap it"
    );
    db
}

pub(super) fn key(sequence: u64) -> Vec<u8> {
    sequence.to_be_bytes().to_vec()
}

/// Writes the data set and certifies it: every later unsynced byte is a copy.
///
/// No Stop is written here. This generation is sealed by the close, and a
/// sealed stream that lies entirely below the Stop of the serving generation
/// takes its clean tail (D23); a Stop inside its own data would cut it at a
/// record and lose the round-up to its last file end. The Stop belongs to the
/// serving generation ([`write_range`]).
pub(super) fn fill(db: &Arc<Db>) -> KeySpace {
    let ks = db.ks("a");
    for sequence in 0..WRITES {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), vec![(sequence % 251) as u8; VALUE]);
        batch.commit().expect("write");
    }
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify the data set");
    ks
}

pub(super) fn pass(db: &Db) -> crate::distributed::remote_db::relocation::RelocationReport {
    db.remote_for_test()
        .relocation_pass(false, &std::sync::atomic::AtomicBool::new(false))
        .expect("relocation pass")
}

/// One pass whose failure is returned, not raised: a test can assert what the
/// pass did before the failing step (the adoption of a callback start happens
/// before the retirement of the files it covers).
pub(super) fn try_pass(
    db: &Db,
) -> Result<crate::distributed::remote_db::relocation::RelocationReport, String> {
    db.remote_for_test()
        .relocation_pass(false, &std::sync::atomic::AtomicBool::new(false))
        .map_err(|error| format!("{error:?}"))
}

/// `(partition, generation, replay_from)` of every stored region front.
pub(super) fn stored_fronts(db: &Db) -> Vec<(u32, u64, u64)> {
    db.remote_for_test()
        .hybrid_table()
        .stored_fronts()
        .iter()
        .map(|front| (front.partition, front.generation, front.replay_from))
        .collect()
}

/// The fronts the open loaded from the region, and what its replay did:
/// `(fronts, tail_batches, tail_bytes)`.
pub(super) fn open_report(db: &Db, label: &str) -> (Vec<(u32, u64, u64)>, u64, u64) {
    let opened: Vec<_> = db
        .remote_for_test()
        .hybrid_table()
        .opened_fronts()
        .iter()
        .map(|front| (front.partition, front.generation, front.replay_from))
        .collect();
    let stats = db.remote_for_test().recovery_stats();
    eprintln!(
        "{label}: epoch {} opened fronts {opened:?} tail_batches {} tail_bytes {}",
        db.remote_for_test().write_core().epoch,
        stats.tail_batches,
        stats.tail_bytes
    );
    (opened, stats.tail_batches, stats.tail_bytes)
}

/// Batches generation 2 writes after the data set of generation 1.
pub(super) const EXTRA: u64 = 10;

pub(super) fn epoch(db: &Db) -> u64 {
    db.remote_for_test().write_core().epoch
}

pub(super) fn partition(db: &Db) -> u32 {
    db.remote_for_test().write_core().config.endpoints[0].partition
}

pub(super) fn write_range(db: &Arc<Db>, sequences: Range<u64>) {
    let ks = db.ks("a");
    for sequence in sequences {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), vec![(sequence % 251) as u8; VALUE]);
        batch.commit().expect("write");
    }
    // Each extension ends with its own Stop in the serving generation: the
    // sealed generations below it keep their clean tail, and a later pass
    // still has a target above the adopted start.
    stop_marker(db);
}

/// Reads every key with `get` and compares the bytes: `exists` is index-only.
pub(super) fn read_back(db: &Db, label: &str, sequences: Range<u64>) {
    let ks = db.ks("a");
    for sequence in sequences {
        let value = db
            .get(ks, &key(sequence))
            .unwrap_or_else(|error| panic!("{label}: read {sequence}: {error:?}"))
            .unwrap_or_else(|| panic!("{label}: key {sequence} lost"));
        assert_eq!(
            value.as_ref(),
            vec![(sequence % 251) as u8; VALUE].as_slice(),
            "{label}: key {sequence} has the wrong bytes"
        );
    }
}

/// The owner `durable_end` the coordinator holds for a retained stream.
pub(super) fn durable_end(db: &Db, generation: u64) -> u64 {
    durable_end_of(db, partition(db), generation)
}

fn durable_end_of(db: &Db, partition: u32, generation: u64) -> u64 {
    db.remote_for_test()
        .write_core()
        .with_publisher(move |state| {
            state
                .positions
                .get(&(partition, generation))
                .unwrap_or_else(|| panic!("no position for generation {generation}"))
                .durable_end
        })
        .unwrap()
}

/// The verdict trim asks for, from the same inputs `coordinator_eligible` uses.
fn unused(db: &Db, generation: u64) -> bool {
    let core = db.remote_for_test().write_core();
    let fronts = core.table.stored_fronts();
    let partitions: Vec<u32> = core
        .config
        .endpoints
        .iter()
        .map(|endpoint| endpoint.partition)
        .collect();
    core.with_publisher(move |state| {
        generation_unused(
            &state.positions,
            &state.callback_starts,
            &fronts,
            generation,
            &partitions,
        )
    })
    .unwrap()
}

/// Certifies the writes and stores one region; prints the rows, the cut and the
/// verdict for `older`.
pub(super) fn store(db: &Db, label: &str, older: &[u64]) -> Vec<(u32, u64, u64)> {
    let core = db.remote_for_test().write_core();
    core.flush_durable().expect("certify");
    core.flush_index().expect("region store");
    let rows = stored_fronts(db);
    eprintln!(
        "{label}: epoch {} cut {:?} rows {rows:?}",
        core.epoch,
        core.table.stored_cut()
    );
    // F2: the rows are exactly the manifest's retained set plus the serving
    // generation, never the previous region's rows.
    let mut expected: Vec<(u32, u64)> = retained_generations(db)
        .into_iter()
        .chain(std::iter::once(core.epoch))
        .flat_map(|generation| {
            core.config
                .endpoints
                .iter()
                .map(move |endpoint| (endpoint.partition, generation))
        })
        .collect();
    expected.sort_unstable();
    expected.dedup();
    for &generation in older {
        eprintln!(
            "{label}: generation {generation}: durable_end {} generation_unused {}",
            durable_end(db, generation),
            unused(db, generation)
        );
    }
    assert_eq!(
        streams(&rows),
        expected,
        "{label}: the stored rows must be the manifest's retained set plus the serving generation"
    );
    rows
}

pub(super) fn row(rows: &[(u32, u64, u64)], generation: u64) -> Option<u64> {
    rows.iter()
        .find(|(_, row_generation, _)| *row_generation == generation)
        .map(|(_, _, replay_from)| *replay_from)
}

fn streams(rows: &[(u32, u64, u64)]) -> Vec<(u32, u64)> {
    let mut named: Vec<_> = rows
        .iter()
        .map(|(partition, generation, _)| (*partition, *generation))
        .collect();
    named.sort_unstable();
    named
}

/// The most an open can replay, from the rows it loaded: each retained older
/// stream is replayed from its row aligned down to a fragment
/// (`aligned_replay_start`) up to its owner `durable_end`. Replay from zero
/// would read the whole stream.
fn replay_bound(db: &Db, opened: &[(u32, u64, u64)]) -> u64 {
    let retained = retained_generations(db);
    opened
        .iter()
        .filter(|(_, generation, _)| retained.contains(generation) && *generation != epoch(db))
        .map(|(_, generation, from)| durable_end(db, *generation) - (from - from % FRAGMENT))
        .sum()
}

/// Generation 1 writes the data set and closes, generation 2 opens and stores,
/// then relocation passes run until every WAL file that holds a frame of
/// generation 1 is gone and the generation is unused.
/// The lookahead files after the end of the stream hold no frame: the owner
/// keeps them, and the trim at the next open removes them. Returns the fixture
/// with generation 2 closed.
pub(super) fn retire_generation_one() -> (Fixture, u64, u64) {
    retire_generation_one_on(1)
}

/// [`retire_generation_one`] with the data spread over `owners`.
pub(super) fn retire_generation_one_on(owners: usize) -> (Fixture, u64, u64) {
    let fixture = fixture_eager_on(owners);
    let db = open(&fixture);
    let first = epoch(&db);
    fill(&db);
    db.wait_for_background_threads_to_finish().unwrap();

    let db = open(&fixture);
    let second = epoch(&db);
    write_range(&db, WRITES..WRITES + EXTRA);
    store(&db, "generation 2 store", &[first]);
    // Per owner: its directory, its partition and the stream end there.
    let streams: Vec<(std::path::PathBuf, u32, u64)> = (0..owners)
        .map(|node| {
            let partition = db.remote_for_test().write_core().config.endpoints[node].partition;
            let stream_end = durable_end_of(&db, partition, first);
            assert!(
                stream_end > 0,
                "premise: generation {first} has a stream end on partition {partition}"
            );
            let directory = fixture
                .owner_database_root(node)
                .join(format!("epoch_{first:016x}"));
            (directory, partition, stream_end)
        })
        .collect();
    let wal_files = || -> Vec<(u32, u64)> {
        let mut files = Vec::new();
        for (directory, partition, _) in &streams {
            for entry in std::fs::read_dir(directory).into_iter().flatten() {
                let name = entry.expect("entry").file_name();
                if let Some(index) = name.to_string_lossy().strip_prefix("wal_") {
                    let index = u64::from_str_radix(index, 16)
                        .unwrap_or_else(|error| panic!("WAL file name {name:?}: {error}"));
                    files.push((*partition, index));
                }
            }
        }
        files.sort_unstable();
        files
    };
    // The last file with a frame is the file of the last durable byte.
    let frame_files = || -> Vec<(u32, u64)> {
        wal_files()
            .into_iter()
            .filter(|(partition, index)| {
                streams
                    .iter()
                    .any(|(_, other, end)| other == partition && *index <= (end - 1) / FILE)
            })
            .collect()
    };
    let before = frame_files();
    assert!(
        !before.is_empty(),
        "premise: generation 1 holds frame files {before:?}"
    );
    eprintln!("streams {streams:?}, frame files {before:?}");
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut number = 0u32;
    loop {
        number += 1;
        let receipt = pass(&db);
        eprintln!(
            "pass {number}: {receipt:?} rows {:?} generation_unused {} files {:?}",
            stored_fronts(&db),
            unused(&db, first),
            wal_files()
        );
        // A deferred pass is allowed: an owner file roll during the serving
        // inventory page can defer it. The next pass retries.
        if frame_files().is_empty() && unused(&db, first) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "generation {first} kept frame files {:?} (unused {}) after {number} passes: the \
             retirement never got its watermark (no row, or a row below its end)",
            frame_files(),
            unused(&db, first)
        );
    }
    // The covering row is the owner durable end EXACTLY (not rounded, not
    // below): `generation_unused` compares `replay_from >= durable_end`.
    let final_rows = stored_fronts(&db);
    for (_, partition, stream_end) in &streams {
        assert!(
            final_rows.contains(&(*partition, first, *stream_end)),
            "the older row of generation {first} is its durable end: {final_rows:?}"
        );
    }
    db.wait_for_background_threads_to_finish().unwrap();
    (fixture, first, second)
}

/// The same crash cut while the owners keep running: nothing restarts them,
/// so the coordinator's next open has to finish the owner's pending
/// retirement itself. With `trim_committed` a second open gets as far as the
/// durable trim intent before it fails, which is the state that an authority
/// is left in when the owners refuse the trim.
fn reopen_with_running_owners(trim_committed: bool) {
    use super::fencing_generations::TrimCrash;
    let (fixture, first, second) = retire_generation_one();
    let root = fixture.temp.path().join("authority");
    let interrupted = |point| {
        let result = RemoteDatabase::open_inner_local_fixture(
            &root,
            &fixture.shape,
            fixture.config.clone(),
            Some(OpenInterruption::Trim(point)),
        );
        assert!(result.is_err(), "expected the injected crash at {point:?}");
    };
    interrupted(TrimCrash::AfterArchiveRetireRequest);
    if trim_committed {
        interrupted(TrimCrash::AfterCommit);
    }
    let directory = fixture
        .owner_database_root(0)
        .join(format!("epoch_{first:016x}"));
    assert!(directory.exists(), "premise: the owner still holds {first}");
    for attempt in 1..=2 {
        let db =
            Db::open_remote_local_fixture(&root, fixture.shape.clone(), fixture.config.clone())
                .unwrap_or_else(|error| {
                    panic!("reopen {attempt} with the owners running: {error:?}")
                });
        read_back(&db, "running owners", 0..WRITES + EXTRA);
        let retained = retained_generations(&db);
        assert!(
            !retained.contains(&first) && retained.contains(&second),
            "reopen {attempt} retains {retained:?}"
        );
        assert!(!directory.exists(), "reopen {attempt} left {directory:?}");
        db.wait_for_background_threads_to_finish().unwrap();
    }
}

/// Open descriptors and mappings of unlinked files below `directory`: the
/// space that an unlink did not give back.
pub(super) fn held_deleted_files(directory: &std::path::Path) -> Vec<String> {
    let prefix = directory.to_str().expect("UTF-8 test path");
    let mut held: Vec<String> = std::fs::read_dir("/proc/self/fd")
        .expect("open descriptors")
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .map(|target| target.to_string_lossy().into_owned())
        .collect();
    held.extend(
        std::fs::read_to_string("/proc/self/maps")
            .expect("mappings")
            .lines()
            .map(str::to_owned),
    );
    held.retain(|line| line.contains(prefix) && line.ends_with("(deleted)"));
    held
}

fn retained_generations(db: &Db) -> Vec<u64> {
    db.remote_for_test()
        .write_core()
        .with_publisher(|state| {
            state
                .manifest
                .generations
                .iter()
                .map(|entry| entry.generation)
                .collect()
        })
        .unwrap()
}

/// Prints every input of the trim decision for `generation`: coordinator
/// position, adopted start, stored row and the files the owner still holds.
fn trim_inputs(db: &Db, fixture: &Fixture, generation: u64, label: &str) {
    let partition = partition(db);
    let verdict = unused(db, generation);
    let stored_row = row(&stored_fronts(db), generation);
    let label_for_state = label.to_owned();
    let core = db.remote_for_test().write_core();
    core.with_publisher(move |state| {
        let position = state
            .positions
            .get(&(partition, generation))
            .map(|position| (position.complete, position.durable_end));
        let start = state.callback_starts.get(&(partition, generation)).copied();
        eprintln!(
            "{label_for_state}: generation {generation}: (complete, durable_end) {position:?} \
             adopted start {start:?} stored row {stored_row:?} unused {verdict}"
        );
    })
    .unwrap();
    let directory = fixture
        .owner_database_root(0)
        .join(format!("epoch_{generation:016x}"));
    let mut files: Vec<String> = std::fs::read_dir(&directory)
        .map(|entries| {
            entries
                .map(|entry| {
                    entry
                        .expect("entry")
                        .file_name()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect()
        })
        .unwrap_or_default();
    files.sort();
    eprintln!(
        "{label}: owner directory {} holds {files:?}",
        directory.display()
    );
    let authority = core.epoch;
    let readiness = core
        .control_owner(0, move |client| {
            client.check_trim_generation(authority, generation)
        })
        .expect("owner trim readiness");
    eprintln!("{label}: owner readiness for trimming generation {generation}: {readiness:?}");
}
