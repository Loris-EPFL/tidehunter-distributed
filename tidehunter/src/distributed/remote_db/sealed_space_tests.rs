//! What a reopen leaves allocated. Every open starts a new generation with its
//! own preallocated WAL files; an owner gives back the blocks above the sealed
//! end of the older ones. Single-node writes on in the same files.

use super::pipeline_tests::Fixture;
use super::tests::{checkpoint_put, fail_stop_without_checkpoint};
use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::distributed::storage::{SealedSpace, punch_above, trim_sealed_end};
use crate::distributed::test_bounds::PROGRESS_CAP;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;
use std::time::Instant;

const KEYS_PER_OPEN: u32 = 6;

fn write_round(db: &RemoteDatabase, round: u32, expected: &mut BTreeMap<u32, u8>) {
    for offset in 0..KEYS_PER_OPEN {
        let key = round * KEYS_PER_OPEN + offset;
        let value = key as u8 + 1;
        on_owner(offset % 2, || {
            db.write_batch(vec![checkpoint_put(key, value)])
        })
        .expect("write");
        expected.insert(key, value);
    }
}

fn assert_values(db: &mut RemoteDatabase, expected: &BTreeMap<u32, u8>) {
    for (&key, &value) in expected {
        let read = db
            .get(KeySpace(0), &key.to_be_bytes())
            .expect("read")
            .unwrap_or_else(|| panic!("key {key} is gone"));
        assert_eq!(read[0], value, "key {key}");
    }
}

/// One WAL file of a sealed generation.
pub(super) struct SealedFile {
    pub(super) path: PathBuf,
    pub(super) generation: u64,
    pub(super) allocated: u64,
    /// The bytes up to the sealed end, rounded up to a block.
    pub(super) below_end: u64,
}

pub(super) fn sealed_files(fixture: &Fixture) -> Vec<SealedFile> {
    let file_bytes = fixture.config.storage.wal_file_bytes;
    let mut files = Vec::new();
    for owner in 0..fixture.nodes.len() {
        for entry in std::fs::read_dir(fixture.owner_database_root(owner)).unwrap() {
            let directory = entry.unwrap().path();
            let Some(generation) = directory
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_prefix("epoch_"))
                .map(|hex| u64::from_str_radix(hex, 16).unwrap())
            else {
                continue;
            };
            let Some(end) = trim_sealed_end(&directory, generation).unwrap() else {
                continue;
            };
            for entry in std::fs::read_dir(&directory).unwrap() {
                let path = entry.unwrap().path();
                let Some(file) = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.strip_prefix("wal_"))
                    .map(|hex| u64::from_str_radix(hex, 16).unwrap())
                else {
                    continue;
                };
                // A file can go away meanwhile: a trim removes it.
                let Ok(metadata) = std::fs::metadata(&path) else {
                    continue;
                };
                assert_eq!(metadata.len(), file_bytes, "{path:?} keeps its length");
                files.push(SealedFile {
                    generation,
                    allocated: metadata.blocks() * 512,
                    below_end: end
                        .saturating_sub(file * file_bytes)
                        .min(file_bytes)
                        .next_multiple_of(4096),
                    path,
                });
            }
        }
    }
    files
}

/// Waits until no sealed file holds a block above its sealed end: the owners
/// give them back beside the open.
pub(super) fn wait_given_back(fixture: &Fixture) {
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        let files = sealed_files(fixture);
        let above: Vec<_> = files
            .iter()
            .filter(|file| file.allocated > file.below_end)
            .map(|file| (&file.path, file.allocated, file.below_end))
            .collect();
        if above.is_empty() {
            assert!(!files.is_empty(), "no sealed file to judge");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "sealed files keep blocks above their end: {above:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// N times open, write, close, with owner restarts in between: what stays
/// allocated in the older generations is what their sealed ends cover, and
/// every value of every generation still reads, through the archive too.
#[test]
fn reopening_leaves_only_the_written_blocks_allocated() {
    let mut fixture = Fixture::new();
    let mut expected = BTreeMap::new();
    for round in 0..4 {
        let mut db = fixture.open();
        assert_values(&mut db, &expected);
        write_round(&db, round, &mut expected);
        db.shutdown().expect("shutdown");
        drop(db);
        if round % 2 == 1 {
            fixture.stop_owners();
            fixture.restart_owners().expect("restart the owners");
        }
    }
    let mut db = fixture.open();
    wait_given_back(&fixture);
    // Twice more over the files that gave their blocks back.
    for _ in 0..2 {
        assert_values(&mut db, &expected);
        db.shutdown().expect("shutdown");
        drop(db);
        db = fixture.open();
    }
    assert_values(&mut db, &expected);
    wait_given_back(&fixture);
    db.shutdown().expect("shutdown");
}

fn allocated(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().blocks() * 512
}

/// Writes one round, closes, and returns with the generation sealed and no
/// open since: nothing has given its blocks back.
fn sealed_and_unswept(fixture: &Fixture, expected: &mut BTreeMap<u32, u8>) -> Vec<SealedFile> {
    let db = fixture.open();
    let epoch = db.epoch();
    write_round(&db, 0, expected);
    db.shutdown().expect("shutdown");
    drop(db);
    let files: Vec<_> = sealed_files(fixture)
        .into_iter()
        .filter(|file| file.generation == epoch)
        .collect();
    assert!(
        files.iter().any(|file| file.allocated > file.below_end),
        "a close seals and gives nothing back"
    );
    files
}

/// A crash between two files leaves one given back and one not: the next open
/// finishes. A file a retirement removed meanwhile is no error.
#[test]
fn an_interrupted_sweep_is_finished_by_a_later_open() {
    let mut fixture = Fixture::new();
    let mut expected = BTreeMap::new();
    let files = sealed_and_unswept(&fixture, &mut expected);
    let file_bytes = fixture.config.storage.wal_file_bytes;
    let first = files
        .iter()
        .find(|file| file.allocated > file.below_end)
        .unwrap();
    punch_above(&first.path, first.below_end, file_bytes).expect("punch one file");
    assert!(allocated(&first.path) <= first.below_end);
    punch_above(
        &first.path.with_file_name("wal_00000000000000ff"),
        0,
        file_bytes,
    )
    .expect("a file that is gone");
    fixture.stop_owners();
    fixture.restart_owners().expect("restart the owners");

    let mut db = fixture.open();
    wait_given_back(&fixture);
    assert_values(&mut db, &expected);
    db.shutdown().expect("shutdown");
}

/// Nothing is punched unless the seal record names the log's frontier, and no
/// file outside a sealed generation may be short of blocks.
#[test]
fn an_unsealed_or_wrongly_marked_generation_is_left_alone() {
    let fixture = Fixture::new();
    let mut expected = BTreeMap::new();
    let files = sealed_and_unswept(&fixture, &mut expected);
    let file_bytes = fixture.config.storage.wal_file_bytes;
    let generation = files[0].generation;
    let directory = files[0].path.parent().unwrap().to_path_buf();
    let end = trim_sealed_end(&directory, generation).unwrap().unwrap();
    let before: Vec<_> = files.iter().map(|file| allocated(&file.path)).collect();
    let sweep = |generation, frontier| {
        SealedSpace {
            generation,
            directory: directory.clone(),
            frontier,
            file_bytes,
        }
        .give_back(&AtomicBool::new(false))
        .expect("sweep");
        files
            .iter()
            .map(|file| allocated(&file.path))
            .collect::<Vec<_>>()
    };
    // The log and the record disagree, and the record is of another generation.
    assert_eq!(sweep(generation, end + 1), before);
    assert_eq!(sweep(generation + 1, end), before);
    let seal = directory.join("partition-seal-v5");
    let record = std::fs::read(&seal).unwrap();
    std::fs::remove_file(&seal).unwrap();
    assert_eq!(sweep(generation, end), before, "no seal record");
    std::fs::write(&seal, record).unwrap();

    // The open generation has no record at all.
    let mut db = fixture.open();
    let current = db.epoch();
    on_owner(0, || db.write_batch(vec![checkpoint_put(900, 9)])).expect("write");
    let directory = fixture
        .owner_database_root(0)
        .join(format!("epoch_{current:016x}"));
    let files: Vec<_> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("wal_")
        })
        .collect();
    let before: Vec<_> = files.iter().map(|path| allocated(path)).collect();
    SealedSpace {
        generation: current,
        directory,
        frontier: 0,
        file_bytes,
    }
    .give_back(&AtomicBool::new(false))
    .expect("sweep");
    for (path, before) in files.iter().zip(before) {
        assert!(allocated(path) >= before, "{path:?} lost blocks");
    }
    assert_values(&mut db, &expected);
    db.shutdown().expect("shutdown");
}

/// A file wholly below the sealed end is left alone, also when it holds more
/// blocks than its length, as a large file does for the file system's records.
#[test]
fn a_file_below_the_end_that_holds_more_than_its_length_is_left_alone() {
    let directory = tempdir::TempDir::new("sealed-space").unwrap();
    let path = directory.path().join("wal_0000000000000000");
    let file = std::fs::File::create(&path).unwrap();
    crate::distributed::sys::allocate(&file, 8192).unwrap();
    // Blocks past the length, as `st_blocks` counts the extent records.
    let status = std::process::Command::new("fallocate")
        .args(["--keep-size", "--offset", "8192", "--length", "4096"])
        .arg(&path)
        .status()
        .expect("run fallocate");
    assert!(status.success());
    assert!(allocated(&path) > 8192);

    punch_above(&path, 8192, 8192).expect("nothing to punch");
    assert!(allocated(&path) > 8192);
}

/// A sealed file with fewer blocks than its end needs is still refused.
#[test]
fn a_sealed_file_punched_below_its_end_fails_the_open() {
    let fixture = Fixture::new();
    let mut expected = BTreeMap::new();
    let written = sealed_and_unswept(&fixture, &mut expected);
    // The next open archives the generation and marks its files sealed.
    let db = fixture.open();
    wait_given_back(&fixture);
    db.shutdown().expect("shutdown");
    drop(db);
    let file = sealed_files(&fixture)
        .into_iter()
        .find(|file| file.generation == written[0].generation && file.below_end > 0)
        .expect("a file with data");
    let handle = std::fs::OpenOptions::new()
        .write(true)
        .open(&file.path)
        .unwrap();
    crate::distributed::sys::punch_hole(&handle, 0, file.below_end).expect("punch below the end");

    let error = fixture
        .try_open_with(fixture.config.clone())
        .err()
        .expect("the damaged file is refused");
    assert!(error.to_string().contains("invalid geometry"), "{error}");
}

/// The open trims an empty generation while the sweep of the same open is in
/// the middle of its work: the sweep holds no handle of a log.
#[test]
fn a_trim_runs_while_the_sweep_is_paused() {
    let fixture = Fixture::new();
    let mut expected = BTreeMap::new();
    sealed_and_unswept(&fixture, &mut expected);
    let db = fixture.open();
    let empty = db.epoch();
    db.shutdown().expect("shutdown");
    drop(db);
    let directories: Vec<_> = (0..fixture.nodes.len())
        .map(|owner| {
            fixture
                .owner_database_root(owner)
                .join(format!("epoch_{empty:016x}"))
        })
        .collect();
    assert!(directories.iter().all(|directory| directory.exists()));
    let mut releases = Vec::new();
    for node in &fixture.nodes {
        node.join_space_sweep_for_test();
        let (release, parked) = mpsc::sync_channel::<()>(1);
        node.set_before_sweep_generation_hook(Box::new(move || {
            let _ = parked.recv_timeout(PROGRESS_CAP);
        }));
        releases.push(release);
    }

    let mut db = fixture.open();
    assert!(
        directories.iter().all(|directory| !directory.exists()),
        "the open trimmed the empty generation"
    );
    for release in releases {
        release.send(()).expect("the sweep is parked");
    }
    for node in &fixture.nodes {
        node.join_space_sweep_for_test();
    }
    wait_given_back(&fixture);
    assert_values(&mut db, &expected);
    db.shutdown().expect("shutdown");
}

/// The next open fences while the sweep of the open before it still runs: that
/// sweep does not cover the generation this fence seals, so the owner sweeps
/// once more when it is done.
#[test]
fn a_fence_during_a_sweep_has_the_newly_sealed_generation_given_back() {
    let fixture = Fixture::new();
    let mut expected = BTreeMap::new();
    sealed_and_unswept(&fixture, &mut expected);
    let mut releases = Vec::new();
    for node in &fixture.nodes {
        node.join_space_sweep_for_test();
        let (release, parked) = mpsc::sync_channel::<()>(1);
        node.set_before_sweep_generation_hook(Box::new(move || {
            let _ = parked.recv_timeout(PROGRESS_CAP);
        }));
        releases.push(release);
    }
    let db = fixture.open();
    write_round(&db, 1, &mut expected);
    db.shutdown().expect("shutdown");
    drop(db);

    let mut db = fixture.open();
    for release in releases {
        release.send(()).expect("the sweep is parked");
    }
    for node in &fixture.nodes {
        node.join_space_sweep_for_test();
    }
    wait_given_back(&fixture);
    assert_values(&mut db, &expected);
    db.shutdown().expect("shutdown");
}

/// Relocation copies forward what a punched generation holds, retires its
/// files, and the next open trims it.
#[test]
fn relocation_retires_a_punched_generation() {
    let fixture = Fixture::new();
    let mut expected = BTreeMap::new();
    sealed_and_unswept(&fixture, &mut expected);
    let db = fixture.open();
    wait_given_back(&fixture);
    let first = sealed_files(&fixture)
        .into_iter()
        .map(|file| file.generation)
        .min()
        .unwrap();
    let db = ConcurrentRemoteDatabase::new(db).expect("concurrent");
    for (&key, value) in &mut expected {
        *value = value.wrapping_add(if key % 2 == 0 { 100 } else { 0 });
        if key % 2 == 0 {
            db.write_batch(vec![checkpoint_put(key, *value)])
                .expect("overwrite");
        }
    }
    for _ in 0..8 {
        // As native, a pass reclaims only below a record above its scan cut.
        let (_, latch) = db.hybrid_table().pin_checkpoint();
        db.write_batch(vec![Mutation::Delete {
            keyspace: KeySpace(0),
            key: vec![0xff; 4].into(),
        }])
        .expect("delete of an absent key");
        db.relocation_pass(false, &AtomicBool::new(false))
            .expect("relocation pass");
        drop(latch);
    }
    db.shutdown().expect("shutdown");

    let mut db = fixture.open();
    assert!(
        sealed_files(&fixture)
            .iter()
            .all(|file| file.generation != first),
        "the relocated generation was trimmed"
    );
    assert_values(&mut db, &expected);
    db.shutdown().expect("shutdown");
}

/// One seeded run: rounds of writes that end with a close or a crash of the
/// coordinator, then some sealed files punched as a sweep that was killed
/// before, between or after them would leave them, and some owners killed.
/// Every value reads after each of two reopens.
fn crash_around_the_punch(seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut fixture = Fixture::new();
    let file_bytes = fixture.config.storage.wal_file_bytes;
    let mut expected = BTreeMap::new();
    for _ in 0..rng.gen_range(1..=3) {
        let mut db = fixture.open();
        assert_values(&mut db, &expected);
        for _ in 0..rng.gen_range(1..=16) {
            let key = rng.gen_range(0..40_u32);
            let value = rng.r#gen::<u8>();
            on_owner(rng.gen_range(0..2), || {
                db.write_batch(vec![checkpoint_put(key, value)])
            })
            .unwrap_or_else(|error| panic!("seed {seed}: write: {error}"));
            expected.insert(key, value);
        }
        if rng.gen_bool(0.5) {
            db.shutdown().expect("shutdown");
        } else {
            fail_stop_without_checkpoint(db);
        }
        // None, a part, or all of the sealed files.
        let mut files = sealed_files(&fixture);
        files.shuffle(&mut rng);
        let punched = match rng.gen_range(0..3) {
            0 => 0,
            1 => rng.gen_range(0..=files.len()),
            _ => files.len(),
        };
        for file in &files[..punched] {
            punch_above(&file.path, file.below_end, file_bytes)
                .unwrap_or_else(|error| panic!("seed {seed}: {:?}: {error}", file.path));
        }
        if rng.gen_bool(0.5) {
            fixture.stop_owners();
            fixture.restart_owners().expect("restart the owners");
        }
    }
    for _ in 0..2 {
        let mut db = fixture.open();
        assert_values(&mut db, &expected);
        wait_given_back(&fixture);
        assert_values(&mut db, &expected);
        db.shutdown().expect("shutdown");
    }
}

#[test]
#[ignore = "long crash sweep; TH_MODEL_START=0 TH_MODEL_ITERATIONS=25"]
fn space_crash_sweep() {
    let number = |name: &str, default| {
        std::env::var(name).map_or(default, |value| value.parse().expect("a number"))
    };
    let start = number("TH_MODEL_START", 0_u64);
    for seed in start..start + number("TH_MODEL_ITERATIONS", 25) {
        println!("seed {seed}");
        crash_around_the_punch(seed);
    }
}
