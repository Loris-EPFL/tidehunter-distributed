//! P1 at pass level: a relocation pass re-points the index, stores a region and
//! retires the old file only after its copies are durable-proven.
//!
//! The pass runs through the adapter on the leased ordinary-file fixture,
//! Native tier, with a lag that never nudges by itself: nothing but the copy
//! wait ever asks the owner to sync after the writes were certified. Each test
//! names its negative control, a mutation run of production code recorded in
//! the handoff.

use super::pipeline_tests::Fixture;
use super::write_core::core::WriteCore;
use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::Decision;
use crate::distributed::codec::BatchLimits;
use crate::distributed::db::Db;
use crate::distributed::group::GroupLimits;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::{
    SnapshotBoundary, SnapshotConfig, inject_snapshot_fault, spawn_snapshot_thread,
};
use crate::distributed::tcp::{OwnerFault, STALE_AUTHORITY};
use crate::distributed::types::PhysicalValueAddress;
use crate::index::position::IndexCut;
use crate::key_shape::{KeyShapeBuilder, KeySpaceConfig, KeyType};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

// This module carries its own copy of the fixture surface `test_support`
// offers: that module is compiled only with `feature = "test_methods"`, and
// these tests must compile, list and run in every gate feature set (no added
// test file is allowed to be gated off). The geometry, the lag and the limits
// are the same as `test_support`'s, so a failure here means the same thing;
// keep the two in step.

pub(super) const KIB: u64 = 1024;
const FILE: u64 = 1024 * KIB;
/// Two fragments per 1 MiB file: batch and group limits stay below a fragment.
const FRAGMENT: u64 = 512 * KIB;
pub(super) const VALUE: usize = 8 * KIB as usize;
/// About 2.4 MiB of 8 KiB values: more than two whole 1 MiB files, so a pass
/// has a complete file to reclaim.
const WRITES: u64 = 300;
/// The bound a test waits for a hook, a channel or a pass. Every wait follows
/// observed progress (a parked persist, a counter or a joined pass), so this is
/// a hang guard, not a latency premise (TST-9).
pub(super) const WAIT: Duration = Duration::from_secs(120);
/// The bound for the retirement at open. It is below the snapshot thread's
/// first check after 60 s, so only the thread's start can meet it.
const OPEN_RETIREMENT: Duration = Duration::from_secs(30);

/// A cut above every version of every epoch: the index holds only published
/// batches, so a lookup at it answers "what is indexed now".
pub(super) fn newest_cut() -> BatchVersion {
    BatchVersion {
        epoch: u64::MAX,
        sequence: u64::MAX,
    }
}

/// One keyspace with no relocation filter: the pass copies every live entry
/// below its stream's target and re-points it. A filtered keyspace copies
/// nothing at the parity tip (D24), so a filter would empty the copy path these
/// tests exercise.
pub(super) fn shape() -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config("a", 8, 1, KeyType::uniform(1), KeySpaceConfig::new());
    // A filtered keyspace whose first record stops the scan. Native sets its
    // terminal at a filter `StopRelocation` or at the first record at or above
    // its upper limit; the unfiltered data set gets a target only from one of
    // those, because a pass with neither does nothing.
    builder.add_key_space_config(
        "s",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_relocation_filter(|_: &[u8], _: &[u8]| Decision::StopRelocation),
    );
    builder.build()
}

/// The Stop record of [`shape`]'s filtered keyspace, key inside it.
const STOP_MARKER: u64 = 1;

/// Appends the scan's Stop: one put in the filtered keyspace.
fn stop_marker(db: &Arc<Db>) {
    let mut batch = db.write_batch();
    batch.write(db.ks("s"), key(STOP_MARKER), fill_value(STOP_MARKER));
    batch.commit().expect("write the stop marker");
}

fn fixture() -> Fixture {
    fixture_with(shape())
}

fn fixture_with(shape: KeyShape) -> Fixture {
    fixture_with_batch_bytes(shape, 64 * KIB as usize)
}

/// `batch_bytes` bounds one batch: a pass writes its copied entries in as
/// many batches (and so as many append groups) as it needs.
pub(super) fn fixture_with_batch_bytes(shape: KeyShape, batch_bytes: usize) -> Fixture {
    fixture_with_limits(shape, batch_bytes, 256 * KIB as usize)
}

/// [`fixture_with_batch_bytes`] with the append-group byte limit chosen too:
/// a copy set below it reaches the owner in one append group.
pub(super) fn fixture_with_limits(
    shape: KeyShape,
    batch_bytes: usize,
    group_bytes: usize,
) -> Fixture {
    fixture_with_owners(1, shape, batch_bytes, group_bytes)
}

fn fixture_with_owners(
    owners: usize,
    shape: KeyShape,
    batch_bytes: usize,
    group_bytes: usize,
) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("copy-durable-pass").unwrap(),
        owners,
        8192,
        shape,
        32,
        |config| {
            config.storage.batch_limits = BatchLimits {
                max_operations: 32,
                max_encoded_bytes: batch_bytes,
            };
            config.storage.group_limits = GroupLimits {
                max_batches: 32,
                max_encoded_bytes: group_bytes,
            };
            config.storage.fragment_bytes = FRAGMENT;
            config.storage.wal_file_bytes = FILE;
            config.timeout = Duration::from_secs(60);
            // One pass chunk covers a whole file's copy set, so the tests can
            // choose the batch and group limits that decide the append shape.
            config.index.relocation_batch_max_bytes = Some(4 * 1024 * KIB as usize);
            // These fixtures expect one full-budget pass, as before the
            // production default moved to native's 5%.
            config.index.relocation_max_reclaim_pct = 100;
        },
        |_| {},
    )
}

pub(super) fn open(fixture: &Fixture) -> Arc<Db> {
    Db::open_remote_local_fixture(
        &fixture.authority(),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .expect("open")
}

pub(super) fn key(sequence: u64) -> Vec<u8> {
    sequence.to_be_bytes().to_vec()
}

/// Keys whose only write lies in the first WAL file: the live set a pass
/// copies, because the file is below its target.
pub(super) const SURVIVORS: u64 = 12;
/// Padding keys: they fill the first file and are then overwritten above it, so
/// their live versions lie above the one-file target and their first-file bytes
/// are dead. The copy set stays a few tens of KiB (one batch and one append
/// group at the fixture's limits) without a relocation filter.
const PADDING: u64 = 120;
/// First padding key, so a padding write never touches a survivor's entry.
const PAD_BASE: u64 = 1000;

/// Value bytes of `sequence`: the fixture's one value shape for both sets.
pub(super) fn fill_value(sequence: u64) -> Vec<u8> {
    vec![(sequence % 251) as u8; VALUE]
}

/// Writes the data set and certifies it: every later unsynced byte is a copy.
///
/// The layout gives the pass one whole file to reclaim and a small copy set:
/// the survivors' only writes fill the start of file 0, dead padding fills the
/// rest of it, and the padding's live versions land above the one-file target.
pub(super) fn fill(db: &Arc<Db>) -> KeySpace {
    let ks = db.ks("a");
    let write = |sequence: u64| {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), fill_value(sequence));
        batch.commit().expect("write");
    };
    for sequence in 0..SURVIVORS {
        write(sequence);
    }
    for sequence in PAD_BASE..PAD_BASE + PADDING {
        write(sequence);
    }
    for sequence in PAD_BASE..PAD_BASE + PADDING {
        write(sequence);
    }
    // The Stop lies above the data set, so the pass has a whole file before its
    // target and every certified byte is below it.
    stop_marker(db);
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify the data set");
    ks
}

/// Waits on the owner's observable progress until every byte it appended is
/// synced, and returns that appended end. Adoption of a frame written before
/// `fill` returned can finish after the data set's certification, and a
/// descheduled test thread can observe the certification before the owner's
/// syncer runs. Nudging the live progress persist and waiting on the frontier
/// turn the premise "the owner is synced before the pass" into an event, not a
/// moment.
pub(super) fn await_owner_synced(log: &crate::distributed::storage::PartitionLog) -> u64 {
    let deadline = Instant::now() + WAIT;
    loop {
        log.self_adopt_live_extent()
            .expect("adopt the owner's written frames before the pass");
        log.sync_for_frontier()
            .expect("sync the owner before the pass");
        let frontier = log
            .frontier()
            .expect("the fixture attaches the owner's frontier");
        let appended = frontier.appended();
        if frontier.synced() >= appended {
            return appended;
        }
        if let Err(error) = frontier.wait_flush(appended, Some(deadline)) {
            panic!(
                "the owner synced {} of {} appended bytes before the pass: {error}",
                frontier.synced(),
                frontier.appended()
            );
        }
    }
}

/// One production relocation pass. The report carries the persistence evidence
/// the assertions read (`deferred`, `copied_survivors`, `stored_target`); the
/// same fields a pass receipt projects.
fn pass(db: &Db) -> RelocationReport {
    let cancel = AtomicBool::new(false);
    db.remote_for_test()
        .relocation_pass(false, &cancel)
        .expect("relocation pass")
}

fn indexed_address(db: &Db, ks: KeySpace, key: &[u8]) -> PhysicalValueAddress {
    let table = db.remote_for_test().hybrid_table();
    let position = table
        .get(ks, key, newest_cut())
        .expect("lookup")
        .expect("indexed");
    position
        .resolve_address(table.locations())
        .expect("the indexed position resolves")
}

fn offsets(db: &Db, ks: KeySpace) -> Vec<(u64, u64)> {
    (0..SURVIVORS)
        .map(|sequence| {
            let address = indexed_address(db, ks, &key(sequence));
            (address.segment_generation, address.offset)
        })
        .collect()
}

/// Fails `exchange` of every maintenance session with `kind`, as a lost
/// connection (`breaks`) or as the owner's answer.
fn inject(
    db: &Db,
    exchange: &'static str,
    kind: std::io::ErrorKind,
    breaks: bool,
    message: &'static str,
) -> Arc<OwnerFault> {
    let fault = Arc::new(OwnerFault {
        exchange,
        kind,
        message,
        breaks,
        fired: AtomicU64::new(0),
    });
    let core = db.remote_for_test().write_core();
    core.test_hooks.lock().owner_fault = Some(Arc::clone(&fault));
    fault
}

/// Runs one background pass under the fault and requires that it only defers:
/// the database serves, and the next pass, without the fault, completes.
fn defers_and_recovers(db: &Db, fault: &OwnerFault) -> RelocationReport {
    let remote = db.remote_for_test();
    #[cfg(feature = "test_methods")]
    let deferrals = || {
        remote
            .value_reader()
            .service_for_test()
            .relocation_deferrals_for_test()
    };
    #[cfg(feature = "test_methods")]
    let before = deferrals();
    remote.background_relocation_pass(&AtomicBool::new(false));
    let exchange = fault.exchange;
    assert!(
        fault.fired.load(Ordering::Relaxed) > 0,
        "premise: the pass reaches {exchange}"
    );
    remote
        .ensure_healthy()
        .unwrap_or_else(|error| panic!("{exchange}: the database stopped: {error}"));
    #[cfg(feature = "test_methods")]
    assert_eq!(deferrals(), before + 1, "{exchange}: the deferral counts");
    remote.write_core().test_hooks.lock().owner_fault = None;
    let next = pass(db);
    assert!(!next.deferred, "{exchange}: {next:?}");
    next
}

/// Sync requests durable waits sent to the owners.
fn owner_nudges(core: &WriteCore) -> u64 {
    (0..core.clients.len())
        .map(|owner| core.durable_cut_owner_nudges(owner))
        .sum()
}

/// Waits until a durable wait asked an owner to sync: from then on the pass is
/// in that wait or past it.
fn await_targeted_sync(db: &Db, before: u64) {
    let core = db.remote_for_test().write_core();
    let deadline = Instant::now() + WAIT;
    while owner_nudges(core) == before {
        assert!(
            Instant::now() < deadline,
            "no durable wait asked an owner to sync"
        );
        std::thread::yield_now();
    }
}

/// Copies a directory tree: the owner's files frozen at one instant.
fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("create crash image directory");
    for entry in std::fs::read_dir(from).expect("read owner directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("entry type").is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            super::crash_image::copy_file(&entry.path(), &target);
        }
    }
}

/// Rewrites every file of `image` into `live` through its existing path (same
/// inode) and removes the files `live` gained after the image was taken.
/// Directories are never replaced.
fn restore_in_place(image: &std::path::Path, live: &std::path::Path) {
    for entry in std::fs::read_dir(live).expect("read live directory") {
        let entry = entry.expect("directory entry");
        let counterpart = image.join(entry.file_name());
        if entry.file_type().expect("entry type").is_dir() {
            if counterpart.is_dir() {
                restore_in_place(&counterpart, &entry.path());
            } else {
                std::fs::remove_dir_all(entry.path()).expect("remove a post-image directory");
            }
        } else if !counterpart.exists() {
            std::fs::remove_file(entry.path()).expect("remove a post-image file");
        }
    }
    for entry in std::fs::read_dir(image).expect("read image directory") {
        let entry = entry.expect("directory entry");
        let target = live.join(entry.file_name());
        if entry.file_type().expect("entry type").is_dir() {
            std::fs::create_dir_all(&target).expect("create image directory");
            restore_in_place(&entry.path(), &target);
        } else {
            // Onto an existing path this truncates and rewrites that inode.
            super::crash_image::copy_file(&entry.path(), &target);
        }
    }
}

/// The data loss of a power cut: every byte of the epoch's WAL files above
/// `synced` was never made durable and reads back as zeros. Returns how many
/// nonzero bytes that removed.
fn lose_everything_above(root: &std::path::Path, epoch: u64, synced: u64) -> u64 {
    let mut lost = 0;
    let mut index = synced / FILE;
    let mut from = synced % FILE;
    loop {
        let wal = root.join(format!("epoch_{epoch:016x}/wal_{index:016x}"));
        let Ok(file) = std::fs::OpenOptions::new().write(true).open(&wal) else {
            break;
        };
        let len = file.metadata().unwrap().len();
        if len > from {
            lost += nonzero_image_bytes(root, epoch, index * FILE + from, index * FILE + len);
            std::os::unix::fs::FileExt::write_all_at(&file, &vec![0; (len - from) as usize], from)
                .unwrap();
        }
        index += 1;
        from = 0;
    }
    lost
}

/// Count nonzero bytes in the copied owner image over the specified WAL range.
fn nonzero_image_bytes(root: &std::path::Path, epoch: u64, start: u64, end: u64) -> u64 {
    let mut offset = start;
    let mut count = 0;
    let mut buffer = [0u8; 4096];
    while offset < end {
        let path = root.join(format!("epoch_{epoch:016x}/wal_{:016x}", offset / FILE));
        let file = std::fs::File::open(path).expect("open image WAL file");
        let within_file = offset % FILE;
        let len = (end - offset)
            .min(FILE - within_file)
            .min(buffer.len() as u64) as usize;
        std::os::unix::fs::FileExt::read_exact_at(&file, &mut buffer[..len], within_file)
            .expect("read image WAL bytes");
        count += buffer[..len].iter().filter(|byte| **byte != 0).count() as u64;
        offset += len as u64;
    }
    count
}

/// Recovery invariant at every stored snapshot: the replay front the region
/// names for the serving stream never lies above the end the owner's recovery
/// trusts: the larger of the strict live frontier and the installed position
/// root. Prints all values so a failure and a pass are both readable.
fn assert_front_within_root(db: &Db, fixture: &Fixture, label: &str) {
    let epoch = db.remote_for_test().write_core().epoch;
    let log = fixture.nodes[0].log_for_test(epoch);
    let live_end = log.durable_progress().synced_end;
    let position_frontier = log.position_frontier_for_test();
    let (root_generation, scan_from, root_end) = log.position_root_for_test();
    let covered_end = live_end.max(root_end);
    let durable_next = db
        .remote_for_test()
        .write_core()
        .durable_cut_stats()
        .persisted_next;
    for front in db.remote_for_test().hybrid_table().stored_fronts() {
        if front.generation != epoch {
            continue;
        }
        eprintln!(
            "{label}: stream ({}, {}) front {} <= covered end {covered_end}; \
             live_synced_end {live_end}, position_frontier {position_frontier}, \
             position_root ({root_generation},{scan_from},{root_end}), \
             durable persisted_next {durable_next}",
            front.partition, front.generation, front.replay_from
        );
        assert!(
            front.replay_from <= covered_end,
            "{label}: stream ({}, {}) front {} is above the covered end {covered_end}; \
             live_synced_end {live_end}, position_frontier {position_frontier}, \
             position_root ({root_generation},{scan_from},{root_end}), \
             durable persisted_next {durable_next}",
            front.partition,
            front.generation,
            front.replay_from
        );
    }
}

/// Writes `VALUE` bytes of `value` at `sequence` in keyspace "a" to the owner
/// of endpoint `node`.
fn put_on(db: &Db, node: u32, sequence: u64, value: u8) {
    on_owner(node, || {
        db.remote_for_test()
            .write_batch(vec![crate::distributed::codec::Mutation::Put {
                keyspace: db.ks("a"),
                key: key(sequence).into(),
                value: vec![value; VALUE].into(),
            }])
    })
    .expect("write on a chosen owner");
}

/// A power cut of the owner of endpoint `lost`: images of every owner and the
/// coordinator are taken, the lost owner's image drops every byte it did not
/// make durable, and all restart from the images. `finish` runs after the
/// images: it releases any parked sync and closes the database. Returns the
/// reopened database and the nonzero bytes the owner lost.
fn crash_losing_unsynced_tail(
    fixture: &mut Fixture,
    epoch: u64,
    lost: usize,
    finish: impl FnOnce(),
) -> (Arc<Db>, u64) {
    crash(fixture, epoch, Some(lost), finish)
}

/// [`crash_losing_unsynced_tail`], or with no `lost` owner a process crash:
/// every image keeps every byte.
fn crash(
    fixture: &mut Fixture,
    epoch: u64,
    lost: Option<usize>,
    finish: impl FnOnce(),
) -> (Arc<Db>, u64) {
    let image = tempdir::TempDir::new("copy-durable-pass-power-cut").unwrap();
    let owner_images: Vec<_> = (0..fixture.nodes.len())
        .map(|node| {
            let owner_image = image.path().join(format!("owner{node}"));
            copy_dir(fixture.owner_database_root(node), &owner_image);
            owner_image
        })
        .collect();
    let coordinator_image = image.path().join("coordinator");
    copy_dir(&fixture.authority(), &coordinator_image);
    // What a power cut keeps: everything the installed root certifies and
    // everything the live frontier fsynced.
    let lost_bytes = lost.map_or(0, |lost| {
        let log = fixture.nodes[lost].log_for_test(epoch);
        let durable = log
            .durable_progress()
            .synced_end
            .max(log.position_root_for_test().2)
            .max(log.frontier().unwrap().synced());
        drop(log);
        lose_everything_above(&owner_images[lost], epoch, durable)
    });
    finish();
    fixture.stop_owners();
    for (node, owner_image) in owner_images.iter().enumerate() {
        restore_in_place(owner_image, fixture.owner_database_root(node));
    }
    restore_in_place(&coordinator_image, &fixture.authority());
    // The restore leaves what was written later; a cut process records nothing.
    super::durable_cut::clear_confirmed_mark(&fixture.authority());
    fixture.restart_owners().unwrap();
    (open(fixture), lost_bytes)
}

fn close(db: Arc<Db>) -> impl FnOnce() {
    move || db.wait_for_background_threads_to_finish().unwrap()
}

/// Two owners whose stores flush every dirty cell, so no dirty cell holds a
/// replay front back and each front names its owner's first batch at or above
/// the cut.
fn eager_two_owner_fixture() -> Fixture {
    let mut fixture = fixture_with_owners(2, shape(), 128 * KIB as usize, 256 * KIB as usize);
    fixture.config.index.snapshot_unload_threshold = 0;
    fixture
}

fn serving_epoch(db: &Db) -> u64 {
    db.remote_for_test().write_core().epoch
}

fn flush_durable(db: &Db) {
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify the data set");
}

fn flush_index(db: &Db) {
    db.remote_for_test()
        .write_core()
        .flush_index()
        .expect("store a region");
}

fn value_of(db: &Db, sequence: u64) -> Option<Vec<u8>> {
    db.get(db.ks("a"), &key(sequence))
        .expect("read after the power cut")
        .map(|value| value.to_vec())
}

const CUT_KEY: u64 = 500;
const KEPT_KEY: u64 = 501;

/// Two owners whose threshold flush runs once a cell holds two dirty keys.
fn flushing_two_owner_fixture() -> Fixture {
    let mut fixture = eager_two_owner_fixture();
    fixture.config.index.max_dirty_keys = 1;
    fixture
}

/// Returns once a blob holds every write that returned before this call: two
/// later inserts of new keys request a flush whose cut covers them.
fn flush_written(db: &Db, triggers: u64) {
    let table = db.remote_for_test().hybrid_table();
    for trigger in [triggers, triggers + 1] {
        table.large_table().flusher.barrier();
        put_on(db, 0, trigger, 0x5a);
    }
    table.large_table().flusher.barrier();
}

/// A run of keys written and flushed while a store is parked, then the store stops
/// at `boundary` (`None`: it completes) and everything restarts from images;
/// `lost` names an owner whose unsynced bytes are dropped. The reopened database
/// holds a prefix of the writes in order, and the whole run when nothing was
/// lost or the owners had synced it for the store.
fn writes_during_a_pass(boundary: Option<SnapshotBoundary>, lost: Option<usize>) {
    const KEYS: std::ops::Range<u64> = 10..18;
    const TRIGGER: u64 = 100;
    let owner = |key: u64| (key % 2) as u32;
    let mut fixture = flushing_two_owner_fixture();
    let db = open(&fixture);
    for key in KEYS {
        put_on(&db, owner(key), key, 0xa1);
    }
    flush_durable(&db);
    flush_index(&db);
    // Above the stored head, so the parked store has a cut to move to.
    put_on(&db, 0, TRIGGER - 1, 0x01);
    flush_durable(&db);
    let epoch = serving_epoch(&db);
    let (entered, resume) = db.remote_for_test().hybrid_table().pause_next_pass();
    std::thread::scope(|scope| {
        let resume = resume;
        let pass = scope.spawn(|| {
            if let Some(boundary) = boundary {
                inject_snapshot_fault(boundary);
            }
            db.remote_for_test().write_core().flush_index()
        });
        entered.recv_timeout(WAIT).expect("the store parked");
        for key in KEYS {
            put_on(&db, owner(key), key, 0xb2);
        }
        flush_written(&db, TRIGGER);
        resume.send(()).expect("resume the store");
        let stored = pass.join().expect("store thread");
        assert_eq!(stored.is_err(), boundary.is_some(), "{stored:?}");
    });
    let (db, _) = crash(&mut fixture, epoch, lost, move || {
        // A store that failed leaves the database failed; the images are taken.
        let _ = db.wait_for_background_threads_to_finish();
    });
    let values: Vec<u8> = KEYS
        .map(|key| value_of(&db, key).expect("every key was durable before")[0])
        .collect();
    let newer = values.iter().take_while(|value| **value == 0xb2).count();
    assert!(
        values[newer..].iter().all(|value| *value == 0xa1),
        "not a prefix of the writes: {values:x?}"
    );
    let synced_for_the_store = matches!(
        boundary,
        None | Some(SnapshotBoundary::AfterDurableTarget | SnapshotBoundary::AfterDrain)
    );
    if lost.is_none() || synced_for_the_store {
        assert_eq!(newer, values.len(), "an acknowledged write is gone");
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

const BOUNDARIES: [Option<SnapshotBoundary>; 5] = [
    Some(SnapshotBoundary::AfterFlush),
    Some(SnapshotBoundary::AfterIndexSync),
    Some(SnapshotBoundary::AfterDurableTarget),
    Some(SnapshotBoundary::AfterDrain),
    None,
];

/// A held latch below an earlier flush keeps the store's head under a blob that
/// already holds a later write. With `older`, the head is in the previous
/// epoch.
///
/// Negative control: wait only through the head: the region names the lost
/// write.
fn a_held_latch_below_a_flush_stores_only_synced_blobs(older: bool) {
    let mut fixture = flushing_two_owner_fixture();
    let mut db = open(&fixture);
    put_on(&db, 1, CUT_KEY, 0xa1);
    flush_durable(&db);
    flush_index(&db);
    // Above the stored head, so a store at this cut moves the region. It is
    // synced, so only the writes above the held cut ask owner 1 to sync.
    put_on(&db, 0, KEPT_KEY, 0x01);
    flush_durable(&db);
    let core = db.remote_for_test().write_core();
    let held = BatchVersion {
        epoch: core.epoch,
        sequence: core.next_sequence(),
    };
    if older {
        core.test_hooks.lock().skip_shutdown_checkpoint = true;
        db.wait_for_background_threads_to_finish().unwrap();
        db = open(&fixture);
    }
    let epoch = serving_epoch(&db);
    put_on(&db, 1, CUT_KEY, 0xb2);
    flush_written(&db, KEPT_KEY + 2);
    let latch = db.remote_for_test().hybrid_table().pin_cut(held);
    flush_index(&db);
    assert_eq!(db.remote_for_test().hybrid_table().stored_cut(), held);
    drop(latch);
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 1, close(db));
    assert_eq!(value_of(&db, CUT_KEY), Some(vec![0xb2; VALUE]));
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Overwrites drop a version that a flush below them would have written, so
/// the blob keeps the older row: a store waits for the sync of the write that
/// replaced it. `boundary` stops the store before that wait and the region.
///
/// Negative control: without the applied cut in `named_through`, the completed
/// store leaves the first value after the power cut, although the second was
/// synced.
fn a_flush_below_a_dropped_version(boundary: Option<SnapshotBoundary>) {
    let mut fixture = eager_two_owner_fixture();
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    put_on(&db, 1, CUT_KEY, 0xa1);
    flush_durable(&db);
    flush_index(&db);
    put_on(&db, 1, CUT_KEY, 0xb2);
    flush_durable(&db);
    let core = db.remote_for_test().write_core();
    // Above 0xb2 and below 0xc3: a flush at this cut would write 0xb2.
    let held = BatchVersion {
        epoch: core.epoch,
        sequence: core.next_sequence(),
    };
    put_on(&db, 1, CUT_KEY, 0xc3);
    // Drops 0xb2: 0xc3 is below the applied cut.
    put_on(&db, 1, CUT_KEY, 0xd4);
    let latch = db.remote_for_test().hybrid_table().pin_cut(held);
    if let Some(boundary) = boundary {
        inject_snapshot_fault(boundary);
    }
    let stored = db.remote_for_test().write_core().flush_index();
    assert_eq!(stored.is_err(), boundary.is_some(), "{stored:?}");
    drop(latch);
    let (db, _lost) = crash(&mut fixture, epoch, Some(1), move || {
        // A store that failed leaves the database failed; the images are taken.
        let _ = db.wait_for_background_threads_to_finish();
    });
    // A stored region holds the older row, so it needs the latest write;
    // without one the previous region replays the synced 0xb2.
    let expected = if boundary.is_none() { 0xd4 } else { 0xb2 };
    assert_eq!(value_of(&db, CUT_KEY), Some(vec![expected; VALUE]));
    db.wait_for_background_threads_to_finish().unwrap();
}

/// What hides the old value on the other owner while relocation runs.
#[derive(Clone, Copy, Debug)]
enum Hide {
    Overwrite,
    Delete,
    DropRange,
}

/// Relocation copies a value of owner 0, a write on owner 1 hides it after the
/// copy is durable and before the re-point, and the pass retires the old file.
/// With `older`, the old value lies in a sealed older generation.
/// Then owner 1 loses its unsynced tail. A marker written after the hiding
/// write on the same owner says which state recovery reached: with it, the
/// hiding write holds; without it, the old value must be back. Native syncs the
/// value WAL before it deletes files.
///
/// Negative control (base): the pass retires the old file without waiting, the
/// marker and the hiding write are lost, and the old value is gone.
fn power_cut_after_a_hiding_write(hide: Hide, older: bool) {
    const KEY: u64 = 500;
    const MARKER: u64 = 700;
    const OLD: u8 = 0xa1;
    const NEW: u8 = 0xb2;
    let mut fixture = fixture_with_owners(2, shape(), 128 * KIB as usize, 256 * KIB as usize);
    let db = open(&fixture);
    let data_epoch = serving_epoch(&db);
    // Owner 0's first file: the old value, then padding whose live versions
    // lie above the file.
    put_on(&db, 0, KEY, OLD);
    for sequence in 0..200 {
        put_on(&db, 0, PAD_BASE + sequence % 20, 1);
    }
    let db = if older {
        flush_durable(&db);
        db.wait_for_background_threads_to_finish().unwrap();
        open(&fixture)
    } else {
        db
    };
    stop_marker(&db);
    flush_durable(&db);
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel(1);
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .relocation_copy_pause = Some((entered, resume));
    std::thread::scope(|scope| {
        let release = release;
        let relocation = scope.spawn(|| pass(&db));
        paused
            .recv_timeout(WAIT)
            .expect("the pass parked with its copy durable, before the re-point");
        let remote = db.remote_for_test();
        let ks = db.ks("a");
        match hide {
            Hide::Overwrite => put_on(&db, 1, KEY, NEW),
            Hide::Delete => {
                on_owner(1, || {
                    remote.write_batch(vec![crate::distributed::codec::Mutation::Delete {
                        keyspace: ks,
                        key: key(KEY).into(),
                    }])
                })
                .expect("delete on owner 1");
            }
            Hide::DropRange => {
                on_owner(1, || {
                    remote.drop_cells(
                        ks,
                        crate::cell::CellId::Integer(0),
                        crate::cell::CellId::Integer(0),
                    )
                })
                .expect("range drop on owner 1");
            }
        }
        put_on(&db, 1, MARKER, 0xc3);
        release.send(()).expect("resume the pass");
        let receipt = relocation.join().expect("relocation thread");
        assert!(receipt.stored_target.is_some(), "{receipt:?}");
    });
    assert!(
        !owner_wal_exists(&fixture, 0, data_epoch, 0),
        "premise: the pass retired the file that held the old value"
    );

    let epoch = serving_epoch(&db);
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 1, close(db));
    let ks = db.ks("a");
    let read = |sequence| {
        db.get(ks, &key(sequence))
            .expect("read after the power cut")
    };
    let expected = match (read(MARKER).is_some(), hide) {
        (false, _) => Some(OLD),
        (true, Hide::Overwrite) => Some(NEW),
        (true, Hide::Delete | Hide::DropRange) => None,
    };
    let value = read(KEY);
    assert_eq!(
        value.as_deref(),
        expected.map(|byte| vec![byte; VALUE]).as_deref(),
        "{hide:?}: wrong value after the power cut"
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Owner 0's first file holds only dead values besides one key, and owner 1
/// has a synced stream. The returned database has a pass parked between its
/// copy and its re-point once `paused` receives, and resumes on `release`.
struct ParkedPass {
    fixture: Fixture,
    db: Arc<Db>,
    epoch: u64,
    paused: std::sync::mpsc::Receiver<(KeySpace, Option<minibytes::Bytes>)>,
    release: std::sync::mpsc::SyncSender<()>,
}

fn parked_pass_setup() -> ParkedPass {
    let fixture = fixture_with_owners(2, shape(), 128 * KIB as usize, 256 * KIB as usize);
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    put_on(&db, 0, 500, 0xa1);
    put_on(&db, 1, 700, 0x01);
    for sequence in 0..200 {
        put_on(&db, 0, PAD_BASE + sequence % 20, 1);
    }
    stop_marker(&db);
    flush_durable(&db);
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel(1);
    let mut hooks = db.remote_for_test().write_core().test_hooks.lock();
    hooks.relocation_copy_pause = Some((entered, resume));
    drop(hooks);
    ParkedPass {
        fixture,
        db,
        epoch,
        paused,
        release,
    }
}

/// Parks owner 1's next sync and writes to it, so the pass waits for a write
/// that stays unsynced until the returned sender releases it. Returns the
/// channel that reports the park.
fn stick_owner_1(
    fixture: &Fixture,
    db: &Db,
    epoch: u64,
) -> (
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::SyncSender<()>,
) {
    let log = fixture.nodes[1].log_for_test(epoch);
    let synced = await_owner_synced(&log);
    let pause = log.pause_persist_covering(synced.saturating_add(1));
    put_on(db, 1, 500, 0xb2);
    pause
}

const OLD_MARK: u8 = 0xEE;
const NEW_MARK: u8 = 0x11;

fn marked_value(mark: u8, sequence: u64) -> Vec<u8> {
    let mut value = vec![(sequence % 251) as u8; VALUE];
    value[0] = mark;
    value
}

/// Values per commit when a generation is written only to fill files. Seven
/// 8 KiB values plus their member headers stay below the fixture's 64 KiB
/// batch limit, and the same values still span the same 1 MiB files; the
/// commits are seven times fewer, so a loaded machine spends less time in
/// admission and append.
const KEYS_PER_COMMIT: u64 = 7;

/// Writes `0..WRITES` old-marked values in [`KEYS_PER_COMMIT`]-value commits.
fn write_old_generation(db: &Arc<Db>, ks: KeySpace) {
    for first in (0..WRITES).step_by(KEYS_PER_COMMIT as usize) {
        let mut batch = db.write_batch();
        for sequence in first..(first + KEYS_PER_COMMIT).min(WRITES) {
            batch.write(ks, key(sequence), marked_value(OLD_MARK, sequence));
        }
        batch.commit().expect("write old value");
    }
    // The old generation's scan stops on this record, so its earlier files have
    // a target (native's filter Stop).
    stop_marker(db);
}

/// Value size of the stripe fixtures: 64 KiB fills a 1 MiB owner WAL file with
/// a few writes, so a pass has several whole files to reclaim.
const STRIPE_VALUE: usize = 64 * KIB as usize;
/// Live keys of the stripe fixtures, spanning about five owner WAL files.
const STRIPE_KEYS: u64 = 64;
/// Keys rewritten after the initial fill, so the old value is in a first and
/// in a later stripe while the latest value lies at the tail.
const STRIPE_OVERWRITTEN: [u64; 2] = [1, 40];
/// Keys deleted after the initial fill, so the old value is in a first and in
/// a later stripe and the tombstone lies at the tail.
const STRIPE_DELETED: [u64; 2] = [5, 45];

fn stripe_value(sequence: u64, tag: u8) -> Vec<u8> {
    let mut value = vec![tag; STRIPE_VALUE];
    value[..8].copy_from_slice(&sequence.to_be_bytes());
    value
}

/// One owner with a 1 MiB WAL file, full relocation budget, and `stripe_bytes`
/// per stripe.
fn stripe_fixture(stripe_bytes: u64) -> Fixture {
    stripe_fixture_with_file(stripe_bytes, FILE)
}

fn stripe_fixture_with_file(stripe_bytes: u64, wal_file_bytes: u64) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("relocation-stripes").unwrap(),
        1,
        8192,
        shape(),
        32,
        |config| {
            config.storage.batch_limits = BatchLimits {
                max_operations: 8,
                max_encoded_bytes: 128 * KIB as usize,
            };
            config.storage.group_limits = GroupLimits {
                max_batches: 32,
                max_encoded_bytes: 256 * KIB as usize,
            };
            config.storage.fragment_bytes = FRAGMENT;
            config.storage.wal_file_bytes = wal_file_bytes;
            config.timeout = Duration::from_secs(60);
            config.index.relocation_batch_max_bytes = Some(4 * 1024 * KIB as usize);
            config.index.relocation_max_reclaim_pct = 100;
            config.index.relocation_stripe_bytes = stripe_bytes;
            config.index.metrics_enabled = true;
        },
        |_| {},
    )
}

/// Writes `STRIPE_KEYS` live keys to the unfiltered keyspace, overwrites and
/// deletes some of them (originals in the first and in a later stripe), then
/// writes the stop marker that gives the data a target.
fn fill_stripes(db: &Arc<Db>) -> KeySpace {
    let ks = db.ks("a");
    for sequence in 0..STRIPE_KEYS {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), stripe_value(sequence, 1));
        batch.commit().expect("write stripe key");
    }
    for (index, &sequence) in STRIPE_OVERWRITTEN.iter().enumerate() {
        let original = indexed_address(db, ks, &key(sequence)).offset;
        assert_eq!(
            original / FILE >= 2,
            index == 1,
            "premise: key {sequence} original lies in the expected stripe range"
        );
    }
    for (index, &sequence) in STRIPE_DELETED.iter().enumerate() {
        let original = indexed_address(db, ks, &key(sequence)).offset;
        assert_eq!(
            original / FILE >= 2,
            index == 1,
            "premise: deleted key {sequence} original lies in the expected stripe range"
        );
    }
    for &sequence in &STRIPE_OVERWRITTEN {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), stripe_value(sequence, 2));
        batch.commit().expect("overwrite stripe key");
    }
    let mut deletes = db.write_batch();
    for &sequence in &STRIPE_DELETED {
        deletes.delete(ks, key(sequence));
    }
    deletes.commit().expect("delete stripe keys");
    stop_marker(db);
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify the stripe data set");
    ks
}

/// The indexed position of key `sequence` of keyspace "a".
fn indexed_first_keyspace(db: &Db, sequence: u64) -> VersionPosition {
    db.remote_for_test()
        .hybrid_table()
        .get(db.ks("a"), &key(sequence), newest_cut())
        .expect("lookup")
        .expect("indexed")
}

/// Re-points key 0 of "a" as a pass does with a durable copy; the address of
/// key 1 stands in for the copy. Returns the new position.
fn repoint_key_0(db: &Arc<Db>) -> VersionPosition {
    let core = db.remote_for_test().write_core();
    let (old, other) = (indexed_first_keyspace(db, 0), indexed_first_keyspace(db, 1));
    let new = old
        .repointed_to(other.location_id(), other.offset(), other.len())
        .expect("a valid address");
    let cell = core.table.shape().ks(db.ks("a")).cell_id(&key(0));
    core.table
        .relocation_apply(
            db.ks("a"),
            &cell,
            crate::distributed::hybrid::RelocationApply::Repoint(&[(key(0).into(), old, new)]),
            &[(0, serving_epoch(db), u64::MAX)],
        )
        .expect("re-point");
    new
}

/// Writes 8 KiB values of `sequences` into keyspace `name` and certifies them.
fn write_durable(db: &Arc<Db>, name: &str, sequences: std::ops::Range<u64>) {
    for sequence in sequences {
        let mut batch = db.write_batch();
        batch.write(db.ks(name), key(sequence), fill_value(sequence));
        batch.commit().expect("write");
    }
    flush_durable(db);
}

fn assert_re_point_survives_a_power_cut(mut fixture: Fixture, db: Arc<Db>, new: VersionPosition) {
    let epoch = serving_epoch(&db);
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 0, close(db));
    let reopened = indexed_first_keyspace(&db, 0);
    assert!(
        reopened.same_physical(&new),
        "the stored index lost the re-point: {reopened:?}, new {new:?}"
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

fn a_relocation_store_under_a_pin(promoted: bool) {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    write_durable(&db, "a", 0..2);
    db.remote_for_test()
        .force_rebuild_index()
        .expect("flush every cell");
    let core = db.remote_for_test().write_core();
    let q = core.table.last_processed();
    let new = repoint_key_0(&db);
    if promoted {
        core.table
            .large_table()
            .test_promote_flat_force(&**core.table);
    }
    let (parked, resume) = core.table.pause_next_pass();
    let deferred = std::thread::scope(|scope| {
        let resume = resume;
        let store = scope.spawn(|| {
            core.snapshot_table_for_relocation(q, &AtomicBool::new(false))
                .expect("relocation store")
        });
        parked.recv_timeout(WAIT).expect("the store chose its head");
        let pin = core.table.pin_cut(<BatchVersion as IndexCut>::NONE);
        resume.send(()).expect("resume the store");
        let deferred = store.join().expect("store thread");
        drop(pin);
        deferred
    });
    assert!(
        promoted || !deferred.stored,
        "a store that left the re-point out is usable: {deferred:?}"
    );
    let stored = core
        .snapshot_table_for_relocation(q, &AtomicBool::new(false))
        .expect("relocation store");
    assert!(stored.stored && stored.cut >= q, "{stored:?}, q {q:?}");
    assert_re_point_survives_a_power_cut(fixture, db, new);
}

fn owner_wal_exists(fixture: &Fixture, owner: usize, generation: u64, index: u64) -> bool {
    fixture
        .owner_database_root(owner)
        .join(format!("epoch_{generation:016x}"))
        .join(format!("wal_{index:016x}"))
        .exists()
}

fn assert_stripe_keys(db: &Db, label: &str) {
    let ks = db.ks("a");
    for sequence in 0..STRIPE_KEYS {
        let read = db
            .get(ks, &key(sequence))
            .unwrap_or_else(|error| panic!("{label}: read {sequence}: {error:?}"));
        let present = db
            .exists(ks, &key(sequence))
            .unwrap_or_else(|error| panic!("{label}: exists {sequence}: {error:?}"));
        if STRIPE_DELETED.contains(&sequence) {
            assert!(
                read.is_none() && !present,
                "{label}: deleted key {sequence} resurrected (get={}, exists={present})",
                read.is_some()
            );
            continue;
        }
        let value = read.unwrap_or_else(|| panic!("{label}: key {sequence} lost"));
        let tag = if STRIPE_OVERWRITTEN.contains(&sequence) {
            2
        } else {
            1
        };
        assert_eq!(
            value.as_ref(),
            stripe_value(sequence, tag).as_slice(),
            "{label}: key {sequence} has the wrong bytes"
        );
        assert!(
            present,
            "{label}: live key {sequence} is missing from exists"
        );
    }
}

/// The last live key must lie past two whole files, so a 2 MiB stripe needs
/// more than one stripe to cover the target.
fn assert_multiple_stripes(db: &Db, ks: KeySpace) {
    let last = indexed_address(db, ks, &key(STRIPE_KEYS - 1)).offset;
    let last_file = last - last % FILE;
    assert!(
        last_file > 2 * FILE,
        "premise: the live set spans more than two files, last key at {last}"
    );
}

/// Pins serving files of owner 0 for `session`; every one must be pinnable.
fn pin_files(fixture: &Fixture, generation: u64, session: u64, files: &[u64]) {
    for &file in files {
        let mut token = [0x5a; 16];
        token[0] = u8::try_from(file).expect("a small file index");
        assert!(
            fixture.nodes[0].pin_file_for_test(token, generation, session, file),
            "premise: file {file} is pinnable"
        );
    }
}

fn fill_deleted_stripes(db: &Arc<Db>) {
    let ks = db.ks("a");
    for sequence in 0..STRIPE_KEYS {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), stripe_value(sequence, 1));
        batch.commit().expect("write stripe key");
    }
    for sequence in 0..STRIPE_KEYS {
        let mut batch = db.write_batch();
        batch.delete(ks, key(sequence));
        batch.commit().expect("delete stripe key");
    }
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify the deleted stripe data set");
}

/// Builds an older sealed generation with a deleted stream, then runs the
/// first pass in the serving generation: it adopts the 4 MiB whole-file budget
/// and retires files 0..3, leaving the final partial file for the next pass.
fn reopened_sealed_fixture() -> (Fixture, Arc<Db>, u64, u64) {
    let fixture = stripe_fixture(64 * FILE);
    let db = open(&fixture);
    fill_deleted_stripes(&db);
    let generation = db.remote_for_test().write_core().epoch;
    let last_file = 4;
    assert!(
        owner_wal_exists(&fixture, 0, generation, last_file),
        "premise: the deleted stream spans through file {last_file}"
    );
    drop(db);
    let db = open(&fixture);
    assert!(
        db.remote_for_test().write_core().epoch > generation,
        "reopen opens a new serving generation above {generation}"
    );
    stop_marker(&db);
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify the serving Stop marker");
    let first = pass(&db);
    assert!(
        !first.deferred && first.stored_target.is_some(),
        "the first pass adopts the whole-file budget: {first:?}"
    );
    assert!(
        !owner_wal_exists(&fixture, 0, generation, 0),
        "the first pass retires file 0 below its 4 MiB target"
    );
    assert!(
        owner_wal_exists(&fixture, 0, generation, last_file),
        "the final partial file stays for the next pass"
    );
    (fixture, db, generation, last_file)
}
