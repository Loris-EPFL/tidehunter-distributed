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

/// Idle Native tier: the pass's store must ask for the copies' sync and wait for
/// the cut to cover every copy before it names them and the starts are adopted,
/// so after the pass the owner holds the copies durably.
#[test]
fn a_native_tier_pass_syncs_its_copies_before_it_stores_them() {
    let fixture = fixture();
    let db = open(&fixture);
    let ks = fill(&db);
    let before = offsets(&db, ks);
    let core = db.remote_for_test().write_core();
    let nudges_before = owner_nudges(core);
    let receipt = pass(&db);
    assert!(!receipt.deferred, "{receipt:?}");
    assert!(receipt.copied_survivors > 0, "{receipt:?}");
    assert_ne!(offsets(&db, ks), before, "survivors were re-pointed");
    let stats = core.durable_cut_stats();
    assert!(
        owner_nudges(core) > nudges_before,
        "no timer nudges: only the store asked an owner to sync"
    );
    assert!(
        stats.persisted_next > SURVIVORS,
        "the cut covers the copies the index now names: {stats:?}"
    );
    db.wait_for_background_threads_to_finish().unwrap();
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

/// Every exchange of a pass with an owner can fail: a failure that a later
/// pass can heal defers the pass, and the next pass finishes the work.
#[test]
fn an_owner_failure_at_any_exchange_defers_the_pass() {
    use std::io::ErrorKind::{BrokenPipe, ConnectionRefused, Other, TimedOut, WouldBlock};
    for (exchange, kind, breaks) in [
        ("connect", ConnectionRefused, true),
        ("relocation_page", BrokenPipe, true),
        ("relocation_page", WouldBlock, false),
        ("copy", TimedOut, false),
        ("file_inventory_page", TimedOut, true),
        ("retire_wal_files", TimedOut, true),
        ("retire_wal_files", Other, false),
    ] {
        let fixture = fixture();
        let db = open(&fixture);
        fill(&db);
        let generation = db.remote_for_test().write_core().epoch;
        defers_and_recovers(&db, &inject(&db, exchange, kind, breaks, "injected"));
        assert!(
            !owner_wal_exists(&fixture, 0, generation, 0),
            "{exchange}: the next pass reclaims file 0"
        );
        db.wait_for_background_threads_to_finish().unwrap();
    }
    // The list of a sealed stream's files.
    let (fixture, db, generation, final_file) = reopened_sealed_fixture();
    defers_and_recovers(
        &db,
        &inject(&db, "retirement_files", BrokenPipe, true, "injected"),
    );
    assert!(!owner_wal_exists(&fixture, 0, generation, final_file));
    db.wait_for_background_threads_to_finish().unwrap();
}

/// What no retry heals stops the database: an owner that answers that its data
/// is corrupt, or that our epoch is fenced.
#[test]
fn a_corrupt_or_fenced_owner_answer_stops_the_database() {
    use std::io::ErrorKind::{InvalidData, Other};
    for (kind, message) in [(InvalidData, "injected"), (Other, STALE_AUTHORITY)] {
        let fixture = fixture();
        let db = open(&fixture);
        fill(&db);
        inject(&db, "relocation_page", kind, false, message);
        let remote = db.remote_for_test();
        remote.background_relocation_pass(&AtomicBool::new(false));
        remote
            .ensure_healthy()
            .expect_err("the database stops on this answer");
    }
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

/// A nudge wakes a parked poller. [`fill`] certifies the data set, and the one
/// owner's poller then parks without a timer. A write is acknowledged at the
/// owner's page cache without nudging the cut, so the poller stays parked; a
/// flush for that write must reach the cut through a park exit and sync.
/// Negative control: with the poller wake removed, the fixture's own `fill`
/// wait times out at `durable cut did not cover sequence ...` before reaching
/// this test's wait.
#[test]
fn a_nudge_wakes_a_parked_poller() {
    let fixture = fixture();
    let db = open(&fixture);
    let ks = fill(&db);
    let core = db.remote_for_test().write_core();
    // The certification left the owner idle: wait until the poller is in a
    // park (entries exceed completed polls) after the certification.
    let deadline = Instant::now() + WAIT;
    loop {
        if core.durable_cut_park_entries(0) > core.durable_cut_park_samples(0) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the poller never parked after the certification",
        );
        std::thread::yield_now();
    }
    let parked = core.durable_cut_park_samples(0);
    let mut batch = db.write_batch();
    batch.write(ks, key(9_000), fill_value(9_000));
    batch.commit().expect("write");
    db.remote_for_test()
        .drain()
        .expect("publish the write before reading the exclusive cut");
    let published = db.remote_for_test().published_cut().expect("published cut");
    let last = BatchVersion {
        epoch: published.epoch,
        sequence: published
            .sequence
            .checked_sub(1)
            .expect("the fixture published the write"),
    };
    let before = core.durable_cut_stats();
    assert!(
        last.sequence >= before.persisted_next,
        "premise: the durable cut still lies below the write: last {last:?}, {before:?}",
    );
    core.flush_durable()
        .expect("the nudge wakes the parked poller");
    let stats = core.durable_cut_stats();
    assert!(
        stats.persisted_next > last.sequence,
        "the cut covers the batch: {stats:?}",
    );
    // The poller re-enters its idle park after it sent the report that advanced
    // the cut. The in-memory wait can return before that re-park; wait on the
    // observed sample, bounded by the test cap.
    let deadline = Instant::now() + WAIT;
    while core.durable_cut_park_samples(0) <= parked {
        assert!(
            Instant::now() < deadline,
            "the poller did not re-park after the nudge: {stats:?}",
        );
        std::thread::yield_now();
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A parked owner sync: the pass's store waits and names none of its copies. A
/// cancel ends the wait and the pass stores no region, adopts no start and
/// retires nothing. After the owner syncs, the next pass completes.
///
/// The owner is synced first, so no earlier sync can take the hold before the
/// copies are appended. At the park the test asserts that the copies
/// advanced the appended end and are still unsynced, so the park is on a persist
/// of them.
///
/// Negative control: let the store skip its wait and the pass stores the
/// re-points while their sync is parked.
#[test]
fn a_pass_whose_copies_cannot_be_synced_stores_nothing_and_the_next_pass_completes() {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    fill(&db);
    let core = db.remote_for_test().write_core();
    let epoch = core.epoch;
    let stored = core.table.stored_cut();
    let log = fixture.nodes[0].log_for_test(epoch);
    let frontier = log.frontier().unwrap();
    let pre_pass_appended = await_owner_synced(&log);
    assert_eq!(
        frontier.synced(),
        pre_pass_appended,
        "premise: the owner is synced before the pass"
    );
    // Park the persist that actually covers the copies: a lease namespace sync
    // that runs first must not take the pause.
    let (entered, resume) = log.pause_persist_covering(pre_pass_appended.saturating_add(1));
    let cancel = AtomicBool::new(false);
    let nudges = owner_nudges(core);
    let receipt = std::thread::scope(|scope| {
        let relocation = scope.spawn(|| db.remote_for_test().relocation_pass(false, &cancel));
        entered
            .recv_timeout(WAIT)
            .expect("the store nudged the owner into its sync");
        assert!(
            frontier.appended() > pre_pass_appended,
            "premise: the copies advanced the appended end"
        );
        assert!(
            frontier.synced() < frontier.appended(),
            "premise: the copies are not synced yet, so the park is on a persist of them"
        );
        await_targeted_sync(&db, nudges);
        assert!(
            !relocation.is_finished(),
            "the pass waits at the parked sync"
        );
        cancel.store(true, Ordering::Relaxed);
        db.remote_for_test().wake_relocation_waits();
        relocation.join().unwrap().expect("relocation pass")
    });
    assert!(receipt.deferred, "{receipt:?}");
    assert_eq!(receipt.stored_target, None, "{receipt:?}");
    assert_eq!(
        core.table.stored_cut(),
        stored,
        "no region names the copies"
    );
    core.ensure_healthy()
        .expect("a cancelled pass is not a failure");
    resume.send(()).unwrap();
    let receipt = pass(&db);
    assert!(!receipt.deferred, "{receipt:?}");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A failed durable-progress poll does not end the pass's wait and applies no
/// copied position; the retried poll completes the pass. This proves the
/// poll-failure path only: the
/// injected failure fires at the top of the owner's progress nudge, before it
/// looks at what is persisted, so it may hit an owner whose copies are already
/// synced. An owner fsync failure of the copies is the claim of
/// `a_failed_owner_persist_of_the_copies_never_re_points_the_index`.
///
/// Every ordering is forced by hooks, not by time: the persist that would
/// sync the copies is parked for the whole sequence, so no background round
/// can make them durable while the failed poll is the only durability path
/// under test; the first progress nudge parks before it runs; the test arms
/// the single-shot failure and, before it releases that nudge, parks the next
/// one (the poller's retry), so no later nudge can cover the copies. The test
/// then requires proof that the failure fired
/// (`live_progress_failure_consumed` and exactly one more failed poll counted
/// by the durable cut) while the pass still waits.
///
/// Negative controls (mutation runs): end the wait on a failed poll and the
/// `is_finished` assertion fails; omit `fail_next_live_progress` and the
/// consumed assertion fails.
#[test]
fn a_failed_progress_poll_does_not_end_the_durable_wait() {
    let fixture = fixture_with(shape());
    let db = open(&fixture);
    let ks = fill(&db);
    // A copied key: key 0 is the first write of the serving stream, so it lies
    // in WAL file 0, which every qualifying target reclaims.
    let copied_offset = |db: &Db| -> (u64, u64) {
        let address = indexed_address(db, ks, &key(0));
        (address.segment_generation, address.offset)
    };
    let before = copied_offset(&db);
    let core = db.remote_for_test().write_core();
    let log = fixture.nodes[0].log_for_test(core.epoch);
    let frontier = log.frontier().unwrap();
    let pre_pass_appended = await_owner_synced(&log);
    assert_eq!(
        frontier.synced(),
        pre_pass_appended,
        "premise: the owner is synced before the pass"
    );
    let report = |label: &str| {
        let frontier = log.frontier().unwrap();
        eprintln!(
            "{label}: root synced_end {} stream appended {} synced {}",
            log.position_frontier_for_test(),
            frontier.appended(),
            frontier.synced()
        );
    };
    let progress = crate::distributed::storage::LivePausePoint::ProgressBeforePersist;
    let (entered, resume) = log.pause_live(progress);
    // Park the persist that would sync the copies: under the current
    // semantics a raised demand (the lag timer or the nudge itself) runs a
    // serving round whose Appended persist covers the copies. The covering
    // pause freezes exactly that persist, so the copies stay unsynced while
    // the failed poll runs. A shorter persist
    // (a root catch-up or a lease namespace sync) leaves the pause armed for
    // the covering one.
    let (_cover_entered, cover_resume) =
        log.pause_persist_covering(pre_pass_appended.saturating_add(1));
    let cancel = AtomicBool::new(false);
    let poll_failures_before = core.durable_cut_stats().poll_failures;
    std::thread::scope(|scope| {
        let relocation = scope.spawn(|| db.remote_for_test().background_relocation_pass(&cancel));
        entered
            .recv_timeout(WAIT)
            .expect("the owner reached progress persistence");
        assert!(
            frontier.appended() > pre_pass_appended,
            "premise: the copies advanced the appended end"
        );
        assert!(
            frontier.synced() < frontier.appended(),
            "premise: the copies are not synced yet, so this poll is the one that covers them"
        );
        // The parked progress persist cannot advance durability, so the pass
        // must still wait for its copies when the failure is armed.
        assert!(
            !relocation.is_finished(),
            "premise: the pass is still waiting when the failed poll is armed"
        );
        report("progress persist parked");
        log.fail_next_live_progress();
        // Park the retry before the failing persist is released.
        let retry = log.pause_live(progress);
        resume.send(()).unwrap();
        retry
            .0
            .recv_timeout(WAIT)
            .expect("the poller retried after the failed progress persist");
        assert_eq!(
            core.durable_cut_stats().poll_failures,
            poll_failures_before + 1,
            "the durable cut counted the failed poll"
        );
        assert!(
            !relocation.is_finished(),
            "a failed poll does not end the wait"
        );
        // The injected failure is single-shot: the retried poll and the
        // released covering persist make the copies durable.
        retry.1.send(()).unwrap();
        // A pause that never fired keeps its resume pending: the first
        // covering persist takes it and runs through without blocking.
        cover_resume.send(()).unwrap();
        relocation.join().unwrap();
    });
    assert!(
        log.live_progress_failure_consumed(),
        "premise: the injected owner progress failure was consumed"
    );
    report("after the pass");
    assert_ne!(
        copied_offset(&db),
        before,
        "the completed pass re-pointed the copied key"
    );
    for sequence in (0..SURVIVORS).chain(PAD_BASE..PAD_BASE + PADDING) {
        let value = db
            .get(ks, &key(sequence))
            .expect("read")
            .expect("key retained");
        assert_eq!(
            value.as_ref(),
            fill_value(sequence).as_slice(),
            "key {sequence}: the pass preserves the value"
        );
    }
    core.ensure_healthy()
        .expect("a failed poll is not a database failure");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A pass whose scan ends are not synced within the timeout is deferred: a slow
/// owner does not stop the database.
#[cfg(feature = "test_methods")]
#[test]
fn a_slow_owner_sync_defers_the_background_pass() {
    let mut fixture = fixture();
    fixture.config.timeout = Duration::from_secs(5);
    let db = open(&fixture);
    let write = |sequence| {
        let mut batch = db.write_batch();
        batch.write(db.ks("a"), key(sequence), vec![1; VALUE]);
        batch.commit().expect("write");
    };
    write(0);
    let remote = db.remote_for_test();
    let log = fixture.nodes[0].log_for_test(remote.write_core().epoch);
    let synced_before = await_owner_synced(&log);
    let (_entered, resume) = log.pause_persist_covering(synced_before.saturating_add(1));
    write(1);
    remote.background_relocation_pass(&AtomicBool::new(false));
    assert_eq!(
        remote
            .value_reader()
            .service_for_test()
            .relocation_deferrals_for_test(),
        1
    );
    remote
        .ensure_healthy()
        .expect("a slow owner only defers the pass");
    resume.send(()).unwrap();
    db.wait_for_background_threads_to_finish().unwrap();
}

/// An owner persist failure of the RELOCATED COPIES must never reach a stored
/// region. Unlike the progress-poll test above, the failure here fires on the
/// persist of the adopted copies themselves, so the copies are appended and
/// cannot become durable. The injected failure is fail-stop, exactly like a
/// real sync failure (the owner poisons its writer), so this test claims what
/// is provable: the failure fired, no region was stored after the data set, and
/// the engine reports the failure instead of continuing. The byte-exact reads
/// run BEFORE the pass, while the database is quiescent, so no owner read lies
/// inside the pass's wait. It does not claim reads after the failure or a later
/// pass.
///
/// The hold is the persistence lock, not the syncer. One path persists the
/// appended copies: the log syncer. The store's nudge raises a barrier demand
/// on the syncer and parks (`request_barrier_sync`); it never syncs on its
/// worker. `AppendedPersistenceLocked` parks the first appended persist inside
/// `persist_scope_inner`, after it took the persistence lock and before the
/// injected failure is checked, so nothing syncs the copies until the test
/// releases the hold. The failed persist fails the owner's frontier, the owner
/// answers the next progress poll as stopped, and the cut failure ends the
/// store's wait, so the failure is consumed before the pass returns.
///
/// Negative control: let the store skip its wait and the pass stores the
/// re-points over the failed persist.
#[test]
fn a_failed_owner_persist_of_the_copies_never_reaches_a_stored_region() {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    let ks = fill(&db);
    let core = db.remote_for_test().write_core();
    let data_set_cut = core.table.current();
    let stored = core.table.stored_cut();
    let log = fixture.nodes[0].log_for_test(core.epoch);
    let frontier = log.frontier().unwrap();
    let pre_pass_appended = await_owner_synced(&log);
    assert_eq!(
        frontier.synced(),
        pre_pass_appended,
        "premise: the owner is synced before the pass"
    );
    // Byte-exact reads of the keys a re-point would move, while nothing else
    // runs.
    for sequence in (0..SURVIVORS).chain(PAD_BASE..PAD_BASE + PADDING) {
        let value = db
            .get(ks, &key(sequence))
            .expect("read")
            .unwrap_or_else(|| panic!("key {sequence} unreadable before the pass"));
        assert_eq!(
            value.as_ref(),
            fill_value(sequence).as_slice(),
            "key {sequence}: the data set reads byte-equal before the pass"
        );
    }
    let (entered, resume) =
        log.pause_live(crate::distributed::storage::LivePausePoint::AppendedPersistenceLocked);
    let cancel = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let relocation = scope.spawn(|| db.remote_for_test().background_relocation_pass(&cancel));
        entered
            .recv_timeout(WAIT)
            .expect("an appended persist of the copies parked under the persistence lock");
        // The premise of the injected failure: the copies are appended and
        // not synced, and the persist parked here is the only one that can
        // sync them. Arming the failure now excludes an earlier persist
        // consuming it.
        assert!(
            frontier.appended() > pre_pass_appended,
            "premise: the copies advanced the appended end"
        );
        assert!(
            frontier.synced() < frontier.appended(),
            "premise: the copies are not synced yet"
        );
        // The failure below is fail-stop by design (the owner poisons its
        // writer).
        assert!(
            !relocation.is_finished(),
            "premise: the pass is still waiting for its copies at the hold"
        );
        log.fail_next_appended_persist();
        resume.send(()).unwrap();
        relocation.join().unwrap();
    });
    assert!(
        core.table.current() > data_set_cut,
        "premise: at least one batch of copies was published past the data set"
    );
    assert!(
        log.appended_persist_failure_consumed(),
        "premise: the injected owner persist failure of the copies fired"
    );
    assert_eq!(
        core.table.stored_cut(),
        stored,
        "no region stored over a failed owner persist"
    );
    assert!(
        core.ensure_healthy().is_err(),
        "a failed persist of the copies is fail-stop, never a silent skip"
    );
    // Its first failure is one of the owner-terminal classes: the cut's failed
    // class (the pass was in its store wait), the owner's Poisoned verdict, or
    // the leased adoption's failed durability frontier (a write worker
    // observed the poisoned owner first). Which thread records first is a
    // race; all are fail-stop.
    let failure = core
        .first_failure
        .get()
        .expect("the pass records its first failure");
    assert!(
        failure.contains("durable cut failed")
            || failure.contains("Poisoned")
            || failure.contains("durability frontier failed"),
        "the pass ended on an owner-terminal class: {failure}"
    );
    // The injected failure is fail-stop: the owner poisons its writer and the
    // coordinator records the uncertain version, so no read is claimed here.
    // The sibling test at the parked-sync path owns the cancel and next-pass
    // claims; the crash test owns loss after a cancelled pass.
}

/// A database that fail-stopped on an owner persist failure must shut down
/// without waiting for the owner request deadline. The owner's control owner
/// stops its workers when a persistence fails; before this test, its sessions
/// kept retrying the read lane's pin-release (kind 26) until the 60 s owner
/// deadline, so every clean run of the sibling test spent 61 s in `Drop`.
/// The release now gets the terminal owner-failed answer, and the shutdown
/// bound below is a hang guard, not a latency premise.
#[test]
fn shutdown_after_a_failed_owner_persist_returns_without_the_owner_deadline() {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    let ks = fill(&db);
    // Open a live read grant (and so an owner pin) before the failure: the
    // shutdown path releases this pin, which is the request the defect held.
    // Read the same data and padding keys as the sibling test; a subset could
    // be served from the coordinator's cache without a remote grant.
    for sequence in (0..SURVIVORS).chain(PAD_BASE..PAD_BASE + PADDING) {
        db.get(ks, &key(sequence))
            .expect("read")
            .unwrap_or_else(|| panic!("key {sequence} unreadable before the pass"));
    }
    let core = db.remote_for_test().write_core();
    let log = fixture.nodes[0].log_for_test(core.epoch);
    let frontier = log.frontier().unwrap();
    let pre_pass_appended = await_owner_synced(&log);
    let (entered, resume) =
        log.pause_live(crate::distributed::storage::LivePausePoint::AppendedPersistenceLocked);
    let cancel = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let relocation = scope.spawn(|| db.remote_for_test().background_relocation_pass(&cancel));
        entered
            .recv_timeout(WAIT)
            .expect("an appended persist of the copies parked under the persistence lock");
        assert!(
            frontier.appended() > pre_pass_appended,
            "premise: the copies advanced the appended end"
        );
        log.fail_next_appended_persist();
        resume.send(()).unwrap();
        relocation.join().unwrap();
    });
    assert!(
        log.appended_persist_failure_consumed(),
        "premise: the injected owner persist failure fired"
    );
    assert!(
        core.ensure_healthy().is_err(),
        "premise: the failed persist fail-stopped the database"
    );
    let node = &fixture.nodes[0];
    let pins = node.live_pins_for_test();
    assert!(
        pins > 0,
        "premise: the read lane holds an owner pin that shutdown must release"
    );
    // The fail-stopped coordinator worker refuses control commands before
    // they reach the owner (`write_core/worker.rs`: it breaks on `failure`
    // before dequeuing `Command::Control`), so it cannot drive the owner's
    // queue. Drive the owner's queue directly with a barrier control: it takes
    // the owner-wide flush barrier, which fails on the failed frontier and
    // stops the queue. That is the state the pre-patch release retried for the
    // whole owner deadline. (`Status` takes no owner-wide flush.)
    let refused = core.control_owner(0, |client| client.status());
    assert!(
        refused.is_err(),
        "premise: the fail-stopped coordinator worker refuses its queued control"
    );
    assert!(
        node.barrier_control_for_test(u64::MAX).is_err(),
        "premise: the failed frontier fails the owner's flush barrier"
    );
    assert!(
        node.owner_control_stopped_for_test(),
        "premise: the failed flush barrier stopped the owner's control queue"
    );
    let answered_before = node.owner_failed_answers_for_test();
    let started = Instant::now();
    drop(db);
    let elapsed = started.elapsed();
    assert!(
        node.owner_failed_answers_for_test() > answered_before,
        "the pin release did not get the owner-failed answer from the stopped queue"
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "shutdown after the owner failure waited for the owner request deadline: {elapsed:?}"
    );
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

/// Crash cut with data loss. The owner's sync is parked, so the deferred pass
/// has written its copies but no root covers them. The crash point is that
/// instant: an IMAGE of the owner's files is taken while the sync is still
/// parked (the persist has not installed a root), and every byte above the
/// root-certified end is zeroed in the image. The parked persist is released
/// only afterwards, to stop the running owner; its effects are not in the
/// image. The owner then restarts from the image and the database reopens with
/// every key readable from its OLD position, bytes compared, and the old WAL
/// file still present. With the wait missing the pass would have stored the
/// re-points and the removals, and the reopened index would name bytes the
/// owner lost or lack keys the owner still holds.
///
/// The fixture keeps the copies ABOVE the root's `synced_end`: the pass appends
/// them at the head after the certified data set, and the parked persist is the
/// only path that could sync them.
/// The premise `root_synced < copy_end` is asserted before the loss. At the
/// park the test waits until a durable wait asked an owner to sync, asserts
/// that the pass still waits, and then cancels it. The byte checks run before
/// the old-file assertion, so a run without the wait fails on lost values
/// first.
///
/// Releasing the persist BEFORE zeroing is not a crash: the released persist
/// installs a root over the copies and the zeroing then wipes bytes that root
/// certifies, which owner recovery rightly rejects (`replay position is not a
/// frame boundary`).
///
/// Negative control: let the store skip its wait: the pass stores and retires
/// under the parked sync, and a key reads `None` or errors after the restart.
#[test]
fn a_native_tier_crash_after_a_cancelled_pass_loses_no_value() {
    let mut fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    fill(&db);
    db.remote_for_test()
        .write_core()
        .flush_index()
        .expect("store a region over the data set");
    assert_front_within_root(&db, &fixture, "after the data set");
    let core = db.remote_for_test().write_core();
    let epoch = core.epoch;
    let log = fixture.nodes[0].log_for_test(epoch);
    let _synced_end = await_owner_synced(&log);
    let frontier = log.frontier().unwrap();
    let synced = frontier.synced();
    assert_eq!(
        synced,
        frontier.appended(),
        "premise: the owner is synced before the pass, so `synced` is a frame boundary \
         and every byte below it survives a power cut"
    );
    // Park the persist that actually covers the copies: a lease namespace sync
    // that runs first must not take the pause.
    let (entered, resume) = log.pause_persist_covering(synced.saturating_add(1));
    drop(log);
    let cancel = AtomicBool::new(false);
    let nudges = owner_nudges(core);
    // The image must be taken while that sync is still parked and after the
    // pass ended without a re-point.
    std::thread::scope(|scope| {
        let relocation = scope.spawn(|| db.remote_for_test().background_relocation_pass(&cancel));
        entered
            .recv_timeout(WAIT)
            .expect("the store nudged the owner into its sync");
        await_targeted_sync(&db, nudges);
        assert!(
            !relocation.is_finished(),
            "premise: the pass is still waiting at the parked sync"
        );
        cancel.store(true, Ordering::Relaxed);
        db.remote_for_test().wake_relocation_waits();
        relocation.join().unwrap();
    });
    assert_front_within_root(&db, &fixture, "at the crash point");

    // The crash point: the owner's AND the coordinator's files with the sync
    // still parked. The coordinator's durable-cut record must not end up
    // naming bytes the owner image lost (the released persist would let the cut
    // actor record them in the live directory after this instant).
    let image = tempdir::TempDir::new("copy-durable-pass-image").unwrap();
    let owner_image = image.path().join("owner");
    let coordinator_image = image.path().join("coordinator");
    copy_dir(fixture.owner_database_root(0), &owner_image);
    copy_dir(&fixture.authority(), &coordinator_image);
    // A power cut keeps everything the owner's installed root certifies AND
    // everything the frontier fsynced; the two can differ by one fragment in
    // either direction. Bytes above both may be lost, so the boundary is their
    // maximum: zeroing from there removes only what a power cut can lose.
    let durable_log = fixture.nodes[0].log_for_test(epoch);
    let live_synced_end = durable_log.durable_progress().synced_end;
    let root_synced = durable_log.position_root_for_test().2;
    let copy_end = durable_log.frontier().unwrap().appended();
    drop(durable_log);
    let durable = live_synced_end.max(root_synced).max(synced);
    eprintln!(
        "crash point: pre-pass synced {synced}, live_synced_end {live_synced_end}, \
         root-certified synced_end {root_synced}, durable {durable}, copies end at {copy_end}"
    );
    assert!(
        durable < copy_end,
        "premise: the copies (end {copy_end}) lie above the durable end {durable}; \
         a sync over them makes the crash lose nothing and this test blind"
    );
    let nonzero = nonzero_image_bytes(&owner_image, epoch, durable, copy_end);
    eprintln!("crash image: {nonzero} nonzero bytes above the durable end");
    assert!(
        nonzero > 0,
        "premise: the simulated power cut removes actual bytes"
    );
    lose_everything_above(&owner_image, epoch, durable);

    // Stop everything (the release only lets the live owner finish) and put the
    // images back IN PLACE: files are rewritten through their existing paths
    // and directories are kept, because the owner binds the identity (device
    // and inode) of its target state directory and WAL files, and a deleted and
    // re-created tree is a different machine state, not a crash.
    resume.send(()).unwrap();
    db.wait_for_background_threads_to_finish().unwrap();
    fixture.stop_owners();
    fixture.drop_kernel_targets();
    restore_in_place(&owner_image, fixture.owner_database_root(0));
    restore_in_place(&coordinator_image, &fixture.authority());
    // The restore leaves what was written later; a cut process records nothing.
    super::durable_cut::clear_confirmed_mark(&fixture.authority());
    fixture.restart_owners().unwrap();
    let db = open(&fixture);
    let ks = db.ks("a");
    for sequence in (0..SURVIVORS).chain(PAD_BASE..PAD_BASE + PADDING) {
        // `exists` is index-only for a keyspace without key check: read the
        // bytes, which is what a lost value would change.
        let value = db
            .get(ks, &key(sequence))
            .unwrap_or_else(|error| panic!("read {sequence} after the crash: {error:?}"))
            .unwrap_or_else(|| panic!("key {sequence} lost"));
        assert_eq!(
            value.as_ref(),
            fill_value(sequence).as_slice(),
            "key {sequence} has the wrong bytes"
        );
    }
    db.wait_for_background_threads_to_finish().unwrap();
    assert!(
        owner_image
            .join(format!("epoch_{epoch:016x}/wal_{:016x}", 0))
            .exists(),
        "the old file is still there after a cancelled pass"
    );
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
    fixture.drop_kernel_targets();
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

/// A store waits for every write before it, as native syncs the value WAL before
/// it stores the region: a power cut of owner 1 after the store loses none of
/// them. The first round has no durable report before the store. A second cut
/// follows the reopen.
///
/// Negative control: let the store skip its wait: the cut drops the write the
/// region covers.
#[test]
fn a_stored_region_survives_a_power_cut_of_an_owner() {
    let mut fixture = eager_two_owner_fixture();
    let mut db = open(&fixture);
    put_on(&db, 0, KEPT_KEY, 0x01);
    for value in [0xa1, 0xa2] {
        put_on(&db, 1, CUT_KEY, value);
        flush_index(&db);
        let epoch = serving_epoch(&db);
        let (reopened, _) = crash_losing_unsynced_tail(&mut fixture, epoch, 1, close(db));
        db = reopened;
        assert_eq!(value_of(&db, CUT_KEY), Some(vec![value; VALUE]));
        assert_eq!(value_of(&db, KEPT_KEY), Some(vec![0x01; VALUE]));
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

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

#[test]
fn a_process_crash_at_each_store_boundary_keeps_the_writes_made_during_it() {
    for boundary in BOUNDARIES {
        writes_during_a_pass(boundary, None);
    }
}

#[test]
fn a_power_cut_at_each_store_boundary_leaves_a_prefix_of_the_writes_made_during_it() {
    for boundary in BOUNDARIES {
        writes_during_a_pass(boundary, Some(1));
    }
}

/// The store waits for a version fixed at capture, on its own thread: with
/// writers running the whole time every store stores, none defers, its cut
/// covers every write the publication tracker had passed when it began, and the
/// writers progress while it is parked. A write returns before the tracker
/// passes it, so the cut has no fixed distance to the next sequence.
#[test]
fn stores_under_constant_writes_complete_without_holding_the_writer() {
    struct Stop<'a>(&'a AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    const STORES: u64 = 20;
    const WRITERS: u64 = 4;
    let fixture = eager_two_owner_fixture();
    let db = open(&fixture);
    let stop = AtomicBool::new(false);
    let written = AtomicU64::new(0);
    let wait_for_writes = || {
        let target = written.load(Ordering::Acquire) + 4;
        let deadline = std::time::Instant::now() + WAIT;
        while written.load(Ordering::Acquire) < target {
            assert!(std::time::Instant::now() < deadline, "the writer stopped");
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        for writer in 0..WRITERS {
            let (db, stop, written) = (&db, &stop, &written);
            scope.spawn(move || {
                let mut sequence = 0;
                while !stop.load(Ordering::Acquire) {
                    let key = 10 + writer * 16 + sequence % 16;
                    put_on(db, (sequence % 2) as u32, key, 1);
                    sequence += 1;
                    written.fetch_add(1, Ordering::Release);
                    std::thread::sleep(Duration::from_millis(2));
                }
            });
        }
        let core = db.remote_for_test().write_core();
        let mut stored_count = 0;
        let mut waited = Duration::ZERO;
        for _ in 0..STORES {
            wait_for_writes();
            let (entered, resume) = core.table.pause_next_pass();
            // The tracker advances the applied prefix, which the pass names,
            // before it advances this floor.
            let passed = BatchVersion {
                epoch: core.epoch,
                sequence: core.published_floor(),
            };
            let pass = scope.spawn(|| core.snapshot_table().expect("store"));
            entered.recv_timeout(WAIT).expect("the store parked");
            wait_for_writes();
            let resumed = std::time::Instant::now();
            resume.send(()).expect("resume the store");
            let stored = pass.join().expect("store thread");
            waited += resumed.elapsed();
            stored_count += u64::from(stored.stored);
            assert!(
                stored.cut >= passed,
                "the stored cut {:?} misses writes below {passed:?}",
                stored.cut
            );
        }
        eprintln!(
            "stores: {stored_count}/{STORES} stored, mean store time {:?}",
            waited / STORES as u32
        );
        assert_eq!(stored_count, STORES);
    });
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A relocation store under a held checkpoint, with a write flushed past its
/// scan cut while it runs: it stores the re-point, the checkpoint keeps its
/// view, and after a power cut both the re-point and the newer value are there.
#[test]
fn a_relocation_store_under_a_checkpoint_keeps_the_writes_made_during_it() {
    let mut fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    write_durable(&db, "a", 0..2);
    db.remote_for_test()
        .force_rebuild_index()
        .expect("flush every cell");
    let core = db.remote_for_test().write_core();
    let q = core.table.last_processed();
    let new = repoint_key_0(&db);
    let old = indexed_first_keyspace(&db, 1);
    let (checkpoint, latch) = core.table.pin_checkpoint();
    let (parked, resume) = core.table.pause_next_pass();
    let stored = std::thread::scope(|scope| {
        let resume = resume;
        let store = scope.spawn(|| {
            core.snapshot_table_for_relocation(q, &AtomicBool::new(false))
                .expect("relocation store")
        });
        parked.recv_timeout(WAIT).expect("the store chose its head");
        put_on(&db, 0, 1, 0xb2);
        flush_written(&db, 100);
        resume.send(()).expect("resume the store");
        store.join().expect("store thread")
    });
    assert!(stored.stored && stored.cut >= q, "{stored:?}, q {q:?}");
    let seen = core
        .table
        .get(db.ks("a"), &key(1), checkpoint)
        .expect("checkpoint lookup")
        .expect("indexed at the checkpoint");
    assert!(seen.same_physical(&old), "{seen:?}, {old:?}");
    drop(latch);

    let epoch = serving_epoch(&db);
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 0, close(db));
    let reopened = indexed_first_keyspace(&db, 0);
    assert!(
        reopened.same_physical(&new),
        "the stored index lost the re-point: {reopened:?}, new {new:?}"
    );
    assert_eq!(value_of(&db, 1), Some(vec![0xb2; VALUE]));
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A threshold flush while the pass runs writes a blob above its head. The store
/// waits for it: after owner 1 loses its unsynced tail, every value the stored
/// region names is still there.
///
/// Negative control: wait only through the head: the region names the lost
/// write.
#[test]
fn a_flush_past_the_head_is_synced_before_the_store() {
    let mut fixture = flushing_two_owner_fixture();
    let db = open(&fixture);
    put_on(&db, 1, CUT_KEY, 0xa1);
    flush_durable(&db);
    let epoch = serving_epoch(&db);
    let (entered, resume) = db.remote_for_test().hybrid_table().pause_next_pass();
    std::thread::scope(|scope| {
        let resume = resume;
        let pass = scope.spawn(|| flush_index(&db));
        entered.recv_timeout(WAIT).expect("the pass parked");
        put_on(&db, 1, CUT_KEY, 0xb2);
        flush_written(&db, KEPT_KEY);
        resume.send(()).expect("resume the pass");
        pass.join().expect("store thread");
    });
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 1, close(db));
    assert_eq!(value_of(&db, CUT_KEY), Some(vec![0xb2; VALUE]));
    db.wait_for_background_threads_to_finish().unwrap();
}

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

#[test]
fn a_held_latch_below_a_flush_waits_for_the_flushed_writes() {
    a_held_latch_below_a_flush_stores_only_synced_blobs(false);
}

#[test]
fn a_held_latch_in_an_older_epoch_waits_for_the_flushed_writes() {
    a_held_latch_below_a_flush_stores_only_synced_blobs(true);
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

#[test]
fn a_store_over_a_dropped_version_waits_for_its_successor() {
    a_flush_below_a_dropped_version(None);
}

#[test]
fn a_stop_between_the_flush_and_the_store_replays_the_dropped_version() {
    a_flush_below_a_dropped_version(Some(SnapshotBoundary::AfterFlush));
}

/// An owner that restarts under a live coordinator while a store waits for its
/// sync cannot complete the wait: nothing is stored, and closing reports the
/// deferred store.
#[test]
fn an_owner_restart_during_the_store_wait_stores_nothing() {
    let mut fixture = eager_two_owner_fixture();
    fixture.config.timeout = Duration::from_secs(5);
    let db = open(&fixture);
    put_on(&db, 1, CUT_KEY, 0xa1);
    flush_durable(&db);
    flush_index(&db);
    let stored = db.remote_for_test().hybrid_table().stored_cut();
    put_on(&db, 1, CUT_KEY, 0xb2);
    fixture.stop_owners();
    let nudges = owner_nudges(db.remote_for_test().write_core());
    std::thread::scope(|scope| {
        let pass = scope.spawn(|| db.remote_for_test().write_core().flush_index().map(|_| ()));
        await_targeted_sync(&db, nudges);
        fixture.restart_owners().expect("restart the owners");
        pass.join()
            .expect("store thread")
            .expect_err("the restarted owner cannot complete the wait");
    });
    assert_eq!(db.remote_for_test().hybrid_table().stored_cut(), stored);
    db.wait_for_background_threads_to_finish()
        .expect_err("closing reports the store it could not make");
}

/// A pass reads the durable ends when it takes the fronts, under its pass lock.
/// A pass that waited must not store a lower front than a pass that ran first
/// and retired files below it, so it may not use an end read before it waited.
/// Here the pass parks after it chose its head, owner 1 syncs a later batch,
/// and the stored front must lie above the end owner 1 had before the pass.
///
/// Negative control (base): the ends are read before the pass, and the stored
/// front is the old end.
#[test]
fn a_parked_pass_stores_the_durable_end_it_reads_after_the_park() {
    let fixture = eager_two_owner_fixture();
    let db = open(&fixture);
    put_on(&db, 1, CUT_KEY, 0xa1);
    flush_durable(&db);
    let epoch = serving_epoch(&db);
    let synced = || {
        fixture.nodes[1]
            .log_for_test(epoch)
            .durable_progress()
            .synced_end
    };
    let before = synced();
    put_on(&db, 1, CUT_KEY, 0xb2);
    let (entered, resume) = db.remote_for_test().hybrid_table().pause_next_pass();
    std::thread::scope(|scope| {
        let resume = resume;
        let pass = scope.spawn(|| flush_index(&db));
        entered.recv_timeout(WAIT).expect("the pass parked");
        flush_durable(&db);
        resume.send(()).expect("resume the pass");
        pass.join().expect("store thread");
    });
    let partition = db.remote_for_test().write_core().config.endpoints[1].partition;
    let front = db
        .remote_for_test()
        .hybrid_table()
        .stored_fronts()
        .into_iter()
        .find(|front| front.partition == partition && front.generation == epoch)
        .expect("a stored front of owner 1");
    assert!(
        front.replay_from > before,
        "stored front {} is at or below the end {before} read before the pass",
        front.replay_from
    );
    assert!(front.replay_from <= synced(), "{front:?}");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The forced store of a relocation pass re-writes the region after it flushed
/// every dirty cell; it must keep its fronts within the durable ends too.
///
/// Negative control (base): the open fails after the power cut.
#[test]
fn a_forced_relocation_store_over_an_unsynced_write_opens_after_a_power_cut() {
    // Eager flushes: the first store reaches the head.
    let mut fixture = eager_two_owner_fixture();
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    put_on(&db, 0, KEPT_KEY, 0x01);
    for sequence in 0..200 {
        put_on(&db, 0, PAD_BASE + sequence % 20, 1);
    }
    stop_marker(&db);
    flush_durable(&db);
    // A stored region at the head and a checkpoint latch on it: the pass's
    // ordinary store cannot advance, so its covering store is the forced one.
    flush_index(&db);
    let table = db.remote_for_test().hybrid_table();
    let latch = table.pin_cut(table.last_processed());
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
        paused.recv_timeout(WAIT).expect("the pass parked");
        put_on(&db, 1, CUT_KEY, 0xb2);
        release.send(()).expect("resume the pass");
        let receipt = relocation.join().expect("relocation thread");
        assert!(receipt.stored_forced, "{receipt:?}");
    });
    drop(latch);
    assert!(
        !owner_wal_exists(&fixture, 0, epoch, 0),
        "premise: the pass retired the first file"
    );
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 1, close(db));
    assert_eq!(value_of(&db, KEPT_KEY), Some(vec![0x01; VALUE]));
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A store that holds a range drop waits until the drop is durable and then
/// stores. While it waits, owner 1 syncs one write and takes another that it
/// has not synced when the store runs.
///
/// Negative control (base): the open fails after the power cut.
#[test]
fn a_deferred_drop_store_over_an_unsynced_write_opens_after_a_power_cut() {
    let mut fixture = eager_two_owner_fixture();
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    put_on(&db, 1, KEPT_KEY, 0x01);
    // Owner 0 needs a stream before its sync can be parked.
    put_on(&db, 0, KEPT_KEY + 1, 0x01);
    flush_durable(&db);
    let owner_log = |node: usize| fixture.nodes[node].log_for_test(epoch);
    let dropping = owner_log(0);
    let synced = await_owner_synced(&dropping);
    // Park the sync that would make the drop durable, so the store waits.
    let (entered, resume) = dropping.pause_persist_covering(synced.saturating_add(1));
    drop(dropping);
    on_owner(0, || {
        db.remote_for_test().drop_cells(
            db.ks("a"),
            crate::cell::CellId::Integer(0),
            crate::cell::CellId::Integer(0),
        )
    })
    .expect("range drop on owner 0");
    let release_owner_1 = std::thread::scope(|scope| {
        let resume = resume;
        let store = scope.spawn(|| flush_index(&db));
        entered
            .recv_timeout(WAIT)
            .expect("the store's wait nudged owner 0 into its sync");
        // Owner 1 syncs this write for the store's wait, then takes one more
        // whose sync stays parked through the crash.
        put_on(&db, 1, CUT_KEY, 0xa1);
        let second = owner_log(1);
        let synced = await_owner_synced(&second);
        let (_parked, release) = second.pause_persist_covering(synced.saturating_add(1));
        put_on(&db, 1, CUT_KEY, 0xb2);
        resume.send(()).expect("release the parked sync");
        store.join().expect("store thread");
        release
    });
    let finish = close(db);
    let (db, lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 1, move || {
        release_owner_1.send(()).expect("release owner 1");
        finish();
    });
    assert!(
        lost > 0,
        "premise: the later write is unsynced at the store"
    );
    assert_eq!(value_of(&db, KEPT_KEY), None, "the stored drop holds");
    assert_eq!(value_of(&db, CUT_KEY), Some(vec![0xa1; VALUE]));
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A range drop made while the pass stores a stripe is the last write. The
/// store waits for that drop and not for a later version, so the pass
/// completes on an idle database.
///
/// Negative control (mutation run): wait for one version above the drop floor
/// and the pass never ends.
#[test]
fn a_pass_completes_after_a_drop_captured_by_its_store() {
    let fixture = eager_two_owner_fixture();
    let db = open(&fixture);
    put_on(&db, 0, KEPT_KEY, 0x01);
    for sequence in 0..200 {
        put_on(&db, 0, PAD_BASE + sequence % 20, 1);
    }
    stop_marker(&db);
    flush_durable(&db);
    let (entered, parked) = db.remote_for_test().hybrid_table().pause_next_pass();
    let cancel = AtomicBool::new(false);
    let (done, finished) = std::sync::mpsc::sync_channel(1);
    let receipt = std::thread::scope(|scope| {
        let parked = parked;
        scope.spawn(|| done.send(db.remote_for_test().relocation_pass(false, &cancel)));
        entered.recv_timeout(WAIT).expect("the pass's store parked");
        let dropped = on_owner(0, || {
            db.remote_for_test().drop_cells(
                db.ks("a"),
                crate::cell::CellId::Integer(0),
                crate::cell::CellId::Integer(0),
            )
        })
        .expect("range drop during the store");
        let stats = db.remote_for_test().write_core().durable_cut_stats();
        assert!(
            stats.persisted_next <= dropped.sequence,
            "premise: the drop is not durable at the store: {dropped:?}, {stats:?}"
        );
        parked.send(()).expect("resume the store");
        let receipt = finished.recv_timeout(WAIT);
        // Ends a wait that would never end, so the scope can join.
        cancel.store(true, Ordering::Relaxed);
        db.remote_for_test().wake_relocation_waits();
        receipt
            .expect("the pass waits for a version that no write has")
            .expect("relocation pass")
    });
    assert!(!receipt.deferred, "{receipt:?}");
    assert!(receipt.stored_target.is_some(), "{receipt:?}");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The shutdown store over an unsynced write. Closing the database stores the
/// region and then seals the owners' logs, which syncs them; the power cut
/// falls between the two.
///
/// Negative control (base): the open fails after the power cut.
#[test]
fn a_shutdown_store_over_an_unsynced_write_opens_after_a_power_cut() {
    let mut fixture = eager_two_owner_fixture();
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    put_on(&db, 1, CUT_KEY, 0xa1);
    flush_durable(&db);
    let owner = fixture.nodes[1].log_for_test(epoch);
    let synced = await_owner_synced(&owner);
    // Park the first sync that would cover the overwrite: the seal's.
    let (entered, resume) = owner.pause_persist_covering(synced.saturating_add(1));
    drop(owner);
    put_on(&db, 1, CUT_KEY, 0xb2);
    let shutdown = std::thread::spawn(move || db.wait_for_background_threads_to_finish());
    entered
        .recv_timeout(WAIT)
        .expect("the shutdown reached the owner's sync");
    let (db, lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 1, move || {
        resume.send(()).expect("release the parked sync");
        shutdown
            .join()
            .expect("shutdown thread")
            .expect("shutdown after the release");
    });
    assert!(lost > 0, "premise: the overwrite is unsynced at the store");
    assert_eq!(value_of(&db, CUT_KEY), Some(vec![0xa1; VALUE]));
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

#[test]
fn a_power_cut_after_an_overwrite_during_relocation_loses_no_value() {
    power_cut_after_a_hiding_write(Hide::Overwrite, false);
}

#[test]
fn a_power_cut_after_a_delete_during_relocation_loses_no_value() {
    power_cut_after_a_hiding_write(Hide::Delete, false);
}

#[test]
fn a_power_cut_after_a_range_drop_during_relocation_loses_no_value() {
    power_cut_after_a_hiding_write(Hide::DropRange, false);
}

#[test]
fn a_power_cut_after_an_overwrite_of_an_older_generation_value_loses_no_value() {
    power_cut_after_a_hiding_write(Hide::Overwrite, true);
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

/// Closing the database ends the pass's wait for a stuck owner at once.
///
/// Negative control: without the cancel check in the wait, the relocation
/// worker never joins and the close does not reach its snapshot.
#[test]
fn closing_the_database_ends_a_stuck_durable_wait_at_once() {
    let ParkedPass {
        fixture,
        db,
        epoch,
        paused,
        release,
    } = parked_pass_setup();
    db.start_relocation().expect("start relocation");
    paused.recv_timeout(WAIT).expect("the pass parked");
    let (stuck, unstick) = stick_owner_1(&fixture, &db, epoch);
    release.send(()).expect("resume the pass");
    stuck
        .recv_timeout(WAIT)
        .expect("the pass's wait nudged owner 1 into its sync");
    let (at_snapshot, reached) = std::sync::mpsc::sync_channel(1);
    let (proceed, resume_close) = std::sync::mpsc::sync_channel(1);
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .checkpoint_pause = Some((at_snapshot, resume_close));
    let closing = std::thread::spawn(move || db.wait_for_background_threads_to_finish());
    reached
        .recv_timeout(Duration::from_secs(30))
        .expect("the close joined the relocation worker");
    proceed.send(()).expect("resume the close");
    unstick.send(()).expect("release owner 1");
    closing.join().expect("close thread").expect("close");
}

/// The pass waits for a stuck owner, adopting nothing, and completes and
/// retires the old file once the owner syncs.
#[test]
fn a_pass_waits_for_a_stuck_owner_and_completes_after_it() {
    let ParkedPass {
        fixture,
        db,
        epoch,
        paused,
        release,
    } = parked_pass_setup();
    let cancel = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let release = release;
        let relocation = scope.spawn(|| db.remote_for_test().background_relocation_pass(&cancel));
        paused.recv_timeout(WAIT).expect("the pass parked");
        let (stuck, unstick) = stick_owner_1(&fixture, &db, epoch);
        release.send(()).expect("resume the pass");
        stuck
            .recv_timeout(WAIT)
            .expect("the pass's wait nudged owner 1 into its sync");
        assert!(!relocation.is_finished(), "the pass waits for owner 1");
        assert!(
            owner_wal_exists(&fixture, 0, epoch, 0),
            "no start was adopted, so the old file stays"
        );
        unstick.send(()).expect("release owner 1");
        relocation.join().expect("relocation thread");
    });
    db.remote_for_test()
        .write_core()
        .ensure_healthy()
        .expect("a wait is not a failure");
    assert!(
        !owner_wal_exists(&fixture, 0, epoch, 0),
        "the pass retires the old file after the wait"
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The pass reads records in pages of one request per owner. A failed page is
/// read again record by record: the pass copies every survivor, rejects none
/// and keeps every value. The filtered keyspace of the stop marker takes the
/// same fallback for its callback.
#[test]
fn a_failed_page_read_copies_every_survivor_record_by_record() {
    let fixture = fixture();
    let db = open(&fixture);
    let ks = fill(&db);
    let before = offsets(&db, ks);
    db.remote_for_test()
        .value_reader()
        .set_read_many_fault_for_test(Some(std::io::ErrorKind::PermissionDenied));
    let receipt = pass(&db);
    assert!(receipt.copied_survivors > 0, "{receipt:?}");
    assert_eq!(receipt.rejected_survivors, 0, "{receipt:?}");
    assert_ne!(offsets(&db, ks), before, "survivors were re-pointed");
    for sequence in (0..SURVIVORS).chain(PAD_BASE..PAD_BASE + PADDING) {
        let value = db
            .get(ks, &key(sequence))
            .expect("read")
            .unwrap_or_else(|| panic!("key {sequence} lost"));
        assert_eq!(
            value.as_ref(),
            fill_value(sequence).as_slice(),
            "{sequence}"
        );
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Consecutive passes complete without failure: the first pass waits for its
/// copies and completes, an ordinary write proceeds between the passes, and
/// the second pass returns without deferring. The second pass may find no
/// reclaimable target; the test proves that neither pass fails or livelocks,
/// not that the second one waits.
#[test]
fn consecutive_passes_complete_without_failure() {
    let fixture = fixture();
    let db = open(&fixture);
    let ks = fill(&db);
    let first = pass(&db);
    assert!(!first.deferred, "{first:?}");
    assert!(
        first.copied_survivors > 0,
        "premise: the first pass has survivors to copy: {first:?}"
    );
    let mut batch = db.write_batch();
    batch.write(ks, key(WRITES), vec![9; VALUE]);
    batch.commit().expect("ordinary writes proceed");
    let second = pass(&db);
    assert!(!second.deferred, "{second:?}");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The relocation scan freezes `Q` against the published floor. Frontiers are
/// exclusive, so an idle database after `flush_durable` has `Q == published_next`
/// (every batch below it published and synced), and the pass must run; a `Q`
/// one past the floor names a batch that may still be published under the scan
/// and is refused with the typed error.
#[test]
fn a_pass_accepts_a_stable_cut_at_the_published_floor_and_refuses_one_above_it() {
    let fixture = fixture();
    let db = open(&fixture);
    let ks = db.ks("a");
    let mut batch = db.write_batch();
    batch.write(ks, key(0), vec![1; VALUE]);
    batch.commit().expect("write");
    let remote = db.remote_for_test();
    let core = remote.write_core();
    core.flush_durable().expect("certify the write");
    let published_next = core.published_next();
    let q = core.table.last_processed();
    assert_eq!(
        (q.epoch, q.sequence),
        (core.epoch, published_next),
        "premise: an idle certified database sits exactly at the floor"
    );
    let cancel = AtomicBool::new(false);
    remote
        .relocation_pass(false, &cancel)
        .expect("a stable cut at the published floor is accepted");

    let above = BatchVersion {
        epoch: core.epoch,
        sequence: published_next + 1,
    };
    core.table.advance_applied(above);
    assert_eq!(
        core.table.last_processed(),
        above,
        "premise: Q moved one past the floor"
    );
    let error = remote
        .relocation_pass(false, &cancel)
        .expect_err("a stable cut above the published floor is refused");
    assert!(
        error.to_string().contains("exceeds published floor"),
        "{error}"
    );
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

/// A sealed-file Busy reply increments the coordinator counter once. A
/// completed retirement after the record lease is released does not.
#[test]
fn a_busy_sealed_retirement_reply_is_counted_but_completion_is_not() {
    let fixture = fixture_with(shape());
    let db = open(&fixture);
    let ks = db.ks("a");
    write_old_generation(&db, ks);
    let address = indexed_address(&db, ks, &key(0));
    let old_epoch = db.remote_for_test().write_core().epoch;
    db.remote_for_test().write_core().flush_durable().unwrap();
    db.wait_for_background_threads_to_finish().unwrap();

    let db = open(&fixture);
    let ks = db.ks("a");
    let mut batch = db.write_batch();
    batch.write(ks, key(1000), marked_value(NEW_MARK, 1000));
    batch.commit().expect("write new value");
    db.remote_for_test().write_core().flush_durable().unwrap();

    let endpoint = &fixture.config.endpoints[0];
    let mut tls = fixture.config.tls.clone();
    tls.server_name = endpoint.server_name.clone();
    let mut client = Client::connect(
        &endpoint.address,
        &tls,
        WAIT,
        fixture.config.partition_config(1, endpoint.partition),
        &fixture.shape,
    )
    .unwrap();
    let epoch = db.remote_for_test().write_core().epoch;
    let lease = client.resolve_live_records(epoch, &[address]).unwrap();
    let victim = lease.entries[0].segment.path.clone();
    let victim_file = lease.entries[0].segment.file_index * lease.entries[0].segment.bytes;
    let victim_log = fixture.nodes[0].sealed_log_for_test(old_epoch);
    let (earlier_events, earlier_dropped) = victim_log.take_busy_events();
    assert_eq!(
        (earlier_events.len(), earlier_dropped),
        (0, 0),
        "premise: no earlier Busy causes"
    );
    assert!(victim.exists(), "premise: the pinned old file exists");
    let remote = db.remote_for_test();
    let before = remote.retirement_busy_replies();
    assert_eq!(before, 0, "premise: no earlier Busy replies");
    // The lease is held before the first pass, so no pass can retire the
    // victim first. The old generation is three 1 MiB files (`WRITES` x `VALUE`
    // is 2.4 MiB); a pass retires only whole files below its span target, and
    // the target is file-aligned, so the victim (which holds the first record)
    // is in file 0. Three attempts bound the loop: the first pass names the
    // generation-1 front by its forced store, the second retires the files
    // below that front, and the third is a spare for a pass consumed by an
    // adoption step. A fourth attempt with no Busy reply means no pass reaches
    // the owner retirement.
    let mut blocked_passes = 0;
    while remote.retirement_busy_replies() == before {
        assert!(
            blocked_passes < 3,
            "no pass reached the owner retirement in three attempts"
        );
        let blocked = pass(&db);
        assert!(!blocked.deferred, "Busy does not defer a pass: {blocked:?}");
        if remote.retirement_busy_replies() > before {
            assert!(
                blocked.files_left > 0,
                "the pinned file is left: {blocked:?}"
            );
        }
        blocked_passes += 1;
    }
    let (events, dropped) = victim_log.take_busy_events();
    assert_eq!(dropped, 0, "no Busy causes were lost");
    let pinned = crate::distributed::storage::BusyEvent {
        epoch: old_epoch,
        file: victim_file,
        cause: crate::distributed::storage::BusyCause::RecordPin,
    };
    assert!(
        !events.is_empty() && events.iter().all(|event| *event == pinned),
        "every counted Busy came from the held record pin on this victim: {events:?}"
    );
    assert_eq!(
        remote.retirement_busy_replies() - before,
        u64::try_from(events.len()).unwrap(),
        "{events:?}"
    );
    assert!(victim.exists(), "the pinned file was not retired");
    client
        .release_live_epoch_pin(epoch, lease.epoch_pin_token)
        .unwrap();
    // The next pass has the same whole-file target (it did not advance) and
    // retries the retirement, as native's gc does.
    let completed = pass(&db);
    assert!(!completed.deferred, "{completed:?}");
    assert!(!victim.exists(), "the unpinned file was retired");
    assert_eq!(completed.files_left, 0, "{completed:?}");
    assert_eq!(address.segment_generation, old_epoch);
    let value = db.get(ks, &key(1000)).unwrap().unwrap();
    assert_eq!(value.as_ref(), marked_value(NEW_MARK, 1000).as_slice());
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Owner crash after the retirement of its LAST data file.
///
/// Generation 1 writes until its newest write lies in the second fragment of a
/// file, so the stream ends exactly at a file boundary when the generation
/// closes. Generation 2 writes the keys that stay, and one pass removes every
/// generation-1 value: the whole sealed generation is dead, so every file of it
/// retires, including the one that ends at the allocator. The owner then
/// restarts (a crash: no shutdown of the owner state) and the database opens
/// again. Before fix A' the owner recovered its end from the scan origin only
/// and the open failed for good with "sealed WAL ends below the required
/// position". Every kept key must read back byte-equal, and the removed keys
/// must stay removed.
#[test]
fn an_owner_restart_after_the_last_data_file_retired_still_opens_and_serves_every_key() {
    let mut fixture = fixture_with(shape());
    let db = open(&fixture);
    let first_generation = db.remote_for_test().write_core().epoch;
    let ks = db.ks("a");
    let mut old_keys = 0;
    loop {
        // A geometry change that skips fragment 5 must fail here, not fill the
        // disk: two `WRITES` keys is twice the data set the fragment target
        // needs at 8 KiB per value.
        assert!(
            old_keys < 2 * WRITES,
            "{old_keys} keys never reached fragment 5 of the {FILE}-byte files"
        );
        let mut batch = db.write_batch();
        for sequence in old_keys..old_keys + KEYS_PER_COMMIT {
            batch.write(ks, key(sequence), marked_value(OLD_MARK, sequence));
        }
        batch.commit().expect("write");
        old_keys += KEYS_PER_COMMIT;
        let address = indexed_address(&db, ks, &key(old_keys - 1));
        // Fragment 5 is the second fragment of file 2: the stream ends there.
        if address.offset / FRAGMENT >= 5 {
            break;
        }
    }
    // The stop record lies above the data set, so the scan has a target and
    // the certified bytes are below it.
    stop_marker(&db);
    let marker = db
        .remote_for_test()
        .hybrid_table()
        .get(db.ks("s"), &key(STOP_MARKER), newest_cut())
        .expect("lookup")
        .expect("indexed");
    let stream_end = marker.offset() + u64::from(marker.len());
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify generation 1");
    db.wait_for_background_threads_to_finish().unwrap();

    let db = open(&fixture);
    let ks = db.ks("a");
    const NEW_KEYS: u64 = 20;
    for sequence in 1000..1000 + NEW_KEYS {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), marked_value(NEW_MARK, sequence));
        batch.commit().expect("write");
    }
    db.remote_for_test()
        .write_core()
        .flush_durable()
        .expect("certify generation 2");
    // Generation 1 closed before any region store, so its start is seeded at
    // open with no stored front: the first pass has no watermark for it
    // (`take_snapshot` skips such a stream) and its forced store is what
    // names a front. A later pass then retires the files, the last one
    // included. At most three passes may be needed; none retiring would be a
    // stream-bound leak.
    let epoch_directory = fixture
        .owner_database_root(0)
        .join(format!("epoch_{first_generation:016x}"));
    // Frame files only: files wholly after the stream end are lookahead and
    // hold no frame, so their retirement is not part of this property.
    let wal_files = || -> Vec<String> {
        std::fs::read_dir(&epoch_directory)
            .expect("generation 1 directory")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| {
                name.strip_prefix("wal_")
                    .and_then(|index| u64::from_str_radix(index, 16).ok())
                    // The marker's own file holds a frame the generation needs.
                    .is_some_and(|index| index * FILE < marker.offset() - marker.offset() % FILE)
            })
            .collect()
    };
    let mut retired_after_pass = None;
    for number in 1..=6 {
        let receipt = pass(&db);
        let fronts = db.remote_for_test().hybrid_table().stored_fronts();
        let remaining = wal_files();
        let remote = db.remote_for_test();
        eprintln!(
            "liveness pass {number}: receipt {receipt:?} stored fronts {fronts:?} \
             generation 1 WAL files {remaining:?} busy replies {} owner busy retirements {} \
             missing rows {}",
            remote.retirement_busy_replies(),
            fixture.nodes[0].file_maintenance_stats().busy_retirements,
            remote.retirement_missing_rows(),
        );
        assert!(!receipt.deferred, "pass {number}: {receipt:?}");
        if remaining.is_empty() {
            retired_after_pass = Some(number);
            break;
        }
    }
    let retired_after_pass = retired_after_pass.unwrap_or_else(|| {
        panic!(
            "generation 1 kept its WAL files {:?} after three passes: stream-bound leak",
            wal_files()
        )
    });
    eprintln!("generation 1 fully retired after pass {retired_after_pass}");
    // Premise of the frame-file filter above: every file it leaves out lies
    // wholly after the stream end and holds no frame. A file is either all
    // zero or holds only the owner's skip marker (8 x 0xff, then zeros): the
    // owner closes a granted live extent at the next file start with that
    // marker, and it is not a frame.
    // At least one such file must exist, or the exclusion would be untested.
    // Negative control: counting a frame-holding file as lookahead (the bound
    // moved one file down) makes the check fail.
    let mut lookahead = 0;
    for entry in std::fs::read_dir(&epoch_directory).expect("generation 1 directory") {
        let entry = entry.expect("entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(index) = name
            .strip_prefix("wal_")
            .and_then(|index| u64::from_str_radix(index, 16).ok())
        else {
            continue;
        };
        if index * FILE < stream_end {
            continue;
        }
        lookahead += 1;
        let bytes = std::fs::read(entry.path()).expect("read lookahead file");
        let only_zeros = bytes.iter().all(|byte| *byte == 0);
        let only_skip_marker = bytes.len() >= 8
            && bytes[..8].iter().all(|byte| *byte == 0xff)
            && bytes[8..].iter().all(|byte| *byte == 0);
        assert!(
            only_zeros || only_skip_marker,
            "lookahead file {name} holds a frame after the stream end {stream_end}"
        );
    }
    assert!(
        lookahead > 0,
        "premise: the owner kept a frameless lookahead file"
    );
    // The crash point: an image of the owner's and the coordinator's files right
    // after the retirement, before any shutdown. `stop_owners` is a graceful
    // stop (it may write a SEAL), so the first restart below puts this image
    // back in place: a kill.
    let image = tempdir::TempDir::new("liveness-image").unwrap();
    let owner_image = image.path().join("owner");
    let coordinator_image = image.path().join("coordinator");
    copy_dir(fixture.owner_database_root(0), &owner_image);
    copy_dir(&fixture.authority(), &coordinator_image);
    eprintln!(
        "image: generation 1 directory entries {:?}",
        std::fs::read_dir(owner_image.join(format!("epoch_{first_generation:016x}")))
            .map(|entries| entries
                .map(|entry| entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned())
                .collect::<Vec<_>>())
            .unwrap_or_default()
    );
    db.wait_for_background_threads_to_finish().unwrap();

    // The owner restarts three times in a row. The first restart is a kill: the
    // image is restored in place, so generation 1 has no SEAL record when the
    // owner recovers it (the no-SEAL floor path); the first recovery writes the
    // SEAL and the later ones read it back. Every open must succeed and serve
    // every key.
    for restart in 1..=3 {
        fixture.stop_owners();
        if restart == 1 {
            fixture.drop_kernel_targets();
            restore_in_place(&owner_image, fixture.owner_database_root(0));
            restore_in_place(&coordinator_image, &fixture.authority());
        }
        fixture.restart_owners().unwrap();
        let db = open(&fixture);
        let ks = db.ks("a");
        for sequence in 1000..1000 + NEW_KEYS {
            let value = db
                .get(ks, &key(sequence))
                .unwrap_or_else(|error| panic!("restart {restart}: read {sequence}: {error:?}"))
                .unwrap_or_else(|| panic!("restart {restart}: key {sequence} lost"));
            assert_eq!(
                value.as_ref(),
                marked_value(NEW_MARK, sequence).as_slice(),
                "restart {restart}: key {sequence} has the wrong bytes"
            );
        }
        // An unfiltered keyspace copies every live entry below its target, so
        // generation 1's values survive their files' retirement at their
        // serving-generation copies.
        for sequence in 0..old_keys {
            let value = db
                .get(ks, &key(sequence))
                .unwrap_or_else(|error| panic!("restart {restart}: read {sequence}: {error:?}"))
                .unwrap_or_else(|| panic!("restart {restart}: copied key {sequence} lost"));
            assert_eq!(
                value.as_ref(),
                marked_value(OLD_MARK, sequence).as_slice(),
                "restart {restart}: key {sequence} has the wrong bytes"
            );
        }
        db.wait_for_background_threads_to_finish().unwrap();
    }
}

/// The relocation pass marks the core active before it copies and clears it
/// before it returns, so the snapshot thread's byte trigger is off for the
/// whole pass. Observed at the copy pause, then after the joined pass.
#[test]
fn a_relocation_pass_turns_off_the_snapshot_byte_trigger_until_it_returns() {
    let fixture = fixture();
    let db = open(&fixture);
    let _ks = fill(&db);
    let core = db.remote_for_test().write_core();
    assert!(
        !core.relocation_running.load(Ordering::Acquire),
        "premise: the database is not relocating"
    );
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel(1);
    core.test_hooks.lock().relocation_copy_pause = Some((entered, resume));
    let cancel = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let release = release;
        let pass = scope.spawn(|| db.remote_for_test().relocation_pass(false, &cancel));
        let (_keyspace, first) = paused
            .recv_timeout(WAIT)
            .expect("the pass parked between its copy and re-point");
        assert!(first.is_some(), "premise: the parked chunk names a key");
        assert!(
            db.remote_for_test()
                .write_core()
                .relocation_running
                .load(Ordering::Acquire),
            "the pass must mark relocation active before its copies"
        );
        release.send(()).expect("resume the pass");
        let report = pass
            .join()
            .expect("relocation thread")
            .expect("relocation report");
        assert!(!report.deferred, "{report:?}");
    });
    assert!(
        !db.remote_for_test()
            .write_core()
            .relocation_running
            .load(Ordering::Acquire),
        "the pass must clear the flag before it returns"
    );
    db.wait_for_background_threads_to_finish().unwrap();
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

/// The pass holds no latch while it copies: a region store between its view and
/// its re-point passes the scan cut and still names the old positions, so the
/// old file stays until the pass's own store names the copies.
#[test]
fn a_region_store_between_the_view_and_the_re_point_keeps_the_old_file() {
    const LATER_KEY: u64 = 900;
    let mut fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    fill(&db);
    let epoch = serving_epoch(&db);
    flush_durable(&db);
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel(1);
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .relocation_copy_pause = Some((entered, resume));
    let (between, report) = std::thread::scope(|scope| {
        let release = release;
        let relocation = scope.spawn(|| pass(&db));
        paused
            .recv_timeout(WAIT)
            .expect("the pass parked between its view and its re-point");
        let second = db
            .remote_for_test()
            .relocation_pass(false, &AtomicBool::new(false))
            .expect_err("a second pass while this one runs");
        assert!(
            second.message().contains("already running") && second.defers_relocation(),
            "a refused pass defers, it does not fail the database: {second:?}"
        );
        // A write above the scan cut: a store covers it only past that cut.
        put_on(&db, 0, LATER_KEY, 0x5a);
        flush_durable(&db);
        // It flushes the data cell too, which leaves it clean and recently
        // flushed: only the pass's forced store writes its re-points.
        let between = db
            .remote_for_test()
            .force_rebuild_index()
            .expect("store a region while the pass is parked");
        assert!(
            owner_wal_exists(&fixture, 0, epoch, 0),
            "the old file is gone before a store names the copies"
        );
        release.send(()).expect("resume the pass");
        (between, relocation.join().expect("relocation thread"))
    });
    assert!(
        between.cut > report.scan_cut,
        "the store between stays at the scan cut: {between:?}, {report:?}"
    );
    assert!(
        !owner_wal_exists(&fixture, 0, epoch, 0),
        "premise: the pass retired the old file"
    );
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 0, close(db));
    for sequence in 0..SURVIVORS {
        assert_eq!(
            value_of(&db, sequence),
            Some(fill_value(sequence)),
            "key {sequence} after the pass and a power cut"
        );
    }
    db.wait_for_background_threads_to_finish().unwrap();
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

/// Writes that reach a clean cell and a re-pointed one while the relocation
/// store flushes do not defer it, and it still writes the re-point.
#[test]
fn writes_during_a_relocation_store_do_not_defer_it() {
    let fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    let db = open(&fixture);
    write_durable(&db, "a", 0..2);
    write_durable(&db, "s", 0..1);
    db.remote_for_test()
        .force_rebuild_index()
        .expect("flush every cell");
    // Above the last store, so clean "s" is behind the scan cut.
    write_durable(&db, "a", 2..3);
    let core = db.remote_for_test().write_core();
    let q = core.table.last_processed();
    let new = repoint_key_0(&db);
    let (entered, parked) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel::<()>(1);
    let resume = parking_lot::Mutex::new(Some(resume));
    core.table
        .large_table()
        .fp
        .0
        .write()
        .fp_flush_before_completion = crate::failpoints::FailPoint::from_fn(move || {
        if let Some(resume) = resume.lock().take() {
            entered.send(()).expect("the test waits for the flush");
            let _ = resume.recv_timeout(WAIT);
        }
    });
    let stored = std::thread::scope(|scope| {
        let release = release;
        let store = scope.spawn(|| {
            core.snapshot_table_for_relocation(q, &AtomicBool::new(false))
                .expect("relocation store")
        });
        parked.recv_timeout(WAIT).expect("the store flushes");
        for (name, sequence) in [("s", 1), ("a", 3)] {
            let mut batch = db.write_batch();
            batch.write(db.ks(name), key(sequence), fill_value(sequence));
            batch.commit().expect("write during the store");
        }
        release.send(()).expect("resume the flush");
        store.join().expect("store thread")
    });
    assert!(
        stored.stored && stored.cut >= q,
        "a write during the store defers it: {stored:?}, q {q:?}"
    );
    assert_re_point_survives_a_power_cut(fixture, db, new);
}

/// A checkpoint pin during the store lowers the flush frontier, so the flush
/// leaves the re-point out: the store defers, also when the re-pointed cell's
/// frontier already passed the scan cut. The next store writes it.
#[test]
fn a_checkpoint_pin_during_a_relocation_store_defers_it() {
    a_relocation_store_under_a_pin(false);
}

/// A flush writes flat entries whatever its cut, so the pinned flush of a
/// promoted re-point leaves the cell clean; the next store is still usable,
/// with no further write of that cell.
#[test]
fn a_pinned_flush_of_a_promoted_re_point_does_not_defer_later_stores() {
    a_relocation_store_under_a_pin(true);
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

/// A re-point is in no WAL, so the store that covers a relocation stripe must
/// write every re-pointed cell, also one flushed too recently for a periodic
/// store to unload it. Here `x` advanced past the scan cut while clean, and an
/// old dirty cell `y` holds the stored cut below it until that store flushes
/// `y`.
#[test]
fn a_relocation_store_writes_a_recently_flushed_re_pointed_cell() {
    // About 2 MiB of values.
    const WRITES_OF_Y: u64 = 256;
    let mut fixture = fixture_with_batch_bytes(shape(), 128 * KIB as usize);
    fixture.config.index.snapshot_unload_threshold = 3 * 1024 * KIB;
    let db = open(&fixture);
    let (x, y) = (db.ks("a"), db.ks("s"));
    let write = |ks: KeySpace, sequence: u64| {
        let mut batch = db.write_batch();
        batch.write(ks, key(sequence), fill_value(sequence));
        batch.commit().expect("write");
    };
    let force_store = || {
        flush_durable(&db);
        db.remote_for_test()
            .force_rebuild_index()
            .expect("flush every dirty cell");
    };
    write(x, 0);
    write(x, 1);
    write(y, 0);
    force_store();
    // `y` is dirty from here on; `x` stays clean.
    let write_y = || {
        (0..WRITES_OF_Y).for_each(|sequence| write(y, sequence % 4));
        flush_durable(&db);
    };
    write_y();
    // A periodic store leaves `y`, young yet, and advances clean `x`.
    let core = db.remote_for_test().write_core();
    core.flush_index().expect("periodic store");
    let q = core.table.last_processed();
    // Now `y` is old enough to unload and `x`, advanced 2 MiB later, is not.
    write_y();
    let new = repoint_key_0(&db);
    let stored = core
        .snapshot_table_for_relocation(q, &AtomicBool::new(false))
        .expect("relocation store");
    assert!(
        stored.stored && stored.cut >= q,
        "premise: a store a pass retires files on: {stored:?}, q {q:?}"
    );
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

/// A striped pass holds at most one stripe of copies before it stores and
/// retires that stripe: at the first stripe's durable boundary, the owner has
/// appended only one stripe's survivors, not every survivor below the target.
///
/// Negative control (base): the single-pass relocation copied every survivor
/// below the target before its first store.
#[test]
fn a_striped_pass_holds_at_most_one_stripe_of_copies() {
    let fixture = stripe_fixture(2 * FILE);
    let db = open(&fixture);
    let ks = fill_stripes(&db);
    assert_multiple_stripes(&db, ks);
    let first_stripe_end = 2 * FILE;
    let before_positions: Vec<Option<u64>> = (0..STRIPE_KEYS)
        .map(|sequence| {
            if STRIPE_DELETED.contains(&sequence) {
                None
            } else {
                Some(indexed_address(&db, ks, &key(sequence)).offset)
            }
        })
        .collect();
    let expected_survivors = before_positions
        .iter()
        .filter(|position| position.is_some_and(|offset| offset < first_stripe_end))
        .count() as u64;
    assert!(
        expected_survivors > 0,
        "premise: the first stripe holds live survivors"
    );
    let (before, after, result) = {
        let core = db.remote_for_test().write_core();
        let epoch = core.epoch;
        let log = fixture.nodes[0].log_for_test(epoch);
        let before = log.frontier().expect("owner frontier").appended();
        core.test_hooks.lock().relocation_prune_interruption = true;
        let cancel = AtomicBool::new(false);
        let result = db.remote_for_test().relocation_pass(false, &cancel);
        let after = log.frontier().expect("owner frontier").appended();
        (before, after, result)
    };
    assert!(
        result.is_err(),
        "premise: the injected stripe boundary interrupts the pass: {result:?}"
    );
    for sequence in 0..STRIPE_KEYS {
        let Some(before) = before_positions[sequence as usize] else {
            continue;
        };
        let after = indexed_address(&db, ks, &key(sequence)).offset;
        if before < first_stripe_end {
            assert_ne!(
                after, before,
                "key {sequence} below the stripe end {first_stripe_end} was not re-pointed"
            );
        } else {
            assert_eq!(
                after, before,
                "key {sequence} at or above the stripe end {first_stripe_end} moved"
            );
        }
    }
    let copied = after - before;
    assert!(copied > 0, "premise: the first stripe copied survivors");
    // The stripe's copy frames pack into 512 KiB fragments. Every full
    // fragment holds at least `FRAGMENT - MAX_FRAME` payload bytes, because a
    // frame that does not fit moves to the next fragment, and the offset also
    // includes the unused tail of the partial start fragment. Bound the
    // appended bytes as the payload plus that worst fragment padding.
    const FRAME_OVERHEAD: u64 = 8 * KIB;
    let max_frame = u64::try_from(fixture.config.storage.group_limits.max_encoded_bytes).unwrap()
        + FRAME_OVERHEAD;
    let min_fill = FRAGMENT - max_frame;
    let payload = expected_survivors * (STRIPE_VALUE as u64 + KIB);
    let fragments = 1 + payload.div_ceil(min_fill);
    let bound = fragments * FRAGMENT;
    assert!(
        copied <= bound,
        "one stripe holds at most its survivors plus fragment padding: \
        appended {copied} bytes, bound {bound} bytes, payload {payload}, fragments {fragments}"
    );
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .skip_shutdown_checkpoint = true;
    drop(db);
    let db = open(&fixture);
    assert_stripe_keys(&db, "after the interrupted first stripe");
    let receipt = pass(&db);
    assert!(!receipt.deferred, "{receipt:?}");
    assert_stripe_keys(&db, "after the pass completes");
    drop(db);
    let db = open(&fixture);
    assert_stripe_keys(&db, "after reopen");
}

/// A crash between stripes at either boundary keeps the completed work and
/// every key: after the store but before retirement, and after the retirement
/// of the first stripe. The next pass resumes from the adopted stripe end.
///
/// Negative control (base): the single-pass capture adopts the whole target
/// before the first injected boundary.
#[test]
fn a_crash_between_stripes_keeps_progress_and_every_key() {
    for after_retirement in [false, true] {
        let cut = if after_retirement {
            "after retirement"
        } else {
            "before retirement"
        };
        let fixture = stripe_fixture(2 * FILE);
        let db = open(&fixture);
        let ks = fill_stripes(&db);
        assert_multiple_stripes(&db, ks);
        let (partition, generation) = {
            let core = db.remote_for_test().write_core();
            {
                let mut hooks = core.test_hooks.lock();
                if after_retirement {
                    hooks.relocation_stripe_interruption = true;
                } else {
                    hooks.relocation_prune_interruption = true;
                }
            }
            let cancel = AtomicBool::new(false);
            let error = db
                .remote_for_test()
                .relocation_pass(false, &cancel)
                .expect_err("the injected stripe boundary interrupts the pass");
            let expected = if after_retirement {
                "stripe interruption"
            } else {
                "prune interruption"
            };
            assert!(
                error.to_string().contains(expected),
                "{cut}: the pass stopped at the stripe boundary: {error}"
            );
            (core.config.endpoints[0].partition, core.epoch)
        };
        let adopted = db
            .remote_for_test()
            .write_core()
            .with_publisher(move |state| {
                state.callback_starts.get(&(partition, generation)).copied()
            })
            .expect("read callback starts");
        assert_eq!(
            adopted,
            Some(2 * FILE),
            "{cut}: the first stripe adopts only its own end, not the whole target"
        );
        assert_eq!(
            owner_wal_exists(&fixture, 0, generation, 0),
            !after_retirement,
            "{cut}: file 0 is retired only after the completed stripe's retirement"
        );
        db.remote_for_test()
            .write_core()
            .test_hooks
            .lock()
            .skip_shutdown_checkpoint = true;
        drop(db);
        let db = open(&fixture);
        assert_stripe_keys(&db, &format!("after the crash {cut}"));
        let receipt = pass(&db);
        assert!(!receipt.deferred, "{cut}: {receipt:?}");
        assert_stripe_keys(&db, &format!("after the next pass {cut}"));
        drop(db);
        let db = open(&fixture);
        assert_stripe_keys(&db, &format!("after reopen {cut}"));
    }
}

/// A full multi-stripe pass reclaims the target in more than one stripe, keeps
/// every key, and does not resurrect an old value after reopen.
#[test]
fn a_striped_pass_reclaims_in_stripes_and_preserves_every_key() {
    let fixture = stripe_fixture(2 * FILE);
    let db = open(&fixture);
    let ks = fill_stripes(&db);
    assert_multiple_stripes(&db, ks);
    let generation = db.remote_for_test().write_core().epoch;
    let receipt = pass(&db);
    assert!(!receipt.deferred, "{receipt:?}");
    assert!(receipt.copied_survivors > 0, "{receipt:?}");
    let stripes = db
        .remote_for_test()
        .hybrid_table()
        .metrics()
        .relocation_stripes
        .get();
    assert!(
        stripes >= 2,
        "a target spanning several files must run in several stripes: {stripes}"
    );
    assert_stripe_keys(&db, "after the striped pass");
    assert!(
        !owner_wal_exists(&fixture, 0, generation, 0),
        "the first stripe's file was not reclaimed"
    );
    drop(db);
    let db = open(&fixture);
    assert_stripe_keys(&db, "after reopen");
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

/// Like native's gc, a file that retirement cannot delete does not stop the
/// run: every stripe copies, re-points and adopts its start, and the report
/// counts the files left. The snapshot thread's check takes them later, also
/// on an idle database.
///
/// Negative control: remove the retry from the snapshot thread's check and the
/// refusals stop after its start.
#[test]
fn a_pinned_file_does_not_stop_the_run_and_the_snapshot_thread_retires_it() {
    let fixture = stripe_fixture(2 * FILE);
    let db = open(&fixture);
    let ks = fill_stripes(&db);
    assert_multiple_stripes(&db, ks);
    let core = db.remote_for_test().write_core();
    let generation = core.epoch;
    let partition = core.config.endpoints[0].partition;
    let session = u64::MAX - 7;
    // File 0 lies in the first stripe, file 2 in a later one.
    pin_files(&fixture, generation, session, &[0, 2]);
    let receipt = pass(&db);
    assert!(!receipt.deferred, "{receipt:?}");
    assert!(receipt.files_left >= 2, "{receipt:?}");
    let stripes = db
        .remote_for_test()
        .hybrid_table()
        .metrics()
        .relocation_stripes
        .get();
    assert!(stripes >= 2, "a left file stopped the stripes: {stripes}");
    for file in [0, 2] {
        assert!(
            owner_wal_exists(&fixture, 0, generation, file),
            "pinned file {file} stays"
        );
    }
    assert!(
        !owner_wal_exists(&fixture, 0, generation, 1),
        "a file without a pin retires beside pinned ones"
    );
    assert_stripe_keys(&db, "while the files are pinned");

    // A second snapshot thread with a short check and no due region store:
    // only its retry retires on this idle database. The wait for more
    // refusals than one retirement makes proves that its checks retry.
    let busy = db.remote_for_test().retirement_busy_replies();
    let database = db.remote_for_test().database_for_test();
    let thread = spawn_snapshot_thread(
        Arc::downgrade(&database),
        SnapshotConfig {
            written_bytes: u64::MAX,
            interval: Duration::from_secs(3600),
            poll: Duration::from_millis(1),
            polls_per_check: 1,
        },
    )
    .expect("spawn the snapshot thread");
    let deadline = Instant::now() + WAIT;
    while db.remote_for_test().retirement_busy_replies() < busy + 7 {
        assert!(
            Instant::now() < deadline,
            "the snapshot thread did not retry the retirement"
        );
        std::thread::yield_now();
    }
    // The retries keep their sessions; the next one opens a broken one again.
    let broken = core.retirement.lock().break_sessions_for_test();
    assert!(broken > 0, "no session was kept between the retries");
    fixture.nodes[0].release_session_pins(session);
    while db.remote_for_test().relocation_files_left() > 0 {
        assert!(Instant::now() < deadline, "files are still left");
        std::thread::yield_now();
    }
    let adopted = core
        .with_publisher(move |state| state.callback_starts.get(&(partition, generation)).copied())
        .expect("read the adopted start")
        .expect("the run adopted a start");
    assert!(adopted > 2 * FILE, "premise: file 2 lies below {adopted}");
    for file in 0..adopted / FILE {
        assert!(
            !owner_wal_exists(&fixture, 0, generation, file),
            "file {file} below the adopted start {adopted} still uses disk"
        );
    }
    drop(database);
    drop(db);
    thread.join().expect("join the snapshot thread");
    let db = open(&fixture);
    assert_stripe_keys(&db, "after reopen");
}

/// Close and open retire the files a run left. The open case closes without
/// the shutdown store, so only the next open can retire.
#[test]
fn close_and_open_retire_a_left_file() {
    for at_open in [false, true] {
        let fixture = stripe_fixture(2 * FILE);
        let db = open(&fixture);
        fill_stripes(&db);
        let generation = db.remote_for_test().write_core().epoch;
        let session = u64::MAX - 8;
        pin_files(&fixture, generation, session, &[0]);
        let receipt = pass(&db);
        assert!(receipt.files_left > 0, "{receipt:?}");
        assert!(owner_wal_exists(&fixture, 0, generation, 0));
        db.remote_for_test()
            .write_core()
            .test_hooks
            .lock()
            .skip_shutdown_checkpoint = at_open;
        if at_open {
            drop(db);
            assert!(
                owner_wal_exists(&fixture, 0, generation, 0),
                "premise: the close without a store retired nothing"
            );
            fixture.nodes[0].release_session_pins(session);
        } else {
            fixture.nodes[0].release_session_pins(session);
            db.wait_for_background_threads_to_finish().expect("close");
            assert!(
                !owner_wal_exists(&fixture, 0, generation, 0),
                "close retires the left file"
            );
        }
        let db = open(&fixture);
        let deadline = Instant::now() + OPEN_RETIREMENT;
        while owner_wal_exists(&fixture, 0, generation, 0) {
            assert!(Instant::now() < deadline, "open did not retire the file");
            std::thread::yield_now();
        }
        assert_stripe_keys(&db, "after reopen");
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

/// A final stripe that adopts the clean tail of an older sealed stream and
/// crashes before it retires: the next open retires its files. The serving
/// generation is empty (the old keys were deleted), so only the adopted start
/// proves the old files dead.
///
/// Negative control: remove the retirement at the snapshot thread's start and
/// the old file stays.
#[test]
fn a_crashed_final_sealed_stripe_retires_on_reopen() {
    let (fixture, db, generation, last_file) = reopened_sealed_fixture();
    let partition = db.remote_for_test().write_core().config.endpoints[0].partition;
    let error = {
        let core = db.remote_for_test().write_core();
        core.test_hooks.lock().relocation_prune_interruption = true;
        let cancel = AtomicBool::new(false);
        db.remote_for_test()
            .relocation_pass(false, &cancel)
            .expect_err("the prune interruption stops the final stripe")
    };
    assert!(
        error.to_string().contains("prune interruption"),
        "the pass stopped after adopting the final stripe: {error}"
    );
    let adopted = db
        .remote_for_test()
        .write_core()
        .with_publisher(move |state| state.callback_starts.get(&(partition, generation)).copied())
        .expect("read the adopted start");
    assert_eq!(
        adopted,
        Some((last_file + 1) * FILE),
        "the final stripe adopts the clean tail at the end of the last file"
    );
    assert!(
        owner_wal_exists(&fixture, 0, generation, last_file),
        "the crash before retirement leaves the final sealed file"
    );
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .skip_shutdown_checkpoint = true;
    drop(db);
    let db = open(&fixture);
    let deadline = Instant::now() + OPEN_RETIREMENT;
    while owner_wal_exists(&fixture, 0, generation, last_file) {
        assert!(
            Instant::now() < deadline,
            "open did not retire the adopted sealed file"
        );
        std::thread::yield_now();
    }
    let ks = db.ks("a");
    for sequence in 0..STRIPE_KEYS {
        assert!(
            db.get(ks, &key(sequence))
                .unwrap_or_else(|error| panic!("read deleted key {sequence}: {error:?}"))
                .is_none(),
            "deleted key {sequence} must not reappear"
        );
    }
}

/// A pin on the final file of a sealed stream leaves it: the pass completes and
/// counts it, a pass without a target keeps counting it, and after the release
/// the next pass retires it.
#[test]
fn a_pinned_final_sealed_file_is_left_and_retires_after_release() {
    let (fixture, db, generation, final_file) = reopened_sealed_fixture();
    let session = u64::MAX - 9;
    pin_files(&fixture, generation, session, &[final_file]);
    let receipt = pass(&db);
    assert!(!receipt.deferred, "{receipt:?}");
    assert!(receipt.files_left > 0, "{receipt:?}");
    assert!(
        owner_wal_exists(&fixture, 0, generation, final_file),
        "the pinned final file stays after the first pass"
    );
    let blocked = pass(&db);
    assert_eq!(
        blocked.gate,
        super::relocation::RelocationGate::NoWork,
        "{blocked:?}"
    );
    assert!(blocked.files_left > 0, "{blocked:?}");
    assert!(
        owner_wal_exists(&fixture, 0, generation, final_file),
        "the pinned final file stays while the pin is held"
    );
    fixture.nodes[0].release_session_pins(session);
    let done = pass(&db);
    assert_eq!(done.gate, super::relocation::RelocationGate::NoWork);
    assert_eq!(done.files_left, 0, "{done:?}");
    assert!(
        !owner_wal_exists(&fixture, 0, generation, final_file),
        "releasing the pin lets the next pass retire the final file"
    );
}

/// A checkpoint latched below the scan cut during the first stripe freezes the
/// covering store. The pass defers after that stripe: it keeps the copies in
/// the serving generation, adopts nothing and retires nothing, and copies only
/// the first stripe's survivors.
///
/// Negative control (base): the single-pass copy loop copied every survivor
/// before its deferred store.
#[test]
fn a_held_checkpoint_during_a_stripe_defers_after_the_first_stripe() {
    let fixture = stripe_fixture(FILE);
    let db = open(&fixture);
    let ks = fill_stripes(&db);
    let table = db.remote_for_test().hybrid_table();
    let early = table
        .get(ks, &key(0), newest_cut())
        .expect("read first key")
        .expect("first key is indexed")
        .batch();
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel(1);
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .relocation_copy_pause = Some((entered, resume));
    let cancel = AtomicBool::new(false);
    let (report, latch) = std::thread::scope(|scope| {
        let release = release;
        let pass = scope.spawn(|| db.remote_for_test().relocation_pass(false, &cancel));
        let (keyspace, first) = paused
            .recv_timeout(WAIT)
            .expect("the pass parked between its first copy and re-point");
        assert_eq!(
            keyspace, ks,
            "premise: the parked cell is the data keyspace"
        );
        assert!(first.is_some(), "premise: the parked chunk names a key");
        // Latch a checkpoint below the scan cut while the stripe is in flight.
        let latch = db.remote_for_test().hybrid_table().pin_cut(early);
        release.send(()).expect("resume the parked stripe");
        let report = pass
            .join()
            .expect("relocation thread")
            .expect("the deferred stripe returns a report");
        (report, latch)
    });
    assert!(report.deferred, "{report:?}");
    assert_eq!(report.stored_target, None, "{report:?}");
    assert!(
        report.copied_survivors > 0 && report.copied_survivors <= FILE / STRIPE_VALUE as u64,
        "only the first stripe's survivors were copied: {report:?}"
    );
    let generation = db.remote_for_test().write_core().epoch;
    assert!(
        owner_wal_exists(&fixture, 0, generation, 0),
        "a deferred stripe must retire no file"
    );
    assert_stripe_keys(&db, "after the deferred stripe");
    drop(latch);
    let receipt = pass(&db);
    assert!(!receipt.deferred, "{receipt:?}");
    assert_stripe_keys(&db, "after the released pass");
    drop(db);
    let db = open(&fixture);
    assert_stripe_keys(&db, "after reopen");
}

#[path = "cleanup_save_tests.rs"]
mod cleanup_save_tests;
#[path = "drain_latch_tests.rs"]
mod drain_latch_tests;
#[path = "extent_cap_tests.rs"]
mod extent_cap_tests;
#[path = "log_order_crash_tests.rs"]
mod log_order_crash_tests;
#[path = "log_order_tests.rs"]
mod log_order_tests;
