//! Crash cuts of the retirement and trim of a generation with the owners left
//! running, unless a case says that one restarts. Whatever the cut, the next
//! two opens succeed, serve every value, run on healthy owners and leave
//! nothing of the trimmed generation behind.

use super::*;
use crate::distributed::remote_db::fencing_generations::{ACK_STALL, TrimCrash};
use crate::distributed::storage::CrashCut;
use crate::distributed::tcp::OwnerTrimCrash;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc::sync_channel;
use std::thread;

#[derive(Clone, Copy, Debug)]
enum Cut {
    /// The coordinator dies at this point.
    Coordinator(TrimCrash),
    /// Owner 0 restarts after it unlinked the pending files and before it
    /// dropped their tombstones.
    OwnerRestartAfterPendingUnlink,
    /// Owner 0 restarts after this step of its trim.
    OwnerRestartAt(OwnerTrimCrash),
    /// The coordinator gives up while owner 0 is inside its trim.
    CoordinatorDuringOwnerTrim,
}

/// `(name, owners, cut)`. Every case starts with the retirement requested and
/// not acknowledged where the cut needs files that are still pending.
const CASES: [(&str, usize, Cut); 10] = [
    (
        "retire_partially_acked",
        2,
        Cut::Coordinator(TrimCrash::AfterPartialArchiveAck),
    ),
    (
        "retire_acked_before_shard_delete",
        1,
        Cut::Coordinator(TrimCrash::BeforeArchiveShardDelete),
    ),
    (
        "before_trim_commit",
        1,
        Cut::Coordinator(TrimCrash::BeforeCommit),
    ),
    (
        "after_owner_trim_ack_1",
        2,
        Cut::Coordinator(TrimCrash::AfterOwnerAcks(1)),
    ),
    (
        "after_owner_trim_ack_2",
        2,
        Cut::Coordinator(TrimCrash::AfterOwnerAcks(2)),
    ),
    (
        "before_trim_intent_clear",
        2,
        Cut::Coordinator(TrimCrash::BeforeClear),
    ),
    (
        "owner_restart_after_pending_unlink",
        1,
        Cut::OwnerRestartAfterPendingUnlink,
    ),
    (
        "owner_restart_after_tombstones",
        1,
        Cut::OwnerRestartAt(OwnerTrimCrash::AfterPendingFiles),
    ),
    (
        "owner_restart_after_ledger",
        1,
        Cut::OwnerRestartAt(OwnerTrimCrash::AfterLedger),
    ),
    (
        "coordinator_killed_during_owner_trim",
        1,
        Cut::CoordinatorDuringOwnerTrim,
    ),
];

fn generation_directory(fixture: &Fixture, node: usize, generation: u64) -> PathBuf {
    fixture
        .owner_database_root(node)
        .join(format!("epoch_{generation:016x}"))
}

/// An open that must fail at `point` with an error that names `expected`.
fn failed_open(fixture: &Fixture, root: &Path, point: TrimCrash, expected: &str) {
    let result = RemoteDatabase::open_inner_local_fixture(
        root,
        &fixture.shape,
        fixture.config.clone(),
        Some(OpenInterruption::Trim(point)),
    );
    let error = match result {
        Ok(_) => panic!("the open passed {point:?}"),
        Err(error) => error,
    };
    assert!(
        error.message().contains(expected),
        "expected `{expected}` at {point:?}, got {error}"
    );
}

/// Two opens in a row, then the space check.
fn recovered(case: &str, fixture: &Fixture, root: &Path, first: u64, second: u64) {
    for attempt in 1..=2 {
        let db = Db::open_remote_local_fixture(root, fixture.shape.clone(), fixture.config.clone())
            .unwrap_or_else(|error| panic!("{case}: reopen {attempt}: {error:?}"));
        read_back(&db, case, 0..WRITES + EXTRA);
        let retained = retained_generations(&db);
        assert!(
            !retained.contains(&first) && retained.contains(&second),
            "{case}: reopen {attempt} retains {retained:?}"
        );
        for node in 0..fixture.nodes.len() {
            let status = db
                .remote_for_test()
                .write_core()
                .control_owner(node, |client| client.status())
                .unwrap_or_else(|error| panic!("{case}: owner {node} status: {error:?}"));
            assert!(status.healthy, "{case}: owner {node} is unhealthy");
            let directory = generation_directory(fixture, node, first);
            assert!(
                !directory.exists(),
                "{case}: reopen {attempt} left {directory:?}"
            );
        }
        db.wait_for_background_threads_to_finish().unwrap();
    }
    for node in 0..fixture.nodes.len() {
        let held = held_deleted_files(&generation_directory(fixture, node, first));
        assert!(held.is_empty(), "{case}: space not given back: {held:?}");
    }
}

fn run(case: &str, owners: usize, cut: Cut) {
    let (mut fixture, first, second) = retire_generation_one_on(owners);
    let root = fixture.temp.path().join("authority");
    let request = |fixture: &Fixture| {
        failed_open(
            fixture,
            &root,
            TrimCrash::AfterArchiveRetireRequest,
            "after archive retire request",
        );
    };
    match cut {
        Cut::Coordinator(point) => {
            failed_open(&fixture, &root, point, "injected coordinator crash")
        }
        Cut::OwnerRestartAfterPendingUnlink => {
            request(&fixture);
            fixture.nodes[0].arm_sealed_crash_cut(first, CrashCut::AfterDirectorySync);
            failed_open(
                &fixture,
                &root,
                TrimCrash::BeforeClear,
                "injected seal or retirement crash",
            );
            fixture.stop_owners();
            fixture.restart_owners().unwrap();
        }
        Cut::OwnerRestartAt(point) => {
            request(&fixture);
            fixture.nodes[0].fail_next_generation_trim(point);
            failed_open(
                &fixture,
                &root,
                TrimCrash::BeforeClear,
                "injected owner crash",
            );
            fixture.stop_owners();
            fixture.restart_owners().unwrap();
        }
        Cut::CoordinatorDuringOwnerTrim => {
            request(&fixture);
            let (entered, resume) = fixture.nodes[0].pause_next_trim_after_detach();
            // The bound that ends the first coordinator's wait for its owner.
            let mut config = fixture.config.clone();
            config.timeout = Duration::from_secs(10);
            thread::scope(|scope| {
                let open = scope.spawn(|| {
                    RemoteDatabase::open_inner_local_fixture(&root, &fixture.shape, config, None)
                        .map(drop)
                });
                entered
                    .recv_timeout(WAIT)
                    .unwrap_or_else(|error| panic!("{case}: no trim reached the pause: {error}"));
                let result = open.join().unwrap();
                assert!(result.is_err(), "{case}: the open passed a parked trim");
                resume.send(()).unwrap();
            });
        }
    }
    recovered(case, &fixture, &root, first, second);
}

#[test]
fn retirement_and_trim_crash_cuts_recover_with_running_owners() {
    for (case, owners, cut) in CASES {
        eprintln!("case {case}: {cut:?}");
        run(case, owners, cut);
    }
}

/// A copy of a directory tree, as another host sees a replicated authority.
fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir(to).unwrap();
    // The authority refuses a directory that others can read.
    fs::set_permissions(to, fs::metadata(from).unwrap().permissions()).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A coordinator stalled between the durable retirement root and its
/// acknowledgement is taken over. The successor finishes the retirement, and
/// the acknowledgement that then arrives is refused.
#[test]
fn a_late_acknowledgement_of_a_taken_over_coordinator_is_refused() {
    let (fixture, first, second) = retire_generation_one();
    let root = fixture.temp.path().join("authority");
    let successor = fixture.temp.path().join("successor");
    let (entered, parked) = sync_channel(1);
    let (resume, released) = sync_channel(1);
    *ACK_STALL.lock().unwrap() = Some((entered, released));
    thread::scope(|scope| {
        // Owned here: a failure below drops it and ends the parked thread.
        let resume = resume;
        let stalled = scope.spawn(|| {
            RemoteDatabase::open_inner_local_fixture(
                &root,
                &fixture.shape,
                fixture.config.clone(),
                Some(OpenInterruption::Trim(TrimCrash::StallBeforeArchiveAck)),
            )
            .map(drop)
        });
        parked
            .recv_timeout(WAIT)
            .expect("no open reached its acknowledgement");
        copy_tree(&root, &successor);
        let db = Db::open_remote_local_fixture(
            &successor,
            fixture.shape.clone(),
            fixture.config.clone(),
        )
        .expect("the successor opens while the first coordinator is stalled");
        resume.send(()).unwrap();
        let late = stalled.join().unwrap();
        assert!(late.is_err(), "the taken-over coordinator opened");
        eprintln!("late coordinator: {}", late.err().unwrap());
        read_back(&db, "successor", 0..WRITES + EXTRA);
        db.wait_for_background_threads_to_finish().unwrap();
    });
    recovered("takeover", &fixture, &successor, first, second);
}
