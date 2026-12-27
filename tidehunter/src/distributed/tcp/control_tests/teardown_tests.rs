//! Requests that arrive while superseded namespaces wait for, or are in, their
//! deferred teardown.
use super::live_fencing::*;
use super::*;
use crate::distributed::nvmeof::live_storage::{archive_export_name, archive_shard_nqn};
use crate::distributed::nvmeof::live_target::LiveFileIdentity;
use crate::distributed::storage::RetireProof;
use crate::distributed::types::{OwnerPosition, PhysicalValueAddress};
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;

type Member = PhysicalValueAddress;

/// The archive epoch of the subsystem that [`superseded_namespaces`] adds.
const EARLIER_EPOCH: u64 = 1;

/// Write one record into the next live extent of `epoch` and name it.
fn written_member(node: &StorageNode, config: &NodeConfig, epoch: u64) -> (LiveLeased, Member) {
    let leased = lease(node, epoch);
    let receipt = adopt_leased_frame(node, config, &leased, 0, leased.extent.start);
    let descriptor = batch(config, epoch, 0).record_descriptors()[0];
    let member =
        OwnerPosition::member_address(receipt.address, descriptor).expect("member address fits");
    (leased, member)
}

/// Epoch 1 holds one record, epoch 2 is fenced and its archive not yet open.
fn reopened(root: &Path) -> (NodeConfig, Arc<StorageNode>, PathBuf, Member) {
    let (config, node) = open_live(root);
    let (leased, member) = written_member(&node, &config, 1);
    assert!(matches!(
        extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    fence(&node, 2).expect("fence of epoch 2");
    node.stop_file_preparers_for_test();
    (config, node, leased.extent.segment.path, member)
}

fn open_archive(node: &StorageNode) {
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let response = extent_exchange(
        node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    );
    assert!(
        matches!(response, Response::LiveArchiveReady(_)),
        "the archive of epoch 2 did not open"
    );
}

fn resolve(member: Member) -> Request {
    Request::ResolveLiveRecords {
        authority_epoch: 2,
        members: vec![member],
    }
}

/// Every namespace of the fixture target, with the file it exports.
fn namespaces(root: &Path) -> Vec<String> {
    let mut paths = Vec::new();
    for subsystem in fs::read_dir(root.join("configfs/subsystems")).unwrap() {
        let Ok(entries) = fs::read_dir(subsystem.unwrap().path().join("namespaces")) else {
            continue;
        };
        for namespace in entries {
            let path = namespace.unwrap().path().join("device_path");
            paths.push(fs::read_to_string(path).unwrap_or_default().trim().into());
        }
    }
    paths
}

fn exports_of(root: &Path, file: &Path) -> usize {
    let file = file.to_str().unwrap();
    namespaces(root).iter().filter(|path| *path == file).count()
}

/// One published subsystem of `count` namespaces that the next archive open
/// supersedes.
fn superseded_namespaces(root: &Path, config: &NodeConfig, node: &StorageNode, count: u64) {
    let database = config.partition.inventory.database;
    let partition = config.partition.partition;
    let directory = root.join("superseded");
    fs::create_dir(&directory).unwrap();
    let items: Vec<_> = (0..count)
        .map(|slot| {
            let path = directory.join(format!("wal-{slot}"));
            fs::write(&path, [0; 4096]).unwrap();
            let metadata = fs::metadata(&path).unwrap();
            let file = LiveFileIdentity {
                path,
                device: metadata.dev(),
                inode: metadata.ino(),
                bytes: metadata.len(),
                block_size: 4096,
            };
            (
                archive_export_name(database, partition, EARLIER_EPOCH, 0, slot, 999, slot),
                file,
            )
        })
        .collect();
    let nqn = archive_shard_nqn(database, partition, EARLIER_EPOCH, 0);
    node.with_live_target(|target| {
        target.export_archive_shard(&nqn, &items).unwrap();
        target.publish_archive_shard(&nqn).unwrap();
    });
}

fn release(node: &StorageNode, response: Result<Response, TcpError>) {
    let Ok(Response::LiveRecords(locations)) = response else {
        panic!("the resolve failed");
    };
    extent_exchange(
        node,
        Request::ReleaseLiveEpochPin {
            epoch: 2,
            token: locations.epoch_pin_token,
        },
    );
}

/// Reads of exported files, their releases and a prepared grant do not wait
/// for a teardown, however long one removal takes. A request that needs the
/// gate waits for one removal, not for a batch of them.
#[test]
fn reads_and_grants_go_through_while_the_teardown_holds_the_lifecycle_gate() {
    // Two configfs steps per removal.
    const STEP: Duration = Duration::from_millis(25);
    const RESOLVES: usize = 512;
    let temp = tempdir::TempDir::new("reads-during-teardown").unwrap();
    let (config, node, _, archived) = reopened(temp.path());
    let (open, serving) = written_member(&node, &config, 2);
    superseded_namespaces(temp.path(), &config, &node, 48);
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel::<()>(1);
    node.with_live_target(|target| {
        let mut first = true;
        target.set_configfs_hook(Box::new(move |_| {
            if std::thread::current().name() == Some("archive-revoker") {
                if std::mem::take(&mut first) {
                    let _ = entered_tx.send(());
                    // Longer than every wait below, so a request that needs
                    // the gate fails instead of getting it.
                    let _ = resume_rx.recv_timeout(2 * PROGRESS_CAP);
                }
                std::thread::sleep(STEP);
            }
            Ok(())
        }));
    });
    open_archive(&node);
    entered_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the teardown started");
    // The revoker is parked inside its first removal and holds the gate.
    let before = namespaces(temp.path()).len();

    // One resolve for every control worker, then a grant behind them.
    let (done, completions) = mpsc::sync_channel(5);
    for id in 1..=4 {
        let member = if id % 2 == 0 { archived } else { serving };
        assert!(command(&node, id, resolve(member), 4096, &done).is_ok());
    }
    let prelease = Request::PreleaseLiveExtent {
        epoch: 2,
        after: open.extent.token,
    };
    assert!(command(&node, 5, prelease, 4096, &done).is_ok());
    let mut held = Vec::new();
    for _ in 0..5 {
        let completion = completions
            .recv_timeout(PROGRESS_CAP)
            .expect("a request waited for the teardown");
        if completion.id == 5 {
            assert!(
                matches!(completion.response, Ok(Response::LiveLeased(_))),
                "the prelease failed"
            );
        } else {
            held.push(completion.response);
        }
    }
    for response in held {
        release(&node, response);
    }

    let mut longest = Duration::ZERO;
    for index in 0..RESOLVES {
        let member = if index % 2 == 0 { archived } else { serving };
        let started = Instant::now();
        assert!(command(&node, 1, resolve(member), 4096, &done).is_ok());
        let response = receive(&completions, 1).response;
        longest = longest.max(started.elapsed());
        release(&node, response);
    }
    eprintln!("longest of {RESOLVES} resolves during a teardown that holds the gate: {longest:?}");
    assert_eq!(
        namespaces(temp.path()).len(),
        before,
        "the teardown was parked all along"
    );

    // A request that does need the gate gets it after one removal.
    let (waiting_tx, waiting_rx) = mpsc::sync_channel(1);
    node.set_before_open_live_exports_hook(Box::new(move || {
        let _ = waiting_tx.send(());
    }));
    let exports = Request::OpenLiveExports { authority_epoch: 2 };
    assert!(command(&node, 6, exports, 4096, &done).is_ok());
    waiting_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the export request started");
    let started = Instant::now();
    resume_tx.send(()).unwrap();
    let response = receive(&completions, 6).response;
    let waited = started.elapsed();
    let removed = before - namespaces(temp.path()).len();
    eprintln!("the gate was free after {waited:?} and {removed} removals of {before}");
    assert!(
        matches!(response, Ok(Response::LiveExports(_))),
        "the export request failed"
    );
    assert!(
        removed <= 2,
        "the request waited {waited:?}, for {removed} of {before} removals"
    );

    // Fence, seal and target shutdown while the teardown still runs.
    fence(&node, 3).expect("a fence during the teardown");
    shutdown(&node, 3);
    // The target that was shut down refuses the rest of the teardown.
    let _ = node.join_archive_revoker_for_test();
}

/// A retirement that arrives during a long teardown gets the gate after one
/// removal and does not wait for the rest.
#[test]
fn a_retirement_during_a_teardown_answers_after_one_removal() {
    // Two configfs steps per removal.
    const STEP: Duration = Duration::from_millis(25);
    let temp = tempdir::TempDir::new("retire-beside-teardown").unwrap();
    let (config, node, file, _) = reopened(temp.path());
    superseded_namespaces(temp.path(), &config, &node, 48);
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel::<()>(1);
    node.with_live_target(|target| {
        let mut first = true;
        target.set_configfs_hook(Box::new(move |_| {
            if std::thread::current().name() == Some("archive-revoker") {
                if std::mem::take(&mut first) {
                    let _ = entered_tx.send(());
                    let _ = resume_rx.recv_timeout(PROGRESS_CAP);
                }
                std::thread::sleep(STEP);
            }
            Ok(())
        }));
    });
    open_archive(&node);
    entered_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the teardown started");
    let before = namespaces(temp.path()).len();
    let (done, completions) = mpsc::sync_channel(1);
    let retire = Request::RetireWalFiles {
        authority_epoch: 2,
        epoch: 1,
        files: vec![RetireProof {
            file_start: 0,
            inode: None,
            seal_generation: None,
        }],
        witness: None,
    };
    assert!(command(&node, 1, retire, 4096, &done).is_ok());
    // It holds the live-control gate and waits for the lifecycle gate.
    let deadline = Instant::now() + PROGRESS_CAP;
    while node.control_context.live_control_gate.try_lock().is_some() {
        assert!(
            Instant::now() < deadline,
            "the retirement never reached the gates"
        );
        std::thread::yield_now();
    }
    let started = Instant::now();
    resume_tx.send(()).unwrap();
    let response = receive(&completions, 1).response;
    let waited = started.elapsed();
    let removed = before - namespaces(temp.path()).len();
    eprintln!("the retirement answered after {waited:?} and {removed} removals of {before}");
    assert!(
        matches!(
            response,
            Ok(Response::Retired(RetirementOutcome::Completed))
        ),
        "the retirement did not complete"
    );
    assert_eq!(
        exports_of(temp.path(), &file),
        0,
        "a namespace still exports the unlinked file"
    );
    // Its own two exports and at most two removals of the teardown.
    assert!(
        removed <= 4,
        "the retirement waited {waited:?}, for {removed} of {before} removals"
    );
    node.join_archive_revoker_for_test()
        .expect("the teardown finds the file gone and succeeds");
    shutdown(&node, 2);
}

/// A reader's pin taken before a fence holds only the read-pin counters of the
/// log that the fence replaces, so the new log sees the file as free. The
/// owner's own pin table still refuses its retirement, and lets it through once
/// the reader's connection closed.
#[test]
fn a_pin_from_before_the_fence_keeps_its_file_from_retirement() {
    let temp = tempdir::TempDir::new("pin-across-fence").unwrap();
    let (config, node) = open_live(temp.path());
    let (leased, member) = written_member(&node, &config, 1);
    let file = leased.extent.segment.path;
    let (done, completions) = mpsc::sync_channel(1);
    let pin = Request::ResolveLiveRecords {
        authority_epoch: 1,
        members: vec![member],
    };
    assert!(command(&node, 1, pin, 4096, &done).is_ok());
    assert!(
        matches!(
            receive(&completions, 1).response,
            Ok(Response::LiveRecords(_))
        ),
        "the reader got no pin"
    );
    fence(&node, 2).expect("fence of epoch 2");
    node.stop_file_preparers_for_test();
    assert_eq!(node.live_pins_for_test(), 1, "the fence dropped the pin");

    let retire = || Request::RetireWalFiles {
        authority_epoch: 2,
        epoch: 1,
        files: vec![RetireProof {
            file_start: 0,
            inode: None,
            seal_generation: None,
        }],
        witness: None,
    };
    let refused = extent_exchange(&node, retire());
    assert!(file.exists(), "a pinned file left the directory");
    let log = node.source_log_for_test(2, 1);
    assert!(
        log.pending_file_retirements().is_empty()
            && log.retained_file_indices().unwrap().contains(&0),
        "the owner's inventory retired a pinned file"
    );
    drop(log);
    assert!(
        matches!(refused, Response::Retired(RetirementOutcome::Busy)),
        "the retirement of a pinned file was not refused"
    );

    // The reader's control connection closes.
    node.release_session_pins(0);
    assert!(
        matches!(
            extent_exchange(&node, retire()),
            Response::Retired(RetirementOutcome::Completed)
        ),
        "the released file was not retired"
    );
    assert!(
        !file.exists(),
        "the released file is still in the directory"
    );
    shutdown(&node, 2);
}

/// A retirement whose removal of a superseded export fails has unlinked
/// nothing, and the owner accepts the retry.
#[test]
fn a_failed_removal_of_a_superseded_export_leaves_the_file_for_a_retry() {
    let temp = tempdir::TempDir::new("retire-removal-fails").unwrap();
    let (_, node, file, _) = reopened(temp.path());
    let teardown = blocked_revoker(&node);
    open_archive(&node);
    node.with_live_target(|target| {
        let mut failed = false;
        target.set_configfs_hook(Box::new(move |_| {
            if std::mem::replace(&mut failed, true) {
                return Ok(());
            }
            Err(io::Error::other("injected removal failure"))
        }));
    });
    let retire = || Request::RetireWalFiles {
        authority_epoch: 2,
        epoch: 1,
        files: vec![RetireProof {
            file_start: 0,
            inode: None,
            seal_generation: None,
        }],
        witness: None,
    };
    let (done, completions) = mpsc::sync_channel(1);
    assert!(command(&node, 1, retire(), 4096, &done).is_ok());
    let Err(error) = receive(&completions, 1).response else {
        panic!("the retirement ignored the failed removal");
    };
    assert!(
        error.to_string().contains("injected removal failure"),
        "another failure: {error}"
    );
    assert!(file.exists(), "a file that is still exported was unlinked");
    assert!(
        matches!(
            extent_exchange(&node, retire()),
            Response::Retired(RetirementOutcome::Completed)
        ),
        "the retry did not complete"
    );
    assert_eq!(
        exports_of(temp.path(), &file),
        0,
        "a namespace still exports the unlinked file"
    );
    teardown.send(()).unwrap();
    shutdown(&node, 2);
}

/// A retirement after a failed teardown retries it beside itself: it does not
/// wait for the removals that are left, and it is not refused.
#[test]
fn a_retirement_retries_a_failed_teardown_beside_itself() {
    // Two configfs steps per removal.
    const STEP: Duration = Duration::from_millis(25);
    let temp = tempdir::TempDir::new("retire-after-failed-teardown").unwrap();
    let (config, node, file, _) = reopened(temp.path());
    superseded_namespaces(temp.path(), &config, &node, 48);
    node.with_live_target(|target| {
        let mut failed = false;
        target.set_configfs_hook(Box::new(move |_| {
            if std::thread::current().name() == Some("archive-revoker") {
                if !std::mem::replace(&mut failed, true) {
                    return Err(io::Error::other("injected teardown failure"));
                }
                std::thread::sleep(STEP);
            }
            Ok(())
        }));
    });
    open_archive(&node);
    let deadline = Instant::now() + PROGRESS_CAP;
    while !node.archive_revoker_finished_for_test() {
        assert!(Instant::now() < deadline, "the teardown never failed");
        std::thread::yield_now();
    }
    let before = namespaces(temp.path()).len();
    let response = extent_exchange(
        &node,
        Request::RetireWalFiles {
            authority_epoch: 2,
            epoch: 1,
            files: vec![RetireProof {
                file_start: 0,
                inode: None,
                seal_generation: None,
            }],
            witness: None,
        },
    );
    let removed = before - namespaces(temp.path()).len();
    assert!(
        matches!(response, Response::Retired(RetirementOutcome::Completed)),
        "the retirement did not complete"
    );
    assert!(!file.exists(), "the retired file is still linked");
    // Its own two exports and at most two removals of the retry.
    assert!(
        removed <= 4,
        "the retirement waited for {removed} of {before} removals"
    );
    node.join_archive_revoker_for_test()
        .expect("the retry finishes the teardown");
    assert!(
        !temp
            .path()
            .join("configfs/subsystems")
            .join(archive_shard_nqn(
                config.partition.inventory.database,
                config.partition.partition,
                EARLIER_EPOCH,
                0
            ))
            .exists(),
        "the retry left the superseded subsystem"
    );
    shutdown(&node, 2);
}

/// A shard staged for the archive that is not open yet exports the older
/// stream's files. A retirement still removes it before it unlinks one.
#[test]
fn a_retirement_before_the_archive_opens_removes_the_staged_shard() {
    let temp = tempdir::TempDir::new("retire-beside-staged").unwrap();
    let (_, node, file, _) = reopened(temp.path());
    assert_eq!(
        exports_of(temp.path(), &file),
        2,
        "the file has its own export and one in the staged shard"
    );
    let response = extent_exchange(
        &node,
        Request::RetireWalFiles {
            authority_epoch: 2,
            epoch: 1,
            files: vec![RetireProof {
                file_start: 0,
                inode: None,
                seal_generation: None,
            }],
            witness: None,
        },
    );
    assert!(
        matches!(response, Response::Retired(RetirementOutcome::Completed)),
        "the retirement did not complete"
    );
    assert_eq!(
        exports_of(temp.path(), &file),
        0,
        "a namespace still exports the unlinked file"
    );
    shutdown(&node, 2);
}

/// A teardown in flight that does not finish until the sender is used or
/// dropped.
fn blocked_revoker(node: &StorageNode) -> mpsc::SyncSender<()> {
    let (release, released) = mpsc::sync_channel::<()>(1);
    node.set_archive_revoker_for_test(std::thread::spawn(move || {
        let _ = released.recv();
        Ok(())
    }));
    release
}

/// The retirement of an older stream's file does not wait for the teardown. It
/// removes the superseded namespaces of its own files, so none exports an
/// unlinked file, and a resolve behind it is served. A held pin still defers
/// it, and the retired file is not resolved again.
#[test]
fn an_older_stream_retirement_removes_only_its_own_superseded_exports() {
    let temp = tempdir::TempDir::new("retire-during-teardown").unwrap();
    let (config, node, file, victim) = reopened(temp.path());
    let teardown = blocked_revoker(&node);
    open_archive(&node);
    assert_eq!(
        exports_of(temp.path(), &file),
        2,
        "the file is in the archive and in its superseded subsystem"
    );
    let (_, serving) = written_member(&node, &config, 2);
    // One channel per request: the set-aside resolve may reply first.
    let (done, completions) = mpsc::sync_channel(1);
    let (resolved, resolutions) = mpsc::sync_channel(1);
    let retire = || Request::RetireWalFiles {
        authority_epoch: 2,
        epoch: 1,
        files: vec![RetireProof {
            file_start: 0,
            inode: None,
            seal_generation: None,
        }],
        witness: None,
    };
    let Response::LiveRecords(pinned) = extent_exchange(&node, resolve(victim)) else {
        panic!("the archived record did not resolve");
    };
    assert!(
        matches!(
            extent_exchange(&node, retire()),
            Response::Retired(RetirementOutcome::Busy)
        ),
        "a pinned file was retired"
    );
    assert!(file.exists(), "a pinned file was unlinked");
    extent_exchange(
        &node,
        Request::ReleaseLiveEpochPin {
            epoch: 2,
            token: pinned.epoch_pin_token,
        },
    );

    assert!(command(&node, 1, retire(), 4096, &done).is_ok());
    assert!(command(&node, 2, resolve(serving), 4096, &resolved).is_ok());
    // Both replies arrive while the teardown is still blocked.
    assert!(
        matches!(
            receive(&completions, 1).response,
            Ok(Response::Retired(RetirementOutcome::Completed))
        ),
        "the retirement did not complete"
    );
    release(&node, receive(&resolutions, 2).response);
    assert!(!file.exists(), "the retired file is still linked");
    assert_eq!(
        exports_of(temp.path(), &file),
        0,
        "a namespace still exports the unlinked file"
    );
    assert!(command(&node, 3, resolve(victim), 4096, &done).is_ok());
    assert!(
        receive(&completions, 3).response.is_err(),
        "a retired file resolved"
    );
    teardown.send(()).unwrap();
    // The batch queued behind the blocked teardown finds the file gone.
    node.join_archive_revoker_for_test()
        .expect("the queued teardown succeeds after the retirement");
    shutdown(&node, 2);
}
