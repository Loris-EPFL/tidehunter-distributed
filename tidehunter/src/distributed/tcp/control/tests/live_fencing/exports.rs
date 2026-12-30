//! Permanent exports and the controls that run beside them.

use super::*;

#[test]
fn permanent_export_survives_read_pin_release_and_idle_reaping() {
    let temp = tempdir::TempDir::new("permanent-pin").unwrap();
    let (config, node) = open_live(temp.path());
    let batch = batch(&config, 1, 0);
    let log = node.inventory.lock().active(1).unwrap();
    let (preparing, resume) =
        log.pause_live(crate::distributed::storage::LivePausePoint::PrepareBeforePublish);
    let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease")
    };
    preparing.recv_timeout(PROGRESS_CAP).unwrap();
    let frame = live_frame(&node, &config, batch.clone(), leased.extent.start);
    fs::OpenOptions::new()
        .write(true)
        .open(&leased.extent.segment.path)
        .unwrap()
        .write_all_at(&frame, leased.extent.start % leased.extent.segment.bytes)
        .unwrap();
    let mut skip = [0; 4096];
    skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
    fs::OpenOptions::new()
        .write(true)
        .open(&leased.extent.segment.path)
        .unwrap()
        .write_all_at(
            &skip,
            crate::distributed::group::packed::page_ceil(leased.extent.start + frame.len() as u64)
                % leased.extent.segment.bytes,
        )
        .unwrap();
    extent_exchange(
        &node,
        Request::AdoptLiveExtent {
            epoch: 1,
            token: leased.extent.token,
            through: leased.extent.start + frame.len() as u64,
            close: true,
        },
    );
    let receipt = log.receipt_page(0, 1).unwrap()[0];
    let reference = batch.record_reference(receipt.address(), 0).unwrap();
    // Pin release must retain this exact permanent export both before and
    // after the preparer publishes the next WAL file.
    for prepared in [false, true] {
        if prepared {
            resume.send(()).unwrap();
            wait_prepared(&log, 1);
        }
        let lease = log.resolve_live_record(&reference).unwrap();
        let token = [7; 16];
        node.with_lifecycle(|inventory, slot| {
            inventory.live_pins.insert(
                token,
                crate::distributed::nvmeof::live_storage::LiveEpochPin {
                    epoch: 1,
                    session: 1,
                    files: vec![lease.into_read_pin()],
                },
            );
            NodeInventory::release_live_pin(inventory, 1, token).unwrap();
            assert!(!inventory.live_pins.contains_key(&token));
            let target = slot.as_mut().unwrap();
            assert_eq!(
                target.stats().unwrap().owned_namespace_count,
                if prepared { 2 } else { 1 }
            );
        });
    }
    shutdown(&node, 1);
}

#[test]
fn open_live_exports_are_permanent_and_idempotent() {
    {
        let temp = tempdir::TempDir::new("open-live-exports").unwrap();
        let (_, node) = open_live(temp.path());
        let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(1)) else {
            panic!("expected lease")
        };
        let permanent = true;
        let expected_namespaces = 2;
        let pause = if permanent {
            let log = node.inventory.lock().active(1).unwrap();
            wait_prepared(&log, 1);
            Some(log.pause_live(crate::distributed::storage::LivePausePoint::PrepareBeforePublish))
        } else {
            None
        };
        if permanent {
            let mut current = leased.clone();
            for _ in 0..2 {
                let mut skip = [0; 4096];
                skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
                fs::OpenOptions::new()
                    .write(true)
                    .open(&current.extent.segment.path)
                    .unwrap()
                    .write_all_at(&skip, current.extent.start % current.extent.segment.bytes)
                    .unwrap();
                let Response::LiveAdopted(_) = extent_exchange(
                    &node,
                    Request::AdoptLiveExtent {
                        epoch: 1,
                        token: current.extent.token,
                        through: current.extent.start,
                        close: true,
                    },
                ) else {
                    panic!("expected close")
                };
                let Response::LiveLeased(next) = extent_exchange(&node, Request::lease(1)) else {
                    panic!("expected next lease")
                };
                current = next;
            }
            assert_eq!(current.extent.segment.file_index, 1);
        }
        for _ in 0..2 {
            let Response::LiveExports(info) =
                extent_exchange(&node, Request::OpenLiveExports { authority_epoch: 1 })
            else {
                panic!("expected exports")
            };
            assert_eq!(info.exported_files, if permanent { 2 } else { 0 });
            assert_eq!(info.wal_file_bytes, 32768);
            let stats = node.with_live_target(|target| target.stats()).unwrap();
            let exposed = node.with_live_target(|target| target.hooks.namespaces_exposed);
            assert_eq!(exposed, expected_namespaces);
            assert_eq!(stats.owned_namespace_count, expected_namespaces);
            assert!(leased.binding.permanent);
        }
        assert_eq!(
            node.with_live_target(|target| target.stats())
                .unwrap()
                .owned_namespace_count,
            expected_namespaces
        );
        if let Some((_, release)) = pause {
            let _ = release.send(());
        }
        shutdown(&node, 1);
    }
}

#[test]
fn prepared_namespace_is_not_advertised_as_a_granted_file() {
    let temp = tempdir::TempDir::new("prepared-export-info").unwrap();
    let (_, node) = open_live(temp.path());
    extent_exchange(&node, Request::lease(1));
    let log = node.inventory.lock().active(1).unwrap();
    wait_prepared(&log, 1);
    let Response::LiveExports(info) =
        extent_exchange(&node, Request::OpenLiveExports { authority_epoch: 1 })
    else {
        panic!("exports")
    };
    // OpenLiveExports counts files up to the allocator position, not every
    // namespace. File 1 exists on the target but has never had a lease.
    assert_eq!(info.exported_files, 1);
    assert_eq!(
        node.with_live_target(|target| target.stats())
            .unwrap()
            .owned_namespace_count,
        2
    );
    drop(log);
    shutdown(&node, 1);
}

/// A fenced epoch starts with no file. The owner prepares the first file
/// (allocation, permanent export) in the background after the fence, so
/// the first lease does not run that work itself. This observes file
/// preparation only: fragment materialization starts when the tier is
/// frozen, so it may still be in flight when the lease lands.
#[test]
fn fence_prepares_the_first_live_file_in_the_background() {
    {
        let temp = tempdir::TempDir::new("fence-first-file").unwrap();
        let (config, node) = open_live(temp.path());
        assert!(matches!(fence(&node, 2).unwrap(), Response::Status(_)));
        let log = node.log_for_test(2);
        wait_prepared(&log, 1);
        let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(2)) else {
            panic!("expected lease")
        };
        assert_eq!(leased.extent.segment.file_index, 0);
        assert_eq!(config.partition.wal_file_bytes, 32 * 1024);
        drop(log);
        shutdown(&node, 2);
    }
}

/// The trigger skips an owner that is sealing (`terminal`) or has a
/// pending poison, even while its inventory still answers `active`, and
/// starts a preparer for a healthy owner: the third call is the positive
/// control that the first two skip because of the guard. A failed fence
/// must not prepare either: terminal publication may land between its
/// reply and the trigger.
#[test]
fn fence_time_preparation_skips_a_terminal_or_poison_pending_owner() {
    let temp = tempdir::TempDir::new("fence-prepare-guard").unwrap();
    let (_, node) = open_live(temp.path());
    let context = &node.control_context;
    context.terminal.store(true, Ordering::Release);
    node.control.shared.prepare_fenced_epoch(1);
    assert_eq!(
        node.control.preparer_count(),
        0,
        "a terminal owner started a preparer"
    );
    context.terminal.store(false, Ordering::Release);
    context.poison_pending.store(true, Ordering::Release);
    node.control.shared.prepare_fenced_epoch(1);
    assert_eq!(
        node.control.preparer_count(),
        0,
        "a poison-pending owner started a preparer"
    );
    context.poison_pending.store(false, Ordering::Release);
    node.control.shared.prepare_fenced_epoch(1);
    assert_eq!(node.control.preparer_count(), 1);
    // A poisoned owner's fence fails, and the trigger after it prepares
    // nothing for the epoch it never fenced.
    node.control_context.poison_readers();
    assert!(fence(&node, 2).is_err());
    node.control.shared.prepare_fenced_epoch(2);
    assert_eq!(
        node.control.preparer_count(),
        1,
        "a poisoned owner prepared a first file for an unfenced epoch"
    );
}

/// The first read on a fresh lane sends `OpenLiveExports`. It must not wait
/// for an in-flight adoption scan, and it must not run the owner-wide flush
/// barrier: a read would stall for the whole scan and the flush otherwise.
#[test]
fn live_exports_are_served_while_an_adoption_is_parked() {
    use crate::distributed::storage::LivePausePoint;
    {
        let temp = tempdir::TempDir::new("exports-during-adoption").unwrap();
        let (config, node) = open_live(temp.path());
        let Response::LiveLeased(leased) = extent_exchange(&node, Request::lease(1)) else {
            panic!("expected leased extent")
        };
        let frame = live_frame(&node, &config, batch(&config, 1, 0), leased.extent.start);
        fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap()
            .write_all_at(&frame, 0)
            .unwrap();
        let through = leased.extent.start + frame.len() as u64;
        let token = leased.extent.token;
        let log = node.log_for_test(1);
        let (entered, resume) = log.pause_live(LivePausePoint::ValidateUnlocked);
        let (adopted, adoption) = mpsc::sync_channel(1);
        let (exported, exports) = mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            let adopter = node.clone();
            scope.spawn(move || {
                let response = extent_exchange(
                    &adopter,
                    Request::AdoptLiveExtent {
                        epoch: 1,
                        token,
                        through,
                        close: false,
                    },
                );
                adopted.send(response).expect("test receiver dropped");
            });
            entered.recv_timeout(PROGRESS_CAP).unwrap();
            let barriers = node.flush_barriers_sent();
            let exporter = node.clone();
            scope.spawn(move || {
                let response =
                    extent_exchange(&exporter, Request::OpenLiveExports { authority_epoch: 1 });
                exported.send(response).expect("test receiver dropped");
            });
            let response = exports.recv_timeout(PROGRESS_CAP);
            resume.send(()).unwrap();
            let pending_adoption = adoption.recv_timeout(PROGRESS_CAP);
            let response = response.expect("the export waited for the parked adoption");
            let Response::LiveExports(info) = response else {
                panic!("expected exports")
            };
            assert_eq!(info.wal_file_bytes, config.partition.wal_file_bytes);
            assert_eq!(info.exported_files, 1);
            assert_eq!(
                node.flush_barriers_sent(),
                barriers,
                "the export ran the owner-wide flush barrier"
            );
            assert!(pending_adoption.is_ok());
        });
        drop(log);
        shutdown(&node, 1);
    }
}

/// An export in flight counts as stream work: a fence or seal waits for it
/// instead of revoking the exports it is installing.
#[test]
fn a_fence_or_seal_waits_for_an_in_flight_live_export() {
    for seal in [false, true] {
        let temp = tempdir::TempDir::new("fence-during-export").unwrap();
        let (_, node) = open_live(temp.path());
        let (entered, parked) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *node.control_context.hooks.before_open_live_exports.lock() = Some(Box::new(move || {
            // Runs on an owner control thread, which must not panic: a
            // test that failed early dropped its ends, and that means
            // "do not park".
            if entered.send(()).is_ok() {
                released.recv_timeout(PROGRESS_CAP).ok();
            }
        }));
        let (completed, completions) = mpsc::sync_channel(2);
        assert!(
            command(
                &node,
                1,
                Request::OpenLiveExports { authority_epoch: 1 },
                4096,
                &completed,
            )
            .is_ok()
        );
        parked.recv_timeout(PROGRESS_CAP).unwrap();
        let barrier = if seal {
            Request::Seal { epoch: 1 }
        } else {
            Request::Fence {
                epoch: 2,
                holder: Default::default(),
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        };
        assert!(command(&node, 2, barrier, 1, &completed).is_ok());
        {
            let queue = node.control.shared.queue.lock();
            // Positive queue state: the export holds the owner, and the
            // barrier waits behind it instead of racing its installation.
            assert_eq!(
                queue.active_exports, 1,
                "seal {seal}: the export left the owner before the barrier"
            );
            assert!(
                queue.work.iter().any(|work| work.id == 2
                    && matches!(work.request, Request::Fence { .. } | Request::Seal { .. })),
                "seal {seal}: the barrier started while an export was in flight"
            );
            assert!(
                queue.runnable().is_none(),
                "seal {seal}: the barrier was not held at the queue front"
            );
        }
        resume.send(()).unwrap();
        let Response::LiveExports(_) = receive(&completions, 1).response.unwrap() else {
            panic!("expected exports")
        };
        let response = receive(&completions, 2).response.unwrap();
        if seal {
            assert!(
                matches!(response, Response::Sealed),
                "seal 1: expected the seal reply, not an export"
            );
        } else {
            let Response::Status(StatusReply::Database(status)) = response else {
                panic!("expected fence")
            };
            assert_eq!(status.active_epoch, Some(2));
        }
        shutdown(&node, if seal { 1 } else { 2 });
    }
}
