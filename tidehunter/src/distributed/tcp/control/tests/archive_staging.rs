//! Opening live archives, staging the next shard and the deferred teardown.

use super::*;

#[test]
fn open_live_archive_is_single_barrier_and_disables_old_subsystems() {
    let temp = tempdir::TempDir::new("archive-open-barrier").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    let old_nqn = leased.binding.nqn.clone();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    node.stop_file_preparers_for_test();
    let old_stats = node.with_live_target(|target| target.stats()).unwrap();
    assert!(
        old_stats.owned_namespace_count > 0,
        "old subsystem must exist before archive"
    );
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(ready.epoch, 2);
    assert!(!ready.archive_shards.is_empty());
    assert!(ready.entry_count > 0);
    assert!(
        ready
            .archive_shards
            .iter()
            .all(|shard| shard.nqn.contains("sub-arch-"))
    );
    for port in [42, 43] {
        assert!(
            !temp
                .path()
                .join(format!("configfs/ports/{port}/subsystems/{old_nqn}"))
                .exists(),
            "old subsystem must lose its port links before ArchiveReady"
        );
    }
    node.join_archive_revoker_for_test().unwrap();
    assert!(
        !temp
            .path()
            .join("configfs/subsystems")
            .join(&old_nqn)
            .exists(),
        "the deferred teardown must remove the old subsystem"
    );
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 1,
        },
    ) else {
        panic!("expected archive page");
    };
    assert_eq!(page.entries.len(), 1);
    assert!(page.entries[0].uuid != [0; 16]);
    let key = (page.entries[0].generation, page.entries[0].file_index);
    assert!(
        node.inventory
            .lock()
            .live_binding_snapshot_for(key)
            .is_some(),
        "archive namespace must be published in live_bindings"
    );
    let after_stats = node.with_live_target(|target| target.stats()).unwrap();
    assert!(after_stats.owned_namespace_count >= ready.entry_count);
    assert!(
        after_stats.owned_namespace_count < old_stats.owned_namespace_count + ready.entry_count,
        "after={} old={} entries={}",
        after_stats.owned_namespace_count,
        old_stats.owned_namespace_count,
        ready.entry_count
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn consecutive_archive_opens_replace_previous_archive() {
    let temp = tempdir::TempDir::new("archive-consecutive-opens").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let mut previous_archive: Option<String> = None;
    for epoch in 2..=4u64 {
        assert!(matches!(
            live_fencing::extent_exchange(
                &node,
                Request::Fence {
                    holder: Default::default(),
                    epoch,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                }
            ),
            Response::Status(_)
        ));
        node.stop_file_preparers_for_test();
        let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
            &node,
            Request::OpenLiveArchive {
                epoch,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        ) else {
            panic!("expected archive ready at epoch {epoch}");
        };
        assert_eq!(ready.epoch, epoch);
        assert!(!ready.archive_shards.is_empty());
        let archive_nqn = ready.archive_shards[0].nqn.clone();
        assert!(archive_nqn.contains("sub-arch-"));
        if let Some(old) = &previous_archive {
            assert!(
                !temp
                    .path()
                    .join("configfs/ports/42/subsystems")
                    .join(old)
                    .exists(),
                "epoch {epoch}: previous archive subsystem must be unpublished before ArchiveReady"
            );
            node.join_archive_revoker_for_test().unwrap();
            assert!(
                !temp.path().join("configfs/subsystems").join(old).exists(),
                "epoch {epoch}: previous archive subsystem must be removed after deferred teardown"
            );
        }
        assert!(
            temp.path()
                .join("configfs/subsystems")
                .join(&archive_nqn)
                .exists(),
            "epoch {epoch}: new archive subsystem must exist"
        );
        previous_archive = Some(archive_nqn);
    }
    live_fencing::shutdown(&node, 4);
}

#[test]
fn an_archive_ack_does_not_wait_for_the_deferred_teardown() {
    let temp = tempdir::TempDir::new("archive-retire-wait").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        Ok(())
    });
    node.set_archive_revoker_for_test(handle);
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("archive revoker started");
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            1,
            Request::AckArchiveRetirement {
                epoch: 1,
                request_id: 1,
                identities: Vec::new(),
                map_revision: 1,
            },
            4096,
            &completed,
        )
        .is_ok()
    );
    // An exclusive control: everything behind it waits as long as it does.
    assert!(
        receive(&completions, 1).response.is_err(),
        "AckArchiveRetirement without an open archive must return an error"
    );
    release_tx.send(()).unwrap();
    live_fencing::shutdown(&node, 1);
}

fn staged_archive_nqns(node: &StorageNode) -> Vec<String> {
    node.with_live_target(|target| target.owned_archive_subsystem_nqns().unwrap())
}

#[test]
fn seal_stages_next_archive_shard_unpublished_and_open_reuses_it() {
    use std::os::unix::fs::MetadataExt;
    let temp = tempdir::TempDir::new("archive-stage-reuse").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    assert_eq!(staged.len(), 1, "seal must stage one archive shard");
    let staged_nqn = staged[0].clone();
    assert!(staged_nqn.contains("sub-arch-0000000000000002"));
    assert!(
        !temp
            .path()
            .join("configfs/ports/42/subsystems")
            .join(&staged_nqn)
            .exists(),
        "staged shard must be unpublished"
    );
    let ns_dir = temp
        .path()
        .join("configfs/subsystems")
        .join(&staged_nqn)
        .join("namespaces/1");
    let inode_before = fs::symlink_metadata(&ns_dir).unwrap().ino();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(ready.archive_shards[0].nqn, staged_nqn);
    assert!(
        temp.path()
            .join("configfs/ports/42/subsystems")
            .join(&staged_nqn)
            .exists(),
        "published shard must be public"
    );
    let inode_after = fs::symlink_metadata(&ns_dir).unwrap().ino();
    assert_eq!(
        inode_before, inode_after,
        "open must reuse the staged shard instead of rebuilding it"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn staged_archive_epoch_mismatch_falls_back_to_full_build() {
    let temp = tempdir::TempDir::new("archive-stage-epoch").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    assert_eq!(staged.len(), 1);
    let staged_nqn = staged[0].clone();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 3,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let archive_nqn = ready.archive_shards[0].nqn.clone();
    assert!(archive_nqn.contains("sub-arch-0000000000000003"));
    assert_ne!(archive_nqn, staged_nqn);
    assert!(
        temp.path()
            .join("configfs/ports/42/subsystems")
            .join(&archive_nqn)
            .exists()
    );
    assert!(
        !temp
            .path()
            .join("configfs/ports/42/subsystems")
            .join(&staged_nqn)
            .exists(),
        "stale staged shard must be unpublished"
    );
    node.join_archive_revoker_for_test().unwrap();
    assert!(
        !temp
            .path()
            .join("configfs/subsystems")
            .join(&staged_nqn)
            .exists(),
        "stale staged shard must be torn down"
    );
    live_fencing::shutdown(&node, 3);
}

#[test]
fn staged_archive_set_mismatch_falls_back_to_full_build() {
    let temp = tempdir::TempDir::new("archive-stage-set").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    assert_eq!(staged.len(), 1);
    let staged_nqn = staged[0].clone();
    let ns_root = temp
        .path()
        .join("configfs/subsystems")
        .join(&staged_nqn)
        .join("namespaces");
    let mut entries: Vec<_> = fs::read_dir(&ns_root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    fs::remove_dir_all(entries.pop().unwrap()).unwrap();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(ready.archive_shards[0].nqn, staged_nqn);
    let ns_count = fs::read_dir(&ns_root).unwrap().count();
    assert_eq!(
        ns_count, ready.entry_count as usize,
        "rebuilt shard must match the actual archive set"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn staging_failure_does_not_quarantine_the_owner() {
    let temp = tempdir::TempDir::new("archive-stage-failure").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    let staged = staged_archive_nqns(&node);
    node.with_live_target(|target| target.revoke_subsystems(&staged).unwrap());
    node.with_live_target(|target| {
        target.set_configfs_hook(Box::new(|_| {
            Err(io::Error::other("injected staging failure"))
        }));
    });
    assert!(
        node.with_lifecycle(|inventory, slot| NodeInventory::stage_next_archive(
            inventory, slot, 2
        ))
        .is_err(),
        "the injected staging failure must reach the staging path"
    );
    node.with_live_target(|target| target.set_configfs_hook(Box::new(|_| Ok(()))));
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready after a staging failure");
    };
    assert_eq!(ready.epoch, 2);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn back_to_back_archive_open_does_not_wait_for_earlier_teardown() {
    let temp = tempdir::TempDir::new("archive-open-back-to-back").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let Response::LiveArchiveReady(_) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready at epoch 2");
    };
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 2 }),
        Response::Sealed
    ));
    node.join_archive_stager_for_test();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 3,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    // Block an earlier revoker on a channel, then open epoch 3. The open must
    // return ArchiveReady without joining the blocked worker.
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        Ok(())
    });
    node.set_archive_revoker_for_test(handle);
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready at epoch 3");
    };
    assert_eq!(ready.epoch, 3);
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the earlier revoker started");
    assert!(
        !node.archive_revoker_taken_for_test(),
        "the earlier revoker must still be queued while ArchiveReady returned"
    );
    release_tx.send(()).unwrap();
    node.join_archive_revoker_for_test().unwrap();
    live_fencing::shutdown(&node, 3);
}

#[test]
fn open_archive_waits_for_stager_and_keeps_current_shard_published() {
    let temp = tempdir::TempDir::new("archive-open-stager-race").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected lease");
    };
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    node.set_before_stage_shard_hook(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    }));
    assert!(matches!(
        live_fencing::extent_exchange(&node, Request::Seal { epoch: 1 }),
        Response::Sealed
    ));
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the stager started");
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let open_node = node.clone();
    let (open_done_tx, open_done_rx) = mpsc::sync_channel(1);
    let open = std::thread::spawn(move || {
        assert!(matches!(
            live_fencing::extent_exchange(
                &open_node,
                Request::Fence {
                    holder: Default::default(),
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                }
            ),
            Response::Status(_)
        ));
        let response = live_fencing::extent_exchange(
            &open_node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        );
        open_done_tx.send(()).unwrap();
        response
    });
    // The open must wait for the stager before returning.
    assert!(
        matches!(
            open_done_rx.recv_timeout(std::time::Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "OpenLiveArchive must wait for the stager before returning"
    );
    release_tx.send(()).unwrap();
    let response = open.join().unwrap();
    let Response::LiveArchiveReady(ready) = response else {
        panic!("expected archive ready");
    };
    let archive_nqn = ready.archive_shards[0].nqn.clone();
    assert!(
        temp.path()
            .join("configfs/ports/42/subsystems")
            .join(&archive_nqn)
            .exists(),
        "the current archive shard must stay published"
    );
    node.join_archive_stager_for_test();
    assert!(
        temp.path()
            .join("configfs/ports/42/subsystems")
            .join(&archive_nqn)
            .exists(),
        "a late stager must not unpublish the current archive shard"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn same_epoch_archive_open_retries_after_partial_sweep_failure() {
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    let setup = |temp: &tempdir::TempDir| {
        let (_, node) = live_fencing::open_live(temp.path());
        let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1))
        else {
            panic!("expected live lease");
        };
        // Publish the fenced epoch's export before fencing it, so the old
        // writable subsystem is always present for the archive sweep to tear
        // down regardless of preparer scheduling.
        let old = node.log_for_test(1);
        live_fencing::wait_prepared(&old, 1);
        drop(old);
        assert!(matches!(
            live_fencing::extent_exchange(
                &node,
                Request::Fence {
                    holder: Default::default(),
                    epoch: 2,
                    starts: Vec::new(),
                    unsynced_bytes: 0,
                }
            ),
            Response::Status(_)
        ));
        let next = node.log_for_test(2);
        live_fencing::wait_prepared(&next, 1);
        drop(next);
        node.stop_file_preparers_for_test();
        node
    };
    // Count the configfs steps a successful open takes before its reply, on a
    // twin node; the deferred teardown runs after it.
    let twin_temp = tempdir::TempDir::new("archive-retry-twin").unwrap();
    let twin = setup(&twin_temp);
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count_hook = {
        let count = count.clone();
        Box::new(move |_| {
            if thread::current().name() != Some("archive-revoker") {
                count.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        })
    };
    twin.with_live_target(|target| target.set_configfs_hook(count_hook));
    let Response::LiveArchiveReady(twin_ready) = live_fencing::extent_exchange(
        &twin,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready on twin");
    };
    let total_steps = count.load(Ordering::Relaxed);
    assert!(total_steps > 0);
    live_fencing::shutdown(&twin, 2);

    // Fail the last of them, the removal of an old port link, which the reply
    // waits for: the open is refused. Then retry the same epoch.
    let temp = tempdir::TempDir::new("archive-retry").unwrap();
    let node = setup(&temp);
    let fail_step = total_steps - 1;
    let fail_hook = {
        let mut seen = 0usize;
        Box::new(move |_| {
            if thread::current().name() == Some("archive-revoker") {
                return Ok(());
            }
            let current = seen;
            seen += 1;
            if current == fail_step {
                Err(std::io::Error::other("injected sweep failure"))
            } else {
                Ok(())
            }
        })
    };
    node.with_live_target(|target| target.set_configfs_hook(fail_hook));
    assert!(
        archive_exchange_error(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        )
        .to_string()
        .contains("injected sweep failure"),
        "the injected failure must reach the sweep"
    );
    node.with_live_target(|target| target.set_configfs_hook(Box::new(|_| Ok(()))));
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready on retry");
    };
    assert_eq!(ready.epoch, 2);
    assert_eq!(ready.map_revision, twin_ready.map_revision);
    assert_eq!(ready.archive_shards, twin_ready.archive_shards);
    assert_eq!(ready.entry_count, twin_ready.entry_count);
    live_fencing::shutdown(&node, 2);
}

/// The teardown of old subsystems runs after ArchiveReady: a failure there does
/// not fail the open, is retried, and shows in the target's error count.
#[test]
fn a_failed_deferred_teardown_is_retried_and_counted() {
    let temp = tempdir::TempDir::new("archive-teardown-retry").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::Fence {
                holder: Default::default(),
                epoch: 2,
                starts: Vec::new(),
                unsynced_bytes: 0,
            }
        ),
        Response::Status(_)
    ));
    node.stop_file_preparers_for_test();
    let errors = node
        .with_live_target(|target| target.stats())
        .unwrap()
        .errors;
    node.with_live_target(|target| {
        let mut failed = false;
        target.set_configfs_hook(Box::new(move |_| {
            if !failed && thread::current().name() == Some("archive-revoker") {
                failed = true;
                return Err(io::Error::other("injected teardown failure"));
            }
            Ok(())
        }));
    });
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry::default();
    assert!(matches!(
        live_fencing::extent_exchange(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        ),
        Response::LiveArchiveReady(_)
    ));
    node.join_archive_revoker_for_test()
        .expect("the retry finishes the teardown");
    let old = temp
        .path()
        .join("configfs/subsystems")
        .join(&leased.binding.nqn);
    assert!(!old.exists(), "the old subsystem was not torn down");
    assert_eq!(
        node.with_live_target(|target| target.stats())
            .unwrap()
            .errors,
        errors + 1
    );
    live_fencing::shutdown(&node, 2);
}

/// The epoch of a request comes from the wire, and a fence accepts any higher
/// one: the last epoch has no successor to stage a shard for.
#[test]
fn sealing_the_last_epoch_stages_no_successor() {
    let temp = tempdir::TempDir::new("archive-stage-last-epoch").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    live_fencing::fence(&node, u64::MAX).unwrap();
    live_fencing::shutdown(&node, u64::MAX);
}

pub(super) fn archive_exchange_error(node: &StorageNode, request: Request) -> TcpError {
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(command(node, 1, request, 4096, &completed).is_ok());
    match receive(&completions, 1).response {
        Err(error) => error,
        Ok(_) => panic!("expected an error reply"),
    }
}
