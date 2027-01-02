//! Fence preparation reports and the refusals, crash cuts and listings of an
//! archive open.

use super::*;

#[test]
fn fence_on_a_non_live_owner_reports_zero_controllers() {
    let temp = tempdir::TempDir::new("fence-non-live-report").unwrap();
    let config = config(&temp.path().join("node"));
    let node = open_node(&config);
    let Response::Status(StatusReply::Database(status)) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 1,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let report = status
        .fence_prepare
        .expect("fence must carry a prepare report");
    assert_eq!(
        report.current_controllers, 0,
        "a non-live stream has no current controllers"
    );
    assert_eq!(
        report.archive_owner_files, 0,
        "a fresh non-live owner has no retained sealed files"
    );
}

#[test]
fn fence_prepare_report_carries_archive_and_budget_fields() {
    let temp = tempdir::TempDir::new("archive-fence-report").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(StatusReply::Database(status)) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let report = status
        .fence_prepare
        .expect("fence must carry a prepare report");
    let retained = node
        .inventory
        .lock()
        .retained_archive_segments(2, None)
        .unwrap()
        .len() as u64;
    assert!(retained > 0, "the leased file must be retained");
    assert_eq!(
        report.archive_owner_files, retained,
        "the report counts every retained sealed file"
    );
    assert_eq!(
        report.current_controllers, 1,
        "a fresh epoch reserves one shard"
    );
    assert_eq!(report.max_mr, u64::MAX, "a TCP target has no MR limit");
    assert_eq!(report.max_qp, u64::MAX, "a TCP target has no QP limit");
    assert_eq!(
        report.current_write_geometry, None,
        "no write geometry was reported before the first archive open"
    );
    let geometry = LiveQueueGeometry::default();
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
    let Response::Status(StatusReply::Database(status)) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 3,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let report = status
        .fence_prepare
        .expect("fence must carry a prepare report");
    assert_eq!(
        report.current_write_geometry,
        Some(geometry),
        "the next fence reports the write geometry from the archive open"
    );
    let retained_at_three = node
        .inventory
        .lock()
        .retained_archive_segments(3, None)
        .unwrap()
        .len() as u64;
    assert_eq!(
        report.archive_owner_files, retained_at_three,
        "the archived epoch-1 files and the sealed epoch-2 file are retained"
    );
    let old_nqns: std::collections::BTreeSet<String> = node
        .inventory
        .lock()
        .live_binding_snapshot()
        .into_iter()
        .filter(|((binding_epoch, _), _, _)| *binding_epoch < 3)
        .map(|(_, binding, _)| binding.nqn)
        .collect();
    assert!(
        ready
            .archive_shards
            .iter()
            .all(|shard| old_nqns.contains(&shard.nqn)),
        "the epoch-2 archive shard is old at epoch 3"
    );
    live_fencing::shutdown(&node, 3);
}

#[test]
fn budget_refusal_keeps_its_typed_class_across_the_wire() {
    let error = TcpError::with_kind(
        io::ErrorKind::OutOfMemory,
        "controller budget exhausted: archive geometry 4/0/128",
    );
    let wire = WireError::from(&error);
    assert_eq!(wire.code, 9, "OutOfMemory must have its own wire code");
    let encoded = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&Response::Error(wire))
        .unwrap();
    let Response::Error(decoded) = wire_codec(HARD_FRAME_LIMIT)
        .deserialize::<Response>(&encoded)
        .unwrap()
    else {
        panic!("expected an error response");
    };
    let decoded = TcpError::from(decoded);
    assert_eq!(
        decoded.kind(),
        io::ErrorKind::OutOfMemory,
        "the coordinator must see the typed budget class: {decoded}"
    );
    assert!(
        decoded.to_string().contains("controller budget exhausted"),
        "{decoded}"
    );
}

#[test]
fn archive_open_refuses_budget_exhaustion_before_configfs() {
    let temp = tempdir::TempDir::new("archive-budget").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    node.inventory.lock().set_archive_budget(
        crate::distributed::nvmeof::target_accounting::ArchiveBudget {
            max_mr: 100,
            max_qp: 9,
        },
    );
    let before = node.with_live_target(|target| target.stats().unwrap().owned_namespace_count);
    let geometry = LiveQueueGeometry::default();
    let error = archive_exchange_error(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    );
    assert_eq!(
        error.kind(),
        io::ErrorKind::OutOfMemory,
        "budget refusal must be typed: {error}"
    );
    assert!(
        error.to_string().contains("controller budget exhausted"),
        "{error}"
    );
    let after = node.with_live_target(|target| target.stats().unwrap().owned_namespace_count);
    assert_eq!(
        after, before,
        "budget refusal must not create archive configfs objects"
    );
    assert!(
        node.inventory
            .lock()
            .live_archive_page(2, 1, None, 1, 1024)
            .is_err(),
        "no archive snapshot may be installed"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn zombie_controller_cannot_write_after_fence_and_archive() {
    let temp = tempdir::TempDir::new("archive-zombie-write").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    let old_nqn = leased.binding.nqn.clone();
    let segment = leased.extent.segment.clone();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let snapshot = node
        .inventory
        .lock()
        .live_binding_snapshot_for((1, 0))
        .expect("old binding must remain");
    assert!(
        !snapshot.1 && snapshot.0.readonly,
        "the fence must write-protect the old binding before any archive decision"
    );
    let write_protect = temp
        .path()
        .join("configfs/subsystems")
        .join(&old_nqn)
        .join("namespaces/1/write_protect");
    assert_eq!(
        fs::read_to_string(&write_protect).unwrap().trim(),
        "1",
        "the old namespace must be write-protected"
    );
    let identity = crate::distributed::nvmeof::live_target::LiveFileIdentity {
        path: segment.path.clone(),
        device: segment.device,
        inode: segment.inode,
        bytes: segment.bytes,
        block_size: segment.block_size,
    };
    let name = crate::distributed::nvmeof::live_storage::wal_export_name(
        1024,
        segment.database,
        segment.partition,
        segment.epoch,
        segment.file_index,
    );
    let error = node
        .with_live_target(|target| target.export_permanent(&name, identity, false))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("fenced WAL cannot be exported writable again"),
        "a zombie controller must not regain a writable export: {error}"
    );
    let geometry = LiveQueueGeometry::default();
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
    assert!(
        ready
            .archive_shards
            .iter()
            .all(|shard| shard.state
                == crate::distributed::tcp::live_wire::ArchiveShardState::Active),
        "the open archive shard is active"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_open_refuses_a_marked_truncated_sealed_file() {
    let temp = tempdir::TempDir::new("archive-marked-truncated").unwrap();
    let (_, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(leased) = live_fencing::extent_exchange(&node, Request::lease(1))
    else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let path = leased.extent.segment.path.clone();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(4096)
        .unwrap();
    let geometry = LiveQueueGeometry::default();
    let refusal = || {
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
    };
    // The first open takes the listing of the fence, so the export check
    // refuses the file; a retry lists again and the listing refuses it.
    let error = refusal();
    assert!(
        error.contains("WAL backing file identity, size or allocation changed"),
        "a file truncated after the fence must be refused, not skipped: {error}"
    );
    let error = refusal();
    assert!(
        error.contains("marked sealed WAL file has invalid geometry"),
        "a marked truncated file must be refused, not skipped: {error}"
    );
    assert!(
        error.contains(&path.display().to_string()),
        "the refusal names the file: {error}"
    );
}

#[test]
fn archive_open_crash_cuts_recover_and_retry_returns_same_snapshot() {
    let steps = {
        let temp = tempdir::TempDir::new("archive-crash-count").unwrap();
        let (config, node) = live_fencing::open_live(temp.path());
        let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1))
        else {
            panic!("expected live lease");
        };
        // The test rewrites WAL files: the preparer of the lease must not
        // export one of them meanwhile. Waiting first makes its publication
        // part of every run, so all runs take the same configfs steps.
        live_fencing::wait_prepared(&node.log_for_test(1), 1);
        node.stop_file_preparers_for_test();
        let epoch_dir = config.root.join("epoch_0000000000000001");
        let file_bytes = config.partition.wal_file_bytes as usize;
        fs::write(
            epoch_dir.join("wal_0000000000000001"),
            vec![0u8; file_bytes],
        )
        .unwrap();
        node.with_lifecycle(|inventory, slot| {
            NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
        })
        .unwrap();
        let Response::Status(_) = live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                holder: Default::default(),
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
        ) else {
            panic!("expected fence status");
        };
        live_fencing::wait_prepared(&node.log_for_test(2), 1);
        node.stop_file_preparers_for_test();
        let count = Arc::new(AtomicUsize::new(0));
        let counter = count.clone();
        node.with_live_target(|target| {
            target.set_configfs_hook(Box::new(move |_| {
                // The deferred teardown runs after the reply.
                if thread::current().name() != Some("archive-revoker") {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            }))
        });
        let geometry = LiveQueueGeometry::default();
        let Response::LiveArchiveReady(first) = live_fencing::extent_exchange(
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
        let Response::LiveArchiveReady(second) = live_fencing::extent_exchange(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        ) else {
            panic!("same-epoch retry must return the cached snapshot");
        };
        assert_eq!(
            second.map_revision, first.map_revision,
            "same-epoch retry must return the identical snapshot revision"
        );
        assert_eq!(
            second.entry_count, first.entry_count,
            "same-epoch retry must return the identical snapshot"
        );
        count.load(Ordering::Relaxed)
    };
    assert!(steps > 0, "archive open mutated no configfs object");
    for step in 0..steps {
        let temp = tempdir::TempDir::new("archive-crash").unwrap();
        let (config, node) = live_fencing::open_live(temp.path());
        let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1))
        else {
            panic!("expected live lease");
        };
        // The test rewrites WAL files: the preparer of the lease must not
        // export one of them meanwhile. Waiting first makes its publication
        // part of every run, so all runs take the same configfs steps.
        live_fencing::wait_prepared(&node.log_for_test(1), 1);
        node.stop_file_preparers_for_test();
        let epoch_dir = config.root.join("epoch_0000000000000001");
        let file_bytes = config.partition.wal_file_bytes as usize;
        fs::write(
            epoch_dir.join("wal_0000000000000001"),
            vec![0u8; file_bytes],
        )
        .unwrap();
        node.with_lifecycle(|inventory, slot| {
            NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
        })
        .unwrap();
        let Response::Status(_) = live_fencing::extent_exchange(
            &node,
            Request::Fence {
                epoch: 2,
                holder: Default::default(),
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
        ) else {
            panic!("expected fence status");
        };
        live_fencing::wait_prepared(&node.log_for_test(2), 1);
        node.stop_file_preparers_for_test();
        let mut seen = 0usize;
        let mut crashed = false;
        node.with_live_target(|target| {
            target.set_configfs_hook(Box::new(move |_| {
                if thread::current().name() == Some("archive-revoker") {
                    return Ok(());
                }
                if crashed {
                    return Err(io::Error::other("configfs mutation after injected crash"));
                }
                let current = seen;
                seen += 1;
                if current == step {
                    crashed = true;
                    return Err(io::Error::other("injected crash"));
                }
                Ok(())
            }))
        });
        let geometry = LiveQueueGeometry::default();
        let error = archive_exchange_error(
            &node,
            Request::OpenLiveArchive {
                epoch: 2,
                geometry,
                archive_shards: 1,
                write_geometry: geometry,
            },
        );
        assert!(
            error.to_string().contains("injected crash") || error.to_string().contains("Invalid"),
            "step {step} did not reach the injected crash: {error}"
        );
        node.with_lifecycle(|inventory, slot| inventory.save_live_target_marker(slot))
            .expect("the target marker must persist for reopen");
        drop(node);
        let reopened = live_fencing::reopen_live(temp.path(), config);
        let subsystems = temp.path().join("configfs/subsystems");
        let owned: Vec<_> = fs::read_dir(&subsystems)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains("sub-"))
            .collect();
        assert!(
            owned.is_empty(),
            "partial archive subsystem remained after step {step}: {owned:?}"
        );
        let Response::Status(_) = live_fencing::extent_exchange(
            &reopened,
            Request::Fence {
                epoch: 3,
                holder: Default::default(),
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
        ) else {
            panic!("reopened owner must fence the next epoch after step {step}");
        };
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                &reopened,
                1,
                Request::OpenLiveArchive {
                    epoch: 3,
                    geometry,
                    archive_shards: 1,
                    write_geometry: geometry,
                },
                4096,
                &completed,
            )
            .is_ok()
        );
        let response = receive(&completions, 1)
            .response
            .unwrap_or_else(|error| panic!("next-epoch retry after step {step} failed: {error}"));
        let Response::LiveArchiveReady(ready) = response else {
            panic!("next-epoch retry after step {step} must return ready");
        };
        assert_eq!(ready.epoch, 3);
        assert!(ready.entry_count > 0, "retry must rebuild the snapshot");
        live_fencing::shutdown(&reopened, 3);
    }
}

#[test]
fn a_fence_and_its_archive_open_list_and_stat_each_retained_file_once() {
    let temp = tempdir::TempDir::new("archive-one-listing").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    node.stop_file_preparers_for_test();
    // Three listing pages of 256 files.
    const FILES: u64 = 3 * 256;
    let epoch_dir = config.root.join("epoch_0000000000000001");
    let file_bytes = config.partition.wal_file_bytes as usize;
    for index in 0..FILES {
        fs::write(
            epoch_dir.join(format!("wal_{index:016x}")),
            vec![0u8; file_bytes],
        )
        .unwrap();
    }
    node.with_lifecycle(|inventory, slot| {
        NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
    })
    .unwrap();
    let listing_counts =
        || node.with_lifecycle(|inventory, _| inventory.sealed_log_for_test(1).listing_counts());
    let before = listing_counts();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let fenced = listing_counts();
    assert_eq!(
        (fenced.0 - before.0, fenced.1 - before.1),
        (1, FILES),
        "the fence report reads the directory once and stats each file once"
    );
    let geometry = LiveQueueGeometry::default();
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
    assert_eq!(ready.entry_count, FILES);
    assert_eq!(
        listing_counts(),
        fenced,
        "the archive open takes the listing of the fence"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn a_retirement_after_the_fence_drops_its_listing() {
    let temp = tempdir::TempDir::new("archive-listing-retired").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    node.stop_file_preparers_for_test();
    fs::write(
        config
            .root
            .join("epoch_0000000000000001/wal_0000000000000001"),
        vec![0u8; config.partition.wal_file_bytes as usize],
    )
    .unwrap();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let Response::Retired(_) = live_fencing::extent_exchange(
        &node,
        Request::RetireWalFiles {
            authority_epoch: 2,
            epoch: 1,
            files: vec![crate::distributed::storage::RetireProof {
                file_start: 0,
                inode: None,
                seal_generation: None,
            }],
            witness: None,
        },
    ) else {
        panic!("expected retirement");
    };
    let geometry = LiveQueueGeometry::default();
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
    assert_eq!(ready.entry_count, 1, "the retired file is not exported");
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_open_builds_multiple_shards_for_more_than_1024_files() {
    let temp = tempdir::TempDir::new("archive-multi-shard").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    // The test rewrites WAL files: the preparer of the lease must not export
    // one of them meanwhile.
    node.stop_file_preparers_for_test();
    let epoch_dir = config.root.join("epoch_0000000000000001");
    let file_bytes = config.partition.wal_file_bytes as usize;
    for index in 0..1025u64 {
        fs::write(
            epoch_dir.join(format!("wal_{index:016x}")),
            vec![0u8; file_bytes],
        )
        .unwrap();
    }
    node.with_lifecycle(|inventory, slot| {
        NodeInventory::seal_epoch(inventory, slot, 1, |_| Ok(()))
    })
    .unwrap();
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 2,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(
        ready.archive_shards.len(),
        2,
        "1025 files must use two archive shards"
    );
    assert_eq!(ready.entry_count, 1025, "every retained file is archived");
    assert_eq!(ready.archive_shards[0].allocated_namespaces, 1024);
    assert_eq!(ready.archive_shards[1].allocated_namespaces, 1);
    let mut after = None;
    let mut seen = 0u64;
    loop {
        let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
            &node,
            Request::LiveArchiveMapPage {
                epoch: 2,
                map_revision: ready.map_revision,
                after,
                limit: 256,
            },
        ) else {
            panic!("expected archive page");
        };
        seen += page.entries.len() as u64;
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, 1025, "every archived file is paged exactly once");
    live_fencing::shutdown(&node, 2);
}
