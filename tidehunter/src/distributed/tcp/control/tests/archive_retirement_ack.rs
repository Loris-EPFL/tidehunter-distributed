//! Acknowledgements of archive retirements.

use super::*;

#[test]
fn archive_retirement_ack_is_idempotent_after_cleanup() {
    let (_temp, config, node, entries, ready) =
        archive_retirement_fixture("archive-retire-ack-idempotent");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let pending_ids: Vec<_> = entries
        .iter()
        .map(|entry| (entry.generation, entry.file_index))
        .collect();
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    for _ in 0..2 {
        let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
            &node,
            Request::AckArchiveRetirement {
                epoch: 2,
                request_id: 1,
                identities: pending_ids.clone(),
                map_revision: ready.map_revision,
            },
        ) else {
            panic!("expected archive retirement acked");
        };
        assert_eq!(acked.identities, pending_ids);
    }
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert_eq!(status.shards[0].live_namespaces, 0);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_tears_down_multiple_shards() {
    let temp = tempdir::TempDir::new("archive-retire-multi-shard").unwrap();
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
    node.stop_file_preparers_for_test();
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
    let mut entries = Vec::new();
    let mut after = None;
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
        entries.extend(page.entries);
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(entries.len(), 1025);
    for (chunk_index, chunk) in entries.chunks(256).enumerate() {
        let request_id = chunk_index as u64 + 1;
        let (victims, proofs) = archive_retirement_victims(chunk, config.partition.wal_file_bytes);
        let pending_ids: Vec<_> = chunk
            .iter()
            .map(|entry| (entry.generation, entry.file_index))
            .collect();
        let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
            &node,
            Request::RetireArchiveFiles {
                epoch: 2,
                request_id,
                victims,
                proofs,
            },
        ) else {
            panic!("expected archive retirement accepted");
        };
        assert!(accepted.durable_root, "the durable root must be installed");
        let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
            &node,
            Request::AckArchiveRetirement {
                epoch: 2,
                request_id,
                identities: pending_ids.clone(),
                map_revision: ready.map_revision,
            },
        ) else {
            panic!("expected archive retirement acked");
        };
        assert_eq!(acked.identities, pending_ids);
    }
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.shards.iter().all(|shard| shard.live_namespaces == 0),
        "every archive shard must be empty: {:?}",
        status.shards
    );
    for shard in 0..2u32 {
        let Response::ArchiveShardDeleted(deleted) = live_fencing::extent_exchange(
            &node,
            Request::DeleteArchiveShard {
                epoch: 2,
                shard,
                request_id: 10 + u64::from(shard),
            },
        ) else {
            panic!("expected archive shard deleted");
        };
        assert_eq!(deleted.shard, shard);
    }
    for shard in &ready.archive_shards {
        assert!(
            !temp
                .path()
                .join("configfs/subsystems")
                .join(&shard.nqn)
                .exists(),
            "the empty archive shard subsystem must be deleted"
        );
    }
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_ack_deduplicates_identities() {
    let temp = tempdir::TempDir::new("archive-retire-ack-dedup").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    // The test rewrites WAL files: the preparer of the lease must not export
    // one of them meanwhile.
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
    node.stop_file_preparers_for_test();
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
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    assert!(
        page.entries.len() >= 2,
        "need at least two archived files to detect a double decrement"
    );
    let entry = page.entries[0].clone();
    let victim = crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
        generation: entry.generation,
        file_index: entry.file_index,
    };
    let proof = crate::distributed::storage::RetireProof {
        file_start: entry.file_index * config.partition.wal_file_bytes,
        inode: None,
        seal_generation: None,
    };
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims: vec![victim],
            proofs: vec![proof],
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let identity = (entry.generation, entry.file_index);
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: vec![identity, identity],
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(
        acked.identities,
        vec![identity],
        "duplicate identities must be deduplicated"
    );
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert_eq!(
        status.shards[0].live_namespaces,
        page.entries.len() as u32 - 1,
        "duplicate identities must decrement live_namespaces once"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_ack_refuses_never_archived_identity() {
    let (_temp, config, node, entries, ready) =
        archive_retirement_fixture("archive-retire-never-archived");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let pending_ids: Vec<_> = entries
        .iter()
        .map(|entry| (entry.generation, entry.file_index))
        .collect();
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let bogus = (entries[0].generation, entries[0].file_index + 1000);
    let mut identities = pending_ids.clone();
    identities.push(bogus);
    let error = archive_exchange_error(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities,
            map_revision: ready.map_revision,
        },
    );
    assert_eq!(
        error.kind(),
        io::ErrorKind::NotFound,
        "a never-archived identity must be a typed NotFound: {error}"
    );
    assert!(
        error.to_string().contains("no archive state left"),
        "the error must name the missing archive state: {error}"
    );
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(acked.identities, pending_ids);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_post_restart_stale_requests_return_not_found() {
    let temp = tempdir::TempDir::new("archive-retire-post-restart-not-found").unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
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
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    let entry = page.entries[0].clone();
    let victim = crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
        generation: entry.generation,
        file_index: entry.file_index,
    };
    let proof = crate::distributed::storage::RetireProof {
        file_start: entry.file_index * config.partition.wal_file_bytes,
        inode: None,
        seal_generation: None,
    };
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims: vec![victim],
            proofs: vec![proof],
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(2)) else {
        panic!("expected epoch-2 lease");
    };
    node.stop_file_preparers_for_test();
    node.with_lifecycle(|inventory, slot| inventory.save_live_target_marker(slot))
        .expect("the target marker must persist for reopen");
    drop(node);
    let reopened = live_fencing::reopen_live(temp.path(), config);
    let Response::Status(_) = live_fencing::extent_exchange(
        &reopened,
        Request::Fence {
            epoch: 3,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &reopened,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready after restart");
    };
    let identity = (entry.generation, entry.file_index);
    let ack_error = archive_exchange_error(
        &reopened,
        Request::AckArchiveRetirement {
            epoch: 3,
            request_id: 1,
            identities: vec![identity],
            map_revision: ready.map_revision,
        },
    );
    assert_eq!(
        ack_error.kind(),
        io::ErrorKind::NotFound,
        "a stale ack after owner restart must be NotFound: {ack_error}"
    );
    assert!(
        ack_error.to_string().contains("no archive state left"),
        "the stale ack error must name the missing archive state: {ack_error}"
    );
    let retire_error = archive_exchange_error(
        &reopened,
        Request::RetireArchiveFiles {
            epoch: 3,
            request_id: 2,
            victims: vec![victim],
            proofs: vec![proof],
        },
    );
    assert_eq!(
        retire_error.kind(),
        io::ErrorKind::NotFound,
        "a stale retirement request after owner restart must be NotFound: {retire_error}"
    );
    assert!(
        retire_error.to_string().contains("no archive state left"),
        "the stale retirement error must name the missing archive state: {retire_error}"
    );
    live_fencing::shutdown(&reopened, 3);
}
