//! Retirement of archive files and its recovery after crashes.

use super::*;

#[test]
fn archive_retirement_installs_root_revokes_namespace_and_deletes_empty_shard() {
    let temp = tempdir::TempDir::new("archive-retirement").unwrap();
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
    let entries = page.entries;
    let victims: Vec<_> = entries
        .iter()
        .map(
            |entry| crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
                generation: entry.generation,
                file_index: entry.file_index,
            },
        )
        .collect();
    let proofs: Vec<_> = entries
        .iter()
        .map(|entry| crate::distributed::storage::RetireProof {
            file_start: entry.file_index * config.partition.wal_file_bytes,
            inode: None,
            seal_generation: None,
        })
        .collect();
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
    assert_eq!(accepted.request_id, 1);
    assert_eq!(
        accepted.state,
        crate::distributed::tcp::live_wire::ArchiveRetirementPhase::PendingDetach
    );
    assert!(accepted.durable_root, "the durable root must be installed");
    assert_eq!(accepted.pending_ids, pending_ids);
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
    assert_eq!(status.retired.len(), entries.len());
    assert!(
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Retiring),
        "every victim must be Retiring: {:?}",
        status.retired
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
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed),
        "every victim must be Removed: {:?}",
        status.retired
    );
    assert_eq!(
        status.shards[0].live_namespaces, 0,
        "the retired namespaces must leave the shard empty"
    );
    // The files this retirement unlinked are counted.
    let Response::FileInventoryPage(files) = live_fencing::extent_exchange(
        &node,
        Request::FileInventoryPage {
            authority_generation: 2,
            source_generation: 1,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected a file inventory page");
    };
    assert_eq!(files.value_wal_unlinks, entries.len() as u64);
    for entry in &entries {
        let archive_ns = temp
            .path()
            .join("configfs/subsystems")
            .join(&entry.archive_nqn)
            .join(format!("namespaces/{}", entry.nsid));
        assert!(
            !archive_ns.exists(),
            "the retired archive namespace must be removed"
        );
    }
    let archive_nqn = entries[0].archive_nqn.clone();
    assert!(
        temp.path()
            .join("configfs/subsystems")
            .join(&archive_nqn)
            .exists(),
        "the archive shard subsystem must remain until DeleteArchiveShard"
    );
    let Response::ArchiveShardDeleted(deleted) = live_fencing::extent_exchange(
        &node,
        Request::DeleteArchiveShard {
            epoch: 2,
            shard: 0,
            request_id: 2,
        },
    ) else {
        panic!("expected archive shard deleted");
    };
    assert_eq!(deleted.shard, 0);
    assert!(
        !temp
            .path()
            .join("configfs/subsystems")
            .join(&archive_nqn)
            .exists(),
        "the empty archive shard subsystem must be deleted"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_carryover_survives_coordinator_restart() {
    let temp = tempdir::TempDir::new("archive-retirement-carryover").unwrap();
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
    let Response::Status(_) = live_fencing::extent_exchange(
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
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 3,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.retired.iter().any(|retired| {
            retired.generation == entry.generation
                && retired.file_index == entry.file_index
                && retired.state
                    == crate::distributed::tcp::live_wire::ArchiveRetirementState::Retiring
        }),
        "the durable root must appear in carryover status: {:?}",
        status.retired
    );
    let Response::ArchiveRetirementAcked(acked) = live_fencing::extent_exchange(
        &node,
        Request::AckArchiveRetirement {
            epoch: 3,
            request_id: 1,
            identities: vec![(entry.generation, entry.file_index)],
            map_revision: ready.map_revision,
        },
    ) else {
        panic!("expected archive retirement acked");
    };
    assert_eq!(
        acked.identities,
        vec![(entry.generation, entry.file_index)],
        "the durable root must complete after coordinator restart"
    );
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 3,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        status.retired.iter().any(|retired| {
            retired.generation == entry.generation
                && retired.file_index == entry.file_index
                && retired.state
                    == crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed
        }),
        "the completed retirement must be a Removed tombstone: {:?}",
        status.retired
    );
    live_fencing::shutdown(&node, 3);
}

#[test]
fn archive_retirement_owner_restart_completes_cleanup() {
    let temp = tempdir::TempDir::new("archive-retirement-owner-restart").unwrap();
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
    let retired_path = config
        .root
        .join(format!("epoch_{:016x}", entry.generation))
        .join(format!("wal_{:016x}", entry.file_index));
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
    assert!(
        ready.entry_count > 0,
        "the epoch-2 file must remain archived after owner restart"
    );
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &reopened,
        Request::LiveArchiveRetirementStatus {
            epoch: 3,
            include_carryover: true,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert!(
        !status.retired.iter().any(|retired| {
            retired.generation == entry.generation && retired.file_index == entry.file_index
        }),
        "owner restart must complete cleanup before the next coordinator polls: {:?}",
        status.retired
    );
    assert!(
        !retired_path.exists(),
        "owner restart must unlink the retired archive file"
    );
    assert!(
        reopened
            .inventory
            .lock()
            .sealed_log_for_test(entry.generation)
            .pending_file_retirements()
            .is_empty(),
        "owner restart must clear cleanup_pending"
    );
    live_fencing::shutdown(&reopened, 3);
}

pub(super) fn archive_retirement_fixture(
    name: &str,
) -> (
    tempdir::TempDir,
    NodeConfig,
    Arc<StorageNode>,
    Vec<crate::distributed::tcp::live_wire::LiveArchiveEntry>,
    crate::distributed::tcp::live_wire::LiveArchiveReady,
) {
    let temp = tempdir::TempDir::new(name).unwrap();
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
    (temp, config, node, page.entries, ready)
}

pub(super) fn archive_retirement_victims(
    entries: &[crate::distributed::tcp::live_wire::LiveArchiveEntry],
    wal_file_bytes: u64,
) -> (
    Vec<crate::distributed::tcp::live_wire::ArchiveRetirementVictim>,
    Vec<crate::distributed::storage::RetireProof>,
) {
    let victims = entries
        .iter()
        .map(
            |entry| crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
                generation: entry.generation,
                file_index: entry.file_index,
            },
        )
        .collect();
    let proofs = entries
        .iter()
        .map(|entry| crate::distributed::storage::RetireProof {
            file_start: entry.file_index * wal_file_bytes,
            inode: None,
            seal_generation: None,
        })
        .collect();
    (victims, proofs)
}

#[test]
fn archive_retirement_crash_after_root_install_cleans_up_on_restart() {
    let (temp, config, node, entries, _ready) =
        archive_retirement_fixture("archive-retire-root-crash");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let log = node
        .inventory
        .lock()
        .sealed_log_for_test(entries[0].generation);
    log.arm_crash_cut(crate::distributed::storage::CrashCut::RetireAfterRoot);
    drop(log);
    let error = archive_exchange_error(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    );
    assert!(
        error
            .to_string()
            .contains("injected seal or retirement crash"),
        "the root install crash must be injected: {error}"
    );
    node.with_lifecycle(|inventory, slot| inventory.save_live_target_marker(slot))
        .expect("the target marker must persist for reopen");
    drop(node);
    let reopened = live_fencing::reopen_live(temp.path(), config.clone());
    for entry in &entries {
        let path = config
            .root
            .join(format!("epoch_{:016x}", entry.generation))
            .join(format!("wal_{:016x}", entry.file_index));
        assert!(
            !path.exists(),
            "owner restart must unlink the retired archive file"
        );
    }
    assert!(
        !config.root.join("tcp-node-archive-retirement-v1").exists(),
        "owner restart must remove the archive retirement ledger"
    );
    assert!(
        reopened
            .inventory
            .lock()
            .sealed_log_for_test(entries[0].generation)
            .pending_file_retirements()
            .is_empty(),
        "owner restart must clear cleanup_pending"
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
        panic!("expected fence status");
    };
    let geometry = LiveQueueGeometry::default();
    let retained = reopened
        .inventory
        .lock()
        .retained_archive_segments(3, None)
        .unwrap()
        .len();
    let archive_shards = u32::try_from(retained.div_ceil(1024)).unwrap();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &reopened,
        Request::OpenLiveArchive {
            epoch: 3,
            geometry,
            archive_shards,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    assert_eq!(
        ready.entry_count, retained as u64,
        "the retired files must not be archived"
    );
    live_fencing::shutdown(&reopened, 3);
}

#[test]
fn archive_retirement_crash_after_revoke_retries_idempotently() {
    let (_temp, config, node, entries, ready) =
        archive_retirement_fixture("archive-retire-revoke-crash");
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
    let log = node
        .inventory
        .lock()
        .sealed_log_for_test(entries[0].generation);
    log.arm_crash_cut(crate::distributed::storage::CrashCut::BeforeUnlink);
    let error = archive_exchange_error(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    );
    assert!(
        error
            .to_string()
            .contains("injected seal or retirement crash"),
        "the unlink crash must be injected: {error}"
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
    assert!(
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Retiring),
        "a failed ack must leave the victims Retiring: {:?}",
        status.retired
    );
    assert_eq!(
        status.shards[0].live_namespaces,
        entries.len() as u32,
        "a failed ack must not decrement live_namespaces"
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
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed),
        "the retry must complete the retirement: {:?}",
        status.retired
    );
    assert_eq!(status.shards[0].live_namespaces, 0);
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_crash_after_unlink_retries_idempotently() {
    let (_temp, config, node, entries, ready) =
        archive_retirement_fixture("archive-retire-unlink-crash");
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
    let log = node
        .inventory
        .lock()
        .sealed_log_for_test(entries[0].generation);
    log.arm_crash_cut(crate::distributed::storage::CrashCut::AfterDirectorySync);
    let error = archive_exchange_error(
        &node,
        Request::AckArchiveRetirement {
            epoch: 2,
            request_id: 1,
            identities: pending_ids.clone(),
            map_revision: ready.map_revision,
        },
    );
    assert!(
        error
            .to_string()
            .contains("injected seal or retirement crash"),
        "the directory-sync crash must be injected: {error}"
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
        status.retired.iter().all(|retired| retired.state
            == crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed),
        "the retry must complete the retirement: {:?}",
        status.retired
    );
    assert_eq!(status.shards[0].live_namespaces, 0);
    live_fencing::shutdown(&node, 2);
}
