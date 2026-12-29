//! Coordinator archive open, map and read-path tests over the real owner
//! fixture: old-generation reads resolve through the archive snapshot, the
//! controller count stays flat as generations grow, archived namespaces stay
//! write-protected, and a small negotiated frame pages the snapshot.

use super::pipeline_tests::{Fixture, owner_limits};
use super::tests::checkpoint_put;
use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
use crate::distributed::nvmeof::live_storage::{
    FILES_PER_SUBSYSTEM, archive_shard_nqn, wal_export_name,
};
use crate::distributed::tcp::TcpLimits;
use crate::key_shape::{KeyShape, KeyType};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

fn fixture() -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("archive-client").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
    )
}

fn write_generation(db: &RemoteDatabase, generation: u64) {
    on_owner(0, || {
        db.write_batch(vec![checkpoint_put(generation as u32, generation as u8)])
    })
    .expect("write");
}

fn read_generation(db: &mut RemoteDatabase, generation: u64) -> Vec<u8> {
    db.get(KeySpace(0), &(generation as u32).to_be_bytes())
        .expect("read")
        .expect("the old key survived the reopen")
        .to_vec()
}

#[test]
fn old_data_reads_after_reopen_use_only_archive_controllers_across_generations() {
    let fixture = fixture();
    let mut generations = Vec::new();
    for generation in 1..=25u64 {
        let db = fixture.open();
        assert_eq!(
            db.epoch(),
            generation,
            "each open is a new fencing generation"
        );
        write_generation(&db, generation);
        db.shutdown().expect("shutdown");
        drop(db);
        generations.push(generation);
    }
    let mut db = fixture.open();
    let epoch = db.epoch();
    assert_eq!(epoch, 26, "the final open is the 26th generation");
    let base = db.live_nvmeof_stats().map_or(0, |stats| stats.routes.len());
    for &generation in &generations {
        assert_eq!(
            read_generation(&mut db, generation),
            vec![generation as u8; 32],
            "generation {generation} reads its own payload"
        );
    }
    let database = fixture.config.storage.database;
    let partition = fixture.config.endpoints[0].partition;
    let archive_nqn = archive_shard_nqn(database, partition, epoch, 0);
    let stats = db.live_nvmeof_stats().expect("live metrics");
    let nqns: BTreeSet<String> = stats.routes[base..]
        .iter()
        .map(|route| route.namespace_identity.nqn.clone())
        .collect();
    assert!(
        nqns.len() <= 2,
        "only the current and archive shard controllers may serve: {nqns:?}"
    );
    let archive = db
        .core
        .reads
        .live_archive_for_test(epoch)
        .expect("archive snapshot");
    for (&(generation, file), _) in archive.entries() {
        let old_nqn =
            wal_export_name(FILES_PER_SUBSYSTEM, database, partition, generation, file).nqn;
        assert!(
            !nqns.contains(&old_nqn),
            "a lazy per-generation controller {old_nqn} was used"
        );
    }
    let pool = db.core.reads.live_pool_for_test().expect("live pool");
    assert!(
        pool.cached_lease(&archive_nqn).is_some(),
        "the archive shard controller is cached"
    );
    for (&(generation, file), _) in archive.entries() {
        let old_nqn =
            wal_export_name(FILES_PER_SUBSYSTEM, database, partition, generation, file).nqn;
        assert!(
            pool.cached_lease(&old_nqn).is_none(),
            "no per-generation controller {old_nqn} for generation {generation} file {file} is cached"
        );
    }
    assert_eq!(archive.shard_count(), 1, "25 files fit one archive shard");
    assert!(
        archive.entry_count() >= 25,
        "every old generation file is in the snapshot"
    );
    assert!(archive.page_count() >= 1, "the snapshot was paged");
    db.shutdown().expect("shutdown");
}

#[test]
fn an_open_takes_48_archive_queues_and_reports_them() {
    let mut fixture = fixture();
    fixture.config.live_nvme.archive_io_queues = Some(48);
    let db = fixture.open();
    assert_eq!(
        db.recovery_stats().archive_geometry,
        Some(crate::distributed::nvmeof::LiveQueueGeometry {
            io_queues: 48,
            queue_size: 128
        }),
        "the owner accepted the geometry and the open reports it"
    );
    db.shutdown().expect("shutdown");
}

#[test]
fn an_open_reads_each_owners_archive_map_over_one_session() {
    let fixture = fixture();
    let db = fixture.open();
    write_generation(&db, 1);
    db.shutdown().expect("shutdown");
    drop(db);
    let served = fixture.nodes[0].live_archives_served();
    let mut db = fixture.open();
    assert_eq!(
        fixture.nodes[0].live_archives_served() - served,
        1,
        "the read lane takes the map of the write session"
    );
    assert_eq!(read_generation(&mut db, 1), vec![1; 32]);
    db.shutdown().expect("shutdown");
}

#[test]
fn a_database_needing_more_grants_than_the_setting_still_opens() {
    let mut fixture = fixture();
    fixture.config.read_grants_per_owner = 1;
    fixture.config.read_cache_bytes = 1 << 20;
    // An allowance sized for exactly the configured grant: the cache pays for
    // the rest.
    fixture.config.read_memory_allowance_bytes =
        fixture.config.read_memory_needed().expect("read memory");
    let db = fixture.open();
    write_generation(&db, 1);
    db.shutdown().expect("shutdown");
    drop(db);
    // One archive shard and the current shard: two grants against a wish of one.
    let mut db = fixture.open();
    write_generation(&db, 2);
    assert_eq!(read_generation(&mut db, 1), vec![1; 32]);
    assert_eq!(read_generation(&mut db, 2), vec![2; 32]);
    db.shutdown().expect("shutdown");
}

#[test]
fn controller_count_stays_flat_as_generations_grow() {
    let fixture = fixture();
    let mut generations = Vec::new();
    for generation in 1..=25u64 {
        let db = fixture.open();
        write_generation(&db, generation);
        db.shutdown().expect("shutdown");
        drop(db);
        generations.push(generation);
        if matches!(generation, 5 | 10 | 25) {
            let mut db = fixture.open();
            let epoch = db.epoch();
            let base = db.live_nvmeof_stats().map_or(0, |stats| stats.routes.len());
            for &old in &generations {
                assert_eq!(
                    read_generation(&mut db, old),
                    vec![old as u8; 32],
                    "generation {generation}: old key {old} reads its payload"
                );
            }
            let database = fixture.config.storage.database;
            let partition = fixture.config.endpoints[0].partition;
            let archive_nqn = archive_shard_nqn(database, partition, epoch, 0);
            let stats = db.live_nvmeof_stats().expect("live metrics");
            let nqns: BTreeSet<String> = stats.routes[base..]
                .iter()
                .map(|route| route.namespace_identity.nqn.clone())
                .collect();
            assert!(
                nqns.len() <= 2,
                "generation {generation}: only the current and archive shard controllers may serve: {nqns:?}"
            );
            let archive = db
                .core
                .reads
                .live_archive_for_test(epoch)
                .expect("archive snapshot");
            assert_eq!(
                archive.shard_count(),
                1,
                "generation {generation}: one archive shard"
            );
            let pool = db.core.reads.live_pool_for_test().expect("live pool");
            assert!(
                pool.cached_lease(&archive_nqn).is_some(),
                "generation {generation}: the archive shard controller is cached"
            );
            for (&(old_generation, file), _) in archive.entries() {
                let old_nqn = wal_export_name(
                    FILES_PER_SUBSYSTEM,
                    database,
                    partition,
                    old_generation,
                    file,
                )
                .nqn;
                assert!(
                    pool.cached_lease(&old_nqn).is_none(),
                    "generation {generation}: no per-generation controller {old_nqn} for generation {old_generation} file {file} is cached"
                );
            }
            db.shutdown().expect("shutdown");
            drop(db);
        }
    }
}

#[test]
fn archived_files_are_marked_sealed_and_readable() {
    let fixture = fixture();
    let db = fixture.open();
    write_generation(&db, 1);
    db.shutdown().expect("shutdown");
    drop(db);
    let mut db = fixture.open();
    let epoch = db.epoch();
    assert_eq!(
        read_generation(&mut db, 1),
        vec![1u8; 32],
        "the archived generation is readable through the archive controller"
    );
    let archived = fixture.nodes[0]
        .live_binding_snapshot_for_test()
        .into_iter()
        .find(|((generation, _), _, _)| *generation < epoch)
        .expect("the old generation is archived");
    let ((generation, file), binding, writable) = archived;
    assert!(!writable, "the archived binding must be read-only");
    assert!(binding.readonly, "the archived binding must be read-only");
    let configfs = fixture.temp.path().join("node-0.configfs");
    let namespace = configfs
        .join("subsystems")
        .join(&binding.nqn)
        .join("namespaces")
        .join(binding.nsid.to_string());
    let file_path = std::fs::read_to_string(namespace.join("device_path")).unwrap();
    let marked = fixture.nodes[0].with_live_target(|target| {
        target
            .sealed_file(std::path::Path::new(file_path.trim()))
            .unwrap()
    });
    assert!(marked.is_some(), "the archived file has no sealed marker");
    let archive_nqn = archive_shard_nqn(
        fixture.config.storage.database,
        fixture.config.endpoints[0].partition,
        epoch,
        0,
    );
    let pool = db.core.reads.live_pool_for_test().expect("live pool");
    let lease = pool
        .cached_lease(&archive_nqn)
        .expect("the archive shard controller is cached");
    let deadline = Instant::now() + Duration::from_secs(120);
    assert!(
        lease
            .namespace(
                binding.nsid,
                binding.uuid,
                LiveNamespaceAccess::ReadShared,
                deadline,
            )
            .is_ok(),
        "the archived namespace is readable through the archive controller"
    );
    let _ = (generation, file);
    drop(lease);
    drop(pool);
    db.shutdown().expect("shutdown");
}

#[test]
fn small_frame_paging_assembles_the_archive_snapshot() {
    let fixture = Fixture::new_with_limits(
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            // Keep the provisioning group inside a 1024-byte frame.
            config.storage.batch_limits.max_encoded_bytes = 256;
            config.storage.group_limits.max_encoded_bytes = 512;
        },
        |_| {},
        TcpLimits {
            max_frame_bytes: 1024,
            ..owner_limits()
        },
    );
    let mut generations = Vec::new();
    for generation in 1..=10u64 {
        let db = fixture.open();
        write_generation(&db, generation);
        db.shutdown().expect("shutdown");
        drop(db);
        generations.push(generation);
    }
    let mut db = fixture.open();
    let epoch = db.epoch();
    for &generation in &generations {
        assert_eq!(
            read_generation(&mut db, generation),
            vec![generation as u8; 32],
            "generation {generation} reads its payload under a 1024-byte frame"
        );
    }
    let archive = db
        .core
        .reads
        .live_archive_for_test(epoch)
        .expect("archive snapshot");
    assert!(
        archive.entry_count() >= 10,
        "every archived file is assembled across pages"
    );
    assert_eq!(
        archive.shard_count(),
        archive.entry_count().div_ceil(1024),
        "the archive shard count matches the entry count"
    );
    assert!(
        archive.page_count() > 1,
        "a 1024-byte frame must split the snapshot into multiple pages"
    );
    db.shutdown().expect("shutdown");
}

#[test]
fn crash_with_archive_controllers_attached_retires_them_before_reconnect() {
    let fixture = Fixture::new_with_budget(
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
        crate::distributed::nvmeof::live_pool::ControllerResourceBudget {
            max_mr: 4096,
            max_qp: 32,
        },
    );
    let db = fixture.open();
    write_generation(&db, 1);
    db.shutdown().expect("shutdown");
    drop(db);
    let mut db = fixture.open();
    let epoch = db.epoch();
    assert_eq!(epoch, 2, "the second open is generation 2");
    assert_eq!(
        read_generation(&mut db, 1),
        vec![1u8; 32],
        "generation 1 reads through the archive controller"
    );
    let database = fixture.config.storage.database;
    let partition = fixture.config.endpoints[0].partition;
    let old_archive_nqn = archive_shard_nqn(database, partition, epoch, 0);
    let pool = db.core.reads.live_pool_for_test().expect("live pool");
    assert!(
        pool.cached_lease(&old_archive_nqn).is_some(),
        "the generation-2 archive controller is cached"
    );
    drop(pool);
    // Crash the coordinator: fail-stop and drop the database. The owner
    // removes the previous-epoch archive subsystem at the next open even if
    // this controller is still attached.
    super::tests::fail_stop_without_checkpoint(db);
    let mut db = fixture.open();
    let epoch = db.epoch();
    assert_eq!(epoch, 3, "the reopen is generation 3");
    assert_eq!(
        read_generation(&mut db, 1),
        vec![1u8; 32],
        "generation 1 reads through the new archive controller"
    );
    let new_archive_nqn = archive_shard_nqn(database, partition, epoch, 0);
    let pool = db.core.reads.live_pool_for_test().expect("live pool");
    assert!(
        pool.cached_lease(&old_archive_nqn).is_none(),
        "the previous-epoch archive controller is gone"
    );
    assert!(
        pool.cached_lease(&new_archive_nqn).is_some(),
        "the new archive controller is connected within the budget"
    );
    db.shutdown().expect("shutdown");
}

#[test]
fn expected_controller_nqns_excludes_old_epoch_current_and_archive() {
    let database = [0xab; 16];
    let endpoint = RemoteEndpoint {
        partition: 0,
        address: "127.0.0.1".to_owned(),
        server_name: "owner".to_owned(),
    };
    let report = super::super::tcp::FencePrepareReport {
        archive_owner_files: 2 * FILES_PER_SUBSYSTEM,
        current_controllers: 1,
        current_write_geometry: None,
        max_mr: 0,
        max_qp: 0,
    };
    let epoch = 4;
    let old_current = wal_export_name(FILES_PER_SUBSYSTEM, database, 0, epoch - 1, 0).nqn;
    let old_archive = archive_shard_nqn(database, 0, epoch - 1, 0);
    let new_current = wal_export_name(FILES_PER_SUBSYSTEM, database, 0, epoch, 0).nqn;
    let new_archive = archive_shard_nqn(database, 0, epoch, 0);
    let second_new_archive = archive_shard_nqn(database, 0, epoch, 1);
    let (expected, scope_prefixes) =
        expected_controller_nqns(database, &[endpoint], &[report], epoch);
    assert!(
        expected.contains(&new_current),
        "the new current-generation NQN is expected"
    );
    assert!(
        expected.contains(&new_archive) && expected.contains(&second_new_archive),
        "the new epoch's archive shard NQNs are expected"
    );
    assert!(
        !expected.contains(&old_current),
        "the previous-generation current NQN is retired"
    );
    assert!(
        !expected.contains(&old_archive),
        "the previous-epoch archive NQN is retired"
    );
    assert!(
        scope_prefixes
            .iter()
            .any(|prefix| old_current.starts_with(prefix) && !expected.contains(&old_current)),
        "the scope prefix matches the old current NQN, so the open retires it"
    );
    let other_database = [0xcd; 16];
    let other = wal_export_name(FILES_PER_SUBSYSTEM, other_database, 0, epoch, 0).nqn;
    assert!(
        !scope_prefixes
            .iter()
            .any(|prefix| other.starts_with(prefix)),
        "another database's controller is outside this open's scope"
    );
}

#[test]
fn crash_with_current_and_archive_controllers_attached_retires_old_current() {
    let fixture = Fixture::new_with_budget(
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
        crate::distributed::nvmeof::live_pool::ControllerResourceBudget {
            max_mr: 4096,
            max_qp: 32,
        },
    );
    let db = fixture.open();
    write_generation(&db, 1);
    db.shutdown().expect("shutdown");
    drop(db);
    let mut db = fixture.open();
    let epoch = db.epoch();
    assert_eq!(epoch, 2, "the second open is generation 2");
    write_generation(&db, 2);
    assert_eq!(
        read_generation(&mut db, 1),
        vec![1u8; 32],
        "generation 1 reads through the archive controller"
    );
    let database = fixture.config.storage.database;
    let partition = fixture.config.endpoints[0].partition;
    let old_current_nqn = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, epoch, 0).nqn;
    let old_archive_nqn = archive_shard_nqn(database, partition, epoch, 0);
    let pool = db.core.reads.live_pool_for_test().expect("live pool");
    assert!(
        pool.cached_lease(&old_current_nqn).is_some(),
        "the generation-2 current controller is cached"
    );
    assert!(
        pool.cached_lease(&old_archive_nqn).is_some(),
        "the generation-2 archive controller is cached"
    );
    drop(pool);
    super::tests::fail_stop_without_checkpoint(db);
    let mut db = fixture.open();
    let epoch = db.epoch();
    assert_eq!(epoch, 3, "the reopen is generation 3");
    write_generation(&db, 3);
    assert_eq!(
        read_generation(&mut db, 1),
        vec![1u8; 32],
        "generation 1 reads through the new archive controller"
    );
    let new_current_nqn = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, epoch, 0).nqn;
    let new_archive_nqn = archive_shard_nqn(database, partition, epoch, 0);
    let pool = db.core.reads.live_pool_for_test().expect("live pool");
    assert!(
        pool.cached_lease(&old_current_nqn).is_none(),
        "the previous-generation current controller is gone"
    );
    assert!(
        pool.cached_lease(&old_archive_nqn).is_none(),
        "the previous-epoch archive controller is gone"
    );
    assert!(
        pool.cached_lease(&new_current_nqn).is_some(),
        "the new current controller is connected within the budget"
    );
    assert!(
        pool.cached_lease(&new_archive_nqn).is_some(),
        "the new archive controller is connected within the budget"
    );
    db.shutdown().expect("shutdown");
}

/// A budget that holds only queues of 16: writers, the current reads and the
/// archive reads of the next open all connect with them. The local fixture
/// records the depth of a controller but does not enforce it.
#[test]
fn a_database_writes_and_reopens_with_queues_shrunk_to_the_budget() {
    let fixture = Fixture::new_with_budget(
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
        crate::distributed::nvmeof::live_pool::ControllerResourceBudget {
            max_mr: 160,
            max_qp: 100,
        },
    );
    let shrunk = crate::distributed::nvmeof::LiveQueueGeometry {
        io_queues: 1,
        queue_size: 16,
    };
    let database = fixture.config.storage.database;
    let partition = fixture.config.endpoints[0].partition;

    let mut db = fixture.open();
    write_generation(&db, 1);
    assert_eq!(read_generation(&mut db, 1), vec![1u8; 32]);
    let current = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, db.epoch(), 0).nqn;
    let pool = db.core.reads.live_pool_for_test().expect("live pool");
    assert_eq!(pool.cached_geometry_for_test(&current), Some(shrunk));
    drop(pool);
    db.shutdown().expect("shutdown");
    drop(db);

    let mut db = fixture.open();
    assert_eq!(read_generation(&mut db, 1), vec![1u8; 32]);
    let archive = archive_shard_nqn(database, partition, db.epoch(), 0);
    let pool = db.core.reads.live_pool_for_test().expect("live pool");
    assert_eq!(pool.cached_geometry_for_test(&archive), Some(shrunk));
}

#[test]
fn archive_budget_exhaustion_refuses_before_any_connect() {
    let fixture = Fixture::new_with_budget(
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
        // Below the smallest geometry: one queue of 16, the reconnect reserve
        // and a current controller and spare need 96 MRs.
        crate::distributed::nvmeof::live_pool::ControllerResourceBudget {
            max_mr: 90,
            max_qp: 10,
        },
    );
    let error = match fixture.try_open_with(fixture.config.clone()) {
        Ok(_) => panic!("the injected initiator budget refuses the archive open"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::OutOfMemory,
        "the refusal keeps the typed OutOfMemory class: {error}"
    );
    assert!(
        error
            .to_string()
            .contains("live controller resource bound exhausted"),
        "the refusal names the controller budget: {error}"
    );
    let bindings = fixture.nodes[0].live_binding_snapshot_for_test();
    assert!(
        bindings.len() <= 1,
        "only the fence's current-generation first-file preparation may have published a binding before the refusal: {bindings:?}"
    );
    assert!(
        bindings
            .iter()
            .all(|(_, binding, writable)| *writable && !binding.readonly),
        "no archive controller or namespace was created before the refusal: {bindings:?}"
    );
}

#[test]
fn archive_retirement_not_found_fallback_acks_accepted_victims_and_waits_removed() {
    use crate::distributed::tcp::test_replies::{
        archive_retirement_acked, archive_retirement_status, not_found,
        retire_archive_files_accepted, retired_entry,
    };
    use crate::distributed::tcp::{
        ArchiveRetirementPhase, ArchiveRetirementState, TestRequestSummary,
    };
    let fixture = fixture();
    let first = fixture.open();
    write_generation(&first, 1);
    first.shutdown().expect("shutdown");
    drop(first);
    let db = fixture.open();
    let epoch = db.epoch();
    assert_eq!(epoch, 2, "the reopen is generation 2");
    let archive = db
        .core
        .reads
        .live_archive_for_test(epoch)
        .expect("archive snapshot");
    let mut files: Vec<u64> = archive
        .entries()
        .filter(|(key, _)| key.0 == 1)
        .map(|(key, _)| key.1)
        .collect();
    files.sort_unstable();
    assert!(
        files.len() >= 2,
        "generation 1 has at least two archived files: {files:?}"
    );
    let accepted: Vec<(u64, u64)> = files[..files.len() - 1]
        .iter()
        .map(|&file| (1, file))
        .collect();
    let missing = (1, files[files.len() - 1]);
    {
        let mut client = db.core.clients[0].client.lock();
        // Pre-filter status: nothing removed yet.
        client.push_test_reply(archive_retirement_status(Vec::new(), 0));
        // Chunk request: one identity has no archive state left.
        client.push_test_reply(not_found(
            "archive retirement identity has no archive state left",
        ));
        // Per-identity retry: the archived victims are accepted, the last one
        // has no archive state left.
        for &(generation, file) in &accepted {
            client.push_test_reply(retire_archive_files_accepted(
                0,
                vec![(generation, file)],
                ArchiveRetirementPhase::PendingDetach,
                true,
            ));
        }
        client.push_test_reply(not_found(
            "archive retirement identity has no archive state left",
        ));
        // Ack: only the accepted victims are acknowledged.
        client.push_test_reply(archive_retirement_acked(0, accepted.clone()));
        // Wait removed: only the accepted victims are Removed.
        client.push_test_reply(archive_retirement_status(
            accepted
                .iter()
                .map(|&(generation, file)| {
                    retired_entry(generation, file, 1, ArchiveRetirementState::Removed)
                })
                .collect(),
            1,
        ));
    }
    super::archive_retirement::retire_archived_generation(
        &db.core,
        1,
        super::fencing_generations::TrimHooks::new(None),
    )
    .expect("the NotFound fallback retires the accepted victims");
    let requests = db.core.clients[0].client.lock().take_test_request_summary();
    let acked: Vec<(u64, u64)> = requests
        .iter()
        .filter_map(|request| match request {
            TestRequestSummary::AckArchiveRetirement { identities } => Some(identities.clone()),
            _ => None,
        })
        .flatten()
        .collect();
    for victim in &accepted {
        assert!(
            acked.contains(victim),
            "the accepted victim {victim:?} is acknowledged: {acked:?}"
        );
    }
    assert!(
        !acked.contains(&missing),
        "the NotFound victim {missing:?} is not acknowledged: {acked:?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| matches!(request, TestRequestSummary::WaitLiveArchiveRetirementStatus)),
        "wait_removed waits for the accepted victims"
    );
    db.shutdown().expect("shutdown");
}

/// An owner that does not acknowledge at once is asked again after a pause.
#[test]
fn an_unacknowledged_archive_retirement_is_retried_after_a_pause() {
    use crate::distributed::tcp::test_replies::{
        archive_retirement_acked, archive_retirement_status, retire_archive_files_accepted,
        retired_entry,
    };
    use crate::distributed::tcp::{ArchiveRetirementPhase, ArchiveRetirementState};
    const ROUNDS: u32 = 5;
    let fixture = fixture();
    let first = fixture.open();
    write_generation(&first, 1);
    first.shutdown().expect("shutdown");
    drop(first);
    let db = fixture.open();
    let archive = db
        .core
        .reads
        .live_archive_for_test(db.epoch())
        .expect("archive snapshot");
    let files: Vec<(u64, u64)> = archive
        .entries()
        .filter(|(key, _)| key.0 == 1)
        .map(|(key, _)| (key.0, key.1))
        .collect();
    assert!(!files.is_empty(), "generation 1 has archived files");
    {
        let mut client = db.core.clients[0].client.lock();
        client.push_test_reply(archive_retirement_status(Vec::new(), 0));
        client.push_test_reply(retire_archive_files_accepted(
            0,
            files.clone(),
            ArchiveRetirementPhase::PendingDetach,
            true,
        ));
        for _ in 0..ROUNDS {
            client.push_test_reply(archive_retirement_acked(0, Vec::new()));
        }
        client.push_test_reply(archive_retirement_acked(0, files.clone()));
        client.push_test_reply(archive_retirement_status(
            files
                .iter()
                .map(|&(generation, file)| {
                    retired_entry(generation, file, 1, ArchiveRetirementState::Removed)
                })
                .collect(),
            1,
        ));
    }
    let started = std::time::Instant::now();
    super::archive_retirement::retire_archived_generation(
        &db.core,
        1,
        super::fencing_generations::TrimHooks::new(None),
    )
    .expect("the owner acknowledges in the last round");
    assert!(
        started.elapsed() >= ROUNDS * super::archive_retirement::RETRY_PAUSE,
        "each unacknowledged round pauses"
    );
    db.shutdown().expect("shutdown");
}

/// Every owner's archive open must complete before replay starts.
#[test]
fn archive_open_runs_all_owners_in_parallel_before_replay() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let fixture = Fixture::new();
    {
        let db = fixture.open();
        write_generation(&db, 1);
        db.shutdown().expect("shutdown");
    }
    let opens_done = Arc::new(AtomicUsize::new(0));
    let replay_opens = Arc::new(AtomicUsize::new(usize::MAX));
    for node in &fixture.nodes {
        let done = Arc::clone(&opens_done);
        node.set_after_open_live_archive_hook(Box::new(move || {
            done.fetch_add(1, Ordering::AcqRel);
        }));
        let done = Arc::clone(&opens_done);
        let replay = Arc::clone(&replay_opens);
        node.set_before_replay_live_wal_hook(Box::new(move || {
            let count = done.load(Ordering::Acquire);
            replay.fetch_min(count, Ordering::AcqRel);
        }));
    }
    let db = fixture.open();
    assert_eq!(
        opens_done.load(Ordering::Acquire),
        fixture.nodes.len(),
        "every owner must complete its archive open"
    );
    assert_eq!(
        replay_opens.load(Ordering::Acquire),
        fixture.nodes.len(),
        "replay must start only after every archive open completed"
    );
    db.shutdown().expect("shutdown");
}

/// The hybrid table open must start while an owner archive open is still
/// blocked, and the open must join both before replay.
#[test]
fn table_open_overlaps_owner_archive_open() {
    use std::sync::mpsc;
    use std::time::Duration;
    let fixture = Fixture::new();
    {
        let db = fixture.open();
        write_generation(&db, 1);
        db.shutdown().expect("shutdown");
    }
    let (table_started_tx, table_started_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    fixture.nodes[0].set_before_open_live_archive_hook(Box::new(move || {
        release_rx.recv().unwrap();
    }));
    std::thread::scope(|scope| {
        let handle = scope.spawn(|| {
            set_before_table_open_hook(Some(Box::new(move || {
                table_started_tx.send(()).unwrap();
                Ok(())
            })));
            let db = fixture.open();
            db.shutdown().expect("shutdown");
        });
        table_started_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("the table open must start while the archive open is blocked");
        release_tx.send(()).unwrap();
        handle.join().unwrap();
    });
}

/// A table-open error must join the archive thread and return a typed error
/// even when the archive thread panicked.
#[test]
fn table_open_error_joins_archive_panic_and_returns_typed_error() {
    let fixture = Fixture::new();
    {
        let db = fixture.open();
        write_generation(&db, 1);
        db.shutdown().expect("shutdown");
    }
    set_before_table_open_hook(Some(Box::new(|| {
        Err(LocalDbError::new("injected table open failure"))
    })));
    set_archive_open_hook(
        fixture.config.storage.database,
        Some(Box::new(|| {
            panic!("injected archive open panic");
        })),
    );
    let error = match fixture.try_open_with(fixture.config.clone()) {
        Ok(_) => panic!("open must fail"),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(
        message.contains("injected table open failure"),
        "table error must be reported: {message}"
    );
    assert!(
        message.contains("archive open worker panicked"),
        "archive panic must be mapped to a typed error: {message}"
    );
}

/// A bounded barrier in the first configfs step of each owner's archive open.
/// With parallel opens every owner reaches it before the first release; a
/// sequential open times out and records the failure.
struct ArchiveOpenBarrier {
    state: std::sync::Mutex<BarrierState>,
    ready: std::sync::Condvar,
    expected: usize,
    deadline: std::time::Duration,
}

struct BarrierState {
    arrived: usize,
    released: bool,
    timed_out: bool,
    first_release_arrivals: usize,
}

impl ArchiveOpenBarrier {
    fn new(expected: usize) -> Self {
        Self {
            state: std::sync::Mutex::new(BarrierState {
                arrived: 0,
                released: false,
                timed_out: false,
                first_release_arrivals: 0,
            }),
            ready: std::sync::Condvar::new(),
            expected,
            deadline: std::time::Duration::from_secs(120),
        }
    }

    fn timed_out(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .timed_out
    }

    fn first_release_arrivals(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .first_release_arrivals
    }

    fn wait(&self) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.released {
            return Ok(());
        }
        state.arrived += 1;
        if state.arrived >= self.expected {
            state.released = true;
            state.first_release_arrivals = state.arrived;
            self.ready.notify_all();
            return Ok(());
        }
        let deadline = std::time::Instant::now() + self.deadline;
        while !state.released {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                state.timed_out = true;
                return Err(std::io::Error::other(format!(
                    "only {} of {} owners reached the archive open barrier",
                    state.arrived, self.expected
                )));
            }
            let (guard, timeout) = self
                .ready
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner());
            state = guard;
            if timeout.timed_out() && !state.released {
                state.timed_out = true;
                return Err(std::io::Error::other(format!(
                    "only {} of {} owners reached the archive open barrier",
                    state.arrived, self.expected
                )));
            }
        }
        Ok(())
    }
}

#[test]
fn archive_open_owners_overlap_at_the_first_configfs_step() {
    use std::sync::Arc;
    let fixture = Fixture::new();
    {
        let db = fixture.open();
        for partition in 0..fixture.nodes.len() as u32 {
            on_owner(partition, || {
                db.write_batch(vec![checkpoint_put(partition, 1)])
            })
            .expect("write");
        }
        db.shutdown().expect("shutdown");
    }
    let expected = fixture.nodes.len().min(crate::parallelism::available());
    if expected < 2 {
        return;
    }
    let barrier = Arc::new(ArchiveOpenBarrier::new(expected));
    for node in &fixture.nodes {
        let barrier = Arc::clone(&barrier);
        node.set_before_open_live_archive_hook(Box::new(move || {
            let _ = barrier.wait();
        }));
    }
    let db = fixture.open();
    assert!(
        !barrier.timed_out(),
        "an owner timed out waiting for the other owners to open in parallel"
    );
    assert_eq!(
        barrier.first_release_arrivals(),
        expected,
        "every owner in the wave must arrive before the first release"
    );
    for node in &fixture.nodes {
        let stats = node
            .with_live_target(|target| target.stats())
            .expect("target stats");
        assert!(
            stats.namespaces_exposed > 0,
            "each owner must expose its archive namespaces"
        );
    }
    db.shutdown().expect("shutdown");
}
