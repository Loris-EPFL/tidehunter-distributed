//! Exactness of the owner's version lookup over the WAL-replay window.
use super::*;

fn batch_with(config: &PartitionConfig, id_number: u64, sequence: u64, fill: u8) -> CompleteBatch {
    CompleteBatch::new(
        &shape(),
        id_for(config, id_number),
        BatchVersion {
            epoch: config.inventory.epoch,
            sequence,
        },
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: b"key1"[..].into(),
            value: vec![fill; 64].into(),
        }],
        config.batch_limits,
    )
    .unwrap()
}

fn group_of(config: &PartitionConfig, batch: CompleteBatch) -> CompleteGroup {
    CompleteGroup::new(
        &shape(),
        vec![batch],
        config.batch_limits,
        config.group_limits,
    )
    .unwrap()
}

#[test]
fn version_conflicts_are_exact_after_persistence_and_cost_one_lookup() {
    let temp = tempdir::TempDir::new("storage-conflict-version").unwrap();
    let config = config(vec![3], 3);
    let log = PartitionLog::create(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let mut receipts = Vec::new();
    for n in 0..40 {
        receipts.push(
            log.append_complete_batch(authority(&config), &batch_with(&config, n, n, n as u8))
                .unwrap(),
        );
    }
    log.persist_through(receipts[39]).unwrap();
    // Exact retry returns the original receipt without a new append.
    let before = log.stats().appended_groups;
    let retry = log
        .append_group(
            authority(&config),
            &group_of(&config, batch_with(&config, 7, 7, 7)),
        )
        .unwrap();
    assert_eq!(retry, vec![receipts[7]]);
    assert_eq!(log.stats().appended_groups, before);
    // The same version with another payload is an identity conflict.
    assert!(matches!(
        log.append_group(
            authority(&config),
            &group_of(&config, batch_with(&config, 7, 7, 99))
        ),
        Err(StorageError::IdentityConflict)
    ));
    // A new identity may not reuse an older, already appended version.
    assert!(matches!(
        log.append_group(
            authority(&config),
            &group_of(&config, batch_with(&config, 100, 3, 1))
        ),
        Err(StorageError::VersionConflict)
    ));
    // Neither rejected append left an effect.
    assert_eq!(log.stats().appended_groups, before);
    assert_eq!(log.lookup(id_for(&config, 100)).unwrap(), None);
    assert_eq!(
        log.lookup_version(BatchVersion {
            epoch: 5,
            sequence: 3
        })
        .unwrap(),
        Some(receipts[3])
    );
    // Only the version names a batch: an operation id under a new version is
    // a new batch.
    let again = log
        .append_group(
            authority(&config),
            &group_of(&config, batch_with(&config, 7, 90, 7)),
        )
        .unwrap();
    assert_ne!(again, vec![receipts[7]]);
    assert_eq!(log.stats().appended_groups, before + 1);
    // A fresh version costs exactly one window lookup.
    let mut profile = StorageWriteProfile::default();
    let fresh = group_of(&config, batch_with(&config, 200, 200, 2));
    log.append_group_profiled(authority(&config), &fresh, &mut profile)
        .unwrap();
    assert_eq!(profile.append_conflict_lookups, 1);
    assert_eq!(profile.append_conflict_history_lookups, 1);
}

#[test]
fn version_lookups_stay_exact_under_concurrent_appends() {
    let temp = tempdir::TempDir::new("storage-conflict-concurrent").unwrap();
    let config = config(vec![3], 3);
    let log = Arc::new(
        PartitionLog::create(
            &temp.path().join("stream"),
            config.clone(),
            &shape(),
            metrics(),
        )
        .unwrap(),
    );
    let threads = 4u64;
    let per_thread = 8u64;
    let handles: Vec<_> = (0..threads)
        .map(|thread| {
            let (log, config) = (Arc::clone(&log), config.clone());
            std::thread::spawn(move || {
                let mut mine = Vec::new();
                for item in 0..per_thread {
                    let n = thread * per_thread + item;
                    let batch = batch_with(&config, n, n, n as u8);
                    mine.push(
                        log.append_group(authority(&config), &group_of(&config, batch))
                            .unwrap()[0],
                    );
                    // Concurrent lookups of other threads' keys never see a torn answer.
                    let other = (n + 1) % (threads * per_thread);
                    let _ = log.lookup(id_for(&config, other)).unwrap();
                }
                mine
            })
        })
        .collect();
    let receipts: Vec<_> = handles
        .into_iter()
        .flat_map(|handle| handle.join().unwrap())
        .collect();
    assert_eq!(receipts.len() as u64, threads * per_thread);
    assert_eq!(log.receipt_count() as u64, threads * per_thread);
    for receipt in &receipts {
        assert_eq!(log.lookup(receipt.id()).unwrap(), Some(*receipt));
        assert_eq!(
            log.lookup_version(receipt.version()).unwrap(),
            Some(*receipt)
        );
    }
    // Every identity and version is now taken: any conflicting reuse is rejected.
    let n = 5;
    assert!(matches!(
        log.append_group(
            authority(&config),
            &group_of(&config, batch_with(&config, n, n, 250))
        ),
        Err(StorageError::IdentityConflict)
    ));
    assert!(matches!(
        log.append_group(
            authority(&config),
            &group_of(&config, batch_with(&config, 500, n, 1))
        ),
        Err(StorageError::VersionConflict)
    ));
}
