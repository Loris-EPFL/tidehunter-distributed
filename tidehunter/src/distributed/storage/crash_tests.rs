//! Explicit fault-cut tests for the first storage substrate. These mutate files
//! after stopping writers; they are not a physical power-loss experiment.

use super::*;
use crate::distributed::codec::Mutation;
use crate::key_shape::{KeySpace, KeyType};
use std::os::unix::fs::FileExt;

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}

fn metrics() -> Arc<Metrics> {
    Metrics::new_in_enabled(&prometheus::Registry::new(), false)
}

fn config(partitions: Vec<u32>, partition: u32) -> PartitionConfig {
    PartitionConfig {
        inventory: StaticInventory {
            database: [11; 16],
            epoch: 17,
            segment_generation: 41,
            partitions,
        },
        partition,
        batch_limits: BatchLimits {
            max_operations: 10,
            max_encoded_bytes: 500,
        },
        group_limits: GroupLimits {
            max_batches: 4,
            max_encoded_bytes: 1008,
        },
        fragment_bytes: 1024,
        wal_file_bytes: 2048,
        max_batches: 64,
        max_reference_metadata_bytes: 1024 * 1024,
    }
}

fn authority(config: &PartitionConfig) -> RequestAuthority {
    RequestAuthority {
        epoch: config.inventory.epoch,
    }
}

fn batch(config: &PartitionConfig, sequence: u64) -> CompleteBatch {
    let version = BatchVersion {
        epoch: config.inventory.epoch,
        sequence,
    };
    CompleteBatch::new(
        &shape(),
        config.inventory.database,
        version,
        vec![
            Mutation::Put {
                keyspace: KeySpace(0),
                key: b"key1"[..].into(),
                value: vec![sequence as u8; 64].into(),
            },
            Mutation::Delete {
                keyspace: KeySpace(0),
                key: b"key2"[..].into(),
            },
        ],
        config.batch_limits,
    )
    .unwrap()
}

/// A stream of several files whose durable end lies inside a later one.
fn durable_inside_a_later_file(path: &Path, config: &PartitionConfig) -> (PartitionLog, u64) {
    let log = PartitionLog::create(path, config.clone(), &shape(), metrics()).unwrap();
    let mut persisted = false;
    for n in 0..48 {
        let receipt = log
            .append_complete_batch(authority(config), &batch(config, n))
            .unwrap();
        if !persisted && receipt.address().offset >= config.wal_file_bytes {
            log.persist_through(receipt).unwrap();
            persisted = true;
        }
    }
    let durable = log.state.lock().durable_end;
    let appended = log.state.lock().appended_end;
    assert!(durable > config.wal_file_bytes && !durable.is_multiple_of(config.wal_file_bytes));
    assert!(appended / config.wal_file_bytes > durable / config.wal_file_bytes);
    (log, durable)
}

/// A seal or a recovery that started its sync above the durable end would name
/// unsynced frames as durable, and the page cache would hide it from any read.
#[test]
fn seal_syncs_from_the_file_holding_the_durable_end() {
    let temp = tempdir::TempDir::new("seal-sync-floor").unwrap();
    let config = config(vec![3], 3);
    let (log, durable) = durable_inside_a_later_file(&temp.path().join("stream"), &config);
    crate::wal::FIRST_SYNCED.set(None);
    log.seal_epoch(authority(&config)).unwrap();
    assert_eq!(
        crate::wal::FIRST_SYNCED.get(),
        Some(durable / config.wal_file_bytes)
    );
}

#[test]
fn recovery_syncs_from_the_file_holding_the_durable_end() {
    let temp = tempdir::TempDir::new("recovery-sync-floor").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let (log, durable) = durable_inside_a_later_file(&path, &config);
    drop(log);
    crate::wal::FIRST_SYNCED.set(None);
    let start = ScanStart {
        replay_from: 0,
        synced_end: durable,
    };
    PartitionLog::recover_from(&path, &config, metrics(), false, start).unwrap();
    assert_eq!(
        crate::wal::FIRST_SYNCED.get(),
        Some(durable / config.wal_file_bytes)
    );
}

fn wal_file(path: &Path, config: &PartitionConfig, offset: u64) -> File {
    OpenOptions::new()
        .write(true)
        .open(path.join(format!("wal_{:016x}", offset / config.wal_file_bytes)))
        .unwrap()
}

#[test]
fn complete_next_fragment_survives_lost_skip_marker() {
    let temp = tempdir::TempDir::new("sharded-lost-skip").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = PartitionLog::create(&path, config.clone(), &shape(), metrics()).unwrap();
    let mut receipts = Vec::new();
    let mut old_tail = 0;
    let complete = loop {
        let n = receipts.len() as u64;
        let receipt = log
            .append_complete_batch(authority(&config), &batch(&config, n))
            .unwrap();
        receipts.push(receipt);
        if receipt.address().offset >= config.fragment_bytes {
            break receipt;
        }
        log.persist_through(receipt).unwrap();
        old_tail = log.state.lock().appended_end;
    };
    // The batch follows the 8-byte frame header.
    assert_eq!(complete.address().offset, config.fragment_bytes + 8);
    assert!(old_tail + 8 < config.fragment_bytes);
    drop(log);

    // The next-fragment frame survives, but the allocator's skip marker does
    // not. CRC failure in the old fragment must not hide eligible authority in
    // the new fragment. The prior complete groups remain byte-for-byte.
    let file = wal_file(&path, &config, old_tail);
    file.write_all_at(&[0; 8], old_tail % config.wal_file_bytes)
        .unwrap();
    file.sync_all().unwrap();
    let recovered = PartitionLog::recover_sealed(&path, &config, metrics()).unwrap();
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), receipts);
    assert_eq!(
        recovered.read_batch(complete).unwrap().mutations(),
        batch(&config, receipts.len() as u64 - 1).mutations()
    );
    let end = recovered.appended_frontier();
    drop(recovered);
    // The reopen loads the sealed result without reading the stream.
    let again = PartitionLog::recover_sealed(&path, &config, metrics()).unwrap();
    assert_eq!(again.appended_frontier(), end);
    for receipt in receipts {
        assert_eq!(again.read_batch(receipt).unwrap().id(), receipt.id());
    }
}

#[test]
fn truncated_final_frame_never_replays_a_subset_of_its_mutations() {
    let temp = tempdir::TempDir::new("sharded-truncated-tail").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = PartitionLog::create(&path, config.clone(), &shape(), metrics()).unwrap();
    let prior = log
        .append_complete_batch(authority(&config), &batch(&config, 0))
        .unwrap();
    log.persist_through(prior).unwrap();
    let torn = log
        .append_complete_batch(authority(&config), &batch(&config, 1))
        .unwrap();
    drop(log);
    let file = wal_file(&path, &config, torn.address().offset);
    let truncated_end =
        torn.address().offset % config.wal_file_bytes + u64::from(torn.address().len) - 5;
    file.set_len(truncated_end).unwrap();
    file.sync_all().unwrap();
    let recovered = PartitionLog::recover_sealed(&path, &config, metrics()).unwrap();
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), vec![prior]);
    assert_eq!(recovered.lookup(torn.id()).unwrap(), None);
    assert_eq!(recovered.read_batch(prior).unwrap().mutations().len(), 2);
}

#[test]
fn complete_unpersisted_prefix_recovers_without_skipping_group_boundaries() {
    let temp = tempdir::TempDir::new("sharded-persist-admission").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = PartitionLog::create(&path, config.clone(), &shape(), metrics()).unwrap();
    let original = batch(&config, 0);
    let first = log
        .append_complete_batch(authority(&config), &original)
        .unwrap();
    let later = batch(&config, 1);
    let second = log
        .append_complete_batch(authority(&config), &later)
        .unwrap();
    assert_eq!(log.lookup(later.id()).unwrap(), Some(second));
    assert!(matches!(
        log.validate_durable_receipt(DurableBatch(second)),
        Err(StorageError::NeedsPersistence)
    ));
    assert_eq!(
        log.append_complete_batch(authority(&config), &original)
            .unwrap(),
        first
    );
    log.persist_through(first).unwrap();
    drop(log);
    let recovered = PartitionLog::recover_sealed(&path, &config, metrics()).unwrap();
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), vec![first, second]);
    assert_eq!(recovered.lookup(later.id()).unwrap(), Some(second));
}

#[test]
fn surviving_group_recovers_all_members_but_inner_frames_cannot_authorize_replay() {
    for tear_outer_header in [false, true] {
        let temp = tempdir::TempDir::new("sharded-group-crash").unwrap();
        let config = config(vec![3], 3);
        let path = temp.path().join("stream");
        let log = PartitionLog::create(&path, config.clone(), &shape(), metrics()).unwrap();
        let group = CompleteGroup::new(
            &shape(),
            vec![batch(&config, 0), batch(&config, 1)],
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        let receipts = log.append_group(authority(&config), &group).unwrap();
        // No explicit persist acknowledgement. Complete surviving bytes can
        // still be irrevocable on recovery. Lost reply does not undo authority.
        drop(log);
        if tear_outer_header {
            let file = wal_file(&path, &config, 0);
            file.write_all_at(&[0; 8], 0).unwrap();
            file.sync_all().unwrap();
            // The batches remain byte-valid, but their frame header is gone.
            // Recovery must never accept a batch without its frame.
            let bytes = Bytes::from(fs::read(path.join("wal_0000000000000000")).unwrap());
            for receipt in &receipts {
                let start = receipt.address.offset as usize;
                let batch = bytes.slice(start..start + receipt.address.len as usize);
                CompleteBatch::decode(&shape(), &log_stream(&config), batch, config.batch_limits)
                    .unwrap();
            }
        }
        let recovered = PartitionLog::recover_sealed(&path, &config, metrics()).unwrap();
        if tear_outer_header {
            assert_eq!(recovered.receipt_count(), 0);
        } else {
            assert_eq!(recovered.receipt_page(0, 256).unwrap(), receipts);
        }
    }
}

#[test]
fn torn_sibling_discards_whole_unpersisted_group_and_retains_prior_durable_group() {
    let temp = tempdir::TempDir::new("sharded-group-torn-body").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = PartitionLog::create(&path, config.clone(), &shape(), metrics()).unwrap();
    let prior = log
        .append_complete_batch(authority(&config), &batch(&config, 0))
        .unwrap();
    log.persist_through(prior).unwrap();
    let group = CompleteGroup::new(
        &shape(),
        vec![batch(&config, 1), batch(&config, 2)],
        config.batch_limits,
        config.group_limits,
    )
    .unwrap();
    let receipts = log.append_group(authority(&config), &group).unwrap();
    drop(log);
    let last = receipts[1].address;
    let file = wal_file(&path, &config, last.offset);
    file.write_all_at(
        &[0xff],
        (last.offset + u64::from(last.len) - 1) % config.wal_file_bytes,
    )
    .unwrap();
    file.sync_all().unwrap();
    let recovered = PartitionLog::recover_sealed(&path, &config, metrics()).unwrap();
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), vec![prior]);
    assert_eq!(recovered.lookup(receipts[0].id()).unwrap(), None);
    assert_eq!(recovered.lookup(receipts[1].id()).unwrap(), None);
}

#[test]
fn reported_synced_prefix_survives_loss_of_the_unsynced_suffix() {
    let temp = tempdir::TempDir::new("sharded-durable-progress-cut").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = PartitionLog::create(&path, config.clone(), &shape(), metrics()).unwrap();
    let synced = log
        .append_complete_batch(authority(&config), &batch(&config, 0))
        .unwrap();
    log.persist_appended().unwrap();
    let lost = [1, 2].map(|n| {
        log.append_complete_batch(authority(&config), &batch(&config, n))
            .unwrap()
    });
    let progress = log.durable_progress();
    assert_eq!(progress.synced, Some(synced.version()));
    assert_eq!(progress.appended, Some(lost[1].version()));
    assert!(progress.synced_end < progress.appended_end);
    drop(log);
    // A power loss keeps the reported synced prefix and loses everything after it.
    assert!(progress.appended_end <= config.wal_file_bytes);
    let file = wal_file(&path, &config, 0);
    file.set_len(progress.synced_end).unwrap();
    file.sync_all().unwrap();
    let recovered = PartitionLog::recover_sealed(&path, &config, metrics()).unwrap();
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), vec![synced]);
    for receipt in lost {
        assert_eq!(recovered.lookup(receipt.id()).unwrap(), None);
    }
}

/// Owner continuity: a recovery reports a hole only when it ended early below a valid
/// frame. Damage at the very tail is the normal crash tail (WAL-replay history).
#[test]
fn recovery_reports_a_hole_only_below_a_later_valid_frame() {
    #[derive(Clone, Copy, Debug)]
    enum Damage {
        None,
        Tail,
        BelowLaterFragment,
    }
    {
        for damage in [Damage::None, Damage::Tail, Damage::BelowLaterFragment] {
            let temp = tempdir::TempDir::new("sharded-recovery-hole").unwrap();
            let config = config(vec![3], 3);
            let path = temp.path().join("stream");
            let log = PartitionLog::create(&path, config.clone(), &shape(), metrics()).unwrap();
            // Unsynced appends until one lands in the second fragment.
            let mut receipts = Vec::new();
            for n in 0..32 {
                let receipt = log
                    .append_complete_batch(authority(&config), &batch(&config, n))
                    .unwrap();
                receipts.push(receipt);
                if receipt.address().offset >= config.fragment_bytes {
                    break;
                }
            }
            let last = *receipts.last().unwrap();
            assert!(last.address().offset >= config.fragment_bytes);
            assert!(last.address().offset < config.wal_file_bytes);
            assert!(!log.recovery_found_hole());
            drop(log);
            let damaged = match damage {
                Damage::None => None,
                Damage::Tail => Some(last.address()),
                Damage::BelowLaterFragment => Some(receipts[0].address()),
            };
            if let Some(address) = damaged {
                let file = wal_file(&path, &config, address.offset);
                file.write_all_at(
                    &[0xff],
                    (address.offset + u64::from(address.len) - 1) % config.wal_file_bytes,
                )
                .unwrap();
                file.sync_all().unwrap();
            }
            let recovered = PartitionLog::recover_sealed(&path, &config, metrics()).unwrap();
            assert_eq!(
                recovered.recovery_found_hole(),
                matches!(damage, Damage::BelowLaterFragment),
                "damage={damage:?}"
            );
            assert_eq!(
                recovered.lookup(last.id()).unwrap().is_some(),
                !matches!(damage, Damage::Tail),
                "damage={damage:?}"
            );
        }
    }
}
