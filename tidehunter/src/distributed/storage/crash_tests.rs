//! Explicit fault-cut tests for the first storage substrate. These mutate files
//! after stopping writers; they are not a physical power-loss experiment.

use super::live_append::append_frame;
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
            max_encoded_bytes: 4088,
        },
        fragment_bytes: 4096,
        wal_file_bytes: 8192,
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

/// The geometry of [`config`] with room for a stream of three files.
fn several_files() -> PartitionConfig {
    let mut config = config(vec![3], 3);
    config.max_batches = 256;
    config
}

/// A stream of several files whose durable end lies inside a later one.
fn durable_inside_a_later_file(path: &Path, config: &PartitionConfig) -> (PartitionLog, u64) {
    let log = create(path, config);
    let mut persisted = false;
    for n in 0..200 {
        let receipt = append(&log, config, n);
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

/// The seal persists the whole appended tail first; its sync of the registered
/// files starts at the file holding the end it names.
#[test]
fn seal_syncs_from_the_file_holding_the_sealed_end() {
    let temp = tempdir::TempDir::new("seal-sync-floor").unwrap();
    let config = several_files();
    let (log, durable) = durable_inside_a_later_file(&temp.path().join("stream"), &config);
    crate::wal::FIRST_SYNCED.set(None);
    log.seal_live_epoch(authority(&config), || Ok(())).unwrap();
    let sealed = log.state.lock().durable_end;
    assert!(sealed / config.wal_file_bytes > durable / config.wal_file_bytes);
    assert_eq!(
        crate::wal::FIRST_SYNCED.get(),
        Some(sealed / config.wal_file_bytes)
    );
}

/// A recovery that started its sync above the durable end would seal unsynced
/// frames as durable, and the page cache would hide it from any read.
#[test]
fn recovery_syncs_from_the_file_holding_the_durable_end() {
    let temp = tempdir::TempDir::new("recovery-sync-floor").unwrap();
    let config = several_files();
    let path = temp.path().join("stream");
    let (log, durable) = durable_inside_a_later_file(&path, &config);
    drop(log);
    crate::wal::FIRST_SYNCED.set(None);
    let start = ScanStart {
        replay_from: 0,
        synced_end: durable,
    };
    PartitionLog::recover_from(&path, &config, metrics(), true, start).unwrap();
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

fn create(path: &Path, config: &PartitionConfig) -> PartitionLog {
    PartitionLog::create_live(path, config.clone(), &shape(), metrics()).unwrap()
}

fn recover(path: &Path, config: &PartitionConfig) -> PartitionLog {
    PartitionLog::recover_live_sealed(path, config, metrics(), || Ok(())).unwrap()
}

/// One frame with one batch.
fn append(log: &PartitionLog, config: &PartitionConfig, sequence: u64) -> AppendedBatch {
    append_frame(log, authority(config), vec![batch(config, sequence)]).unwrap()[0]
}

#[test]
fn truncated_final_frame_never_replays_a_subset_of_its_mutations() {
    let temp = tempdir::TempDir::new("sharded-truncated-tail").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    let prior = append(&log, &config, 0);
    log.persist_through(prior).unwrap();
    let torn = append(&log, &config, 1);
    drop(log);
    let file = wal_file(&path, &config, torn.address().offset);
    let truncated_end =
        torn.address().offset % config.wal_file_bytes + u64::from(torn.address().len) - 5;
    file.set_len(truncated_end).unwrap();
    file.sync_all().unwrap();
    let recovered = recover(&path, &config);
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), vec![prior]);
    assert_eq!(recovered.lookup(torn.id()).unwrap(), None);
    assert_eq!(recovered.read_batch(prior).unwrap().mutations().len(), 2);
}

#[test]
fn complete_unpersisted_prefix_recovers_without_skipping_group_boundaries() {
    let temp = tempdir::TempDir::new("sharded-persist-admission").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    let first = append(&log, &config, 0);
    let later = batch(&config, 1);
    let second = append(&log, &config, 1);
    assert_eq!(log.lookup(later.id()).unwrap(), Some(second));
    assert!(matches!(
        log.validate_durable_receipt(DurableBatch(second)),
        Err(StorageError::NeedsPersistence)
    ));
    log.persist_through(first).unwrap();
    drop(log);
    let recovered = recover(&path, &config);
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), vec![first, second]);
    assert_eq!(recovered.lookup(later.id()).unwrap(), Some(second));
    let end = recovered.appended_frontier();
    drop(recovered);
    // The reopen loads the sealed result and agrees with the first recovery.
    let again = recover(&path, &config);
    assert_eq!(again.appended_frontier(), end);
    for receipt in [first, second] {
        assert_eq!(again.read_batch(receipt).unwrap().id(), receipt.id());
    }
}

#[test]
fn surviving_group_recovers_all_members_but_inner_frames_cannot_authorize_replay() {
    for tear_outer_header in [false, true] {
        let temp = tempdir::TempDir::new("sharded-group-crash").unwrap();
        let config = config(vec![3], 3);
        let path = temp.path().join("stream");
        let log = create(&path, &config);
        let receipts = append_frame(
            &log,
            authority(&config),
            vec![batch(&config, 0), batch(&config, 1)],
        )
        .unwrap();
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
        let recovered = recover(&path, &config);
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
    let log = create(&path, &config);
    let prior = append(&log, &config, 0);
    log.persist_through(prior).unwrap();
    let receipts = append_frame(
        &log,
        authority(&config),
        vec![batch(&config, 1), batch(&config, 2)],
    )
    .unwrap();
    drop(log);
    let last = receipts[1].address;
    let file = wal_file(&path, &config, last.offset);
    file.write_all_at(
        &[0xff],
        (last.offset + u64::from(last.len) - 1) % config.wal_file_bytes,
    )
    .unwrap();
    file.sync_all().unwrap();
    let recovered = recover(&path, &config);
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), vec![prior]);
    assert_eq!(recovered.lookup(receipts[0].id()).unwrap(), None);
    assert_eq!(recovered.lookup(receipts[1].id()).unwrap(), None);
}

#[test]
fn reported_synced_prefix_survives_loss_of_the_unsynced_suffix() {
    let temp = tempdir::TempDir::new("sharded-durable-progress-cut").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = create(&path, &config);
    let synced = append(&log, &config, 0);
    log.persist_appended().unwrap();
    let lost = [1, 2].map(|n| append(&log, &config, n));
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
    let recovered = recover(&path, &config);
    assert_eq!(recovered.receipt_page(0, 256).unwrap(), vec![synced]);
    for receipt in lost {
        assert_eq!(recovered.lookup(receipt.id()).unwrap(), None);
    }
}
