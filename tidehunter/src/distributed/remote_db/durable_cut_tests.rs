//! Durable-prefix recovery against real loopback owners. A coordinator crash is
//! a shutdown without its checkpoint: owners keep every appended batch, and the
//! reopen fence syncs them, so only the cut decides what recovery keeps.

use super::durable_cut::RECORD;
use super::pipeline_tests::Fixture;
use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::KeyType;

/// No nudge can fire during a test: the cut moves only by flush or report.
const QUIET_LAG_MS: u64 = 3_600_000;

/// Simulates an owner power loss that keeps only bytes below `synced`: zeroes
/// the rest of the epoch's first WAL file, like dropped dirty pages of a
/// preallocated file. Every test that uses it writes into one file.
fn lose_wal_bytes_above(fixture: &Fixture, owner: usize, epoch: u64, synced: u64) {
    let wal = fixture
        .owner_database_root(owner)
        .join(format!("epoch_{epoch:016x}/wal_0000000000000000"));
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&wal)
        .expect("open owner WAL for the crash image");
    let len = file.metadata().expect("owner WAL metadata").len();
    let start = synced;
    assert!(
        start <= len,
        "synced offset {start} exceeds the WAL file length {len}"
    );
    let zeros = vec![0u8; usize::try_from(len - start).expect("WAL tail fits usize")];
    std::os::unix::fs::FileExt::write_all_at(&file, &zeros, start).expect("zero unsynced WAL tail");
}

fn fixture(owners: usize, durable_cut: DurableCutConfig) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut").unwrap(),
        owners,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| config.durable_cut = durable_cut,
        |_| {},
    )
}

/// `fixture` with 64 KiB fragments in 1 MiB WAL files. A leased frame is at
/// least one 4 KiB block, so with the default 4 KiB fragments every write
/// fills its extent and the extent close requests a sync. Here a frame stays
/// far below a fragment: no close, no new WAL file, so after the first lease
/// only a nudge or an explicit flush syncs the owner.
fn wide_fixture(owners: usize, durable_cut: DurableCutConfig) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut").unwrap(),
        owners,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.durable_cut = durable_cut;
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 1024 * 1024;
        },
        |_| {},
    )
}

fn quiet() -> DurableCutConfig {
    DurableCutConfig {
        lag_ms: QUIET_LAG_MS,
        ..DurableCutConfig::default()
    }
}

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 16].into(),
    }
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<u8> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .unwrap()
        .map(|value| value[0])
}

/// An unsynced DropCells clear must not reach a stored region. The owner
/// persist fails while the snapshot tries to sync the drop floor; the owner
/// then loses the drop bytes. On the defective path the snapshot stores the
/// cleared cells before the sync and the reopen loses a key whose batch is
/// still in the surviving prefix.
#[test]
fn an_unsynced_drop_cells_clear_never_reaches_the_stored_region() {
    let mut fixture = wide_fixture(1, quiet());
    let db = fixture.open();
    let epoch = db.epoch();
    let baseline = db
        .write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    db.core
        .await_copies_durable(baseline)
        .expect("sync the baseline batch");
    let log = fixture.nodes[0].log_for_test(epoch);
    let durable_end = log.durable_progress().synced_end;
    let ks = fixture.shape.iter_ks().next().expect("one keyspace");
    let cell = ks.cell_id(&10u32.to_be_bytes());
    let dropped = db
        .core
        .write_drop_cells(
            fixture.operation(0, 2),
            Mutation::DropCells {
                keyspace: ks.id(),
                first_cell: cell.clone(),
                last_cell: cell,
            },
        )
        .unwrap();
    let drop_end = {
        let address = db
            .core
            .durable_receipt(dropped.sequence)
            .expect("the drop has a receipt")
            .appended()
            .address();
        address.offset + u64::from(address.len)
    };
    assert!(
        drop_end > durable_end,
        "premise: the drop frame is above the synced end"
    );
    log.fail_next_persist();
    // The pass must defer and sync through the drop floor. The injected owner
    // failure turns that sync into an error and leaves the previous region
    // untouched; the defective path stores the cleared cells here.
    let _ = db.core.snapshot_table();
    drop(log);
    super::tests::fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    lose_wal_bytes_above(&fixture, 0, epoch, durable_end);
    fixture.restart_owners().unwrap();
    let mut db = fixture.open();
    assert_eq!(
        value(&mut db, 10),
        Some(1),
        "a lost unsynced drop must not remove a surviving key"
    );
    db.shutdown().unwrap();
}

/// A slow owner during a DropCells snapshot pass defers the pass without
/// stopping the database; the next pass stores once the owner sync completes.
#[test]
fn a_slow_owner_defers_the_drop_snapshot_without_failing_the_database() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut-slow-drop-snapshot").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.durable_cut = quiet();
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 1024 * 1024;
        },
        |_| {},
    );
    let db = fixture.open();
    let epoch = db.epoch();
    let baseline = db
        .write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    db.core
        .await_copies_durable(baseline)
        .expect("sync the baseline batch");
    db.core.flush_index().expect("store the initial region");
    let ks = fixture.shape.iter_ks().next().expect("one keyspace");
    let cell = ks.cell_id(&10u32.to_be_bytes());
    let dropped = db
        .core
        .write_drop_cells(
            fixture.operation(0, 2),
            Mutation::DropCells {
                keyspace: ks.id(),
                first_cell: cell.clone(),
                last_cell: cell,
            },
        )
        .unwrap();
    let drop_end = {
        let address = db
            .core
            .durable_receipt(dropped.sequence)
            .expect("the drop has a receipt")
            .appended()
            .address();
        address.offset + u64::from(address.len)
    };
    let log = fixture.nodes[0].log_for_test(epoch);
    let (entered, resume) = log.pause_persist_covering(drop_end);
    let deferred = db
        .core
        .snapshot_table()
        .expect("a slow owner defers the pass instead of failing");
    assert!(
        !deferred.stored,
        "a timed-out owner sync must not store the pass: {deferred:?}"
    );
    assert_eq!(
        deferred.deferred_sync,
        Some(BatchVersion {
            epoch: dropped.epoch,
            sequence: dropped.sequence.saturating_add(1),
        }),
        "the deferred pass reports the drop floor"
    );
    assert!(
        entered.try_recv().is_ok(),
        "the pass nudged the owner sync into its pause"
    );
    db.core
        .ensure_healthy()
        .expect("the deferred pass leaves the database healthy");
    resume.send(()).expect("release the owner persist");
    let stored = db
        .core
        .snapshot_table()
        .expect("the next pass stores after the owner sync");
    assert!(
        stored.stored,
        "the next pass stores once the floor is durable"
    );
    db.shutdown().unwrap();
}

/// Shutdown without the checkpoint: the tail stays in the owner WALs.
fn crash(db: RemoteDatabase) {
    db.core.test_hooks.lock().skip_shutdown_checkpoint = true;
    db.shutdown().unwrap();
}

fn record_path(fixture: &Fixture) -> PathBuf {
    fixture.temp.path().join("authority").join(RECORD)
}

fn record_entries(fixture: &Fixture) -> Vec<(u64, u64)> {
    let path = record_path(fixture);
    if !path.exists() {
        return Vec::new();
    }
    let value: serde_yaml::Value = read_metadata(&path).expect("read cut record");
    value
        .get("truncations")
        .and_then(serde_yaml::Value::as_sequence)
        .map_or_else(Vec::new, |entries| {
            entries
                .iter()
                .map(|entry| {
                    (
                        entry["epoch"].as_u64().expect("epoch"),
                        entry["next"].as_u64().expect("next"),
                    )
                })
                .collect()
        })
}

fn receipt_range(db: &RemoteDatabase, sequence: u64) -> (u64, u64) {
    let address = db
        .core
        .durable_receipt(sequence)
        .expect("durable receipt")
        .appended()
        .address();
    (address.offset, u64::from(address.len))
}

fn zero_wal_range(fixture: &Fixture, owner: usize, epoch: u64, offset: u64, len: u64) {
    let wal = fixture
        .owner_database_root(owner)
        .join(format!("epoch_{epoch:016x}/wal_0000000000000000"));
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&wal)
        .expect("open owner WAL for the crash image");
    let file_len = file.metadata().expect("owner WAL metadata").len();
    assert!(
        offset + len <= file_len,
        "frame [{offset}, {}) exceeds the WAL file length {file_len}",
        offset + len
    );
    let zeros = vec![0u8; usize::try_from(len).expect("frame fits usize")];
    std::os::unix::fs::FileExt::write_all_at(&file, &zeros, offset).expect("zero WAL frame");
}

fn arm_owner_persist_failure(fixture: &Fixture, owner: usize, epoch: u64) {
    fixture.nodes[owner].log_for_test(epoch).fail_next_persist();
}

fn assert_owner_persist_failure(fixture: &Fixture, owner: usize, epoch: u64) {
    let log = fixture.nodes[owner].log_for_test(epoch);
    // Leased frames enter the log frontier only when the extent is adopted.
    log.self_adopt_live_extent()
        .expect("adopt the unsynced live extent");
    let frontier = log.frontier().expect("live owner frontier").clone();
    let failed = crate::distributed::durability::frontier::flush_all(&[frontier], None)
        .into_synced()
        .is_err();
    assert!(
        failed,
        "the injected owner persist failure must fire before the unsynced frames are lost"
    );
}

fn write_record(fixture: &Fixture, entries: &[(u64, u64)]) {
    let mut document = serde_yaml::Mapping::new();
    document.insert("format".into(), 3u32.into());
    document.insert(
        "database".into(),
        serde_yaml::to_value(fixture.config.storage.database).expect("database value"),
    );
    let truncations = entries
        .iter()
        .map(|&(epoch, next)| {
            let mut entry = serde_yaml::Mapping::new();
            entry.insert("epoch".into(), epoch.into());
            entry.insert("next".into(), next.into());
            serde_yaml::Value::Mapping(entry)
        })
        .collect::<Vec<_>>();
    document.insert("truncations".into(), truncations.into());
    let bytes = crate::distributed::storage::encode_metadata(&serde_yaml::Value::Mapping(document))
        .expect("cut record encode");
    crate::distributed::storage::install_metadata(&fixture.authority(), RECORD, &bytes)
        .expect("install cut record");
}

fn recovered_epoch(stats: &RecoveryStats, epoch: u64) -> RecoveredCut {
    stats
        .recovered_epochs
        .iter()
        .copied()
        .find(|recovered| recovered.epoch == epoch)
        .expect("reported epoch")
}

/// v0 on owner 0 is flushed; v1 on owner `lost` and v2 on the other owner are
/// acknowledged. The crash zeroes owner `lost` above the synced offset.
#[test]
fn lost_owner_tail_stops_at_the_first_missing_batch() {
    for lost in [0usize, 1] {
        let mut fixture = wide_fixture(2, quiet());
        let db = fixture.open();
        let epoch = db.epoch();
        let v0 = db
            .write_batch(fixture.operation(0, 1), vec![put(1, 1)])
            .unwrap();
        assert_eq!(v0.sequence, 0);
        db.core.flush_durable().unwrap();
        db.core.wait_settled().unwrap();
        let synced = fixture.nodes[lost]
            .log_for_test(epoch)
            .durable_progress()
            .synced_end;
        arm_owner_persist_failure(&fixture, lost, epoch);
        let v1 = db
            .write_batch(fixture.operation(lost as u32, 2), vec![put(2, 2)])
            .unwrap();
        assert_eq!(v1.sequence, 1);
        let ahead = db
            .write_batch(fixture.operation((1 - lost) as u32, 3), vec![put(3, 3)])
            .unwrap();
        assert_eq!(ahead.sequence, 2);
        assert_owner_persist_failure(&fixture, lost, epoch);
        super::tests::fail_stop_without_checkpoint(db);
        fixture.stop_owners();
        lose_wal_bytes_above(&fixture, lost, epoch, synced);
        fixture.restart_owners().unwrap();
        let mut db = fixture.open();
        let stats = db.recovery_stats();
        assert_eq!(stats.cut_discarded_batches, 1, "lost={lost}");
        assert_eq!(
            recovered_epoch(&stats, epoch),
            RecoveredCut {
                epoch,
                recovered_end: 1,
                last_persisted_cut: None,
                recovered_below_last: false,
                reason: RecoveryReason::Gap,
            },
            "lost={lost}"
        );
        assert_eq!(record_entries(&fixture), [(epoch, 1)]);
        assert_eq!(
            [1, 2, 3].map(|key| value(&mut db, key)),
            [Some(1), None, None],
            "lost={lost}"
        );
        crash(db);
        let mut db = fixture.open();
        assert_eq!(
            [1, 2, 3].map(|key| value(&mut db, key)),
            [Some(1), None, None],
            "lost={lost}: reopen resurrected the suffix"
        );
        assert_eq!(record_entries(&fixture), [(epoch, 1)]);
        db.shutdown().unwrap();
    }
}

/// Three owners each hold batches; owner 1 loses v1. Both later batches on
/// the other owners are dropped and the one prefix is recorded.
#[test]
fn a_missing_batch_drops_later_batches_on_several_owners() {
    let mut fixture = wide_fixture(3, quiet());
    let db = fixture.open();
    let epoch = db.epoch();
    db.write_batch(fixture.operation(0, 1), vec![put(1, 1)])
        .unwrap();
    db.core.flush_durable().unwrap();
    db.core.wait_settled().unwrap();
    let synced = fixture.nodes[1]
        .log_for_test(epoch)
        .durable_progress()
        .synced_end;
    arm_owner_persist_failure(&fixture, 1, epoch);
    db.write_batch(fixture.operation(1, 2), vec![put(2, 2)])
        .unwrap();
    db.write_batch(fixture.operation(2, 3), vec![put(3, 3)])
        .unwrap();
    db.write_batch(fixture.operation(0, 4), vec![put(4, 4)])
        .unwrap();
    assert_owner_persist_failure(&fixture, 1, epoch);
    super::tests::fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    lose_wal_bytes_above(&fixture, 1, epoch, synced);
    fixture.restart_owners().unwrap();
    let mut db = fixture.open();
    let stats = db.recovery_stats();
    assert_eq!(stats.cut_discarded_batches, 2);
    assert_eq!(
        recovered_epoch(&stats, epoch),
        RecoveredCut {
            epoch,
            recovered_end: 1,
            last_persisted_cut: None,
            recovered_below_last: false,
            reason: RecoveryReason::Gap,
        }
    );
    assert_eq!(record_entries(&fixture), [(epoch, 1)]);
    assert_eq!(
        [1, 2, 3, 4].map(|key| value(&mut db, key)),
        [Some(1), None, None, None]
    );
    db.shutdown().unwrap();
}

/// A damaged frame in the middle of one owner's WAL stops its stream at that
/// frame; a later valid frame on the same owner is not replayed.
#[test]
fn same_owner_middle_frame_gap_stops_at_the_missing_batch() {
    let mut fixture = wide_fixture(1, quiet());
    let db = fixture.open();
    let epoch = db.epoch();
    db.write_batch(fixture.operation(0, 1), vec![put(1, 1)])
        .unwrap();
    db.core.flush_durable().unwrap();
    arm_owner_persist_failure(&fixture, 0, epoch);
    db.write_batch(fixture.operation(0, 2), vec![put(2, 2)])
        .unwrap();
    let damaged = receipt_range(&db, 1);
    let later = db
        .write_batch(fixture.operation(0, 3), vec![put(3, 3)])
        .unwrap();
    assert_eq!(later.sequence, 2);
    assert_owner_persist_failure(&fixture, 0, epoch);
    super::tests::fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    zero_wal_range(&fixture, 0, epoch, damaged.0, damaged.1);
    fixture.restart_owners().unwrap();
    let mut db = fixture.open();
    let stats = db.recovery_stats();
    assert_eq!(
        recovered_epoch(&stats, epoch),
        RecoveredCut {
            epoch,
            recovered_end: 1,
            last_persisted_cut: None,
            recovered_below_last: false,
            reason: RecoveryReason::None,
        }
    );
    assert_eq!(record_entries(&fixture), [(epoch, 1)]);
    assert_eq!(
        [1, 2, 3].map(|key| value(&mut db, key)),
        [Some(1), None, None]
    );
    db.shutdown().unwrap();
}

struct EpochChain {
    fixture: Fixture,
    first: u64,
    second: u64,
    third: u64,
}

/// Three served epochs with recorded ends: epoch 1 kept four batches (or none
/// when `empty_first`), epoch 2 kept two, epoch 3 kept one. The record claims
/// a longer prior epoch-1 end (`claim_first`), the crash image after a prior
/// open whose epoch-1 tail is missing from the WAL.
fn epoch_chain(empty_first: bool, claim_first: u64) -> EpochChain {
    let fixture = wide_fixture(2, quiet());
    let db = fixture.open();
    let first = db.epoch();
    if !empty_first {
        db.write_batch(fixture.operation(0, 1), vec![put(1, 1)])
            .unwrap();
        db.write_batch(fixture.operation(1, 2), vec![put(2, 2)])
            .unwrap();
        db.write_batch(fixture.operation(0, 3), vec![put(3, 3)])
            .unwrap();
        db.write_batch(fixture.operation(1, 4), vec![put(4, 4)])
            .unwrap();
    }
    crash(db);

    let mut db = fixture.open();
    let second = db.epoch();
    assert_eq!(second, first + 1);
    if !empty_first {
        assert_eq!(
            [1, 2, 3, 4].map(|key| value(&mut db, key)),
            [Some(1), Some(2), Some(3), Some(4)],
            "premise: epoch 1 replays fully before epoch 2"
        );
    }
    db.write_batch(fixture.operation(0, 5), vec![put(5, 5)])
        .unwrap();
    db.write_batch(fixture.operation(1, 6), vec![put(6, 6)])
        .unwrap();
    crash(db);

    let mut db = fixture.open();
    let third = db.epoch();
    assert_eq!(third, second + 1);
    assert_eq!(
        [5, 6].map(|key| value(&mut db, key)),
        [Some(5), Some(6)],
        "premise: epoch 2 replays fully before epoch 3"
    );
    db.write_batch(fixture.operation(0, 7), vec![put(7, 7)])
        .unwrap();
    crash(db);
    write_record(&fixture, &[(first, claim_first), (second, 2)]);
    EpochChain {
        fixture,
        first,
        second,
        third,
    }
}

#[test]
fn an_older_epoch_tail_loss_rejects_all_newer_epochs() {
    for (empty_first, claim_first, first_end) in [(false, 6, 4), (true, 4, 0)] {
        let EpochChain {
            fixture,
            first,
            second,
            third,
        } = epoch_chain(empty_first, claim_first);
        let mut db = fixture.open();
        let stats = db.recovery_stats();
        assert_eq!(
            recovered_epoch(&stats, first),
            RecoveredCut {
                epoch: first,
                recovered_end: first_end,
                last_persisted_cut: Some(claim_first),
                recovered_below_last: true,
                reason: RecoveryReason::Gap,
            },
            "empty_first={empty_first}"
        );
        assert_eq!(
            recovered_epoch(&stats, second),
            RecoveredCut {
                epoch: second,
                recovered_end: 0,
                last_persisted_cut: Some(2),
                recovered_below_last: true,
                reason: RecoveryReason::OlderEpoch,
            }
        );
        assert_eq!(
            recovered_epoch(&stats, third),
            RecoveredCut {
                epoch: third,
                recovered_end: 0,
                last_persisted_cut: None,
                recovered_below_last: false,
                reason: RecoveryReason::OlderEpoch,
            }
        );
        assert_eq!(stats.recovered_below_persisted_total, 2);
        assert_eq!(stats.epochs_stopped_by_older_total, 2);
        assert_eq!(
            record_entries(&fixture),
            [(first, first_end), (second, 0), (third, 0)]
        );
        let expected = if empty_first {
            [None, None, None, None, None, None, None]
        } else {
            [Some(1), Some(2), Some(3), Some(4), None, None, None]
        };
        assert_eq!(
            [1, 2, 3, 4, 5, 6, 7].map(|key| value(&mut db, key)),
            expected,
            "empty_first={empty_first}"
        );
        assert!(stats.cut_discarded_batches >= 3);
        db.shutdown().unwrap();
    }
}

#[test]
fn crash_during_recovery_repeats_the_same_prefix() {
    let EpochChain {
        fixture,
        first,
        second,
        third,
    } = epoch_chain(false, 6);
    let root = fixture.temp.path().join("authority");
    assert_eq!(record_entries(&fixture), [(first, 6), (second, 2)]);
    let error = RemoteDatabase::open_inner_local_fixture(
        &root,
        &fixture.shape,
        fixture.config.clone(),
        Some(OpenInterruption::DuringReplay),
    )
    .err()
    .unwrap();
    assert!(error.message().contains("during WAL replay"), "{error}");
    assert_eq!(
        record_entries(&fixture),
        [(first, 6), (second, 2)],
        "a replay interruption writes no record"
    );
    let error = RemoteDatabase::open_inner_local_fixture(
        &root,
        &fixture.shape,
        fixture.config.clone(),
        Some(OpenInterruption::AfterCutRecord),
    )
    .err()
    .unwrap();
    assert!(error.message().contains("after cut record"), "{error}");
    assert_eq!(
        record_entries(&fixture),
        [(first, 4), (second, 0), (third, 0)]
    );
    let mut db = fixture.open();
    let stats = db.recovery_stats();
    assert_eq!(recovered_epoch(&stats, first).reason, RecoveryReason::None);
    assert_eq!(
        [1, 2, 3, 4, 5, 6, 7].map(|key| value(&mut db, key)),
        [Some(1), Some(2), Some(3), Some(4), None, None, None]
    );
    assert_eq!(
        record_entries(&fixture),
        [(first, 4), (second, 0), (third, 0)]
    );
    crash(db);
    let mut db = fixture.open();
    assert_eq!(
        [1, 2, 3, 4, 5, 6, 7].map(|key| value(&mut db, key)),
        [Some(1), Some(2), Some(3), Some(4), None, None, None]
    );
    assert_eq!(
        record_entries(&fixture),
        [(first, 4), (second, 0), (third, 0)]
    );
    db.shutdown().unwrap();
}

#[test]
fn a_range_drop_above_the_first_missing_batch_does_not_apply() {
    let mut fixture = wide_fixture(2, quiet());
    let db = fixture.open();
    let epoch = db.epoch();
    db.write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    db.core.flush_durable().unwrap();
    db.core.wait_settled().unwrap();
    let synced = fixture.nodes[1]
        .log_for_test(epoch)
        .durable_progress()
        .synced_end;
    arm_owner_persist_failure(&fixture, 1, epoch);
    db.write_batch(fixture.operation(1, 2), vec![put(20, 2)])
        .unwrap();
    let ks = fixture.shape.iter_ks().next().expect("one keyspace");
    let keyspace = ks.id();
    let cell = ks.cell_id(&10u32.to_be_bytes());
    let dropped = db
        .core
        .write_drop_cells(
            fixture.operation(0, 3),
            Mutation::DropCells {
                keyspace,
                first_cell: cell.clone(),
                last_cell: cell,
            },
        )
        .unwrap();
    assert_eq!(dropped.sequence, 2);
    assert_owner_persist_failure(&fixture, 1, epoch);
    super::tests::fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    lose_wal_bytes_above(&fixture, 1, epoch, synced);
    fixture.restart_owners().unwrap();
    let mut db = fixture.open();
    let stats = db.recovery_stats();
    assert_eq!(stats.cut_discarded_batches, 1);
    assert_eq!(
        recovered_epoch(&stats, epoch),
        RecoveredCut {
            epoch,
            recovered_end: 1,
            last_persisted_cut: None,
            recovered_below_last: false,
            reason: RecoveryReason::Gap,
        }
    );
    assert_eq!(record_entries(&fixture), [(epoch, 1)]);
    assert_eq!(
        value(&mut db, 10),
        Some(1),
        "the drop above the gap is rejected"
    );
    assert_eq!(value(&mut db, 20), None);
    db.shutdown().unwrap();
}

/// Stores a region, then acknowledges `keys[1]` on owner `lost` and `keys[2]`
/// on the other owner, and loses `lost`'s unsynced bytes with the coordinator.
fn lose_tail_after_a_stored_region(
    fixture: &mut Fixture,
    db: RemoteDatabase,
    lost: usize,
    keys: [u8; 3],
) {
    let epoch = db.epoch();
    let other = (1 - lost) as u32;
    let lost_u32 = lost as u32;
    db.write_batch(
        fixture.operation(0, keys[0].into()),
        vec![put(keys[0].into(), keys[0])],
    )
    .unwrap();
    db.core.flush_durable().unwrap();
    db.core.flush_index().unwrap();
    let synced = fixture.nodes[lost]
        .log_for_test(epoch)
        .durable_progress()
        .synced_end;
    arm_owner_persist_failure(fixture, lost, epoch);
    db.write_batch(
        fixture.operation(lost_u32, keys[1].into()),
        vec![put(keys[1].into(), keys[1])],
    )
    .unwrap();
    db.write_batch(
        fixture.operation(other, keys[2].into()),
        vec![put(keys[2].into(), keys[2])],
    )
    .unwrap();
    assert_owner_persist_failure(fixture, lost, epoch);
    // A pass may defer or fail; it must not store the unsynced rows.
    let _ = db.core.snapshot_table();
    super::tests::fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    lose_wal_bytes_above(fixture, lost, epoch, synced);
    fixture.restart_owners().unwrap();
}

/// A loss before each of two opens, each after a stored region: every open
/// serves one prefix, and no stored head refuses it.
#[test]
fn two_lost_tails_over_two_opens_keep_one_prefix() {
    let mut fixture = wide_fixture(2, quiet());
    let db = fixture.open();
    let first = db.epoch();
    lose_tail_after_a_stored_region(&mut fixture, db, 1, [1, 2, 3]);
    let db = fixture.open();
    let second = db.epoch();
    lose_tail_after_a_stored_region(&mut fixture, db, 0, [4, 5, 6]);
    let expected = [Some(1), None, None, Some(4), None, None];
    let mut db = fixture.open();
    assert_eq!([1, 2, 3, 4, 5, 6].map(|key| value(&mut db, key)), expected);
    assert_eq!(record_entries(&fixture), [(first, 1), (second, 1)]);
    crash(db);
    let mut db = fixture.open();
    assert_eq!([1, 2, 3, 4, 5, 6].map(|key| value(&mut db, key)), expected);
    db.shutdown().unwrap();
}

/// A crash at any step of the open after a lost owner tail keeps the same
/// prefix, also after the new epoch stored its first region.
#[test]
fn a_crash_at_any_open_step_after_a_lost_tail_keeps_the_same_prefix() {
    for interruption in [
        OpenInterruption::AfterReservation,
        OpenInterruption::AfterFences(1),
        OpenInterruption::DuringReplay,
        OpenInterruption::AfterReadSetup,
        OpenInterruption::AfterCutRecord,
        OpenInterruption::AfterServed,
    ] {
        let mut fixture = wide_fixture(2, quiet());
        let db = fixture.open();
        let first = db.epoch();
        lose_tail_after_a_stored_region(&mut fixture, db, 1, [1, 2, 3]);
        let root = fixture.temp.path().join("authority");
        RemoteDatabase::open_inner_local_fixture(
            &root,
            &fixture.shape,
            fixture.config.clone(),
            Some(interruption),
        )
        .err()
        .expect("the injected interruption fails the open");
        let mut db = fixture.open();
        let expected = [Some(1), None, None];
        assert_eq!([1, 2, 3].map(|key| value(&mut db, key)), expected);
        assert_eq!(record_entries(&fixture).first(), Some(&(first, 1)));
        db.core.flush_index().unwrap();
        crash(db);
        let mut db = fixture.open();
        assert_eq!([1, 2, 3].map(|key| value(&mut db, key)), expected);
        db.shutdown().unwrap();
    }
}

#[test]
fn stored_index_above_the_recovered_end_refuses_the_open() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut-stored-head").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.durable_cut = quiet();
            config.index.snapshot_unload_threshold = u64::MAX;
            config.index.snapshot_written_bytes = u64::MAX;
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 1024 * 1024;
        },
        |_| {},
    );
    let db = fixture.open();
    let epoch = db.epoch();
    for key in 0..5u32 {
        db.write_batch(
            fixture.operation(0, u64::from(key) + 1),
            vec![put(key, key as u8 + 1)],
        )
        .unwrap();
    }
    db.core.flush_durable().unwrap();
    db.core.wait_settled().unwrap();
    let stored = db.core.snapshot_table().unwrap();
    assert!(stored.stored, "the snapshot must store: {stored:?}");
    let cut = db.core.table.stored_cut();
    let head = db.core.table.region().lock().stored_head();
    assert!(
        cut < head,
        "premise: a dirty cell holds the region cut {cut:?} below stored_head {head:?}"
    );
    assert_eq!(head, BatchVersion { epoch, sequence: 5 });
    assert!(cut < head);
    write_record(&fixture, &[(epoch, 4)]);
    crash(db);
    let error = match fixture.try_open_with(fixture.config.clone()) {
        Ok(_) => panic!("stored_head above the recovered end must refuse"),
        Err(error) => error,
    };
    assert!(
        error
            .message()
            .contains("stored index may reflect writes above the recovered end"),
        "{error}"
    );
    assert!(
        error
            .message()
            .contains(&format!("stored_head=({}, {})", head.epoch, head.sequence)),
        "{error}"
    );
    assert_eq!(record_entries(&fixture), [(epoch, 4)]);
}

#[test]
fn several_clients_in_sequence_share_the_recovered_prefix() {
    let mut fixture = wide_fixture(2, quiet());
    let first = {
        let db = fixture.open();
        let epoch = db.epoch();
        db.write_batch(fixture.operation(0, 1), vec![put(1, 1)])
            .unwrap();
        db.write_batch(fixture.operation(1, 2), vec![put(2, 2)])
            .unwrap();
        crash(db);
        epoch
    };
    let second = first + 1;
    {
        let mut db = fixture.open();
        assert_eq!(db.epoch(), second);
        assert_eq!(
            [1, 2].map(|key| value(&mut db, key)),
            [Some(1), Some(2)],
            "client 2 sees client 1's prefix"
        );
        db.write_batch(fixture.operation(0, 3), vec![put(3, 3)])
            .unwrap();
        db.write_batch(fixture.operation(1, 4), vec![put(4, 4)])
            .unwrap();
        crash(db);
    }
    let third = second + 1;
    let damaged = {
        let mut db = fixture.open();
        assert_eq!(db.epoch(), third);
        assert_eq!(
            [1, 2, 3, 4].map(|key| value(&mut db, key)),
            [Some(1), Some(2), Some(3), Some(4)],
            "client 3 sees the earlier clients' prefix"
        );
        arm_owner_persist_failure(&fixture, 0, third);
        db.write_batch(fixture.operation(0, 5), vec![put(5, 5)])
            .unwrap();
        db.write_batch(fixture.operation(0, 6), vec![put(6, 6)])
            .unwrap();
        let range = receipt_range(&db, 1);
        assert_owner_persist_failure(&fixture, 0, third);
        super::tests::fail_stop_without_checkpoint(db);
        range
    };
    fixture.stop_owners();
    zero_wal_range(&fixture, 0, third, damaged.0, damaged.1);
    fixture.restart_owners().unwrap();
    let mut db = fixture.open();
    let stats = db.recovery_stats();
    assert_eq!(
        recovered_epoch(&stats, first),
        RecoveredCut {
            epoch: first,
            recovered_end: 2,
            last_persisted_cut: Some(2),
            recovered_below_last: false,
            reason: RecoveryReason::None,
        }
    );
    assert_eq!(
        recovered_epoch(&stats, second),
        RecoveredCut {
            epoch: second,
            recovered_end: 2,
            last_persisted_cut: Some(2),
            recovered_below_last: false,
            reason: RecoveryReason::None,
        }
    );
    assert_eq!(
        recovered_epoch(&stats, third),
        RecoveredCut {
            epoch: third,
            recovered_end: 1,
            last_persisted_cut: None,
            recovered_below_last: false,
            reason: RecoveryReason::None,
        }
    );
    assert_eq!(
        record_entries(&fixture),
        [(first, 2), (second, 2), (third, 1)]
    );
    assert_eq!(
        [1, 2, 3, 4, 5, 6].map(|key| value(&mut db, key)),
        [Some(1), Some(2), Some(3), Some(4), Some(5), None]
    );
    crash(db);
    let mut db = fixture.open();
    assert_eq!(
        [1, 2, 3, 4, 5, 6].map(|key| value(&mut db, key)),
        [Some(1), Some(2), Some(3), Some(4), Some(5), None]
    );
    assert_eq!(
        record_entries(&fixture),
        [(first, 2), (second, 2), (third, 1)]
    );
    db.shutdown().unwrap();
}

#[test]
fn old_cut_formats_are_refused_before_replay() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut-old-format").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
    );
    let authority = fixture.authority();
    let store = |value: serde_yaml::Value| {
        let bytes = crate::distributed::storage::encode_metadata(&value).unwrap();
        crate::distributed::storage::install_metadata(&authority, RECORD, &bytes).unwrap();
    };
    let mut old = serde_yaml::Mapping::new();
    old.insert("format".into(), 2.into());
    old.insert("live".into(), serde_yaml::Value::Null);
    store(serde_yaml::Value::Mapping(old));
    let error = match fixture.try_open_with(fixture.config.clone()) {
        Ok(_) => panic!("format 2 must be refused"),
        Err(error) => error,
    };
    assert!(
        error.message().contains("has format 2")
            && error.message().contains("b3dbcdaf")
            && error
                .message()
                .contains("Load the database again into a new directory"),
        "{error}"
    );
    let mut future = serde_yaml::Mapping::new();
    future.insert("format".into(), 99.into());
    future.insert("shape".into(), "different".into());
    store(serde_yaml::Value::Mapping(future));
    let error = match fixture.try_open_with(fixture.config.clone()) {
        Ok(_) => panic!("format 99 must be refused"),
        Err(error) => error,
    };
    assert!(
        error.message().contains("has unsupported format 99")
            && error.message().contains("requires format 3")
            && !error.message().contains("differs from the authority"),
        "{error}"
    );
}

/// The saved byte counter plus replay at or above the saved published floor
/// must restore the live counter across four reopens. In this quiet fixture no
/// batch publishes between the floor and counter reads, so the overcount bound
/// (the admitted in-flight ring) is zero and every reopen must match exactly.
/// Removing the replay byte addition leaves the counter below the pre-close
/// value and fails the lower bound.
#[test]
fn reopened_byte_counter_restores_the_quiet_counter_across_four_reopens() {
    const PHASE_VALUE: usize = 512;
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut-byte-pair").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.durable_cut = quiet();
            config.index.snapshot_unload_threshold = 0;
            config.index.snapshot_written_bytes = u64::MAX;
            config.index.unload_jitter_pct = 0;
        },
        |_| {},
    );
    let put_value = |key: u32, value: u8| Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; PHASE_VALUE].into(),
    };
    let mut db = fixture.open();
    let mut observed = Vec::new();
    for phase in 0..4u32 {
        let first = db
            .write_batch(
                fixture.operation(0, u64::from(phase) * 2 + 1),
                vec![put_value(phase * 2 + 1, (phase + 1) as u8)],
            )
            .unwrap();
        db.core
            .await_copies_durable(first)
            .expect("sync the first batch");
        db.core.flush_index().expect("store the region pair");
        db.write_batch(
            fixture.operation(0, u64::from(phase) * 2 + 2),
            vec![put_value(phase * 2 + 2, (phase + 11) as u8)],
        )
        .unwrap();
        let before_close = db.core.table.index_value_bytes();
        crash(db);
        db = fixture.open();
        let after = db.core.table.index_value_bytes();
        observed.push((phase, before_close, after));
        assert!(
            after >= before_close,
            "reopen {phase}: replay must restore the saved counter: before={before_close}, after={after}, all={observed:?}"
        );
        assert_eq!(
            after - before_close,
            0,
            "reopen {phase}: quiet overcount bound is zero: before={before_close}, after={after}, all={observed:?}"
        );
    }
    db.shutdown().unwrap();
}

#[test]
fn synchronous_recovery_is_unchanged() {
    let fixture = fixture(2, quiet()).synchronous();
    let db = fixture.open();
    assert_eq!(db.durable_cut_stats(), DurableCutStats::default());
    db.write_batch(fixture.operation(0, 1), vec![put(1, 1)])
        .unwrap();
    db.write_batch(fixture.operation(1, 2), vec![put(2, 2)])
        .unwrap();
    db.core.flush_durable().unwrap();
    db.write_batch(fixture.operation(0, 3), vec![put(3, 3)])
        .unwrap();
    crash(db);
    let mut db = fixture.open();
    let stats = db.recovery_stats();
    assert_eq!(stats.cut_discarded_batches, 0);
    assert!(stats.recovered_epochs.is_empty());
    assert_eq!(
        [1, 2, 3].map(|key| value(&mut db, key)),
        [Some(1), Some(2), Some(3)]
    );
    assert!(!record_path(&fixture).exists());
}

/// Owner 1 never receives a batch and stays idle; owner 0 lags until the actor
/// nudges it. The nudge is the only sync trigger here (Native, frames far
/// below a fragment), so the paused sync proves it, and the cut moves past the
/// idle owner once the sync completes.
///
/// Leased route: the first write of the epoch takes owner 0's first lease,
/// whose WAL file and directory-entry durability step is the same owner
/// persist hook. A warm-up write therefore takes that lease and is itself
/// carried by a nudge before the hook is armed; the measured write then uses
/// the open extent, so the hook can only catch the nudge's sync.
#[test]
fn lagging_owner_is_nudged_and_idle_owner_does_not_pin_the_cut() {
    let fixture = wide_fixture(
        2,
        DurableCutConfig {
            lag_ms: 20,
            ..DurableCutConfig::default()
        },
    );
    let db = fixture.open();
    let cut = db.core.durable_cut.get().unwrap();
    let persisted = cut.persisted_events();
    db.write_batch(fixture.operation(0, 1), vec![put(1, 1)])
        .unwrap();
    // Parallel publication advances the published floor only on tracker
    // passes, and the durable cut is the minimum of that floor and the
    // synced ends: settle so the crossing feeds the cut before the event
    // is observed.
    db.core.wait_settled().unwrap();
    assert_eq!(persisted.recv_timeout(PROGRESS_CAP).unwrap(), 1);
    let warm = db.durable_cut_stats();
    assert_eq!(warm.persisted_next, 1);
    assert!(warm.nudges >= 1);
    let (entered, resume) = fixture.nodes[0]
        .log_for_test(db.epoch())
        .pause_next_persist();
    db.write_batch(fixture.operation(0, 2), vec![put(2, 2)])
        .unwrap();
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(persisted.try_recv().is_err(), "cut moved before the sync");
    assert!(db.durable_cut_stats().nudges > warm.nudges);
    resume.send(()).unwrap();
    // The resumed sync lifts the synced ends; settle so the second
    // batch's floor crossing feeds the cut as well.
    db.core.wait_settled().unwrap();
    assert_eq!(persisted.recv_timeout(PROGRESS_CAP).unwrap(), 2);
    let stats = db.durable_cut_stats();
    assert_eq!(stats.persisted_next, 2);
    assert!(stats.reports > warm.reports);
    db.shutdown().unwrap();
}

/// Native opt-in sharding is preserved by the hybrid. A small L0 entry limit
/// forces promotion without filling the fragment. Both modes reopen through
/// real owners and return the exact values, including after another promotion.
#[test]
fn native_sharding_option_controls_hybrid_promotion_and_reopen() {
    for (threshold, expect_shards) in [(Some(usize::MAX), false), (Some(2048), true)] {
        let fixture = Fixture::new_with_root(
            tempdir::TempDir::new("sharding-option").expect("fixture root"),
            1,
            512,
            KeyShape::new_single(4, 1, KeyType::uniform(1)),
            2,
            |_| {},
            |_| {},
        );
        let native = crate::config::Config {
            frag_size: 65536,
            wal_file_size: 65536,
            l0_max_entries: Some(8),
            snapshot_unload_threshold: 0,
            index_auto_shard_threshold: threshold,
            ..crate::config::Config::default()
        };
        let config = fixture.config.clone().with_native_index(&native);
        let open = || {
            crate::distributed::sui::Db::open_remote_local_fixture(
                &fixture.authority(),
                fixture.shape.clone(),
                config.clone(),
            )
            .expect("open Sui adapter")
        };
        let db = open();
        let ks = db.ks("root");
        let shard_count = |db: &crate::distributed::sui::Db| {
            let count = std::sync::atomic::AtomicUsize::new(0);
            db.remote_for_test()
                .write_core()
                .table
                .large_table()
                .each_entry(|entry| {
                    let levels = entry.levels();
                    if levels.is_sharded() {
                        count.store(levels.shards().len(), std::sync::atomic::Ordering::Relaxed);
                    } else if !expect_shards {
                        assert!(
                            levels.l1().is_some(),
                            "Some(usize::MAX) must retain one promoted L1 blob"
                        );
                    }
                });
            count.load(std::sync::atomic::Ordering::Relaxed)
        };
        let mut first_count = 0;
        for key in 1u32..=200 {
            let mut batch = db.write_batch();
            batch.write(ks, key.to_be_bytes().to_vec(), vec![(key % 251) as u8; 16]);
            batch.commit().expect("write");
            if key % 10 == 0 {
                db.remote_for_test()
                    .write_core()
                    .flush_durable()
                    .expect("certify writes");
                db.remote_for_test()
                    .write_core()
                    .flush_index()
                    .expect("flush index");
            }
            if key == 100 {
                first_count = shard_count(&db);
                if expect_shards {
                    assert!(first_count > 1, "first promotion must produce shards");
                } else {
                    assert_eq!(first_count, 0, "None keeps a single L1");
                }
            }
        }
        let final_count = shard_count(&db);
        if expect_shards {
            assert!(final_count >= first_count, "re-promotion lost shards");
        } else {
            assert_eq!(final_count, 0, "None keeps a single L1");
        }
        for key in 1u32..=200 {
            let actual = db.get(ks, &key.to_be_bytes()).expect("read before reopen");
            assert_eq!(
                actual.as_deref(),
                Some(&[(key % 251) as u8; 16][..]),
                "key {key}"
            );
        }
        db.wait_for_background_threads_to_finish()
            .expect("shutdown");
        let reopened = open();
        let ks = reopened.ks("root");
        assert_eq!(shard_count(&reopened), final_count, "reopen retains levels");
        for key in 1u32..=200 {
            let actual = reopened.get(ks, &key.to_be_bytes()).expect("read");
            assert_eq!(
                actual.as_deref(),
                Some(&[(key % 251) as u8; 16][..]),
                "key {key}"
            );
        }
        reopened
            .wait_for_background_threads_to_finish()
            .expect("shutdown");
    }
}

/// `flush_durable` must not return Ok while an owner has not synced a batch
/// below the flush sequence. The owner persist of the second batch is parked;
/// on the correct path the flush nudge reaches it and the flush stays blocked
/// until the persist resumes.
#[test]
fn flush_waits_for_owner_sync_before_returning() {
    let fixture = wide_fixture(1, quiet());
    let db = fixture.open();
    let epoch = db.epoch();
    db.write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    db.core.flush_durable().expect("warm up the epoch lease");
    let version = db
        .write_batch(fixture.operation(0, 2), vec![put(11, 2)])
        .unwrap();
    let log = fixture.nodes[0].log_for_test(epoch);
    let acknowledged_end = {
        let address = db
            .core
            .durable_receipt(version.sequence)
            .expect("the acknowledged batch has a receipt")
            .appended()
            .address();
        address.offset + u64::from(address.len)
    };
    assert!(
        log.durable_progress().synced_end < acknowledged_end,
        "premise: the second batch is acknowledged and unsynced"
    );
    let (entered, resume) = log.pause_persist_covering(acknowledged_end);
    #[derive(Debug)]
    enum Event {
        Entered,
        Done,
    }
    let (events, progress) = std::sync::mpsc::sync_channel(2);
    let result = std::thread::scope(|scope| {
        let forward = events.clone();
        let entered_thread = scope.spawn(move || {
            if entered.recv_timeout(PROGRESS_CAP).is_ok() {
                let _ = forward.send(Event::Entered);
            }
        });
        let done = events.clone();
        let core = &db.core;
        let flusher = scope.spawn(move || {
            let result = core.flush_durable();
            let _ = done.send(Event::Done);
            result
        });
        let first = progress.recv_timeout(PROGRESS_CAP).unwrap_or_else(|error| {
            panic!(
                "flush or owner sync progress: {error}; stats {:?}",
                db.core.durable_cut_stats()
            )
        });
        assert!(
            matches!(first, Event::Entered),
            "flush returned without requesting the owner sync: {first:?}"
        );
        assert!(
            matches!(
                progress.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ),
            "flush returned Ok while the owner sync was parked"
        );
        resume.send(()).expect("release the owner persist");
        assert!(matches!(
            progress
                .recv_timeout(PROGRESS_CAP)
                .expect("flush completes after the owner sync"),
            Event::Done
        ));
        let result = flusher.join().expect("flush thread");
        entered_thread.join().expect("owner sync forwarder");
        result
    });
    result.expect("flush completes after the owner sync");
    assert!(
        log.durable_progress().synced_end >= acknowledged_end,
        "the owner synced the flushed batch"
    );
    assert!(
        db.durable_cut_stats().persisted_next > version.sequence,
        "the persisted cut covers the flushed batch: {:?}",
        db.durable_cut_stats()
    );
    db.shutdown().unwrap();
}

/// Several owners, one lagging: the flush waits for the lagging owner's sync
/// and does not issue a nudge to an owner whose receipts are already synced.
#[test]
fn flush_nudges_only_the_lagging_owner() {
    let fixture = wide_fixture(2, quiet());
    let db = fixture.open();
    let epoch = db.epoch();
    db.write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    db.write_batch(fixture.operation(1, 1), vec![put(11, 1)])
        .unwrap();
    db.core.flush_durable().expect("warm up both owners");
    let before = [
        db.core.durable_cut_owner_nudges(0),
        db.core.durable_cut_owner_nudges(1),
    ];
    let version = db
        .write_batch(fixture.operation(0, 2), vec![put(12, 2)])
        .unwrap();
    let log = fixture.nodes[0].log_for_test(epoch);
    let acknowledged_end = {
        let address = db
            .core
            .durable_receipt(version.sequence)
            .expect("the acknowledged batch has a receipt")
            .appended()
            .address();
        address.offset + u64::from(address.len)
    };
    assert!(
        log.durable_progress().synced_end < acknowledged_end,
        "premise: the second owner-0 batch is acknowledged and unsynced"
    );
    let (entered, resume) = log.pause_persist_covering(acknowledged_end);
    let result = std::thread::scope(|scope| {
        let core = &db.core;
        let flusher = scope.spawn(move || core.flush_durable());
        entered.recv_timeout(PROGRESS_CAP).unwrap_or_else(|error| {
            panic!(
                "flush did not nudge the lagging owner into its pause: {error}; stats {:?}",
                db.core.durable_cut_stats()
            )
        });
        resume.send(()).expect("release the owner persist");
        flusher.join().expect("flush thread")
    });
    result.expect("flush returns after the lagging owner syncs");
    let after = [
        db.core.durable_cut_owner_nudges(0),
        db.core.durable_cut_owner_nudges(1),
    ];
    assert!(
        after[0] > before[0],
        "the lagging owner was nudged: before={before:?}, after={after:?}"
    );
    assert_eq!(
        after[1], before[1],
        "the already-synced owner was nudged again: before={before:?}, after={after:?}"
    );
    db.shutdown().unwrap();
}

/// A flush waiting for the cut while the database stops must report the stopped
/// error at once, not wait for its configured timeout.
#[test]
fn flush_waiting_when_the_cut_stops_returns_the_stopped_error() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut-stopped-flush").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.durable_cut = quiet();
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 1024 * 1024;
            config.timeout = Duration::from_secs(20);
        },
        |_| {},
    );
    let db = fixture.open();
    let epoch = db.epoch();
    let version = db
        .write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    let log = fixture.nodes[0].log_for_test(epoch);
    let acknowledged_end = {
        let address = db
            .core
            .durable_receipt(version.sequence)
            .expect("receipt")
            .appended()
            .address();
        address.offset + u64::from(address.len)
    };
    let (entered, resume) = log.pause_persist_covering(acknowledged_end);
    let error = std::thread::scope(|scope| {
        let core = &db.core;
        let flusher = scope.spawn(move || core.flush_durable());
        entered
            .recv_timeout(PROGRESS_CAP)
            .expect("flush nudged the owner sync into its pause");
        let cut = core.durable_cut.get().expect("native durable cut");
        cut.stop();
        let result = flusher.join().expect("flush thread");
        resume.send(()).expect("release the owner persist");
        result
    })
    .expect_err("a flush during shutdown must fail");
    assert!(
        error.to_string().contains("durable cut stopped"),
        "expected the stopped error, not a timeout: {error}"
    );
    assert!(!error.is_durable_cut_failed());
    db.shutdown().unwrap();
}

/// A wedged owner persist bounds `flush_durable` by the configured timeout and
/// returns the retryable `TimedOut` kind, not a terminal cut failure.
#[test]
fn flush_times_out_with_a_wedged_owner() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut-wedged-flush").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            config.durable_cut = quiet();
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 1024 * 1024;
            config.timeout = Duration::from_secs(20);
        },
        |_| {},
    );
    let db = fixture.open();
    let epoch = db.epoch();
    db.write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    db.core.flush_durable().expect("warm up the epoch lease");
    let version = db
        .write_batch(fixture.operation(0, 2), vec![put(11, 2)])
        .unwrap();
    let log = fixture.nodes[0].log_for_test(epoch);
    let acknowledged_end = {
        let address = db
            .core
            .durable_receipt(version.sequence)
            .expect("receipt")
            .appended()
            .address();
        address.offset + u64::from(address.len)
    };
    let (entered, resume) = log.pause_persist_covering(acknowledged_end);
    let error = std::thread::scope(|scope| {
        let core = &db.core;
        let flusher = scope.spawn(move || core.flush_durable());
        entered.recv_timeout(PROGRESS_CAP).unwrap_or_else(|error| {
            panic!(
                "flush nudged the owner sync into its pause: {error}; stats {:?}",
                db.core.durable_cut_stats()
            )
        });
        let result = flusher.join().expect("flush thread");
        resume.send(()).expect("release the owner persist");
        result
    })
    .expect_err("a wedged owner must time the flush out");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a timeout is the retryable kind, not a terminal failure: {error}"
    );
    assert!(
        !error.is_durable_cut_failed(),
        "a wedged owner is not a terminal owner failure: {error}"
    );
    db.shutdown().unwrap();
}

/// A terminal owner persistence failure wakes and fails the flush with the
/// typed durable-cut failure, not a timeout.
#[test]
fn flush_reports_a_terminal_owner_failure() {
    let mut fixture = wide_fixture(1, quiet());
    let db = fixture.open();
    let epoch = db.epoch();
    db.write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    db.core.flush_durable().expect("warm up the epoch lease");
    db.write_batch(fixture.operation(0, 2), vec![put(11, 2)])
        .unwrap();
    let log = fixture.nodes[0].log_for_test(epoch);
    log.fail_next_persist();
    let error = db
        .core
        .flush_durable()
        .expect_err("a failed owner persist must fail the flush");
    assert!(
        error.is_durable_cut_failed(),
        "expected the typed durable-cut failure: {error}"
    );
    super::tests::fail_stop_without_checkpoint(db);
    fixture.stop_owners();
}

/// A snapshot stored after a flush must never name a batch the owner has not
/// synced. With the owner persist withheld, the correct path makes the flush
/// wait; the defective path returns Ok and lets the snapshot name the unsynced
/// batch. The owner then loses its unsynced bytes, and the reopen must recover
/// the exact synced prefix with no index entry pointing into missing data.
#[test]
fn stored_snapshot_never_names_owner_bytes_unsynced_at_flush() {
    let mut fixture = wide_fixture(1, quiet());
    let db = fixture.open();
    let epoch = db.epoch();
    db.write_batch(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    db.core.flush_durable().expect("warm up the epoch lease");
    let version = db
        .write_batch(fixture.operation(0, 2), vec![put(11, 2)])
        .unwrap();
    let log = fixture.nodes[0].log_for_test(epoch);
    let acknowledged_end = {
        let address = db
            .core
            .durable_receipt(version.sequence)
            .expect("the acknowledged batch has a receipt")
            .appended()
            .address();
        address.offset + u64::from(address.len)
    };
    assert!(
        log.durable_progress().synced_end < acknowledged_end,
        "premise: the second batch is acknowledged and unsynced"
    );
    let (entered, resume) = log.pause_persist_covering(acknowledged_end);
    #[derive(Debug)]
    enum Event {
        Entered,
        Done,
    }
    let (events, progress) = std::sync::mpsc::sync_channel(2);
    let result = std::thread::scope(|scope| {
        let forward = events.clone();
        let entered_thread = scope.spawn(move || {
            if entered.recv_timeout(PROGRESS_CAP).is_ok() {
                let _ = forward.send(Event::Entered);
            }
        });
        let done = events.clone();
        let core = &db.core;
        let flusher = scope.spawn(move || {
            let result = core.flush_durable();
            let _ = done.send(Event::Done);
            result
        });
        let first = progress.recv_timeout(PROGRESS_CAP).unwrap_or_else(|error| {
            panic!(
                "flush or owner sync progress: {error}; stats {:?}",
                db.core.durable_cut_stats()
            )
        });
        match first {
            Event::Entered => {
                assert!(
                    matches!(
                        progress.try_recv(),
                        Err(std::sync::mpsc::TryRecvError::Empty)
                    ),
                    "flush returned Ok while the owner sync was parked"
                );
                resume.send(()).expect("release the owner persist");
                assert!(matches!(
                    progress
                        .recv_timeout(PROGRESS_CAP)
                        .expect("flush completes after the owner sync"),
                    Event::Done
                ));
            }
            Event::Done => {
                // Defective path: the flush returned without requesting the
                // owner sync. Drop the resume sender so a later persist at the
                // still-armed pause cannot block shutdown.
                drop(resume);
            }
        }
        let result = flusher.join().expect("flush thread");
        entered_thread.join().expect("owner sync forwarder");
        result
    });
    result.unwrap_or_else(|error| {
        panic!(
            "flush returns: {error}; stats {:?}",
            db.core.durable_cut_stats()
        )
    });
    let stored = db.core.flush_index().expect("store the control region");
    assert!(
        stored.stored,
        "the durable cut advanced so the snapshot stores a region"
    );
    // A tail batch above the stored snapshot stays unsynced.
    let tail = db
        .write_batch(fixture.operation(0, 3), vec![put(12, 3)])
        .unwrap();
    let durable_end = log.durable_progress().synced_end;
    let tail_end = {
        let address = db
            .core
            .durable_receipt(tail.sequence)
            .expect("the tail has a receipt")
            .appended()
            .address();
        address.offset + u64::from(address.len)
    };
    assert!(
        durable_end < tail_end,
        "premise: the tail is above the owner synced end: synced={durable_end}, tail={tail_end}"
    );
    // Fail the owner's next persist so shutdown cannot sync the tail, then
    // model a power loss that keeps only bytes below its synced end.
    log.fail_next_persist();
    drop(log);
    super::tests::fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    lose_wal_bytes_above(&fixture, 0, epoch, durable_end);
    fixture.restart_owners().unwrap();
    let mut db = fixture.open();
    for (key, expected) in [(10u32, Some(1)), (11, Some(2)), (12, None)] {
        let actual = db
            .get(KeySpace(0), &key.to_be_bytes())
            .unwrap_or_else(|error| panic!("key {key}: read after recovery failed: {error}"))
            .map(|value| value[0]);
        assert_eq!(
            actual, expected,
            "key {key}: recovery must keep only the flushed prefix"
        );
    }
    db.shutdown().unwrap();
}

fn wait_frames_written(db: &RemoteDatabase, owner: usize, before: u64, frames: u64) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if db.core.clients[owner]
            .client
            .lock()
            .leased_test_reaped_writes()
            >= before + frames
        {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::yield_now();
    }
}

/// A confirmed frame above a held front frame must not survive a crash that
/// loses the front frame: recovery keeps the contiguous valid prefix only.
#[test]
fn confirmed_frame_above_a_missing_held_frame_is_not_recovered() {
    let mut fixture = wide_fixture(2, quiet());
    fixture.config.frame_packing = Some(FramePacking::Off);
    let mut db = fixture.open();
    let epoch = db.epoch();
    let reaped = {
        let mut client = db.core.clients[0].client.lock();
        client.leased_test_hold_completions(&[1]);
        client.leased_test_reaped_writes()
    };
    db.submit(fixture.operation(0, 1), vec![put(10, 1)])
        .unwrap();
    assert!(
        wait_frames_written(&db, 0, reaped, 1),
        "the held front frame must reach the owner WAL"
    );
    let (extent_start, cursor, written, _adopted) = db.core.clients[0]
        .client
        .lock()
        .leased_test_extent_ends()
        .expect("a live extent after the held frame");
    assert_eq!(
        written, extent_start,
        "the held frame is the first written frame in its extent"
    );
    let frame_offset = extent_start % fixture.config.storage.wal_file_bytes;
    let frame_len = cursor - extent_start;
    db.submit(fixture.operation(0, 2), vec![put(11, 2)])
        .unwrap();
    db.submit(fixture.operation(1, 3), vec![put(20, 3)])
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while value(&mut db, 11) != Some(2) || value(&mut db, 20) != Some(3) {
        assert!(
            std::time::Instant::now() < deadline,
            "later confirmed writes did not become readable"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        value(&mut db, 10),
        None,
        "the held front frame is not confirmed"
    );
    super::tests::fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    let wal = fixture
        .owner_database_root(0)
        .join(format!("epoch_{epoch:016x}/wal_0000000000000000"));
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&wal)
        .expect("open owner WAL for the crash image");
    let zeros = vec![0u8; usize::try_from(frame_len).expect("frame fits usize")];
    std::os::unix::fs::FileExt::write_all_at(&file, &zeros, frame_offset)
        .expect("zero the held front frame");
    fixture.restart_owners().unwrap();
    let mut db = fixture.open();
    for key in [10u32, 11, 20] {
        assert_eq!(
            value(&mut db, key),
            None,
            "key {key}: recovery must stop at the missing held frame"
        );
    }
    db.shutdown().unwrap();
}
