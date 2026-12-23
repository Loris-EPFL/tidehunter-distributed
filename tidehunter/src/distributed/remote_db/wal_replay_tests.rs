//! WAL-position checkpoint regressions over real owner files.
use super::pipeline_tests::Fixture;
use super::tests::{checkpoint_put, fail_stop_without_checkpoint};
use super::write_core::write::owner_pin::on_owner;
use super::*;
use std::fs;

#[test]
fn removed_mode_keys_fail_config_parse() {
    let fixture = Fixture::new();
    let document = serde_json::to_value(&fixture.config).unwrap();
    for key in ["history_persistence", "checkpoint_mode"] {
        assert!(document.get(key).is_none());
        let mut legacy = document.clone();
        legacy
            .as_object_mut()
            .unwrap()
            .insert(key.into(), "on_disk".into());
        let error = serde_json::from_value::<RemoteDatabaseConfig>(legacy)
            .unwrap_err()
            .to_string();
        assert!(error.contains("unknown field"), "{key}: {error}");
    }
}

#[test]
fn wal_replay_checkpointed_dataset_owner_restart_reads_all_keys() {
    // Leased extents hold many frames only with room: at the default 4 KiB
    // fragment and 8 KiB file every write would lease a fresh extent and every
    // second write would roll a WAL file.
    let mut fixture = Fixture::new_with_config(
        8192,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        2,
        |config| {
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 1024 * 1024;
        },
    );
    fixture.config.read_cache_bytes = 0;
    let db = fixture.open();
    let epoch = db.epoch();
    for id in 0..5000u32 {
        on_owner(0, || db.write_batch(vec![checkpoint_put(id, id as u8)])).unwrap();
        if id == 2499 {
            db.flush_index().unwrap();
            // The position proof persists the owner root at this fragment.
            // Thus the restart window no longer starts at WAL offset zero: the
            // stored region row of this stream is the owner's tail, a byte start
            // above zero.
            let fronts = db.core.table.stored_fronts();
            let front = fronts
                .iter()
                .find(|front| front.partition == 0 && front.generation == epoch)
                .expect("the stored region names the serving generation");
            assert!(
                front.replay_from > 0,
                "the stored replay start of (0, {epoch}) is {}",
                front.replay_from
            );
        }
    }
    db.shutdown().unwrap();
    drop(db);
    fixture.stop_owners();
    fixture.restart_owners().unwrap();
    let mut reopened = fixture.open();
    for id in [0u32, 1, 899, 2499, 2500, 4095, 4096, 4999] {
        assert_eq!(
            reopened
                .get(KeySpace(0), &id.to_be_bytes())
                .unwrap()
                .unwrap()
                .as_ref(),
            &[id as u8; 32]
        );
    }
    reopened.shutdown().unwrap();
}

#[test]
fn wal_replay_reopen_fails_when_owner_wal_ends_below_checkpoint_position() {
    let mut fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 7)])).unwrap();
    db.flush_index().unwrap();
    let position = db
        .core
        .with_publisher(|state| state.positions[&(0, 1)].clone())
        .unwrap();
    assert!(position.durable_end > 0);
    fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    let file = fixture
        .owner_database_root(0)
        .join("epoch_0000000000000001/wal_0000000000000000");
    fs::OpenOptions::new()
        .write(true)
        .open(file)
        .unwrap()
        .set_len(0)
        .unwrap();
    // The owner must fail before serving: the leased target binding detects
    // the truncated backing file before the WAL scan reaches its end.
    let error = fixture.restart_owners().err().unwrap();
    assert!(
        error
            .to_string()
            .contains("WAL backing file identity, size or allocation changed"),
        "{error}"
    );
}

#[test]
fn wal_replay_reopen_fails_when_owner_wal_is_short_below_its_durable_end() {
    let mut fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 7)])).unwrap();
    db.flush_index().unwrap();
    let position = db
        .core
        .with_publisher(|state| state.positions[&(0, 1)].clone())
        .unwrap();
    let end = position.durable_end;
    assert!(end > 1, "the durable end must cover the batch");
    fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    let file = fixture
        .owner_database_root(0)
        .join("epoch_0000000000000001/wal_0000000000000000");
    fs::OpenOptions::new()
        .write(true)
        .open(file)
        .unwrap()
        .set_len(end - 1)
        .unwrap();
    // A nonzero truncation below the durable root must name the same cause
    // before the scan reads a frame the root says exists.
    let error = fixture.restart_owners().err().unwrap();
    assert!(
        error
            .to_string()
            .contains("WAL backing file identity, size or allocation changed"),
        "{error}"
    );
}

/// Makes `to` the files of `from`: a file keeps the inode of its namesake in
/// `to`, and what `from` lacks is removed.
fn mirror(from: &std::path::Path, to: &std::path::Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(to).unwrap().map(Result::unwrap) {
        if fs::symlink_metadata(from.join(entry.file_name())).is_err() {
            if entry.file_type().unwrap().is_dir() {
                fs::remove_dir_all(entry.path()).unwrap();
            } else {
                fs::remove_file(entry.path()).unwrap();
            }
        }
    }
    for entry in fs::read_dir(from).unwrap().map(Result::unwrap) {
        let (source, target) = (entry.path(), to.join(entry.file_name()));
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            mirror(&source, &target);
        } else if kind.is_symlink() {
            let _ = fs::remove_file(&target);
            std::os::unix::fs::symlink(fs::read_link(&source).unwrap(), &target).unwrap();
        } else {
            super::crash_image::copy_file(&source, &target);
        }
    }
}

#[test]
fn wal_replay_reopen_fails_when_owner_log_ends_below_the_stored_front() {
    // The stored front moves in coarse steps: with these sizes and this many
    // batches it passes the older end, as in
    // `wal_replay_checkpointed_dataset_owner_restart_reads_all_keys`.
    let mut fixture = Fixture::new_with_config(
        8192,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        2,
        |config| {
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 1024 * 1024;
        },
    );
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 7)])).unwrap();
    // A store names no front above the owner's proven durable end, so each
    // flush follows a certification of the writes before it.
    db.core.flush_durable().unwrap();
    db.flush_index().unwrap();
    let older_end = db
        .core
        .with_publisher(|state| state.positions[&(0, 1)].durable_end)
        .unwrap();
    let root = fixture.owner_database_root(0).to_path_buf();
    let older = tempdir::TempDir::new("older-owner-root").unwrap();
    mirror(&root, older.path());
    for id in 2..2500u32 {
        on_owner(0, || db.write_batch(vec![checkpoint_put(id, 8)])).unwrap();
    }
    db.core.flush_durable().unwrap();
    db.flush_index().unwrap();
    let front = db
        .core
        .table
        .stored_fronts()
        .iter()
        .find(|front| front.partition == 0 && front.generation == 1)
        .map(|front| front.replay_from)
        .unwrap();
    assert!(front > older_end, "front {front}, older end {older_end}");
    fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    // The owner comes back without the later batches, which the stored front
    // covers.
    mirror(older.path(), &root);
    fixture.restart_owners().unwrap();
    // The fence scan starts at the stored front, past the stream's end.
    let error = fixture.try_open_with(fixture.config.clone()).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("replay position is not a frame boundary"),
        "{error}"
    );
}

#[test]
fn empty_unallocated_successor_wal_file_reopens() {
    let mut fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 7)])).unwrap();
    db.flush_index().unwrap();
    let position = db
        .core
        .with_publisher(|state| state.positions[&(0, 1)].clone())
        .unwrap();
    assert!(position.durable_end > 0);
    fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    let epoch = fixture
        .owner_database_root(0)
        .join("epoch_0000000000000001");
    let mut last = None;
    for entry in fs::read_dir(&epoch).unwrap() {
        let path = entry.unwrap().path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if let Some(index) = name
            .strip_prefix("wal_")
            .and_then(|index| u64::from_str_radix(index, 16).ok())
        {
            last = last.max(Some(index));
        }
    }
    let successor = epoch.join(format!("wal_{:016x}", last.expect("a WAL file") + 1));
    // `ensure_external_file` creates the successor at length 0 before
    // `ExternalPreparation::prepare` grows it. A crash or ENOSPC between the
    // two must leave an owner that still opens; the empty file lies above the
    // durable end, so it is a normal unallocated successor, not truncated data.
    fs::File::create(&successor).unwrap();
    assert_eq!(fs::metadata(&successor).unwrap().len(), 0);
    fixture.restart_owners().unwrap();
    let db = fixture.open();
    db.shutdown().unwrap();
}

/// The scan half of the test above: the WAL file keeps its identity, size
/// and allocation (so the leased target binding accepts it), but its frames
/// below the stored front are gone, as after dropped pages on a preallocated
/// file. The fence scan finds no frame where the coordinator saw one end, so
/// the open fails and no SEAL cuts the stream.
#[test]
fn wal_replay_reopen_fails_when_owner_wal_content_ends_below_checkpoint_position() {
    let mut fixture = Fixture::new();
    // The checkpoint covers a batch only when the cell's blob holds it. Pass 1
    // flushes a dirty cell only when it is stale by this threshold, so flush
    // every dirty cell at the checkpoint.
    fixture.config.index.snapshot_unload_threshold = 0;
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 7)])).unwrap();
    // A native-tier checkpoint never forces an owner sync and `flush_index`
    // stores at `min(durable, applied, held)`. Make the batch durable first:
    // the checkpoint then stores the position root that the zero-filled WAL is
    // checked against.
    db.core.flush_durable().unwrap();
    db.flush_index().unwrap();
    let position = db
        .core
        .with_publisher(|state| state.positions[&(0, 1)].clone())
        .unwrap();
    assert!(position.durable_end > 0);
    fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    let file = fs::OpenOptions::new()
        .write(true)
        .open(
            fixture
                .owner_database_root(0)
                .join("epoch_0000000000000001/wal_0000000000000000"),
        )
        .unwrap();
    let len = file.metadata().unwrap().len();
    std::os::unix::fs::FileExt::write_all_at(&file, &vec![0; len as usize], 0).unwrap();
    drop(file);
    fixture.restart_owners().unwrap();
    let error = fixture.try_open_with(fixture.config.clone()).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("replay position is not a frame boundary"),
        "{error}"
    );
}

#[test]
fn wal_replay_reopens_with_a_pending_budget_below_one_group_per_owner() {
    let mut fixture = Fixture::new();
    let db = fixture.open();
    for id in 0..16u32 {
        db.write_batch(vec![checkpoint_put(id, id as u8)])
            .expect("write");
    }
    db.shutdown().expect("shutdown");
    drop(db);
    fixture.config.max_pending_bytes =
        fixture.config.storage.group_limits.max_encoded_bytes * fixture.config.endpoints.len() - 1;
    let mut reopened = fixture.open();
    for id in 0..16u32 {
        assert_eq!(
            reopened
                .get(KeySpace(0), &id.to_be_bytes())
                .expect("read")
                .as_deref(),
            Some([id as u8; 32].as_slice())
        );
    }
    reopened.shutdown().expect("shutdown");
}

#[test]
fn wal_replay_second_crash_repeats_suffix_before_committing_completion() {
    let mut fixture = Fixture::new();
    // The checkpoint covers a batch only when the cell's blob holds it. Pass 1
    // flushes a dirty cell only when it is stale by this threshold, so flush
    // every dirty cell at the checkpoint.
    fixture.config.index.snapshot_unload_threshold = 0;
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 1)])).unwrap();
    // A native-tier checkpoint never forces an owner sync (A25; see
    // `tests::native_checkpoint_commits_no_image_while_an_owner_sync_is_stalled`)
    // and `flush_index` stores at `min(durable, applied, held)`. This fixture is
    // the native tier and its durable-cut record lags, so without this wait the
    // pass stores no region and the restart replays the whole WAL instead of the
    // suffix. Make the batch durable first: the checkpoint then covers it.
    db.core.flush_durable().unwrap();
    db.flush_index().unwrap();
    for n in 2..5 {
        on_owner(0, || db.write_batch(vec![checkpoint_put(1, n as u8)])).unwrap();
    }
    fail_stop_without_checkpoint(db);
    let error = RemoteDatabase::open_inner_local_fixture(
        &fixture.temp.path().join("authority"),
        &fixture.shape,
        fixture.config.clone(),
        Some(OpenInterruption::DuringReplay),
    )
    .err()
    .unwrap();
    assert!(
        error
            .to_string()
            .contains("injected interruption during WAL replay")
    );
    let mut reopened = fixture.open();
    assert_eq!(reopened.recovery_stats().tail_batches, 3);
    assert_eq!(
        reopened
            .get(KeySpace(0), &1u32.to_be_bytes())
            .unwrap()
            .unwrap()
            .as_ref(),
        &[4; 32]
    );
}

#[test]
fn wal_replay_reopen_fails_when_a_record_below_the_stored_synced_end_is_damaged() {
    // The damaged frame starts above the stored replay front, so only the
    // region's synced end, sent with the fence, tells the restarted owner that
    // the stream reached past it. Without that end the scan would cut there and
    // the open would lose an acknowledged durable batch.
    use std::os::unix::fs::FileExt;
    let mut fixture = Fixture::new();
    fixture.config.index.snapshot_unload_threshold = 0;
    let db = fixture.open();
    let first = on_owner(0, || db.write_batch(vec![checkpoint_put(1, 1)])).unwrap();
    db.core.flush_durable().unwrap();
    // Hold the index below the second batch: the store then names a front that
    // replay still needs, while the owner's durable end passes it.
    let mut above_first = first;
    above_first.sequence += 1;
    let latch = db.core.table.pin_cut(above_first);
    for value in [2, 3] {
        on_owner(0, || db.write_batch(vec![checkpoint_put(1, value)])).unwrap();
        db.core.flush_durable().unwrap();
    }
    db.flush_index().unwrap();
    let front = *db
        .core
        .table
        .stored_fronts()
        .iter()
        .find(|front| front.partition == 0 && front.generation == 1)
        .unwrap();
    let last_start = {
        let log = fixture.nodes[0].log_for_test(1);
        let end = log.appended_frontier();
        let max_frame = fixture.config.storage.group_limits.max_encoded_bytes as u64 + 4096;
        (0..=max_frame.div_ceil(8))
            .map(|step| (end & !7).saturating_sub(step * 8))
            .find(|&offset| {
                log.decode_group_at(offset)
                    .is_ok_and(|decoded| decoded.frame_end == end)
            })
            .unwrap()
    };
    assert!(
        front.replay_from < last_start && last_start < front.synced_end,
        "premise: the last frame at {last_start} is between {front:?}"
    );
    drop(latch);
    fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    // Damage the last frame's payload; its header stays valid.
    let wal_file_bytes = fixture.config.storage.wal_file_bytes;
    let offset = last_start + 16;
    fs::OpenOptions::new()
        .write(true)
        .open(fixture.owner_database_root(0).join(format!(
            "epoch_0000000000000001/wal_{:016x}",
            offset / wal_file_bytes
        )))
        .unwrap()
        .write_all_at(&[0xa5; 8], offset % wal_file_bytes)
        .unwrap();
    fixture.restart_owners().unwrap();
    let error = fixture.try_open_with(fixture.config.clone()).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("replay position is not a frame boundary"),
        "{error}"
    );
}

#[test]
fn wal_replay_durable_owner_loss_above_the_stored_front_recovers_the_prefix() {
    // A frame made durable after the last stored front and then damaged ends
    // the stream there, as a bad record ends single-node replay. A loss below
    // the front fails the open
    // (`wal_replay_reopen_fails_when_owner_wal_content_ends_below_checkpoint_position`).
    //
    // The checkpoint covers batch 1 only when the cell's blob holds it, and the
    // cell flushes only when it is stale by the threshold.
    use std::os::unix::fs::FileExt;
    let mut fixture = Fixture::new();
    fixture.config.index.snapshot_unload_threshold = 0;
    let db = fixture.open();
    let first = on_owner(0, || db.write_batch(vec![checkpoint_put(1, 1)])).unwrap();
    // A native-tier checkpoint never forces an owner sync (A25; see
    // `tests::native_checkpoint_commits_no_image_while_an_owner_sync_is_stalled`)
    // and `flush_index` stores at `min(durable, applied, held)`. Make the batch
    // durable first: the checkpoint then covers it.
    db.core.flush_durable().unwrap();
    db.flush_index().unwrap();
    let stored = db.core.table.stored_cut();
    assert!(
        stored.sequence > first.sequence,
        "the stored cut {stored:?} must be above the checkpointed batch {first:?}"
    );
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 2)])).unwrap();
    // Make the later frame durable too.
    db.core.flush_durable().unwrap();
    // Target the second frame's real start, not the first frame's end: under
    // packing the next frame starts at the next page boundary after a skip
    // marker, while frame_end sits in the zero padding.
    let second_start = {
        let log = fixture.nodes[0].log_for_test(1);
        let second_end = log.appended_frontier();
        let max_frame = fixture.config.storage.group_limits.max_encoded_bytes as u64 + 4096;
        let aligned = second_end & !7;
        (0..=max_frame.div_ceil(8))
            .map(|step| aligned.saturating_sub(step * 8))
            .find(|&offset| {
                log.decode_group_at(offset)
                    .is_ok_and(|decoded| decoded.frame_end == second_end)
            })
            .unwrap_or_else(|| panic!("the durable frame ending at {second_end} has no header"))
    };
    fail_stop_without_checkpoint(db);
    fixture.stop_owners();
    // Lost page-cache bytes leave an allocated frame whose header is zero.
    let wal_file_bytes = fixture.config.storage.wal_file_bytes;
    let path = fixture.owner_database_root(0).join(format!(
        "epoch_0000000000000001/wal_{:016x}",
        second_start / wal_file_bytes
    ));
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(&[0; 8], second_start % wal_file_bytes)
        .unwrap();
    file.sync_all().unwrap();
    drop(file);
    fixture.restart_owners().unwrap();
    let mut reopened = fixture.open();
    let value = reopened.get(KeySpace(0), &1u32.to_be_bytes()).unwrap();
    assert_eq!(value.unwrap().as_ref(), &[1; 32]);
}

#[test]
fn a_corrupted_durable_value_is_refused_and_counted() {
    // End-to-end integrity: the index stores each member's payload CRC, so a
    // corrupted value on the owner is refused instead of served, and the
    // refusal is counted in the operator-visible `value_decode_failures`.
    let mut fixture = Fixture::new_with_config(
        8192,
        KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1)),
        2,
        |config| {
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 1024 * 1024;
            // The read must reach the owner, not the coordinator cache.
            config.read_cache_bytes = 0;
        },
    );
    let mut db = fixture.open();
    on_owner(0, || {
        db.write_batch(vec![checkpoint_put(7, 0xAB), checkpoint_put(8, 0xCD)])
    })
    .unwrap();
    db.core.flush_durable().unwrap();
    // Key 7's value is `[0xAB; 32]`; flip one of its durable bytes in the
    // owner's WAL. The owner serves member bytes from the file, so the next
    // read sees the damage while key 8's frame stays intact.
    let root = fixture.owner_database_root(0).to_path_buf();
    let marker = [0xABu8; 32];
    let mut flipped = false;
    for entry in std::fs::read_dir(root.join("epoch_0000000000000001")).unwrap() {
        let path = entry.unwrap().path();
        // The same value bytes can also sit in a control or metadata file;
        // flipping them there would fail the read for an unrelated reason, so
        // only the owner's `wal_` files are candidates.
        if !path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("wal_"))
        {
            continue;
        }
        let bytes = std::fs::read(&path).unwrap();
        if let Some(offset) = bytes
            .windows(marker.len())
            .position(|window| window == marker)
        {
            let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            std::os::unix::fs::FileExt::write_all_at(&file, &[0xAA], offset as u64).unwrap();
            file.sync_all().unwrap();
            flipped = true;
            break;
        }
    }
    assert!(flipped, "the written value must be in the owner WAL");
    let error = db
        .get(KeySpace(0), &7u32.to_be_bytes())
        .expect_err("a corrupted durable value must be refused");
    assert!(
        error.to_string().contains("member payload CRC mismatch"),
        "unexpected error: {error}"
    );
    assert_eq!(
        db.reader.decode_failure_count(),
        1,
        "the CRC refusal is counted once"
    );
    assert_eq!(
        db.get(KeySpace(0), &8u32.to_be_bytes())
            .unwrap()
            .unwrap()
            .as_ref(),
        &[0xCD; 32],
        "an untouched frame still reads"
    );
    drop(db);
    fixture.stop_owners();
}
