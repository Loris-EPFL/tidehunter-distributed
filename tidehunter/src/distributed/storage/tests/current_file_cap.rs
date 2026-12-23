//! Cap on the unretired current-generation files of one owner.
use super::*;
use crate::distributed::durability::DurabilityConfig;
use crate::distributed::nvmeof::CurrentFileCapExhausted;
use crate::wal::position::WalFileId;

const FILE_BYTES: u64 = 4096;
/// Unretired file cap of the fixtures.
const CAP: u64 = 8;

fn cap_fixture() -> (tempdir::TempDir, PartitionConfig, PartitionLog) {
    let temp = tempdir::TempDir::new("current-file-cap").unwrap();
    let mut config = live_config();
    config.fragment_bytes = FILE_BYTES;
    config.wal_file_bytes = FILE_BYTES;
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    log.set_file_cap_for_test(CAP);
    (temp, config, log)
}

fn set_position(log: &PartitionLog, file_index: u64) {
    let state = log.state.lock();
    state
        .writer
        .as_ref()
        .expect("live writer")
        .set_position_for_test(file_index * FILE_BYTES);
}

fn set_namespace_synced(log: &PartitionLog, file_index: u64) {
    log.state.lock().namespace_synced_file = Some(WalFileId::from_u64(file_index));
}

/// Create files `1..=file_index` through the mapper, then place the allocator
/// at the start of `file_index` with the previous file witnessed.
fn advance_to_file(log: &PartitionLog, file_index: u64) {
    let preparer = {
        let state = log.state.lock();
        state
            .writer
            .as_ref()
            .expect("live writer")
            .external_file_preparer()
    };
    for file in 1..=file_index {
        preparer
            .ensure(WalFileId::from_u64(file))
            .unwrap_or_else(|error| panic!("prepare file {file}: {error}"));
    }
    set_position(log, file_index);
    set_namespace_synced(log, file_index - 1);
}

fn wal_path(log: &PartitionLog, file_index: u64) -> PathBuf {
    log.config()
        .layout()
        .wal_file_name(&log.path, WalFileId::from_u64(file_index))
}

fn assert_refusal_state(log: &PartitionLog, last: u64) {
    assert!(
        !wal_path(log, CAP).exists(),
        "the refused file is not created"
    );
    assert!(
        !crate::distributed::storage::file_inventory::witnessed_files(&log.path)
            .unwrap()
            .contains(&CAP),
        "the refused file has no namespace witness"
    );
    assert!(
        log.state.lock().poison.is_none(),
        "the refusal does not poison the log"
    );
    assert_eq!(
        log.state.lock().namespace_synced_file,
        Some(WalFileId::from_u64(last)),
        "the durable namespace high-water is unchanged"
    );
}

#[test]
fn a_seal_removes_the_witness_of_every_used_file() {
    // More files than the former five pages of 256 witnesses.
    const FILES: u64 = 1300;
    let (_temp, config, log) = cap_fixture();
    log.set_file_cap_for_test(FILES);
    for file in 0..FILES {
        set_position(&log, file);
        assert_eq!(log.prepare_next_live_file().unwrap(), Some(file));
    }
    let witnessed = crate::distributed::storage::file_inventory::witnessed_files;
    assert_eq!(witnessed(&log.path).unwrap().len() as u64, FILES);
    log.seal_live_epoch(authority(&config), || Ok(()))
        .unwrap_or_else(|error| panic!("seal after {FILES} files: {error:?}"));
    assert!(witnessed(&log.path).unwrap().is_empty());
}

#[test]
fn a_retired_file_makes_room_below_the_cap() {
    let (_temp, config, log) = cap_fixture();
    advance_to_file(&log, CAP - 1);
    set_position(&log, CAP);
    set_namespace_synced(&log, CAP - 1);
    let refused = log.prepare_next_live_file().unwrap_err();
    assert!(
        matches!(refused, StorageError::CurrentFileCapExhausted(_)),
        "eight unretired files fill the cap: {refused:?}"
    );
    {
        let mut state = log.state.lock();
        let root = std::sync::Arc::make_mut(state.wal_root.as_mut().unwrap());
        root.retired
            .insert_authorized_batch(&[0], config.wal_file_bytes)
            .unwrap();
    }
    assert_eq!(log.prepare_next_live_file().unwrap(), Some(CAP));
}

#[test]
fn lease_accepts_the_last_file_below_the_cap_and_refuses_the_next() {
    let (_temp, config, log) = cap_fixture();
    let last = CAP - 1;
    advance_to_file(&log, last - 1);
    set_position(&log, last);
    set_namespace_synced(&log, last - 1);
    assert!(
        !wal_path(&log, last).exists(),
        "the last allowed file does not exist before the lease"
    );
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    assert_eq!(
        extent.segment.file_index, last,
        "the last allowed file is accepted"
    );
    assert!(wal_path(&log, last).exists(), "the accepted file exists");
    // Close the extent so the allocator can advance to the next file. Write
    // the boundary marker explicitly so the close works on bases where the
    // owner does not write it for a never-bound extent.
    let mut skip = [0; 4096];
    skip[..8].copy_from_slice(CrcFrame::skip_marker().as_ref());
    OpenOptions::new()
        .write(true)
        .open(&extent.segment.path)
        .unwrap()
        .write_all_at(&skip, extent.start % extent.segment.bytes)
        .unwrap();
    log.adopt_live_extent(authority(&config), extent.token, extent.start, true)
        .unwrap();
    let refused = log.lease_live_extent(authority(&config)).unwrap_err();
    let StorageError::CurrentFileCapExhausted(CurrentFileCapExhausted {
        current_files, cap, ..
    }) = refused
    else {
        panic!("expected CurrentFileCapExhausted, got {refused:?}");
    };
    assert_eq!(current_files, CAP);
    assert_eq!(cap, CAP);
    assert_refusal_state(&log, last);
}

#[test]
fn preallocation_accepts_the_last_file_below_the_cap_and_refuses_the_next() {
    let (_temp, _config, log) = cap_fixture();
    let last = CAP - 1;
    advance_to_file(&log, last - 1);
    set_namespace_synced(&log, last - 1);
    assert!(
        !wal_path(&log, last).exists(),
        "the last allowed file does not exist before preparation"
    );
    assert_eq!(
        log.prepare_next_live_file().unwrap(),
        Some(last),
        "the last allowed file is prepared"
    );
    assert!(wal_path(&log, last).exists(), "the prepared file exists");
    assert_eq!(
        log.state.lock().namespace_synced_file,
        Some(WalFileId::from_u64(last)),
        "the prepared file is witnessed"
    );
    set_position(&log, CAP);
    let refused = log.prepare_next_live_file().unwrap_err();
    let StorageError::CurrentFileCapExhausted(CurrentFileCapExhausted {
        current_files, cap, ..
    }) = refused
    else {
        panic!("expected CurrentFileCapExhausted, got {refused:?}");
    };
    assert_eq!(current_files, CAP);
    assert_eq!(cap, CAP);
    assert_refusal_state(&log, last);
}

#[test]
fn cap_refusal_prefills_nothing() {
    let (_temp, _config, log) = cap_fixture();
    let durability = DurabilityConfig::default();
    log.attach_frontier(&durability).unwrap();
    let last = CAP - 1;
    advance_to_file(&log, last - 1);
    set_position(&log, last);
    set_namespace_synced(&log, last);
    let before = log.live_file_preparation_stats().live_file_prewrite_bytes;
    let refused = log.prepare_next_live_file().unwrap_err();
    assert!(
        matches!(refused, StorageError::CurrentFileCapExhausted(_)),
        "the next file is refused: {refused:?}"
    );
    let after = log.live_file_preparation_stats().live_file_prewrite_bytes;
    assert_eq!(
        after, before,
        "the cap refusal writes no fragment of file {last}: {before} -> {after}"
    );
    assert!(
        !wal_path(&log, CAP).exists(),
        "the refused file is not created"
    );
}

#[test]
fn concurrent_preallocation_cannot_pass_the_cap() {
    let (_temp, _config, log) = cap_fixture();
    let log = Arc::new(log);
    let last = CAP - 1;
    advance_to_file(&log, last - 1);
    set_namespace_synced(&log, last - 1);
    assert!(
        !wal_path(&log, last).exists(),
        "the last allowed file does not exist before the race"
    );
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let mut workers = Vec::new();
    for _ in 0..8 {
        let log = Arc::clone(&log);
        let barrier = Arc::clone(&barrier);
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            log.prepare_next_live_file()
        }));
    }
    let results: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    assert!(
        results
            .iter()
            .any(|result| matches!(result, Ok(Some(file)) if *file == last)),
        "one worker prepared the last allowed file: {results:?}"
    );
    assert!(
        results.iter().all(|result| !matches!(
            result,
            Ok(Some(file)) if *file >= CAP
        )),
        "no worker prepared a file past the cap: {results:?}"
    );
    assert!(
        wal_path(&log, last).exists(),
        "the last allowed file exists"
    );
    assert!(
        !wal_path(&log, CAP).exists(),
        "the file past the cap does not exist"
    );
    // Race at the refused boundary: every worker must get the typed error.
    set_position(&log, CAP);
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let mut workers = Vec::new();
    for _ in 0..8 {
        let log = Arc::clone(&log);
        let barrier = Arc::clone(&barrier);
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            log.prepare_next_live_file()
        }));
    }
    for worker in workers {
        let result = worker.join().unwrap();
        assert!(
            matches!(result, Err(StorageError::CurrentFileCapExhausted(_))),
            "a concurrent preparer past the cap is refused: {result:?}"
        );
    }
    assert!(
        !wal_path(&log, CAP).exists(),
        "no concurrent preparer created the file past the cap"
    );
    assert!(
        log.state.lock().poison.is_none(),
        "the refusals do not poison the log"
    );
}
