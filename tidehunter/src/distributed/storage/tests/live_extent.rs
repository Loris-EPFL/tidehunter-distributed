//! Real final-inode leased frames: prefix authority, close, and crash replay.
use super::*;
use crate::distributed::nvmeof::live_storage::{LiveWriteExtent, extend_live_receipt_digest};
use crate::distributed::storage::live_append::{LiveGroupDescriptor, tail_marker_offset};
use crate::distributed::test_bounds::PROGRESS_CAP;

mod leased_declared_invalid_frames_cases;
mod leased_prefix_round_cases;
mod leased_round_read_cases;
mod leased_split_block_cases;
mod leased_validation_and_cold_grant_cases;
mod live_witness;
mod sync_trace;

fn fixture() -> (tempdir::TempDir, PartitionConfig, PartitionLog) {
    fixture_in_partition(live_config().partition)
}

fn fixture_in_partition(partition: u32) -> (tempdir::TempDir, PartitionConfig, PartitionLog) {
    let temp = tempdir::TempDir::new("live-leased-extent").unwrap();
    let mut config = live_config();
    config.partition = partition;
    config.inventory.partitions = vec![partition];
    config.fragment_bytes = 16 * 1024;
    config.wal_file_bytes = 32 * 1024;
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    (temp, config, log)
}

/// The frame of `items` at log offset `offset` of this stream.
fn encoded(
    config: &PartitionConfig,
    items: Vec<CompleteBatch>,
    offset: u64,
) -> (CompleteGroup, Vec<u8>) {
    let group =
        CompleteGroup::new(&shape(), items, config.batch_limits, config.group_limits).unwrap();
    let (_, frame) = LiveGroupDescriptor::from_group(&group, &log_stream(config), offset).unwrap();
    (group, frame)
}

fn frame_crc(frame: &[u8]) -> u32 {
    u32::from_be_bytes(frame[4..8].try_into().unwrap())
}

/// The adoption chain after `frame`, from the chain before it.
fn chain(previous: u32, frame: &[u8]) -> u32 {
    extend_live_receipt_digest(previous, frame_crc(frame))
}

#[test]
fn the_adoption_chain_notices_order_a_changed_frame_and_a_missing_one() {
    let (_temp, config, _log) = fixture();
    let (_, a) = encoded(&config, vec![batch(&config, 0)], 0);
    let (_, b) = encoded(&config, vec![batch(&config, 1)], a.len() as u64);
    let [a, b] = [frame_crc(&a), frame_crc(&b)];
    let chain_of = |crcs: &[u32]| {
        crcs.iter()
            .fold(0, |chain, &crc| extend_live_receipt_digest(chain, crc))
    };
    let proof = chain_of(&[a, b]);
    for (name, crcs) in [
        ("swapped", vec![b, a]),
        ("missing", vec![a]),
        ("changed", vec![a, b ^ 1]),
    ] {
        assert_ne!(chain_of(&crcs), proof, "{name} frame list kept the chain");
    }
}

fn write(extent: &LiveWriteExtent, offset: u64, bytes: &[u8]) {
    OpenOptions::new()
        .write(true)
        .open(&extent.segment.path)
        .unwrap()
        .write_all_at(bytes, offset % extent.segment.bytes)
        .unwrap();
}

/// The extent close marker after the frames ending at `offset`, where the
/// coordinator writes it.
fn skip(extent: &LiveWriteExtent, offset: u64) {
    write(
        extent,
        tail_marker_offset(offset, extent.end),
        CrcFrame::skip_marker().as_ref(),
    );
}

fn expected(
    config: &PartitionConfig,
    group: &CompleteGroup,
    offset: u64,
    len: usize,
) -> Vec<AppendedBatch> {
    group
        .batches()
        .iter()
        .zip(group.batch_offsets())
        .map(|(batch, member)| {
            receipt_for(
                config,
                batch,
                member_position(WalPosition::new(offset, len as u32), *member, batch),
            )
        })
        .collect()
}

fn close_for_preparation(
    log: &PartitionLog,
    config: &PartitionConfig,
    extent: &LiveWriteExtent,
    sequence: u64,
) {
    let (_, frame) = encoded(config, vec![batch(config, sequence)], extent.start);
    write(extent, extent.start, &frame);
    skip(extent, extent.start + frame.len() as u64);
    log.adopt_live_extent(
        authority(config),
        extent.token,
        extent.start + frame.len() as u64,
        true,
    )
    .unwrap();
}

/// Leave the second extent open with an adopted frame and file 1 ready.
fn prepared_boundary() -> (
    tempdir::TempDir,
    PartitionConfig,
    Arc<PartitionLog>,
    LiveWriteExtent,
) {
    let (temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    close_for_preparation(&log, &config, &first, 0);
    let current = log.lease_live_extent(authority(&config)).unwrap();
    assert_eq!(log.prepare_next_live_file().unwrap(), Some(1));
    let (_, frame) = encoded(&config, vec![batch(&config, 1)], current.start);
    write(&current, current.start, &frame);
    log.adopt_live_extent(
        authority(&config),
        current.token,
        current.start + frame.len() as u64,
        false,
    )
    .unwrap();
    (temp, config, Arc::new(log), current)
}

/// Two fragments: v0 and v1 then a skip marker at 4096 in fragment 0, v2 at the start
/// of fragment 1. With `damaged`, unsynced bytes inside v1 stop the scan there and
/// recovery probes fragment 1. Returns the stream path and fragment 1's start.
fn two_fragment_stream(damaged: bool) -> (tempdir::TempDir, PartitionConfig, u64) {
    let (temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    let mut end = 0;
    let mut second_frame = 0;
    for n in 0..2 {
        let (_, frame) = encoded(&config, vec![batch(&config, n)], end);
        write(&first, end, &frame);
        second_frame = end;
        end += frame.len() as u64;
    }
    skip(&first, end);
    log.adopt_live_extent(authority(&config), first.token, end, true)
        .unwrap();
    let second = log.lease_live_extent(authority(&config)).unwrap();
    assert_eq!(second.start, config.fragment_bytes);
    let (_, frame) = encoded(&config, vec![batch(&config, 2)], second.start);
    write(&second, second.start, &frame);
    if damaged {
        // Inside v1's first record.
        write(&first, second_frame + 40, &[0x5a; 16]);
    }
    drop(log);
    (temp, config, second.start)
}

fn assert_recovery_fails_with_eio(path: &Path, config: &PartitionConfig, case: &str) {
    let error = PartitionLog::recover_live_sealed(path, config, metrics(), || Ok(()))
        .err()
        .unwrap_or_else(|| panic!("{case}: recovery reported a result despite EIO"));
    assert!(
        matches!(&error, StorageError::Io(io) if io.raw_os_error() == Some(libc::EIO)),
        "{case}: {error}"
    );
}

fn split_block_fixture() -> (tempdir::TempDir, PartitionConfig, PartitionLog) {
    let temp = tempdir::TempDir::new("live-leased-split-block").unwrap();
    let mut config = live_config();
    config.batch_limits.max_encoded_bytes = 32 * 1024;
    config.group_limits.max_encoded_bytes = 64 * 1024 - 8;
    config.fragment_bytes = 64 * 1024;
    config.wal_file_bytes = 128 * 1024;
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    (temp, config, log)
}

fn sized_batch(config: &PartitionConfig, sequence: u64, size: usize) -> CompleteBatch {
    CompleteBatch::new(
        &shape(),
        id_for(config, sequence).database,
        BatchVersion {
            epoch: config.inventory.epoch,
            sequence,
        },
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: b"key1"[..].into(),
            value: vec![sequence as u8; size].into(),
        }],
        config.batch_limits,
    )
    .unwrap()
}

fn adoption_fixture() -> (tempdir::TempDir, PartitionConfig, Arc<PartitionLog>) {
    let temp = tempdir::TempDir::new("live-adoption").unwrap();
    let mut config = live_config();
    config.batch_limits.max_encoded_bytes = 2 * 1024 * 1024;
    config.group_limits.max_encoded_bytes = 4 * 1024 * 1024 - 8;
    config.fragment_bytes = 8 * 1024 * 1024;
    config.wal_file_bytes = 2 * config.fragment_bytes;
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    (temp, config, Arc::new(log))
}

fn cold_record(
    config: &PartitionConfig,
    extent: &LiveWriteExtent,
    sequence: u64,
) -> (ValueRecordReference, Vec<u8>) {
    let (group, frame) = encoded(config, vec![batch(config, sequence)], extent.start);
    write(extent, extent.start, &frame);
    let receipt = expected(config, &group, extent.start, frame.len())[0];
    (
        group.batches()[0]
            .record_reference(receipt.address(), 0)
            .unwrap(),
        frame,
    )
}

fn cold_frontiers(log: &PartitionLog) -> (u64, u64, u64, u64, usize) {
    let state = log.state.lock();
    (
        state.appended_end,
        state.durable_end,
        state.wal_root.as_ref().map_or(0, |root| root.synced_end),
        log.readable_frontier(),
        state.hooks.published.len(),
    )
}

/// A grant into a file that is not prepared yet allocates it and answers while
/// a sync holds the persistence lock.
#[test]
fn a_grant_into_an_unprepared_file_does_not_wait_for_a_sync() {
    let (_temp, config, log) = fixture();
    let auth = authority(&config);
    let first = log.lease_live_extent(auth).unwrap();
    close_for_preparation(&log, &config, &first, 0);
    let current = log.lease_live_extent(auth).unwrap();
    let (_, frame) = encoded(&config, vec![batch(&config, 1)], current.start);
    write(&current, current.start, &frame);
    log.adopt_live_extent(
        auth,
        current.token,
        current.start + frame.len() as u64,
        false,
    )
    .unwrap();
    let log = Arc::new(log);
    assert_eq!(
        log.live_file_preparation_stats().live_files_prepared,
        0,
        "premise: nothing prepared the next file"
    );
    let end = log.appended_frontier();
    let (entered, resume) = log.pause_next_persist();
    let owner = log.clone();
    let sync = std::thread::spawn(move || owner.persist_appended());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    let owner = log.clone();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let grant = std::thread::spawn(move || {
        tx.send(owner.prelease_live_extent(auth, current.token))
            .unwrap();
    });
    let granted = rx.recv_timeout(Duration::from_secs(10));
    resume.send(()).unwrap();
    grant.join().unwrap();
    assert_eq!(sync.join().unwrap().unwrap(), end);
    let next = granted
        .expect("the grant waited for the parked sync")
        .unwrap();
    assert_eq!(next.segment.file_index, 1);
    assert_eq!(next.start, config.wal_file_bytes);
}

/// A seal runs while a grant allocates its file with no lock held: the seal
/// completes and the grant is refused. The seal joins the mapper with `state`
/// held, so a grant that kept its file preparer while it takes `state` again
/// would deadlock with it.
#[test]
fn a_seal_completes_while_a_grant_prepares_its_file() {
    let (_temp, config, log) = fixture();
    let auth = authority(&config);
    for sequence in 0..2 {
        let extent = log.lease_live_extent(auth).unwrap();
        close_for_preparation(&log, &config, &extent, sequence);
    }
    log.persist_appended().unwrap();
    let log = Arc::new(log);
    let (entered, resume) = log.pause_live(LivePausePoint::LeasePreparingFile);
    let (granted_tx, granted) = std::sync::mpsc::sync_channel(1);
    let owner = log.clone();
    let grant = std::thread::spawn(move || {
        granted_tx.send(owner.lease_live_extent(auth)).unwrap();
    });
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    let (sealed_tx, sealed) = std::sync::mpsc::sync_channel(1);
    let owner = log.clone();
    let seal = std::thread::spawn(move || {
        sealed_tx
            .send(owner.seal_live_epoch(auth, || Ok(())))
            .unwrap();
    });
    // Until the seal holds `state` for good: it waits for the mapper, which
    // waits for the grant's preparer.
    let deadline = std::time::Instant::now() + PROGRESS_CAP;
    let mut held = 0;
    while held < 100 {
        held = if log.state.try_lock().is_none() {
            held + 1
        } else {
            0
        };
        assert!(
            std::time::Instant::now() < deadline,
            "the seal did not reach the mapper's join"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    resume.send(()).unwrap();
    sealed
        .recv_timeout(PROGRESS_CAP)
        .expect("the seal finished")
        .unwrap();
    let refused = granted
        .recv_timeout(PROGRESS_CAP)
        .expect("the grant finished");
    assert!(
        matches!(refused, Err(StorageError::Sealed)),
        "a grant after the seal: {refused:?}"
    );
    seal.join().unwrap();
    grant.join().unwrap();
}

/// No reader of a granted WAL file writes its access time, the kernel target
/// that opens it itself among them. The coordinator's writes keep moving the
/// modification time, so each read would otherwise start a journal transaction
/// and wait for a commit in progress.
#[cfg(target_os = "linux")]
#[test]
fn a_granted_file_keeps_its_access_time() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap();
    let file = std::fs::File::open(&extent.segment.path).unwrap();
    // The flag itself: a test filesystem mounted without access times would
    // pass any check of the time.
    assert_ne!(
        crate::distributed::sys::inode_flags(&file).unwrap()
            & crate::distributed::sys::NO_ACCESS_TIME,
        0
    );
}

#[test]
fn prepared_prelease_bypasses_receipt_sync_and_preserves_its_capture() {
    let (_temp, config, log, current) = prepared_boundary();
    let end = log.appended_frontier();
    let stats = log.stats();
    let (entered, resume) = log.pause_next_persist();
    let owner = log.clone();
    let sync = std::thread::spawn(move || owner.persist_appended());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(log.persistence.is_locked());
    let owner = log.clone();
    let auth = authority(&config);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let grant = std::thread::spawn(move || {
        tx.send(owner.prelease_live_extent(auth, current.token))
            .unwrap();
    });
    let granted = rx.recv_timeout(PROGRESS_CAP);
    let before_resume = (log.synced_frontier(), log.appended_frontier(), log.stats());
    resume.send(()).unwrap();
    grant.join().unwrap();
    let result = sync.join().unwrap();
    let next = granted.unwrap().unwrap();
    assert_eq!(next.segment.file_index, 1);
    assert_eq!(
        (next.start, next.end),
        (
            config.wal_file_bytes,
            config.wal_file_bytes + config.fragment_bytes
        )
    );
    assert_ne!(next.token, current.token);
    assert_eq!(before_resume, (0, end, stats));
    assert_eq!(result.unwrap(), end);
    assert_eq!(log.synced_frontier(), end);
}

/// A grant into a new file syncs nothing; the first barrier that covers bytes
/// of that file syncs its data and its name, as native does at a region store.
#[test]
fn a_new_file_is_synced_by_the_first_barrier_that_covers_it() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    close_for_preparation(&log, &config, &first, 0);
    let second = log.lease_live_extent(authority(&config)).unwrap();
    close_for_preparation(&log, &config, &second, 1);
    log.persist_appended().unwrap();
    let before = log.stats();
    let third = log.lease_live_extent(authority(&config)).unwrap();
    assert_eq!(third.segment.file_index, 1);
    assert_eq!(log.stats().namespace_syncs, before.namespace_syncs);
    assert_eq!(log.stats().wal_file_syncs, before.wal_file_syncs);
    let (_, frame) = encoded(&config, vec![batch(&config, 2)], third.start);
    write(&third, third.start, &frame);
    log.adopt_live_extent(
        authority(&config),
        third.token,
        third.start + frame.len() as u64,
        false,
    )
    .unwrap();
    log.persist_appended().unwrap();
    assert_eq!(log.stats().namespace_syncs, before.namespace_syncs + 1);
    assert_eq!(log.state.lock().namespace_synced_file.unwrap().as_u64(), 1);
}

#[test]
fn concurrent_preleases_share_validation_and_never_overlap() {
    let (_temp, config, log, current) = prepared_boundary();
    let persistence = log.persistence.lock();
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let (tx, rx) = std::sync::mpsc::sync_channel(2);
    let mut workers = Vec::new();
    for _ in 0..2 {
        let owner = log.clone();
        let start = barrier.clone();
        let done = tx.clone();
        let auth = authority(&config);
        workers.push(std::thread::spawn(move || {
            start.wait();
            done.send(owner.prelease_live_extent(auth, current.token))
                .unwrap();
        }));
    }
    barrier.wait();
    let first = rx.recv_timeout(PROGRESS_CAP);
    let second = rx.recv_timeout(PROGRESS_CAP);
    drop(persistence);
    for worker in workers {
        worker.join().unwrap();
    }
    let results = [first.unwrap(), second.unwrap()];
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    let next = &results
        .iter()
        .find_map(|result| result.as_ref().ok())
        .unwrap();
    assert_eq!(
        (next.start, next.end),
        (
            config.wal_file_bytes,
            config.wal_file_bytes + config.fragment_bytes
        )
    );
    assert!(current.end <= next.start);
    assert!(results.iter().any(|result| matches!(
        result,
        Err(StorageError::Invalid("live extent already preleased"))
    )));
    assert_eq!(
        log.state.lock().writer.as_ref().unwrap().position(),
        next.end
    );
}

#[test]
fn prepared_fast_validation_rejects_stale_terminal_and_wrong_epoch_requests() {
    let (_temp, config, log, current) = prepared_boundary();
    let persistence = log.persistence.lock();
    let owner = log.clone();
    let auth = authority(&config);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        assert!(matches!(
            owner.prelease_live_extent(auth, [0; 16]),
            Err(StorageError::Invalid(
                "prelease requires the open live extent"
            ))
        ));
        assert!(matches!(
            owner.prelease_live_extent(
                RequestAuthority {
                    epoch: auth.epoch + 1
                },
                current.token
            ),
            Err(StorageError::Fenced)
        ));
        owner.state.lock().lifecycle = Lifecycle::Sealing;
        assert!(matches!(
            owner.prelease_live_extent(auth, current.token),
            Err(StorageError::Invalid("live stream is sealing"))
        ));
        owner.state.lock().lifecycle = Lifecycle::Running;
        owner.state.lock().sealed = true;
        assert!(matches!(
            owner.prelease_live_extent(auth, current.token),
            Err(StorageError::Sealed)
        ));
        owner.state.lock().sealed = false;
        owner.state.lock().poison = Some(WriterPoison::Fatal);
        assert!(matches!(
            owner.prelease_live_extent(auth, current.token),
            Err(StorageError::Poisoned)
        ));
        tx.send(()).unwrap();
    });
    let complete = rx.recv_timeout(PROGRESS_CAP);
    drop(persistence);
    worker.join().unwrap();
    complete.unwrap();
    assert_eq!(
        log.state.lock().writer.as_ref().unwrap().position(),
        config.wal_file_bytes
    );
    assert!(log.state.lock().next_live_extent.is_none());
}

#[test]
fn prepared_live_file_grant_does_no_namespace_work() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    assert_eq!(log.prepare_next_live_file().unwrap(), Some(1));
    assert_eq!(log.state.lock().prepared_file.unwrap().as_u64(), 1);
    close_for_preparation(&log, &config, &first, 0);
    let second = log.lease_live_extent(authority(&config)).unwrap();
    close_for_preparation(&log, &config, &second, 1);
    let syncs = log.stats().namespace_syncs;
    let (entered, resume) = log.pause_next_persist();
    let log = Arc::new(log);
    let owner = log.clone();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let auth = authority(&config);
    let worker = std::thread::spawn(move || tx.send(owner.lease_live_extent(auth)).unwrap());
    let result = rx.recv_timeout(PROGRESS_CAP);
    let hook_entered = entered.try_recv().is_ok();
    drop(resume); // Unblock a broken implementation before reporting failure.
    worker.join().unwrap();
    let third = result.unwrap().unwrap();
    assert!(!hook_entered);
    assert_eq!(third.segment.file_index, 1);
    assert_eq!(log.stats().namespace_syncs, syncs);
    assert_eq!(log.live_file_preparation_stats().live_files_prepared, 1);
}

/// A fenced epoch starts with no prepared file. Preparation allocates the
/// allocator's file, so the epoch's first lease is memory work instead of a
/// preallocation under the writer's deadline.
#[test]
fn first_live_file_is_prepared_before_any_grant() {
    // The lease returns when the owner makes progress; a broken
    // implementation parks it behind the paused persist until `resume` drops.
    const PROGRESS_WAIT: Duration = Duration::from_secs(60);
    let (_temp, config, log) = fixture();
    assert!(log.state.lock().prepared_file.is_none());
    assert_eq!(log.prepare_next_live_file().unwrap(), Some(0));
    assert_eq!(log.state.lock().prepared_file.unwrap().as_u64(), 0);
    assert_eq!(log.live_file_preparation_stats().live_files_prepared, 1);
    let syncs = log.stats().namespace_syncs;
    let (entered, resume) = log.pause_next_persist();
    let log = Arc::new(log);
    let owner = log.clone();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let auth = authority(&config);
    let worker = std::thread::spawn(move || tx.send(owner.lease_live_extent(auth)).unwrap());
    let result = rx.recv_timeout(PROGRESS_WAIT);
    let hook_entered = entered.try_recv().is_ok();
    drop(resume); // Unblock a broken implementation before reporting failure.
    worker.join().unwrap();
    let first = result
        .expect("the first lease waited on file preparation")
        .unwrap();
    assert!(!hook_entered, "the first lease ran a persistence barrier");
    assert_eq!(first.segment.file_index, 0);
    assert_eq!(first.start, 0);
    assert_eq!(log.stats().namespace_syncs, syncs);
}

#[test]
fn live_file_preparation_waits_until_near_file_end() {
    let temp = tempdir::TempDir::new("live-preparation-distance").unwrap();
    let mut config = live_config();
    config.fragment_bytes = 16 * 1024;
    config.wal_file_bytes = 8 * config.fragment_bytes;
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    log.lease_live_extent(authority(&config)).unwrap();
    let before = log.state.lock().prepared_file;
    assert_eq!(log.prepare_next_live_file().unwrap(), None);
    assert_eq!(log.state.lock().prepared_file, before);
    assert_eq!(log.live_file_preparation_stats().live_files_prepared, 0);
}

#[test]
fn live_file_preparation_is_idempotent() {
    let (_temp, config, log) = fixture();
    log.lease_live_extent(authority(&config)).unwrap();
    assert_eq!(log.prepare_next_live_file().unwrap(), Some(1));
    let before = log.stats();
    assert_eq!(log.prepare_next_live_file().unwrap(), None);
    assert_eq!(log.stats(), before);
    assert_eq!(log.live_file_preparation_stats().live_files_prepared, 1);
}

#[test]
fn same_file_prelease_completes_during_file_preparation() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    let log = Arc::new(log);
    let (entered, resume) = log.pause_live(LivePausePoint::PrepareBeforePublish);
    let owner = log.clone();
    let preparation = std::thread::spawn(move || owner.prepare_next_live_file());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    let owner = log.clone();
    let auth = authority(&config);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let grant = std::thread::spawn(move || {
        tx.send(owner.prelease_live_extent(auth, first.token))
            .unwrap()
    });
    let result = rx.recv_timeout(PROGRESS_CAP);
    resume.send(()).unwrap();
    grant.join().unwrap();
    result.unwrap().unwrap();
    // The same-file prelease moves the writer to the target's start, but does
    // not prepare that target. Preparation must still finish.
    assert_eq!(preparation.join().unwrap().unwrap(), Some(1));
    assert_eq!(log.state.lock().prepared_file.unwrap().as_u64(), 1);
    assert_eq!(log.live_file_preparation_stats().live_files_prepared, 1);
}

#[test]
fn live_file_preparation_starts_at_unpublished_file_boundary() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    log.prelease_live_extent(authority(&config), first.token)
        .unwrap();
    assert_eq!(log.prepare_next_live_file().unwrap(), Some(1));
    assert_eq!(log.state.lock().prepared_file.unwrap().as_u64(), 1);
    assert_eq!(log.live_file_preparation_stats().live_files_prepared, 1);
}

#[test]
fn late_file_preparation_does_not_republish_after_a_grant() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    let log = Arc::new(log);
    let (entered, resume) = log.pause_live(LivePausePoint::PrepareBeforePublish);
    let owner = log.clone();
    let preparation = std::thread::spawn(move || owner.prepare_next_live_file());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    let second = log
        .prelease_live_extent(authority(&config), first.token)
        .unwrap();
    close_for_preparation(&log, &config, &first, 0);
    close_for_preparation(&log, &config, &second, 1);
    let third = log.lease_live_extent(authority(&config)).unwrap();
    assert_eq!(third.segment.file_index, 1);
    let stats = log.stats();
    resume.send(()).unwrap();
    assert_eq!(preparation.join().unwrap().unwrap(), None);
    assert_eq!(log.state.lock().prepared_file.unwrap().as_u64(), 1);
    assert_eq!(log.live_file_preparation_stats().live_files_prepared, 0);
    assert_eq!(log.stats(), stats);
}

#[test]
fn seal_during_file_preparation_prevents_publication() {
    let (_temp, config, log) = fixture();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    close_for_preparation(&log, &config, &first, 0);
    log.persist_appended().unwrap();
    let log = Arc::new(log);
    let (entered, resume) = log.pause_live(LivePausePoint::PrepareBeforePublish);
    let owner = log.clone();
    let preparation = std::thread::spawn(move || owner.prepare_next_live_file());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    let owner = log.clone();
    let auth = authority(&config);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let seal = std::thread::spawn(move || tx.send(owner.seal_live_epoch(auth, || Ok(()))).unwrap());
    let sealed = rx.recv_timeout(PROGRESS_CAP);
    resume.send(()).unwrap();
    seal.join().unwrap();
    sealed.unwrap().unwrap();
    assert_eq!(preparation.join().unwrap().unwrap(), None);
    let state = log.state.lock();
    assert!(state.sealed);
    assert!(state.poison.is_none());
    assert_eq!(state.live_file_preparation.live_files_prepared, 0);
}

#[test]
fn prepared_file_crash_cuts_recover_acknowledged_state() {
    for cut in 0..3 {
        let (temp, config, log) = fixture();
        let log = Arc::new(log);
        log.attach_frontier().unwrap();
        let first = log.lease_live_extent(authority(&config)).unwrap();
        let (group, frame) = encoded(&config, vec![batch(&config, 0)], first.start);
        write(&first, first.start, &frame);
        log.adopt_live_extent(authority(&config), first.token, frame.len() as u64, false)
            .unwrap();

        let mut receipts = expected(&config, &group, 0, frame.len());
        let mut acknowledged_end = frame.len() as u64;
        let mut paused_sync = None;
        match cut {
            0 => {
                let preparer = log
                    .state
                    .lock()
                    .writer
                    .as_ref()
                    .unwrap()
                    .external_file_preparer();
                preparer
                    .ensure(crate::wal::position::WalFileId::from_u64(1))
                    .unwrap();
            }
            1 => assert_eq!(log.prepare_next_live_file().unwrap(), Some(1)),
            _ => {
                skip(&first, first.start + frame.len() as u64);
                log.adopt_live_extent(
                    authority(&config),
                    first.token,
                    first.start + frame.len() as u64,
                    true,
                )
                .unwrap();
                let current = log.lease_live_extent(authority(&config)).unwrap();
                let (group, bytes) = encoded(&config, vec![batch(&config, 1)], current.start);
                write(&current, current.start, &bytes);
                acknowledged_end = current.start + bytes.len() as u64;
                skip(&current, acknowledged_end);
                log.adopt_live_extent(authority(&config), current.token, acknowledged_end, false)
                    .unwrap();
                receipts.extend(expected(&config, &group, current.start, bytes.len()));

                assert_eq!(log.prepare_next_live_file().unwrap(), Some(1));
                let (entered, resume) = log.pause_next_persist();
                let owner = log.clone();
                let sync = std::thread::spawn(move || owner.persist_appended());
                entered.recv_timeout(PROGRESS_CAP).unwrap();
                assert!(log.persistence.is_locked());
                let owner = log.clone();
                let auth = authority(&config);
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let grant = std::thread::spawn(move || {
                    tx.send(owner.prelease_live_extent(auth, current.token))
                        .unwrap();
                });
                let granted = rx.recv_timeout(PROGRESS_CAP);
                if granted.is_err() {
                    // Unblock a broken serialized implementation before failure.
                    resume.send(()).unwrap();
                    grant.join().unwrap();
                    sync.join().unwrap().unwrap();
                    panic!("prepared grant waited for receipt sync");
                }
                grant.join().unwrap();
                let next = granted.unwrap().unwrap();
                assert_eq!(next.segment.file_index, 1);
                assert_eq!(next.start, config.wal_file_bytes);
                assert_eq!(next.end, config.wal_file_bytes + config.fragment_bytes);
                assert_eq!(log.synced_frontier(), 0);
                // Preserve only a frame prefix and leave the unwritten body
                // zero. Force a bad CRC so rejection does not depend on the
                // checksum of omitted bytes.
                let (_, bytes) = encoded(&config, vec![batch(&config, 2)], next.start);
                let mut torn = vec![0; bytes.len()];
                torn[..64].copy_from_slice(&bytes[..64]);
                let crc = frame_crc(&bytes) ^ 1;
                torn[4..8].copy_from_slice(&crc.to_be_bytes());
                write(&next, next.start, &torn);
                paused_sync = Some((resume, sync));
            }
        }
        let image = temp.path().join("crash-image");
        fs::create_dir(&image).unwrap();
        for entry in fs::read_dir(temp.path().join("stream")).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                fs::copy(entry.path(), image.join(entry.file_name())).unwrap();
            }
        }
        if let Some((resume, sync)) = paused_sync {
            resume.send(()).unwrap();
            assert_eq!(sync.join().unwrap().unwrap(), acknowledged_end);
        }
        let recovered =
            PartitionLog::recover_live_sealed(&image, &config, metrics(), || Ok(())).unwrap();
        assert_eq!(
            recovered.receipt_page(0, 16).unwrap(),
            receipts,
            "cut {cut}"
        );
        if cut == 2 {
            assert_eq!(recovered.appended_frontier(), acknowledged_end);
            assert!(recovered.appended_frontier() < config.wal_file_bytes);
            assert!(recovered.lookup(batch(&config, 2).id()).unwrap().is_none());
            for (sequence, receipt) in receipts.iter().copied().enumerate() {
                assert_eq!(
                    recovered.read_batch(receipt).unwrap().mutations(),
                    batch(&config, sequence as u64).mutations()
                );
            }
        }
        let mut next_config = config.clone();
        next_config.inventory.epoch += 1;
        let next = PartitionLog::create_live(
            &temp.path().join("next-epoch"),
            next_config.clone(),
            &shape(),
            metrics(),
        )
        .unwrap();
        assert!(next.lease_live_extent(authority(&next_config)).is_ok());
    }
}

/// A new file is synced only by a barrier that covers it, so a power loss can
/// leave the newest file empty, short or without a name. The stream recovers
/// the synced prefix and the next epoch grants.
#[test]
fn power_loss_of_an_unsynced_newest_file_recovers_the_synced_prefix() {
    for damage in ["empty", "short", "missing"] {
        let (temp, config, log) = fixture();
        let first = log.lease_live_extent(authority(&config)).unwrap();
        let (group, frame) = encoded(&config, vec![batch(&config, 0)], first.start);
        write(&first, first.start, &frame);
        skip(&first, first.start + frame.len() as u64);
        log.adopt_live_extent(
            authority(&config),
            first.token,
            first.start + frame.len() as u64,
            true,
        )
        .unwrap();
        log.persist_appended().unwrap();
        assert_eq!(log.prepare_next_live_file().unwrap(), Some(1));

        let image = temp.path().join("crash-image");
        fs::create_dir(&image).unwrap();
        for entry in fs::read_dir(temp.path().join("stream")).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                fs::copy(entry.path(), image.join(entry.file_name())).unwrap();
            }
        }
        let newest = image.join("wal_0000000000000001");
        match damage {
            "empty" => fs::File::create(&newest).map(drop).unwrap(),
            "short" => fs::OpenOptions::new()
                .write(true)
                .open(&newest)
                .unwrap()
                .set_len(4096)
                .unwrap(),
            _ => fs::remove_file(&newest).unwrap(),
        }
        let recovered =
            PartitionLog::recover_live_sealed(&image, &config, metrics(), || Ok(())).unwrap();
        assert_eq!(
            recovered.receipt_page(0, 16).unwrap(),
            expected(&config, &group, 0, frame.len()),
            "{damage}"
        );
        let mut next_config = config.clone();
        next_config.inventory.epoch += 1;
        let next = PartitionLog::create_live(
            &temp.path().join("next-epoch"),
            next_config.clone(),
            &shape(),
            metrics(),
        )
        .unwrap();
        assert!(next.lease_live_extent(authority(&next_config)).is_ok());
    }
}

/// A repeat of a plain lease request answers with the extent it granted and
/// takes nothing. Another request is refused, and so is a repeat that arrives
/// after the extent closed, which would otherwise grant an extent nobody knows.
#[test]
fn a_repeated_plain_lease_never_grants_a_second_extent() {
    let (_temp, config, log) = fixture();
    let position = || log.state.lock().writer.as_ref().unwrap().position();
    let request = [7; 16];
    let idle_position = position();
    let first = log
        .lease_live_extent_or_repeated(authority(&config), request)
        .unwrap();
    let granted_position = position();
    assert!(granted_position > idle_position);
    let repeat = log
        .lease_live_extent_or_repeated(authority(&config), request)
        .unwrap();
    assert_eq!(repeat, first);
    assert_eq!(position(), granted_position);
    assert!(matches!(
        log.lease_live_extent_or_repeated(authority(&config), [8; 16]),
        Err(StorageError::Invalid("live extent already open"))
    ));
    close_for_preparation(&log, &config, &first, 0);
    assert!(matches!(
        log.lease_live_extent_or_repeated(authority(&config), request),
        Err(StorageError::Invalid(
            "live lease request was already granted"
        ))
    ));
    assert!(log.state.lock().open_live_extent.is_none());
    assert_eq!(position(), granted_position);
    // A log that grants nothing says why, also to a repeat.
    log.state.lock().poison = Some(WriterPoison::Fatal);
    assert!(matches!(
        log.lease_live_extent_or_repeated(authority(&config), request),
        Err(StorageError::Poisoned)
    ));
}

#[test]
fn leased_two_step_adoption_matches_reserved_receipts_and_frontier_rules() {
    let (_temp, config, log) = fixture();
    log.attach_frontier().unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap();
    assert!(matches!(
        log.lease_live_extent(authority(&config)),
        Err(StorageError::Invalid("live extent already open"))
    ));
    assert!(log.state.lock().poison.is_none());
    let reserved_temp = tempdir::TempDir::new("live-reserved-parity").unwrap();
    let reserved = PartitionLog::create_live(
        &reserved_temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let mut receipts = Vec::new();
    let mut ends = Vec::new();
    let mut digest = 0;
    let mut end = extent.start;
    for n in 0..3 {
        let (group, frame) = encoded(&config, vec![batch(&config, n)], end);
        write(&extent, end, &frame);
        let actual = append_live_fixture(&reserved, &config, n);
        assert_eq!(expected(&config, &group, end, frame.len()), vec![actual]);
        receipts.push(actual);
        digest = chain(digest, &frame);
        end += frame.len() as u64;
        ends.push((end, digest));
    }
    let first = log
        .adopt_live_extent(authority(&config), extent.token, ends[0].0, false)
        .unwrap();
    assert_eq!(first.receipt_count, 1);
    assert_eq!(first.receipt_digest, ends[0].1);
    let second = log
        .adopt_live_extent(authority(&config), extent.token, end, false)
        .unwrap();
    assert_eq!(second.receipt_count, 3);
    assert_eq!(second.receipt_digest, digest);
    assert_eq!(log.receipt_page(0, 3).unwrap(), receipts);
    assert_eq!(
        log.adopt_live_extent(authority(&config), extent.token, end, false)
            .unwrap(),
        second
    );
    assert_eq!(
        log.adopt_live_extent(authority(&config), extent.token, ends[0].0, false)
            .unwrap(),
        second
    );
    for receipt in &receipts {
        let item = batch(&config, receipt.version().sequence);
        let reference = item.record_reference(receipt.address(), 0).unwrap();

        assert_eq!(log.read_record(&reference).unwrap(), item.mutations()[0]);
    }
    log.persist_appended().unwrap();
    for receipt in receipts {
        let item = batch(&config, receipt.version().sequence);
        let reference = item.record_reference(receipt.address(), 0).unwrap();
        assert_eq!(log.read_record(&reference).unwrap(), item.mutations()[0]);
    }
}

/// An unprepared lease prepares its WAL file while the owner state lock is
/// free; the mapper's fallocate must never stall state users.
#[test]
fn lease_prepares_file_without_holding_state_lock() {
    let (_temp, config, log) = fixture();
    let log = Arc::new(log);
    let (entered, resume) = log.pause_live(LivePausePoint::LeasePreparingFile);
    let owner = Arc::clone(&log);
    let auth = authority(&config);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        let result = owner.lease_live_extent(auth);
        tx.send(result).expect("lease result receiver");
    });
    entered
        .recv_timeout(PROGRESS_CAP)
        .expect("the lease reached WAL file preparation");
    assert!(
        log.state.try_lock().is_some(),
        "the owner state lock must be free while the WAL file is prepared"
    );
    resume.send(()).unwrap();
    worker.join().unwrap();
    rx.recv_timeout(PROGRESS_CAP)
        .expect("the lease completed")
        .expect("the lease succeeded");
}

/// The native tier acknowledges at the page cache and converts extents during
/// writeback: a grant there must not pay a fill.
#[cfg(target_os = "linux")]
#[test]
fn native_tier_grant_leaves_the_fragment_unwritten() {
    let (_temp, config, log) = fixture();
    log.attach_frontier().unwrap();
    let path = config
        .layout()
        .wal_file_name(&log.path, crate::wal::position::WalFileId::from_u64(0));
    let file = File::open(&path).unwrap();
    let first = log.lease_live_extent(authority(&config)).unwrap();
    assert_eq!(first.start, 0);
    assert_eq!(
        log.live_file_preparation_stats().live_file_prewrite_bytes,
        0,
        "a native-tier grant writes no fill bytes"
    );
    let extents = crate::wal::fiemap::extents(&file, config.fragment_bytes);
    assert!(
        extents.iter().all(|&(_, _, unwritten)| unwritten),
        "native-tier fallocation stays unwritten, extents: {extents:?}"
    );
}
