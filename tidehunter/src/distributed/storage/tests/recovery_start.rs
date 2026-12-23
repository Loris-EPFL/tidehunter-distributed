//! A fence scans an unsealed stream only from the start its coordinator names,
//! refuses a stream that ends below the coordinator's synced end, and reads
//! nothing once the stream is sealed.
use super::*;
use std::path::PathBuf;

const PAGE: u64 = 4096;

/// `config` whose batch limit takes a batch that fills a page.
fn page_config(mut config: PartitionConfig) -> PartitionConfig {
    config.batch_limits.max_encoded_bytes = PAGE as usize - 8;
    config
}

/// Append one frame of exactly a page at sequence `n`.
fn append_page_frame(log: &PartitionLog, config: &PartitionConfig, n: u64) -> AppendedBatch {
    let version = version(config, n);
    let item = CompleteBatch::new(
        &shape(),
        BatchId::of_version(config.inventory.database, version),
        version,
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: b"key1"[..].into(),
            // Frame header, batch header, record header and put entry.
            value: vec![n as u8; PAGE as usize - 8 - 12 - 8 - 8].into(),
        }],
        config.batch_limits,
    )
    .unwrap();
    append_live_batch(log, config, item)
}

/// `frames` one-page live frames and an owner process exit without a sync.
fn crashed(
    config: &PartitionConfig,
    frames: u64,
) -> (tempdir::TempDir, PathBuf, Vec<AppendedBatch>) {
    let temp = tempdir::TempDir::new("recovery-start").unwrap();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let receipts = (0..frames)
        .map(|n| append_page_frame(&log, config, n))
        .collect();
    assert_eq!(log.appended_frontier(), frames * PAGE, "fixture frame size");
    (temp, path, receipts)
}

fn recover(
    path: &Path,
    config: &PartitionConfig,
    replay_from: u64,
    synced_end: u64,
) -> Result<PartitionLog, StorageError> {
    let start = ScanStart {
        replay_from,
        synced_end,
    };
    PartitionLog::recover_from(path, config, metrics(), true, start)
}

/// Overwrite payload bytes of frame `frame`; its header stays valid.
fn damage(path: &Path, config: &PartitionConfig, frame: u64) {
    let offset = frame * PAGE;
    let file = crate::wal::position::WalFileId::from_u64(offset / config.wal_file_bytes);
    OpenOptions::new()
        .write(true)
        .open(config.layout().wal_file_name(path, file))
        .unwrap()
        .write_all_at(&[0xa5; 8], offset % config.wal_file_bytes + 32)
        .unwrap();
}

fn bytes_read(log: &PartitionLog) -> u64 {
    log.scan_read_bytes.load(Ordering::Relaxed)
}

fn replayed_from(log: &PartitionLog, from: u64) -> usize {
    log.replay_page_from_front(from, 256, usize::MAX, 0)
        .unwrap()
        .groups
        .len()
}

#[test]
fn a_fence_scan_reads_only_from_the_start_and_a_sealed_stream_nothing() {
    let config = page_config(live_multi_frame_config());
    let (_temp, path, receipts) = crashed(&config, 8);
    let start = 5 * PAGE;

    let recovered = recover(&path, &config, start, start).unwrap();
    assert_eq!(recovered.appended_frontier(), 8 * PAGE);
    assert_eq!(recovered.synced_frontier(), 8 * PAGE);
    let tail = bytes_read(&recovered);
    assert!(tail < 4 * PAGE, "read {tail} bytes for a 3 page tail");
    assert_eq!(replayed_from(&recovered, start), 3);
    drop(recovered);

    let sealed = recover(&path, &config, start, start).unwrap();
    assert_eq!(sealed.appended_frontier(), 8 * PAGE);
    assert_eq!(bytes_read(&sealed), 0, "a sealed stream is not read");
    for receipt in receipts {
        assert_eq!(sealed.read_batch(receipt).unwrap().id(), receipt.id());
    }
    drop(sealed);

    // A crash after the sync and before the SEAL repeats the same tail scan.
    std::fs::remove_file(path.join(SEAL)).unwrap();
    let rescanned = recover(&path, &config, start, start).unwrap();
    assert_eq!(rescanned.appended_frontier(), 8 * PAGE);
    assert_eq!(bytes_read(&rescanned), tail);
    drop(rescanned);

    std::fs::remove_file(path.join(SEAL)).unwrap();
    let whole = recover(&path, &config, 0, 0).unwrap();
    assert!(
        bytes_read(&whole) > 7 * PAGE,
        "the control reads every frame"
    );
}

#[test]
fn a_bad_frame_above_the_start_refuses_the_seal_only_below_the_synced_end() {
    let config = page_config(live_multi_frame_config());
    let (_temp, path, _) = crashed(&config, 8);
    damage(&path, &config, 5);

    let refused = recover(&path, &config, 4 * PAGE, 8 * PAGE);
    assert!(
        refused.is_err(),
        "the coordinator saw frame 5 synced, so a cut at it loses data"
    );
    assert!(!path.join(SEAL).exists(), "a refused scan writes no SEAL");

    let cut = recover(&path, &config, 4 * PAGE, 4 * PAGE).unwrap();
    assert_eq!(cut.appended_frontier(), 5 * PAGE);
}

#[test]
fn a_bad_frame_below_the_start_does_not_end_the_stream() {
    let config = page_config(live_multi_frame_config());
    let (_temp, path, _) = crashed(&config, 8);
    damage(&path, &config, 1);

    let recovered = recover(&path, &config, 4 * PAGE, 8 * PAGE).unwrap();
    assert_eq!(recovered.appended_frontier(), 8 * PAGE);
    assert_eq!(replayed_from(&recovered, 4 * PAGE), 4);
}

#[test]
fn a_start_inside_a_frame_scans_from_that_frame() {
    let config = page_config(live_multi_frame_config());
    let (_temp, path, _) = crashed(&config, 8);

    let recovered = recover(&path, &config, 4 * PAGE + 64, 4 * PAGE + 64).unwrap();
    assert_eq!(recovered.appended_frontier(), 8 * PAGE);
    assert_eq!(replayed_from(&recovered, 4 * PAGE + 64), 4);
}

#[test]
fn a_lost_file_below_the_start_refuses_recovery() {
    let config = page_config(live_config());
    assert_eq!(config.wal_file_bytes, 2 * PAGE, "two frames per file");
    let (_temp, path, _) = crashed(&config, 6);
    let first = crate::wal::position::WalFileId::from_u64(0);
    std::fs::remove_file(config.layout().wal_file_name(&path, first)).unwrap();

    let refused = recover(&path, &config, 4 * PAGE, 4 * PAGE);
    assert!(matches!(
        refused,
        Err(StorageError::Invalid("unexplained missing WAL file"))
    ));
}
