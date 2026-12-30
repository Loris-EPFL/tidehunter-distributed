use super::*;
use crate::distributed::storage::hooks::inject_read_fault;
use crate::distributed::storage::wal_replay::RecoveryRead;

/// Four adopted groups of three batches each.
fn grouped_log(path: &Path, config: &PartitionConfig) -> (PartitionLog, Vec<AppendedBatch>) {
    let log = PartitionLog::create_live(path, config.clone(), &shape(), metrics()).unwrap();
    let mut receipts = Vec::new();
    for n in (0..12).step_by(3) {
        let group = vec![batch(config, n), batch(config, n + 1), batch(config, n + 2)];
        receipts.extend(append_frame(&log, authority(config), group).unwrap());
    }
    (log, receipts)
}

fn end_of(receipt: &AppendedBatch) -> u64 {
    receipt.address().offset + u64::from(receipt.address().len)
}

/// A receipt end lies inside its group frame: the page reads each group that
/// starts below the requested end whole and names only the batches that start
/// below it, with a put reference bound to each.
#[test]
fn relocation_page_reads_whole_groups_and_names_batches_below_the_end() {
    let temp = tempdir::TempDir::new("relocation-page-groups").unwrap();
    let config = live_config();
    let (log, receipts) = grouped_log(&temp.path().join("stream"), &config);
    // Inside the second group (after its middle batch), and at the last batch
    // of the first group, whose frame ends after that batch.
    for named in [5, 3] {
        let end = end_of(&receipts[named - 1]);
        let page = log
            .relocation_page(RelocationCursor::at(0), end, None, 256, usize::MAX)
            .unwrap();
        assert_eq!(page.next, None);
        assert_eq!(page.start, 0);
        assert!(page.available_end >= end);
        assert_eq!(
            page.batches
                .iter()
                .map(|batch| batch.address)
                .collect::<Vec<_>>(),
            receipts[..named]
                .iter()
                .map(|receipt| receipt.address())
                .collect::<Vec<_>>()
        );
        for batch in &page.batches {
            assert_eq!(batch.puts.len(), 1);
            let member = batch.puts[0].position.address;
            assert_eq!(batch.puts[0].position.batch, batch.version);
            assert_eq!(member.partition, batch.address.partition);
            assert_eq!(member.segment_generation, batch.address.segment_generation);
            assert!(
                member.offset >= batch.address.offset
                    && member.offset + u64::from(member.len)
                        <= batch.address.offset + u64::from(batch.address.len),
                "the member frame lies inside its batch frame"
            );
            assert_eq!(batch.puts[0].reduced_key, b"key1");
        }
    }
    // One group per page; every cursor stays below the end.
    let end = end_of(&receipts[7]);
    let mut cursor = 0;
    let mut versions = Vec::new();
    loop {
        let page = log
            .relocation_page(RelocationCursor::at(cursor), end, None, 1, usize::MAX)
            .unwrap();
        versions.extend(page.batches.iter().map(|batch| batch.version.sequence));
        let Some(next) = page.next.map(|next| next.offset) else {
            break;
        };
        assert!(next > cursor && next < end);
        cursor = next;
    }
    assert_eq!(versions, (0..8).collect::<Vec<_>>());
    // Beyond the adopted end the owner defers with an empty page.
    let available = log.state.lock().appended_end;
    let behind = log
        .relocation_page(
            RelocationCursor::at(0),
            available + 8,
            None,
            256,
            usize::MAX,
        )
        .unwrap();
    assert!(behind.batches.is_empty());
    assert_eq!(behind.next, Some(RelocationCursor::at(0)));
    assert_eq!(behind.available_end, available);
}

/// A reply that ends inside its read resumes at a frame already decoded, so
/// paging one fragment reply by reply decodes each group once per reply, never
/// the fragment again from its start.
#[test]
fn split_relocation_replies_decode_their_fragment_linearly() {
    let temp = tempdir::TempDir::new("relocation-page-linear").unwrap();
    let mut config = config(vec![3], 3);
    // Every group in one fragment: the boundary walk starts at its front.
    (config.fragment_bytes, config.wal_file_bytes) = (64 * 1024, 128 * 1024);
    let (log, receipts) = grouped_log(&temp.path().join("stream"), &config);
    let end = end_of(&receipts[11]);
    assert!(end < config.fragment_bytes);
    let before = log.hooks.replay_decodes.load(Ordering::Relaxed);
    let mut from = RelocationCursor::at(0);
    let (mut replies, mut versions) = (0, Vec::new());
    loop {
        // A frame of one byte: every reply holds one batch and reads one group.
        let page = log.relocation_page(from, end, None, 256, 1).unwrap();
        replies += 1;
        versions.extend(page.batches.iter().map(|batch| batch.version.sequence));
        let Some(next) = page.next else { break };
        assert!(next > from);
        from = next;
    }
    assert_eq!(versions, (0..12).collect::<Vec<_>>());
    assert_eq!(replies, 12);
    assert_eq!(
        log.hooks.replay_decodes.load(Ordering::Relaxed) - before,
        replies
    );
}

/// A read that fails is not a damaged frame: the coordinator retries the first
/// and stops on the second, so the scan must keep them apart.
#[test]
fn a_failed_read_and_a_damaged_frame_give_different_errors() {
    let temp = tempdir::TempDir::new("relocation-page-errors").unwrap();
    let config = live_config();
    let path = temp.path().join("stream");
    let (log, receipts) = grouped_log(&path, &config);
    let end = end_of(&receipts[11]);
    let page = || log.relocation_page(RelocationCursor::at(0), end, None, 256, usize::MAX);
    inject_read_fault(RecoveryRead::ScanHeader, 0);
    let failed = page().unwrap_err();
    assert!(matches!(failed, StorageError::Io(_)), "{failed}");
    assert_eq!(page().unwrap().batches.len(), 12);
    let address = receipts[0].address();
    let id = crate::wal::position::WalFileId::from_u64(address.offset / config.wal_file_bytes);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(config.layout().wal_file_name(&path, id))
        .unwrap();
    let inside = address.offset % config.wal_file_bytes + u64::from(address.len) - 1;
    std::os::unix::fs::FileExt::write_all_at(&file, &[0x5a], inside).unwrap();
    let damaged = page().unwrap_err();
    assert!(matches!(damaged, StorageError::Invalid(_)), "{damaged}");
}

/// With a scan cut the owner names only the first batch at or above it,
/// whether it is reached in one page or after several bounded ones, and reads
/// nothing of a stream whose generation is below the cut's epoch.
#[test]
fn relocation_page_with_a_cut_names_only_the_first_batch_at_it() {
    let temp = tempdir::TempDir::new("relocation-page-cut").unwrap();
    let config = live_config();
    let (log, receipts) = grouped_log(&temp.path().join("stream"), &config);
    let end = end_of(&receipts[11]);
    let epoch = config.inventory.epoch;
    let cut = |sequence| Some(BatchVersion { epoch, sequence });
    // One group per call: `max_bytes` 1 ends each call after its first group.
    for max_bytes in [usize::MAX, 1] {
        let mut cursor = 0;
        let found = loop {
            let page = log
                .relocation_page(RelocationCursor::at(cursor), end, cut(7), 1, max_bytes)
                .unwrap();
            assert_eq!(page.start, cursor);
            match page.next.map(|next| next.offset) {
                Some(next) => {
                    assert!(page.batches.is_empty() && next > cursor);
                    cursor = next;
                }
                None => break page.batches,
            }
        };
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].version.sequence, 7);
        assert_eq!(found[0].address, receipts[7].address());
        assert!(found[0].puts.is_empty());
    }
    let above = log
        .relocation_page(RelocationCursor::at(0), end, cut(12), 256, usize::MAX)
        .unwrap();
    assert!(above.batches.is_empty() && above.next.is_none());
    let older = log
        .relocation_page(
            RelocationCursor::at(0),
            end,
            Some(BatchVersion {
                epoch: epoch + 1,
                sequence: 0,
            }),
            256,
            usize::MAX,
        )
        .unwrap();
    assert!(older.batches.is_empty() && older.next.is_none());
}
