//! One read per adoption round: where that read ends.
use super::*;
use crate::distributed::group::LiveFrame;

/// A 16 MiB extent, so a round's read of at most 8 MiB ends inside it.
fn round_fixture() -> (tempdir::TempDir, PartitionConfig, PartitionLog) {
    let temp = tempdir::TempDir::new("live-round-read").unwrap();
    let mut config = live_config();
    config.batch_limits.max_encoded_bytes = 10 * 1024 * 1024;
    config.group_limits.max_encoded_bytes = 12 * 1024 * 1024 - 8;
    config.fragment_bytes = 16 * 1024 * 1024;
    config.wal_file_bytes = 2 * config.fragment_bytes;
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    (temp, config, log)
}

/// Write one frame per value size back to back, adopt them all, and return the
/// rounds and frames the adoption took.
fn adopt_frames(sizes: &[usize]) -> (u64, u64) {
    let (_temp, config, log) = round_fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    for (sequence, &size) in sizes.iter().enumerate() {
        let (_, frame) = encoded(&config, vec![sized_batch(&config, sequence as u64, size)]);
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }
    let (adoption, _) = log
        .adopt_live_extent(authority(&config), extent.token, end, false)
        .unwrap();
    assert_eq!(
        (adoption.adopted_end, adoption.receipt_count),
        (end, sizes.len() as u64),
        "sizes={sizes:?}"
    );
    let diagnostics = log.live_test_diagnostics().adoption;
    (diagnostics.rounds, diagnostics.frames)
}

#[test]
fn a_frame_cut_by_the_round_read_is_adopted_by_the_next_round() {
    // Four frames end below 8 MiB and the fifth crosses it.
    assert_eq!(adopt_frames(&[1_900_000; 5]), (2, 5));
}

#[test]
fn a_frame_longer_than_the_round_read_is_read_whole() {
    assert_eq!(adopt_frames(&[9_000_000, 100]), (2, 2));
}

#[test]
fn a_torn_last_frame_keeps_the_frames_before_it() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, first) = encoded(&config, vec![batch(&config, 0)]);
    write(&extent, 0, &first);
    let (_, second) = encoded(&config, vec![batch(&config, 1)]);
    // The header and the first bytes of the body reached the file.
    write(&extent, first.len() as u64, &second[..32]);
    assert!(matches!(
        log.adopt_live_extent(
            authority(&config),
            extent.token,
            (first.len() + second.len()) as u64,
            false
        ),
        Err(StorageError::IncompleteLiveFrame)
    ));
    assert_eq!(log.receipt_count(), 1);
    assert_eq!(log.appended_frontier(), first.len() as u64);
}

#[test]
fn a_declared_end_inside_a_page_bounds_the_round_read() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut page = vec![0; 4096];
    let mut ends = Vec::new();
    let mut fill = 0;
    for sequence in 0..3 {
        let frame = LiveFrame::new_exact(
            &shape(),
            vec![batch(&config, sequence)],
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        frame.encode_into_at(&mut page, fill).unwrap();
        fill += frame.len();
        ends.push(fill as u64);
    }
    write(&extent, 0, &page);
    // The third frame is written but not declared.
    for (declared, count) in [(ends[1], 2), (ends[2], 3)] {
        let (adoption, _) = log
            .adopt_live_extent(authority(&config), extent.token, declared, false)
            .unwrap();
        assert_eq!(
            (adoption.adopted_end, adoption.receipt_count),
            (declared, count)
        );
        assert_eq!(log.receipt_count() as u64, count);
    }
}
