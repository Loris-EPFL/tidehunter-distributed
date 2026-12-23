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
/// adoption counters.
fn adopt_frames(sizes: &[usize]) -> LiveTestAdoption {
    let (_temp, config, log) = round_fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    for (sequence, &size) in sizes.iter().enumerate() {
        let (_, frame) = encoded(
            &config,
            vec![sized_batch(&config, sequence as u64, size)],
            end,
        );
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
    log.live_test_diagnostics().adoption
}

#[test]
fn a_frame_cut_by_the_round_read_is_adopted_by_the_next_round() {
    // Four frames end below 8 MiB and the fifth crosses it.
    let counted = adopt_frames(&[1_900_000; 5]);
    assert_eq!((counted.rounds, counted.frames), (2, 5));
}

#[test]
fn a_frame_longer_than_the_round_read_is_read_whole() {
    let counted = adopt_frames(&[9_000_000, 100]);
    assert_eq!((counted.rounds, counted.frames), (2, 2));
}

/// A round takes at most 32 frames: a backlog of small frames costs each round
/// at most one read step more than it adopts.
#[test]
fn a_backlog_of_small_frames_is_not_read_again_by_every_round() {
    let counted = adopt_frames(&[100; 512]);
    assert_eq!((counted.rounds, counted.frames), (16, 512));
    let step = 256 * 1024;
    assert!(
        counted.read_bytes <= counted.bytes + counted.rounds * step,
        "read {} bytes to adopt {}",
        counted.read_bytes,
        counted.bytes
    );
}

#[test]
fn a_torn_last_frame_keeps_the_frames_before_it() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, first) = encoded(&config, vec![batch(&config, 0)], 0);
    write(&extent, 0, &first);
    let (_, second) = encoded(&config, vec![batch(&config, 1)], first.len() as u64);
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
        let frame = LiveFrame::new(
            &shape(),
            vec![batch(&config, sequence)],
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        frame
            .encode_into_at(&log_stream(&config), 0, &mut page, fill)
            .unwrap();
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
