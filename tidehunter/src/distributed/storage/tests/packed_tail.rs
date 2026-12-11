//! Packed extents in seal and recovery: a packed extent ends at an exact frame
//! end, zeros pad its last page and the skip marker sits at the next page
//! boundary. File seal and WAL replay must cross that padding, and a later
//! extent's frames must survive the rollover.

use super::*;
use crate::distributed::group::LiveFrame;
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::Path;

fn write_at(path: &Path, offset: u64, bytes: &[u8]) {
    OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .write_all_at(bytes, offset)
        .unwrap();
}

fn recover(path: &Path, config: &PartitionConfig) -> PartitionLog {
    PartitionLog::recover_live_sealed(path, config, metrics(), || Ok(())).unwrap()
}

fn packed_extent_config() -> PartitionConfig {
    let mut config = live_config();
    // Four pages per fragment, two fragments per file: an extent holds a
    // partially filled page and the marker still lies inside the extent.
    config.fragment_bytes = 16 * 1024;
    config.wal_file_bytes = 32 * 1024;
    config
}

/// Write `sequences` as exact packed frames into one leased extent, pad the
/// page with zeros, place the skip marker at the next page boundary and close
/// the extent at the exact frame end. Returns the written end.
fn write_packed_extent(
    log: &PartitionLog,
    config: &PartitionConfig,
    sequences: &[u64],
) -> (u64, u64) {
    let extent = log.lease_live_extent(authority(config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let mut page = vec![0u8; 4096];
    let mut fill = 0usize;
    for sequence in sequences {
        let frame = LiveFrame::new_exact(
            &shape(),
            vec![batch(config, *sequence)],
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        assert!(fill + frame.len() <= page.len(), "test frames fit one page");
        frame.encode_into_at(&mut page, fill).unwrap();
        fill += frame.len();
    }
    write_at(&extent.segment.path, extent.start % bytes, &page);
    let end = extent.start + fill as u64;
    let marker = crate::distributed::group::packed::page_ceil(end);
    if marker < extent.end {
        let mut skip = [0u8; 4096];
        skip[..8].copy_from_slice(CrcFrame::skip_marker().as_ref());
        write_at(&extent.segment.path, marker % bytes, &skip);
    }
    log.adopt_live_extent(authority(config), extent.token, end, true)
        .unwrap();
    (extent.end, end)
}

#[test]
fn packed_extent_tail_is_sealed_and_replayed_across_a_rollover() {
    let temp = tempdir::TempDir::new("packed-seal-replay").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();

    let (_, first_end) = write_packed_extent(&log, &config, &[0, 1]);
    let (_, second_end) = write_packed_extent(&log, &config, &[2, 3]);
    assert!(second_end > first_end);

    // Seal the file the two extents filled. The seal scan walks packed frames,
    // crosses each extent's zero padding to its marker, and accepts the next
    // extent's frames.
    log.persist_wal_through(log.appended_frontier()).unwrap();
    log.seal_ready_files().unwrap();
    drop(log);

    let recovered = recover(&path, &config);
    assert_eq!(
        recovered.appended_frontier(),
        second_end,
        "replay keeps both packed extents' frames"
    );
    assert!(
        !recovered.recovery_found_hole(),
        "the packed tail padding is not a hole"
    );
}
