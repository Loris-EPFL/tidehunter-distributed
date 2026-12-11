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

/// Write exact packed frames of `sequences` into one 4 KiB page at `offset` of
/// `path` and return the page's fill point.
fn write_packed_page(
    path: &Path,
    segment_bytes: u64,
    config: &PartitionConfig,
    offset: u64,
    sequences: &[u64],
) -> usize {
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
    write_at(path, offset % segment_bytes, &page);
    fill
}

#[test]
fn packed_torn_page_rewrite_stops_replay_at_the_gap() {
    // Two page writes may overlap (design §17.2), so a crash can leave page 0
    // written up to its fill point, zeros above it, and page 1's frames landed.
    // Frames above the gap were never released, so replay must stop at the
    // first zero header instead of crossing it to the next page boundary: the
    // recovered prefix must not accept bytes the coordinator never acknowledged.
    let temp = tempdir::TempDir::new("packed-torn-page").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let first_fill = write_packed_page(
        &extent.segment.path,
        extent.segment.bytes,
        &config,
        extent.start,
        &[0, 1],
    );
    let later_fill = write_packed_page(
        &extent.segment.path,
        extent.segment.bytes,
        &config,
        extent.start + 4096,
        &[2, 3],
    );
    assert!(first_fill < 4096 && later_fill < 4096);
    let released = extent.start + first_fill as u64;
    // The coordinator released only page 0's frames before it crashed.
    log.adopt_live_extent(authority(&config), extent.token, released, false)
        .unwrap();
    drop(log);

    let recovered = recover(&path, &config);
    assert_eq!(
        recovered.appended_frontier(),
        released,
        "replay stops at the hole and never accepts the frames above it"
    );
    assert!(
        recovered.appended_frontier() < extent.start + 4096 + later_fill as u64,
        "the landed page above the gap is not part of the recovered prefix"
    );
}

/// Fill one extent's fragment with packed frames up to the last frame that still
/// fits, so the final page has no room for a tail marker. Returns the exact
/// end of the last frame.
fn write_full_packed_extent(
    log: &PartitionLog,
    config: &PartitionConfig,
) -> (u64, u64) {
    let extent = log.lease_live_extent(authority(config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let mut data = vec![0u8; (extent.end - extent.start) as usize];
    let mut fill = 0usize;
    let mut sequence = 0u64;
    loop {
        let frame = LiveFrame::new_exact(
            &shape(),
            vec![batch(config, sequence)],
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        let Some(next) = fill.checked_add(frame.len()) else {
            break;
        };
        if next > data.len() {
            break;
        }
        frame.encode_into_at(&mut data, fill).unwrap();
        fill = next;
        sequence += 1;
    }
    assert!(fill > 0, "at least one frame fits the fragment");
    assert!(
        crate::distributed::group::packed::page_ceil(fill as u64) == extent.end - extent.start,
        "the last frame ends inside the fragment's final page: {fill}"
    );
    write_at(&extent.segment.path, extent.start % bytes, &data);
    let end = extent.start + fill as u64;
    log.adopt_live_extent(authority(config), extent.token, end, true)
        .unwrap();
    (extent.end, end)
}

#[test]
fn packed_extent_with_a_full_last_page_replays_into_its_successor() {
    // A full last page leaves no room for the tail marker, so the successor's
    // frames start exactly at the page boundary. Replay must cross that padding
    // at the fragment end instead of reading the successor's frame as a missing
    // marker.
    let temp = tempdir::TempDir::new("packed-full-last-page").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let (full_extent_end, first_end) = write_full_packed_extent(&log, &config);
    let (_, second_end) = write_packed_extent(&log, &config, &[1000, 1001]);
    assert_eq!(
        crate::distributed::group::packed::page_ceil(first_end),
        full_extent_end,
        "the extent ends in the padding of its full last page"
    );
    assert!(
        second_end > first_end,
        "the successor's frames lie above the full extent"
    );
    log.persist_wal_through(log.appended_frontier()).unwrap();
    log.seal_ready_files().unwrap();
    drop(log);

    let recovered = recover(&path, &config);
    assert_eq!(
        recovered.appended_frontier(),
        second_end,
        "replay crosses the full last page and keeps the successor's frames"
    );
    assert!(
        !recovered.recovery_found_hole(),
        "a full last page is tail padding, not a hole"
    );
}
