//! Packed extents in seal and recovery: a packed extent ends at an exact frame
//! end, zeros pad its last page and the skip marker sits at the next page
//! boundary. File seal and WAL replay must cross that padding, and a later
//! extent's frames must survive the rollover.

use super::*;
use crate::distributed::group::LiveFrame;
use crate::distributed::storage::wal_replay::hook::{Event, Hook};
use crate::distributed::storage::wal_replay::{
    ReplayPage, ReplayStart, StartProof, hook, inject_read_fault,
};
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
    // One batch holds a single 1 KiB value; the group keeps its 8 KiB cap.
    config.batch_limits.max_encoded_bytes = 4096;
    config.group_limits.max_encoded_bytes = 8192;
    config
}

/// The malformed-free batches `sequences` name: the default put-and-delete
/// member, or one single-put member with `value_len` value bytes.
fn frames_of(
    config: &PartitionConfig,
    sequences: &[u64],
    value_len: Option<usize>,
) -> Vec<CompleteBatch> {
    sequences
        .iter()
        .map(|sequence| match value_len {
            Some(value_len) => CompleteBatch::new(
                &shape(),
                id_for(config, *sequence),
                BatchVersion {
                    epoch: config.inventory.epoch,
                    sequence: *sequence,
                },
                vec![Mutation::Put {
                    keyspace: KeySpace(0),
                    key: b"key1"[..].into(),
                    value: vec![*sequence as u8; value_len].into(),
                }],
                config.batch_limits,
            )
            .unwrap(),
            None => batch(config, *sequence),
        })
        .collect()
}

/// Encode `batches` as exact packed frames into the 4 KiB page at log offset
/// `base` and return the page with its fill point. The frames must fit the page.
fn packed_page(config: &PartitionConfig, base: u64, batches: &[CompleteBatch]) -> (Vec<u8>, usize) {
    let mut page = vec![0u8; 4096];
    let mut fill = 0usize;
    for batch in batches {
        let frame = LiveFrame::new(
            &shape(),
            vec![batch.clone()],
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        assert!(fill + frame.len() <= page.len(), "test frames fit one page");
        frame
            .encode_into_at(&log_stream(config), base, &mut page, fill)
            .unwrap();
        fill += frame.len();
    }
    (page, fill)
}

/// Place the extent tail marker where the coordinator does. Frames that end
/// exactly at the extent end need none.
fn write_tail_marker(path: &Path, segment_bytes: u64, end: u64, extent_end: u64) {
    if end < extent_end {
        let marker = tail_marker_offset(end, extent_end);
        write_at(
            path,
            marker % segment_bytes,
            CrcFrame::skip_marker().as_ref(),
        );
    }
}

/// Fill one extent with frames up to exactly its end, so no marker follows.
/// Returns the start of the second frame.
fn write_exact_fill_extent(log: &PartitionLog, config: &PartitionConfig) -> (u64, u64) {
    let extent = log.lease_live_extent(authority(config)).unwrap().0;
    let empty = frames_of(config, &[0], Some(0))[0].encoded().len();
    let mut data = vec![0u8; (extent.end - extent.start) as usize];
    let mut fill = 0;
    let mut second_start = 0;
    let mut sequence = 0;
    while fill < data.len() {
        // 1 KiB values, then one frame that takes exactly the rest.
        let rest = data.len() - fill;
        let value_len = if rest > 2048 { 1024 } else { rest - 8 - empty };
        let frame = LiveFrame::new(
            &shape(),
            frames_of(config, &[sequence], Some(value_len)),
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        frame
            .encode_into_at(&log_stream(config), extent.start, &mut data, fill)
            .unwrap();
        if sequence == 1 {
            second_start = extent.start + fill as u64;
        }
        fill += frame.len();
        sequence += 1;
    }
    write_at(
        &extent.segment.path,
        extent.start % extent.segment.bytes,
        &data,
    );
    log.adopt_live_extent(authority(config), extent.token, extent.end, true)
        .unwrap();
    (second_start, extent.end)
}

/// Frames that end exactly at a fragment end need no marker: without any sync,
/// recovery still reads the next fragment's frames. A lost frame in the first
/// fragment still stops it there.
#[test]
fn frames_that_fill_a_fragment_recover_the_next_one_without_a_sync() {
    for hole in [false, true] {
        let temp = tempdir::TempDir::new("packed-exact-fill").unwrap();
        let config = packed_extent_config();
        let path = temp.path().join("stream");
        let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
        let (second_frame, first_extent_end) = write_exact_fill_extent(&log, &config);
        let (_, end) = write_packed_extent(&log, &config, &[1000, 1001]);
        assert!(end > first_extent_end);
        assert_eq!(log.synced_frontier(), 0, "premise: nothing was synced");
        if hole {
            let wal = config
                .layout()
                .wal_file_name(&path, crate::wal::position::WalFileId::from_u64(0));
            write_at(&wal, second_frame, &[0; 64]);
        }
        drop(log);

        let recovered = recover(&path, &config);
        assert_eq!(recovered.recovery_found_hole(), hole);
        assert_eq!(
            recovered.appended_frontier(),
            if hole { second_frame } else { end }
        );
        assert_eq!(
            recovered.lookup(id_for(&config, 1001)).unwrap().is_some(),
            !hole
        );
    }
}

/// Write `batches` as exact packed frames into one leased extent, pad the page
/// with zeros, place the skip marker where the coordinator does and close the
/// extent at the exact frame end. Returns the extent end and the frame end.
fn write_packed_extent_of(
    log: &PartitionLog,
    config: &PartitionConfig,
    batches: &[CompleteBatch],
) -> (u64, u64) {
    let extent = log.lease_live_extent(authority(config)).unwrap().0;
    let (page, fill) = packed_page(config, extent.start, batches);
    write_at(
        &extent.segment.path,
        extent.start % extent.segment.bytes,
        &page,
    );
    let end = extent.start + fill as u64;
    write_tail_marker(&extent.segment.path, extent.segment.bytes, end, extent.end);
    log.adopt_live_extent(authority(config), extent.token, end, true)
        .unwrap();
    (extent.end, end)
}

/// [`write_packed_extent_of`] over the default put-and-delete member.
fn write_packed_extent(
    log: &PartitionLog,
    config: &PartitionConfig,
    sequences: &[u64],
) -> (u64, u64) {
    write_packed_extent_of(log, config, &frames_of(config, sequences, None))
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

/// A skip marker above the persisted strict root proves the extent close drained
/// every earlier frame; live recovery crosses it and keeps the successor's
/// frames, subject to the scanned bound.
#[test]
fn a_marker_crossing_above_the_strict_root_recovers_the_successor() {
    let temp = tempdir::TempDir::new("packed-marker-above-root").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let (_, first_end) = write_packed_extent(&log, &config, &[0, 1]);
    // Persist only the first extent in the WAL root; the second extent lies
    // above the strict prefix recovery starts from.
    log.persist_wal_through(first_end).unwrap();
    let (_, second_end) = write_packed_extent(&log, &config, &[2, 3]);
    assert!(second_end > crate::distributed::group::packed::page_ceil(first_end));
    assert_eq!(
        (first_end / config.fragment_bytes + 1) * config.fragment_bytes,
        crate::distributed::group::packed::page_ceil(first_end) + 3 * 4096,
        "premise: the marker lies inside the first fragment"
    );
    drop(log);

    let recovered = recover(&path, &config);
    assert_eq!(
        recovered.appended_frontier(),
        second_end,
        "a marker crossing above the strict root recovers the successor extent"
    );
    assert!(
        !recovered.recovery_found_hole(),
        "the proven marker crossing is not a hole"
    );
    assert!(
        recovered.lookup(id_for(&config, 2)).unwrap().is_some(),
        "the successor frame is published"
    );
}

/// A zeroed in-flight frame above the strict root with a valid frame in the next
/// page and no marker must stop the scan at the hole: zeros alone cannot prove
/// padding, so no frame above the hole is returned.
#[test]
fn a_hole_above_the_strict_root_without_a_marker_stops_at_the_hole() {
    let temp = tempdir::TempDir::new("packed-hole-above-root").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, first_fill) = packed_page(&config, extent.start, &frames_of(&config, &[0], None));
    let (second_page, both_fill) =
        packed_page(&config, extent.start, &frames_of(&config, &[0, 1], None));
    assert!(first_fill < both_fill && both_fill < 4096);
    write_at(
        &extent.segment.path,
        extent.start % extent.segment.bytes,
        &second_page,
    );
    let (later_page, _) = packed_page(
        &config,
        extent.start + 4096,
        &frames_of(&config, &[2, 3], None),
    );
    write_at(
        &extent.segment.path,
        (extent.start + 4096) % extent.segment.bytes,
        &later_page,
    );
    let released = extent.start + both_fill as u64;
    log.adopt_live_extent(authority(&config), extent.token, released, false)
        .unwrap();
    let strict_root = extent.start + first_fill as u64;
    assert!(
        strict_root < released,
        "premise: the hole lies above the strict root"
    );
    log.persist_wal_through(strict_root).unwrap();
    drop(log);

    let recovered = recover(&path, &config);
    assert_eq!(
        recovered.appended_frontier(),
        released,
        "the zero header above the strict root ends the scan at the hole"
    );
    assert!(
        recovered.lookup(id_for(&config, 0)).unwrap().is_some()
            && recovered.lookup(id_for(&config, 1)).unwrap().is_some(),
        "frames below the hole stay published"
    );
    assert!(
        recovered.lookup(id_for(&config, 2)).unwrap().is_none(),
        "a frame in the next page above an unproven hole is not published"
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
    let (page, fill) = packed_page(config, offset, &frames_of(config, sequences, None));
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
fn write_full_packed_extent(log: &PartitionLog, config: &PartitionConfig) -> (u64, u64) {
    let extent = log.lease_live_extent(authority(config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let mut data = vec![0u8; (extent.end - extent.start) as usize];
    let mut fill = 0usize;
    let mut sequence = 0u64;
    loop {
        let frame = LiveFrame::new(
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
        frame
            .encode_into_at(&log_stream(config), extent.start, &mut data, fill)
            .unwrap();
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

/// A replay page that starts below a packed extent's rollover crosses the
/// extent's zero tail exactly as the open scan does (design §15.4).
///
/// A packed extent's last frame ends inside a page, so its unused tail is zero
/// padding up to the marker page at the next page boundary, never the block
/// layout's page-aligned frame table. The open scan (`recover_wal_replay`) and
/// the file seal cross that padding; the replay page scan must cross it too, or
/// a reopen whose stored front lies below the rollover refuses the page with
/// `replay position is not a frame boundary` (the rehearsal's cycle-1 open).
#[test]
fn a_replay_page_crosses_a_packed_extent_tail_into_the_successor() {
    let config = packed_extent_config();
    // A 64 B value packs many frames into one page; a 1 KiB value packs a
    // few. Both tails sit inside a page, and the rollover is the same.
    for (value_len, first_sequences, second_sequences) in [
        (
            None,
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
            vec![12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23],
        ),
        (Some(1024), vec![0, 1, 2], vec![3, 4, 5]),
    ] {
        let temp = tempdir::TempDir::new("packed-replay-tail").unwrap();
        let path = temp.path().join("stream");
        let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
        let first = frames_of(&config, &first_sequences, value_len);
        let second = frames_of(&config, &second_sequences, value_len);
        let (first_extent_end, first_end) = write_packed_extent_of(&log, &config, &first);
        let (second_extent_end, second_end) = write_packed_extent_of(&log, &config, &second);
        assert!(
            first_end < first_extent_end,
            "premise: the packed extent ends after its last frame"
        );
        assert!(
            second_extent_end > first_extent_end,
            "premise: the successor extent lies above the rollover"
        );
        log.persist_wal_through(log.appended_frontier()).unwrap();
        log.seal_ready_files().unwrap();
        drop(log);

        let recovered = recover(&path, &config);
        assert_eq!(
            recovered.appended_frontier(),
            second_end,
            "premise: the open scan crossed the tail and kept both extents"
        );
        let mut both = first.clone();
        both.extend(second.iter().cloned());
        // A stored stream front is a member offset or a batch end: `first_end`
        // is the end of the extent's last frame, and `first_extent_end - 8`
        // floors to the fragment floor below the rollover.
        for (from, expected) in [
            (0, both.clone()),
            (first_end, second.clone()),
            (first_extent_end - 8, second.clone()),
        ] {
            let page = recovered
                .replay_page_from_front(from, 256, usize::MAX, 0)
                .unwrap_or_else(|error| {
                    panic!(
                        "a replay page from {from} crosses the packed tail \
                         {first_end}..{first_extent_end} at value_len {value_len:?}: {error:?}"
                    )
                });
            let ids: Vec<_> = page
                .groups
                .into_iter()
                .flat_map(|group| group.receipts)
                .map(|receipt| receipt.id())
                .collect();
            let expected: Vec<_> = expected.iter().map(CompleteBatch::id).collect();
            assert_eq!(
                ids, expected,
                "replay from {from} keeps exactly the frames at or above the front, \
                 value_len {value_len:?}"
            );
        }
        let strict = recovered
            .replay_page(0, 256, usize::MAX, 0)
            .expect("the strict reader crosses the same packed tail");
        assert_eq!(
            strict.groups.len(),
            first.len() + second.len(),
            "the strict reader returns every frame of both extents"
        );
    }
}

/// The packed tail rule never accepts zero padding a marker does not prove.
///
/// A page rewrite that never landed leaves zeros between the written prefix and
/// a later landed page. Those frames were never released, so the scan must stop
/// with the corruption error instead of reading the later page: the rule is the
/// marker at the next page boundary, not "zero means padding".
#[test]
fn a_replay_page_refuses_unmarked_zero_padding() {
    let temp = tempdir::TempDir::new("packed-replay-hole").unwrap();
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
    // Page 1 is never written and holds no marker; page 2's frames landed.
    let later_fill = write_packed_page(
        &extent.segment.path,
        extent.segment.bytes,
        &config,
        extent.start + 2 * 4096,
        &[2, 3],
    );
    assert!(first_fill < 4096 && later_fill < 4096);
    let forged_end = extent.start + 2 * 4096 + later_fill as u64;
    // The forged scan end is above the hole the page rewrite left: without the
    // marker rule the scan would read the later page as the next frame.
    let page = log.replay_groups(
        ReplayStart {
            at: 0,
            end: forged_end,
            proof: StartProof::Walk,
            live: true,
        },
        forged_end,
        None,
        None,
        256,
        usize::MAX,
    );
    assert!(
        matches!(
            page,
            Err(StorageError::Invalid(
                "replay position is not a frame boundary"
            ))
        ),
        "unmarked zero padding is a hole, never a packed tail: {page:?}"
    );
}

/// A crash cut at the packed page rewrite replays exactly the acknowledged
/// frames, in WAL order, and never a frame above them.
///
/// Two page writes overlap (design §17.2), so a crash can leave page 1 landed
/// while the rewrite that would fill the rest of page 0 was still in flight.
/// The frames of page 1 were then never released: replay must return the
/// acknowledged prefix in operation order (the later value of a key is applied
/// after the earlier one, so no older value resurrects) and stop below the
/// unmarked padding.
#[test]
fn a_crash_cut_at_the_packed_page_rewrite_replays_only_the_acknowledged_frames() {
    let temp = tempdir::TempDir::new("packed-crash-cut").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let acknowledged = frames_of(&config, &[0, 1], Some(1024));
    let later = frames_of(&config, &[2, 3], Some(1024));
    let (page, fill) = packed_page(&config, extent.start, &acknowledged);
    let (later_page, later_fill) = packed_page(&config, extent.start + 4096, &later);
    assert!(fill < 4096 && later_fill < 4096);
    write_at(&extent.segment.path, extent.start % bytes, &page);
    write_at(
        &extent.segment.path,
        (extent.start + 4096) % bytes,
        &later_page,
    );
    let cut = extent.start + fill as u64;
    log.adopt_live_extent(authority(&config), extent.token, cut, false)
        .unwrap();
    drop(log);

    let recovered = recover(&path, &config);
    assert_eq!(
        recovered.appended_frontier(),
        cut,
        "the recovered end is the acknowledged prefix, not the landed page above it"
    );
    let page = recovered
        .replay_page_from_front(0, 256, usize::MAX, 0)
        .unwrap();
    let sequences: Vec<u64> = page
        .groups
        .iter()
        .map(|group| group.group.batches()[0].version().sequence)
        .collect();
    assert_eq!(
        sequences,
        vec![0, 1],
        "replay returns the acknowledged frames in WAL order and no landed frame above the cut"
    );
    assert_eq!(page.next, None, "no page follows the acknowledged prefix");
}

/// The tail crossing never passes the committed witness: a frame above the cut
/// stays out of the page even when the scan must cross a rolled-over extent.
#[test]
fn a_packed_tail_crossing_returns_every_recovered_frame() {
    let temp = tempdir::TempDir::new("packed-replay-witness").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let first = frames_of(&config, &[0, 1], None);
    let second = frames_of(&config, &[2, 3], None);
    let (first_extent_end, first_end) = write_packed_extent_of(&log, &config, &first);
    let (_, second_end) = write_packed_extent_of(&log, &config, &second);
    log.persist_wal_through(log.appended_frontier()).unwrap();
    log.seal_ready_files().unwrap();
    drop(log);

    let recovered = recover(&path, &config);
    assert_eq!(
        recovered.appended_frontier(),
        second_end,
        "premise: both extents recovered"
    );
    let page = recovered
        .replay_page_from_front(0, 256, usize::MAX, 0)
        .unwrap_or_else(|error| {
            panic!(
                "a replay page crosses the packed tail {first_end}..{first_extent_end}: {error:?}"
            )
        });
    let ids: Vec<_> = page
        .groups
        .into_iter()
        .flat_map(|group| group.receipts)
        .map(|receipt| receipt.id())
        .collect();
    let expected: Vec<_> = first
        .iter()
        .chain(second.iter())
        .map(CompleteBatch::id)
        .collect();
    assert_eq!(ids, expected, "the page returns every recovered frame");
    assert_eq!(page.next, None, "the page ends after every recovered frame");
}

/// Encode `batches` as exact packed frames contiguously from log offset `base`;
/// the run may span pages.
fn packed_run(config: &PartitionConfig, base: u64, batches: &[CompleteBatch]) -> Vec<u8> {
    let mut run = Vec::new();
    for batch in batches {
        let frame = LiveFrame::new(
            &shape(),
            vec![batch.clone()],
            config.batch_limits,
            config.group_limits,
        )
        .unwrap();
        let at = run.len();
        run.resize(at + frame.len(), 0);
        frame
            .encode_into_at(&log_stream(config), base, &mut run, at)
            .unwrap();
    }
    run
}

const BOUNDARY: &str = "replay position is not a frame boundary";

/// Scan one prepared live log through the replay page path with a forged end.
fn replay_scan(
    log: &PartitionLog,
    start: ReplayStart,
    bound: u64,
) -> Result<ReplayPage, StorageError> {
    log.replay_groups(start, bound, None, None, 256, usize::MAX)
}

/// A torn final page of a packed extent is a hole, never tail padding.
#[test]
fn a_torn_final_page_tail_is_refused() {
    let temp = tempdir::TempDir::new("packed-torn-final-page").unwrap();
    let config = packed_extent_config();
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let last_page = extent.end - 4096;
    let frames = frames_of(&config, &[0, 1], None);
    let (page, fill) = packed_page(&config, last_page, &frames);
    write_at(&extent.segment.path, last_page % bytes, &page);
    let tail = last_page + fill as u64;
    // The last page write tore: the zero header at `tail` is followed by a
    // nonzero block of the same page.
    write_at(&extent.segment.path, (tail + 512) % bytes, &[0x5a; 512]);
    assert_eq!(
        crate::distributed::group::packed::page_ceil(tail),
        extent.end,
        "premise: the zero header sits in the fragment's final page"
    );
    let page = replay_scan(
        &log,
        ReplayStart {
            at: last_page,
            end: extent.end,
            proof: StartProof::Resolved,
            live: true,
        },
        extent.end,
    );
    assert!(
        matches!(page, Err(StorageError::Invalid(BOUNDARY))),
        "a torn final page crosses no tail: {page:?}"
    );
}

/// The padding before the marker page must be zeros: a 512 B torn rewrite is
/// refused even when the marker itself is present.
#[test]
fn a_torn_page_before_the_marker_is_refused() {
    let temp = tempdir::TempDir::new("packed-torn-padding").unwrap();
    let config = packed_extent_config();
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let frames = frames_of(&config, &[0], None);
    let (page, fill) = packed_page(&config, extent.start, &frames);
    write_at(&extent.segment.path, extent.start % bytes, &page);
    let tail = extent.start + fill as u64;
    let marker = crate::distributed::group::packed::page_ceil(tail);
    let mut marker_page = [0u8; 4096];
    marker_page[..8].copy_from_slice(CrcFrame::skip_marker().as_ref());
    write_at(&extent.segment.path, marker % bytes, &marker_page);
    // A later block of the first page write persisted.
    write_at(&extent.segment.path, (tail + 512) % bytes, &[0x5a; 512]);
    let page = replay_scan(
        &log,
        ReplayStart {
            at: extent.start,
            end: marker,
            proof: StartProof::Resolved,
            live: true,
        },
        marker,
    );
    assert!(
        matches!(page, Err(StorageError::Invalid(BOUNDARY))),
        "nonzero padding before the marker is a hole: {page:?}"
    );
}

/// A forged `FF*8` page boundary is not a marker when the suffix is nonzero.
#[test]
fn a_marker_forgery_is_refused() {
    let temp = tempdir::TempDir::new("packed-marker-forgery").unwrap();
    let config = packed_extent_config();
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let frames = frames_of(&config, &[0], None);
    let (page, fill) = packed_page(&config, extent.start, &frames);
    write_at(&extent.segment.path, extent.start % bytes, &page);
    let tail = extent.start + fill as u64;
    let boundary = crate::distributed::group::packed::page_ceil(tail);
    // `FF*8` at the page boundary, but payload bytes follow it.
    let mut forgery = vec![0xffu8; 8];
    forgery.extend_from_slice(&[0x33; 64]);
    write_at(&extent.segment.path, boundary % bytes, &forgery);
    let page = replay_scan(
        &log,
        ReplayStart {
            at: extent.start,
            end: extent.end,
            proof: StartProof::Resolved,
            live: true,
        },
        extent.end,
    );
    assert!(
        matches!(page, Err(StorageError::Invalid(BOUNDARY))),
        "a forged marker does not prove a skip suffix: {page:?}"
    );
}

/// A crash cut inside a frame that crosses a page boundary is refused.
#[test]
fn a_cut_inside_a_frame_crossing_a_page_is_refused() {
    let temp = tempdir::TempDir::new("packed-crossing-frame").unwrap();
    let config = packed_extent_config();
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let frames = frames_of(&config, &[0, 1], None);
    let frame_len = LiveFrame::frame_len_for_batches(&frames[..1]).unwrap() as u64;
    // The first frame starts eight bytes below the page boundary.
    let start = extent.start + 4096 - 8;
    let run = packed_run(&config, start, &frames);
    write_at(&extent.segment.path, start % bytes, &run);
    assert!(start.is_multiple_of(8) && start + frame_len > extent.start + 4096);
    let page = replay_scan(
        &log,
        ReplayStart {
            at: start,
            end: extent.start + 4096,
            proof: StartProof::Resolved,
            live: true,
        },
        extent.start + 4096,
    );
    assert!(
        matches!(page, Err(StorageError::Invalid(BOUNDARY))),
        "a cut inside a crossing frame is not a page boundary: {page:?}"
    );
}

/// A packed fragment-end crossing is refused when the durable frontier has not
/// reached the successor extent, even when valid successor frames landed.
#[test]
fn a_recovery_fragment_end_crossing_below_the_durable_frontier_is_refused() {
    let temp = tempdir::TempDir::new("packed-frontier-refusal").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let (first_extent_end, first_end) = write_full_packed_extent(&log, &config);
    let (_, second_end) = write_packed_extent(&log, &config, &[1000, 1001]);
    assert_eq!(
        crate::distributed::group::packed::page_ceil(first_end),
        first_extent_end,
        "premise: the first extent ends in its full last page"
    );
    assert!(
        second_end > first_extent_end,
        "premise: successor frames landed above the fragment end"
    );
    // No persist: root synced_end and the live frontier are both below the
    // fragment end. The landed successor frames are not acknowledged.
    drop(log);
    let recovered = recover(&path, &config);
    assert_eq!(
        recovered.appended_frontier(),
        first_end,
        "recovery refuses the unproven fragment-end crossing"
    );
    assert!(
        recovered.recovery_found_hole(),
        "the landed successor frame is a hole above the recovered prefix"
    );
    assert!(
        recovered.lookup(id_for(&config, 1000)).unwrap().is_none(),
        "an unacknowledged successor frame is not published"
    );
}

/// A packed tail marker accepted above the persisted root is rewritten with its
/// zero suffix by the restart durability guard.
#[test]
fn a_packed_marker_above_the_root_is_rewritten_by_suffix_rewrite() {
    let temp = tempdir::TempDir::new("packed-marker-rewrite").unwrap();
    let config = packed_extent_config();
    let path = temp.path().join("stream");
    let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
    let (_, first_end) = write_packed_extent(&log, &config, &[0, 1]);
    let (_, second_end) = write_packed_extent(&log, &config, &[2, 3]);
    let marker = crate::distributed::group::packed::page_ceil(first_end);
    let fragment_end = (first_end / config.fragment_bytes + 1) * config.fragment_bytes;
    assert!(
        marker < fragment_end,
        "premise: the first extent has a skip marker inside its fragment"
    );
    // A live barrier syncs the files and advances LIVE_FRONTIER above the
    // fragment end; the persisted WAL root stays below the first marker.
    log.persist_appended().unwrap();
    drop(log);
    hook::install(Hook::default());
    let recovered =
        PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(())).unwrap();
    let events = hook::take().unwrap().events;
    assert_eq!(
        recovered.appended_frontier(),
        second_end,
        "recovery crosses the marker and keeps the successor frames"
    );
    let mut expected = vec![0u8; (fragment_end - marker) as usize];
    expected[..8].copy_from_slice(CrcFrame::skip_marker().as_ref());
    let rewritten = events
        .iter()
        .find(|event| matches!(event, Event::Write { offset, .. } if *offset == marker));
    let Some(Event::Write { bytes, .. }) = rewritten else {
        panic!("the packed tail marker above the persisted root was not rewritten: {events:?}");
    };
    assert_eq!(
        bytes, &expected,
        "the rewrite holds the skip marker and the zero suffix through the fragment end"
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event, Event::Sync { .. })),
        "the rewritten file is synced before recovery certifies it"
    );
}

/// An I/O error on packed padding, the marker, or the skip suffix fails
/// recovery instead of reading the tail as a hole.
#[test]
fn packed_tail_io_error_fails_recovery() {
    use crate::distributed::storage::wal_replay::RecoveryRead;

    for read in [
        RecoveryRead::PackedPadding,
        RecoveryRead::ScanHeader,
        RecoveryRead::SkipSuffix,
    ] {
        let temp = tempdir::TempDir::new("packed-recovery-eio").unwrap();
        let config = packed_extent_config();
        let path = temp.path().join("stream");
        let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
        let (_, first_end) = write_packed_extent(&log, &config, &[0, 1]);
        let (_, second_end) = write_packed_extent(&log, &config, &[2, 3]);
        let marker = crate::distributed::group::packed::page_ceil(first_end);
        log.persist_appended().unwrap();
        drop(log);
        let offset = match read {
            RecoveryRead::PackedPadding => first_end,
            RecoveryRead::ScanHeader => marker,
            RecoveryRead::SkipSuffix => marker + 8,
            _ => unreachable!("only the packed tail reads are tested"),
        };
        inject_read_fault(read, offset);
        let error = PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(()))
            .err()
            .unwrap_or_else(|| panic!("{read:?}: recovery accepted an I/O error"));
        assert!(
            matches!(&error, StorageError::Io(io) if io.raw_os_error() == Some(libc::EIO)),
            "{read:?}: {error}"
        );
        let recovered =
            PartitionLog::recover_live_sealed(&path, &config, metrics(), || Ok(())).unwrap();
        assert_eq!(recovered.appended_frontier(), second_end, "{read:?}");
        assert_eq!(recovered.receipt_count(), 4, "{read:?}");
    }
}

/// An I/O error in the packed tail seal scan is "not sealed", never a poisoned
/// stream, and a later kick seals the file.
#[test]
fn packed_tail_io_error_leaves_the_seal_not_sealed() {
    use crate::distributed::storage::wal_replay::RecoveryRead;

    for read in [
        RecoveryRead::PackedPadding,
        RecoveryRead::ScanHeader,
        RecoveryRead::SkipSuffix,
    ] {
        let temp = tempdir::TempDir::new("packed-seal-eio").unwrap();
        let config = packed_extent_config();
        let path = temp.path().join("stream");
        let log = PartitionLog::create_live(&path, config.clone(), &shape(), metrics()).unwrap();
        let (_, first_end) = write_packed_extent(&log, &config, &[0, 1]);
        let _ = write_packed_extent(&log, &config, &[2, 3]);
        let marker = crate::distributed::group::packed::page_ceil(first_end);
        log.persist_wal_through(log.appended_frontier()).unwrap();
        let offset = match read {
            RecoveryRead::PackedPadding => first_end,
            RecoveryRead::ScanHeader => marker,
            RecoveryRead::SkipSuffix => marker + 8,
            _ => unreachable!("only the packed tail reads are tested"),
        };
        inject_read_fault(read, offset);
        let error = log
            .seal_ready_files()
            .expect_err("the seal scan must fail with EIO");
        assert!(
            matches!(&error, StorageError::Io(io) if io.raw_os_error() == Some(libc::EIO)),
            "{read:?}: {error}"
        );
        assert!(
            log.state.lock().poison.is_none(),
            "{read:?}: an I/O error in the seal scan must not poison the stream"
        );
        assert!(
            log.file_retirement_state().0.is_empty(),
            "{read:?}: the failed seal installs nothing"
        );
        assert!(
            log.seal_ready_files().unwrap() >= 1,
            "{read:?}: the retried seal succeeds"
        );
    }
}

/// Recovery of an ordinary stream refuses a zero header below its durable
/// frontier: the packed tail rule never applies to an ordinary stream.
#[test]
fn recover_sealed_refuses_a_zero_header_on_an_ordinary_stream() {
    let temp = tempdir::TempDir::new("ordinary-zero-refusal").unwrap();
    let config = config(vec![3], 3);
    let path = temp.path().join("stream");
    let log = PartitionLog::create(&path, config.clone(), &shape(), metrics()).unwrap();
    let receipt = log
        .append_complete_batch(authority(&config), &batch(&config, 0))
        .unwrap();
    let through = log.state.lock().writer.as_ref().unwrap().position();
    log.persist_wal_through(through).unwrap();
    drop(log);
    // The only batch of the frame follows its 8-byte header.
    let frame_start = receipt.address().offset - 8;
    let file = OpenOptions::new()
        .write(true)
        .open(path.join(format!("wal_{:016x}", frame_start / config.wal_file_bytes)))
        .unwrap();
    file.write_all_at(&[0; 8], frame_start % config.wal_file_bytes)
        .unwrap();
    file.sync_all().unwrap();
    let error = match PartitionLog::recover_sealed(&path, &config, metrics()) {
        Ok(_) => panic!("a zero header below the durable frontier must fail recovery"),
        Err(error) => error,
    };
    assert!(
        matches!(&error, StorageError::Invalid(_)),
        "ordinary stream zero header: {error}"
    );
}

/// The packed tail rule is for live streams only: on an ordinary stream the
/// same zero header stays a lost skip marker.
#[test]
fn a_non_live_stream_does_not_cross_packed_padding() {
    let temp = tempdir::TempDir::new("packed-non-live").unwrap();
    let config = packed_extent_config();
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let bytes = extent.segment.bytes;
    let frames = frames_of(&config, &[0], None);
    let (page, fill) = packed_page(&config, extent.start, &frames);
    write_at(&extent.segment.path, extent.start % bytes, &page);
    let marker = crate::distributed::group::packed::page_ceil(extent.start + fill as u64);
    let mut marker_page = [0u8; 4096];
    marker_page[..8].copy_from_slice(CrcFrame::skip_marker().as_ref());
    write_at(&extent.segment.path, marker % bytes, &marker_page);
    let page = replay_scan(
        &log,
        ReplayStart {
            at: extent.start,
            end: marker,
            proof: StartProof::Resolved,
            live: false,
        },
        marker,
    );
    assert!(
        matches!(page, Err(StorageError::Invalid(BOUNDARY))),
        "a non-live stream treats packed padding as a hole: {page:?}"
    );
}
