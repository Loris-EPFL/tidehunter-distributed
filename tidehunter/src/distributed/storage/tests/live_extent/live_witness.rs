//! Owner recovery keeps the contiguous CRC-valid prefix and stops at a hole.
//!
//! A coordinator crash leaves valid frames that no receipt covered and a defect
//! with valid frames above it. Both are the owner's own scan, not a coordinator
//! cut.

use super::*;
use crate::distributed::storage::ReplayPage;

#[test]
fn a_replay_from_a_batch_end_starts_at_the_group_that_contains_it() {
    // One group frame holds two batches, and the coordinator's stored front is
    // a batch end, which lies inside the frame. Replay must start at the
    // group's own boundary: the strict page reader refuses the cursor, and the
    // front reader returns the whole group so no batch below the front is lost.
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (group, frame) = encoded(&config, vec![batch(&config, 0), batch(&config, 1)]);
    write(&extent, extent.start, &frame);
    let end = extent.start + frame.len() as u64;
    log.adopt_live_extent(authority(&config), extent.token, end, false)
        .unwrap();
    log.persist_live_progress().unwrap();
    let image = crash_image(&temp, "group-front-image");
    let recovered =
        PartitionLog::recover_live_sealed(&image, &config, metrics(), || Ok(())).unwrap();
    let receipts = expected(&config, &group, extent.start, frame.len());
    let inside = receipts[1].address().offset;
    assert!(
        inside > extent.start && inside < end && inside.is_multiple_of(8),
        "premise: the second batch starts inside the group frame at {inside}, frame {extent_start}..{end}",
        extent_start = extent.start
    );
    let error = recovered
        .replay_page(inside, 4, usize::MAX, 0)
        .expect_err("a cursor inside a group frame is not a replay boundary");
    assert!(
        matches!(error, StorageError::Invalid(_)),
        "the strict reader refuses the mid-group cursor: {error}"
    );
    let page = recovered
        .replay_page_from_front(inside, 4, usize::MAX, 0, None)
        .expect("a stored front replays from its group");
    assert_eq!(
        page.groups.len(),
        1,
        "the group that contains the front is returned whole"
    );
    assert_eq!(
        replayed_sequences(&page),
        vec![0, 1],
        "both batches of the containing group reach replay"
    );
}

/// Copy an owner-crashed stream image out of a live fixture, so a recovery
/// opens it without the writer that owns the original directory lock.
fn crash_image(temp: &tempdir::TempDir, name: &str) -> std::path::PathBuf {
    let image = temp.path().join(name);
    fs::create_dir(&image).unwrap();
    for entry in fs::read_dir(temp.path().join("stream")).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), image.join(entry.file_name())).unwrap();
        }
    }
    image
}

/// The batch sequence numbers a replay page returns, in stream order. A
/// dropped frame is visible even when two images hold the same group count.
fn replayed_sequences(page: &ReplayPage) -> Vec<u64> {
    page.groups
        .iter()
        .flat_map(|decoded| {
            decoded
                .group
                .batches()
                .iter()
                .map(|batch| batch.version().sequence)
        })
        .collect()
}

#[test]
fn recovery_keeps_the_contiguous_prefix_and_stops_at_a_hole() {
    // A coordinator crash leaves two shapes on the owner: (1) valid frames
    // that no receipt ever covered, and (2) a defect with valid frames above
    // it. Case 1 must be recovered and case 2 must stop at the defect: the
    // rule is the contiguous CRC-valid prefix, not the last acknowledged
    // position.
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    // K>1: three frames were in flight at the crash and none was adopted, so
    // every one of them is uncertain.
    let mut frame_at = Vec::new();
    let mut at = extent.start;
    for sequence in 0..3 {
        let (_group, frame) = encoded(&config, vec![batch(&config, sequence)]);
        assert_eq!(
            frame.len(),
            4096,
            "the fixture assumes one block per frame, got {} for sequence {sequence}",
            frame.len()
        );
        write(&extent, at, &frame);
        frame_at.push(at);
        at += frame.len() as u64;
    }
    let image = crash_image(&temp, "native-contiguous-image");
    let recovered =
        PartitionLog::recover_live_sealed(&image, &config, metrics(), || Ok(())).unwrap();
    let all = recovered.replay_page(0, 4, usize::MAX, 0).unwrap();
    assert_eq!(
        replayed_sequences(&all),
        vec![0, 1, 2],
        "recovery keeps every contiguous uncertain frame"
    );
    assert_eq!(all.groups.len(), 3, "one group per frame");
    assert_eq!(all.next, None, "the contiguous prefix is the whole stream");
    drop(recovered);

    // Case 2: corrupt the middle frame in the original stream and leave the
    // third CRC-valid. A second crash image then holds a hole below a valid
    // frame.
    let middle = frame_at[1];
    write(&extent, middle + 100, &[0x5a; 16]);
    let damaged = crash_image(&temp, "native-hole-image");
    let recovered =
        PartitionLog::recover_live_sealed(&damaged, &config, metrics(), || Ok(())).unwrap();
    let prefix = recovered.replay_page(0, 4, usize::MAX, 0).unwrap();
    assert_eq!(
        replayed_sequences(&prefix),
        vec![0],
        "a hole ends the scan, so the valid frames above it are dropped"
    );
    assert_eq!(prefix.groups.len(), 1, "only the prefix is replayed");
    assert_eq!(prefix.next, None, "the scan ends at the hole");
}
