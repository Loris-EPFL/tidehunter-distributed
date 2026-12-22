//! Committed-prefix witness bounds on the owner (design §6.2, tests 5/6/12/13).
//!
//! The coordinator's witness is the only thing that separates a committed
//! frame from a frame whose bytes are merely CRC-valid on the owner's disk.
//! These tests drive the real adoption and recovery paths with and without a
//! declaration and prove the three owner-side rules: adopt only up to the
//! witness, verify its receipt count and digest at that frontier, and never
//! replay a sealed frame above it.

use super::*;
use crate::distributed::nvmeof::live_storage::LiveCommitWitness;

fn digest_of(config: &PartitionConfig, group: &CompleteGroup, offset: u64, len: usize) -> [u8; 32] {
    expected(config, group, offset, len)
        .iter()
        .fold([0u8; 32], |digest, receipt| {
            extend_live_receipt_digest(digest, *receipt)
        })
}

fn witness(
    config: &PartitionConfig,
    extent: &LiveWriteExtent,
    committed_end: u64,
    receipt_count: u64,
    receipt_digest: [u8; 32],
) -> LiveCommitWitness {
    LiveCommitWitness {
        epoch: config.inventory.epoch,
        token: extent.token,
        start: extent.start,
        committed_end,
        receipt_count,
        receipt_digest,
    }
}

/// The digest and end of the first frame of a two-frame extent.
fn two_frames(config: &PartitionConfig, extent: &LiveWriteExtent) -> (u64, u64, [u8; 32]) {
    let (first_group, first_frame) = encoded(config, vec![batch(config, 0)]);
    write(extent, extent.start, &first_frame);
    let first_end = extent.start + first_frame.len() as u64;
    let (_, second_frame) = encoded(config, vec![batch(config, 1)]);
    write(extent, first_end, &second_frame);
    (
        first_end,
        first_end + second_frame.len() as u64,
        digest_of(config, &first_group, extent.start, first_frame.len()),
    )
}

#[test]
fn an_adoption_past_the_committed_witness_is_refused() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (first_end, second_end, digest) = two_frames(&config, &extent);
    let declared = witness(&config, &extent, first_end, 1, digest);
    // Adoption exactly to the witness publishes the first frame and verifies
    // the declared receipt tuple against the owner's own scan.
    let (adoption, _) = log
        .adopt_live_extent_witnessed(
            authority(&config),
            extent.token,
            first_end,
            false,
            Some(&declared),
        )
        .unwrap();
    assert_eq!(
        adoption.adopted_end, first_end,
        "the round must stop exactly at the witness"
    );
    assert_eq!(
        adoption.receipt_count, 1,
        "only the witnessed frame is adopted"
    );
    assert_eq!(
        adoption.receipt_digest, digest,
        "the adopted digest is the declared one"
    );
    // Asking for more than the witness is a protocol error, never a silent
    // truncation: the coordinator and the owner disagree about the cut.
    let error = log
        .adopt_live_extent_witnessed(
            authority(&config),
            extent.token,
            second_end,
            false,
            Some(&declared),
        )
        .expect_err("an adoption past the witness must be refused");
    assert!(
        error.to_string().contains("beyond the committed witness"),
        "unexpected refusal: {error}"
    );
    // The refused round published nothing: the second frame is still unadopted.
    let state = log.state.lock();
    let open = state
        .open_live_extent
        .as_ref()
        .expect("the extent stays open");
    assert_eq!(
        open.adoption.adopted_end, first_end,
        "a refused request must not advance the adopted frontier"
    );
}

#[test]
fn a_witness_digest_mismatch_is_refused_rather_than_truncated() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (first_end, _second_end, digest) = two_frames(&config, &extent);
    // Adopt the first frame without any declaration, as a live owner may.
    log.adopt_live_extent(authority(&config), extent.token, first_end, false)
        .unwrap();
    // The coordinator now claims the same frontier with another digest: its
    // committed prefix and the owner's do not describe the same bytes.
    let mut wrong = digest;
    wrong[0] ^= 0xff;
    let declared = witness(&config, &extent, first_end, 1, wrong);
    let error = log
        .adopt_live_extent_witnessed(
            authority(&config),
            extent.token,
            first_end,
            false,
            Some(&declared),
        )
        .expect_err("a digest mismatch must be refused");
    assert!(
        error
            .to_string()
            .contains("receipt count or digest differs from the committed witness"),
        "unexpected refusal: {error}"
    );
    // The correct tuple is accepted at the same frontier.
    let declared = witness(&config, &extent, first_end, 1, digest);
    let (adoption, _) = log
        .adopt_live_extent_witnessed(
            authority(&config),
            extent.token,
            first_end,
            false,
            Some(&declared),
        )
        .unwrap();
    assert_eq!(
        adoption.adopted_end, first_end,
        "the matching witness is accepted"
    );
}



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
    let page = recovered.replay_page_from_front(inside, 4, usize::MAX, 0)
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

use crate::distributed::storage::ReplayPage;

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
fn the_default_contract_recovers_the_contiguous_prefix_and_stops_at_a_hole() {
    // The default contract declares no witness, so a coordinator crash leaves
    // two shapes on the owner: (1) valid frames that no receipt ever covered,
    // and (2) a defect with valid frames above it. Case 1 must be recovered
    // and case 2 must stop at the defect: the native rule is the contiguous
    // CRC-valid prefix, not the last acknowledged position.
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
        "the default contract recovers every contiguous uncertain frame"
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
