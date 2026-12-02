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
fn a_sealed_replay_stops_at_the_witness() {
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (first_end, second_end, _digest) = two_frames(&config, &extent);
    // Both frames are acknowledged and the owner's frontier is durable before
    // the crash image: the unreplayed suffix would be adopted today.
    log.adopt_live_extent(authority(&config), extent.token, second_end, false)
        .unwrap();
    log.persist_live_progress().unwrap();
    let image = temp.path().join("witness-image");
    fs::create_dir(&image).unwrap();
    for entry in fs::read_dir(temp.path().join("stream")).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), image.join(entry.file_name())).unwrap();
        }
    }
    let recovered =
        PartitionLog::recover_live_sealed(&image, &config, metrics(), || Ok(())).unwrap();
    let all = recovered.replay_page(0, 3, usize::MAX, 0).unwrap();
    assert_eq!(all.groups.len(), 2, "the recovery image holds both frames");
    // The symmetric case: when both frames were committed (the reply was lost,
    // not the commit), the cut includes both and recovery publishes both.
    let committed = recovered
        .replay_page_through(0, 3, usize::MAX, 0, Some(second_end))
        .unwrap();
    assert_eq!(
        committed.groups.len(),
        2,
        "a committed frame above the owner's last adoption is recovered, not dropped"
    );
    // The coordinator's cut is the first frame: the second frame's bytes are
    // valid but were never committed, so the replay must not return them.
    let cut = recovered
        .replay_page_through(0, 3, usize::MAX, 0, Some(first_end))
        .unwrap();
    assert_eq!(
        cut.groups.len(),
        1,
        "the replay cut excludes the uncommitted frame"
    );
    assert_eq!(cut.next, None, "the replay ends at the witness");
    // A witness inside a frame is corruption, not a truncation point.
    let error = recovered
        .replay_page_through(0, 3, usize::MAX, 0, Some(first_end + 8))
        .expect_err("a mid-frame witness must be refused");
    assert!(
        matches!(error, StorageError::Invalid(_)),
        "unexpected replay error: {error}"
    );
}

#[test]
fn an_empty_witness_excludes_a_crc_valid_frame_from_before_the_first_commit() {
    // A CRC-valid frame on the owner with no adoption and no frontier is
    // exactly what a coordinator crash before its first commit leaves behind.
    let (temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)]);
    write(&extent, extent.start, &frame);
    let image = temp.path().join("empty-witness-image");
    fs::create_dir(&image).unwrap();
    for entry in fs::read_dir(temp.path().join("stream")).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), image.join(entry.file_name())).unwrap();
        }
    }
    let recovered =
        PartitionLog::recover_live_sealed(&image, &config, metrics(), || Ok(())).unwrap();
    let legacy = recovered.replay_page(0, 3, usize::MAX, 0).unwrap();
    assert_eq!(
        legacy.groups.len(),
        1,
        "the owner's own scan sees the CRC-valid frame"
    );
    let cut = recovered
        .replay_page_through(0, 3, usize::MAX, 0, Some(extent.start))
        .unwrap();
    assert!(
        cut.groups.is_empty(),
        "a witnessed-empty extent excludes the never-committed frame"
    );
    assert_eq!(cut.next, None, "the replay ends at the empty witness");
}
