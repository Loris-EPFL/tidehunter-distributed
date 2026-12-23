//! Unretired file cap on the owner's rollover path.
use super::*;
use std::os::unix::fs::FileExt;

/// Unretired file cap of the fixture.
const CAP: u64 = 8;

#[test]
fn adopt_with_lease_next_at_the_cap_is_refused_before_applying_the_adoption() {
    let temp = tempdir::TempDir::new("current-file-cap-adopt").unwrap();
    let (config, node) = super::live_fencing::open_live(temp.path());
    node.stop_file_preparers_for_test();
    let log = node.inventory.lock().active(1).unwrap();
    log.set_file_cap_for_test(CAP);
    let last = CAP - 1;
    let wal_file = config.partition.wal_file_bytes;
    let fragment = config.partition.fragment_bytes;
    log.prepare_files_for_test(last - 1);
    // Place the allocator at the second fragment of the last allowed file, so
    // the next grant after closing it would start past the cap.
    log.set_live_position_for_test(last * wal_file + fragment, last - 1);
    // Grant directly so the lease reply does not trigger a preparer that
    // would try to seal the empty files of this boundary fixture.
    let leased = node
        .control_context
        .lease_live_published(1, None, inventory::InlineExport::Lease)
        .unwrap();
    assert_eq!(
        leased.extent.segment.file_index, last,
        "the lease is in the last allowed file"
    );
    assert_eq!(
        leased.extent.start,
        last * wal_file + fragment,
        "the lease is the last fragment of the last allowed file"
    );
    // The lease reply triggers a fresh preparer, and the background syncer
    // scans the open extent. Stop the preparer and write the boundary marker
    // immediately so the empty extent is valid for any background scan.
    node.stop_file_preparers_for_test();
    let mut skip = [0; 4096];
    skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
    fs::OpenOptions::new()
        .write(true)
        .open(&leased.extent.segment.path)
        .unwrap()
        .write_all_at(&skip, leased.extent.start % leased.extent.segment.bytes)
        .unwrap();
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        super::command(
            &node,
            1,
            Request::AdoptLiveExtent {
                epoch: 1,
                token: leased.extent.token,
                through: leased.extent.start,
                close: true,
                lease_next: true,
            },
            4096,
            &completed,
        )
        .is_ok()
    );
    let response = super::receive(&completions, 1).response;
    let Err(error) = response else {
        panic!("expected the rollover past the cap to be refused");
    };
    assert!(
        error.is_current_file_cap_exhausted(),
        "the rollover past the cap is refused: {error}"
    );
    assert_eq!(error.kind(), io::ErrorKind::OutOfMemory);
    // The refusal left the adoption unapplied: a non-closing adopt still sees
    // the extent open.
    let Response::LiveAdopted(open) = super::live_fencing::extent_exchange(
        &node,
        Request::AdoptLiveExtent {
            epoch: 1,
            token: leased.extent.token,
            through: leased.extent.start,
            close: false,
            lease_next: false,
        },
    ) else {
        panic!("expected adoption");
    };
    assert!(
        !open.adoption.closed,
        "the extent is still open after the refused rollover"
    );
    // The same extent can still be closed without a rollover.
    let Response::LiveAdopted(adopted) = super::live_fencing::extent_exchange(
        &node,
        Request::AdoptLiveExtent {
            epoch: 1,
            token: leased.extent.token,
            through: leased.extent.start,
            close: true,
            lease_next: false,
        },
    ) else {
        panic!("expected adoption");
    };
    assert!(
        adopted.next.is_none(),
        "the extent was still open after the refused rollover"
    );
}
