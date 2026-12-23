//! The extent tail marker across a roll-over data break.
//!
//! The next extent's frames are reachable only through the marker, so the
//! rollover completes it before it writes them. A data break at the marker
//! fail-stops, and recovery keeps every confirmed frame.

use super::super::leased_tests::{Fixture, owner_read};
use super::super::{Client, LeasedSubmit};
use crate::distributed::codec::CompleteBatch;

use crate::distributed::group::LiveFrame;
use crate::distributed::group::packed;
use crate::distributed::storage::DurableBatch;
use crate::distributed::write_timeline::WriteTimeline;
use std::collections::BTreeMap;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

struct Scenario {
    fixture: Fixture,
    client: Client,
    released: Vec<(u64, crate::distributed::tcp::Receipts)>,
    batches: Vec<CompleteBatch>,
    closing_path: PathBuf,
    segment_bytes: u64,
    marker: u64,
}

impl Scenario {
    fn counters(&self) -> crate::distributed::nvmeof::live_metrics::LiveNvmeCounts {
        self.fixture.metrics.snapshot().counts
    }

    fn marker_bytes(&self) -> Vec<u8> {
        let mut bytes = vec![0u8; 4096];
        std::fs::File::open(&self.closing_path)
            .expect("owner WAL file")
            .read_exact_at(&mut bytes, self.marker % self.segment_bytes)
            .expect("read the marker block");
        bytes
    }

    fn receipts(&self) -> BTreeMap<u64, DurableBatch> {
        let mut receipts = BTreeMap::new();
        for (_, group) in &self.released {
            for receipt in group {
                receipts.insert(receipt.appended().version().sequence, *receipt);
            }
        }
        receipts
    }

    fn assert_all_readable(&self) {
        let receipts = self.receipts();
        assert_eq!(
            receipts.len(),
            self.batches.len(),
            "every confirmed batch has a receipt"
        );
        for batch in &self.batches {
            let receipt = receipts
                .get(&batch.version().sequence)
                .unwrap_or_else(|| panic!("batch {} has no receipt", batch.version().sequence));
            assert_reads_back(&self.fixture, batch, receipt);
        }
    }
}

fn submit_batch(client: &mut Client, batch: CompleteBatch) -> u64 {
    match client
        .submit_leased_group(1, vec![batch], &WriteTimeline::default(), 2, true, false)
        .expect("leased submission")
    {
        LeasedSubmit::Submitted(id) => id,
        LeasedSubmit::Deferred(_) => panic!("frame was deferred with spare capacity"),
    }
}

fn assert_reads_back(fixture: &Fixture, batch: &CompleteBatch, receipt: &DurableBatch) {
    let reference = batch
        .record_reference(receipt.appended().address(), 0)
        .expect("record reference");
    assert_eq!(
        owner_read(fixture, &reference),
        batch.mutations(),
        "batch {} does not read back",
        batch.version().sequence
    );
}

/// A writer whose closing extent is full and written, with the frame that
/// switches extents not yet submitted.
struct FullExtent {
    client: Client,
    released: Vec<(u64, crate::distributed::tcp::Receipts)>,
    /// The batches of the closing extent, in order.
    batches: Vec<CompleteBatch>,
    switch: Vec<CompleteBatch>,
    marker: u64,
}

fn fill_extent(fixture: &Fixture) -> FullExtent {
    let mut client = fixture.writer();
    client.leased_test_resume(true);
    client.leased_test_no_window(8);
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;
    let extent_bytes = fixture.config.partition.fragment_bytes;
    assert_eq!(extent_bytes, 6 * 4096, "the rollover fixture extent");
    let mut released = Vec::new();
    let mut batches = Vec::new();

    // One adopted warm-up frame establishes the extent and leaves a preleased
    // successor for the roll-over.
    let warmup = fixture.big_batch(0);
    batches.push(warmup.clone());
    submit_batch(&mut client, warmup);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the warm-up frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the warm-up frame is adopted");
    client
        .submit_leased_adoption(false)
        .expect("prelease the successor");
    client
        .wait_leased_adoption()
        .expect("the successor is harvested");
    assert!(
        client.live_leased.next.is_some(),
        "the successor grant is installed"
    );

    let mut sequence = 1u64;
    let closing_end = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .end;
    let mut closing_frame_batches = Vec::new();
    let probe = fixture.big_batch(sequence);
    let frame_len =
        LiveFrame::frame_len_for_batches(std::slice::from_ref(&probe)).expect("frame length");
    let total = usize::try_from(extent_bytes / frame_len as u64).expect("bounded count");
    assert!(total >= 4, "the fixture holds several frames");
    // Leave two slots plus the tail block: the closing frames leave room for
    // the marker, and a two-batch switch frame no longer fits.
    for _ in 1..total - 1 {
        let batch = fixture.big_batch(sequence);
        sequence += 1;
        closing_frame_batches.push(batch.clone());
        batches.push(batch);
    }
    let first = fixture.big_batch(sequence);
    sequence += 1;
    let second = fixture.big_batch(sequence);
    let switch = vec![first, second];
    for batch in &closing_frame_batches {
        submit_batch(&mut client, batch.clone());
    }
    // The roll-over waits for every slot and page write of the closing extent
    // before it writes the marker.
    client
        .drain_leased_flights(&mut released, None)
        .expect("the closing extent's writes settle");
    // The next frame does not fit and triggers the roll-over, whose marker
    // takes the partial tail block.
    let cursor = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .cursor();
    let marker = packed::page_ceil(cursor);
    assert!(
        marker < closing_end && marker + 4096 <= closing_end,
        "the marker block fits the closing extent: marker={marker} end={closing_end}"
    );
    FullExtent {
        client,
        released,
        batches,
        switch,
        marker,
    }
}

fn rollover_state(fixture: Fixture) -> Scenario {
    let FullExtent {
        mut client,
        released,
        mut batches,
        switch,
        marker,
    } = fill_extent(&fixture);
    let expected_closing_token = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .token;
    batches.extend(switch.iter().cloned());
    match client
        .submit_leased_group(1, switch, &WriteTimeline::default(), 2, true, false)
        .expect("leased switch submission")
    {
        LeasedSubmit::Submitted(_) => {}
        LeasedSubmit::Deferred(_) => panic!("switch frame was deferred with spare capacity"),
    }
    let (closing_path, segment_bytes) = {
        let closing = client
            .live_leased
            .closing
            .as_ref()
            .expect("a closing extent");
        assert_eq!(
            closing.lease.extent.token, expected_closing_token,
            "the closing extent is the one that wrote the marker"
        );
        (
            closing.lease.extent.segment.path.clone(),
            closing.lease.extent.segment.bytes,
        )
    };
    Scenario {
        fixture,
        client,
        released,
        batches,
        closing_path,
        segment_bytes,
        marker,
    }
}

/// A packed roll-over reaps its marker before it submits a frame of the next
/// extent, so no such frame is ever in flight beside an incomplete marker.
#[test]
fn packed_rollover_completes_the_marker_before_the_next_extent() {
    let mut scenario = rollover_state(Fixture::new(6 * 4096));
    assert_eq!(scenario.counters().leased_skip_markers, 1);
    assert!(
        scenario
            .client
            .live_leased
            .slots
            .iter()
            .all(|slot| slot.frame_len != 0),
        "the marker is still in flight after the switch"
    );
    scenario
        .client
        .close_leased_extent(&mut scenario.released, None)
        .expect("the close succeeds");
    scenario.assert_all_readable();
}

/// A data break at the marker write fail-stops the roll-over, and the owner's
/// recovery keeps every confirmed frame of the closing extent.
#[test]
fn a_data_break_at_the_marker_keeps_every_confirmed_frame() {
    let fixture = Fixture::new(6 * 4096);
    let FullExtent {
        mut client,
        released,
        batches,
        switch,
        ..
    } = fill_extent(&fixture);
    assert_eq!(
        released.len(),
        batches.len(),
        "every closing frame is confirmed before the roll-over"
    );
    // The first submission of the roll-over is the marker.
    client.leased_test_fail_submit(libc::ENODEV);
    let error =
        match client.submit_leased_group(1, switch, &WriteTimeline::default(), 2, true, false) {
            Err(error) => error,
            Ok(_) => panic!("a data break at the marker fail-stops"),
        };
    assert!(
        error.to_string().contains("reopen required"),
        "the refusal asks for a reopen: {error}"
    );
    drop(client);
    let mut recovery = fixture.client();
    recovery
        .fence_to(2, Vec::new())
        .expect("fence the dead coordinator");
    let log = fixture
        .node
        .inventory
        .lock()
        .live_recovery_log(2, 1)
        .expect("recover the owner log")
        .expect("a recovered log");
    for (_, receipts) in &released {
        let sequence = receipts[0].appended().version().sequence;
        let batch = &batches[usize::try_from(sequence).expect("bounded batch count")];
        let reference = batch
            .record_reference(receipts[0].appended().address(), 0)
            .expect("record reference");
        assert_eq!(
            log.read_record(&reference)
                .expect("a confirmed write survives"),
            batch.mutations()[0],
            "batch {sequence}"
        );
    }
}

/// A roll-over closes cleanly and every confirmed batch reads back, whether the
/// next extent is in the same file or starts a new one.
#[test]
fn a_rollover_closes_mid_file_and_at_a_file_end() {
    for fixture in [Fixture::new(6 * 4096), Fixture::new_at_file_end(6 * 4096)] {
        let mut scenario = rollover_state(fixture);
        scenario
            .client
            .close_leased_extent(&mut scenario.released, None)
            .expect("the close succeeds");
        scenario.assert_all_readable();
    }
}

/// The owner already applied the closing roll-over, but its reply died with
/// the session. The resume must not write the closed extent (whose WAL file may
/// already be sealed), and the closed summary settles its slots.
#[test]
fn close_done_with_lost_reply_then_break_skips_closed_extent() {
    for at_file_end in [false, true] {
        let fixture = if at_file_end {
            Fixture::new_at_file_end(6 * 4096)
        } else {
            Fixture::new(6 * 4096)
        };
        let mut scenario = rollover_state(fixture);
        let closing = scenario
            .client
            .live_leased
            .closing
            .as_ref()
            .expect("a closing extent");
        let (epoch, token, cursor) = (
            closing.lease.extent.segment.epoch,
            closing.lease.extent.token,
            closing.cursor(),
        );
        let marker_before = scenario.marker_bytes();
        let closed = scenario
            .client
            .adopt_live_extent(epoch, token, cursor, true)
            .expect("the owner closes the closing extent");
        assert!(
            closed.adoption.closed,
            "at_file_end={at_file_end}: the owner reports the extent closed"
        );
        scenario
            .client
            .leased_test_mark_closing_close_in_flight(epoch, token, cursor);
        scenario.client.fail_connection_for_test();
        scenario
            .client
            .progress_session()
            .expect("the session break resumes");
        assert_eq!(
            scenario.marker_bytes(),
            marker_before,
            "at_file_end={at_file_end}: the closed marker was not written again"
        );
        scenario
            .client
            .close_leased_extent(&mut scenario.released, None)
            .expect("the close succeeds after the lost reply");
        scenario.assert_all_readable();
    }
}
