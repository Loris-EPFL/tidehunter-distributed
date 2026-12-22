//! The extent tail marker across a roll-over data break.
//!
//! A marker is a write like any other: when the data queue is lost, its bytes
//! and its completion are lost too. The resume must resend it at its recorded
//! offset, after the closing extent's frames and before the next extent's, and
//! settle its slot only after the resend completed.

use super::super::leased_tests::{Fixture, owner_read};
use super::super::{Client, LeasedSubmit};
use super::RetainedBytes;
use crate::distributed::codec::CompleteBatch;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::group::LiveFrame;
use crate::distributed::group::packed;
use crate::distributed::remote_db::FramePacking;
use crate::distributed::storage::DurableBatch;
use crate::distributed::write_timeline::WriteTimeline;
use std::collections::BTreeMap;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

struct Scenario {
    fixture: Fixture,
    client: Client,
    released: Vec<(u64, Vec<DurableBatch>)>,
    batches: Vec<CompleteBatch>,
    closing_token: [u8; 16],
    current_token: [u8; 16],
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

    /// The closing frames and the marker are separate writes with no order
    /// between them, so the marker can land first.
    fn closing_extent_landed(&self) -> bool {
        let marker = crate::crc::CrcFrame::skip_marker();
        if self.marker_bytes().get(..8) != Some(marker.as_ref()) {
            return false;
        }
        // A packed roll-over settles every closing write before the marker.
        if self.client.frame_packing.is_pack() {
            return true;
        }
        let start = self
            .client
            .live_leased
            .closing
            .as_ref()
            .expect("a closing extent")
            .lease
            .extent
            .start;
        let mut bytes = vec![0u8; usize::try_from(self.marker - start).expect("bounded extent")];
        std::fs::File::open(&self.closing_path)
            .expect("owner WAL file")
            .read_exact_at(&mut bytes, start % self.segment_bytes)
            .expect("read the closing frames");
        let mut offset = 0;
        while offset < bytes.len() {
            // Unwritten blocks are zero, which parses as an empty frame.
            match crate::crc::CrcFrame::read_from_slice(&bytes, offset) {
                Ok(payload) if !payload.is_empty() => {
                    offset = (offset + 8 + payload.len()).next_multiple_of(4096);
                }
                _ => return false,
            }
        }
        true
    }

    fn wait_marker_landed(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if self.closing_extent_landed() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the closing frames and marker never reached the owner file"
            );
            // Enter the ring without harvesting the marker's completion: the
            // bytes land while the slot remains owed its CQE.
            let _ = self.client.wait_leased_flights();
            std::thread::yield_now();
        }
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

fn write_file_bytes(path: &std::path::Path, offset: u64, bytes: &[u8]) {
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("owner WAL file")
        .write_all_at(bytes, offset)
        .expect("tear the owner WAL region");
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

fn rollover_state(fixture: Fixture, packing: FramePacking) -> Scenario {
    rollover_state_with(fixture, packing, |_| {})
}

fn rollover_state_with(
    fixture: Fixture,
    packing: FramePacking,
    before_switch: impl FnOnce(&mut Client),
) -> Scenario {
    let mut client = fixture.writer();
    client.set_frame_packing(packing);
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
    let warmup = match packing {
        FramePacking::Off => fixture.batch(0),
        FramePacking::Pack => fixture.big_batch(0),
    };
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
    let switch_batches = match packing {
        FramePacking::Off => {
            for _ in 0..2 {
                let batch = fixture.big_batch(sequence);
                sequence += 1;
                closing_frame_batches.push(batch.clone());
                batches.push(batch);
            }
            vec![fixture.big_batch(sequence)]
        }
        FramePacking::Pack => {
            let probe = fixture.big_batch(sequence);
            let frame_len = LiveFrame::exact_frame_len_for_batches(std::slice::from_ref(&probe))
                .expect("frame length");
            let total = usize::try_from(extent_bytes / frame_len as u64).expect("bounded count");
            assert!(total >= 4, "the packed fixture holds several frames");
            // Leave two slots plus the tail block: the closing frames leave
            // room for the marker, and a two-batch switch frame no longer fits.
            for _ in 1..total - 1 {
                let batch = fixture.big_batch(sequence);
                sequence += 1;
                closing_frame_batches.push(batch.clone());
                batches.push(batch);
            }
            let first = fixture.big_batch(sequence);
            sequence += 1;
            let second = fixture.big_batch(sequence);
            vec![first, second]
        }
    };
    for batch in &closing_frame_batches {
        submit_batch(&mut client, batch.clone());
    }
    if packing.is_pack() || fixture.config.partition.wal_file_bytes == extent_bytes {
        // A packed roll-over waits for every slot and page write of the
        // closing extent to settle before it writes the marker; a file-end
        // roll-over also waits because the successor binds another namespace.
        // Drain them so the switch is not deferred.
        client
            .drain_leased_flights(&mut released, None)
            .expect("the closing extent's write settle");
    }
    // Frames are in flight; the next frame does not fit and triggers the
    // roll-over, whose marker takes the partial tail block.
    let cursor = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .cursor();
    let marker = if packing.is_pack() {
        packed::page_ceil(cursor)
    } else {
        cursor
    };
    assert!(
        marker < closing_end && marker + 4096 <= closing_end,
        "the marker block fits the closing extent: marker={marker} end={closing_end}"
    );
    let expected_closing_token = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .token;
    batches.extend(switch_batches.iter().cloned());
    before_switch(&mut client);
    match client
        .submit_leased_group(1, switch_batches, &WriteTimeline::default(), 2, true, false)
        .expect("leased switch submission")
    {
        LeasedSubmit::Submitted(_) => {}
        LeasedSubmit::Deferred(_) => panic!("switch frame was deferred with spare capacity"),
    }
    let (closing_token, closing_path, segment_bytes) = {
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
            closing.lease.extent.token,
            closing.lease.extent.segment.path.clone(),
            closing.lease.extent.segment.bytes,
        )
    };
    let current_token = client
        .live_leased
        .current
        .as_ref()
        .expect("the new current extent")
        .lease
        .extent
        .token;
    Scenario {
        fixture,
        client,
        released,
        batches,
        closing_token,
        current_token,
        closing_path,
        segment_bytes,
        marker,
    }
}

fn prepare(fixture: Fixture, packing: FramePacking, second_break: bool) -> Scenario {
    let mut scenario = rollover_state(fixture, packing);
    scenario.wait_marker_landed();
    // Lose the marker bytes. Its completion dies with the data queue below.
    write_file_bytes(
        &scenario.closing_path,
        scenario.marker % scenario.segment_bytes,
        &vec![0u8; 4096],
    );
    if second_break {
        scenario.client.leased_test_fail_marker_rewrite_once();
    }
    scenario.client.leased_test_fail_submit(libc::ENODEV);
    let next = scenario
        .fixture
        .big_batch(u64::try_from(scenario.batches.len()).expect("bounded batch count"));
    scenario.batches.push(next.clone());
    submit_batch(&mut scenario.client, next);
    scenario
}

/// A frame of the next extent is reachable only through the tail marker of the
/// previous one, so it is not confirmed before that marker completed, while
/// the frames of the closing extent are. A client death while the marker is
/// lost therefore loses no confirmed write.
#[test]
fn next_extent_frame_is_not_confirmed_before_the_tail_marker() {
    for client_dies in [false, true] {
        let mut scenario = rollover_state_with(
            Fixture::new(DurabilityTier::Native, 6 * 4096),
            FramePacking::Off,
            |client| {
                // The switch submits the marker first: it takes the next id.
                let marker = client.live_leased.next_flight_id + 1;
                client.leased_test_hold_completions(&[marker]);
            },
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while scenario
            .client
            .live_leased
            .slots
            .iter()
            .any(|slot| slot.frame_len != 0 && !slot.completed)
        {
            assert!(
                Instant::now() < deadline,
                "the frame writes never completed"
            );
            scenario
                .client
                .wait_leased_flights()
                .expect("wait for the frame writes");
            scenario
                .client
                .progress_leased_flights(&mut scenario.released, None)
                .expect("harvest the frame writes");
        }
        assert_eq!(
            scenario.receipts().into_keys().collect::<Vec<_>>(),
            vec![0, 1, 2],
            "only the closing extent's frames are confirmed"
        );

        if !client_dies {
            scenario.client.leased_test_release_held();
            scenario
                .client
                .close_leased_extent(&mut scenario.released, None)
                .expect("the close succeeds once the marker completed");
            scenario.assert_all_readable();
            continue;
        }
        // The marker never lands: tear it and drop the client.
        scenario.wait_marker_landed();
        write_file_bytes(
            &scenario.closing_path,
            scenario.marker % scenario.segment_bytes,
            &vec![0u8; 4096],
        );
        let confirmed = scenario.receipts();
        let Scenario {
            fixture,
            client,
            batches,
            ..
        } = scenario;
        drop(client);
        let mut recovery = fixture.client();
        recovery.fence_to(2).expect("fence the dead coordinator");
        let log = fixture
            .node
            .inventory
            .lock()
            .live_recovery_log(2, 1)
            .expect("recover the owner log")
            .expect("a recovered log");
        for (sequence, receipt) in confirmed {
            let batch = &batches[usize::try_from(sequence).expect("bounded batch count")];
            let reference = batch
                .record_reference(receipt.appended().address(), 0)
                .expect("record reference");
            assert_eq!(
                log.read_record(&reference)
                    .expect("a confirmed write survives"),
                batch.mutations()[0],
                "batch {sequence}"
            );
        }
    }
}

/// A packed roll-over reaps its marker before it submits a frame of the next
/// extent, so no such frame is ever in flight beside an incomplete marker.
#[test]
fn packed_rollover_completes_the_marker_before_the_next_extent() {
    let mut scenario = rollover_state(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        FramePacking::Pack,
    );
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

/// (a) A data break during a roll-over with a lost marker and next-extent
/// frames in flight: the marker is resent in order, the close succeeds and
/// every confirmed batch reads back.
#[test]
fn lost_marker_is_rewritten_in_order_and_the_close_succeeds() {
    let packing = FramePacking::Off;
    let mut scenario = prepare(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        packing,
        false,
    );
    assert_eq!(
        scenario.counters().resume_attempts,
        1,
        "{packing:?}: one resume attempt"
    );
    let rewrites = scenario.client.leased_test_rewrites();
    let marker_index = rewrites
        .iter()
        .position(|(token, start, len, _)| {
            *token == scenario.closing_token && *start == scenario.marker && *len == 4096
        })
        .unwrap_or_else(|| panic!("{packing:?}: the marker was not resent"));
    assert!(
        marker_index > 0,
        "{packing:?}: the closing extent's frames precede the marker"
    );
    assert!(
        rewrites[..marker_index]
            .iter()
            .all(|(token, _, _, _)| *token == scenario.closing_token),
        "{packing:?}: no next-extent frame is resent before the marker"
    );
    assert!(
        rewrites[marker_index + 1..]
            .iter()
            .all(|(token, _, _, _)| *token == scenario.current_token),
        "{packing:?}: all next-extent frames are resent after the marker"
    );
    assert!(
        rewrites[marker_index + 1..]
            .iter()
            .any(|(token, _, _, _)| *token == scenario.current_token),
        "{packing:?}: the next-extent frame is resent"
    );
    let marker = scenario.marker_bytes();
    assert_eq!(
        &marker[..8],
        crate::crc::CrcFrame::skip_marker().as_ref(),
        "{packing:?}: the marker header was rewritten"
    );
    assert!(
        marker[8..].iter().all(|byte| *byte == 0),
        "{packing:?}: the marker body is zero"
    );
    scenario
        .client
        .close_leased_extent(&mut scenario.released, None)
        .expect("the close succeeds after the marker rewrite");
    scenario.assert_all_readable();
}

/// (b) The same loss, then the owner fences and recovers the log from disk in
/// the same process: the rewritten marker lets recovery reach every confirmed
/// batch in the next extent. This is a recovery check, not a process restart.
#[test]
fn lost_marker_then_owner_recovery_loses_nothing_confirmed() {
    let packing = FramePacking::Off;
    let mut scenario = prepare(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        packing,
        false,
    );
    scenario
        .client
        .drain_leased_flights(&mut scenario.released, None)
        .expect("the confirmed frames release after the resume");
    let map = scenario.receipts();
    assert_eq!(
        map.len(),
        scenario.batches.len(),
        "{packing:?}: every batch was confirmed before the crash"
    );
    let batches = scenario.batches.clone();
    let fixture = scenario.fixture;
    drop(scenario.client);
    let mut recovered = fixture.client();
    recovered.fence_to(2).expect("fence the restarted owner");
    let log = fixture
        .node
        .inventory
        .lock()
        .live_recovery_log(2, 1)
        .expect("recover the owner log")
        .expect("a recovered log");
    for batch in &batches {
        let receipt = map
            .get(&batch.version().sequence)
            .expect("every batch has a receipt");
        let reference = batch
            .record_reference(receipt.appended().address(), 0)
            .expect("record reference");
        assert_eq!(
            log.read_record(&reference).expect("recovered record"),
            batch.mutations()[0],
            "{packing:?}: batch {} is lost after restart",
            batch.version().sequence
        );
    }
    assert_eq!(
        log.receipt_count(),
        batches.len(),
        "{packing:?}: recovery keeps every confirmed batch"
    );
}

/// (c) A second break while the marker is being rewritten: the marker is
/// retried, its slot settles only after the successful rewrite, and the close
/// still succeeds with every batch readable.
#[test]
fn second_break_while_rewriting_the_marker_recovers() {
    let packing = FramePacking::Off;
    let mut scenario = prepare(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        packing,
        true,
    );
    assert_eq!(
        scenario.counters().resume_attempts,
        2,
        "{packing:?}: the injected marker break took a second attempt"
    );
    let rewrites = scenario.client.leased_test_rewrites();
    let marker_rewrites: Vec<(u64, usize)> = rewrites
        .iter()
        .filter(|(token, start, len, _)| {
            *token == scenario.closing_token && *start == scenario.marker && *len == 4096
        })
        .map(|(_, start, len, _)| (*start, *len))
        .collect();
    assert_eq!(
        marker_rewrites,
        vec![(scenario.marker, 4096)],
        "{packing:?}: the marker was rewritten once successfully"
    );
    {
        let client = &scenario.client;
        for slot in client.live_leased.slots.iter() {
            if slot.frame_len == 0 {
                assert!(
                    slot.completed,
                    "{packing:?}: the marker slot settles only after its rewrite completes"
                );
            }
        }
    }
    scenario
        .client
        .close_leased_extent(&mut scenario.released, None)
        .expect("the close succeeds after the retried marker rewrite");
    scenario.assert_all_readable();
}

/// Packed default layout: the marker's completion is lost while
/// `write_leased_skip` waits in its own drain. Resume rewrites the marker
/// bytes, drops its retained entry, and the later close succeeds.
#[test]
fn packed_marker_completion_lost_during_drain_is_rewritten() {
    let mut scenario = rollover_state_with(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        FramePacking::Pack,
        |client| client.leased_test_fail_write(-libc::ENODEV),
    );
    let marker = scenario.marker_bytes();
    assert_eq!(
        &marker[..8],
        crate::crc::CrcFrame::skip_marker().as_ref(),
        "the marker header was rewritten after the lost completion"
    );
    assert!(
        marker[8..].iter().all(|byte| *byte == 0),
        "the marker body is zero"
    );
    assert!(
        scenario
            .client
            .leased_test_rewrites()
            .iter()
            .any(|(token, start, len, _)| {
                *token == scenario.closing_token && *start == scenario.marker && *len == 4096
            }),
        "the marker was not rewritten"
    );
    assert!(
        !scenario
            .client
            .live_leased
            .retained
            .iter()
            .any(|frame| matches!(&frame.payload, RetainedBytes::Skip)),
        "the rewritten marker stayed in the retained list"
    );
    scenario
        .client
        .close_leased_extent(&mut scenario.released, None)
        .expect("the close succeeds after the marker rewrite");
    scenario.assert_all_readable();
}

/// A marker whose own completion was harvested is already on disk: the
/// common marker-only drain drops its retained entry at once, so no later
/// close/resume rewrites it.
#[test]
fn completed_marker_is_dropped_before_close() {
    let cases = [
        (
            Fixture::new(DurabilityTier::Native, 6 * 4096),
            FramePacking::Pack,
        ),
        (
            Fixture::new_at_file_end(DurabilityTier::Native, 6 * 4096),
            FramePacking::Off,
        ),
        (
            Fixture::new_at_file_end(DurabilityTier::Native, 6 * 4096),
            FramePacking::Pack,
        ),
    ];
    for (fixture, packing) in cases {
        let mut scenario = rollover_state(fixture, packing);
        assert!(
            !scenario
                .client
                .live_leased
                .retained
                .iter()
                .any(|frame| frame.token == scenario.closing_token
                    && matches!(frame.payload, RetainedBytes::Skip)),
            "{packing:?}: a completed marker stayed retained"
        );
        scenario
            .client
            .close_leased_extent(&mut scenario.released, None)
            .expect("the close succeeds");
        scenario.assert_all_readable();
    }
}

/// The owner already applied the closing roll-over, but its reply died with
/// the session. A later data break must not rewrite the closed extent (whose
/// WAL file may already be sealed), and the closed summary settles its slots.
#[test]
fn close_done_with_lost_reply_then_break_skips_closed_extent() {
    for at_file_end in [false, true] {
        let fixture = if at_file_end {
            Fixture::new_at_file_end(DurabilityTier::Native, 6 * 4096)
        } else {
            Fixture::new(DurabilityTier::Native, 6 * 4096)
        };
        let mut scenario = rollover_state(fixture, FramePacking::Off);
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
        scenario.wait_marker_landed();
        let marker_before = scenario.marker_bytes();
        let closed = scenario
            .client
            .adopt_live_extent(epoch, token, cursor, true, false)
            .expect("the owner closes the closing extent");
        assert!(
            closed.adoption.closed,
            "at_file_end={at_file_end}: the owner reports the extent closed"
        );
        scenario
            .client
            .leased_test_mark_closing_close_in_flight(epoch, token, cursor);
        scenario.client.leased_test_fail_submit(libc::ENODEV);
        let next = scenario
            .fixture
            .big_batch(u64::try_from(scenario.batches.len()).expect("bounded batch count"));
        scenario.batches.push(next.clone());
        submit_batch(&mut scenario.client, next);
        let rewrites = scenario.client.leased_test_rewrites();
        assert!(
            !rewrites
                .iter()
                .any(|(rewritten, _, _, _)| *rewritten == token),
            "at_file_end={at_file_end}: resume rewrote a closed extent"
        );
        assert_eq!(
            scenario.marker_bytes(),
            marker_before,
            "at_file_end={at_file_end}: the closed marker was not rewritten"
        );
        scenario
            .client
            .close_leased_extent(&mut scenario.released, None)
            .expect("the close succeeds after the lost reply");
        scenario.assert_all_readable();
    }
}

/// A second data break after the close set `closed_at_owner`: the rewritten
/// marker and closing frames are proved by the owner's closed summary, so the
/// resume settles their slots without rewriting the closed extent.
#[test]
fn second_break_after_closed_at_owner_skips_closed_extent() {
    let mut scenario = prepare(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        FramePacking::Off,
        false,
    );
    let closing = scenario
        .client
        .live_leased
        .closing
        .as_ref()
        .expect("a closing extent");
    assert!(
        closing.closed_at_owner,
        "the first resume closed the closing extent at the owner"
    );
    assert!(
        scenario
            .client
            .live_leased
            .slots
            .has_token(closing.lease.extent.token),
        "the closed extent still owns rewritten slots"
    );
    let closing_token = closing.lease.extent.token;
    assert!(
        !scenario
            .client
            .live_leased
            .retained
            .iter()
            .any(|frame| frame.token == closing_token
                && matches!(&frame.payload, RetainedBytes::Skip)),
        "a closed extent still retained its marker"
    );
    let rewrites_before = scenario.client.leased_test_rewrites().len();
    scenario.client.leased_test_fail_submit(libc::ENODEV);
    let next = scenario
        .fixture
        .big_batch(u64::try_from(scenario.batches.len()).expect("bounded batch count"));
    scenario.batches.push(next.clone());
    submit_batch(&mut scenario.client, next);
    let rewrites = scenario.client.leased_test_rewrites();
    assert!(
        !rewrites[rewrites_before..]
            .iter()
            .any(|(rewritten, _, _, _)| *rewritten == closing_token),
        "the second resume rewrote a closed extent"
    );
    scenario
        .client
        .close_leased_extent(&mut scenario.released, None)
        .expect("the close succeeds after the second break");
    scenario.assert_all_readable();
}

/// Pruning an adopted current frame must not be blocked by the closing
/// extent's tail marker in front of it in the retained queue.
#[test]
fn prune_retained_drops_adopted_current_frames_behind_closing_marker() {
    let mut scenario = rollover_state(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        FramePacking::Off,
    );
    let current_end = scenario
        .client
        .live_leased
        .current
        .as_ref()
        .expect("a current extent")
        .cursor();
    let before = scenario.client.leased_test_retained();
    assert!(
        scenario
            .client
            .live_leased
            .retained
            .iter()
            .any(|frame| frame.token == scenario.closing_token
                && matches!(&frame.payload, RetainedBytes::Skip)),
        "the closing marker is retained before pruning"
    );
    scenario
        .client
        .prune_retained(scenario.current_token, current_end);
    assert!(
        !scenario
            .client
            .live_leased
            .retained
            .iter()
            .any(|frame| frame.token == scenario.current_token),
        "the adopted current frame remained behind the closing marker"
    );
    let after = scenario.client.leased_test_retained();
    assert!(
        after.0 < before.0 && after.1 < before.1,
        "pruning did not release retained count and bytes"
    );
    scenario
        .client
        .close_leased_extent(&mut scenario.released, None)
        .expect("the close succeeds");
    scenario.assert_all_readable();
}

/// Pruning the adopted current frame behind the closing marker lets a tight
/// retained budget admit the next write instead of deferring forever.
#[test]
fn prune_retained_prevents_tight_budget_deferral() {
    let mut scenario = rollover_state(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        FramePacking::Off,
    );
    let closing_end = scenario
        .client
        .live_leased
        .closing
        .as_ref()
        .expect("a closing extent")
        .cursor();
    let current_end = scenario
        .client
        .live_leased
        .current
        .as_ref()
        .expect("a current extent")
        .cursor();
    scenario
        .client
        .prune_retained(scenario.closing_token, closing_end);
    scenario
        .client
        .prune_retained(scenario.current_token, current_end);
    scenario.client.leased_test_set_resume_retention(8192);
    let next = scenario
        .fixture
        .batch(u64::try_from(scenario.batches.len()).expect("bounded batch count"));
    scenario.batches.push(next.clone());
    submit_batch(&mut scenario.client, next);
    scenario
        .client
        .close_leased_extent(&mut scenario.released, None)
        .expect("the close succeeds");
    scenario.assert_all_readable();
}

/// A marker whose bytes landed but whose completion died with the queue is
/// resent even when its bytes were never torn.
#[test]
fn lost_marker_completion_is_rewritten_without_tearing_bytes() {
    let mut scenario = rollover_state(
        Fixture::new(DurabilityTier::Native, 6 * 4096),
        FramePacking::Off,
    );
    scenario.wait_marker_landed();
    let marker_before = scenario.marker_bytes();
    scenario.client.leased_test_fail_submit(libc::ENODEV);
    let next = scenario
        .fixture
        .big_batch(u64::try_from(scenario.batches.len()).expect("bounded batch count"));
    scenario.batches.push(next.clone());
    submit_batch(&mut scenario.client, next);
    let rewrites = scenario.client.leased_test_rewrites();
    assert!(
        rewrites.iter().any(|(token, start, len, _)| {
            *token == scenario.closing_token && *start == scenario.marker && *len == 4096
        }),
        "the lost marker completion was not rewritten"
    );
    assert_eq!(
        scenario.marker_bytes(),
        marker_before,
        "the marker bytes were not torn"
    );
    scenario
        .client
        .close_leased_extent(&mut scenario.released, None)
        .expect("the close succeeds");
    scenario.assert_all_readable();
}

#[test]
fn skip_marker_above_incomplete_front_releases_without_a_receipt() {
    let fixture = Fixture::single_partition(DurabilityTier::Native, 1 << 20);
    let mut client = fixture.writer();
    client.set_frame_packing(FramePacking::Off);
    client.leased_test_hold_completions(&[1]);
    assert_eq!(submit_batch(&mut client, fixture.batch(0)), 1);
    client.write_leased_skip().expect("the tail marker submits");
    let mut released = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if client
            .live_leased
            .slots
            .at(1)
            .is_some_and(|slot| slot.completed)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the skip marker CQE is harvested"
        );
        client
            .wait_leased_flights()
            .expect("wait for the marker CQE");
        client
            .progress_leased_flights(&mut released, None)
            .expect("harvest the marker CQE");
    }
    assert!(released.is_empty(), "the skip marker has no receipt");
    assert!(!client.live_leased.slots.at(0).expect("frame").completed);
    assert!(!client.live_leased.slots.at(0).expect("frame").released);
    assert!(client.live_leased.slots.at(1).expect("marker").released);
    assert_eq!(
        client
            .live_leased
            .current
            .as_ref()
            .expect("extent")
            .written_end,
        0,
        "the held front keeps the written frontier"
    );
    client.leased_test_release_held();
    client
        .drain_leased_flights(&mut released, None)
        .expect("the front and released marker ack");
    assert_eq!(
        released.iter().map(|entry| entry.0).collect::<Vec<_>>(),
        vec![1],
        "only the frame releases a receipt"
    );
    assert!(client.live_leased.slots.is_empty());
}
