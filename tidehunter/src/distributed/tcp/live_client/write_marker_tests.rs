//! The extent tail marker across a roll-over data break.
//!
//! A marker is a write like any other: when the data queue is lost, its bytes
//! and its completion are lost too. The resume must resend it at its recorded
//! offset, after the closing extent's frames and before the next extent's, and
//! settle its slot only after the resend completed.

use super::super::leased_tests::{Fixture, owner_read};
use super::super::{Client, LeasedSubmit};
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
        .submit_leased_group(
            1,
            vec![batch],
            &WriteTimeline::default(),
            2,
            true,
            false,
        )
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

fn prepare(fixture: Fixture, packing: FramePacking, second_break: bool) -> Scenario {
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
    if packing.is_pack() {
        // The packed roll-over waits for every slot and page write of the
        // closing extent to settle before it writes the marker; drain them so
        // the switch is not deferred.
        client
            .drain_leased_flights(&mut released, None)
            .expect("the closing extent's packed writes settle");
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
    sequence += u64::try_from(switch_batches.len()).expect("bounded switch frame");
    match client
        .submit_leased_group(
            1,
            switch_batches,
            &WriteTimeline::default(),
            2,
            true,
            false,
        )
        .expect("leased switch submission")
    {
        LeasedSubmit::Submitted(_) => {}
        LeasedSubmit::Deferred(_) => panic!("switch frame was deferred with spare capacity"),
    }
    let (closing_token, closing_path, segment_bytes) = {
        let closing = client.live_leased.closing.as_ref().expect("a closing extent");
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
    // Lose the marker bytes. Its completion dies with the data queue below.
    write_file_bytes(
        &closing_path,
        marker % segment_bytes,
        &vec![0u8; 4096],
    );

    if second_break {
        client.leased_test_fail_marker_rewrite_once();
    }
    client.leased_test_fail_submit(libc::ENODEV);
    let next = fixture.big_batch(sequence);
    batches.push(next.clone());
    submit_batch(&mut client, next);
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

/// (a) A data break during a roll-over with a lost marker and next-extent
/// frames in flight: the marker is resent in order, the close succeeds and
/// every confirmed batch reads back.
#[test]
fn lost_marker_is_rewritten_in_order_and_the_close_succeeds() {
    for packing in [FramePacking::Off, FramePacking::Pack] {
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
            rewrites[marker_index + 1..].iter().any(|(token, _, _, _)| *token == scenario.current_token),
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
}

/// (b) The same loss, then the owner restarts and reopens: the rewritten
/// marker lets recovery reach every confirmed batch in the next extent.
#[test]
fn lost_marker_then_owner_restart_loses_nothing_confirmed() {
    for packing in [FramePacking::Off, FramePacking::Pack] {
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
}

/// (c) A second break while the marker is being rewritten: the marker is
/// retried, its slot settles only after the successful rewrite, and the close
/// still succeeds with every batch readable.
#[test]
fn second_break_while_rewriting_the_marker_recovers() {
    for packing in [FramePacking::Off, FramePacking::Pack] {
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
}
