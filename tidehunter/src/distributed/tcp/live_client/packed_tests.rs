use super::leased_lanes::LeasedLanes;
use super::leased_tests::Fixture;
use super::{LeasedSubmit, PackedPages, PackedPendingWrite};
use crate::crc::CrcFrame;
use crate::distributed::codec::{CompleteBatch, Mutation};
use crate::distributed::durability::DurabilityTier;
use crate::distributed::group::CompleteGroup;
use crate::distributed::group::packed;
use crate::distributed::remote_db::FramePacking;
use crate::distributed::tcp::Client;
use crate::distributed::write_timeline::WriteTimeline;
use std::os::unix::fs::FileExt;

fn read_extent(client: &Client) -> (Vec<u8>, u64, u64) {
    let extent = &client
        .live_leased
        .current
        .as_ref()
        .expect("a leased extent")
        .lease
        .extent;
    let start = extent.start;
    let end = client
        .live_leased
        .current
        .as_ref()
        .expect("a leased extent")
        .written_end;
    let bytes = end.saturating_sub(start) as usize;
    let mut data = vec![0u8; bytes];
    std::fs::File::open(&extent.segment.path)
        .expect("open the owner WAL file")
        .read_exact_at(&mut data, start % extent.segment.bytes)
        .expect("read the written prefix");
    (data, start, end)
}

fn decode_payload(shape: &crate::key_shape::KeyShape, frame: &[u8]) -> CompleteGroup {
    let payload = CrcFrame::read_from_slice(frame, 0).expect("outer crc");
    CompleteGroup::decode_slice(
        shape,
        payload,
        crate::distributed::codec::BatchLimits {
            max_operations: 16,
            max_encoded_bytes: 128 * 1024,
        },
        crate::distributed::group::GroupLimits {
            max_batches: 8,
            max_encoded_bytes: 512 * 1024,
        },
    )
    .expect("packed frame decodes")
}

#[test]
fn pack_mode_lays_frames_back_to_back_and_adopts_them() {
    let fixture = Fixture::single_partition(DurabilityTier::Native, 1 << 20);
    let mut client = fixture.writer();
    client.set_frame_packing(FramePacking::Pack);
    let timeline = WriteTimeline::default();
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let first = fixture.batch(1);
    let second = fixture.batch(2);
    let first_len = crate::distributed::group::LiveFrame::exact_frame_len_for_batches(
        std::slice::from_ref(&first),
    )
    .expect("exact length");
    client
        .submit_and_drain_leased_group(1, vec![first], &timeline, 2)
        .expect("first packed frame");
    client
        .submit_and_drain_leased_group(1, vec![second], &timeline, 2)
        .expect("second packed frame");
    // The owner re-plans the packed stream from exact lengths; its scan must
    // accept the layout and stop at the zero padding of the last page.
    fixture
        .node
        .log_for_test(1)
        .self_adopt_live_extent()
        .expect("the owner adopts the packed prefix");
    let (bytes, start, end) = read_extent(&client);
    assert_eq!(
        end - start,
        (first_len
            + crate::distributed::group::LiveFrame::exact_frame_len_for_batches(
                &[fixture.batch(2)]
            )
            .expect("exact length")) as u64,
        "packed stream holds exactly the two frame lengths"
    );
    let scan = packed::scan(
        |offset, out| {
            let local = usize::try_from(offset - start).expect("local offset");
            out.copy_from_slice(&bytes[local..local + out.len()]);
            Ok(())
        },
        start,
        end,
        end,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan");
    assert_eq!(scan.frames.len(), 2, "both frames parse");
    assert_eq!(scan.frames[0].start, start);
    assert_eq!(
        scan.frames[1].start,
        start + u64::from(scan.frames[0].len),
        "the second frame starts where the first ends, with no block rounding"
    );
    assert_ne!(
        scan.frames[1].start % 4096,
        0,
        "a packed frame after a small frame is not block aligned"
    );
    for placed in &scan.frames {
        let offset = usize::try_from(placed.start - start).expect("local offset");
        let frame = &bytes[offset..offset + placed.len as usize];
        decode_payload(&shape, frame);
    }
}

#[test]
fn off_mode_keeps_every_frame_block_aligned() {
    let fixture = Fixture::single_partition(DurabilityTier::Native, 1 << 20);
    let mut client = fixture.writer();
    let timeline = WriteTimeline::default();
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(1)], &timeline, 2)
        .expect("block frame");
    let (bytes, start, end) = read_extent(&client);
    let len = u64::from(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])) + 8;
    assert!(
        len.is_multiple_of(4096),
        "the block layout rounds the frame: {len}"
    );
    assert_eq!(end - start, len, "one block-rounded frame");
    assert!(start.is_multiple_of(4096));
}

#[test]
fn pack_mode_rejects_the_synchronous_tier() {
    let fixture = Fixture::single_partition(DurabilityTier::Synchronous, 1 << 20);
    let mut client = fixture.writer();
    client.set_frame_packing(FramePacking::Pack);
    let timeline = WriteTimeline::default();
    let batch: CompleteBatch = fixture.batch(1);
    let error = client
        .submit_and_drain_leased_group(1, vec![batch], &timeline, 2)
        .expect_err("packed frames require the native tier");
    assert!(
        error.to_string().contains("native durability tier"),
        "the refusal names the tier: {error}"
    );
}

#[test]
fn one_packed_page_write_in_flight_blocks_the_next_flush() {
    // §17.2: at most one write of a given page is in flight, so two frames can
    // never rewrite the same block concurrently. The state machine enforces it
    // by refusing a flush while `pending` is set.
    let fixture = Fixture::single_partition(DurabilityTier::Native, 1 << 20);
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let frame = |sequence| {
        crate::distributed::group::LiveFrame::new_exact(
            &shape,
            vec![fixture.batch(sequence)],
            fixture.config.partition.batch_limits,
            fixture.config.partition.group_limits,
        )
        .expect("exact frame")
    };
    let first = frame(1);
    let mut lanes = LeasedLanes::default();
    let mut assembly = lanes.dispatch(&first);
    let mut pages = PackedPages::default();
    pages.reset([1; 16], 0);
    pages
        .append(0, &first, &mut lanes, &mut assembly)
        .expect("first append");
    assert!(pages.can_flush(), "an appended frame may be written");
    pages.pending = Some(PackedPendingWrite {
        id: 7,
        through: first.len() as u64,
    });
    assert!(
        !pages.can_flush(),
        "a second write of the same page must wait for the first CQE"
    );
    // The completion advances the durable frontier; the next frame then makes
    // the page flushable again.
    pages.pending = None;
    pages.written_end = first.len() as u64;
    assert!(!pages.can_flush(), "nothing new is appended");
    let second = frame(2);
    let mut assembly = lanes.dispatch(&second);
    pages
        .append(first.len() as u64, &second, &mut lanes, &mut assembly)
        .expect("second append");
    assert!(pages.can_flush());
    assert_eq!(
        pages.appended_end(),
        (first.len() + second.len()) as u64,
        "frames are contiguous"
    );
}

/// File and device write amplification are read from the production counters,
/// not computed from a model: `leased_bytes` is exact file bytes of released
/// frames and `leased_page_bytes` is what the namespace received.
#[test]
fn pack_mode_measures_file_and_device_write_amplification() {
    let fixture = Fixture::native_geometry();
    let mut client = fixture.writer();
    client.set_frame_packing(FramePacking::Pack);
    let timeline = WriteTimeline::default();
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let config = &fixture.config.partition;
    let before = client.live_counters().expect("live counters").counts();
    let mut expected_file = 0u64;
    let mut value_bytes = 0u64;
    let values = [64usize, 256, 1024, 8 * 1024];
    for (index, value_len) in values.into_iter().enumerate() {
        let original = fixture.batch(100 + index as u64);
        // Keep the fixture's own keyspace and key so the schema check passes;
        // only the value size changes.
        let mutation = original
            .mutations()
            .iter()
            .find_map(|mutation| match mutation {
                Mutation::Put { keyspace, key, .. } => Some(Mutation::Put {
                    keyspace: *keyspace,
                    key: key.clone(),
                    value: vec![7u8; value_len].into(),
                }),
                _ => None,
            })
            .expect("the fixture batch carries a put");
        let batch = CompleteBatch::new(
            &shape,
            original.id(),
            original.version(),
            vec![mutation],
            config.batch_limits,
        )
        .expect("batch of the requested value size");
        let exact = crate::distributed::group::LiveFrame::exact_frame_len_for_batches(
            std::slice::from_ref(&batch),
        )
        .expect("exact frame length");
        match client
            .submit_leased_group(1, vec![batch], &timeline, 2, true, false)
            .expect("packed submission")
        {
            LeasedSubmit::Submitted(_) => {}
            LeasedSubmit::Deferred(_) => {
                panic!("value={value_len}: deferred with spare capacity")
            }
        }
        let mut released = Vec::new();
        client
            .drain_leased_flights(&mut released, Some(&timeline))
            .expect("packed frame completes");
        assert_eq!(released.len(), 1, "value={value_len}: one frame released");
        expected_file += exact as u64;
        value_bytes += value_len as u64;
    }
    let after = client.live_counters().expect("live counters").counts();
    let file = after.leased_bytes - before.leased_bytes;
    let device = after.leased_page_bytes - before.leased_page_bytes;
    assert_eq!(
        file, expected_file,
        "leased_bytes is the exact packed file bytes"
    );
    assert!(
        device.is_multiple_of(4096),
        "packed page writes are whole blocks: {device}"
    );
    let padded = expected_file.div_ceil(4096) * 4096;
    assert!(
        device >= padded,
        "every file page reached the device: device={device} padded={padded}"
    );
    assert!(
        device <= padded + values.len() as u64 * 4096,
        "one flush may rewrite its page at most once: device={device} padded={padded}"
    );
    assert!(
        file < values.len() as u64 * 4096,
        "packing beats one block per frame: file={file}"
    );
    let file_wa = file as f64 / value_bytes as f64;
    assert!(
        file_wa < 1.2,
        "packed file WA over 64 B..8 KiB is {file_wa:.3}, expected below 1.2"
    );
}

fn submit_packed(
    client: &mut Client,
    fixture: &Fixture,
    sequence: u64,
    queue_empty: bool,
) -> LeasedSubmit {
    client
        .submit_leased_group(
            1,
            vec![fixture.batch(sequence)],
            &WriteTimeline::default(),
            2,
            queue_empty,
            false,
        )
        .expect("packed submission")
}

/// A data break on the page flush must rewrite bytes that were appended but
/// never written. Frames 0 and 1 wait in the open page (queue not empty); the
/// third submission flushes the page and its first attempt loses the queue, so
/// the resume has to write the whole buffered page before retrying the flush.
#[test]
fn pack_resume_rewrites_buffered_pages_after_a_data_break() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer();
    client.set_frame_packing(FramePacking::Pack);
    client.leased_test_resume(true);
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;
    let timeline = WriteTimeline::default();
    for sequence in 0..2 {
        assert!(
            matches!(
                submit_packed(&mut client, &fixture, sequence, false),
                LeasedSubmit::Submitted(_)
            ),
            "a queued frame is accepted without a flush"
        );
    }
    assert!(
        client.live_leased.packed.can_flush(),
        "two frames wait in the open page"
    );
    assert!(
        client.live_leased.packed.pending.is_none(),
        "no page write was submitted yet"
    );
    client.leased_test_fail_submit(libc::ENODEV);
    assert!(
        matches!(
            submit_packed(&mut client, &fixture, 2, true),
            LeasedSubmit::Submitted(_)
        ),
        "the resumed submission retries its flush"
    );
    let before = client.live_counters().expect("live counters").counts();
    assert_eq!(
        before.resume_attempts, 1,
        "one data break resumed the writer"
    );
    let mut released = Vec::new();
    client
        .drain_leased_flights(&mut released, Some(&timeline))
        .expect("the buffered page completes");
    assert_eq!(
        released.len(),
        3,
        "the two buffered frames and the retried frame release once each"
    );
    let (bytes, file_start, end) = read_extent(&client);
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let parsed = packed::scan(
        |offset, out| {
            let local = usize::try_from(offset - file_start).expect("local offset");
            out.copy_from_slice(&bytes[local..local + out.len()]);
            Ok(())
        },
        file_start,
        end,
        end,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan the resumed page");
    assert_eq!(
        parsed.frames.len(),
        3,
        "the resume wrote every buffered exact frame in order"
    );
    for placed in &parsed.frames {
        let offset = usize::try_from(placed.start - file_start).expect("local offset");
        let frame = &bytes[offset..offset + placed.len as usize];
        decode_payload(&shape, frame);
    }
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the resumed page");
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "adoption prunes the retained page"
    );
}

/// A packed page write that returns `EIO` is rewritten from the command's own
/// submit buffer, page by page, and no later flush of that page starts until
/// the rewrite completes. A frame appended while the page write is in flight
/// must not reach the device through the rewrite: the retry carries the bytes
/// of the original command, not the newer page contents.
#[test]
fn pack_page_eio_is_rewritten_before_the_page_flushes_again() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = fixture.writer();
    client.set_frame_packing(FramePacking::Pack);
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;
    let timeline = WriteTimeline::default();
    for sequence in 0..2 {
        assert!(
            matches!(
                submit_packed(&mut client, &fixture, sequence, false),
                LeasedSubmit::Submitted(_)
            ),
            "a queued frame is accepted without a flush"
        );
    }
    // The third submission flushes the page, and its first CQE reports `EIO`.
    // The result is transient: the page commands succeed.
    client.leased_test_fail_write_once(-libc::EIO);
    assert!(
        matches!(
            submit_packed(&mut client, &fixture, 2, true),
            LeasedSubmit::Submitted(_)
        ),
        "the page write is accepted"
    );
    let through = client.live_leased.packed.appended_end();
    let start = client.live_leased.packed.start;
    assert!(
        !through.is_multiple_of(4096),
        "the third frame ends inside its page"
    );
    assert!(
        client.live_leased.packed.pending.is_some(),
        "the page write is in flight"
    );
    // A frame that fills the same page while the write is in flight stays in
    // the client buffer until its own flush.
    assert!(
        matches!(
            submit_packed(&mut client, &fixture, 3, false),
            LeasedSubmit::Submitted(_)
        ),
        "the queued frame does not need a flush"
    );
    // The page stays pending (and unflushable) until its rewrite finishes: a
    // later write of the same page can only start after the terminal
    // completion of this command.
    assert!(!client.live_leased.packed.can_flush());
    let mut released = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    // Drive only the failed page to its terminal completion. A drain would
    // also flush the queued fourth frame, which must wait for this rewrite.
    while client.live_leased.packed.pending.is_some() {
        client
            .wait_leased_flights(false)
            .expect("the page write completes or its rewrite runs");
        assert!(
            std::time::Instant::now() < deadline,
            "the rewritten page did not complete"
        );
        client
            .progress_leased_flights(&mut released, Some(&timeline))
            .expect("the rewritten page is harvested");
    }
    assert_eq!(
        released.len(),
        3,
        "the two buffered frames and the third release once each"
    );
    assert_eq!(
        client.live_leased.packed.written_end, through,
        "the durable frontier moves once, after the rewrite"
    );
    let counts = client.live_counters().expect("live counters").counts();
    assert_eq!(
        (
            counts.write_eio_retries,
            counts.write_eio_exhausted,
            counts.completed_write_ops,
        ),
        (1, 0, 1),
        "one rewrite, nothing exhausted, one completed page write"
    );
    let extent = &client
        .live_leased
        .current
        .as_ref()
        .expect("a leased extent")
        .lease
        .extent;
    let file = std::fs::File::open(&extent.segment.path).expect("open the owner WAL file");
    // The padding above the third frame's end belonged to the failed command
    // as zero bytes. The fourth frame's bytes sit there in the client buffer,
    // so a rewrite from live page contents would have written them now.
    let mut padding = vec![0u8; (packed::page_ceil(through) - through) as usize];
    file.read_exact_at(
        &mut padding,
        (start % extent.segment.bytes) + (through - start),
    )
    .expect("read the page padding");
    assert!(
        padding.iter().all(|byte| *byte == 0),
        "the rewrite wrote the original command's bytes, not the newer page"
    );
    let (bytes, file_start, end) = read_extent(&client);
    assert_eq!(
        end, through,
        "the page write covered exactly the three frames"
    );
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let parsed = packed::scan(
        |offset, out| {
            let local = usize::try_from(offset - file_start).expect("local offset");
            out.copy_from_slice(&bytes[local..local + out.len()]);
            Ok(())
        },
        file_start,
        end,
        end,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan the rewritten page");
    assert_eq!(parsed.frames.len(), 3, "the three frames parse in order");
    for placed in &parsed.frames {
        let offset = usize::try_from(placed.start - file_start).expect("local offset");
        let frame = &bytes[offset..offset + placed.len as usize];
        decode_payload(&shape, frame);
    }
    // The queued fourth frame's page write starts only now, after the rewrite
    // of the earlier page completed.
    client
        .drain_leased_flights(&mut released, Some(&timeline))
        .expect("the queued frame's page completes after the rewrite");
    assert_eq!(released.len(), 4, "the fourth frame releases once");
    assert_eq!(
        client.live_leased.packed.written_end,
        client.live_leased.packed.appended_end(),
        "the next page write covers the queued frame"
    );
}
