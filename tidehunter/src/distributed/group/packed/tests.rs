use super::*;
use crate::distributed::codec::{BatchLimits, CompleteBatch, Mutation};
use crate::distributed::group::{GroupLimits, LiveFrame};
use crate::distributed::types::{BatchId, BatchVersion};
use crate::key_shape::{KeyShape, KeyType};
use minibytes::Bytes;

fn shape() -> KeyShape {
    KeyShape::new_single(32, 1, KeyType::uniform(1))
}

fn limits() -> (BatchLimits, GroupLimits) {
    (
        BatchLimits {
            max_operations: 16,
            max_encoded_bytes: 128 * 1024,
        },
        GroupLimits {
            max_batches: 8,
            max_encoded_bytes: 512 * 1024,
        },
    )
}

/// One put of `value_len` bytes as a complete batch.
fn batch(value_len: usize, sequence: u64) -> CompleteBatch {
    let shape = shape();
    let keyspace = shape.iter_ks().next().expect("keyspace").id();
    let _ = value_len;
    CompleteBatch::new(
        &shape,
        BatchId {
            database: [1; 16],
            operation: [sequence as u8; 16],
        },
        BatchVersion { epoch: 2, sequence },
        vec![Mutation::Put {
            keyspace,
            key: Bytes::from(vec![sequence as u8; 32]),
            value: Bytes::from(vec![7u8; value_len]),
        }],
        limits().0,
    )
    .expect("batch")
}

fn frame(value_len: usize, sequence: u64) -> LiveFrame {
    let (batch_limits, group_limits) = limits();
    LiveFrame::new_exact(
        &shape(),
        vec![batch(value_len, sequence)],
        batch_limits,
        group_limits,
    )
    .expect("exact frame")
}

fn encoded(frame: &LiveFrame) -> Vec<u8> {
    let mut bytes = vec![0xa5; frame.len()];
    frame.encode_into(&mut bytes).expect("encode");
    bytes
}

fn byte_reader(bytes: &[u8]) -> impl FnMut(u64, &mut [u8]) -> std::io::Result<()> + '_ {
    move |offset, out| {
        let start = usize::try_from(offset).expect("offset");
        let end = start + out.len();
        out.copy_from_slice(bytes.get(start..end).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "short packed read")
        })?);
        Ok(())
    }
}

#[test]
fn exact_frames_drop_the_block_rounding() {
    for value in [64usize, 256, 1024, 8 * 1024] {
        let frame = frame(value, u64::from(value as u32));
        let rounded = LiveFrame::frame_len_for_batches(frame.batches()).expect("rounded len");
        let exact = LiveFrame::exact_frame_len_for_batches(frame.batches()).expect("exact len");
        assert_eq!(frame.len(), exact, "value={value}");
        assert!(
            exact <= rounded,
            "value={value}: exact={exact} rounded={rounded}"
        );
        if value == 64 {
            assert_eq!(exact % 8, 0, "exact frame is 8-aligned");
            assert!(exact < rounded, "a 64-byte value packs below one block");
        }
    }
}

#[test]
fn in_page_encoder_preserves_neighbours_and_is_byte_identical() {
    let first = frame(64, 1);
    let second = frame(256, 2);
    let mut page = vec![0u8; PACKED_PAGE_BYTES as usize];
    first.encode_into_at(&mut page, 0).expect("first");
    second
        .encode_into_at(&mut page, first.len())
        .expect("second");
    let mut expected = encoded(&first);
    expected.extend_from_slice(&encoded(&second));
    assert_eq!(
        page[..expected.len()],
        expected[..],
        "packed neighbours are byte-identical to standalone encodings"
    );
    assert!(
        page[expected.len()..].iter().all(|byte| *byte == 0),
        "bytes past the packed frames stay zero"
    );
}

#[test]
fn scan_reads_a_contiguous_packed_stream_and_stops_at_zero() {
    let frames: Vec<LiveFrame> = (0..8).map(|index| frame(64, index)).collect();
    let mut bytes = Vec::new();
    let mut expected = Vec::new();
    for frame in &frames {
        expected.push(bytes.len() as u64);
        bytes.extend_from_slice(&encoded(frame));
    }
    let page_padded = page_ceil(bytes.len() as u64);
    bytes.resize(page_padded as usize, 0);
    let parsed = scan(
        byte_reader(&bytes),
        0,
        page_padded,
        page_padded,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan");
    assert_eq!(
        parsed
            .frames
            .iter()
            .map(|frame| frame.start)
            .collect::<Vec<_>>(),
        expected,
        "frames are back to back"
    );
    assert_eq!(
        parsed.accepted_end,
        expected.last().copied().unwrap() + frames[7].len() as u64
    );
    assert_eq!(parsed.stop, ScanStop::Zero);
}

#[test]
fn scan_stops_at_the_first_shape_invalid_frame_and_at_the_frontier() {
    let first = frame(64, 1);
    let mut bytes = encoded(&first);
    // A zero length is not a frame: the unwritten tail terminates the scan.
    let frame_len = bytes.len();
    bytes.resize(frame_len + 64, 0);
    let parsed = scan(
        byte_reader(&bytes),
        0,
        4096,
        4096,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan");
    assert_eq!(parsed.frames.len(), 1, "bytes={bytes:?}");
    assert_eq!(parsed.stop, ScanStop::Zero);

    // A non-zero but impossible length is invalid, and no frame is accepted.
    let mut invalid = 3u32.to_be_bytes().to_vec();
    invalid.resize(64, 0);
    let parsed = scan(
        byte_reader(&invalid),
        0,
        4096,
        4096,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan");
    assert!(parsed.frames.is_empty());
    assert_eq!(parsed.stop, ScanStop::Invalid);

    // The declared frontier is a hard stop even inside a valid frame.
    let mut two = encoded(&frame(64, 2));
    let start = two.len() as u64;
    two.extend_from_slice(&encoded(&frame(64, 3)));
    let parsed = scan(
        byte_reader(&two),
        0,
        start,
        4096,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan");
    assert_eq!(parsed.frames.len(), 1);
    assert_eq!(parsed.accepted_end, start);
    assert_eq!(parsed.stop, ScanStop::Frontier);
}

#[test]
fn scan_never_parses_past_the_committed_witness() {
    let first = frame(64, 1);
    let second = frame(64, 2);
    let first_end = first.len() as u64;
    let mut bytes = encoded(&first);
    bytes.extend_from_slice(&encoded(&second));
    bytes.resize(PACKED_PAGE_BYTES as usize, 0);

    let parsed = scan(
        byte_reader(&bytes),
        0,
        PACKED_PAGE_BYTES,
        PACKED_PAGE_BYTES,
        1024 * 1024,
        usize::MAX,
        Some(first_end),
    )
    .expect("scan");
    assert_eq!(
        parsed.frames,
        vec![PlacedFrame {
            start: 0,
            len: first.len() as u32
        }],
        "a witness on the first frame's end admits exactly that frame"
    );
    assert_eq!(parsed.accepted_end, first_end);
    assert_eq!(parsed.stop, ScanStop::Witness);

    // A witness inside the second frame excludes the whole frame: a frame is
    // committed as a unit.
    let parsed = scan(
        byte_reader(&bytes),
        0,
        PACKED_PAGE_BYTES,
        PACKED_PAGE_BYTES,
        1024 * 1024,
        usize::MAX,
        Some(first_end + 8),
    )
    .expect("scan");
    assert_eq!(parsed.frames.len(), 1);
    assert_eq!(parsed.stop, ScanStop::Witness);
}

/// A page written at `fill` and later rewritten at a larger fill. Every logical
/// block below the divergence byte is identical old and new; the tear test
/// takes the old value for every block before one boundary and the new value
/// from that boundary on.
fn torn_page(old_fill: usize, new: &[u8], boundary_sector: usize) -> Vec<u8> {
    let mut page = vec![0u8; PACKED_PAGE_BYTES as usize];
    page[..old_fill].copy_from_slice(&new[..old_fill]);
    let boundary = boundary_sector * 512;
    page[boundary..].copy_from_slice(&new[boundary..]);
    page
}

#[test]
fn torn_rewrite_at_every_logical_block_preserves_acknowledged_frames() {
    // Two acknowledged 64-byte frames, then a third frame appended by the
    // rewrite. The rewrite's divergence byte is the end of the second frame.
    let frames: Vec<LiveFrame> = (0..3).map(|index| frame(64, index)).collect();
    let mut new = Vec::new();
    for frame in &frames {
        new.extend_from_slice(&encoded(frame));
    }
    new.resize(PACKED_PAGE_BYTES as usize, 0);
    let old_fill = frames[0].len() + frames[1].len();
    assert!(
        old_fill < 512,
        "the test fits its acked frames in one block"
    );

    for boundary_sector in 0..(PACKED_PAGE_BYTES as usize / 512) {
        let page = torn_page(old_fill, &new, boundary_sector);
        let scan = scan(
            byte_reader(&page),
            0,
            PACKED_PAGE_BYTES,
            PACKED_PAGE_BYTES,
            1024 * 1024,
            usize::MAX,
            None,
        )
        .expect("scan of a torn page");
        // Every acknowledged frame is present at its identical offset, with
        // identical bytes, whichever logical blocks the tear kept.
        let mut offset = 0u64;
        for frame in &frames[..2] {
            let placed = scan
                .frames
                .iter()
                .find(|placed| placed.start == offset)
                .unwrap_or_else(|| {
                    panic!(
                        "boundary={boundary_sector}: acknowledged frame at {offset} is missing; frames={:?}",
                        scan.frames
                    )
                });
            assert_eq!(
                placed.len,
                frame.len() as u32,
                "boundary={boundary_sector} offset={offset}"
            );
            assert_eq!(
                &page[offset as usize..offset as usize + frame.len()],
                encoded(frame).as_slice(),
                "boundary={boundary_sector}: acknowledged bytes below the divergence changed"
            );
            offset += frame.len() as u64;
        }
        // The third frame is never acknowledged before the rewrite completes,
        // so the scan may stop at it or accept it; it must never expose bytes
        // past a break in the stream.
        assert!(
            scan.accepted_end <= page_ceil(old_fill as u64).max(old_fill as u64)
                || scan.accepted_end >= old_fill as u64 + frames[2].len() as u64,
            "boundary={boundary_sector}: scan accepted a torn partial frame"
        );
    }
}

#[test]
fn crash_before_the_first_page_write_leaves_no_frame() {
    let page = vec![0u8; PACKED_PAGE_BYTES as usize];
    let scan = scan(
        byte_reader(&page),
        0,
        PACKED_PAGE_BYTES,
        PACKED_PAGE_BYTES,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan");
    assert!(scan.frames.is_empty(), "no write means no frame");
    assert_eq!(scan.stop, ScanStop::Zero);
}

#[test]
fn page_write_without_a_durable_witness_excludes_its_frames() {
    // The page holds a complete frame, but the committed prefix stops before
    // it: recovery bounded by the witness must not adopt it.
    let frame = frame(64, 1);
    let mut page = encoded(&frame);
    page.resize(PACKED_PAGE_BYTES as usize, 0);
    let scan = scan(
        byte_reader(&page),
        0,
        PACKED_PAGE_BYTES,
        PACKED_PAGE_BYTES,
        1024 * 1024,
        usize::MAX,
        Some(0),
    )
    .expect("scan");
    assert!(
        scan.frames.is_empty(),
        "an uncommitted frame is invisible even with valid bytes"
    );
    assert_eq!(scan.accepted_end, 0);
    assert_eq!(scan.stop, ScanStop::Witness);
}

#[test]
fn flush_len_is_whole_pages_from_the_first_to_the_last_page() {
    assert_eq!(flush_len(0, 1), Some(PACKED_PAGE_BYTES));
    assert_eq!(flush_len(0, PACKED_PAGE_BYTES), Some(PACKED_PAGE_BYTES));
    assert_eq!(
        flush_len(PACKED_PAGE_BYTES - 1, PACKED_PAGE_BYTES + 1),
        Some(2 * PACKED_PAGE_BYTES)
    );
    assert_eq!(flush_len(5, 4), None);
}

#[test]
fn packed_write_amplification_at_64_bytes_to_8_kib() {
    // File bytes are the exact frame lengths: packing removes the block
    // padding. Submitted bytes are whole pages; the bound below charges one
    // extra page for the final partial flush, which is the worst case of the
    // page-granular write policy.
    for value in [64usize, 256, 1024, 8 * 1024] {
        let (batch_limits, group_limits) = limits();
        let frames: Vec<LiveFrame> = (0..32u64)
            .map(|sequence| {
                LiveFrame::new_exact(
                    &shape(),
                    vec![batch(value, sequence)],
                    batch_limits,
                    group_limits,
                )
                .expect("frame")
            })
            .collect();
        let file_bytes: u64 = frames.iter().map(|frame| frame.len() as u64).sum();
        let puts = frames.len() as u64;
        let value_bytes = puts * value as u64;
        let file_wa = file_bytes as f64 / value_bytes as f64;
        let submitted_bytes = page_ceil(file_bytes) + PACKED_PAGE_BYTES;
        let submitted_wa = submitted_bytes as f64 / value_bytes as f64;
        let (file_limit, submitted_limit) = match value {
            64 => (3.9, 20.0),
            256 => (1.75, 5.0),
            1024 => (1.2, 1.5),
            _ => (1.05, 1.1),
        };
        assert!(
            file_wa <= file_limit,
            "value={value}: packed file WA {file_wa:.3} exceeds {file_limit}"
        );
        assert!(
            submitted_wa <= submitted_limit,
            "value={value}: packed submitted WA {submitted_wa:.3} exceeds {submitted_limit}"
        );
        // Below one page the block layout charges one 4 KiB frame per value;
        // packing must beat it. At 8 KiB the frame already spans pages, so the
        // block layout was never the padding case.
        if value < PACKED_PAGE_BYTES as usize {
            let block_wa = PACKED_PAGE_BYTES as f64 / value as f64;
            assert!(
                file_wa < block_wa,
                "value={value}: packing must beat the block layout's {block_wa:.2}x, got {file_wa:.3}x"
            );
        }
    }
}

#[test]
fn packed_tail_padding_is_skipped_to_the_next_page_marker() {
    assert_eq!(
        packed_tail_skip(0, &[0; 8]),
        None,
        "a page boundary is never padding"
    );
    assert_eq!(
        packed_tail_skip(240, &[0; 8]),
        Some(PACKED_PAGE_BYTES),
        "a mid-page zero header skips to the marker boundary"
    );
    assert_eq!(
        packed_tail_skip(PACKED_PAGE_BYTES + 1, &[0; 8]),
        Some(2 * PACKED_PAGE_BYTES)
    );
    assert_eq!(
        packed_tail_skip(240, &[1; 8]),
        None,
        "a non-zero header is a frame (or corruption), never padding"
    );
}

#[test]
fn a_landed_page_above_an_unwritten_page_is_not_the_recovery_prefix() {
    // Two page writes may overlap (design §17.2), so a crash can leave page 0
    // valid up to its fill point, zeros above it, and page 1's frames landed.
    // Recovery parses from the durable root and must stop at the first zero,
    // because the frames above the gap were never released.
    let first = frame(64, 1);
    let second = frame(64, 2);
    let later = frame(64, 3);
    let mut bytes = encoded(&first);
    bytes.extend_from_slice(&encoded(&second));
    let gap = bytes.len() as u64;
    bytes.resize(PACKED_PAGE_BYTES as usize, 0);
    bytes.extend_from_slice(&encoded(&later));
    bytes.resize(PACKED_PAGE_BYTES as usize * 2, 0);
    let scan = scan(
        byte_reader(&bytes),
        0,
        PACKED_PAGE_BYTES * 2,
        PACKED_PAGE_BYTES * 2,
        1024 * 1024,
        usize::MAX,
        None,
    )
    .expect("scan");
    assert_eq!(
        scan.accepted_end, gap,
        "recovery stops at the hole, not at the frames above it"
    );
    assert_eq!(
        scan.frames.len(),
        2,
        "the two frames below the hole are the recovery prefix"
    );
    assert_eq!(scan.stop, ScanStop::Zero, "the hole is a zero header");
    // The frame above the hole is complete and byte-identical on disk: only
    // the contiguous rule excludes it from the recovered prefix.
    let later_start = PACKED_PAGE_BYTES as usize;
    assert_eq!(
        &bytes[later_start..later_start + later.len()],
        encoded(&later).as_slice(),
        "a complete valid frame sits above the hole"
    );
}
