use super::*;
use crate::cell::CellId;
use crate::key_shape::KeySpace;
use minibytes::Bytes;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const OFFSET: u64 = 64;

fn stream() -> Stream {
    Stream {
        database: [7; 16],
        partition: 3,
        epoch: 5,
    }
}

struct Source {
    sequence: u64,
    kind: Kind,
    records: BytesMut,
    headers: Vec<RecordHeader>,
}

impl Source {
    fn new(sequence: u64, kind: Kind, entries: &[WalEntry]) -> Self {
        let mut records = BytesMut::new();
        let headers = entries
            .iter()
            .map(|entry| push_record(&mut records, entry).expect("record"))
            .collect();
        Self {
            sequence,
            kind,
            records,
            headers,
        }
    }

    fn borrowed(&self) -> BatchSource<'_> {
        BatchSource {
            sequence: self.sequence,
            kind: self.kind,
            records: &self.records,
            headers: &self.headers,
        }
    }
}

fn put(key: &'static [u8], value: &'static [u8]) -> WalEntry {
    WalEntry::Record(KeySpace(2), Bytes::from(key), Bytes::from(value), false)
}

fn sources() -> [Source; 3] {
    [
        Source::new(
            9,
            Kind::Point,
            &[
                put(b"key", b"value"),
                WalEntry::Remove(KeySpace(2), Bytes::from(&b"gone"[..])),
            ],
        ),
        Source::new(
            10,
            Kind::Relocated,
            &[WalEntry::Record(
                KeySpace(1),
                Bytes::from(&b"k"[..]),
                Bytes::new(),
                false,
            )],
        ),
        Source::new(
            12,
            Kind::DropCells,
            &[WalEntry::DropCells(
                KeySpace(4),
                CellId::Integer(1),
                CellId::Integer(3),
            )],
        ),
    ]
}

/// The frame of `sources` in a buffer that held other bytes before.
fn encoded(sources: &[Source], stream: &Stream, offset: u64) -> Vec<u8> {
    let batches: Vec<_> = sources.iter().map(Source::borrowed).collect();
    let mut out = vec![0xaa; encoded_len(&batches)];
    let len = encode(stream, offset, &batches, &mut out).expect("encode");
    assert_eq!(len, out.len(), "encoded length differs from encoded_len");
    out
}

/// A frame around an entry the encoder refuses to build, with true CRCs.
fn raw_frame(kind: Kind, entry: &[u8]) -> Vec<u8> {
    let records = BATCH_HEADER_LEN + RECORD_HEADER_LEN + entry.len();
    let body = records.next_multiple_of(ALIGN);
    let mut frame = vec![0; FRAME_HEADER_LEN + body];
    frame[..4].copy_from_slice(&(body as u32).to_be_bytes());
    let batch = &mut frame[FRAME_HEADER_LEN..];
    batch[..8].copy_from_slice(&1u64.to_be_bytes());
    batch[8..12].copy_from_slice(&((kind as u32) << COUNT_BITS | 1).to_be_bytes());
    batch[12..16].copy_from_slice(&(entry.len() as u32).to_be_bytes());
    batch[16..20].copy_from_slice(&crc32fast::hash(entry).to_be_bytes());
    batch[20..records].copy_from_slice(entry);
    reforge(&mut frame, &stream(), OFFSET).expect("a frame that parses");
    frame
}

/// The frame CRC that matches the headers of a changed frame, if it still
/// parses.
fn reforge(frame: &mut [u8], stream: &Stream, offset: u64) -> Option<()> {
    let (header, rest) = frame.split_first_chunk::<FRAME_HEADER_LEN>()?;
    let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let body = rest.get(..len as usize)?;
    let mut crc = FrameCrc::new(stream, offset, len);
    let mut at = 0;
    while at < body.len() {
        let (batch, end) = parse_batch(body, at)?;
        crc.update(&body[at..at + BATCH_HEADER_LEN]);
        for record in batch.records() {
            crc.update(&record.header.len.to_be_bytes());
            crc.update(&record.header.crc.to_be_bytes());
        }
        at = end.next_multiple_of(ALIGN);
        crc.update(body.get(end..at)?);
    }
    let crc = crc.finish();
    frame[4..FRAME_HEADER_LEN].copy_from_slice(&crc.to_be_bytes());
    Some(())
}

#[test]
fn golden_frame_keeps_its_bytes() {
    // Computed from the layout with Python's `zlib.crc32`, not with this code.
    const GOLDEN: &str = concat!(
        "000000789d41074b0000000000000009000000020000000c22e6238b01020003",
        "6b657976616c7565000000066e4a10340302676f6e650000000000000000000a",
        "800000010000000580853059010100016b00000000000000000000000000000c",
        "40000001000000141455313e0604000000000000000001000000000000000003",
    );
    let got: String = encoded(&sources(), &stream(), OFFSET)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(got, GOLDEN);
}

#[test]
fn a_frame_encoded_in_pieces_has_the_same_bytes() {
    let sources = sources();
    let batches: Vec<_> = sources.iter().map(Source::borrowed).collect();
    let whole = encoded(&sources, &stream(), OFFSET);
    for piece in [1, 7, 8, 13, whole.len() - 1, whole.len()] {
        // A stale buffer: every byte of a range is written.
        let mut pieced = vec![0xaa; whole.len()];
        for (index, out) in pieced.chunks_mut(piece).enumerate() {
            encode_range(&stream(), OFFSET, &batches, index * piece, out).expect("range");
        }
        assert_eq!(pieced, whole, "pieces of {piece}");
    }
    let past_end = encode_range(&stream(), OFFSET, &batches, whole.len(), &mut [0]);
    assert!(past_end.is_err());
}

#[test]
fn an_accepted_frame_returns_what_was_encoded() {
    let sources = sources();
    let mut bytes = encoded(&sources, &stream(), OFFSET);
    let len = bytes.len();
    bytes.extend_from_slice(&[0xee; 24]);
    let frame = accept(&bytes, &stream(), OFFSET).expect("accept");
    assert_eq!(frame.encoded_len(), len);
    assert_eq!(frame.last_sequence(), 12);
    let batches: Vec<_> = frame.batches().collect();
    assert_eq!(batches.len(), sources.len());
    for (batch, source) in batches.iter().zip(&sources) {
        assert_eq!(batch.sequence, source.sequence);
        assert_eq!(batch.kind, source.kind);
        assert_eq!(batch.offset % ALIGN, 0, "batch at {}", batch.offset);
        let records: Vec<_> = batch.records().collect();
        let headers: Vec<_> = records.iter().map(|record| record.header).collect();
        assert_eq!(headers, source.headers);
        for record in records {
            let stored = &bytes[record.offset..][..RECORD_HEADER_LEN + record.entry.len()];
            assert_eq!(
                &stored[RECORD_HEADER_LEN..],
                record.entry,
                "record at {}",
                record.offset
            );
            assert_eq!(&stored[..4], record.header.len.to_be_bytes());
        }
    }
}

#[test]
fn another_log_epoch_or_offset_rejects_the_frame() {
    let bytes = encoded(&sources(), &stream(), OFFSET);
    let other = |change: fn(&mut Stream)| {
        let mut other = stream();
        change(&mut other);
        accept(&bytes, &other, OFFSET).map(|_| ())
    };
    let rejected = Err(FrameError::FrameCrc);
    assert_eq!(other(|stream| stream.database[15] ^= 1), rejected);
    assert_eq!(other(|stream| stream.partition += 1), rejected);
    assert_eq!(other(|stream| stream.epoch += 1), rejected);
    assert_eq!(
        accept(&bytes, &stream(), OFFSET + ALIGN as u64).map(|_| ()),
        rejected
    );
    assert_eq!(
        accept(&bytes, &stream(), OFFSET + 1).map(|_| ()),
        Err(FrameError::Malformed)
    );
}

#[test]
fn every_flipped_byte_rejects_the_frame() {
    let bytes = encoded(&sources(), &stream(), OFFSET);
    for at in 0..bytes.len() {
        for bit in [0x01, 0x80] {
            let mut flipped = bytes.clone();
            flipped[at] ^= bit;
            assert!(
                accept(&flipped, &stream(), OFFSET).is_err(),
                "accepted with bit {bit:#04x} of byte {at} flipped"
            );
        }
    }
}

#[test]
fn a_record_damaged_before_the_copy_rejects_the_frame() {
    let records = sources()[0].records.len();
    for at in 0..records {
        let mut sources = sources();
        sources[0].records[at] ^= 0x01;
        let batches: Vec<_> = sources.iter().map(Source::borrowed).collect();
        let mut bytes = vec![0; encoded_len(&batches)];
        match write_frame(&stream(), OFFSET, &batches, &mut bytes) {
            // A damaged record header differs from the one in memory.
            Err(error) => assert_eq!(error, FrameError::Malformed, "byte {at}"),
            // A damaged entry differs from its CRC. `encode` asserts on such a
            // frame in a debug build.
            Ok(_) => assert!(
                accept(&bytes, &stream(), OFFSET).is_err(),
                "accepted with record byte {at} damaged before encode"
            ),
        }
    }
}

#[test]
fn cut_zero_and_oversized_frames_are_rejected() {
    let bytes = encoded(&sources(), &stream(), OFFSET);
    for len in 0..bytes.len() {
        assert_eq!(
            accept(&bytes[..len], &stream(), OFFSET).map(|_| ()),
            Err(FrameError::Truncated),
            "prefix of {len} bytes"
        );
    }
    let error = |bytes: &[u8]| accept(bytes, &stream(), OFFSET).map(|_| ());
    assert_eq!(error(&[0; 4096]), Err(FrameError::Malformed));
    let with = |at: usize, word: u32| {
        let mut changed = bytes.clone();
        changed[at..at + 4].copy_from_slice(&word.to_be_bytes());
        error(&changed)
    };
    assert_eq!(with(0, u32::MAX), Err(FrameError::Malformed));
    assert_eq!(
        with(0, MAX_BODY_BYTES as u32 + 8),
        Err(FrameError::TooLarge)
    );
    assert_eq!(with(0, MAX_BODY_BYTES as u32), Err(FrameError::Truncated));
    // Count of the first batch, then the length of its first record.
    assert_eq!(with(16, COUNT_MASK), Err(FrameError::Malformed));
    assert_eq!(with(16, 0), Err(FrameError::Malformed));
    assert_eq!(with(16, 3 << COUNT_BITS | 1), Err(FrameError::Malformed));
    assert_eq!(with(20, u32::MAX), Err(FrameError::Malformed));
    assert_eq!(with(20, 1), Err(FrameError::Malformed));
}

#[test]
fn entries_must_fit_their_batch_kind() {
    let cases: [(Kind, &[u8]); 7] = [
        // A kind that no frame carries.
        (Kind::Point, &[2, 0]),
        // A put whose key is longer than the entry.
        (Kind::Point, &[PUT_TAG, 0, 0, 2, b'k']),
        (Kind::Relocated, &[DELETE_TAG, 0, b'k']),
        (Kind::Point, &[DROP_CELLS_TAG, 0]),
        (Kind::DropCells, &[PUT_TAG, 0, 0, 0]),
        // One cell, and trailing bytes after two cells.
        (Kind::DropCells, &[DROP_CELLS_TAG, 0, 1, 0, 1, 9]),
        (Kind::DropCells, &[DROP_CELLS_TAG, 0, 1, 0, 0, 1, 0, 0, 9]),
    ];
    for (kind, entry) in cases {
        let bytes = raw_frame(kind, entry);
        assert_eq!(
            accept(&bytes, &stream(), OFFSET).map(|_| ()),
            Err(FrameError::Malformed),
            "{kind:?} {entry:?}"
        );
    }
    // Byte cell ids parse without a schema.
    let bytes = raw_frame(Kind::DropCells, &[DROP_CELLS_TAG, 0, 1, 0, 1, 9, 1, 0, 0]);
    accept(&bytes, &stream(), OFFSET).expect("two byte cells");
}

#[test]
fn push_record_refuses_what_accept_refuses() {
    let relocated_tag = WalEntry::Record(KeySpace(1), Bytes::new(), Bytes::new(), true);
    for entry in [relocated_tag, WalEntry::BatchStart(1)] {
        let mut records = BytesMut::new();
        assert_eq!(
            push_record(&mut records, &entry),
            Err(FrameError::Malformed),
            "{entry:?}"
        );
        assert!(records.is_empty(), "{entry:?} left {} bytes", records.len());
    }
}

#[test]
fn sequences_must_increase_within_and_across_frames() {
    let batch = |sequence| Source::new(sequence, Kind::Point, &[put(b"k", b"v")]);
    for second in [4, 5] {
        let sources = [batch(5), batch(second)];
        let batches: Vec<_> = sources.iter().map(Source::borrowed).collect();
        let mut out = vec![0xaa; encoded_len(&batches)];
        assert_eq!(
            encode(&stream(), OFFSET, &batches, &mut out),
            Err(FrameError::Malformed),
            "sequence {second} after 5"
        );
        assert!(out.iter().all(|&byte| byte == 0xaa), "bytes were written");
        // A frame that another writer built in that order is refused too.
        let mut bytes = encoded(&[batch(5), batch(6)], &stream(), OFFSET);
        let at = FRAME_HEADER_LEN
            + (BATCH_HEADER_LEN + sources[0].records.len()).next_multiple_of(ALIGN);
        bytes[at..at + 8].copy_from_slice(&second.to_be_bytes());
        reforge(&mut bytes, &stream(), OFFSET).expect("a frame that parses");
        assert_eq!(
            accept(&bytes, &stream(), OFFSET).map(|_| ()),
            Err(FrameError::Malformed),
            "sequence {second} after 5"
        );
    }
    let bytes = encoded(&[batch(5), batch(7)], &stream(), OFFSET);
    let frame = accept(&bytes, &stream(), OFFSET).expect("accept");
    assert!(frame.follows(None) && frame.follows(Some(4)));
    assert!(!frame.follows(Some(5)) && !frame.follows(Some(7)));
}

#[test]
fn sealing_copied_records_gives_the_bytes_of_encode() {
    let sources = sources();
    let batches: Vec<_> = sources.iter().map(Source::borrowed).collect();
    let mut out = vec![0xaa; encoded_len(&batches)];
    assert_eq!(
        seal(&stream(), OFFSET, &batches, &mut out),
        Err(FrameError::Malformed),
        "no record was copied"
    );
    assert!(out.iter().all(|&byte| byte == 0xaa), "bytes were written");
    for (at, batch) in records_offsets(&batches).zip(&batches) {
        out[at..at + batch.records.len()].copy_from_slice(batch.records);
    }
    assert_eq!(
        seal(&stream(), OFFSET, &batches, &mut out),
        Ok(out.len()),
        "seal of {} batches",
        batches.len()
    );
    assert_eq!(out, encoded(&sources, &stream(), OFFSET));
}

#[test]
fn encode_needs_a_batch_and_room_for_the_frame() {
    let sources = sources();
    let batches: Vec<_> = sources.iter().map(Source::borrowed).collect();
    let len = encoded_len(&batches);
    let mut out = vec![0; len];
    assert_eq!(
        encode(&stream(), OFFSET, &batches, &mut out[..len - 1]),
        Err(FrameError::TooLarge)
    );
    assert_eq!(
        encode(&stream(), OFFSET, &[], &mut out),
        Err(FrameError::Malformed)
    );
    // Headers that do not describe the records: a wrong length, two records'
    // headers swapped (the lengths add up), one header too few.
    let right = &sources[0].headers;
    let mut short = right.clone();
    short[0].len -= 1;
    let swapped = vec![right[1], right[0]];
    let fewer = right[..1].to_vec();
    out.fill(0xaa);
    for headers in [short, swapped, fewer] {
        let mut batch = sources[0].borrowed();
        batch.headers = &headers;
        assert_eq!(
            encode(&stream(), OFFSET, &[batch], &mut out),
            Err(FrameError::Malformed),
            "{headers:?}"
        );
    }
    assert!(out.iter().all(|&byte| byte == 0xaa), "bytes were written");
}

/// What holds for every accepted frame, whatever its bytes came from.
fn check_accepted(frame: &Frame<'_>, seed: u64) {
    let mut previous = None;
    for batch in frame.batches() {
        assert!(
            previous.is_none_or(|previous| batch.sequence > previous),
            "seed {seed}: sequence {} after {previous:?}",
            batch.sequence
        );
        previous = Some(batch.sequence);
        for record in batch.records() {
            assert_eq!(
                crc32fast::hash(record.entry),
                record.header.crc,
                "seed {seed}: record at {}",
                record.offset
            );
            check_entry(batch.kind, record.entry).expect("entry shape");
        }
    }
    assert_eq!(previous, Some(frame.last_sequence()), "seed {seed}");
}

#[test]
fn random_changes_are_rejected_unless_the_frame_crc_is_forged() {
    let bytes = encoded(&sources(), &stream(), OFFSET);
    let mut forged_accepts = 0;
    for seed in 0..20_000 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut changed = bytes.clone();
        for _ in 0..rng.gen_range(1..=4) {
            let at = rng.gen_range(0..changed.len());
            changed[at] = rng.r#gen();
        }
        if changed == bytes {
            continue;
        }
        assert!(
            accept(&changed, &stream(), OFFSET).is_err(),
            "seed {seed}: a changed frame was accepted"
        );
        if reforge(&mut changed, &stream(), OFFSET).is_some()
            && let Ok(frame) = accept(&changed, &stream(), OFFSET)
        {
            forged_accepts += 1;
            check_accepted(&frame, seed);
        }
    }
    // Forged frames reach the record and entry checks behind the frame CRC.
    assert!(forged_accepts > 0, "no forged frame was accepted");
}

#[test]
fn random_bytes_never_panic() {
    for seed in 0..20_000 {
        let mut rng = StdRng::seed_from_u64(seed);
        let len = rng.gen_range(0..256);
        let mut bytes: Vec<u8> = (0..len).map(|_| rng.r#gen()).collect();
        // A plausible length and small words reach the batch and record parser.
        if len >= FRAME_HEADER_LEN {
            let body = ((len - FRAME_HEADER_LEN) / ALIGN * ALIGN) as u32;
            bytes[..4].copy_from_slice(&body.to_be_bytes());
            for byte in &mut bytes[FRAME_HEADER_LEN..] {
                if rng.gen_bool(0.7) {
                    *byte %= 4;
                }
            }
        }
        if reforge(&mut bytes, &stream(), OFFSET).is_some() {
            if let Ok(frame) = accept(&bytes, &stream(), OFFSET) {
                check_accepted(&frame, seed);
            }
        } else {
            assert!(accept(&bytes, &stream(), OFFSET).is_err(), "seed {seed}");
        }
    }
}
