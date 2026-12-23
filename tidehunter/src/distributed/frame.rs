//! The log frame: its layout, its encoder and the one rule that accepts it.
//!
//! Frame, 8-aligned in the log: `len u32 | crc u32 | body`. The body is `len`
//! bytes, a multiple of 8: batches, each followed by 0..7 zero bytes.
//! Batch: `sequence u64 | kind (2 bits) count (30 bits) | count records`.
//! Record, as the native WAL writes it: `entry_len u32 | crc32(entry) u32 | entry`.
//! All integers are big endian.
//!
//! `crc` is the CRC-32 of a domain tag, the log identity, the frame offset,
//! `len`, and then, in log order, every batch header, every record header and
//! the padding. Entry bytes are covered by their record CRC alone, so a writer
//! hashes each entry once. Identity and offset are not stored: the reader knows
//! its log, and a frame of another log, epoch or offset fails the CRC.
//!
//! [`accept`] is the only test of a frame, for every reader. It uses no table
//! schema: a reader that accepted a frame before a schema change still accepts
//! it after.

use crate::crc::IntoBytesFixed;
use crate::db::WalEntry;
use crate::distributed::MAX_FRAME_BYTES;
use bytes::{BufMut, BytesMut};
use crc32fast::Hasher;
use std::fmt;

const ALIGN: usize = 8;
pub(crate) const FRAME_HEADER_LEN: usize = 8;
pub(crate) const BATCH_HEADER_LEN: usize = 12;
pub(crate) const RECORD_HEADER_LEN: usize = 8;
/// Tag and keyspace.
const MIN_ENTRY_LEN: usize = 2;
const COUNT_BITS: u32 = 30;
const COUNT_MASK: u32 = (1 << COUNT_BITS) - 1;
const CRC_DOMAIN: &[u8; 4] = b"thf4";
const MAX_BODY_BYTES: usize = MAX_FRAME_BYTES - FRAME_HEADER_LEN;

// Native `WalEntry` tags of the members a frame carries.
const PUT_TAG: u8 = 1;
const DELETE_TAG: u8 = 3;
const DROP_CELLS_TAG: u8 = 6;

/// The log a frame belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Stream {
    pub database: [u8; 16],
    pub partition: u32,
    pub epoch: u64,
}

/// What the members of a batch are.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Kind {
    /// Puts and deletes.
    Point = 0,
    /// One `DropCells` member.
    DropCells = 1,
    /// Puts that copy live values.
    Relocated = 2,
}

impl Kind {
    fn from_bits(bits: u32) -> Option<Self> {
        match bits {
            0 => Some(Self::Point),
            1 => Some(Self::DropCells),
            2 => Some(Self::Relocated),
            _ => None,
        }
    }
}

/// Length and CRC of one entry, computed once where the entry is encoded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RecordHeader {
    pub len: u32,
    pub crc: u32,
}

/// Append the record of `entry` to `records` and return its header. This is
/// the one place that hashes an entry on the write path: the frame CRC and the
/// index reuse the returned value.
///
/// A frame carries puts, deletes and range drops. A relocation copy is a put
/// (tag 1) in a [`Kind::Relocated`] batch; [`accept`] refuses every other
/// entry, so this refuses it too.
pub(crate) fn push_record(
    records: &mut BytesMut,
    entry: &WalEntry,
) -> Result<RecordHeader, FrameError> {
    if !matches!(
        entry,
        WalEntry::Record(_, _, _, false) | WalEntry::Remove(..) | WalEntry::DropCells(..)
    ) {
        return Err(FrameError::Malformed);
    }
    push_record_with(records, entry.len(), |records| {
        entry.write_into_bytes(records)
    })
}

/// [`push_record`] for an entry of `len` bytes that `write` appends, without
/// building a `WalEntry`. The caller writes only puts, deletes and range drops.
pub(crate) fn push_record_with(
    records: &mut BytesMut,
    len: usize,
    write: impl FnOnce(&mut BytesMut),
) -> Result<RecordHeader, FrameError> {
    let start = records.len();
    let len = u32::try_from(len).map_err(|_| FrameError::TooLarge)?;
    records.put_u32(len);
    records.put_u32(0);
    write(records);
    debug_assert_eq!(
        records.len() - start - RECORD_HEADER_LEN,
        len as usize,
        "an entry differs from its declared length"
    );
    let crc = crc32fast::hash(&records[start + RECORD_HEADER_LEN..]);
    records[start + 4..start + RECORD_HEADER_LEN].copy_from_slice(&crc.to_be_bytes());
    Ok(RecordHeader { len, crc })
}

/// The header of a batch of `count` records, `count` at most 2^30 - 1.
pub(crate) fn batch_header(sequence: u64, kind: Kind, count: u32) -> [u8; BATCH_HEADER_LEN] {
    let mut header = [0; BATCH_HEADER_LEN];
    header[..8].copy_from_slice(&sequence.to_be_bytes());
    header[8..].copy_from_slice(&((kind as u32) << COUNT_BITS | count).to_be_bytes());
    header
}

/// The sequence, kind and record count of the batch header at the front of
/// `bytes`; `None` if the header is cut short or its kind or count is not
/// valid.
pub(crate) fn parse_batch_header(bytes: &[u8]) -> Option<(u64, Kind, u32)> {
    let header = bytes.first_chunk::<BATCH_HEADER_LEN>()?;
    let [s0, s1, s2, s3, s4, s5, s6, s7, w0, w1, w2, w3] = *header;
    let word = u32::from_be_bytes([w0, w1, w2, w3]);
    let kind = Kind::from_bits(word >> COUNT_BITS)?;
    let count = word & COUNT_MASK;
    if count == 0 || (kind == Kind::DropCells && count != 1) {
        return None;
    }
    let sequence = u64::from_be_bytes([s0, s1, s2, s3, s4, s5, s6, s7]);
    Some((sequence, kind, count))
}

/// One batch to encode, from the values its writer holds in memory.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BatchSource<'a> {
    pub sequence: u64,
    pub kind: Kind,
    /// The records [`push_record`] wrote, back to back.
    pub records: &'a [u8],
    /// The headers [`push_record`] returned for them. The frame CRC is built
    /// from these and never from `records`, so a damaged copy of a header
    /// cannot get a valid CRC.
    pub headers: &'a [RecordHeader],
}

/// Bytes of the frame that holds `batches`.
pub(crate) fn encoded_len(batches: &[BatchSource<'_>]) -> usize {
    batches.iter().fold(FRAME_HEADER_LEN, |len, batch| {
        len + (BATCH_HEADER_LEN + batch.records.len()).next_multiple_of(ALIGN)
    })
}

/// Where the records of each batch go in the frame of `batches`, for a writer
/// that copies them there itself and then calls [`seal`].
pub(crate) fn records_offsets<'a>(
    batches: &'a [BatchSource<'_>],
) -> impl Iterator<Item = usize> + 'a {
    batches.iter().scan(FRAME_HEADER_LEN, |at, batch| {
        let records = *at + BATCH_HEADER_LEN;
        *at = (records + batch.records.len()).next_multiple_of(ALIGN);
        Some(records)
    })
}

/// Write the frame of `batches` for `offset` of `stream` to the front of `out`
/// and return its length. Every byte of that length is written, padding
/// included: `out` may hold an older frame. Nothing is written on an error.
///
/// The caller keeps sequences strictly increasing across the frames of a log;
/// [`accept`] with [`Frame::follows`] rejects a frame that breaks the order.
pub(crate) fn encode(
    stream: &Stream,
    offset: u64,
    batches: &[BatchSource<'_>],
    out: &mut [u8],
) -> Result<usize, FrameError> {
    let len = write_frame(stream, offset, batches, out)?;
    debug_check(&out[..len], stream, offset);
    Ok(len)
}

/// Write bytes `from..from + out.len()` of the frame [`encode`] writes for
/// these batches, so a frame larger than one write buffer goes out in pieces.
/// The range ends inside the frame. Nothing is written on an error.
pub(crate) fn encode_range(
    stream: &Stream,
    offset: u64,
    batches: &[BatchSource<'_>],
    from: usize,
    out: &mut [u8],
) -> Result<(), FrameError> {
    let len = check_frame(offset, batches, MAX_FRAME_BYTES)?;
    let to = from
        .checked_add(out.len())
        .filter(|&to| to <= len)
        .ok_or(FrameError::TooLarge)?;
    // Copy the part of the frame's `bytes` at `at` that lies in the range.
    let mut put = |at: usize, bytes: &[u8]| {
        let (start, end) = (at.max(from), (at + bytes.len()).min(to));
        if start < end {
            out[start - from..end - from].copy_from_slice(&bytes[start - at..end - at]);
        }
    };
    // At most `MAX_BODY_BYTES`, so it fits.
    let body = (len - FRAME_HEADER_LEN) as u32;
    put(0, &body.to_be_bytes());
    put(4, &frame_crc(stream, offset, body, batches).to_be_bytes());
    let mut at = FRAME_HEADER_LEN;
    for batch in batches {
        // At most `COUNT_MASK`, checked by `check_frame`.
        let header = batch_header(batch.sequence, batch.kind, batch.headers.len() as u32);
        put(at, &header);
        at += BATCH_HEADER_LEN;
        put(at, batch.records);
        at += batch.records.len();
        let end = at.next_multiple_of(ALIGN);
        put(at, &[0; ALIGN][..end - at]);
        at = end;
    }
    Ok(())
}

/// [`encode`] for an `out` that already holds every batch's records at
/// [`records_offsets`]: writes the headers, the padding and the CRC. It fails
/// if the record headers in `out` are not the ones in memory, as after a
/// missing or wrong copy. It does not hash the entries.
pub(crate) fn seal(
    stream: &Stream,
    offset: u64,
    batches: &[BatchSource<'_>],
    out: &mut [u8],
) -> Result<usize, FrameError> {
    let len = check_frame(offset, batches, out.len())?;
    let copied = records_offsets(batches)
        .zip(batches)
        .all(|(at, batch)| records_match(&out[at..at + batch.records.len()], batch.headers));
    if !copied {
        return Err(FrameError::Malformed);
    }
    write_headers(stream, offset, batches, &mut out[..len]);
    debug_check(&out[..len], stream, offset);
    Ok(len)
}

fn debug_check(frame: &[u8], stream: &Stream, offset: u64) {
    debug_assert!(
        accept(frame, stream, offset).is_ok(),
        "the writer built a frame at {offset} that accept refuses"
    );
}

/// [`encode`] without the check of its own result.
fn write_frame(
    stream: &Stream,
    offset: u64,
    batches: &[BatchSource<'_>],
    out: &mut [u8],
) -> Result<usize, FrameError> {
    let len = check_frame(offset, batches, out.len())?;
    for (at, batch) in records_offsets(batches).zip(batches) {
        out[at..at + batch.records.len()].copy_from_slice(batch.records);
    }
    write_headers(stream, offset, batches, &mut out[..len]);
    Ok(len)
}

/// The length of the frame of `batches`, if `accept` would take it and it fits
/// `room` bytes.
fn check_frame(offset: u64, batches: &[BatchSource<'_>], room: usize) -> Result<usize, FrameError> {
    if batches.is_empty() || !offset.is_multiple_of(ALIGN as u64) {
        return Err(FrameError::Malformed);
    }
    let mut previous = None;
    for batch in batches {
        let count = batch.headers.len();
        if count == 0
            || count > COUNT_MASK as usize
            || (batch.kind == Kind::DropCells && count != 1)
            || previous.is_some_and(|previous| batch.sequence <= previous)
            || !records_match(batch.records, batch.headers)
        {
            return Err(FrameError::Malformed);
        }
        previous = Some(batch.sequence);
    }
    let len = encoded_len(batches);
    if len > MAX_FRAME_BYTES || len > room {
        return Err(FrameError::TooLarge);
    }
    Ok(len)
}

/// Everything of the checked `frame` but the records: batch headers, padding,
/// length and CRC.
fn write_headers(stream: &Stream, offset: u64, batches: &[BatchSource<'_>], frame: &mut [u8]) {
    // At most `MAX_BODY_BYTES`, so it fits.
    let body = (frame.len() - FRAME_HEADER_LEN) as u32;
    let mut at = FRAME_HEADER_LEN;
    for batch in batches {
        // At most `COUNT_MASK`, checked by `check_frame`.
        let header = batch_header(batch.sequence, batch.kind, batch.headers.len() as u32);
        frame[at..at + BATCH_HEADER_LEN].copy_from_slice(&header);
        at += BATCH_HEADER_LEN + batch.records.len();
        let end = at.next_multiple_of(ALIGN);
        frame[at..end].fill(0);
        at = end;
    }
    frame[..4].copy_from_slice(&body.to_be_bytes());
    let crc = frame_crc(stream, offset, body, batches);
    frame[4..FRAME_HEADER_LEN].copy_from_slice(&crc.to_be_bytes());
}

/// The CRC of the frame of `batches` with `body` bytes after its header, at
/// `offset` of `stream`. It hashes the headers in memory and no entry, so a
/// writer knows it before the records are copied.
pub(crate) fn frame_crc(
    stream: &Stream,
    offset: u64,
    body: u32,
    batches: &[BatchSource<'_>],
) -> u32 {
    let mut crc = FrameCrc::new(stream, offset, body);
    for batch in batches {
        crc.update(&batch_header(
            batch.sequence,
            batch.kind,
            batch.headers.len() as u32,
        ));
        for record in batch.headers {
            crc.update(&record.len.to_be_bytes());
            crc.update(&record.crc.to_be_bytes());
        }
        let len = BATCH_HEADER_LEN + batch.records.len();
        crc.update(&[0; ALIGN][..len.next_multiple_of(ALIGN) - len]);
    }
    crc.finish()
}

/// True when `records` is exactly the records that `headers` describe. A
/// writer whose two copies differ must fail before the write: the native tier
/// confirms the bytes, and [`accept`] would refuse them later.
fn records_match(records: &[u8], headers: &[RecordHeader]) -> bool {
    let mut rest = records;
    let matched = headers.iter().all(|&header| {
        let Some((stored, after)) = rest.split_first_chunk::<RECORD_HEADER_LEN>() else {
            return false;
        };
        let Some(next) = after.get(header.len as usize..) else {
            return false;
        };
        rest = next;
        record_header(stored) == header
    });
    matched && rest.is_empty()
}

/// An accepted frame.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Frame<'a> {
    body: &'a [u8],
    first_sequence: u64,
    last_sequence: u64,
}

impl<'a> Frame<'a> {
    /// Bytes of the frame; the next frame of the log starts right after them.
    pub(crate) fn encoded_len(&self) -> usize {
        FRAME_HEADER_LEN + self.body.len()
    }

    /// The order rule of a log: true when this frame may follow one that ended
    /// with sequence `previous`.
    pub(crate) fn follows(&self, previous: Option<u64>) -> bool {
        previous.is_none_or(|previous| self.first_sequence > previous)
    }

    pub(crate) fn last_sequence(&self) -> u64 {
        self.last_sequence
    }

    pub(crate) fn batches(&self) -> impl Iterator<Item = Batch<'a>> + use<'a> {
        let body = self.body;
        let mut at = 0;
        std::iter::from_fn(move || {
            let (batch, end) = parse_batch(body, at)?;
            at = end.next_multiple_of(ALIGN);
            Some(batch)
        })
    }
}

/// One batch of an accepted frame.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Batch<'a> {
    pub sequence: u64,
    pub kind: Kind,
    /// Records in the batch.
    pub count: u32,
    /// Offset of the batch header from the start of the frame.
    pub offset: usize,
    records: &'a [u8],
}

impl<'a> Batch<'a> {
    /// Bytes of the batch: its header and records, without padding.
    pub(crate) fn encoded_len(&self) -> usize {
        BATCH_HEADER_LEN + self.records.len()
    }

    pub(crate) fn records(&self) -> impl Iterator<Item = Record<'a>> + use<'a> {
        let mut rest = self.records;
        let mut offset = self.offset + BATCH_HEADER_LEN;
        std::iter::from_fn(move || {
            let (header, after) = rest.split_first_chunk::<RECORD_HEADER_LEN>()?;
            let header = record_header(header);
            let (entry, next) = after.split_at_checked(header.len as usize)?;
            let record = Record {
                offset,
                header,
                entry,
            };
            offset += RECORD_HEADER_LEN + entry.len();
            rest = next;
            Some(record)
        })
    }
}

/// One record of an accepted frame.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Record<'a> {
    /// Offset of the record header from the start of the frame.
    pub offset: usize,
    pub header: RecordHeader,
    pub entry: &'a [u8],
}

/// Bytes of the frame that starts with `header`, header included, if a frame
/// can have that length. A reader asks this before it has the frame, bounds
/// the answer by the end of its extent, and only then allocates: a torn header
/// can claim up to [`MAX_FRAME_BYTES`].
pub(crate) fn declared_len(header: &[u8; FRAME_HEADER_LEN]) -> Result<usize, FrameError> {
    let [l0, l1, l2, l3, ..] = *header;
    let body = u32::from_be_bytes([l0, l1, l2, l3]) as usize;
    // A zero page declares length 0.
    if body == 0 || !body.is_multiple_of(ALIGN) {
        return Err(FrameError::Malformed);
    }
    if body > MAX_BODY_BYTES {
        return Err(FrameError::TooLarge);
    }
    Ok(FRAME_HEADER_LEN + body)
}

/// Accept the frame that starts at `bytes[0]`, offset `offset` of `stream`.
/// `bytes` may continue past the frame, up to the end of its extent.
///
/// A frame is valid only if its structure, every record CRC and the frame CRC
/// are all valid. Every length is checked against the bytes that exist before
/// it is used, and nothing is allocated.
///
/// The caller also applies [`Frame::follows`] to the previous frame.
pub(crate) fn accept<'a>(
    bytes: &'a [u8],
    stream: &Stream,
    offset: u64,
) -> Result<Frame<'a>, FrameError> {
    if !offset.is_multiple_of(ALIGN as u64) {
        return Err(FrameError::Malformed);
    }
    let (header, rest) = bytes
        .split_first_chunk::<FRAME_HEADER_LEN>()
        .ok_or(FrameError::Truncated)?;
    let [.., c0, c1, c2, c3] = *header;
    let stored = u32::from_be_bytes([c0, c1, c2, c3]);
    let body_len = declared_len(header)? - FRAME_HEADER_LEN;
    let body = rest.get(..body_len).ok_or(FrameError::Truncated)?;
    // At most `MAX_BODY_BYTES`, so it fits.
    let mut crc = FrameCrc::new(stream, offset, body_len as u32);
    let mut at = 0;
    let mut first_sequence = None;
    let mut last_sequence = None;
    while at < body.len() {
        let (batch, end) = parse_batch(body, at).ok_or(FrameError::Malformed)?;
        if last_sequence.is_some_and(|last| batch.sequence <= last) {
            return Err(FrameError::Malformed);
        }
        first_sequence = first_sequence.or(Some(batch.sequence));
        last_sequence = Some(batch.sequence);
        crc.update(&body[at..at + BATCH_HEADER_LEN]);
        for record in batch.records() {
            check_entry(batch.kind, record.entry)?;
            if crc32fast::hash(record.entry) != record.header.crc {
                return Err(FrameError::RecordCrc);
            }
            crc.update(&record.header.len.to_be_bytes());
            crc.update(&record.header.crc.to_be_bytes());
        }
        // `body` is a multiple of the alignment long, so the padding is inside.
        at = end.next_multiple_of(ALIGN);
        let padding = &body[end..at];
        if padding.iter().any(|&byte| byte != 0) {
            return Err(FrameError::Malformed);
        }
        crc.update(padding);
    }
    if crc.finish() != stored {
        return Err(FrameError::FrameCrc);
    }
    match (first_sequence, last_sequence) {
        (Some(first_sequence), Some(last_sequence)) => Ok(Frame {
            body,
            first_sequence,
            last_sequence,
        }),
        // Unreachable: the body is not empty.
        _ => Err(FrameError::Malformed),
    }
}

/// The batch that starts at `at` of `body`, and the end of its last record.
/// `None` if its header or a record length does not fit the body.
fn parse_batch(body: &[u8], at: usize) -> Option<(Batch<'_>, usize)> {
    let bytes = body.get(at..)?;
    let (sequence, kind, count) = parse_batch_header(bytes)?;
    let rest = &bytes[BATCH_HEADER_LEN..];
    let mut len = 0;
    for _ in 0..count {
        let (header, after) = rest.get(len..)?.split_first_chunk::<RECORD_HEADER_LEN>()?;
        let entry = record_header(header).len as usize;
        if entry < MIN_ENTRY_LEN || entry > after.len() {
            return None;
        }
        len += RECORD_HEADER_LEN + entry;
    }
    let batch = Batch {
        sequence,
        kind,
        count,
        offset: FRAME_HEADER_LEN + at,
        records: &rest[..len],
    };
    Some((batch, at + BATCH_HEADER_LEN + len))
}

fn record_header(bytes: &[u8; RECORD_HEADER_LEN]) -> RecordHeader {
    let [l0, l1, l2, l3, c0, c1, c2, c3] = *bytes;
    RecordHeader {
        len: u32::from_be_bytes([l0, l1, l2, l3]),
        crc: u32::from_be_bytes([c0, c1, c2, c3]),
    }
}

/// The shape of a native entry, as far as no table schema is needed.
fn check_entry(kind: Kind, entry: &[u8]) -> Result<(), FrameError> {
    let valid = match (kind, entry) {
        (Kind::Point | Kind::Relocated, [PUT_TAG, _, k0, k1, rest @ ..]) => {
            usize::from(u16::from_be_bytes([*k0, *k1])) <= rest.len()
        }
        (Kind::Point, [DELETE_TAG, _, ..]) => true,
        (Kind::DropCells, [DROP_CELLS_TAG, _, cells @ ..]) => skip_cell(cells)
            .and_then(skip_cell)
            .is_some_and(<[u8]>::is_empty),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(FrameError::Malformed)
    }
}

/// The bytes after the encoded `CellId` at the front of `bytes`.
fn skip_cell(bytes: &[u8]) -> Option<&[u8]> {
    match bytes.split_first()? {
        (0, rest) => rest.get(8..),
        (1, rest) => {
            let (len, rest) = rest.split_first_chunk::<2>()?;
            rest.get(usize::from(u16::from_be_bytes(*len))..)
        }
        _ => None,
    }
}

/// CRC-32 over the frame's header pieces. They are a few bytes each, so they
/// are gathered before hashing: `crc32fast` uses SIMD from 128 bytes.
struct FrameCrc {
    hasher: Hasher,
    buffer: [u8; 256],
    filled: usize,
}

impl FrameCrc {
    fn new(stream: &Stream, offset: u64, len: u32) -> Self {
        let mut crc = Self {
            hasher: Hasher::new(),
            buffer: [0; 256],
            filled: 0,
        };
        crc.update(CRC_DOMAIN);
        crc.update(&stream.database);
        crc.update(&stream.partition.to_be_bytes());
        crc.update(&stream.epoch.to_be_bytes());
        crc.update(&offset.to_be_bytes());
        crc.update(&len.to_be_bytes());
        crc
    }

    /// `bytes` is one header piece: 16 bytes at most.
    fn update(&mut self, bytes: &[u8]) {
        if self.filled + bytes.len() > self.buffer.len() {
            self.hasher.update(&self.buffer[..self.filled]);
            self.filled = 0;
        }
        self.buffer[self.filled..self.filled + bytes.len()].copy_from_slice(bytes);
        self.filled += bytes.len();
    }

    fn finish(mut self) -> u32 {
        self.hasher.update(&self.buffer[..self.filled]);
        self.hasher.finalize()
    }
}

/// Why a frame is not accepted or not encoded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FrameError {
    /// Fewer bytes than the header or the declared length: a cut tail.
    Truncated,
    /// The frame is above [`MAX_FRAME_BYTES`] or the output buffer.
    TooLarge,
    /// Offset, length, order, batch, record or entry shape.
    Malformed,
    /// An entry does not match its record CRC.
    RecordCrc,
    /// The frame CRC does not match the headers, identity and offset.
    FrameCrc,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Truncated => "frame is cut short",
            Self::TooLarge => "frame is above its length bound",
            Self::Malformed => "frame structure is invalid",
            Self::RecordCrc => "record CRC mismatch",
            Self::FrameCrc => "frame CRC mismatch",
        })
    }
}

impl std::error::Error for FrameError {}

#[cfg(test)]
mod tests;
