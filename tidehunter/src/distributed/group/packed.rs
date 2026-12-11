//! Packed live frames: exact frame lengths and whole-page write granularity.
//!
//! The leased WAL layout rounds every frame up to `LIVE_BLOCK_SIZE` bytes, so a
//! small frame permanently wastes the remainder of its last block. Packed mode
//! lays frames out back to back with their exact 8-byte-aligned length and uses
//! the block page only as the write unit. The page write reproduces every byte
//! below its fill point identically, so a torn rewrite at logical-block
//! granularity cannot lose an acknowledged byte (design `local://ParLeased.md`
//! §15 and §16).
//!
//! Recovery parses frames by exact length from the durable root and stops at
//! the first shape-invalid frame. The caller applies the outer CRC and group
//! decode, which stops the same scan at the first integrity failure. Zero bytes
//! are not a frame (`len == 0` fails the `>= 24` bound), so the unwritten tail
//! of a page terminates the scan exactly as the block layout's zero padding
//! did.
//!
//! This module holds no state: [`scan`] is a pure reader-driven parser and
//! [`page_floor`]/[`page_ceil`] are the page geometry the lease path shares.

use std::io;

#[cfg(test)]
mod tests;

/// One logical block of the exported namespace; the smallest write the kernel
/// NVMe-oF namespace accepts.
pub(crate) const PACKED_PAGE_BYTES: u64 = crate::distributed::group::LIVE_BLOCK_SIZE as u64;

/// Smallest frame: the 8-byte outer CRC header and the 16-byte group header.
pub(crate) const PACKED_MIN_FRAME_BYTES: u64 = 24;

/// The lowest page boundary at or below `offset`.
pub(crate) fn page_floor(offset: u64) -> u64 {
    offset / PACKED_PAGE_BYTES * PACKED_PAGE_BYTES
}

/// The lowest page boundary at or above `offset`.
pub(crate) fn page_ceil(offset: u64) -> u64 {
    page_floor(offset.saturating_add(PACKED_PAGE_BYTES - 1))
}

/// Whether `len` bytes at `start` name a packed frame inside the granted
/// window. `through` is the declared adopted frontier, `end` the extent end and
/// `max_frame` the configured frame cap.
pub(crate) fn frame_len_is_valid(
    len: u64,
    start: u64,
    through: u64,
    end: u64,
    max_frame: u64,
) -> bool {
    // Frames start 8-aligned because every member and both headers are
    // 8-aligned and the extent starts on a page boundary.
    start.is_multiple_of(8)
        && len >= PACKED_MIN_FRAME_BYTES
        && len.is_multiple_of(8)
        && len <= max_frame
        && start
            .checked_add(len)
            .is_some_and(|frame_end| frame_end <= through && frame_end <= end)
}

/// If `cursor` sits in the zero padding of a live packed extent's last page,
/// the block at the next page boundary carries the skip marker (design §15.4).
/// Returns that boundary; `None` at a page boundary or when the header is not
/// zero.
///
/// Only a live stream places its extent-tail marker at the page boundary: a
/// block-layout live frame ends page-aligned (so this never triggers), and an
/// ordinary stream's fragment marker sits exactly at its append end, where a
/// zero header means a lost marker rather than page padding. Callers must
/// therefore gate this on a live stream.
pub(crate) fn packed_tail_skip(cursor: u64, header: &[u8]) -> Option<u64> {
    (!cursor.is_multiple_of(PACKED_PAGE_BYTES) && header == [0u8; 8]).then(|| page_ceil(cursor))
}

/// Whether a decoded frame's header matches the geometry its physical start and
/// length claim. Version 3 is the block layout (page-aligned start, page-multiple
/// length); version 2 is the packed exact layout (8-aligned start and length).
pub(crate) fn frame_geometry_is_valid(start: u64, len: usize, header: &[u8]) -> bool {
    let len = len as u64;
    if header == [0, 3, 0, 12] {
        start.is_multiple_of(PACKED_PAGE_BYTES) && len.is_multiple_of(PACKED_PAGE_BYTES)
    } else if header == [0, 2, 0, 0] {
        start.is_multiple_of(8) && len.is_multiple_of(8) && len >= PACKED_MIN_FRAME_BYTES
    } else {
        false
    }
}

/// One frame the scan accepted, as a physical offset and exact length.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PlacedFrame {
    pub(crate) start: u64,
    pub(crate) len: u32,
}

/// Why a packed scan stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScanStop {
    /// The scan reached the declared frontier.
    Frontier,
    /// The next four bytes are zero: the unwritten tail of the last page.
    Zero,
    /// The next frame failed the shape rule.
    Invalid,
    /// The next frame would cross the committed-prefix witness.
    Witness,
    /// The caller's frame cap for this scan was reached.
    Limit,
}

/// The frames a packed scan accepted and the first byte it did not.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct PackedScan {
    pub(crate) frames: Vec<PlacedFrame>,
    /// First byte after the last accepted frame.
    pub(crate) accepted_end: u64,
    pub(crate) stop: ScanStop,
}

impl Default for ScanStop {
    fn default() -> Self {
        Self::Frontier
    }
}

/// Parse packed frames from `start` while the shape rule accepts them and the
/// declared frontier and witness allow them. `read` must fill the requested
/// slice at the requested absolute offset.
///
/// The scan reads four bytes per frame, not a page: the caller's `through`
/// bounds the read, so a frame that is not fully declared is never read.
/// Integrity beyond the shape rule (outer CRC and group decode) belongs to the
/// caller and stops the same walk at the first failure.
pub(crate) fn scan<R>(
    mut read: R,
    start: u64,
    through: u64,
    end: u64,
    max_frame: u64,
    max_frames: usize,
    witness: Option<u64>,
) -> io::Result<PackedScan>
where
    R: FnMut(u64, &mut [u8]) -> io::Result<()>,
{
    let mut scan = PackedScan {
        frames: Vec::new(),
        accepted_end: start,
        stop: ScanStop::Frontier,
    };
    let mut cursor = start;
    let mut header = [0u8; 4];
    loop {
        if cursor >= through {
            scan.stop = ScanStop::Frontier;
            break;
        }
        if scan.frames.len() >= max_frames {
            scan.stop = ScanStop::Limit;
            break;
        }
        if witness.is_some_and(|witness| cursor >= witness) {
            scan.stop = ScanStop::Witness;
            break;
        }
        read(cursor, &mut header)?;
        let payload = u32::from_be_bytes(header) as u64;
        if payload == 0 {
            scan.stop = ScanStop::Zero;
            break;
        }
        let Some(len) = payload.checked_add(8) else {
            scan.stop = ScanStop::Invalid;
            break;
        };
        if !frame_len_is_valid(len, cursor, through, end, max_frame) {
            scan.stop = ScanStop::Invalid;
            break;
        }
        let frame_end = cursor + len;
        if witness.is_some_and(|witness| frame_end > witness) {
            scan.stop = ScanStop::Witness;
            break;
        }
        scan.frames.push(PlacedFrame {
            start: cursor,
            // Shape validation proved `len` fits the 32-bit frame header.
            len: len as u32,
        });
        cursor = frame_end;
        scan.accepted_end = cursor;
    }
    Ok(scan)
}

/// Number of bytes one packed flush writes for `[start, end)`: whole pages from
/// the page that holds `start` through the page that holds the last byte.
pub(crate) fn flush_len(start: u64, end: u64) -> Option<u64> {
    if end < start {
        return None;
    }
    page_ceil(end).checked_sub(page_floor(start))
}
