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
//! Adoption and recovery parse frames by exact length and stop at the first
//! shape-invalid frame ([`frame_len_is_valid`]). The caller applies frame
//! acceptance and batch decode, which stop the same walk at the first integrity
//! failure. Zero bytes are not a frame (`len == 0` fails the `>= 24` bound), so
//! the unwritten tail of a page terminates the walk exactly as the block
//! layout's zero padding did.
//!
//! This module holds no state: it is the shape rule and the page geometry the
//! lease path shares ([`page_floor`]/[`page_ceil`]).

#[cfg(test)]
mod test_access;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use test_access::{PlacedFrame, ScanStop, scan};

/// One logical block of the exported namespace; the smallest write the kernel
/// NVMe-oF namespace accepts.
pub(crate) const PACKED_PAGE_BYTES: u64 = crate::distributed::group::LIVE_BLOCK_SIZE as u64;

/// Smallest frame: its 8-byte header and one batch of one 2-byte entry, padded.
pub(crate) const PACKED_MIN_FRAME_BYTES: u64 = 32;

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

/// Number of bytes one packed flush writes for `[start, end)`: whole pages from
/// the page that holds `start` through the page that holds the last byte.
pub(crate) fn flush_len(start: u64, end: u64) -> Option<u64> {
    if end < start {
        return None;
    }
    page_ceil(end).checked_sub(page_floor(start))
}
