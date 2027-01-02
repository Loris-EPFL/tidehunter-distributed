//! A scan over packed frames, with which tests name the frames a client wrote.

use super::*;
use std::io;

/// One frame the scan accepted, as a physical offset and exact length.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PlacedFrame {
    pub(crate) start: u64,
    pub(crate) len: u32,
}

/// Why a packed scan stopped.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ScanStop {
    /// The scan reached the declared frontier.
    #[default]
    Frontier,
    /// The next four bytes are zero: the unwritten tail of the last page.
    Zero,
    /// The next frame failed the shape rule.
    Invalid,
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

/// Parse packed frames from `start` while the shape rule accepts them and the
/// declared frontier allows them. `read` must fill the requested slice at the
/// requested absolute offset.
pub(crate) fn scan<R>(
    mut read: R,
    start: u64,
    through: u64,
    end: u64,
    max_frame: u64,
    max_frames: usize,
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
