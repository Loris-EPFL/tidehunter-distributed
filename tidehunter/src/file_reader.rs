use bytes::BytesMut;
use minibytes::Bytes;
use std::alloc::Layout;
use std::fs::{File, OpenOptions};
use std::io;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

pub struct FileReader {
    file: Arc<File>,
    direct_io: bool,
}

impl FileReader {
    pub fn new(file: Arc<File>, direct_io: bool) -> Self {
        Self { file, direct_io }
    }

    /// Returns new un-initialized buffer of a given size
    #[allow(clippy::uninit_vec)] // todo look more into it?
    pub fn io_buffer(size: usize, direct_io: bool) -> Vec<u8> {
        if direct_io {
            unsafe {
                const PAGE_SIZE: usize = 4 * 1024;
                let layout = Layout::from_size_align(size, PAGE_SIZE).unwrap();
                let mem = std::alloc::alloc(layout);
                Vec::from_raw_parts(mem, size, size)
            }
        } else {
            let mut v = Vec::with_capacity(size);
            unsafe { v.set_len(size) };
            v
        }
    }

    pub fn io_buffer_bytes(size: usize, direct_io: bool) -> BytesMut {
        let buffer = Self::io_buffer(size, direct_io);
        BytesMut::from(bytes::Bytes::from(buffer))
    }

    pub fn read_exact_at(&self, pos: u64, len: usize) -> io::Result<Bytes> {
        if self.direct_io {
            let range = pos..(pos + len as u64);
            let (read_range, map_range) = align_range(range);
            let mut buffer =
                Self::io_buffer((read_range.end - read_range.start) as usize, self.direct_io);
            self.file.read_exact_at(&mut buffer, read_range.start)?;
            let buffer = Bytes::from(buffer);
            let buffer = buffer.slice(map_range);
            Ok(buffer)
        } else {
            let mut buffer = Self::io_buffer(len, self.direct_io);
            self.file.read_exact_at(&mut buffer, pos)?;
            Ok(Bytes::from(buffer))
        }
    }
}

/// Aligns given range with specified alignment (const 512 bytes right now).
/// This adjusts given arbitrary range to a range that can be used with direct io.
///
/// Returns two ranges:
///  - **Read range** - potentially bigger range aligned for direct IO.
///  - **Map range** - Range that maps region that has been read into the originally requested region.
fn align_range(range: Range<u64>) -> (Range<u64>, Range<usize>) {
    let range_len = range.end - range.start;
    let read_range =
        align_down(range.start, DIRECT_IO_ALIGNMENT)..align_up(range.end, DIRECT_IO_ALIGNMENT);
    let map_start = (range.start - read_range.start) as usize;
    let map_end = map_start + range_len as usize;
    let map_range = map_start..map_end;
    (read_range, map_range)
}

const DEFAULT_ALIGNMENT: u64 = 8;
const DIRECT_IO_ALIGNMENT: u64 = 512;

pub(crate) const fn align_size(v: u64, direct_io: bool) -> u64 {
    if direct_io {
        align_up(v, DIRECT_IO_ALIGNMENT)
    } else {
        align_up(v, DEFAULT_ALIGNMENT)
    }
}

const fn align_down(v: u64, align: u64) -> u64 {
    v / align * align
}

const fn align_up(v: u64, align: u64) -> u64 {
    align_down(v + align - 1, align)
}

#[doc(hidden)]
pub fn set_direct_options(options: &mut OpenOptions, direct_io: bool) {
    if direct_io {
        set_o_direct(options)
    }
}

#[cfg(all(unix, any(target_arch = "x86_64", target_arch = "aarch64")))]
fn set_o_direct(options: &mut OpenOptions) {
    {
        // O_DIRECT values are architecture-specific on Linux
        #[cfg(target_arch = "x86_64")]
        const O_DIRECT: i32 = 0x4000;

        #[cfg(target_arch = "aarch64")]
        const O_DIRECT: i32 = 0x10000;

        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(O_DIRECT);
    }
}

#[cfg(not(unix))]
fn set_o_direct(_options: &mut OpenOptions) {
    unimplemented!("set_o_direct not implemented non-unix systems");
}

#[cfg(test)]
mod tests;
