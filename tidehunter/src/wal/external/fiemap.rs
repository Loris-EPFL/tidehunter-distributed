use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct Extent {
    logical: u64,
    physical: u64,
    length: u64,
    reserved64: [u64; 2],
    flags: u32,
    reserved: [u32; 3],
}

#[repr(C)]
struct Fiemap {
    start: u64,
    length: u64,
    flags: u32,
    mapped: u32,
    count: u32,
    reserved: u32,
    extents: [Extent; 256],
}

/// Mapped extents of `file[0..len]` as `(logical, length, unwritten)`,
/// after the kernel syncs delayed allocation (`FIEMAP_FLAG_SYNC`).
pub(crate) fn extents(file: &File, len: u64) -> Vec<(u64, u64, bool)> {
    const FS_IOC_FIEMAP: libc::c_ulong = 0xc020_660b;
    const FIEMAP_FLAG_SYNC: u32 = 1;
    const FIEMAP_EXTENT_UNWRITTEN: u32 = 0x800;
    let mut map = Fiemap {
        start: 0,
        length: len,
        flags: FIEMAP_FLAG_SYNC,
        mapped: 0,
        count: 256,
        reserved: 0,
        extents: [Extent::default(); 256],
    };
    // SAFETY: repr(C) header and its contiguous extent array match the Linux
    // fiemap ABI; count is the writable array capacity. file stays open.
    let status = unsafe { libc::ioctl(file.as_raw_fd(), FS_IOC_FIEMAP, &mut map) };
    assert_eq!(
        status,
        0,
        "test filesystem must support FIEMAP: {}",
        io::Error::last_os_error()
    );
    assert!(map.mapped < map.count, "bounded FIEMAP buffer exhausted");
    map.extents[..map.mapped as usize]
        .iter()
        .map(|extent| {
            (
                extent.logical,
                extent.length,
                extent.flags & FIEMAP_EXTENT_UNWRITTEN != 0,
            )
        })
        .collect()
}

/// Written extents cover `0..len` with no hole and no unwritten extent.
pub(crate) fn assert_written_extents(file: &File, len: u64) {
    let mut covered = 0;
    for (logical, length, unwritten) in extents(file, len) {
        assert!(!unwritten, "prewritten extent is still unwritten");
        assert_eq!(logical, covered, "hole in prewritten file");
        covered += length;
    }
    assert!(covered >= len, "prewritten file is not fully mapped");
}
