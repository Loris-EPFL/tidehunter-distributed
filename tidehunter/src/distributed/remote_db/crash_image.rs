//! Shared crash-image copying for distributed tests.
//!
//! A crash image is a frozen directory tree. Copying a fully allocated source
//! file must keep it allocated (the owner checks sealed files for holes), while
//! copying a sparse source must preserve its holes instead of materializing
//! every zero gap on the test disk.

#[cfg(target_os = "linux")]
use std::fs::File;
use std::path::Path;

/// Copies `from` to `to`. An existing `to` keeps its inode: `File::create`
/// truncates it in place, as `restore_in_place` requires. A source removed
/// while the image is taken is skipped.
#[cfg(target_os = "linux")]
pub(super) fn copy_file(from: &Path, to: &Path) {
    use std::io;
    use std::os::unix::fs::{FileExt, MetadataExt};
    use std::os::unix::io::AsRawFd;

    const CHUNK: usize = 64 * 1024;

    let source = match File::open(from) {
        Ok(source) => source,
        // A database thread can remove a temporary file between read_dir and
        // the copy; the image is taken after its removal.
        Err(error) if error.kind() == io::ErrorKind::NotFound => return,
        Err(error) => panic!("open the copied file {from:?}: {error}"),
    };
    let metadata = source.metadata().expect("stat the copied file");
    let len = metadata.len();
    let dense = metadata.blocks().saturating_mul(512) >= len;
    let target = File::create(to).expect("create the file copy");
    target
        .set_permissions(metadata.permissions())
        .expect("copy the permissions");
    target.set_len(len).expect("size the file copy");

    let mut chunk = vec![0; CHUNK];
    let mut copy_range = |start: u64, end: u64| {
        let mut offset = start;
        while offset < end {
            let take = usize::try_from((end - offset).min(CHUNK as u64)).unwrap();
            source
                .read_exact_at(&mut chunk[..take], offset)
                .expect("read the copied file");
            target
                .write_all_at(&chunk[..take], offset)
                .expect("write the file copy");
            offset += take as u64;
        }
    };

    if len > 0 {
        if dense {
            // The owner checks a preallocated (dense) file by its allocation.
            // Keep the whole range allocated even when block rounding makes a
            // short source look dense to the block-count test.
            allocate(&target, 0, len);
            copy_range(0, len);
        } else {
            let mut offset = 0;
            while offset < len {
                let data = seek(&source, offset, libc::SEEK_DATA)
                    .unwrap_or_else(|error| panic!("seek data in {from:?}: {error}"));
                let Some(data) = data else { break };
                if data >= len {
                    break;
                }
                let hole = seek(&source, data, libc::SEEK_HOLE)
                    .unwrap_or_else(|error| panic!("seek hole in {from:?}: {error}"))
                    .unwrap_or(len)
                    .min(len);
                assert!(
                    hole > data,
                    "invalid data range [{data}, {hole}) in {from:?}"
                );
                // Allocate only the source's allocated extents. Holes stay holes.
                allocate(&target, data, hole - data);
                copy_range(data, hole);
                offset = hole;
            }
        }
    }

    let copied = target.metadata().expect("stat the file copy");
    assert!(
        !dense || copied.blocks().saturating_mul(512) >= len,
        "the copy of the allocated file {from:?} is sparse: {} of {len} bytes allocated",
        copied.blocks().saturating_mul(512)
    );

    fn allocate(file: &File, offset: u64, len: u64) {
        let offset = libc::off_t::try_from(offset).expect("file offset exceeds off_t");
        let len = libc::off_t::try_from(len).expect("file length exceeds off_t");
        // SAFETY: `file` owns a live descriptor for the call, the range is
        // within off_t and fallocate retains no pointer to this frame.
        let result =
            unsafe { libc::fallocate(file.as_raw_fd(), libc::FALLOC_FL_KEEP_SIZE, offset, len) };
        assert_eq!(
            result,
            0,
            "allocate {len} bytes at {offset}: {}",
            io::Error::last_os_error()
        );
    }

    fn seek(file: &File, offset: u64, whence: libc::c_int) -> io::Result<Option<u64>> {
        let offset = libc::off_t::try_from(offset)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        // SAFETY: `file` owns a live descriptor for the call and lseek retains
        // no pointer to this frame.
        let result = unsafe { libc::lseek(file.as_raw_fd(), offset, whence) };
        if result >= 0 {
            return Ok(Some(result as u64));
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ENXIO) {
            // No data at or after the offset.
            return Ok(None);
        }
        Err(error)
    }
}

/// Non-Linux hosts have no SEEK_DATA/SEEK_HOLE or fallocate contract in this
/// test helper; retain the full copy there.
#[cfg(not(target_os = "linux"))]
pub(super) fn copy_file(from: &Path, to: &Path) {
    match std::fs::copy(from, to) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("crash image of {from:?} failed: {error}"),
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};

    #[test]
    fn copy_file_preserves_holes_inode_permissions_and_skips_removed_sources() {
        let root = tempdir::TempDir::new("crash-image-copy").unwrap();
        let from = root.path().join("from");
        let to = root.path().join("to");
        let source = File::create(&from).unwrap();
        let len = 8 * 1024 * 1024u64;
        source.set_len(len).unwrap();
        source.write_all_at(b"head", 0).unwrap();
        source.write_all_at(b"tail", len - 4).unwrap();
        source
            .set_permissions(std::fs::Permissions::from_mode(0o640))
            .unwrap();
        let existing = File::create(&to).unwrap();
        let inode = existing.metadata().unwrap().ino();
        drop(existing);

        copy_file(&from, &to);

        let image = File::open(&to).unwrap();
        let metadata = image.metadata().unwrap();
        assert_eq!(metadata.ino(), inode, "the existing target inode changed");
        assert_eq!(metadata.permissions().mode() & 0o777, 0o640);
        let mut bytes = [0u8; 4];
        image.read_exact_at(&mut bytes, 0).unwrap();
        assert_eq!(&bytes, b"head");
        image.read_exact_at(&mut bytes, len - 4).unwrap();
        assert_eq!(&bytes, b"tail");
        assert!(
            metadata.blocks().saturating_mul(512) < len,
            "the sparse source was materialised densely"
        );
        assert!(metadata.blocks() > 0, "the copied data lost its allocation");

        let missing = root.path().join("missing");
        let absent = root.path().join("absent");
        copy_file(&missing, &absent);
        assert!(!absent.exists(), "a removed source created an image file");

        let empty = root.path().join("empty");
        let empty_copy = root.path().join("empty-copy");
        File::create(&empty).unwrap();
        copy_file(&empty, &empty_copy);
        assert_eq!(empty_copy.metadata().unwrap().len(), 0);
    }

    #[test]
    fn copy_file_keeps_a_dense_source_allocated() {
        let root = tempdir::TempDir::new("crash-image-dense").unwrap();
        let from = root.path().join("from");
        let to = root.path().join("to");
        let source = File::create(&from).unwrap();
        let len = 128 * 1024u64;
        crate::distributed::sys::allocate(&source, len).unwrap();
        drop(source);

        copy_file(&from, &to);

        let image = File::open(&to).unwrap();
        let metadata = image.metadata().unwrap();
        assert!(
            metadata.blocks().saturating_mul(512) >= len,
            "the dense source became sparse: {} allocated of {len}",
            metadata.blocks().saturating_mul(512)
        );
    }
}
