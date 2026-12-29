//! Namespaces backed by regular files, for fixtures without a block device.

use super::*;

impl LiveNamespace {
    /// Local-file functional qualification only. This does not qualify NVMe hardware.
    pub fn open_local_file(
        path: &Path,
        bytes: u64,
        block_size: u32,
        access: LiveNamespaceAccess,
    ) -> io::Result<Self> {
        Self::open_fixture_file(path, bytes, block_size, access, true)
    }

    /// Buffered regular-file control for workstation measurements, not NVMe qualification.
    pub(crate) fn open_local_file_buffered(
        path: &Path,
        bytes: u64,
        block_size: u32,
        access: LiveNamespaceAccess,
    ) -> io::Result<Self> {
        Self::open_fixture_file(path, bytes, block_size, access, false)
    }

    fn open_fixture_file(
        path: &Path,
        bytes: u64,
        block_size: u32,
        access: LiveNamespaceAccess,
        direct: bool,
    ) -> io::Result<Self> {
        if !Self::valid_geometry(bytes, block_size) {
            return Err(invalid("invalid fixture geometry"));
        }
        let direct = if direct { sys::direct_io_flag()? } else { 0 };
        let file = OpenOptions::new()
            .read(true)
            .write(access == LiveNamespaceAccess::ReadWrite)
            .custom_flags(libc::O_CLOEXEC | direct)
            .open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() != bytes {
            return Err(invalid("invalid local file fixture"));
        }
        Ok(Self {
            file,
            bytes,
            block_size,
            access,
            controller_lease: None,
        })
    }
}
