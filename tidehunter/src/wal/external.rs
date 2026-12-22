//! Preparation shared by initial, lookahead and inline external WAL grants.
use super::position::WalFileId;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

const ZERO_BYTES: usize = 1024 * 1024;
const ALIGNMENT: usize = 4096;

pub(super) struct ExternalPreparation {
    pub(super) prewrite: bool,
    /// Set only by [`super::Wal::open_owner`]: this stream may grant fragments
    /// to a remote writer. A single-host open leaves this false.
    live_owner: bool,
    /// Exclusive end of the file ids whole-file zero-filled at open. Only a
    /// file that existed on disk when this stream opened can hold stale bytes;
    /// the prewrite knob zeroes those at open. A file created in this run is a
    /// hole or a fallocated extent (reads see zeros), so it is prepared with
    /// fallocate only. Immutable after construction: the open publishes it
    /// before the mapper can read it.
    prewritten_through: u64,
    pub(super) ready: AtomicU64,
    bytes: AtomicU64,
    ns: AtomicU64,
    files: AtomicU64,
    #[cfg(test)]
    fail_before_ready: AtomicBool,
}

impl ExternalPreparation {
    pub(super) fn new(prewrite: bool, live_owner: bool, prewritten_through: u64) -> Self {
        Self {
            prewrite,
            live_owner,
            prewritten_through,
            ready: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            ns: AtomicU64::new(0),
            files: AtomicU64::new(0),
            #[cfg(test)]
            fail_before_ready: AtomicBool::new(false),
        }
    }

    /// Whether this stream is a live owner with no native deletion path.
    #[cfg(feature = "experimental-distributed")]
    pub(super) fn is_live_owner(&self) -> bool {
        self.live_owner
    }

    pub(super) fn stats(&self) -> (u64, u64, u64) {
        // Relaxed: diagnostic counters do not authorize grants or file access.
        (
            self.bytes.load(Ordering::Relaxed),
            self.ns.load(Ordering::Relaxed),
            self.files.load(Ordering::Relaxed),
        )
    }

    /// The initial opener, then the sole mapper, owns preparation. No file may
    /// be granted or written before this succeeds. The marker is memory-only:
    /// reopening an ungranted file repeats prewrite instead of trusting its size.
    pub(super) fn prepare(
        &self,
        file: &File,
        id: WalFileId,
        len: u64,
        scratch: &mut Vec<u8>,
    ) -> io::Result<()> {
        // Acquire pairs with publication below; ready generations only increase.
        if self.ready.load(Ordering::Acquire) > id.0 {
            return Ok(());
        }
        if len == 0 || len > i64::MAX as u64 || file.metadata()?.len() > len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid external WAL file size",
            ));
        }
        crate::distributed::sys::allocate(file, len)?;
        // A file created in this run is a hole or a fallocated extent: every
        // read inside it sees zeros, the recovery scan stops at the first one,
        // and a writer starting in it has nothing to clear (files.rs). Only a
        // file that existed on disk at open can hold stale bytes; the opt-in
        // prewrite zeroes those at open, one whole file at a time.
        if self.prewrite && id.0 < self.prewritten_through {
            self.zero_and_sync_at(file, 0, len, scratch)?;
        }
        #[cfg(test)]
        // Relaxed: deterministic fault injection, not an I/O ordering edge.
        if self.fail_before_ready.swap(false, Ordering::Relaxed) {
            return Err(io::Error::other("injected crash before prepared marker"));
        }
        // Release publishes successful preallocation, and (when enabled) the
        // whole-file prewrite and its data barrier, before any readiness check.
        self.ready.fetch_max(id.0 + 1, Ordering::Release);
        Ok(())
    }

    fn zero_and_sync_at(
        &self,
        file: &File,
        offset: u64,
        len: u64,
        scratch: &mut Vec<u8>,
    ) -> io::Result<()> {
        let started = Instant::now();
        // One reusable 1 MiB, 4096-aligned slice, without an unsafe allocator.
        if scratch.is_empty() {
            scratch.resize(ZERO_BYTES + ALIGNMENT - 1, 0);
        }
        let start = scratch.as_ptr().align_offset(ALIGNMENT);
        let zeros = &scratch[start..start + ZERO_BYTES];
        // Exactly ceil(len / 1 MiB) positional writes; never dirty a range the
        // caller has not proven ungranted. The sole preparer publishes readiness
        // only after this returns.
        for done in (0..len).step_by(ZERO_BYTES) {
            let count = (len - done).min(ZERO_BYTES as u64) as usize;
            file.write_all_at(&zeros[..count], offset + done)?;
            // Relaxed: bytes count successful work, including interrupted fills.
            self.bytes.fetch_add(count as u64, Ordering::Relaxed);
        }
        file.sync_data()?;
        // Relaxed: elapsed preparation work is diagnostic, not a readiness proof.
        self.ns.fetch_add(
            started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
        // Relaxed: completed zero-fill/data-sync operations are diagnostic only.
        self.files.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

/// Test-only FIEMAP probe shared by WAL and owner prewrite tests.
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod fiemap {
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
}

#[cfg(all(test, target_os = "linux"))]
#[path = "external_tests.rs"]
mod tests;
