//! Preparation shared by initial, lookahead and inline external WAL grants.
use super::position::WalFileId;
use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

const ZERO_BYTES: usize = 1024 * 1024;
const ALIGNMENT: usize = 4096;

pub(super) struct ExternalPreparation {
    pub(super) prewrite: bool,
    /// Set only by [`super::Wal::open_owner`]: this stream may grant fragments
    /// to a remote writer. A single-host open leaves this false.
    live_owner: bool,
    /// The stream's file span, fixed at construction. Converts a fragment
    /// start to its file id for the per-file materialization decision.
    wal_file_size: u64,
    /// Exclusive end of the file ids whole-file zero-filled at open. Only a
    /// file that existed on disk when this stream opened can hold stale bytes;
    /// the prewrite knob zeroes those at open and they need no fragment fill.
    /// A file created in this run is a hole or a fallocated extent (reads see
    /// zeros), so it is prepared with fallocate only and, on the synchronous
    /// tier, materializes one lease fragment at a time. Immutable after
    /// construction: the open publishes it before the mapper can read it.
    prewritten_through: u64,
    /// Set when the owner's durability tier is synchronous. A leased fragment
    /// must then hold written extents before a grant exposes it: every DSYNC or
    /// FUA frame that lands in a fallocated extent pays an extent conversion
    /// and a metadata journal commit on the acknowledgement path. The native
    /// tier acknowledges at the page cache and converts during writeback, so it
    /// never pays that and must not pay a fill.
    materialize_sync: AtomicBool,
    pub(super) ready: AtomicU64,
    /// Absolute fragment starts whose zero fill and data barrier completed. An
    /// entry is inserted once, after `sync_data`, and never removed.
    materialized: Mutex<BTreeSet<u64>>,
    /// Exclusive end of the last reserved grant. Grants are prefix ordered, so
    /// a fragment starting below this cannot be filled: the coordinator may
    /// already name those bytes.
    granted_through: AtomicU64,
    bytes: AtomicU64,
    ns: AtomicU64,
    files: AtomicU64,
    #[cfg(test)]
    fail_before_ready: AtomicBool,
}

impl ExternalPreparation {
    pub(super) fn new(
        prewrite: bool,
        live_owner: bool,
        wal_file_size: u64,
        prewritten_through: u64,
    ) -> Self {
        Self {
            prewrite,
            live_owner,
            wal_file_size,
            prewritten_through,
            materialize_sync: AtomicBool::new(false),
            ready: AtomicU64::new(0),
            materialized: Mutex::new(BTreeSet::new()),
            granted_through: AtomicU64::new(0),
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

    /// The log's durability tier is fixed with its frontier. Only a synchronous
    /// owner needs the fragment fill on the acknowledgement path.
    pub(super) fn set_materialize_sync(&self, synchronous: bool) {
        // Release publishes the tier to the mapper's Acquire check.
        self.materialize_sync.store(synchronous, Ordering::Release);
    }

    /// A file whole-zero-filled at open needs no fragment fill: its bytes are
    /// written zeros and a fill would rewrite them. A file created in this run
    /// (fallocated only) needs one on the synchronous tier, because a DSYNC or
    /// FUA frame that lands in an unwritten extent pays an extent conversion
    /// and a metadata journal commit on the acknowledgement path. The native
    /// tier acknowledges at the page cache and converts during writeback, so
    /// it never pays that and must not pay a fill.
    fn materializes_live(&self, file: u64) -> bool {
        self.live_owner
            && self.materialize_sync.load(Ordering::Acquire)
            && file >= self.prewritten_through
    }

    /// True when a grant may expose this fragment without a fill: the tier or
    /// the file needs none, the fragment is already filled, or it lies below
    /// the grant watermark and can never be filled again.
    pub(super) fn fragment_ready(&self, fragment: u64) -> bool {
        !self.materializes_live(fragment / self.wal_file_size)
            || fragment < self.granted_through.load(Ordering::Acquire)
            || self.materialized.lock().contains(&fragment)
    }

    /// Publish the exclusive end of a reserved grant. A fill refuses anything
    /// below it, so a grant can never expose a fragment that was rewritten.
    pub(super) fn note_granted_through(&self, end: u64) {
        self.granted_through.fetch_max(end, Ordering::Release);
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
        // prewrite zeroes those at open, one whole file at a time. A live
        // owner leaves every other allocation unwritten here and materializes
        // one lease fragment at a time on the preparation path, because the
        // file can be orders of magnitude larger than the fragment a grant
        // needs.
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

    /// Write zeros over exactly one fragment and make them durable before
    /// marking it ready. The mapper is the sole caller and serializes fills, so
    /// the membership check and the fill cannot interleave with another fill.
    ///
    /// Crash consistency: `fragment_ready` gates every grant, this function
    /// alone publishes a fragment, and it publishes only after `sync_data`.
    /// A fragment below `granted_through` is refused because a grant already
    /// covers bytes the coordinator may name, so a later call can never rewrite
    /// granted bytes. The filled range was exposed to no grant, and a written
    /// zero page and a fallocated zero page are indistinguishable to the
    /// recovery scan: the fill can neither hide nor resurrect a frame.
    pub(super) fn materialize_fragment(
        &self,
        file: &File,
        fragment: u64,
        offset: u64,
        len: u64,
        scratch: &mut Vec<u8>,
    ) -> io::Result<()> {
        if !self.materializes_live(fragment / self.wal_file_size) {
            return Ok(());
        }
        let granted = self.granted_through.load(Ordering::Acquire);
        if fragment < granted || self.materialized.lock().contains(&fragment) {
            return Ok(());
        }
        self.zero_and_sync_at(file, offset, len, scratch)?;
        // The filled pages are clean and durable. Drop them so a fill does not
        // pin a whole zeroed fragment in the page cache until eviction. A
        // refused drop only costs memory, so it is not an error.
        let _ = crate::distributed::sys::drop_page_cache(file, offset, len);
        // Entries below the watermark are dead: both readiness checks answer
        // from `granted_through` first, so the set never needs to keep them.
        let mut materialized = self.materialized.lock();
        let granted = self.granted_through.load(Ordering::Acquire);
        materialized.retain(|&filled| filled >= granted);
        materialized.insert(fragment);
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
