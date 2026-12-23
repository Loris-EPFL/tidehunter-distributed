//! Coordinator file I/O accounting and the diagnostics clock.
//!
//! Coordinator file I/O is a process-wide cumulative counter set (relaxed
//! atomics), so a benchmark can assign writes to its windows by the time they
//! happened. Nothing here takes a lock: callers pass values that they captured
//! under the locks they already hold, in the existing lock order.

use super::install_metadata;
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

static DIAGNOSTICS_ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);

/// Nanoseconds since the process diagnostics origin. Window markers and
/// admission wait rows use this one monotonic clock, never owner clocks.
pub fn diagnostics_clock_ns() -> u64 {
    u64::try_from(DIAGNOSTICS_ORIGIN.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Completed file work: payload bytes and syncs.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileIo {
    /// Payload bytes issued by completed writes. A renamed temporary counts once.
    pub bytes: u64,
    pub file_syncs: u64,
    pub dir_syncs: u64,
}

impl FileIo {
    /// One `install_metadata` call: temporary write, file sync, rename, and
    /// one parent directory sync.
    fn installed(bytes: usize) -> Self {
        Self {
            bytes: bytes as u64,
            file_syncs: 1,
            dir_syncs: 1,
        }
    }
}

/// Coordinator files by category: the authority manifest (callback-start
/// adoption and open), the durable-cut record. The index WAL and control
/// region are the native stack's own files and are not counted here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CoordinatorIoCategory {
    /// Callback-start adoption: one manifest replacement.
    ManifestAdopt,
    /// Authority manifest writes during open.
    Open,
    /// `durable-cut.v1` record writes.
    DurableCut,
}

const CATEGORIES: usize = 3;

struct IoCounters {
    bytes: AtomicU64,
    file_syncs: AtomicU64,
    dir_syncs: AtomicU64,
}

impl IoCounters {
    const fn new() -> Self {
        Self {
            bytes: AtomicU64::new(0),
            file_syncs: AtomicU64::new(0),
            dir_syncs: AtomicU64::new(0),
        }
    }

    fn load(&self) -> FileIo {
        // Relaxed: independent statistics; a snapshot is not an atomic set.
        FileIo {
            bytes: self.bytes.load(Ordering::Relaxed),
            file_syncs: self.file_syncs.load(Ordering::Relaxed),
            dir_syncs: self.dir_syncs.load(Ordering::Relaxed),
        }
    }
}

/// Process-wide: the sum over every coordinator database of this process.
static COORDINATOR_IO: [IoCounters; CATEGORIES] = [const { IoCounters::new() }; CATEGORIES];
pub(super) fn record_coordinator_io(category: CoordinatorIoCategory, io: FileIo) {
    let counters = &COORDINATOR_IO[category as usize];
    // Relaxed: independent cumulative statistics.
    counters.bytes.fetch_add(io.bytes, Ordering::Relaxed);
    counters
        .file_syncs
        .fetch_add(io.file_syncs, Ordering::Relaxed);
    counters
        .dir_syncs
        .fetch_add(io.dir_syncs, Ordering::Relaxed);
}

/// `install_metadata` plus its counted work, recorded under `category`.
pub(super) fn install_counted(
    path: &Path,
    name: &str,
    bytes: &[u8],
    category: CoordinatorIoCategory,
) -> std::io::Result<FileIo> {
    install_metadata(path, name, bytes)?;
    Ok(record_installed(bytes.len(), category))
}

/// Count one completed `install_metadata` of `len` bytes.
pub(super) fn record_installed(len: usize, category: CoordinatorIoCategory) -> FileIo {
    let io = FileIo::installed(len);
    record_coordinator_io(category, io);
    io
}

/// Cumulative coordinator file work of this process, by category.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorIoSnapshot {
    pub manifest_adopt: FileIo,
    pub open: FileIo,
    pub durable_cut: FileIo,
}

pub fn coordinator_io_snapshot() -> CoordinatorIoSnapshot {
    let load = |category: CoordinatorIoCategory| COORDINATOR_IO[category as usize].load();
    CoordinatorIoSnapshot {
        manifest_adopt: load(CoordinatorIoCategory::ManifestAdopt),
        open: load(CoordinatorIoCategory::Open),
        durable_cut: load(CoordinatorIoCategory::DurableCut),
    }
}
