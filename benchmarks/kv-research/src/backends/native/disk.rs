//! What the database holds on disk, and the value WAL files it has removed
//! since the client opened it. The engine counts the stripes and the bytes that
//! relocation copies; nothing counts what a single node frees.

use std::collections::HashMap;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

/// Value WAL files are named `wal_<id>`; index WAL files are not counted.
const VALUE_WAL_PREFIX: &str = "wal_";

pub(super) struct DiskUse {
    root: PathBuf,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    /// Allocated bytes of each value WAL file at the last sample.
    wal_files: HashMap<PathBuf, u64>,
    retired_files: u64,
    retired_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DiskSample {
    /// Allocated bytes of every file of the database.
    pub(super) disk_bytes: u64,
    pub(super) retired_wal_files: u64,
    /// As last seen: a file that grew after that sample counts with less.
    pub(super) retired_wal_bytes: u64,
}

impl DiskUse {
    pub(super) fn new(root: &Path) -> io::Result<Self> {
        let usage = Self {
            root: root.to_path_buf(),
            seen: Mutex::default(),
        };
        usage.sample()?;
        Ok(usage)
    }

    pub(super) fn sample(&self) -> io::Result<DiskSample> {
        // Held over the walk, so that two samples cannot cross each other.
        let mut guard = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let seen = &mut *guard;
        let mut wal_files = HashMap::with_capacity(seen.wal_files.len());
        let mut disk_bytes = 0;
        walk(&self.root, &mut |path, name, bytes| {
            disk_bytes += bytes;
            if name.starts_with(VALUE_WAL_PREFIX) {
                wal_files.insert(path, bytes);
            }
        })?;
        for (path, bytes) in &seen.wal_files {
            if !wal_files.contains_key(path) {
                let bytes = *bytes;
                seen.retired_files += 1;
                seen.retired_bytes += bytes;
            }
        }
        seen.wal_files = wal_files;
        Ok(DiskSample {
            disk_bytes,
            retired_wal_files: seen.retired_files,
            retired_wal_bytes: seen.retired_bytes,
        })
    }
}

/// Every file below `directory` with its allocated bytes. The engine removes
/// files while this runs: one that vanished is not there.
fn walk(directory: &Path, found: &mut impl FnMut(PathBuf, &str, u64)) -> io::Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if metadata.is_dir() {
            walk(&entry.path(), found)?;
        } else {
            let name = entry.file_name();
            found(
                entry.path(),
                &name.to_string_lossy(),
                metadata.blocks() * 512,
            );
        }
    }
    Ok(())
}
