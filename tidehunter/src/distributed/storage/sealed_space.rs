//! The disk space of a sealed generation. Its WAL files are preallocated
//! whole and nothing writes to them again, so the blocks above the sealed end
//! are given back to the file system: holes are punched, and no name or length
//! changes. Single-node needs none of this, because it writes on in the same
//! files.
//!
//! The end is the one the seal record holds: recovery reads a sealed stream no
//! further, so nothing there is ever read again. ext4 and XFS free the blocks. An
//! older binary refuses the punched files, so there is no downgrade.

use super::{trim_sealed_end, wal_file_id};
use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

const BLOCK_BYTES: u64 = 4096;

/// What a file system may keep for its own records of a punched file.
const EXTENT_RECORD_BYTES: u64 = 64 << 10;

/// The sealed end of the generation in `directory`, `None` without a seal
/// record or when the record cannot be trusted.
pub(crate) fn sealed_end(directory: &Path, generation: u64) -> Option<u64> {
    trim_sealed_end(directory, generation).ok().flatten()
}

/// The bytes a WAL file of `file_bytes` must have allocated: all of it, or,
/// in a generation sealed at `end`, the blocks up to that end. The file starts
/// at stream offset `file_index * file_bytes`.
pub(crate) fn required_allocation(end: Option<u64>, file_index: u64, file_bytes: u64) -> u64 {
    let Some(end) = end else {
        return file_bytes;
    };
    end.saturating_sub(file_index.saturating_mul(file_bytes))
        .min(file_bytes)
        .next_multiple_of(BLOCK_BYTES)
}

/// [`required_allocation`] of the WAL file at `path`, which an owner keeps as
/// `epoch_<generation>/wal_<index>`. Any other path needs the whole file.
pub(crate) fn required_allocation_of(path: &Path, file_bytes: u64) -> u64 {
    let number = |path: &Path, prefix| {
        let name = path.file_name()?.to_str()?.strip_prefix(prefix)?;
        (name.len() == 16)
            .then(|| u64::from_str_radix(name, 16).ok())
            .flatten()
    };
    let named = path.parent().and_then(|directory| {
        Some((
            directory,
            number(directory, "epoch_")?,
            number(path, "wal_")?,
        ))
    });
    let Some((directory, generation, file_index)) = named else {
        return file_bytes;
    };
    required_allocation(sealed_end(directory, generation), file_index, file_bytes)
}

/// A sealed generation to give blocks back of. It holds no handle of the
/// generation's log, so a trim finds the log unused meanwhile.
pub(crate) struct SealedSpace {
    pub(crate) generation: u64,
    pub(crate) directory: PathBuf,
    /// The appended frontier of the generation's sealed log.
    pub(crate) frontier: u64,
    pub(crate) file_bytes: u64,
}

impl SealedSpace {
    /// Punches a hole from the sealed end to the end of every WAL file. It
    /// does nothing unless the seal record names the log's frontier. A file or
    /// the directory may go away meanwhile, by a retirement or a trim. One
    /// file's failure does not stop the others; the first one is returned.
    pub(crate) fn give_back(&self, stop: &AtomicBool) -> io::Result<()> {
        let end = sealed_end(&self.directory, self.generation);
        if end != Some(self.frontier) {
            return Ok(());
        }
        let entries = match fs::read_dir(&self.directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let mut result = Ok(());
        for entry in entries {
            // Relaxed: it only ends the sweep early; the join orders the rest.
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let entry = entry?;
            let Some(file_index) = wal_file_id(&entry).map_err(io::Error::other)? else {
                continue;
            };
            let keep = required_allocation(end, file_index, self.file_bytes);
            result = result.and(punch_above(&entry.path(), keep, self.file_bytes));
        }
        result
    }
}

/// Gives back the blocks of the WAL file at `path` from `keep` to its end.
pub(crate) fn punch_above(path: &Path, keep: u64, file_bytes: u64) -> io::Result<()> {
    let above = file_bytes.saturating_sub(keep);
    // The whole file lies below the end. It can hold more than its length,
    // for the file system's records, and an empty hole is refused.
    if above == 0 {
        return Ok(());
    }
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    // A file that was punched holds at most the file system's records above
    // `keep`, so a later open costs it one `stat`.
    if !metadata.is_file()
        || metadata.len() != file_bytes
        || metadata.blocks().saturating_mul(512)
            <= keep.saturating_add(EXTENT_RECORD_BYTES.min(above / 2))
    {
        return Ok(());
    }
    let file = match OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    crate::distributed::sys::punch_hole(&file, keep, above)
}
