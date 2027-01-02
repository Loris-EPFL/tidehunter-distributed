//! The error of the owner's log.

use super::*;

#[derive(Debug)]
pub enum StorageError {
    Io(io::Error),
    Wal(WalError),
    Codec(CodecError),
    Group(GroupError),
    Invalid(&'static str),
    WrongDatabase,
    Fenced,
    Sealed,
    Capacity,
    /// Only the test barriers answer this.
    #[cfg(test)]
    NeedsPersistence,
    Poisoned,
    /// Unresolved external bytes failed frame/identity validation; no no-effect
    /// result is implied. Revocation and frontier-based recovery are required.
    IncompleteLiveFrame,
    /// A close of this extent is executing: it dropped the state lock for its
    /// suffix scan, so its frontier and outcome are not readable yet. The
    /// request changed nothing; the caller retries after the close completes.
    LiveCloseInProgress,
    /// A current-generation file would exceed the per-owner cap. Returned
    /// before any WAL file is preallocated, witnessed, or exported.
    CurrentFileCapExhausted(nvmeof::CurrentFileCapExhausted),
    /// Effects may exist. Resolve the original identity after recovery.
    Unknown(WalError),
}

impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<CodecError> for StorageError {
    fn from(e: CodecError) -> Self {
        Self::Codec(e)
    }
}
impl From<GroupError> for StorageError {
    fn from(e: GroupError) -> Self {
        Self::Group(e)
    }
}
impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if matches!(self, Self::IncompleteLiveFrame) {
            return f.write_str("incomplete live frame: outcome unknown; recovery required");
        }
        if let Self::CurrentFileCapExhausted(error) = self {
            return error.fmt(f);
        }
        write!(f, "{self:?}")
    }
}
impl std::error::Error for StorageError {}
