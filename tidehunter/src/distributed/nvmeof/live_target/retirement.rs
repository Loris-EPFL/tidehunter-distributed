//! Repeatable target cleanup for one durably retired WAL inode.
use super::*;

impl LiveTargetManager {
    /// Finish the target side of one owner retirement whose durable
    /// `cleanup_pending` entry names exactly `(wal_path, device, inode)`. The
    /// caller verified that entry; this call never authorizes deletion. It
    /// requires no remaining export of the path and an absent WAL path, syncs
    /// the WAL parent, removes the matching tombstone if present, and syncs
    /// the sealed-marker directory even when the tombstone was already gone,
    /// so a crash after either sync repeats safely. A marker with another
    /// identity is refused.
    pub fn finish_retired_file(
        &mut self,
        wal_path: &Path,
        device: u64,
        inode: u64,
    ) -> io::Result<()> {
        self.usable()?;
        self.revoke_unpublished_file(wal_path)?;
        // By path: the file is unlinked, so a newer one may hold its inode.
        if self
            .exports
            .iter()
            .any(|export| export.file.path == wal_path)
        {
            return Err(invalid("retired WAL namespace is still registered"));
        }
        let marker = self.sealed_file(wal_path)?;
        if marker
            .as_ref()
            .is_some_and(|marker| (marker.device, marker.inode) != (device, inode))
        {
            return Err(invalid("sealed WAL marker names another inode"));
        }
        self.sync_unlinked(wal_path, "retired WAL path still exists")?;
        let result = (|| {
            if marker.is_some() {
                match fs::remove_file(self.marker_path(wal_path)?) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            self.sealed_directory.sync_all()
        })();
        if let Err(error) = &result {
            self.quarantine("finish retired file", wal_path.display(), error);
        }
        result
    }

    /// Release a marker before unlink only for a lookahead file covered by a
    /// durable generation trim intent. The caller proves the sealed boundary
    /// and holds the lifecycle gate. A missing marker is a repeated release.
    pub(crate) fn release_trim_lookahead(
        &mut self,
        path: &Path,
        crash_before_sync: bool,
    ) -> io::Result<()> {
        self.usable()?;
        // A staged archive shard may still export the file.
        self.revoke_unpublished_file(path)?;
        if self.exports.iter().any(|export| export.file.path == path) {
            return Err(invalid("WAL namespace is still registered"));
        }
        if let Some(identity) = self.sealed_file(path)? {
            if self.exports.iter().any(|export| {
                export.file.path == path
                    || (export.file.device, export.file.inode) == (identity.device, identity.inode)
            }) {
                return Err(invalid("WAL namespace is still registered"));
            }
            drop(self.file(&identity)?);
            let result = fs::remove_file(self.marker_path(path)?).and_then(|()| {
                if crash_before_sync {
                    return Err(io::Error::other(
                        "injected crash before marker directory sync",
                    ));
                }
                self.sealed_directory.sync_all()
            });
            if let Err(error) = &result {
                self.quarantine("release trim lookahead", path.display(), error);
            }
            result
        } else {
            self.sealed_directory.sync_all()
        }
    }

    /// Proves that the unlinked WAL stays unlinked: its path is absent, its
    /// parent directory is protected and synced. `present` is the refusal when
    /// the path exists.
    pub(super) fn sync_unlinked(&self, path: &Path, present: &'static str) -> io::Result<()> {
        match fs::symlink_metadata(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(invalid(present)),
        }
        let parent = path
            .parent()
            .ok_or_else(|| invalid("WAL has no parent directory"))?;
        if !self.fixture {
            check_path(parent, false)?;
        }
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(parent)?
            .sync_all()
    }
}
