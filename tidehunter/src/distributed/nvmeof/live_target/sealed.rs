//! Durable markers that keep a sealed file from being exported writable.
use super::*;

/// A sealed marker records its file's size, so the file and its name are durable
/// before the marker is: a power loss never leaves a marker that its own file
/// fails. A retired file or directory is unlinked already and has nothing left
/// to sync.
pub(super) fn sync_if_present(path: &Path, sync: fn(&File) -> io::Result<()>) -> io::Result<()> {
    hooks::Hooks::before_marked_sync(path)?;
    match File::open(path) {
        Ok(file) => sync(&file),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(path_error("sync sealed WAL", path, error)),
    }
}

pub(super) fn sync_directory(path: &Path) -> io::Result<()> {
    sync_if_present(path, File::sync_all)
}

/// Gives a staged, durable marker its name.
pub(super) fn publish_marker(temp: &Path, destination: &Path) -> io::Result<()> {
    fs::hard_link(temp, destination)?;
    fs::remove_file(temp)
}

/// Runs `work` on every item with up to [`TARGET_WORKERS`] threads, for
/// operations that mostly wait, as file syncs that share journal commits.
pub(super) fn in_parallel<T: Sync>(
    items: &[T],
    work: impl Fn(&T) -> io::Result<()> + Sync,
) -> io::Result<()> {
    if items.len() <= 1 {
        return items.iter().try_for_each(work);
    }
    let work = &work;
    std::thread::scope(|scope| {
        let workers = items
            .chunks(items.len().div_ceil(TARGET_WORKERS))
            .map(|chunk| {
                std::thread::Builder::new()
                    .name("target-worker".into())
                    .spawn_scoped(scope, move || chunk.iter().try_for_each(work))
            })
            .collect::<io::Result<Vec<_>>>()?;
        workers.into_iter().try_for_each(|worker| {
            worker
                .join()
                .unwrap_or_else(|_| Err(invalid("target worker panicked")))
        })
    })
}

impl LiveTargetManager {
    /// Disable and drain every enabled namespace in this scope, then remove
    /// every owned configfs object and port. Objects of another scope are
    /// never touched, and a port shared with a foreign subsystem is refused.
    pub(super) fn marker_path(&self, wal_path: &Path) -> io::Result<PathBuf> {
        if !wal_path.is_absolute()
            || wal_path
                .components()
                .any(|c| matches!(c, Component::CurDir | Component::ParentDir))
        {
            return Err(invalid("invalid sealed WAL path"));
        }
        let directory = self.config.state_dir.join("sealed");
        let meta = fs::symlink_metadata(&directory)?;
        let pinned = self.sealed_directory.metadata()?;
        if !meta.is_dir()
            || meta.dev() != pinned.dev()
            || meta.ino() != pinned.ino()
            || meta.dev() != self.sealed_device
            || meta.ino() != self.sealed_inode
        {
            return Err(invalid("sealed marker directory was replaced"));
        }
        let digest = blake2b_simd::Params::new()
            .hash_length(32)
            .hash(wal_path.as_os_str().as_bytes());
        let mut name = String::with_capacity(64);
        use std::fmt::Write as _;
        for byte in digest.as_bytes() {
            write!(&mut name, "{byte:02x}").map_err(|_| invalid("marker name encoding failed"))?;
        }
        Ok(directory.join(name))
    }

    /// Bounded path-keyed lookup of an exact retained WAL identity for owner GC.
    pub fn sealed_file(&self, wal_path: &Path) -> io::Result<Option<LiveFileIdentity>> {
        let path = self.marker_path(wal_path)?;
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let meta = file.metadata()?;
        if !meta.is_file()
            || meta.len() > 65536
            || (!self.fixture && (meta.uid() != 0 || meta.mode() & 0o077 != 0))
        {
            return Err(invalid("invalid sealed WAL marker"));
        }
        let mut bytes = Vec::new();
        file.take(65537).read_to_end(&mut bytes)?;
        let (checksum, payload) = bytes
            .split_at_checked(4)
            .ok_or_else(|| invalid("truncated sealed WAL marker"))?;
        let checksum = u32::from_le_bytes(
            checksum
                .try_into()
                .map_err(|_| invalid("invalid sealed WAL checksum"))?,
        );
        if crc32fast::hash(payload) != checksum {
            return Err(invalid("sealed WAL marker checksum mismatch"));
        }
        let identity: LiveFileIdentity =
            serde_json::from_slice(payload).map_err(|_| invalid("invalid sealed WAL marker"))?;
        if identity.path != wal_path {
            return Err(invalid("sealed WAL marker path mismatch"));
        }
        Ok(Some(identity))
    }

    /// The caller syncs `sealed_directory` once after its marker batch and
    /// before it retires the matching exports. Returns whether it published
    /// the marker; `false` when it was there already.
    pub(super) fn write_sealed(&self, identity: &LiveFileIdentity) -> io::Result<bool> {
        let Some((output, temp, destination)) = self.stage_sealed(identity)? else {
            return Ok(false);
        };
        let result = output
            .sync_all()
            .and_then(|()| sync_if_present(&identity.path, File::sync_data))
            .and_then(|()| identity.path.parent().map_or(Ok(()), sync_directory))
            .and_then(|()| publish_marker(&temp, &destination));
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        result.map(|()| true)
    }

    /// `write_sealed` for many files: their contents are synced side by side,
    /// so concurrent syncs share journal commits, and no other data of the
    /// filesystem is waited for. The caller syncs the marker directory
    /// afterwards.
    pub(super) fn write_sealed_all<'a>(
        &self,
        identities: impl IntoIterator<Item = &'a LiveFileIdentity>,
    ) -> io::Result<()> {
        let mut staged = Vec::new();
        let result = identities
            .into_iter()
            .try_for_each(|identity| {
                if let Some((_, temp, destination)) = self.stage_sealed(identity)? {
                    staged.push((temp, destination, identity.path.as_path()));
                }
                Ok(())
            })
            .and_then(|()| {
                in_parallel(&staged, |(temp, _, wal)| {
                    File::open(temp)?.sync_all()?;
                    sync_if_present(wal, File::sync_data)
                })
            })
            .and_then(|()| {
                let mut directories: Vec<_> =
                    staged.iter().filter_map(|(.., wal)| wal.parent()).collect();
                directories.sort_unstable();
                directories.dedup();
                directories.into_iter().try_for_each(sync_directory)
            })
            // A marker gets its name only once its content, the file it
            // names and that file's name are durable.
            .and_then(|()| {
                staged
                    .iter()
                    .try_for_each(|(temp, destination, _)| publish_marker(temp, destination))
            });
        if result.is_err() {
            for (temp, ..) in &staged {
                let _ = fs::remove_file(temp);
            }
        }
        result
    }

    /// Writes the marker of `identity` under a temporary name, not yet synced,
    /// and returns it with that name and the marker's name; `None` when the
    /// marker exists already.
    pub(super) fn stage_sealed(
        &self,
        identity: &LiveFileIdentity,
    ) -> io::Result<Option<(File, PathBuf, PathBuf)>> {
        if let Some(old) = self.sealed_file(&identity.path)? {
            // A preceding process may have published the marker but died
            // before its directory barrier; the caller's barrier covers it.
            return if old == *identity {
                Ok(None)
            } else {
                Err(invalid("sealed WAL path identity changed"))
            };
        }
        let destination = self.marker_path(&identity.path)?;
        let temp = self
            .config
            .state_dir
            .join("sealed")
            .join(format!("{PENDING_MARKER}{}", uuid(random_id()?)));
        let data =
            serde_json::to_vec(identity).map_err(|_| invalid("cannot encode sealed WAL marker"))?;
        if data.len() + 4 > 65536 {
            return Err(invalid("sealed WAL marker too large"));
        }
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&temp)?;
        let written = output
            .write_all(&crc32fast::hash(&data).to_le_bytes())
            .and_then(|()| output.write_all(&data));
        if let Err(error) = written {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        Ok(Some((output, temp, destination)))
    }

    /// After owner GC has revoked every namespace, drained all read pins, and
    /// unlinked this exact singly-linked WAL without renaming or hard-linking
    /// it, release the inode tombstone. The directory sync precedes the durable
    /// tombstone update, so a crash cannot resurrect an untracked old file.
    pub fn retire_deleted_file(&mut self, file: &LiveFileIdentity) -> io::Result<()> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        self.revoke_unpublished_file(&file.path)?;
        // By path: the file is unlinked, so a newer one may hold its inode.
        if self.exports.iter().any(|e| e.file.path == file.path) {
            return Err(invalid("WAL namespace is still registered"));
        }
        if self.sealed_file(&file.path)?.as_ref() != Some(file) {
            return Err(invalid("unknown fenced WAL identity"));
        }
        match fs::symlink_metadata(&file.path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
            Ok(_) => return Err(invalid("WAL path still exists")),
        }
        let parent = file
            .path
            .parent()
            .ok_or_else(|| invalid("WAL has no parent directory"))?;
        if !self.fixture {
            check_path(parent, false)?;
        }
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(parent)?
            .sync_all()?;
        let marker = self.marker_path(&file.path)?;
        let result = self
            .hooks
            .configfs_step(self.fixture)
            .and_then(|()| fs::remove_file(marker))
            .and_then(|()| self.sealed_directory.sync_all());
        if let Err(error) = &result {
            self.quarantine("retire deleted file", file.path.display(), error);
        }
        result
    }
}
