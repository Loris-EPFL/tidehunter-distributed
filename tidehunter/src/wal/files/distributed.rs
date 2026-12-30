//! The file registries of distributed owner streams.

use super::*;

impl WalFiles {
    /// The same files with a lease counter for each of them.
    pub(in crate::wal) fn with_read_pins(&self) -> Self {
        Self {
            base_path: self.base_path.clone(),
            read_pins: Some(
                self.files
                    .keys()
                    .map(|&id| (id, Arc::new(AtomicUsize::new(0))))
                    .collect(),
            ),
            files: self.files.clone(),
            deletions: self.deletions.clone(),
        }
    }

    /// Whether `base_path` holds a file of this stream.
    pub(in crate::wal) fn any_exists(base_path: &Path, layout: &WalLayout) -> io::Result<bool> {
        let prefix = format!("{}_", layout.kind.name());
        for entry in std::fs::read_dir(base_path)? {
            let entry = entry?;
            let name = entry.file_name();
            if name.to_str().is_some_and(|name| name.starts_with(&prefix)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Open a sealed distributed stream without recreating reclaimed file zero.
    pub(in crate::wal) fn load_retained(base_path: &Path, layout: &WalLayout) -> io::Result<Self> {
        let mut files = BTreeMap::new();
        let prefix = format!("{}_", layout.kind.name());
        for entry in std::fs::read_dir(base_path)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(suffix) = name.to_str().and_then(|name| name.strip_prefix(&prefix)) else {
                continue;
            };
            let invalid =
                || io::Error::new(io::ErrorKind::InvalidData, "invalid retained WAL file");
            if !entry.file_type()?.is_file() || suffix.len() != 16 {
                return Err(invalid());
            }
            let id = WalFileId(u64::from_str_radix(suffix, 16).map_err(|_| invalid())?);
            if id.0.checked_mul(layout.wal_file_size).is_none()
                || entry.path() != layout.wal_file_name(base_path, id)
            {
                return Err(invalid());
            }
            // Existing scan mappings require read/write access, but retained
            // opening and scanning never create, resize or write the files.
            let mut options = std::fs::OpenOptions::new();
            options.read(true).write(true);
            crate::file_reader::set_direct_options(&mut options, layout.direct_io);
            files.insert(id, Arc::new(options.open(entry.path())?));
        }
        let retained = Self {
            base_path: base_path.to_path_buf(),
            read_pins: None,
            files,
            deletions: Default::default(),
        };
        Ok(retained.with_read_pins())
    }
}
