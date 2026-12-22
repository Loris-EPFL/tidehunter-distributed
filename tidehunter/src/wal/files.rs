use super::Wal;
#[cfg(any(test, feature = "test-utils"))]
use super::layout::WalKind;
use super::layout::WalLayout;
use super::position::WalFileId;
use arc_swap::ArcSwap;
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "experimental-distributed")]
use std::sync::atomic::AtomicUsize;

/// Open WAL files keyed by `WalFileId`. The map may be sparse — the index WAL
/// is GC'd by file id, so middle file ids can be missing after a snapshot
/// reclaims dead files. The replay WAL keeps a contiguous prefix by virtue of
/// its watermark-based GC, but the data structure does not enforce that.
pub(crate) struct WalFiles {
    pub(crate) base_path: PathBuf,
    pub(crate) files: BTreeMap<WalFileId, Arc<File>>,
    /// This load created file 0 because the directory held no WAL file. Every
    /// byte of that file is a hole or a fallocated extent, so a writer starting
    /// in it has nothing to clear; a reopened file may hold stale bytes.
    pub(crate) created: bool,
    #[cfg(feature = "experimental-distributed")]
    pub(crate) read_pins: Option<BTreeMap<WalFileId, Arc<AtomicUsize>>>,
    /// How many times files were removed from the map, shared by every
    /// version of it. Bumped before the version without them is published,
    /// so a reader that finds a file gone also sees the bump.
    pub(crate) deletions: Arc<AtomicU64>,
}

impl WalFiles {
    pub(crate) fn new(
        base_path: &Path,
        layout: &WalLayout,
        #[cfg(feature = "experimental-distributed")] pin_reads: bool,
    ) -> io::Result<Arc<ArcSwap<Self>>> {
        let wal_files = Self::load(base_path, layout)?;
        #[cfg(feature = "experimental-distributed")]
        let mut wal_files = wal_files;
        #[cfg(feature = "experimental-distributed")]
        if pin_reads {
            wal_files.read_pins = Some(
                wal_files
                    .files
                    .keys()
                    .map(|&id| (id, Arc::new(AtomicUsize::new(0))))
                    .collect(),
            );
        }
        Ok(Arc::new(ArcSwap::from(Arc::new(wal_files))))
    }

    pub(crate) fn load(base_path: &Path, layout: &WalLayout) -> io::Result<Self> {
        let mut files: BTreeMap<WalFileId, Arc<File>> = BTreeMap::new();
        for entry in std::fs::read_dir(base_path)? {
            let file_path = entry?.path();
            if file_path.is_file()
                && let Some(file_name) = file_path.file_name().and_then(|name| name.to_str())
                && let Some(id_str) = file_name.strip_prefix(layout.kind.name())
            {
                let Some(id_str) = id_str.strip_prefix("_") else {
                    panic!("invalid wal file name {file_name:?}(failed to strip _ prefix)");
                };
                let id = u64::from_str_radix(id_str, 16)
                    .unwrap_or_else(|_| panic!("invalid wal file name {file_name:?}"));
                let file = Wal::open_file(&file_path, layout)?;
                files.insert(WalFileId(id), Arc::new(file));
            }
        }
        let created = files.is_empty();
        if created {
            let file = Wal::open_file(&layout.wal_file_name(base_path, WalFileId(0)), layout)?;
            files.insert(WalFileId(0), Arc::new(file));
        }
        Ok(Self {
            base_path: base_path.to_path_buf(),
            created,
            #[cfg(feature = "experimental-distributed")]
            read_pins: None,
            files,
            deletions: Default::default(),
        })
    }

    /// Open a sealed distributed stream without recreating reclaimed file zero.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn load_retained(base_path: &Path, layout: &WalLayout) -> io::Result<Self> {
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
        let read_pins = Some(
            files
                .keys()
                .map(|&id| (id, Arc::new(AtomicUsize::new(0))))
                .collect(),
        );
        Ok(Self {
            base_path: base_path.to_path_buf(),
            created: false,
            read_pins,
            files,
            deletions: Default::default(),
        })
    }

    pub(crate) fn min_file_id(&self) -> WalFileId {
        *self.files.keys().next().expect("WalFiles is never empty")
    }

    pub(crate) fn current_file_id(&self) -> WalFileId {
        *self
            .files
            .keys()
            .next_back()
            .expect("WalFiles is never empty")
    }

    #[cfg(test)]
    pub(crate) fn current_file(&self) -> &Arc<File> {
        self.files
            .values()
            .next_back()
            .expect("unable to find current WAL file")
    }

    pub(crate) fn get_checked(&self, id: WalFileId) -> Option<&Arc<File>> {
        self.files.get(&id)
    }

    pub(crate) fn get(&self, id: WalFileId) -> &Arc<File> {
        self.get_checked(id)
            .unwrap_or_else(|| panic!("attempt to access non existing file {id:?}"))
    }

    /// Returns a new `WalFiles` with the listed file ids removed, along with
    /// the `(WalFileId, Arc<File>)` pairs that were removed. Ids not present
    /// in the map contribute no entry to the returned vec. When any file is
    /// removed, `deletions` is bumped here, before the caller publishes the
    /// new map.
    pub(crate) fn without_files(
        &self,
        to_remove: &[WalFileId],
    ) -> (Self, Vec<(WalFileId, Arc<File>)>) {
        let mut files = self.files.clone();
        #[cfg(feature = "experimental-distributed")]
        let mut read_pins = self.read_pins.clone();
        let mut removed = Vec::with_capacity(to_remove.len());
        for id in to_remove {
            #[cfg(feature = "experimental-distributed")]
            if let Some(pins) = &mut read_pins {
                pins.remove(id);
            }
            if let Some(file) = files.remove(id) {
                removed.push((*id, file));
            }
        }
        if !removed.is_empty() {
            self.deletions.fetch_add(1, Ordering::SeqCst);
        }
        (
            Self {
                base_path: self.base_path.clone(),
                created: self.created,
                #[cfg(feature = "experimental-distributed")]
                read_pins,
                files,
                deletions: self.deletions.clone(),
            },
            removed,
        )
    }

    /// Returns a new `WalFiles` with `file` inserted at `id`. Panics if `id`
    /// is already present — the writer-side caller appends sequentially and
    /// must never collide with an existing entry.
    pub(crate) fn with_file(&self, id: WalFileId, file: Arc<File>) -> Self {
        let mut files = self.files.clone();
        assert!(
            files.insert(id, file).is_none(),
            "wal file {id:?} already in registry",
        );
        #[cfg(feature = "experimental-distributed")]
        let mut read_pins = self.read_pins.clone();
        #[cfg(feature = "experimental-distributed")]
        if let Some(pins) = &mut read_pins {
            pins.insert(id, Arc::new(AtomicUsize::new(0)));
        }
        Self {
            base_path: self.base_path.clone(),
            created: self.created,
            #[cfg(feature = "experimental-distributed")]
            read_pins,
            files,
            deletions: self.deletions.clone(),
        }
    }
}

#[allow(dead_code)]
#[doc(hidden)] // Used by tools/tideconsole for listing WAL files
#[cfg(any(test, feature = "test-utils"))]
pub fn list_wal_files_with_sizes(base_path: &Path) -> io::Result<Vec<(PathBuf, u64)>> {
    let prefix = format!("{}_", WalKind::Replay.name());
    let mut files = vec![];

    for entry in std::fs::read_dir(base_path)? {
        let file_path = entry?.path();
        if file_path.is_file()
            && let Some(file_name) = file_path.file_name().and_then(|name| name.to_str())
            && let Some(id_str) = file_name.strip_prefix(&prefix)
            && u64::from_str_radix(id_str, 16).is_ok()
        {
            let metadata = std::fs::metadata(&file_path)?;
            files.push((file_path, metadata.len()));
        }
    }

    // If no WAL files found, check for the default wal_0000000000000000 file
    if files.is_empty() {
        let default_wal_path = base_path.join(format!("{}{:016x}", prefix, 0));
        if default_wal_path.exists() {
            let metadata = std::fs::metadata(&default_wal_path)?;
            files.push((default_wal_path, metadata.len()));
        }
    }

    // Sort by file name (which corresponds to WAL file ID)
    files.sort_by(|(a, _), (b, _)| {
        let a_name = a.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let b_name = b.file_name().and_then(|n| n.to_str()).unwrap_or("");
        a_name.cmp(b_name)
    });

    Ok(files)
}
