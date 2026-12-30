//! The WAL files of a live stream: their paths, identities and pages.

use super::*;

impl PartitionLog {
    pub fn live_file_count(&self) -> Result<u64, StorageError> {
        let state = self.state.lock();
        if !state.live {
            return Err(StorageError::Invalid("not a live WAL stream"));
        }
        Ok(state
            .writer
            .as_ref()
            .ok_or(StorageError::Sealed)?
            .position()
            .div_ceil(self.config().wal_file_bytes))
    }

    /// Path of one live WAL file.
    pub fn live_file_path(&self, file_index: u64) -> PathBuf {
        self.layout.wal_file_name(
            &self.path,
            crate::wal::position::WalFileId::from_u64(file_index),
        )
    }

    pub fn live_segment(
        &self,
        file_index: u64,
    ) -> Result<nvmeof::live_storage::LiveWalSegment, StorageError> {
        let path = self.live_file_path(file_index);
        let metadata = fs::metadata(&path)?;
        self.live_segment_of(file_index, path, &metadata)
    }

    /// The `lstat` of one WAL file, `None` when it is gone.
    pub(crate) fn live_file_metadata(
        &self,
        file_index: u64,
    ) -> Result<Option<(PathBuf, fs::Metadata)>, StorageError> {
        self.hooks.file_stat();
        let path = self.live_file_path(file_index);
        match fs::symlink_metadata(&path) {
            Ok(metadata) => Ok(Some((path, metadata))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// The namespace segment of the WAL file at `path` that `metadata`
    /// describes.
    pub(crate) fn live_segment_of(
        &self,
        file_index: u64,
        path: PathBuf,
        metadata: &fs::Metadata,
    ) -> Result<nvmeof::live_storage::LiveWalSegment, StorageError> {
        let config = self.config();
        if metadata.len() != config.wal_file_bytes || !metadata.len().is_multiple_of(BLOCK_BYTES) {
            return Err(StorageError::Invalid("invalid live namespace geometry"));
        }
        Ok(nvmeof::live_storage::LiveWalSegment {
            database: config.inventory.database,
            partition: config.partition,
            epoch: config.inventory.epoch,
            generation: config.inventory.segment_generation,
            file_index,
            path,
            bytes: metadata.len(),
            device: metadata.dev(),
            inode: metadata.ino(),
            block_size: LIVE_BLOCK_SIZE as u32,
        })
    }

    /// The indices of the WAL files that no retirement removed or is removing,
    /// ascending: one directory read, no `stat` of a file. A log holds up to
    /// thousands of files, and a paged listing would read the directory again
    /// for every page.
    pub(crate) fn retained_file_indices(&self) -> Result<Vec<u64>, StorageError> {
        self.hooks.listing_scan();
        let mut indices = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            if let Some(id) = wal_file_id(&entry?)? {
                indices.push(id);
            }
        }
        indices.sort_unstable();
        let file_bytes = self.config().wal_file_bytes;
        {
            let state = self.state.lock();
            if let Some(root) = state.wal_root.as_ref() {
                indices.retain(|id| {
                    let start = id.saturating_mul(file_bytes);
                    !root.retired.contains(start)
                        && !root
                            .cleanup_pending
                            .iter()
                            .any(|entry| entry.start == start)
                });
            }
        }
        Ok(indices)
    }

    /// Existing file offsets in bounded sorted pages, not an ownership proof.
    pub fn wal_file_page(
        &self,
        start_after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<u64>, StorageError> {
        if limit == 0 || limit > 256 {
            return Err(StorageError::Invalid("invalid WAL file page limit"));
        }
        let mut result = Vec::with_capacity(limit);
        let root = self.state.lock().wal_root.clone();
        self.hooks.listing_scan();
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let Some((id, _)) = wal_file_entry(&entry, self.config())? else {
                continue;
            };
            let offset = id
                .checked_mul(self.config().wal_file_bytes)
                .ok_or(StorageError::Invalid("WAL offset overflow"))?;
            if start_after.is_some_and(|after| offset <= after)
                || root
                    .as_deref()
                    .is_some_and(|root| root.retired.contains(offset))
            {
                continue;
            }
            match result.binary_search(&offset) {
                Ok(_) => return Err(StorageError::Invalid("duplicate WAL file")),
                Err(index) if index < limit => {
                    result.insert(index, offset);
                    if result.len() > limit {
                        result.pop();
                    }
                }
                Err(_) => {}
            }
        }
        Ok(result)
    }
}
