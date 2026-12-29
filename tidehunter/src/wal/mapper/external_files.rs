use super::*;

/// Handles of retired files removed by `DetachRetiredFiles`, or the refusal.
#[cfg(feature = "experimental-distributed")]
pub(crate) type DetachReply = std::io::Result<Vec<(WalFileId, Arc<File>)>>;

/// Cold external-file requests share the mapper's bounded five-message queue.
/// Sending waits for capacity; dropping this handle releases its sender.
#[cfg(feature = "experimental-distributed")]
#[derive(Clone)]
pub(crate) struct ExternalFilePreparer {
    sender: mpsc::SyncSender<WalMapperMessage>,
    external_preparation: Arc<ExternalPreparation>,
    files: Arc<ArcSwap<WalFiles>>,
}

#[cfg(feature = "experimental-distributed")]
impl ExternalFilePreparer {
    /// Check allocation coverage and current registration without a mapper request.
    pub(crate) fn is_ready(&self, id: WalFileId) -> bool {
        // Acquire pairs with the mapper's Release after allocation. An existing
        // id is never replaced (with_file rejects collisions), and
        // extend_to_map_id only grows files. Deleted ids must use the fallback.
        self.external_preparation.ready.load(Ordering::Acquire) > id.0
            && self.files.load().get_checked(id).is_some()
    }

    pub(crate) fn ensure(&self, id: WalFileId) -> std::io::Result<()> {
        if self.is_ready(id) {
            return Ok(());
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.sender
            .send(WalMapperMessage::EnsureExternalFile(id, tx))
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?;
        rx.recv()
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?
    }

    /// Detach durably retired files (sorted, at most 256, all below the
    /// current file) from this live mapper. The mapper is the only publisher
    /// of maps and files, so detaching here cannot lose a concurrently created
    /// successor or restore a stale handle. `passed` is the allocator file:
    /// files below it may drop their stale writable maps; a file at or above
    /// it, or a passed victim that is still the current file, is refused with
    /// `WouldBlock`, and nothing is detached then.
    pub(crate) fn detach_retired_files(
        &self,
        ids: Vec<WalFileId>,
        passed: WalFileId,
    ) -> std::io::Result<Vec<(WalFileId, Arc<File>)>> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.sender
            .send(WalMapperMessage::DetachRetiredFiles(ids, passed, tx))
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?;
        rx.recv()
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?
    }

    #[cfg(test)]
    pub(in crate::wal) fn pause_map(
        &self,
        map: MapId,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, entry) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        let (ack, ready) = mpsc::sync_channel(1);
        self.sender
            .send(WalMapperMessage::PauseMap(map, entered, resume, ack))
            .unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        (entry, release)
    }
}

impl WalMapper {
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn external_file_preparer(&self) -> ExternalFilePreparer {
        ExternalFilePreparer {
            sender: self.sender.as_ref().expect("WAL mapper dropped").clone(),
            external_preparation: self.external_preparation.clone(),
            files: self.files.clone(),
        }
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn ensure_external_file(&self, id: WalFileId) -> std::io::Result<()> {
        self.external_file_preparer().ensure(id)
    }
}

impl WalMapperThread {
    #[cfg(feature = "experimental-distributed")]
    pub(super) fn ensure_external_file(&mut self, id: WalFileId) -> std::io::Result<()> {
        // Relaxed is sufficient on the sole writer; readers use Acquire below.
        if self.external_preparation.ready.load(Ordering::Relaxed) > id.0
            && self.files.load().get_checked(id).is_some()
        {
            return Ok(());
        }
        let mut files = self.files.load();
        if files.get_checked(id).is_none() && id == WalFileId(files.current_file_id().0 + 1) {
            let path = self.layout.wal_file_name(&files.base_path, id);
            let file = Wal::open_file(&path, &self.layout)?;
            self.files
                .store(Arc::new(files.with_file(id, Arc::new(file))));
            files = self.files.load();
        }
        let file = files
            .get_checked(id)
            .ok_or_else(|| std::io::Error::other("WAL file missing"))?;
        self.external_preparation.prepare(
            file,
            id,
            self.layout.wal_file_size,
            &mut self.prewrite_buffer,
        )
    }

    /// See `ExternalFilePreparer::detach_retired_files`. Read-only maps over a
    /// victim are dropped (in-flight readers keep their own clones); a victim
    /// below `passed` also drops its stale writable map. The run loop replaces
    /// one lookahead map per dropped writable map. The removed file handles go
    /// back to the caller, never to the unlink worker.
    #[cfg(feature = "experimental-distributed")]
    pub(super) fn detach_retired_files(
        &mut self,
        ids: &[WalFileId],
        passed: WalFileId,
    ) -> (DetachReply, usize) {
        let files = self.files.load_full();
        let current = files.current_file_id();
        if ids.is_empty() || ids.len() > 256 || ids.windows(2).any(|pair| pair[0] >= pair[1]) {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "invalid retired WAL detach request",
                )),
                0,
            );
        }
        if ids.iter().any(|id| *id >= passed) {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "retired WAL file is not past the allocator",
                )),
                0,
            );
        }
        if ids.iter().any(|id| *id > current) {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "invalid retired WAL detach request",
                )),
                0,
            );
        }
        if ids.contains(&current) {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "retired WAL file is still the current mapper file",
                )),
                0,
            );
        }
        let layout = &self.layout;
        let victim = |map_id: &MapId| ids.binary_search(&layout.file_for_map(*map_id)).is_ok();
        let dropped_writable = self
            .maps
            .maps
            .iter()
            .filter(|(map_id, map)| map.writeable && victim(map_id))
            .count();
        let before = self.maps.maps.len();
        self.maps.maps.retain(|map_id, _| !victim(map_id));
        if self.maps.maps.len() != before {
            self.publish_maps();
        }
        let (remaining, removed) = files.without_files(ids);
        self.files.store(Arc::new(remaining));
        (Ok(removed), dropped_writable)
    }
}

impl WalMaps {
    /// Remove future lookup admission; existing `Map`/`Bytes` read owners keep
    /// their mappings alive until outstanding reads and completions retire.
    #[cfg(feature = "experimental-distributed")]
    pub(in crate::wal) fn without_files(&self, layout: &WalLayout, files: &[WalFileId]) -> Self {
        Self {
            maps: self
                .maps
                .iter()
                .filter(|(id, _)| files.binary_search(&layout.file_for_map(**id)).is_err())
                .map(|(id, map)| (*id, map.clone()))
                .collect(),
        }
    }
}
