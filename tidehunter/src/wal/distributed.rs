use super::*;

#[cfg(test)]
#[path = "fresh_stream_tests.rs"]
mod fresh_stream_tests;
#[cfg(test)]
#[path = "distributed_tests.rs"]
mod tests;

// The first file `persist_registered_files_from` synced on this thread, so a
// test can check the floor its caller passed.
#[cfg(test)]
thread_local! {
    pub(crate) static FIRST_SYNCED: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Joins an owner worker before its directory lock is released.
pub(super) fn join_thread_strict(jh: std::thread::JoinHandle<()>, thread_name: &str) {
    if let Err(error) = jh.join() {
        panic!("{thread_name} thread panicked: {error:?}");
    }
}

impl position::WalFileId {
    pub(crate) fn from_u64(id: u64) -> Self {
        Self(id)
    }

    pub(crate) fn as_u64(self) -> u64 {
        self.0
    }
}

/// Native allocation pin for an externally written final frame. The tracker
/// cannot advance over it until validated adoption explicitly releases it.
#[cfg(feature = "experimental-distributed")]
pub(crate) struct ExternalWalAllocation {
    /// Allocated frame position; only tests inspect it after allocation.
    #[cfg(test)]
    pub(crate) position: WalPosition,
    pub(crate) file: Arc<File>,
    pub(crate) path: std::path::PathBuf,
    pub(crate) guard: tracker::ExternalWalGuard,
}

/// Validated member range retaining its exact file, never a pathname reopened
/// after submission. Distributed readers additionally retain their PartitionLog
/// authority/segment lifetime until the completion is retired.
#[cfg(feature = "experimental-distributed")]
#[derive(Clone)]
pub(crate) struct WalMemberReadPlan {
    pub(crate) file: Arc<File>,
    pub(crate) offset: u64,
    pub(crate) len: usize,
}

/// Explicit member-only read policy; native whole-record reads are unchanged.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WalMemberReadPolicy {
    Mapped,
    Positional,
}

impl Wal {
    /// Whether a writer starting at `position` has nothing to clear: true once,
    /// for a writer that starts in file 0 of an owner stream this open created,
    /// which reads as zero everywhere. At a 1 GiB fragment the clear costs
    /// seconds per stream and, with every owner opening its stream at once,
    /// exceeds the fencing deadline. Every other writer keeps the clear, so
    /// that no stale frame above its start can ever replay.
    pub(super) fn claim_fresh_start(&self, position: u64) -> bool {
        self.first_file_created.as_ref().is_some_and(|flag| {
            // Relaxed: a one-shot claim; no data is published through it.
            self.layout.locate_file(position) == position::WalFileId(0)
                && flag.swap(false, Ordering::Relaxed)
        })
    }

    /// The high bit closes a file to new leases; remaining bits count leases.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) const READ_PIN_CLOSED: usize = 1 << (usize::BITS - 1);

    /// Read a bounded sub-range of an authoritative batch span, without
    /// hashing/copying its siblings. The caller MUST first prove membership from
    /// a fully validated frame and then verify the record's own CRC. This is not a
    /// general replacement for read.
    /// Kept crate-private and opt-in so native Db reads retain their CRC contract.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(super) fn checked_member_range(
        &self,
        parent: WalPosition,
        range: Range<usize>,
    ) -> Result<Range<usize>, WalError> {
        let invalid = || {
            WalError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid independently verified record range",
            ))
        };
        let span_len = parent.frame_len();
        let frame_end = parent
            .offset()
            .checked_add(parent.frame_len() as u64)
            .ok_or_else(invalid)?;
        if !parent.is_valid()
            || range.start > range.end
            || range.end > span_len
            || frame_end == 0
            || self.layout.locate(parent.offset()).0 != self.layout.locate(frame_end - 1).0
            || self.layout.direct_io
        {
            // PartitionLog explicitly uses buffered I/O. Aligned subrecord
            // direct-I/O support is a separate path, not a whole-batch fallback.
            return Err(invalid());
        }
        Ok(range)
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn external_prewrite_stats(&self) -> (u64, u64, u64) {
        self.external_preparation.stats()
    }

    /// Snapshot victim counters before taking the read-admission write lock.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn file_read_pin_counters(
        &self,
        offsets: impl Iterator<Item = u64>,
    ) -> Vec<(
        position::WalFileId,
        Option<Arc<std::sync::atomic::AtomicUsize>>,
    )> {
        let files = self.files.load();
        offsets
            .map(|offset| {
                let id = self.layout.locate_file(offset);
                (
                    id,
                    files
                        .read_pins
                        .as_ref()
                        .and_then(|pins| pins.get(&id))
                        .cloned(),
                )
            })
            .collect()
    }

    /// Validate that the counter snapshot still names the current file map.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn file_read_pin_counters_current(
        &self,
        counters: &[(
            position::WalFileId,
            Option<Arc<std::sync::atomic::AtomicUsize>>,
        )],
    ) -> bool {
        let files = self.files.load();
        counters.iter().all(|(id, expected)| {
            match (
                files.read_pins.as_ref().and_then(|pins| pins.get(id)),
                expected,
            ) {
                (Some(actual), Some(expected)) => Arc::ptr_eq(actual, expected),
                (None, None) => true,
                _ => false,
            }
        })
    }

    /// The offset of `position` inside its WAL file, from the layout that owns the
    /// file arithmetic.
    ///
    /// The leased value path holds its own file handle for an open extent, so it
    /// needs the offset without a file-map lookup; calling this keeps one source of
    /// geometry with [`Self::plan_frame`] instead of a second `% wal_file_bytes`.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn offset_in_file(&self, position: WalPosition) -> u64 {
        self.layout.offset_in_wal_file(position.offset())
    }

    /// Only newly created owner streams use this entry point. Recovery opens
    /// retained WALs instead: it must never zero acknowledged historical bytes.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn open_owner(
        base_path: &Path,
        layout: WalLayout,
        metrics: Arc<Metrics>,
        prewrite: bool,
    ) -> io::Result<Arc<Self>> {
        // The owner grants fragments to a remote writer: the background
        // preparer prepares their files before readiness publishes, never at
        // open.
        let created = !WalFiles::any_exists(base_path, &layout)?;
        let mut wal = Self::open(base_path, layout, metrics)?;
        let owner = Arc::get_mut(&mut wal).expect("a new WAL has one owner");
        owner.background_health = Arc::default();
        // Live frames are written to the file by the coordinator and the owner
        // writes only skip markers through the map, so populating a freshly
        // allocated WAL would read holes for no benefit.
        owner.map_policy.populate = false;
        owner.first_file_created = Some(std::sync::atomic::AtomicBool::new(created));
        owner
            .files
            .store(Arc::new(owner.files.load().with_read_pins()));
        // Only files that existed on disk at open can hold stale bytes. The
        // prewrite knob zeroes reopened files at open; fresh files are
        // allocated only, and the background preparer prepares each lease file
        // before readiness publishes it.
        let registry = owner.files.load();
        let prewritten_through = if prewrite && !created {
            registry.files.keys().next_back().map_or(0, |&id| id.0 + 1)
        } else {
            0
        };
        owner.external_preparation = Arc::new(external::ExternalPreparation::new(
            prewrite,
            /* live_owner */ true,
            prewritten_through,
        ));
        if prewrite {
            for (&id, file) in &registry.files {
                let size = owner.layout.wal_file_size;
                owner
                    .external_preparation
                    .prepare(file, id, size, &mut Vec::new())?;
            }
        }
        drop(registry);
        Ok(wal)
    }

    /// What the mapper of this WAL's writer takes from it.
    pub(super) fn mapper_owner(&self) -> mapper::MapperOwner {
        mapper::MapperOwner {
            health: self.background_health.clone(),
            strict_join: self.first_file_created.is_some(),
            external_preparation: self.external_preparation.clone(),
            files: self.files.clone(),
        }
    }

    /// Open a sealed distributed WAL without creating or extending files.
    /// The caller validates its durable recovery root and missing-file proofs
    /// first. An entirely reclaimed stream has an empty file registry.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn open_retained(
        base_path: &Path,
        layout: WalLayout,
        metrics: Arc<Metrics>,
    ) -> io::Result<Arc<Self>> {
        layout.assert_layout();
        let files = WalFiles::load_retained(base_path, &layout)?;
        let deletions = files.deletions.clone();
        Ok(Arc::new(Self {
            files: Arc::new(ArcSwap::from_pointee(files)),
            deletions,
            layout,
            maps: Default::default(),
            metrics,
            background_health: Arc::default(),
            retained: true,
            external_preparation: Arc::new(external::ExternalPreparation::new(false, false, 0)),
            synced_below: AtomicU64::new(0),
            first_file_created: None,
            // A retained stream is sealed and never gets a writer; its maps
            // are lazy historical maps (`map_readonly`/`create_retained_map`).
            map_policy: MapPolicy {
                populate: false,
                random: false,
            },
        }))
    }

    /// The index WAL of the distributed coordinator: its worker failures are
    /// reported to `background_health`, and its mappings are advised random.
    /// With every live fragment mapped, read-around on a page fault would read
    /// up to the device's readahead for each lookup that misses the page cache.
    pub(crate) fn open_coordinator_index(
        base_path: &Path,
        layout: WalLayout,
        metrics: Arc<Metrics>,
        background_health: Arc<BackgroundHealth>,
    ) -> io::Result<Arc<Self>> {
        let mut wal = Self::open(base_path, layout, metrics)?;
        let index = Arc::get_mut(&mut wal).expect("a new WAL has one owner");
        index.background_health = background_health;
        index.map_policy.random = true;
        Ok(wal)
    }

    /// Persist the file containing a completed frame, even if mapping lookahead
    /// has made another file `current_file`. Returns its exact file identity.
    /// The experimental caller must also call `persist_namespace` before its
    /// first durable acknowledgement in that file. A prior successful namespace
    /// sync for this exact file may be reused only while it cannot be removed or
    /// replaced. `sync_data` also persists retrieval-required file-size changes
    /// from mapper `set_len`; the separate directory barrier persists the name.
    /// This changes no native `Db` durability path.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_frame_file(
        &self,
        position: WalPosition,
    ) -> io::Result<position::WalFileId> {
        let files = self.files.load_full();
        let id = self.layout.locate_file(position.offset());
        let file = files.get_checked(id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "completed WAL frame file disappeared",
            )
        })?;
        // Linux fdatasync retains file size/allocation metadata needed to read
        // data after extension; the caller separately syncs the directory name.
        file.sync_data()?;
        Ok(id)
    }

    /// Make existing WAL filenames durable. The caller must sync a referenced
    /// file first and retain any successful proof only for this `Wal` handle.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_namespace(&self) -> io::Result<()> {
        let files = self.files.load_full();
        File::open(&files.base_path)?.sync_all()
    }

    /// Persist every file currently registered and its directory entry.
    ///
    /// The experimental partition service serializes append/persist and invokes
    /// this only after its complete frame has been copied into a registered map.
    /// Unlike `fsync`, this covers a completed frame in an older file even when
    /// the mapper has already created a newer file ahead of the writer. This is
    /// a conservative initial barrier, not an optimized dirty-file/group commit.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_registered_files(&self) -> io::Result<()> {
        let files = self.files.load_full();
        for file in files.files.values() {
            file.sync_all()?;
        }
        File::open(&files.base_path)?.sync_all()
    }

    /// Persist the files from the one holding `offset` on, and the directory.
    /// For a caller that knows everything below `offset` is already durable, as
    /// a fence or a seal of an owner stream does: its cost then follows the
    /// unsynced tail, not the number of files. Returns the files synced.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_registered_files_from(&self, offset: u64) -> io::Result<usize> {
        let files = self.files.load_full();
        let mut synced = 0;
        for file in files.files.range(self.layout.locate_file(offset)..) {
            #[cfg(test)]
            if synced == 0 {
                FIRST_SYNCED.set(Some(file.0.0));
            }
            file.1.sync_all()?;
            synced += 1;
        }
        File::open(&files.base_path)?.sync_all()?;
        Ok(synced)
    }

    /// Plan a whole native frame, header included, for a valid position.
    ///
    /// [`Self::plan_record_payload_range`] plans a sub-range of one frame's
    /// payload. A hybrid member read transfers the frame itself, because the
    /// reader verifies the member CRC over `frame[8..]` and decodes the header;
    /// this planner returns exactly `[length][crc][payload]`. It refuses direct
    /// I/O and a frame that crosses a file boundary, like the payload planner.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn plan_frame(
        &self,
        position: WalPosition,
    ) -> Result<Option<WalMemberReadPlan>, WalError> {
        let invalid = || {
            WalError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid independently verified frame position",
            ))
        };
        let len = position.frame_len();
        let frame_end = position
            .offset()
            .checked_add(len as u64)
            .ok_or_else(invalid)?;
        if !position.is_valid()
            || len < CrcFrame::CRC_HEADER_LENGTH
            || self.layout.locate(position.offset()).0 != self.layout.locate(frame_end - 1).0
            || self.layout.direct_io
        {
            return Err(invalid());
        }
        let file = self
            .files
            .load()
            .get_checked(self.layout.locate_file(position.offset()))
            .cloned();
        Ok(file.map(|file| WalMemberReadPlan {
            file,
            offset: self.layout.offset_in_wal_file(position.offset()),
            len,
        }))
    }

    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn plan_record_payload_range(
        &self,
        parent: WalPosition,
        range: Range<usize>,
    ) -> Result<Option<WalMemberReadPlan>, WalError> {
        let relative = self.checked_member_range(parent, range)?;
        let file = self
            .files
            .load()
            .get_checked(self.layout.locate_file(parent.offset()))
            .cloned();
        Ok(file.map(|file| WalMemberReadPlan {
            file,
            offset: self.layout.offset_in_wal_file(parent.offset()) + relative.start as u64,
            len: relative.len(),
        }))
    }

    /// Returns the pin counter for the registered inode containing `offset`.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn read_pin_counter(
        &self,
        offset: u64,
        expected: &std::fs::Metadata,
    ) -> io::Result<Option<Arc<std::sync::atomic::AtomicUsize>>> {
        use std::os::unix::fs::MetadataExt;

        let files = self.files.load();
        let id = self.layout.locate_file(offset);
        let Some(file) = files.get_checked(id) else {
            return Ok(None);
        };
        let actual = file.metadata()?;
        if actual.dev() != expected.dev() || actual.ino() != expected.ino() {
            return Ok(None);
        }
        Ok(files
            .read_pins
            .as_ref()
            .and_then(|pins| pins.get(&id))
            .cloned())
    }

    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn read_record_payload_range(
        &self,
        parent: WalPosition,
        range: Range<usize>,
        policy: WalMemberReadPolicy,
    ) -> Result<(ReadType, Option<Bytes>), WalError> {
        let relative = self.checked_member_range(parent, range.clone())?;
        let relative_start = relative.start;
        let relative_end = relative.end;
        let invalid = || {
            WalError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid independently verified record range",
            ))
        };
        let source = match policy {
            WalMemberReadPolicy::Mapped => self.frame_source(parent, false),
            WalMemberReadPolicy::Positional => self
                .files
                .load()
                .get_checked(self.layout.locate_file(parent.offset()))
                .cloned()
                .map(FrameSource::File),
        };
        match source {
            Some(FrameSource::Mapped(map, offset)) => {
                let start = (offset as usize)
                    .checked_add(relative_start)
                    .ok_or_else(invalid)?;
                let end = (offset as usize)
                    .checked_add(relative_end)
                    .ok_or_else(invalid)?;
                let bytes = map.data.get(start..end).ok_or_else(invalid)?;
                // Retain only the requested member, never the whole mmap.
                Ok((ReadType::Mapped, Some(bytes.to_vec().into())))
            }
            Some(FrameSource::File(file)) => {
                let offset =
                    self.layout.offset_in_wal_file(parent.offset()) + relative_start as u64;
                if policy == WalMemberReadPolicy::Mapped {
                    if range.is_empty() {
                        return Ok((ReadType::Mapped, Some(Bytes::new())));
                    }
                    let end = offset.checked_add(range.len() as u64).ok_or_else(invalid)?;
                    if end > file.metadata()?.len() {
                        return Err(invalid());
                    }
                    // SAFETY: PartitionLog keeps the file immutable and forbids
                    // truncation or address reuse while references are live.
                    // The checked range covers only existing member bytes.
                    let map = unsafe {
                        memmap2::MmapOptions::new()
                            .offset(offset)
                            .len(range.len())
                            .map(file.as_ref())?
                    };
                    return Ok((ReadType::Mapped, Some(map[..].to_vec().into())));
                }
                let mut bytes = vec![0; range.len()];
                file.read_exact_at(&mut bytes, offset)?;
                Ok((ReadType::Syscall, Some(bytes.into())))
            }
            None => Ok((ReadType::Syscall, None)),
        }
    }

    /// Test-only: WAL file indices registered in the file table together with
    /// a read-pin counter, in offset order. This is the set a retirement can
    /// target; a file the mapper preallocated but has not registered yet is
    /// absent even though it exists on disk.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn registered_file_indices_for_test(&self) -> Vec<u64> {
        let files = self.files.load();
        let mut ids: Vec<u64> = files
            .read_pins
            .as_ref()
            .map(|pins| pins.keys().map(|id| id.as_u64()).collect())
            .unwrap_or_default();
        ids.sort_unstable();
        ids
    }

    /// Complete deletion authorized by a durable distributed recovery root.
    ///
    /// The caller must have sealed the stream, dropped its writer/mapper and
    /// serialized retirement. No new writer may ever reopen this generation.
    /// Removing lookup admission does not invalidate existing `Arc<File>` or
    /// mapped `Bytes` owners; Unix keeps their inode/mapping alive after unlink.
    /// A partial failure is retried from the already-durable retirement root.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn retire_files(&self, ids: &[position::WalFileId]) -> io::Result<()> {
        if ids.windows(2).any(|pair| pair[0] >= pair[1])
            || ids
                .iter()
                .any(|id| id.0.checked_mul(self.layout.wal_file_size).is_none())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid WAL retirement IDs",
            ));
        }
        if ids.is_empty() {
            return Ok(());
        }
        let files = self.files.load_full();
        let maps = self.maps.load_full();
        self.maps
            .store(Arc::new(maps.without_files(&self.layout, ids)));
        let (remaining, _removed) = files.without_files(ids);
        self.files.store(Arc::new(remaining));
        for id in ids {
            match std::fs::remove_file(self.layout.wal_file_name(&files.base_path, *id)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        File::open(&files.base_path)?.sync_all()
    }

    /// Persist every registered file up to and including `last`, then the
    /// directory entries. A snapshot calls this before it stores a control
    /// region that depends on these files: the map syncer runs asynchronously
    /// and gives no order relative to the snapshot.
    ///
    /// Every write below `complete_below` has finished, so files below it are
    /// never written again. A later call skips the files this call syncs below
    /// that id; the others it syncs again.
    ///
    /// Native `Db` syncs each WAL's current file (`fsync`); this is the
    /// coordinator's index-snapshot path, hence the dead-code allowance in a
    /// build without the distributed feature.
    #[cfg_attr(not(feature = "experimental-distributed"), allow(dead_code))]
    pub(crate) fn sync_files_through(
        &self,
        last: position::WalFileId,
        complete_below: position::WalFileId,
    ) -> io::Result<()> {
        // Acquire pairs with the Release below: a raised floor follows the
        // completed syncs of the files under it. u64::MAX is the fail-closed
        // latch: after one failed sync no later snapshot can trust the files.
        let floor = position::WalFileId(self.synced_below.load(Ordering::Acquire));
        if floor.0 == u64::MAX {
            return Err(io::Error::other(
                "WAL sync failed for an earlier control-region store",
            ));
        }
        let (base_path, selected) = {
            let files = self.files.load_full();
            let selected: Vec<Arc<File>> = if floor <= last {
                files
                    .files
                    .range(floor..=last)
                    .map(|(_, file)| Arc::clone(file))
                    .collect()
            } else {
                Vec::new()
            };
            (files.base_path.clone(), selected)
        };
        let synced = (|| -> io::Result<()> {
            for file in selected {
                file.sync_all()?;
            }
            File::open(&base_path)?.sync_all()
        })();
        if let Err(error) = synced {
            self.synced_below.store(u64::MAX, Ordering::Release);
            return Err(error);
        }
        let synced_below = complete_below.0.min(last.0.saturating_add(1));
        self.synced_below.fetch_max(synced_below, Ordering::Release);
        Ok(())
    }
}

impl WalWriter {
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn external_file_preparer(&self) -> ExternalFilePreparer {
        self.wal_tracker.external_file_preparer()
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn reserve_external(&self, frame_len: u32) -> io::Result<ExternalWalAllocation> {
        let len = u64::from(frame_len);
        if len == 0
            || len >= (1 << 30)
            || len > self.wal.layout.frag_size
            || !len.is_multiple_of(4096)
            || !self.position().is_multiple_of(4096)
            || !self.wal.layout.frag_size.is_multiple_of(4096)
            || !self.wal.layout.wal_file_size.is_multiple_of(4096)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid external WAL geometry",
            ));
        }
        let allocation = self.allocator.allocate(len);
        if let Some(skip) = allocation.need_skip_marker() {
            self.write_skip_marker(skip);
        }
        let position = allocation.allocated_position();
        let file_id = self.wal.layout.locate_file(position);
        // The mapper owns all file growth. Preallocate there before enqueueing
        // the tracker hold, so no stale fragment extension can shrink the file.
        self.wal_tracker.ensure_external_file(file_id)?;
        let files = self.wal.files.load_full();
        let file = files
            .get_checked(file_id)
            .cloned()
            .ok_or_else(|| io::Error::other("allocated WAL file missing"))?;
        let path = self.wal.layout.wal_file_name(&files.base_path, file_id);
        let guard = self.wal_tracker.allocated_external(allocation)?;
        Ok(ExternalWalAllocation {
            #[cfg(test)]
            position: WalPosition::new(position, frame_len),
            file,
            path,
            guard,
        })
    }

    /// Test hook: move the allocator position without creating files.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn set_position_for_test(&self, position: u64) {
        self.allocator.set_position_for_test(position);
    }
}
