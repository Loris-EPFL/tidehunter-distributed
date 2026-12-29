//! Recovery of a log: the inventory of its directory and the scan of an
//! unsealed stream.

use super::*;

impl PartitionLog {
    #[allow(
        clippy::expect_used,
        reason = "the header read above opened this file, so it is present"
    )]
    pub(in crate::distributed::storage) fn recover_wal_replay(
        path: PathBuf,
        registration: Registration,
        shape: KeyShape,
        lock: DbLock,
        metrics: Arc<Metrics>,
        live: bool,
        start: ScanStart,
    ) -> Result<Self, StorageError> {
        let expected = &registration.config;
        let root = WalRoot::open(&path, expected)?;
        let mut inventory = std::collections::BTreeMap::new();
        // Retired dirents are allowed only as the exact inode of a durable
        // pending cleanup entry; anything else is not a permit to unlink.
        let mut retired_present = Vec::new();
        for entry in fs::read_dir(&path)? {
            let entry = entry?;
            if let Some((id, len)) = wal_file_entry(&entry, expected)? {
                let offset = id * expected.wal_file_bytes;
                if root.retired.contains(offset) {
                    let metadata = entry.metadata()?;
                    retired_present.push((offset, metadata.dev(), metadata.ino()));
                } else {
                    inventory.insert(offset, len);
                }
            }
        }
        retired_present.sort_unstable();
        super::file_retirement::check_retired_dirents(&root.cleanup_pending, &retired_present)?;
        if let (Some((&first, _)), Some((&last, _))) =
            (inventory.first_key_value(), inventory.last_key_value())
        {
            // From the scan origin, so a lost file below the scan start of an
            // unsealed stream fails here without being read.
            let origin = root.scan_from / expected.wal_file_bytes * expected.wal_file_bytes;
            let mut offset = first.min(origin);
            while offset < last {
                if !inventory.contains_key(&offset) {
                    // A retired interval explains its whole span at once.
                    offset = root
                        .retired
                        .skip_end(offset)
                        .ok_or(StorageError::Invalid("unexplained missing WAL file"))?;
                    continue;
                }
                offset = offset
                    .checked_add(expected.wal_file_bytes)
                    .ok_or(StorageError::Capacity)?;
            }
        }
        let scan_end = inventory
            .last_key_value()
            .map_or(root.scan_from, |(offset, len)| offset + len);
        let recorded = if path.join(SEAL).exists() {
            Some(read_seal(
                &path,
                expected.inventory.epoch,
                expected.inventory.segment_generation,
            )?)
        } else {
            None
        };
        if let Some(sealed) = &recorded {
            // A sealed stream is not read here, so only its last file is checked.
            let last_file = sealed.physical_end.saturating_sub(1) / expected.wal_file_bytes
                * expected.wal_file_bytes;
            if sealed.physical_end > 0
                && !root.retired.contains(last_file)
                && !inventory.contains_key(&last_file)
            {
                return Err(StorageError::Invalid("unexplained missing WAL file"));
            }
        }
        let physical_end = recorded.as_ref().map_or(0, |sealed| sealed.physical_end);
        let wal = Wal::open_retained(&path, expected.layout(), metrics)?;
        // Repeat the unlink of every pending dirent, then sync the directory
        // even if none remained: an earlier unlink may not be durable yet.
        // `cleanup_pending` stays in the root until target cleanup finishes.
        let present = retired_present
            .iter()
            .map(|&(offset, _, _)| {
                crate::wal::position::WalFileId::from_u64(offset / expected.wal_file_bytes)
            })
            .collect::<Vec<_>>();
        wal.retire_files(&present)?;
        if !root.cleanup_pending.is_empty() {
            File::open(&path)?.sync_all()?;
        }
        let mut log = Self {
            hooks: Default::default(),
            state: Mutex::new(State {
                open_live_extent: None,
                plain_lease: None,
                next_live_extent: None,
                last_live_adoption: None,
                live,
                lifecycle: Lifecycle::Running,
                writer: None,
                wal_root: Some(Arc::new(root.clone())),
                appended_end: physical_end,
                durable_end: physical_end,
                progress: ProgressTail::recovered(physical_end),
                last_sequence: None,
                file_last_sequences: Default::default(),
                namespace_synced_file: None,
                prepared_file: None,
                poison: None,
                sealed: true,
                #[cfg(test)]
                stats: PartitionStats::default(),
                live_file_preparation: LiveFilePreparationStats::default(),
                hooks: Default::default(),
            }),
            durable_frontier: AtomicU64::new(physical_end),
            replay_next: AtomicU64::new(u64::MAX),
            frontier: std::sync::OnceLock::new(),
            persistence: Mutex::new(()),
            read_admission: parking_lot::RwLock::new(true),
            serving_retirement: Mutex::new(()),
            live_read_pins: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            live_stream: live,
            // Set after the scan below.
            recovery_hole: false,
            wal,
            layout: registration.config.layout(),
            registration,
            shape: ArcSwap::new(Arc::new(shape)),
            path,
            _lock: lock,
            _local_authority: None,
        };
        // A sealed stream was synced whole before its SEAL, and nothing behind
        // the SEAL belongs to it: it is loaded without reading a frame.
        // A hole is reported only by the recovery whose scan found it.
        let (end, recovery_hole) = match recorded {
            Some(sealed) => (sealed.physical_end, false),
            None => {
                let (end, recovery_hole) = log.scan_unsealed(&root, start, scan_end)?;
                let expected = log.config();
                let seal = SealedEnd {
                    format: SEAL_FORMAT,
                    epoch: expected.inventory.epoch,
                    generation: expected.inventory.segment_generation,
                    physical_end: end,
                };
                install_metadata(&log.path, SEAL, &encode_metadata(&seal)?)?;
                (end, recovery_hole)
            }
        };
        {
            let mut state = log.state.lock();
            state.appended_end = end;
            state.durable_end = end;
            state.progress = ProgressTail::recovered(end);
        }
        log.durable_frontier.store(end, Ordering::Release);
        log.recovery_hole = recovery_hole;
        Ok(log)
    }

    /// Scan an unsealed stream from the frame that holds `start.replay_from`,
    /// publish its groups and sync its files. Returns the recovered end and
    /// whether a valid frame lies above a defect. Nothing below the start is
    /// read but frame headers; a frame missing or damaged below the durable end
    /// (the root, the start and the coordinator's synced end) fails.
    #[allow(
        clippy::expect_used,
        reason = "the header read above opened this file, so it is present"
    )]
    fn scan_unsealed(
        &self,
        root: &WalRoot,
        start: ScanStart,
        scan_end: u64,
    ) -> Result<(u64, bool), StorageError> {
        let expected = self.config();
        let strict_end = root.synced_end.max(start.replay_from).max(start.synced_end);
        let scan_bound = scan_end.max(strict_end);
        let floor = root
            .scan_from
            .max(start.replay_from / expected.fragment_bytes * expected.fragment_bytes);
        let mut cursor =
            self.frame_start_at_or_below(floor, start.replay_from, Some(&root.retired), true)?;
        let mut physical_end = cursor.min(start.replay_from.max(root.scan_from));
        let mut file = None;
        // Continuity evidence: a scan that ends early (lost, torn or invalid frame, or
        // a lost skip marker) with a valid frame later left a hole below the recovered
        // tail. Unwritten space at the tail is not a hole.
        let mut gap = false;
        // The first rejected record that was written (not unwritten space),
        // where it costs nothing to tell: the header is read already.
        let mut damaged_at = None;
        let mut last_sequence = None;
        // The scan stops at the first invalid record. Only present WAL files
        // bound the uncheckpointed suffix.
        while cursor < scan_bound {
            let file_start = cursor / expected.wal_file_bytes * expected.wal_file_bytes;
            if let Some(skip) = root.retired.skip_end(file_start) {
                cursor = skip;
                continue;
            }
            let fragment_end = (cursor / expected.fragment_bytes + 1) * expected.fragment_bytes;
            let current_file = self.replay_file(&mut file, cursor);
            // A real I/O error on the header read fails recovery here: a retry by
            // the decode below could read a skip marker as an invalid frame and
            // report a gap. A missing or short file falls through to the decode,
            // which classifies it.
            let header = match current_file.as_ref() {
                Ok(current) => match read_result(
                    RecoveryRead::ScanHeader,
                    cursor,
                    self.frame_header(current, cursor),
                ) {
                    Ok(header) => Some(header),
                    Err(error) if frame_missing_or_invalid(&error) => None,
                    Err(error) => return Err(error),
                },
                Err(_) => None,
            };
            // Packed extent tail: zeros pad the last page and the tail marker
            // or the fragment end proves the padding.
            // `packed_tail_crossing` refuses a torn page, an unproven tail and
            // any fragment-end crossing above the durable end. A marker
            // crossing may pass the durable end up to the scanned bound: the
            // extent close proved every earlier frame completed first. A
            // block-layout frame ends page-aligned and never takes this branch.
            if let Some(header) = header.as_ref()
                && let Ok(current) = current_file.as_ref()
                && crate::distributed::group::packed::packed_tail_skip(cursor, header).is_some()
            {
                match self.packed_tail_crossing(
                    current,
                    cursor,
                    header,
                    fragment_end,
                    strict_end,
                    Some(scan_bound),
                ) {
                    Ok(Some(crossed)) => {
                        cursor = crossed;
                        continue;
                    }
                    Ok(None) => {}
                    Err(error) if cursor < strict_end || !frame_missing_or_invalid(&error) => {
                        return Err(required_frame_error(error, cursor < strict_end));
                    }
                    Err(_) => {
                        gap = true;
                        break;
                    }
                }
            }
            if header == Some([0xff; 8]) {
                if let Err(error) = self.validate_skip_suffix(
                    current_file.as_ref().expect("header read file"),
                    cursor,
                    fragment_end,
                ) {
                    if cursor < strict_end || !frame_missing_or_invalid(&error) {
                        return Err(required_frame_error(error, cursor < strict_end));
                    }
                    gap = true;
                    damaged_at.get_or_insert(cursor);
                    break;
                }
                cursor = fragment_end;
                continue;
            }
            let written = header.is_some_and(|header| header != [0; 8]);
            let decoded =
                match current_file.and_then(|file| self.decode_group_from_file(file, cursor)) {
                    Ok(decoded) => decoded,
                    Err(error) if cursor < strict_end || !frame_missing_or_invalid(&error) => {
                        return Err(required_frame_error(error, cursor < strict_end));
                    }
                    Err(_) => {
                        gap = true;
                        if written {
                            damaged_at.get_or_insert(cursor);
                        }
                        break;
                    }
                };
            // Only the version names a batch; a late retry repeats an
            // operation id under a new one. The order rule is adoption's: a
            // frame's sequences rise (`frame::accept`), so a first sequence
            // above the last frame makes every one new.
            let duplicate = last_sequence.is_some_and(|last| {
                decoded
                    .group
                    .batches()
                    .first()
                    .is_some_and(|batch| batch.version().sequence <= last)
            });
            if duplicate {
                if cursor >= strict_end {
                    gap = true;
                    damaged_at.get_or_insert(cursor);
                    break;
                }
                return Err(StorageError::Invalid(
                    "duplicate or out of order version in replay suffix",
                ));
            }
            last_sequence = decoded
                .group
                .batches()
                .last()
                .map(|batch| batch.version().sequence);
            self.hooks.replayed(&self.state, &decoded);
            physical_end = physical_end.max(decoded.frame_end);
            cursor = decoded
                .frame_end
                .checked_add(7)
                .ok_or(StorageError::Capacity)?
                & !7;
        }
        self.state.lock().last_sequence = last_sequence;
        // Where the first valid frame above the hole starts.
        let hole_at = if gap {
            self.valid_frame_above(&mut file, cursor, scan_end, &root.retired)?
        } else {
            None
        };
        if cursor < strict_end {
            return Err(StorageError::Invalid("corrupt durable WAL frame"));
        }
        if let Some(offset) = damaged_at {
            eprintln!(
                "warning: owner partition {} generation {}: record damaged above the last \
                 stored index position at offset {offset}, recovered up to {physical_end}",
                expected.partition, expected.inventory.epoch,
            );
        }
        // The frames recovered here are older than every later sync, and the
        // index will name them: sync them and the directory now. Everything
        // below `strict_end` was synced before that end was recorded.
        self.wal.persist_registered_files_from(strict_end)?;
        let end = self.recovered_end(strict_end, physical_end, &root.retired);
        // Nothing keeps the frames above a hole, so this line is the evidence.
        if let Some(offset) = hole_at {
            eprintln!(
                "warning: owner partition {} generation {}: recovery left a hole, recovered up \
                 to {end}, valid frame above it at offset {offset}",
                expected.partition, expected.inventory.epoch,
            );
        }
        Ok((end, hole_at.is_some()))
    }

    /// The first later fragment below `scan_end` that starts with a valid
    /// frame, for a scan that stopped at `cursor`. An I/O error leaves
    /// continuity unknown, so it fails recovery instead of reading as clean.
    fn valid_frame_above(
        &self,
        file: &mut Option<(u64, File)>,
        cursor: u64,
        scan_end: u64,
        retired: &RetiredFiles,
    ) -> Result<Option<u64>, StorageError> {
        let fragment = self.config().fragment_bytes;
        let wal_file = self.config().wal_file_bytes;
        let mut probe = (cursor / fragment + 1) * fragment;
        while probe < scan_end {
            if !retired.contains(probe / wal_file * wal_file)
                && self.probe_valid_frame(file, probe)?
            {
                return Ok(Some(probe));
            }
            probe = probe.checked_add(fragment).ok_or(StorageError::Capacity)?;
        }
        Ok(None)
    }

    /// The end of the recovered stream: `physical_end`, where the scan stopped,
    /// or `strict_end` when it lies in a retired file.
    ///
    /// The scan cannot see the frames of a retired file, so without this floor
    /// it would end below `replay_from` and the coordinator's `require_end`
    /// check would refuse the generation for good. Every byte below
    /// `strict_end` is certified: a retired file always carried a durable seal
    /// (`validate_root_sets` refuses `seal.end > synced_end`), and the start
    /// came from a stored front or a reported sync. `RetiredFiles::end` is
    /// deliberately not a floor: the sealed-stream retirement path retires the
    /// last file with `start + size` above the true end, and a raised end would
    /// be reported as the durable end, keeping such generations non-trimmable.
    fn recovered_end(&self, strict_end: u64, physical_end: u64, retired: &RetiredFiles) -> u64 {
        let wal_file = self.config().wal_file_bytes;
        let floor_file = strict_end.saturating_sub(1) / wal_file * wal_file;
        if strict_end > physical_end && retired.contains(floor_file) {
            strict_end
        } else {
            physical_end
        }
    }

    /// The start of the frame that holds `target`, or `target` itself at a frame
    /// boundary, found by walking frame headers from `floor`. No body is read,
    /// so damage in a frame below `target` never matters. Where a header proves
    /// no further boundary, the walk returns that position and the caller's
    /// decode classifies it.
    pub(super) fn frame_start_at_or_below(
        &self,
        floor: u64,
        target: u64,
        retired: Option<&RetiredFiles>,
        live: bool,
    ) -> Result<u64, StorageError> {
        let fragment = self.config().fragment_bytes;
        let wal_file = self.config().wal_file_bytes;
        let mut at = floor;
        let mut file = None;
        while at < target {
            // A retired interval holds no replayable group. Retirement is
            // authorized only by a durable watermark, so a target inside one has
            // every batch below the interval end covered by the stored cut.
            if let Some(skip) =
                retired.and_then(|retired| retired.skip_end(at / wal_file * wal_file))
            {
                if skip > target {
                    return Ok(skip);
                }
                at = skip;
                continue;
            }
            let header = match self
                .replay_file(&mut file, at)
                .and_then(|file| self.frame_header(file, at))
            {
                Ok(header) => header,
                Err(error) if frame_missing_or_invalid(&error) => return Ok(at),
                Err(error) => return Err(error),
            };
            let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            let next = if header == [0xff; 8] {
                (at / fragment + 1) * fragment
            } else if len == 0 {
                match crate::distributed::group::packed::packed_tail_skip(at, &header) {
                    Some(page) if live => page,
                    _ => return Ok(at),
                }
            } else {
                (at + 8 + u64::from(len)).next_multiple_of(8)
            };
            if next > target {
                return Ok(at);
            }
            at = next;
        }
        Ok(at)
    }
}
