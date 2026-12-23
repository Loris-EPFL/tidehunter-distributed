//! Owner positions are durable only after the WAL barrier and atomic root install.
use super::*;
use arc_swap::ArcSwap;
use bincode::Options;

mod recovered_suffix;
use recovered_suffix::SuffixRewrite;
#[cfg(test)]
pub(crate) use recovered_suffix::hook;

/// Recovery scans read beyond the durable frontier, where a frame can be absent or
/// torn. Only these outcomes mean "no valid frame here": a missing file, a short
/// file, or bytes that fail the frame, CRC, decode or batch checks. Any other I/O
/// error leaves the bytes unknown: recovery must fail, never read it as absent.
fn frame_missing_or_invalid(error: &StorageError) -> bool {
    match error {
        StorageError::Io(error) => matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof
        ),
        StorageError::Wal(_)
        | StorageError::Unknown(_)
        | StorageError::CurrentFileCapExhausted(_) => false,
        _ => true,
    }
}

/// A frame the durable frontier or root requires is shorter than its header
/// declares: name the changed WAL file instead of a bare short read.
fn required_frame_error(error: StorageError, required: bool) -> StorageError {
    if required
        && matches!(&error, StorageError::Io(error) if error.kind() == io::ErrorKind::UnexpectedEof)
    {
        StorageError::Invalid("WAL backing file identity, size or allocation changed")
    } else {
        error
    }
}

/// A recovery read beyond the durable frontier. Names the read for the test hook,
/// which can replace its result with EIO; production code passes results through.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RecoveryRead {
    /// Later-fragment probe: open, header read, body read.
    ProbeOpen,
    ProbeHeader,
    ProbeBody,
    /// Main replay scan: a frame header read.
    ScanHeader,
    /// Packed tail padding: the zero bytes from the header to the page boundary.
    PackedPadding,
    /// Skip marker zero-suffix chunk read.
    SkipSuffix,
}

#[cfg(test)]
thread_local! {
    // Recovery runs on the calling thread, so a thread-local hook is deterministic.
    static READ_FAULT: std::cell::Cell<Option<(RecoveryRead, u64)>> =
        const { std::cell::Cell::new(None) };
}

/// Test hook: replace the result of the next `read` at WAL `offset` on this thread
/// with EIO. The faulted reads are on live streams, which need the NVMe-oF feature.
#[cfg(test)]
pub(crate) fn inject_read_fault(read: RecoveryRead, offset: u64) {
    READ_FAULT.with(|slot| slot.set(Some((read, offset))));
}

/// The read's own result, or EIO when the test hook selects it. Callers classify
/// the returned error with the production classifier either way.
#[cfg_attr(not(test), inline(always))]
fn read_result<T>(
    read: RecoveryRead,
    offset: u64,
    result: Result<T, StorageError>,
) -> Result<T, StorageError> {
    #[cfg(test)]
    if READ_FAULT.with(|slot| slot.get()) == Some((read, offset)) {
        READ_FAULT.with(|slot| slot.set(None));
        return Err(StorageError::Io(io::Error::from_raw_os_error(libc::EIO)));
    }
    #[cfg(not(test))]
    let _ = (read, offset);
    result
}

/// Same path for every root format; `WalRoot.format` selects the grammar.
pub(super) const ROOT: &str = "partition-wal-root-v1";
const ROOT_FORMAT: u32 = 2;
const MEMBER_MISMATCH: &str = "WAL member differs from the reference";
/// Read bound of the WAL root: `MAX_ROOT_ENTRIES` seals of 49 bytes and as
/// many retired ranges of 16 bytes, with room to spare.
const MAX_ROOT_BYTES: u64 = 2 * 1024 * 1024;
// A seal, a retired range and a pending retirement per entry, and a header.
const _: () =
    assert!((49 + 16 + 33) * retired_files::MAX_ROOT_ENTRIES as u64 + 4096 <= MAX_ROOT_BYTES);
pub(super) const FRAME_BOUNDARY: &str = "replay position is not a frame boundary";

/// How a page scan must treat its start offset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum StartProof {
    /// A caller-named cursor: the scan proves it by decoding its fragment's
    /// groups from the fragment's first byte, so a position inside a group is
    /// refused instead of read as a frame header.
    Walk,
    /// [`PartitionLog::replay_start_at_or_below`] resolved the origin to a
    /// group boundary, or deliberately returned the coarse fragment floor when
    /// no boundary was known. The scan starts there and applies its own skip
    /// and tolerance rules.
    Resolved,
}

/// One page scan request: the start offset, the exclusive end, and how the
/// start's boundary is known.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ReplayStart {
    pub(super) at: u64,
    pub(super) end: u64,
    pub(super) proof: StartProof,
    /// The stream is a leased live stream, whose packed extent tail pads its
    /// last page with zeros and places the marker at the next page boundary.
    /// An ordinary stream keeps its marker at the exact append end, where a
    /// zero header is a lost marker and never page padding.
    pub(super) live: bool,
}

/// A packed extent tail crossing: the position after the whole tail, and the
/// skip marker offset when the tail has a marker.
pub(super) struct PackedTailCrossing {
    pub(super) end: u64,
    pub(super) marker: Option<u64>,
}

/// The durable live frontier of this stream, validated the one way recovery
/// reads it: the record must name this stream and its tail must lie inside the
/// end. Stream creation installs the frontier before its live registration, so
/// a registered live stream always has one; a missing record is an error, never
/// a zero end. A restart uses the same reader as its pre-scan witness, so both
/// agree on the durable end.
pub(super) fn read_live_frontier(
    path: &Path,
    config: &PartitionConfig,
) -> Result<LiveFrontier, StorageError> {
    let path = path.join(LIVE_FRONTIER);
    let frontier: LiveFrontier = read_metadata(&path)?;
    let identity = LiveFrontier::new(config);
    if frontier.database != identity.database
        || frontier.partition != identity.partition
        || frontier.epoch != identity.epoch
        || frontier.generation != identity.generation
        || (frontier.end == 0) != frontier.tail.is_none()
        // A packed stream installs an exact frame end, which is 8-aligned but
        // not necessarily page-aligned; the block layout only ever writes a
        // page-aligned end.
        || !frontier.end.is_multiple_of(8)
        || frontier.tail.as_ref().is_some_and(|tail| {
            !tail.offset.is_multiple_of(8)
                || tail.offset >= frontier.end
                || tail.id.database != identity.database
                || tail.version.epoch != identity.epoch
        })
    {
        return Err(StorageError::Invalid("invalid live durable frontier"));
    }
    Ok(frontier)
}

/// Fragment-aligned start of a replay of `offset`.
///
/// A stored stream front is fragment aligned, and an aligned offset is always a
/// frame boundary, which is what the owner's page read requires. Flooring an
/// unaligned offset widens the replay instead of narrowing it, so no batch at
/// or above the true start is missed. It can also reach batches below the true
/// start. Those are not harmless to apply: the replay driver must drop every
/// batch below the region cut (`hybrid::replay`, `below_cut_skipped`), because a
/// replayed entry hides a newer blob entry of the same key that another
/// stream's floor did not re-read.
pub(crate) fn aligned_replay_start(offset: u64, fragment_bytes: u64) -> u64 {
    if fragment_bytes == 0 {
        return offset;
    }
    offset - offset % fragment_bytes
}

/// Format 2: fixed-width bincode plus a trailing little-endian CRC32. Format 1
/// (one offset per retired file) is refused: deployments use fresh databases.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct WalRoot {
    format: u32,
    database: [u8; 16],
    partition: u32,
    epoch: u64,
    pub(super) generation: u64,
    pub(super) scan_from: u64,
    pub(super) synced_end: u64,
    pub(super) retired: RetiredFiles,
    /// Sorted by start; never retired.
    pub(super) sealed_files: Vec<FileSeal>,
    /// Sorted by start; every entry is retired.
    pub(super) cleanup_pending: Vec<PendingRetirement>,
}

impl WalRoot {
    pub(super) fn new(config: &PartitionConfig) -> Self {
        Self {
            format: ROOT_FORMAT,
            database: config.inventory.database,
            partition: config.partition,
            epoch: config.inventory.epoch,
            generation: 1,
            scan_from: 0,
            synced_end: 0,
            retired: RetiredFiles::default(),
            sealed_files: Vec::new(),
            cleanup_pending: Vec::new(),
        }
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>, StorageError> {
        let mut bytes = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .serialize(self)
            .map_err(|_| StorageError::Invalid("WAL root serialization failed"))?;
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
        Ok(bytes)
    }

    pub(super) fn install(&self, path: &Path) -> Result<(), StorageError> {
        install_metadata(path, ROOT, &self.encode()?)?;
        Ok(())
    }

    /// First file start at or above which no file is sealed or retired. Seals
    /// are installed in ascending file order, so every unretired file below
    /// this bound is sealed.
    pub(super) fn seal_cursor(&self) -> u64 {
        self.sealed_files
            .last()
            .map_or(0, |seal| seal.end)
            .max(self.retired.end())
    }

    pub(super) fn open(path: &Path, config: &PartitionConfig) -> Result<Self, StorageError> {
        let file = File::open(path.join(ROOT))?;
        if file.metadata()?.len() > MAX_ROOT_BYTES {
            return Err(StorageError::Invalid("WAL root exceeds metadata limit"));
        }
        let mut bytes = Vec::new();
        file.take(MAX_ROOT_BYTES + 1).read_to_end(&mut bytes)?;
        let body_len = bytes
            .len()
            .checked_sub(4)
            .ok_or(StorageError::Invalid("invalid WAL root CRC"))?;
        if bytes[body_len..] != crc32fast::hash(&bytes[..body_len]).to_le_bytes() {
            return Err(StorageError::Invalid("invalid WAL root CRC"));
        }
        // Fixed-width bincode writes `format` first as four little-endian bytes.
        if bytes.get(..4) != Some(&ROOT_FORMAT.to_le_bytes()[..]) {
            return Err(StorageError::Invalid(
                "unsupported WAL root format: use archive/multi-design",
            ));
        }
        let root: Self = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(body_len as u64)
            .reject_trailing_bytes()
            .deserialize(&bytes[..body_len])
            .map_err(|_| StorageError::Invalid("invalid WAL root format"))?;
        if root.database != config.inventory.database
            || root.partition != config.partition
            || root.epoch != config.inventory.epoch
            || root.generation == 0
            || root.synced_end < root.scan_from
            || !root.scan_from.is_multiple_of(config.fragment_bytes)
        {
            return Err(StorageError::Invalid(
                "WAL root differs from registered stream",
            ));
        }
        validate_root_sets(
            &root.retired,
            &root.sealed_files,
            &root.cleanup_pending,
            root.synced_end,
            root.generation,
            config.wal_file_bytes,
        )?;
        Ok(root)
    }
}

/// One batch decoded from its member frame, for a read by receipt or record
/// reference.
pub(super) struct MemberBatch {
    pub(super) batch: CompleteBatch,
    pub(super) receipt: AppendedBatch,
    /// End of the group frame that holds the member.
    pub(super) group_end: u64,
}

impl MemberBatch {
    pub(super) fn validate_reference(
        &self,
        reference: &ValueRecordReference,
    ) -> Result<(), StorageError> {
        if self.reference(reference.descriptor.operation_index)? != *reference {
            return Err(StorageError::Invalid("foreign record reference"));
        }
        Ok(())
    }

    pub(super) fn reference(
        &self,
        operation_index: u32,
    ) -> Result<ValueRecordReference, StorageError> {
        let descriptor = *self
            .batch
            .record_descriptors()
            .get(operation_index as usize)
            .ok_or(StorageError::Invalid("unknown operation reference"))?;
        Ok(ValueRecordReference {
            batch_id: self.receipt.id(),
            batch_version: self.receipt.version(),
            batch_digest: self.receipt.digest(),
            batch_address: self.receipt.address(),
            descriptor,
        })
    }
}

/// A whole checked outer frame. Member offsets and lengths are in `receipts`.
#[derive(Clone, Debug)]
pub struct DecodedGroup {
    pub group: CompleteGroup,
    pub receipts: Vec<AppendedBatch>,
    pub position: WalPosition,
    pub frame_end: u64,
}

#[derive(Clone, Debug)]
pub struct ReplayPage {
    pub groups: Vec<DecodedGroup>,
    pub next: Option<u64>,
}

fn position_lifecycle(state: &State) -> (bool, bool, bool) {
    (state.sealed, state.writer.is_some(), state.is_sealing())
}

impl PartitionLog {
    pub(super) fn is_retired(&self, offset: u64) -> Result<bool, StorageError> {
        Ok(self
            .state
            .lock()
            .wal_root
            .as_ref()
            .is_some_and(|root| root.retired.contains(offset)))
    }

    /// The durable retirement root must cover every file below the sealed end.
    pub(crate) fn trim_retired_prefix(&self, end: u64) -> bool {
        if end == 0 {
            return true;
        }
        let last_start = (end - 1) / self.config().wal_file_bytes * self.config().wal_file_bytes;
        self.state
            .lock()
            .wal_root
            .as_ref()
            .and_then(|root| root.retired.skip_end(0))
            .is_some_and(|retired_end| retired_end > last_start)
    }

    /// Sync the fixed acknowledged cut without blocking leases on the file barrier.
    /// Lifecycle callers keep the log alive and exclude seal/fence/retirement.
    /// The position root is separate from the adopted-receipt sync frontier:
    /// checkpoint capture/recovery use this root and its proof reply, while
    /// acknowledgements and owner reads obtain their own receipt barriers.
    pub fn persist_wal_through(&self, through: u64) -> Result<u64, StorageError> {
        self.persist_wal_through_profiled(through, None)
    }

    pub(crate) fn persist_wal_through_profiled(
        &self,
        through: u64,
        profile: Option<&mut StorageWriteProfile>,
    ) -> Result<u64, StorageError> {
        let proof_span = super::super::owner_events::OwnerEventSpan::new(
            super::super::owner_events::OwnerEventKind::ProofStart,
            super::super::owner_events::OwnerEventKind::ProofEnd,
            self.config().partition,
            through,
            0,
        );
        let mut timing = WriteTiming::new(profile, false);
        timing.stage(Some(WriteStage::PersistValidation));
        let (snapshot, lifecycle) = {
            let state = self.state.lock();
            // Fail closed: after a Fatal poison the in-memory root may lag a
            // durable root (a seal or retirement root installed without its
            // publish). Nothing may be synced or rewritten from RAM.
            if matches!(state.poison, Some(WriterPoison::Fatal)) {
                return Err(StorageError::Poisoned);
            }
            let allocated = state
                .writer
                .as_ref()
                .map_or(state.appended_end, WalWriter::position);
            if through > allocated {
                return Err(StorageError::Invalid(
                    "checkpoint position beyond allocated WAL",
                ));
            }
            let leased = state.open_live_extent.is_some();
            // Owner-RPC cuts must be below the owner's completed-write frontier.
            // An open lease has no owner-visible CQE; only its coordinator may
            // name a fully written acknowledged cut above that frontier.
            if through > state.appended_end && !leased {
                return Err(StorageError::Invalid(
                    "checkpoint position beyond completed owner writes",
                ));
            }
            let root = state
                .wal_root
                .clone()
                .ok_or(StorageError::Invalid("request requires WAL replay history"))?;
            (root, position_lifecycle(&state))
        };
        timing.stage(None);
        #[cfg(test)]
        if let Some(pause) = self.before_persist.take_covering(through) {
            pause.park();
        }
        #[cfg(test)]
        self.pause_live_at(LivePausePoint::PositionBeforeData);
        #[cfg(test)]
        self.fail_position_at(4)?;
        let size = self.config().wal_file_bytes;
        // Required files cannot retire while this stream operation is active.
        // WAL bytes below through are immutable; later writes may be synced too.
        if through > snapshot.synced_end {
            for id in snapshot.scan_from / size..=through.saturating_sub(1) / size {
                let start = id * size;
                if !snapshot.retired.contains(start) {
                    timing.stage(Some(WriteStage::PersistFile));
                    timing.record(|profile| profile.file_persist_calls += 1);
                    let proof_file_sync_span = super::super::owner_events::OwnerEventSpan::new(
                        super::super::owner_events::OwnerEventKind::ProofFileSyncStart,
                        super::super::owner_events::OwnerEventKind::ProofFileSyncEnd,
                        self.config().partition,
                        id,
                        0,
                    );
                    self.wal.persist_frame_file(WalPosition::new(start, 1))?;
                    proof_file_sync_span.end_at(id);
                    timing.record(|profile| profile.file_persist_successes += 1);
                    timing.stage(None);
                }
            }
            timing.stage(Some(WriteStage::PersistNamespace));
            timing.record(|profile| profile.namespace_persist_calls += 1);
            let proof_namespace_sync_span = super::super::owner_events::OwnerEventSpan::new(
                super::super::owner_events::OwnerEventKind::ProofNamespaceSyncStart,
                super::super::owner_events::OwnerEventKind::ProofNamespaceSyncEnd,
                self.config().partition,
                0,
                0,
            );
            self.wal.persist_namespace()?;
            proof_namespace_sync_span.end_at(0);
            timing.record(|profile| profile.namespace_persist_successes += 1);
            timing.stage(None);
        }
        #[cfg(test)]
        self.fail_position_at(5)?;
        #[cfg(test)]
        self.pause_live_at(LivePausePoint::PositionBeforeRoot);
        timing.stage(Some(WriteStage::PersistSerializationLock));
        let _persistence = self.persistence.lock();
        timing.stage(Some(WriteStage::PersistValidation));
        let current = {
            let state = self.state.lock();
            // Recheck under `persistence`: every root writer sets a Fatal
            // poison while it still holds `persistence`.
            if matches!(state.poison, Some(WriterPoison::Fatal)) {
                return Err(StorageError::Poisoned);
            }
            // The node and session stream guards must prevent these lifecycle
            // transitions. Never return a proof if a direct caller broke that rule.
            if position_lifecycle(&state) != lifecycle {
                return Err(StorageError::Invalid(
                    "position proof lifecycle changed during sync",
                ));
            }
            state
                .wal_root
                .clone()
                .ok_or(StorageError::Invalid("position root removed during sync"))?
        };
        #[cfg(test)]
        self.pause_live_at(LivePausePoint::PositionRootLocked);
        let scan_from =
            through.saturating_sub(1) / self.config().fragment_bytes * self.config().fragment_bytes;
        if through > current.synced_end || scan_from > current.scan_from {
            // Copy the root without the state lock: its seal set is O(sealed files).
            let mut root = WalRoot::clone(&current);
            root.synced_end = root.synced_end.max(through);
            root.scan_from = root.scan_from.max(scan_from);
            root.generation = root
                .generation
                .checked_add(1)
                .ok_or(StorageError::Capacity)?;
            timing.stage(Some(WriteStage::PersistPublication));
            self.install_wal_root(&root)?;
            let synced_end = root.synced_end;
            self.state.lock().wal_root = Some(Arc::new(root));
            #[cfg(test)]
            self.fail_position_at(6)?;
            #[cfg(test)]
            self.pause_live_at(LivePausePoint::PositionAfterRoot);
            timing.success(0);
            proof_span.end_at(through);
            return Ok(synced_end);
        }
        timing.success(0);
        proof_span.end_at(through);
        Ok(current.synced_end)
    }

    #[cfg(test)]
    fn fail_position_at(&self, phase: u8) -> Result<(), StorageError> {
        if self
            .fail_wal_root
            .compare_exchange(phase, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Err(StorageError::Invalid("injected position persistence crash"));
        }
        Ok(())
    }

    pub(super) fn install_wal_root(&self, root: &WalRoot) -> Result<(), StorageError> {
        #[cfg(test)]
        {
            let fail = self
                .fail_wal_root
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |phase| {
                    (1..=3).contains(&phase).then_some(0)
                })
                .unwrap_or(0);
            if fail == 1 {
                return Err(StorageError::Invalid(
                    "injected crash before WAL root write",
                ));
            }
            if fail == 2 || fail == 3 {
                let temporary = self.path.join(format!(".{ROOT}.pending"));
                let mut file = File::create(&temporary)?;
                file.write_all(&root.encode()?)?;
                file.sync_all()?;
                if fail == 3 {
                    fs::rename(temporary, self.path.join(ROOT))?;
                }
                return Err(StorageError::Invalid(
                    "injected crash during WAL root rename",
                ));
            }
        }
        root.install(&self.path)
    }

    /// Retire whole files of this older sealed stream. The caller supplies no
    /// inode; the owner binds the inode it observes. `file_retirement` owns the
    /// durable record -> unlink -> directory sync order.
    pub fn retire_wal_files(&self, files: &[u64]) -> Result<(), StorageError> {
        let proofs: Vec<_> = files
            .iter()
            .map(|&file_start| RetireProof {
                file_start,
                inode: None,
                seal_generation: None,
            })
            .collect();
        match self.retire_proved_files(&proofs, None)? {
            RetirementOutcome::Completed => Ok(()),
            RetirementOutcome::Busy => Err(StorageError::Io(io::Error::new(
                io::ErrorKind::WouldBlock,
                "WAL retirement is busy",
            ))),
        }
    }

    pub(super) fn open_replay_file(&self, offset: u64) -> Result<File, StorageError> {
        let id = crate::wal::position::WalFileId::from_u64(offset / self.config().wal_file_bytes);
        Ok(File::open(
            self.config().layout().wal_file_name(&self.path, id),
        )?)
    }

    #[allow(
        clippy::expect_used,
        reason = "the branch above installs the file before this reference"
    )]
    fn replay_file<'a>(
        &self,
        cached: &'a mut Option<(u64, File)>,
        offset: u64,
    ) -> Result<&'a File, StorageError> {
        let id = offset / self.config().wal_file_bytes;
        if cached.as_ref().is_none_or(|(previous, _)| *previous != id) {
            *cached = Some((id, self.open_replay_file(offset)?));
        }
        Ok(&cached.as_ref().expect("file installed above").1)
    }

    pub(super) fn frame_header(&self, file: &File, offset: u64) -> Result<[u8; 8], StorageError> {
        let mut header = [0; 8];
        file.read_exact_at(&mut header, offset % self.config().wal_file_bytes)?;
        Ok(header)
    }

    /// Whether a valid group starts at `offset`. `Ok(false)` only for an absent or
    /// invalid frame; any other I/O error is returned.
    fn probe_valid_frame(
        &self,
        cached: &mut Option<(u64, File)>,
        offset: u64,
    ) -> Result<bool, StorageError> {
        let absent = |error: StorageError| {
            if frame_missing_or_invalid(&error) {
                Ok(false)
            } else {
                Err(error)
            }
        };
        let file = match read_result(
            RecoveryRead::ProbeOpen,
            offset,
            self.replay_file(cached, offset),
        ) {
            Ok(file) => file,
            Err(error) => return absent(error),
        };
        match read_result(
            RecoveryRead::ProbeHeader,
            offset,
            self.frame_header(file, offset),
        ) {
            Ok(header) if header == [0; 8] || header == [0xff; 8] => return Ok(false),
            Ok(_) => {}
            Err(error) => return absent(error),
        }
        match read_result(
            RecoveryRead::ProbeBody,
            offset,
            self.decode_group_from_file(file, offset),
        ) {
            Ok(_) => Ok(true),
            Err(error) => absent(error),
        }
    }

    /// Decode one complete, CRC-checked group at an exact WAL frame boundary.
    pub fn decode_group_at(&self, offset: u64) -> Result<DecodedGroup, StorageError> {
        let file = self.open_replay_file(offset)?;
        self.decode_group_from_file(&file, offset)
    }

    pub(super) fn decode_group_from_file(
        &self,
        file: &File,
        offset: u64,
    ) -> Result<DecodedGroup, StorageError> {
        let header = self.frame_header(file, offset)?;
        let len = u32::from_be_bytes(
            header[..4]
                .try_into()
                .map_err(|_| StorageError::Invalid(FRAME_BOUNDARY))?,
        ) as usize;
        let frame_len = len.checked_add(8).ok_or(StorageError::Capacity)?;
        if len == 0
            || frame_len > self.config().group_limits.max_encoded_bytes + 4096
            || offset % self.config().fragment_bytes + frame_len as u64
                > self.config().fragment_bytes
        {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        let bytes = self.read_checked_frame(file, offset, frame_len)?;
        let shape = self.shape.load();
        let group = CompleteGroup::decode(
            shape.as_ref(),
            bytes,
            self.config().batch_limits,
            self.config().group_limits,
        )?;
        let position = WalPosition::new(offset, frame_len as u32);
        let mut receipts = Vec::with_capacity(group.batches().len());
        for (batch, member) in group.batches().iter().zip(group.batch_offsets()) {
            validate_batch(self.config(), batch)?;
            receipts.push(receipt_for(
                self.config(),
                batch,
                member_position(position, *member, batch),
            ));
        }
        #[cfg(test)]
        self.replay_decodes.fetch_add(1, Ordering::Relaxed);
        Ok(DecodedGroup {
            group,
            receipts,
            position,
            frame_end: offset + frame_len as u64,
        })
    }

    fn read_checked_frame(
        &self,
        file: &File,
        offset: u64,
        frame_len: usize,
    ) -> Result<minibytes::Bytes, StorageError> {
        let mut frame = vec![0; frame_len];
        file.read_exact_at(&mut frame, offset % self.config().wal_file_bytes)?;
        let bytes: minibytes::Bytes = frame.into();
        let payload = CrcFrame::read_from_bytes(&bytes, 0)
            .map_err(|_| StorageError::Invalid(FRAME_BOUNDARY))?;
        if payload.len() + 8 != frame_len {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        Ok(payload)
    }

    pub(super) fn leased_address(state: &State, address: PhysicalValueAddress) -> bool {
        if let Some(open) = &state.open_live_extent {
            let end = state
                .next_live_extent
                .as_ref()
                .map_or(open.extent.end, |next| next.extent.end);
            return address.offset >= open.extent.start
                && address
                    .offset
                    .checked_add(u64::from(address.len))
                    .is_some_and(|at| at <= end);
        }
        let _ = (state, address);
        false
    }

    pub(super) fn member_batch(
        &self,
        address: PhysicalValueAddress,
    ) -> Result<MemberBatch, StorageError> {
        let file = self
            .open_replay_file(address.offset)
            .map_err(|_| StorageError::Invalid(MEMBER_MISMATCH))?;
        self.member_batch_from_file(address, &file)
    }

    /// Validate against a captured final inode, not a pathname reopened after
    /// the extent snapshot. This names one member, never a WAL prefix.
    pub(super) fn member_batch_from_file(
        &self,
        address: PhysicalValueAddress,
        file: &File,
    ) -> Result<MemberBatch, StorageError> {
        let invalid = || StorageError::Invalid(MEMBER_MISMATCH);
        let end = address
            .offset
            .checked_add(u64::from(address.len))
            .ok_or_else(invalid)?;
        if address.partition != self.config().partition
            || address.segment_generation != self.config().inventory.segment_generation
            || address.len <= 8
            || address.len as usize > self.config().batch_limits.max_encoded_bytes + 8
            || address.offset % self.config().fragment_bytes + u64::from(address.len)
                > self.config().fragment_bytes
        {
            return Err(invalid());
        }
        let bytes = self
            .read_checked_frame(file, address.offset, address.len as usize)
            .map_err(|_| invalid())?;
        let shape = self.shape.load();
        let batch = CompleteBatch::decode(shape.as_ref(), bytes, self.config().batch_limits)
            .map_err(|_| invalid())?;
        validate_batch(self.config(), &batch).map_err(|_| invalid())?;
        let receipt = receipt_for(
            self.config(),
            &batch,
            WalPosition::new(address.offset, address.len),
        );
        // A group that left the window is older than every reader frontier;
        // its member end then bounds the read.
        let group_end = self.references.group_end(receipt).unwrap_or(end);
        Ok(MemberBatch {
            batch,
            receipt,
            group_end,
        })
    }

    /// Replay whole groups. The cursor is a WAL offset, never a receipt ordinal.
    /// `max_bytes` bounds the sum of member frame lengths plus 256 bytes per
    /// receipt. A first group larger than either page bound is returned whole.
    pub fn replay_page(
        &self,
        from: u64,
        limit: usize,
        max_bytes: usize,
        require_end: u64,
    ) -> Result<ReplayPage, StorageError> {
        self.replay_page_bounded(from, limit, max_bytes, require_end, false)
    }

    /// Replay bounded by the committed-prefix witness, starting at the largest
    /// group boundary at or below `from`.
    ///
    /// A stored stream front is a per-stream lower bound: a member offset, a
    /// published tail, or a dropped floor. A group frame holds one or more
    /// batches, so the front can lie inside a group.
    ///
    /// The safety claim, stated once here and referred to elsewhere: the
    /// stored front is at or below the start offset of every batch that the
    /// stored region's cut does not cover (I3/I4). A start at the largest group
    /// boundary at or below the front therefore cannot skip an uncovered
    /// batch. The batches of the straddling group that precede the front are
    /// covered by the stored blobs, and replay drops them as below the cut.
    /// Starting a whole fragment below the front, the coarse rule this
    /// replaces, re-reads up to one fragment of such batches per stream.
    ///
    /// Two documented exceptions keep an open from failing when the front
    /// cannot name a group boundary: a front inside a retired interval resumes
    /// at the interval's end (retirement proves every batch below it covered,
    /// so this start is still at or below every uncovered batch), and when the
    /// fragment floor holds no group the scan falls back to that floor. The
    /// start-resolution helper below states both; neither skips an uncovered
    /// batch.
    pub fn replay_page_from_front(
        &self,
        from: u64,
        limit: usize,
        max_bytes: usize,
        require_end: u64,
    ) -> Result<ReplayPage, StorageError> {
        self.replay_page_bounded(from, limit, max_bytes, require_end, true)
    }

    fn replay_page_bounded(
        &self,
        from: u64,
        limit: usize,
        max_bytes: usize,
        require_end: u64,
        align_start: bool,
    ) -> Result<ReplayPage, StorageError> {
        let (end, retired, live, strict_end) = {
            let state = self.state.lock();
            if !state.sealed || state.writer.is_some() {
                return Err(StorageError::Invalid(
                    "replay requires sealed immutable epoch",
                ));
            }
            (
                state.appended_end,
                state.wal_root.clone(),
                state.live,
                state.wal_root.as_ref().map_or(0, |root| root.synced_end),
            )
        };
        if end < require_end {
            return Err(StorageError::Invalid(
                "sealed WAL ends below the required position",
            ));
        }
        let (from, proof) = if align_start {
            (
                self.replay_start_at_or_below(from, end, retired.as_deref())?,
                StartProof::Resolved,
            )
        } else {
            (from, StartProof::Walk)
        };
        self.replay_groups(
            ReplayStart {
                at: from,
                end,
                proof,
                live,
            },
            end,
            retired.as_deref(),
            (!live).then_some(strict_end),
            limit,
            max_bytes,
        )
    }

    /// The largest group boundary at or below `from`, within `end`.
    ///
    /// `from` is a stored stream front (the invariant is stated on
    /// [`Self::replay_page_from_front`]), which a group frame may contain. The
    /// returned start is at or below every batch the stored cut does not
    /// cover: a batch below the front is covered by the cut, so replay drops
    /// it, while skipping it could lose the stream's uncovered suffix. The one
    /// start above the front is the end of a retired interval that contains
    /// the front: retirement is authorized only by a durable watermark, so
    /// every batch below that end is covered too.
    ///
    /// The found boundary is a proof about immutable bytes and is cached for
    /// the page scan, so the fragment is walked once. When the walk finds no
    /// proof (the fragment floor is inside a stream that starts mid-fragment,
    /// or holds a skip marker) it returns the fragment floor instead of
    /// failing: the page scan classifies that floor the same way the strict
    /// reader does.
    fn replay_start_at_or_below(
        &self,
        from: u64,
        end: u64,
        retired: Option<&WalRoot>,
    ) -> Result<u64, StorageError> {
        if !from.is_multiple_of(8) || from > end {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        if from == end {
            // Nothing to replay; the caller returns an empty page without
            // treating this offset as a group start.
            return Ok(from);
        }
        // Relaxed is sufficient: this caches a scalar proof about immutable bytes.
        if self.replay_next.load(Ordering::Relaxed) == from {
            return Ok(from);
        }
        // The walk reads live WAL bytes; retirement must not trim them under
        // it. The page scan re-acquires admission for itself.
        let _admission = self.read_admission()?;
        let fragment = self.config().fragment_bytes;
        let wal_file = self.config().wal_file_bytes;
        let mut boundary = from / fragment * fragment;
        let mut file = None;
        while boundary < from {
            // A retired interval holds no replayable group, exactly as the page
            // scan treats it. Retirement is authorized only by a durable
            // watermark, so a front inside one has every batch below the
            // interval end covered by the stored cut: replay resumes at that
            // end without losing an uncovered batch.
            if let Some(skip) =
                retired.and_then(|root| root.retired.skip_end(boundary / wal_file * wal_file))
            {
                if skip > from {
                    return Ok(skip.min(end));
                }
                boundary = skip;
                continue;
            }
            let decoded = match self
                .replay_file(&mut file, boundary)
                .and_then(|file| self.decode_group_from_file(file, boundary))
            {
                Ok(decoded) => decoded,
                // No group starts at this fragment's first byte: the stream can
                // begin inside the fragment (a live extent or an adopted
                // start), or the bytes are a skip marker or zero fill. Neither
                // proves a boundary, so fall back to the coarse start this walk
                // replaced: the page scan begins at the fragment floor and
                // classifies it exactly as the strict reader does. A genuinely
                // corrupt frame below the front still fails there.
                Err(error) if frame_missing_or_invalid(&error) => return Ok(boundary),
                Err(error) => return Err(error),
            };
            if decoded.frame_end > end {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            let next = decoded
                .frame_end
                .checked_add(7)
                .ok_or(StorageError::Capacity)?
                & !7;
            if next > from {
                // `from` lies inside this group; its start is the boundary.
                self.replay_next.store(boundary, Ordering::Relaxed);
                return Ok(boundary);
            }
            boundary = next;
        }
        self.replay_next.store(from, Ordering::Relaxed);
        Ok(from)
    }

    /// Whole groups that start in `start.at..start.end`, skipping retired
    /// intervals and validated skip suffixes. Every group frame must end at or
    /// below `frame_bound` (at least `start.end`): a group that starts below
    /// `start.end` is read whole. An undecodable group is corruption, except at
    /// or above `tolerate_from` (a sealed non-live tail beyond its strict
    /// bound). `start.proof` says whether the start still needs its
    /// fragment-boundary proof, which cannot read a retired or mid-fragment
    /// floor.
    pub(super) fn replay_groups(
        &self,
        start: ReplayStart,
        frame_bound: u64,
        retired: Option<&WalRoot>,
        tolerate_from: Option<u64>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<ReplayPage, StorageError> {
        let ReplayStart {
            at: from,
            end,
            proof,
            live,
        } = start;
        if limit == 0 || limit > 256 {
            return Err(StorageError::Invalid("receipt page limit must be 1..=256"));
        }
        if !from.is_multiple_of(8) || from > end || end > frame_bound {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        let _admission = self.read_admission()?;
        let mut file = None;
        if proof == StartProof::Walk {
            // A zero tail is a legal cursor only at a boundary reached from the
            // fragment's first outer frame, not inside an inner member's zero data.
            let mut boundary = from / self.config().fragment_bytes * self.config().fragment_bytes;
            // Relaxed is sufficient: this caches a scalar proof about immutable bytes.
            if self.replay_next.load(Ordering::Relaxed) == from {
                boundary = from;
            }
            while boundary < from {
                let decoded = self
                    .replay_file(&mut file, boundary)
                    .and_then(|file| self.decode_group_from_file(file, boundary))
                    .map_err(|_| StorageError::Invalid(FRAME_BOUNDARY))?;
                boundary = decoded
                    .frame_end
                    .checked_add(7)
                    .ok_or(StorageError::Capacity)?
                    & !7;
                if boundary > from {
                    return Err(StorageError::Invalid(FRAME_BOUNDARY));
                }
            }
        }
        let mut cursor = from;
        let mut count = 0;
        let mut bytes = 0usize;
        let mut groups = Vec::new();
        while cursor < end {
            let file_start = cursor / self.config().wal_file_bytes * self.config().wal_file_bytes;
            // Jump over a whole retired interval; never visit its files one by one.
            if let Some(skip) = retired
                .as_ref()
                .and_then(|root| root.retired.skip_end(file_start))
            {
                cursor = skip.min(end);
                continue;
            }
            let fragment_end =
                (cursor / self.config().fragment_bytes + 1) * self.config().fragment_bytes;
            let current_file = self
                .replay_file(&mut file, cursor)
                .map_err(|_| StorageError::Invalid(FRAME_BOUNDARY))?;
            let header = self
                .frame_header(current_file, cursor)
                .map_err(|_| StorageError::Invalid(FRAME_BOUNDARY))?;
            // A packed live extent pads the unused remainder of its last page
            // with zeros and places the tail marker at the next page boundary
            // (design §15.4), so a page scan reaches a zero header inside a
            // page. Cross that padding only on the proof `packed_tail_crossing`
            // states; zeros anywhere else are a page rewrite that never landed,
            // and the frames above them were never released.
            if live
                && let Some(crossed) = self.packed_tail_crossing(
                    current_file,
                    cursor,
                    &header,
                    fragment_end,
                    frame_bound,
                    None,
                )?
            {
                cursor = crossed.end;
                continue;
            }
            if header == [0xff; 8] {
                self.validate_skip_suffix(current_file, cursor, fragment_end)
                    .map_err(|_| StorageError::Invalid(FRAME_BOUNDARY))?;
                // The witness and the durable bound must sit on a frame
                // boundary: a cut inside the suffix is corruption, not a
                // silent truncation. A coverage cut below it only ends the
                // page, which the loop's own bound already handles.
                if fragment_end > frame_bound {
                    return Err(StorageError::Invalid(FRAME_BOUNDARY));
                }
                cursor = fragment_end;
                continue;
            }
            let decoded = match self.decode_group_from_file(current_file, cursor) {
                Ok(decoded) => decoded,
                Err(_) if tolerate_from.is_some_and(|strict_end| cursor >= strict_end) => {
                    cursor = fragment_end.min(end);
                    continue;
                }
                Err(_) => return Err(StorageError::Invalid(FRAME_BOUNDARY)),
            };
            if decoded.frame_end > frame_bound {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            let group_bytes = decoded.receipts.iter().try_fold(0usize, |bytes, receipt| {
                bytes
                    .checked_add(receipt.address().len as usize + 256)
                    .ok_or(StorageError::Capacity)
            })?;
            let next_bytes = bytes
                .checked_add(group_bytes)
                .ok_or(StorageError::Capacity)?;
            if count != 0 && (count + decoded.receipts.len() > limit || next_bytes > max_bytes) {
                break;
            }
            cursor = decoded
                .frame_end
                .checked_add(7)
                .ok_or(StorageError::Capacity)?
                & !7;
            count += decoded.receipts.len();
            bytes = next_bytes;
            groups.push(decoded);
            if count >= limit || bytes >= max_bytes {
                break;
            }
        }
        let next = (cursor < end).then_some(cursor);
        // This is only a boundary hint; no mutable data is published with it.
        self.replay_next
            .store(next.unwrap_or(u64::MAX), Ordering::Relaxed);
        Ok(ReplayPage { groups, next })
    }

    /// Cross the zero padding of a packed live extent's last page, or refuse it.
    ///
    /// `cursor` holds an all-zero frame header inside a page, which
    /// [`crate::distributed::group::packed::packed_tail_skip`] maps to the next
    /// page boundary. A packed page write can tear at logical-block
    /// granularity (design §16.1), so every byte of `[cursor, next)` must be
    /// zero before the crossing; otherwise the old zero header and a later
    /// nonzero block of the same write would be skipped as padding.
    ///
    /// The next page boundary must then be the tail the extent's close wrote
    /// (design §15.4): the skip marker with zeros through the fragment end, or
    /// the fragment end itself when the padding is in the last page and no
    /// marker was written there. A fragment-end crossing must lie at or below
    /// `bound`, the caller's durable frontier or replay witness: a cut inside the
    /// padding or inside the skip suffix is corruption, never a silent
    /// truncation, and no frame above a hole is returned. A marker crossing
    /// proves that its extent close drained every earlier frame before writing
    /// the marker, so the live scan may pass the persisted strict prefix up to
    /// `marker_bound` when the caller names one.
    ///
    /// Returns the tail crossing, or `None` when the header is not packed tail
    /// padding. A marker crossing names the marker offset so the recovery scan
    /// can rewrite the validated marker and suffix above the persisted root.
    pub(super) fn packed_tail_crossing(
        &self,
        file: &File,
        cursor: u64,
        header: &[u8],
        fragment_end: u64,
        bound: u64,
        marker_bound: Option<u64>,
    ) -> Result<Option<PackedTailCrossing>, StorageError> {
        let Some(next) = crate::distributed::group::packed::packed_tail_skip(cursor, header) else {
            return Ok(None);
        };
        let len = next.saturating_sub(cursor);
        let mut padding = [0u8; crate::distributed::group::LIVE_BLOCK_SIZE];
        if len == 0 || len as usize > padding.len() {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        let padding_read = read_result(
            RecoveryRead::PackedPadding,
            cursor,
            file.read_exact_at(
                &mut padding[..len as usize],
                cursor % self.config().wal_file_bytes,
            )
            .map_err(StorageError::Io),
        );
        match padding_read {
            Ok(()) => {}
            Err(error) if frame_missing_or_invalid(&error) => {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            Err(error) => return Err(error),
        }
        if padding[..len as usize].iter().any(|byte| *byte != 0) {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        if next > fragment_end {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        let mut marker_offset = None;
        if next == fragment_end {
            if next > bound {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
        } else {
            let limit = marker_bound.unwrap_or(bound);
            if fragment_end > limit {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            let marker_result = read_result(
                RecoveryRead::ScanHeader,
                next,
                self.frame_header(file, next),
            );
            let marker = match marker_result {
                Ok(marker) => marker,
                Err(error) if frame_missing_or_invalid(&error) => {
                    return Err(StorageError::Invalid(FRAME_BOUNDARY));
                }
                Err(error) => return Err(error),
            };
            if marker != [0xff; 8] {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            match self.validate_skip_suffix(file, next, fragment_end) {
                Ok(()) => {}
                Err(error) if frame_missing_or_invalid(&error) => {
                    return Err(StorageError::Invalid(FRAME_BOUNDARY));
                }
                Err(error) => return Err(error),
            }
            marker_offset = Some(next);
        }
        Ok(Some(PackedTailCrossing {
            end: fragment_end,
            marker: marker_offset,
        }))
    }

    pub(super) fn validate_skip_suffix(
        &self,
        file: &File,
        offset: u64,
        end: u64,
    ) -> Result<(), StorageError> {
        let mut cursor = offset + 8;
        let mut buffer = [0; 65536];
        while cursor < end {
            let count = (end - cursor).min(buffer.len() as u64) as usize;
            read_result(
                RecoveryRead::SkipSuffix,
                cursor,
                file.read_exact_at(&mut buffer[..count], cursor % self.config().wal_file_bytes)
                    .map_err(StorageError::Io),
            )?;
            if buffer[..count].iter().any(|byte| *byte != 0) {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            cursor += count as u64;
        }
        Ok(())
    }
}

impl PartitionLog {
    #[allow(
        clippy::expect_used,
        reason = "the header read above opened this file, so it is present"
    )]
    pub(super) fn recover_wal_replay(
        path: PathBuf,
        registration: Registration,
        shape: KeyShape,
        lock: DbLock,
        metrics: Arc<Metrics>,
        live: bool,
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
            let mut offset = first;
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
        let frontier = if live {
            Some(read_live_frontier(&path, expected)?)
        } else {
            None
        };
        let strict_end = root
            .synced_end
            .max(frontier.as_ref().map_or(0, |frontier| frontier.end));
        let recorded = if path.join(SEAL).exists() {
            Some(read_metadata::<SealedEnd>(&path.join(SEAL))?)
        } else {
            None
        };
        let mut physical_end = root.scan_from;
        if let Some(sealed) = &recorded {
            if sealed.format != 5
                || sealed.epoch != expected.inventory.epoch
                || sealed.generation != expected.inventory.segment_generation
            {
                return Err(StorageError::Invalid(
                    "sealed inventory no longer matches surviving frames",
                ));
            }
            let last_file = sealed.physical_end.saturating_sub(1) / expected.wal_file_bytes
                * expected.wal_file_bytes;
            if root.retired.contains(last_file) {
                physical_end = sealed.physical_end;
            }
        }
        let (references, reference_writer) = ReferenceDirectory::open(expected)?;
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
        // What the repeated unlink found, for the R1 event stream: a present
        // dirent is the pending inode (checked above) and was just unlinked.
        let recovered_cleanup: Vec<_> = root
            .cleanup_pending
            .iter()
            .map(|entry| {
                let present = retired_present
                    .iter()
                    .any(|&(offset, _, _)| offset == entry.start);
                let outcome = if present {
                    super::UnlinkOutcome::Unlinked
                } else {
                    super::UnlinkOutcome::AlreadyAbsent
                };
                (*entry, outcome)
            })
            .collect();
        let mut log = Self {
            #[cfg(test)]
            busy_events: Mutex::new(BusyEvents::default()),
            state: Mutex::new(State {
                open_live_extent: None,
                next_live_extent: None,
                last_live_adoption: None,
                live,
                lifecycle: Lifecycle::Running,
                live_tail: None,
                live_root_end: physical_end,
                writer: None,
                wal_root: Some(Arc::new(root.clone())),
                references: reference_writer,
                appended_end: physical_end,
                durable_end: physical_end,
                progress: ProgressTail::recovered(physical_end),
                namespace_synced_file: None,
                poison: None,
                sealed: true,
                stats: PartitionStats::default(),
                live_file_preparation: LiveFilePreparationStats::default(),
                #[cfg(test)]
                live_test_diagnostics: LiveTestDiagnostics::default(),
            }),
            references,
            durable_frontier: AtomicU64::new(physical_end),
            replay_next: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            replay_decodes: AtomicU64::new(0),
            frontier: std::sync::OnceLock::new(),
            sync_profile: Mutex::new(StorageWriteProfile::default()),
            persistence: Mutex::new(()),
            read_admission: parking_lot::RwLock::new(true),
            serving_retirement: Mutex::new(()),
            live_read_pins: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            live_stream: live,
            // Set after the scan below.
            recovery_hole: false,
            #[cfg(test)]
            fail_inventory_witness: AtomicU8::new(0),
            #[cfg(test)]
            fail_wal_root: AtomicU8::new(0),
            #[cfg(test)]
            fail_wal_retire: AtomicBool::new(false),
            #[cfg(test)]
            r1_crash: AtomicU8::new(0),
            recovered_cleanup: Mutex::new(recovered_cleanup),
            #[cfg(test)]
            before_unlink: Mutex::new(None),
            #[cfg(test)]
            before_seal_sync: Mutex::new(None),
            #[cfg(test)]
            before_persist: file_seal::PersistPauseSlot::default(),
            #[cfg(test)]
            fail_persist: AtomicBool::new(false),
            #[cfg(test)]
            fail_live_progress: AtomicBool::new(false),
            #[cfg(test)]
            failed_live_progress: AtomicBool::new(false),
            #[cfg(test)]
            syncer_persist_hold_reached: AtomicBool::new(false),
            #[cfg(test)]
            fail_appended_persist: AtomicBool::new(false),
            #[cfg(test)]
            failed_appended_persist: AtomicBool::new(false),
            #[cfg(test)]
            fail_namespace_persist: AtomicBool::new(false),
            #[cfg(test)]
            fail_live_frontier: AtomicU8::new(0),
            #[cfg(test)]
            live_pause: Mutex::new(None),
            #[cfg(test)]
            fail_after_live_publish: AtomicBool::new(false),
            wal,
            registration,
            shape: ArcSwap::new(Arc::new(shape)),
            path,
            _lock: lock,
            _local_authority: None,
        };
        let expected = log.config();
        let mut cursor = root.scan_from;
        // Nothing behind a SEAL belongs to the stream: a write admitted before
        // the fence can reach the file after it. The synced prefix can end
        // above the SEAL, in the padding of its last fragment.
        let (strict_end, scan_bound) = recorded.as_ref().map_or_else(
            || (strict_end, scan_end.max(strict_end)),
            |sealed| (strict_end.min(sealed.physical_end), sealed.physical_end),
        );
        let mut tail_seen = frontier
            .as_ref()
            .and_then(|frontier| frontier.tail.as_ref())
            .is_none_or(|tail| {
                tail.offset < root.scan_from
                    || root
                        .retired
                        .contains(tail.offset / expected.wal_file_bytes * expected.wal_file_bytes)
            });
        let mut last_tail = None;
        let mut file = None;
        // Continuity evidence: a scan that ends early (lost, torn or invalid frame, or
        // a lost skip marker) with a valid frame later left a hole below the recovered
        // tail. Unwritten space at the tail is not a hole.
        let mut gap = false;
        let mut recovery_hole = false;
        // Restart durability guard (see `recovered_suffix`): every frame and skip
        // marker accepted above the persisted root is written back from the bytes
        // this scan validated. A sealed stream was synced whole before its seal.
        let mut rewrite = recorded.is_none().then(SuffixRewrite::default);
        // Live streams stop globally at an invalid tail. Ordinary owner-RPC
        // streams scan fragments independently, including after a lost skip.
        // In both cases only present WAL files bound the uncheckpointed suffix.
        while cursor < scan_bound {
            let file_start = cursor / expected.wal_file_bytes * expected.wal_file_bytes;
            if let Some(skip) = root.retired.skip_end(file_start) {
                cursor = skip;
                continue;
            }
            let fragment_end = (cursor / expected.fragment_bytes + 1) * expected.fragment_bytes;
            let current_file = log.replay_file(&mut file, cursor);
            // A real I/O error on the header read fails recovery here: a retry by
            // the decode below could read a skip marker as an invalid frame and
            // report a gap. A missing or short file falls through to the decode,
            // which classifies it.
            let header = match current_file.as_ref() {
                Ok(current) => match read_result(
                    RecoveryRead::ScanHeader,
                    cursor,
                    log.frame_header(current, cursor),
                ) {
                    Ok(header) => Some(header),
                    Err(error) if frame_missing_or_invalid(&error) => None,
                    Err(error) => return Err(error),
                },
                Err(_) => None,
            };
            // Live packed extent tail: zeros pad the last page and the tail
            // marker or the fragment end proves the padding (design §15.4).
            // `packed_tail_crossing` refuses a torn page, an unproven tail and
            // any fragment-end crossing above the durable frontier. A marker
            // crossing may pass the durable frontier up to the scanned bound:
            // the extent close proved every earlier frame completed first.
            // An ordinary stream (live or not) stops a fragment at the exact
            // append end, where a zero header is a lost skip marker and the
            // fragment gap rule below must advance to `fragment_end`; a
            // block-layout live frame ends page-aligned and never takes this
            // branch.
            if live
                && let Some(header) = header.as_ref()
                && let Ok(current) = current_file.as_ref()
                && crate::distributed::group::packed::packed_tail_skip(cursor, header).is_some()
            {
                match log.packed_tail_crossing(
                    current,
                    cursor,
                    header,
                    fragment_end,
                    strict_end,
                    Some(scan_bound),
                ) {
                    Ok(Some(crossed)) => {
                        // A crossing can include a marker above the persisted root;
                        // the durability guard rewrites every marker above the
                        // persisted root position.
                        if let Some(marker) = crossed.marker
                            && marker >= root.synced_end
                            && let Some(rewrite) = rewrite.as_mut()
                        {
                            log.rewrite_skip_marker(rewrite, marker, fragment_end)?;
                        }
                        cursor = crossed.end;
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
                if let Err(error) = log.validate_skip_suffix(
                    current_file.as_ref().expect("header read file"),
                    cursor,
                    fragment_end,
                ) {
                    if cursor < strict_end || !frame_missing_or_invalid(&error) {
                        return Err(required_frame_error(error, cursor < strict_end));
                    }
                    gap = true;
                    if live {
                        break;
                    }
                } else if cursor >= strict_end
                    && let Some(rewrite) = rewrite.as_mut()
                {
                    log.rewrite_skip_marker(rewrite, cursor, fragment_end)?;
                }
                cursor = fragment_end;
                continue;
            }
            let decoded =
                match current_file.and_then(|file| log.decode_group_from_file(file, cursor)) {
                    Ok(decoded) => decoded,
                    Err(error) if cursor < strict_end || !frame_missing_or_invalid(&error) => {
                        return Err(required_frame_error(error, cursor < strict_end));
                    }
                    Err(_) if live => {
                        gap = true;
                        break;
                    }
                    Err(_) => {
                        gap = true;
                        cursor = fragment_end;
                        continue;
                    }
                };
            if live
                && !crate::distributed::group::packed::frame_geometry_is_valid(
                    cursor,
                    decoded.position.frame_len(),
                    &decoded.group.encoded()[8..12],
                )
            {
                if cursor < strict_end {
                    return Err(StorageError::Invalid(
                        "invalid live recovery frame geometry",
                    ));
                }
                gap = true;
                break;
            }
            if let Some(frontier) = &frontier {
                if cursor < frontier.end && decoded.frame_end > frontier.end {
                    return Err(StorageError::Invalid("live frame crosses durable frontier"));
                }
                if decoded.frame_end == frontier.end {
                    let tail = frontier
                        .tail
                        .as_ref()
                        .ok_or(StorageError::Invalid("missing frontier tail"))?;
                    let last = decoded
                        .group
                        .batches()
                        .last()
                        .ok_or(StorageError::Invalid("empty live group"))?;
                    if tail.offset != cursor
                        || tail.crc != crc32fast::hash(decoded.group.encoded())
                        || tail.id != last.id()
                        || tail.version != last.version()
                        || tail.digest != last.digest()
                    {
                        return Err(StorageError::Invalid("live frontier tail mismatch"));
                    }
                    tail_seen = true;
                }
            }
            // Only the version names a batch; a late retry repeats an
            // operation id under a new one.
            let duplicate = decoded
                .group
                .batches()
                .iter()
                .any(|batch| log.references.lookup_version(batch.version()).is_some());
            if duplicate {
                if cursor >= strict_end && live {
                    gap = true;
                    break;
                }
                return Err(StorageError::Invalid("duplicate version in replay suffix"));
            }
            if let Some(batch) = decoded.group.batches().last() {
                last_tail = Some(LiveFrontierTail {
                    offset: cursor,
                    crc: crc32fast::hash(decoded.group.encoded()),
                    id: batch.id(),
                    version: batch.version(),
                    digest: batch.digest(),
                });
            }
            // Owner-RPC streams scan fragments independently: a group adopted after an
            // early fragment end lies above a hole.
            recovery_hole |= gap;
            log.state
                .lock()
                .references
                .publish_group(&decoded.receipts, decoded.frame_end)?;
            if cursor >= strict_end
                && let Some(rewrite) = rewrite.as_mut()
            {
                log.rewrite_validated_frame(rewrite, cursor, decoded.group.encoded())?;
            }
            physical_end = physical_end.max(decoded.frame_end);
            cursor = decoded
                .frame_end
                .checked_add(7)
                .ok_or(StorageError::Capacity)?
                & !7;
        }
        // A live scan stops at its first defect; probe the first frame of every later
        // fragment (bounded by the scan end) for a valid frame above it. An I/O error
        // leaves continuity unknown, so it fails recovery instead of reading as clean.
        let mut probe = (cursor / expected.fragment_bytes + 1) * expected.fragment_bytes;
        while live && gap && !recovery_hole && probe < scan_end.min(scan_bound) {
            let file_start = probe / expected.wal_file_bytes * expected.wal_file_bytes;
            if !root.retired.contains(file_start) {
                recovery_hole = log.probe_valid_frame(&mut file, probe)?;
            }
            probe = probe
                .checked_add(expected.fragment_bytes)
                .ok_or(StorageError::Capacity)?;
        }
        if cursor < strict_end {
            return Err(StorageError::Invalid("corrupt durable WAL frame"));
        }
        if !tail_seen {
            return Err(StorageError::Invalid("missing live durable frontier tail"));
        }
        // The rewritten suffix reaches the device before the barrier below may
        // certify it and before any root or seal is installed.
        if let Some(rewrite) = rewrite {
            log.finish_suffix_rewrite(rewrite)?;
        }
        // Before anything is installed: a refused open leaves the files as they
        // were.
        if recorded
            .as_ref()
            .is_some_and(|sealed| sealed.physical_end != physical_end)
        {
            return Err(StorageError::Invalid(
                "sealed inventory no longer matches surviving frames",
            ));
        }
        log.wal.persist_registered_files()?;
        if live
            && physical_end > frontier.as_ref().map_or(0, |frontier| frontier.end)
            && let Some(tail) = last_tail
        {
            let mut adopted = LiveFrontier::new(expected);
            adopted.end = physical_end;
            adopted.tail = Some(tail);
            install_metadata(&log.path, LIVE_FRONTIER, &encode_metadata(&adopted)?)?;
        }
        // Recovered end floor, only for a stream without a SEAL record (the
        // first recovery of an owner-crashed stream) whose floored end
        // `strict_end` lies in a retired file (the file holding
        // `strict_end - 1`; `strict_end > physical_end >= 0`, so it cannot
        // underflow). The scan cannot see frames in a retired file, so it ends
        // at `scan_from`, below `replay_from`, and the coordinator's
        // `require_end` check would refuse the generation for good ("sealed
        // WAL ends below the required position"). Every byte below
        // `strict_end` is certified: a retired file always carried a durable
        // seal; `validate_root_sets` refuses `seal.end > synced_end`
        // (`retired_files.rs`), the seal install sets `synced_end >= seal.end`
        // after the file's own sync (`file_seal.rs`), and `synced_end` only
        // grows (`persist_wal_through`, `max`); `strict_end` also holds the
        // LIVE_FRONTIER end of a live stream. Neither floor comes from
        // `scan_end` (the last present file, lowered by retirement). The
        // floored end is what the SEAL records, so a later open reads it back
        // exactly: the file holding it is retired, which makes `physical_end`
        // the recorded end above. Testing the scanned end's file instead would
        // skip the floor when `scan_from` sits at a file start behind a live
        // hole, and a floored end in a live file would fail the SEAL
        // comparison on the second open; a floor whose file is not retired is
        // therefore not taken (the scanned end stays: exact, and what a
        // graceful seal records). `RetiredFiles::end` is deliberately NOT a
        // floor: the sealed-stream retirement path retires the last file with
        // `start + size` above the true end, and a raised end would be
        // reported as the durable end (`remote_db.rs` generation_unused:
        // `replay_from >= durable_end`), keeping such generations
        // non-trimmable after an owner restart.
        let floor_file =
            strict_end.saturating_sub(1) / expected.wal_file_bytes * expected.wal_file_bytes;
        let frontier_end =
            if recorded.is_none() && strict_end > physical_end && root.retired.contains(floor_file)
            {
                strict_end
            } else {
                physical_end
            };
        let end = SealedEnd {
            format: 5,
            epoch: expected.inventory.epoch,
            generation: expected.inventory.segment_generation,
            frame_count: log.receipt_count(),
            physical_end: frontier_end,
        };
        install_metadata(&log.path, SEAL, &encode_metadata(&end)?)?;
        {
            let mut state = log.state.lock();
            state.appended_end = frontier_end;
            state.durable_end = frontier_end;
            state.progress = ProgressTail::recovered(frontier_end);
            {
                state.live_root_end = frontier_end;
            }
        }
        log.durable_frontier.store(frontier_end, Ordering::Release);
        log.recovery_hole = recovery_hole;
        Ok(log)
    }
}
