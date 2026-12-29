//! Test access to a log: the batches this handle published, reads by receipt or
//! record reference, and the barriers, constructors and retirement calls that
//! production does not use. Production keeps no batch directory.
use super::file_retirement::{RetireProof, RetirementOutcome, RetirementWitness};
use super::wal_replay::{ReplayStart, StartProof};
use super::*;
use crate::distributed::nvmeof::live_storage::{LiveRecordLease, LiveWriteExtent};
use crate::distributed::tcp::LeaseProfile;
use crate::distributed::types::{RecordDescriptor, RequestAuthority, ValueRecordReference};

pub(super) mod events;

const MEMBER_MISMATCH: &str = "WAL member differs from the reference";

/// The record address a validated reference descriptor names.
///
/// `reference.batch_address` is the batch: its header and records.
/// `descriptor.offset`/`len` are relative to it and include the record's own
/// 8-byte header. The result is therefore the exact bytes a hybrid position
/// names, so both read paths transfer the same range.
pub(crate) fn member_address_of_reference(
    reference: &ValueRecordReference,
) -> Result<PhysicalValueAddress, StorageError> {
    let end = reference
        .descriptor
        .offset
        .checked_add(reference.descriptor.len)
        .ok_or(StorageError::Invalid("member bounds overflow"))?;
    let offset = reference
        .batch_address
        .offset
        .checked_add(u64::from(reference.descriptor.offset))
        .ok_or(StorageError::Invalid("member address overflow"))?;
    if reference.descriptor.len < crate::crc::CrcFrame::CRC_HEADER_LENGTH as u32
        || end > reference.batch_address.len
    {
        return Err(StorageError::Invalid("member lies outside its batch"));
    }
    Ok(PhysicalValueAddress {
        partition: reference.batch_address.partition,
        segment_generation: reference.batch_address.segment_generation,
        offset,
        len: reference.descriptor.len,
    })
}

/// The batch of one member frame, decoded from the WAL.
pub(super) struct MemberBatch {
    batch: CompleteBatch,
    receipt: AppendedBatch,
    /// End of the group frame that holds the member.
    group_end: u64,
}

impl MemberBatch {
    fn validate_reference(&self, reference: &ValueRecordReference) -> Result<(), StorageError> {
        if self.reference(reference.descriptor.operation_index)? != *reference {
            return Err(StorageError::Invalid("foreign record reference"));
        }
        Ok(())
    }

    fn reference(&self, operation_index: u32) -> Result<ValueRecordReference, StorageError> {
        let descriptor: RecordDescriptor = *self
            .batch
            .record_descriptors()
            .get(operation_index as usize)
            .ok_or(StorageError::Invalid("unknown operation reference"))?;
        Ok(ValueRecordReference {
            batch_id: self.receipt.id(),
            batch_version: self.receipt.version(),
            batch_address: self.receipt.address(),
            descriptor,
        })
    }
}

fn group_end(state: &State, receipt: AppendedBatch) -> Option<u64> {
    state
        .hooks
        .published
        .iter()
        .rev()
        .find(|(published, _)| *published == receipt)
        .map(|&(_, end)| end)
}

/// The end `receipt` still needs made durable.
pub(super) fn pending_persistence(
    state: &State,
    receipt: AppendedBatch,
) -> Result<Option<u64>, StorageError> {
    let end = group_end(state, receipt).ok_or_else(|| {
        StorageError::Invalid(if state.wal_root.is_some() {
            "receipt outside the replay window"
        } else {
            "receipt not from this log"
        })
    })?;
    if state.poison.is_some() {
        return Err(StorageError::Poisoned);
    }
    Ok((end > state.durable_end).then_some(end))
}

/// The end the receipts still need made durable, after checking all of them.
fn pending_receipts(
    state: &State,
    receipts: &[AppendedBatch],
) -> Result<Option<u64>, StorageError> {
    let mut pending = None;
    for &receipt in receipts {
        pending = pending.max(pending_persistence(state, receipt)?);
    }
    Ok(pending)
}

impl PartitionLog {
    /// End of the contiguous appended (acknowledged-in-memory) WAL prefix.
    pub fn appended_frontier(&self) -> u64 {
        self.state.lock().appended_end
    }

    /// End of the adopted-receipt prefix published by its covering barrier.
    /// The WAL root's synced end, raised by file seals, can be ahead.
    pub fn synced_frontier(&self) -> u64 {
        self.durable_frontier.load(Ordering::Acquire)
    }

    /// Check local evidence for this exact immutable receipt without
    /// initiating I/O. A token from a different copy of the same configured
    /// stream must not promote this log's still-unpersisted group.
    pub(crate) fn validate_durable_receipt(
        &self,
        durable: DurableBatch,
    ) -> Result<(), StorageError> {
        if pending_persistence(&self.state.lock(), durable.appended())?.is_some() {
            return Err(StorageError::NeedsPersistence);
        }
        Ok(())
    }

    pub fn create_live(
        path: &Path,
        config: PartitionConfig,
        shape: &KeyShape,
        metrics: Arc<Metrics>,
    ) -> Result<Self, StorageError> {
        Self::create_live_with_prewrite(path, config, shape, metrics, false)
    }

    /// The callback must revoke and drain all writable targets for this stream
    /// before recovery touches any WAL inode.
    pub fn recover_live_sealed(
        path: &Path,
        expected: &PartitionConfig,
        metrics: Arc<Metrics>,
        revoke_and_drain: impl FnOnce() -> Result<(), StorageError>,
    ) -> Result<Self, StorageError> {
        revoke_and_drain()?;
        Self::recover_from(path, expected, metrics, true, ScanStart::default())
    }

    pub fn recover_sealed(
        path: &Path,
        expected: &PartitionConfig,
        metrics: Arc<Metrics>,
    ) -> Result<Self, StorageError> {
        Self::recover_from(path, expected, metrics, false, ScanStart::default())
    }

    pub(crate) fn recover_from(
        path: &Path,
        expected: &PartitionConfig,
        metrics: Arc<Metrics>,
        live_revoked: bool,
        start: ScanStart,
    ) -> Result<Self, StorageError> {
        Self::recover_adopting(path, expected, None, metrics, live_revoked, start)
    }

    /// Grant exactly one native fragment remainder to the single live writer.
    pub fn lease_live_extent(
        &self,
        authority: RequestAuthority,
    ) -> Result<(LiveWriteExtent, LeaseProfile), StorageError> {
        self.lease_live_extent_impl(authority, None, false, None)
    }

    pub fn prelease_live_extent(
        &self,
        authority: RequestAuthority,
        after: [u8; 16],
    ) -> Result<(LiveWriteExtent, LeaseProfile), StorageError> {
        self.lease_live_extent_impl(authority, Some(after), false, None)
    }

    /// Barrier covering everything appended: adopt, then persist.
    pub fn persist_appended(&self) -> Result<u64, StorageError> {
        self.self_adopt_live_extent()?;
        self.persist_scope()?;
        Ok(self.durable_frontier.load(Ordering::Acquire))
    }

    pub fn persist_through(&self, appended: AppendedBatch) -> Result<DurableBatch, StorageError> {
        self.persist_receipts(&[appended])?;
        Ok(DurableBatch(appended))
    }

    /// Persist the appended prefix that holds `appended`; every receipt is
    /// checked before any I/O.
    pub fn persist_many(
        &self,
        appended: &[AppendedBatch],
    ) -> Result<Vec<DurableBatch>, StorageError> {
        self.persist_receipts(appended)?;
        Ok(appended.iter().copied().map(DurableBatch).collect())
    }

    /// Check every receipt and persist if one is not durable.
    fn persist_receipts(&self, receipts: &[AppendedBatch]) -> Result<(), StorageError> {
        // The state guard ends with this statement, before the persist.
        let pending = pending_receipts(&self.state.lock(), receipts)?;
        if pending.is_some() {
            self.persist_scope()?;
        }
        Ok(())
    }

    pub(super) fn is_retired(&self, offset: u64) -> Result<bool, StorageError> {
        Ok(self
            .state
            .lock()
            .wal_root
            .as_ref()
            .is_some_and(|root| root.retired.contains(offset)))
    }

    /// Batches this handle adopted or recovered.
    pub fn receipt_count(&self) -> usize {
        self.state.lock().hooks.published.len()
    }

    pub fn receipt_page(
        &self,
        start: usize,
        limit: usize,
    ) -> Result<Vec<AppendedBatch>, StorageError> {
        if limit == 0 || limit > 256 {
            return Err(StorageError::Invalid("receipt page limit must be 1..=256"));
        }
        let state = self.state.lock();
        let total = state.hooks.published.len();
        if start > total {
            return Err(StorageError::Invalid(
                "receipt page starts beyond authority",
            ));
        }
        Ok(
            state.hooks.published[start..start.saturating_add(limit).min(total)]
                .iter()
                .map(|&(receipt, _)| receipt)
                .collect(),
        )
    }

    /// The newest batch of an operation id.
    pub(crate) fn lookup(&self, id: BatchId) -> Result<Option<AppendedBatch>, StorageError> {
        let state = self.state.lock();
        Ok(state
            .hooks
            .published
            .iter()
            .rev()
            .find(|(receipt, _)| receipt.id() == id)
            .map(|&(receipt, _)| receipt))
    }

    pub fn lookup_version(
        &self,
        version: BatchVersion,
    ) -> Result<Option<AppendedBatch>, StorageError> {
        let state = self.state.lock();
        Ok(state
            .hooks
            .published
            .iter()
            .rev()
            .find(|(receipt, _)| receipt.version() == version)
            .map(|&(receipt, _)| receipt))
    }

    /// The batch of the member frame at `address`, decoded from the WAL.
    fn load_member(&self, address: PhysicalValueAddress) -> Result<MemberBatch, StorageError> {
        let mismatch = || StorageError::Invalid(MEMBER_MISMATCH);
        let end = address
            .offset
            .checked_add(u64::from(address.len))
            .ok_or_else(mismatch)?;
        if self.live_stream {
            // Publish the member's group first when the frame is not adopted
            // yet: its group end bounds what a reader may use.
            let adopt = {
                let state = self.state.lock();
                end > state.appended_end
                    && state.open_live_extent.as_ref().is_some_and(|open| {
                        !open.closing
                            && address.offset >= open.extent.start
                            && end <= open.extent.end
                    })
            };
            if adopt {
                self.self_adopt_live_extent()?;
            }
        }
        {
            let state = self.state.lock();
            let allocated = state
                .writer
                .as_ref()
                .map_or(state.appended_end, WalWriter::position);
            if end > allocated
                || state.wal_root.as_ref().is_some_and(|root| {
                    root.retired.contains(
                        address.offset / self.config().wal_file_bytes
                            * self.config().wal_file_bytes,
                    )
                })
            {
                return Err(mismatch());
            }
        }
        let _admission = self.read_admission()?;
        let file = self
            .open_replay_file(address.offset)
            .map_err(|_| mismatch())?;
        self.member_batch_from_file(address, &file)
    }

    /// Validate against a captured final inode, not a pathname reopened after
    /// the extent snapshot. This names one member, never a WAL prefix.
    fn member_batch_from_file(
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
            || address.len as usize <= crate::distributed::codec::HEADER_LEN
            || address.offset % self.config().fragment_bytes + u64::from(address.len)
                > self.config().fragment_bytes
        {
            return Err(invalid());
        }
        let bytes = self
            .read_bytes(file, address.offset, address.len as usize)
            .map_err(|_| invalid())?;
        let shape = self.shape.load();
        let batch = CompleteBatch::decode(
            shape.as_ref(),
            &log_stream(self.config()),
            bytes,
            BatchLimits::UNBOUNDED,
        )
        .map_err(|_| invalid())?;
        validate_batch(self.config(), &batch).map_err(|_| invalid())?;
        let receipt = receipt_for(
            self.config(),
            &batch,
            WalPosition::new(address.offset, address.len),
        );
        // A batch this handle did not publish bounds the read by its own end.
        let group_end = group_end(&self.state.lock(), receipt).unwrap_or(end);
        Ok(MemberBatch {
            batch,
            receipt,
            group_end,
        })
    }

    pub fn read_batch(&self, appended: AppendedBatch) -> Result<CompleteBatch, StorageError> {
        let member = self.load_member(appended.address)?;
        if member.receipt != appended {
            return Err(StorageError::Invalid("unknown or foreign address"));
        }
        if self.live_stream && member.group_end > self.readable_frontier() {
            return Err(StorageError::NeedsPersistence);
        }
        Ok(member.batch)
    }

    /// A scalar reference from already-validated batch membership.
    pub fn record_reference(
        &self,
        appended: AppendedBatch,
        operation_index: u32,
    ) -> Result<ValueRecordReference, StorageError> {
        let reference = self
            .load_member(appended.address)?
            .reference(operation_index)?;
        if reference.batch_id != appended.id || reference.batch_version != appended.version {
            return Err(StorageError::Invalid("unknown or foreign address"));
        }
        Ok(reference)
    }

    /// End of the WAL prefix a reader may use: the appended frontier.
    pub(super) fn readable_frontier(&self) -> u64 {
        let durable = self.durable_frontier.load(Ordering::Acquire);
        self.frontier
            .get()
            .map_or(durable, |frontier| durable.max(frontier.appended()))
    }

    fn leased_address(state: &State, address: PhysicalValueAddress) -> bool {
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
        false
    }

    fn validate_record_authority(
        &self,
        reference: &ValueRecordReference,
        member: &MemberBatch,
    ) -> Result<(), StorageError> {
        member.validate_reference(reference)?;
        if member.group_end > self.readable_frontier() {
            // A caller may already have written a pre-leased frame while close
            // of the old extent is pending. Its checked WAL member is readable
            // without adoption, but never without a durable frontier.
            if !Self::leased_address(&self.state.lock(), reference.batch_address) {
                return Err(StorageError::NeedsPersistence);
            }
        }
        Ok(())
    }

    fn load_durable_record_authority(
        &self,
        reference: &ValueRecordReference,
    ) -> Result<MemberBatch, StorageError> {
        let member = self.load_member(reference.batch_address)?;
        self.validate_record_authority(reference, &member)?;
        Ok(member)
    }

    /// Read one independently verified record of a batch decoded from the WAL.
    pub fn read_record(&self, reference: &ValueRecordReference) -> Result<Mutation, StorageError> {
        let shape = self.shape.load();
        Ok(CompleteBatch::decode_record(
            shape.as_ref(),
            reference,
            self.read_record_encoded_with_policy(reference, WalMemberReadPolicy::Mapped)?,
        )?)
    }

    pub(crate) fn validate_durable_record_reference(
        &self,
        reference: &ValueRecordReference,
    ) -> Result<(), StorageError> {
        self.load_durable_record_authority(reference)?;
        Ok(())
    }

    pub(crate) fn read_record_encoded_with_policy(
        &self,
        reference: &ValueRecordReference,
        policy: WalMemberReadPolicy,
    ) -> Result<minibytes::Bytes, StorageError> {
        self.load_durable_record_authority(reference)?;
        let _admission = self.read_admission()?;
        let policy = if self.live_stream && policy == WalMemberReadPolicy::Mapped {
            WalMemberReadPolicy::Positional
        } else {
            policy
        };
        let address = reference.batch_address;
        let start = reference.descriptor.offset as usize;
        let end = start
            .checked_add(reference.descriptor.len as usize)
            .ok_or(StorageError::Invalid("record bounds overflow"))?;
        let (_, bytes) = self
            .wal
            .read_record_payload_range(
                WalPosition::new(address.offset, address.len),
                start..end,
                policy,
            )
            .map_err(StorageError::Wal)?;
        bytes.ok_or(StorageError::Invalid("authoritative record disappeared"))
    }

    /// Record read plan for tests of the owner serving boundary. The returned
    /// plan owns the native file.
    pub(crate) fn plan_record_read(
        self: &Arc<Self>,
        reference: &ValueRecordReference,
    ) -> Result<RecordReadPlan, StorageError> {
        let member = self.load_durable_record_authority(reference)?;
        let _admission = self.read_admission()?;
        self.plan_reference_read(reference, &member)
    }

    fn plan_reference_read(
        self: &Arc<Self>,
        reference: &ValueRecordReference,
        authority: &MemberBatch,
    ) -> Result<RecordReadPlan, StorageError> {
        self.validate_record_authority(reference, authority)?;
        let address = reference.batch_address;
        let start = reference.descriptor.offset as usize;
        let end = start
            .checked_add(reference.descriptor.len as usize)
            .ok_or(StorageError::Invalid("record bounds overflow"))?;
        let member = self
            .wal
            .plan_record_payload_range(WalPosition::new(address.offset, address.len), start..end)
            .map_err(StorageError::Wal)?
            .ok_or(StorageError::Invalid("authoritative record disappeared"))?;
        Ok(RecordReadPlan {
            member,
            _log: self.clone(),
        })
    }

    /// Resolve a record reference to an owner-pinned file range: the reference
    /// is checked before it is reduced to the member address
    /// [`Self::resolve_live_member`] serves.
    pub(crate) fn resolve_live_record(
        self: &Arc<Self>,
        reference: &ValueRecordReference,
    ) -> Result<LiveRecordLease, StorageError> {
        if self.live_stream {
            let captured = {
                let state = self.state.lock();
                self.check_cold_read_state(&state, reference.batch_address)?;
                Self::record_extent(&state, reference.batch_address)
                    .map(|open| Arc::clone(&open.allocation.file))
            };
            if let Some(file) = captured {
                self.member_batch_from_file(reference.batch_address, &file)?
                    .validate_reference(reference)?;
                let address = member_address_of_reference(reference)?;
                if let Some(lease) = self.resolve_leased_member(address)? {
                    return Ok(lease);
                }
            }
        }
        let member = self.load_durable_record_authority(reference)?;
        let _admission = self.read_admission()?;
        let plan = self.plan_reference_read(reference, &member)?;
        self.live_lease(plan, reference.batch_address.offset)
    }

    /// [`Self::lease_batch_span`] for a batch decoded on its own.
    pub(crate) fn resolve_live_batch(
        self: &Arc<Self>,
        receipt: AppendedBatch,
    ) -> Result<LiveRecordLease, StorageError> {
        let member = self.load_member(receipt.address)?;
        if member.receipt != receipt {
            return Err(StorageError::Invalid("foreign batch receipt"));
        }
        self.lease_batch_span(receipt, member.group_end)
    }

    /// Lease the whole span of a batch. The caller decoded it from the WAL, so
    /// `receipt` names that batch and `group_end` is the end of its frame.
    pub(crate) fn lease_batch_span(
        self: &Arc<Self>,
        receipt: AppendedBatch,
        group_end: u64,
    ) -> Result<LiveRecordLease, StorageError> {
        if group_end > self.readable_frontier() {
            return Err(StorageError::NeedsPersistence);
        }
        let _admission = self.read_admission()?;
        let position = WalPosition::new(receipt.address.offset, receipt.address.len);
        let member = self
            .wal
            .plan_record_payload_range(position, 0..position.frame_len())
            .map_err(StorageError::Wal)?
            .ok_or(StorageError::Invalid("authoritative batch disappeared"))?;
        let plan = RecordReadPlan {
            member,
            _log: self.clone(),
        };
        self.live_lease(plan, receipt.address.offset)
    }

    /// Decode one complete, CRC-checked group at an exact WAL frame boundary.
    pub fn decode_group_at(&self, offset: u64) -> Result<DecodedGroup, StorageError> {
        let file = self.open_replay_file(offset)?;
        self.decode_group_from_file(&file, offset)
    }

    /// Replay whole groups from a caller-named cursor, which the scan proves to
    /// be a group boundary.
    pub fn replay_page(
        &self,
        from: u64,
        limit: usize,
        max_bytes: usize,
        require_end: u64,
    ) -> Result<ReplayPage, StorageError> {
        let (end, retired, live, strict_end) = self.sealed_replay_bounds(require_end)?;
        self.replay_groups(
            ReplayStart {
                at: from,
                end,
                proof: StartProof::Walk,
                live,
            },
            end,
            retired.as_deref(),
            (!live).then_some(strict_end),
            limit,
            max_bytes,
        )
    }

    /// Retire whole files of this older sealed stream; the owner binds the
    /// inode it observes.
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

    /// Retire without a target manager: decision, unlink, directory sync and
    /// cleanup clear in one call. The node inventory instead calls the steps
    /// and finishes target tombstones between the directory sync and the clear.
    pub fn retire_proved_files(
        &self,
        proofs: &[RetireProof],
        witness: Option<&RetirementWitness>,
    ) -> Result<RetirementOutcome, StorageError> {
        let (outcome, done) = if self.state.lock().sealed {
            if witness.is_some() {
                return Err(StorageError::Invalid(
                    "older sealed stream retirement takes no watermark witness",
                ));
            }
            let outcome = self.retire_sealed_stream_files(proofs)?;
            // Completed: every pending entry was unlinked and its directory synced.
            let done = if outcome == RetirementOutcome::Completed {
                self.pending_file_retirements()
            } else {
                Vec::new()
            };
            (outcome, done)
        } else {
            let witness = witness.ok_or(StorageError::Invalid(
                "active stream retirement requires the value watermark witness",
            ))?;
            let outcome = self.authorize_file_retirement(proofs, witness)?;
            (outcome, self.finish_file_retirement()?)
        };
        self.clear_retirement_cleanup(&done)?;
        Ok(outcome)
    }

    pub(crate) fn retire_sealed_stream_files(
        &self,
        proofs: &[RetireProof],
    ) -> Result<RetirementOutcome, StorageError> {
        if proofs.is_empty() {
            return Ok(RetirementOutcome::Completed);
        }
        let Some(reservation) = self.reserve_sealed_retirement(proofs)? else {
            return Ok(RetirementOutcome::Busy);
        };
        self.finish_sealed_retirement(reservation)
    }

    /// Durable seal and pending sets.
    pub(crate) fn file_retirement_state(&self) -> (Vec<FileSeal>, Vec<PendingRetirement>) {
        let root = self.state.lock().wal_root.clone();
        root.map_or_else(Default::default, |root| {
            (root.sealed_files.clone(), root.cleanup_pending.clone())
        })
    }
}
