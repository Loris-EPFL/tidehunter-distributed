//! Complete authority record using native `WalEntry` record/tombstone encoding.
//!
//! Tidehunter's atomic-batch write flow requires all-or-none replay; unlike native BatchStart's
//! following frames, this experimental path wraps the whole batch in one native
//! CRC frame. The October 6 design §7.1 requires semantic validation *before*
//! that frame can exist. CORFU's multi-object entry motivates the authority
//! boundary, but does not supply Tidehunter's index or relocation semantics.
//!
//! A batch is encoded as the log frame carries it (`super::frame`): its
//! 12-byte header, then each native member as the native WAL record, its length
//! and the CRC-32 of its entry, which is the CRC the index keeps. The frame
//! around the batches establishes completeness at append and replay; point
//! reads use trusted membership metadata and verify only the selected member.
//! This keeps the paper's direct index-to-Value-WAL read path (§3) without
//! reading sibling values or creating another permanent value representation.
//!
//! A `DropCells` batch is a singleton with one native `DropCells` entry (tag 6,
//! see `drop_cells`). It has no value and no record descriptor.

mod drop_cells;
mod relocated;
mod replay;

pub use super::frame::Stream;
use super::frame::{self, Kind, RecordHeader};
pub(crate) use super::types::{
    BatchId, BatchVersion, MutationVersion, PhysicalValueAddress, RecordDescriptor, RecordKind,
    ValueRecordReference,
};
use crate::cell::CellId;
use crate::crc::IntoBytesFixed;
use crate::db::{MAX_KEY_LEN, WalEntry};
use crate::key_shape::{KeyIndexing, KeyShape, KeySpace};
use bytes::{BufMut, BytesMut};
use minibytes::Bytes;
pub use replay::ReplayBatch;
use smallvec::SmallVec;
use std::fmt;

pub(crate) const HEADER_LEN: usize = frame::BATCH_HEADER_LEN;
pub(crate) const MEMBER_HEADER_LEN: usize = frame::RECORD_HEADER_LEN;
const MIN_MEMBER_LEN: usize = MEMBER_HEADER_LEN + 2;
const NATIVE_FRAME_MAX_EXCLUSIVE: usize = 1 << 30;
const NATIVE_BATCH_MAX_EXCLUSIVE: u32 = 1_000_000;
/// Explicit admission bounds for the experimental record API only.
/// Native `Db` and its accepted batch sizes are unaffected.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BatchLimits {
    pub max_operations: u32,
    /// Complete encoded batch bytes, excluding the frame around it.
    pub max_encoded_bytes: usize,
}

impl BatchLimits {
    /// Only the format's own bounds: a reader of the log takes every batch a
    /// writer could have stored, whatever limits it runs with now.
    pub(crate) const UNBOUNDED: Self = Self {
        max_operations: NATIVE_BATCH_MAX_EXCLUSIVE - 1,
        max_encoded_bytes: NATIVE_FRAME_MAX_EXCLUSIVE - 1,
    };

    pub fn validate(self) -> Result<(), CodecError> {
        if self.max_operations == 0
            || self.max_operations >= NATIVE_BATCH_MAX_EXCLUSIVE
            || self.max_encoded_bytes < HEADER_LEN + MIN_MEMBER_LEN
            || self.max_encoded_bytes >= NATIVE_FRAME_MAX_EXCLUSIVE
        {
            return Err(CodecError::InvalidLimits);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Mutation {
    Put {
        keyspace: KeySpace,
        key: Bytes,
        value: Bytes,
    },
    Delete {
        keyspace: KeySpace,
        key: Bytes,
    },
    /// Clear every key of the inclusive reduced-cell range at this version.
    /// Valid only as the sole member of a batch; it has no key or value.
    DropCells {
        keyspace: KeySpace,
        first_cell: CellId,
        last_cell: CellId,
    },
}

impl Mutation {
    pub fn keyspace(&self) -> KeySpace {
        match self {
            Self::Put { keyspace, .. }
            | Self::Delete { keyspace, .. }
            | Self::DropCells { keyspace, .. } => *keyspace,
        }
    }

    /// The key of a point member; `None` for `DropCells`.
    pub fn point_key(&self) -> Option<&Bytes> {
        match self {
            Self::Put { key, .. } | Self::Delete { key, .. } => Some(key),
            Self::DropCells { .. } => None,
        }
    }

    /// Length of [`Self::native_entry`], without cloning the key and value.
    pub(crate) fn native_len(&self) -> usize {
        match self {
            Self::Put { key, value, .. } => WalEntry::record_len(key, value),
            Self::Delete { key, .. } => WalEntry::remove_len(key),
            Self::DropCells { .. } => self.native_entry().len(),
        }
    }

    /// Writes [`Self::native_entry`], without cloning the key and value.
    fn write_native(&self, buf: &mut BytesMut) {
        match self {
            Self::Put {
                keyspace,
                key,
                value,
            } => WalEntry::write_record(buf, *keyspace, key, value, false),
            Self::Delete { keyspace, key } => WalEntry::write_remove(buf, *keyspace, key),
            Self::DropCells { .. } => self.native_entry().write_into_bytes(buf),
        }
    }

    fn native_entry(&self) -> WalEntry {
        match self {
            Self::Put {
                keyspace,
                key,
                value,
            } => WalEntry::Record(*keyspace, key.clone(), value.clone(), false),
            Self::Delete { keyspace, key } => WalEntry::Remove(*keyspace, key.clone()),
            Self::DropCells {
                keyspace,
                first_cell,
                last_cell,
            } => WalEntry::DropCells(*keyspace, first_cell.clone(), last_cell.clone()),
        }
    }
}

/// Framing of the one `DropCells` member: offset and length inside the
/// payload. Not a value record reference.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RangeMemberDescriptor {
    pub offset: u32,
    pub len: u32,
}

/// Point batches carry one record descriptor per member; a `DropCells`
/// batch carries one member and zero record descriptors.
#[derive(Clone, Debug)]
enum BatchDescriptors {
    Points(Descriptors),
    DropCells(
        // The validated framing of the one member. Readers need only the
        // decoded cells; the codec tests check the framing.
        #[cfg_attr(
            not(test),
            expect(dead_code, reason = "member framing is checked by codec tests only")
        )]
        RangeMemberDescriptor,
    ),
}

/// The point members of an encoded batch, as slices of `encoded`: construction
/// already checked the descriptors, so rebasing needs no parsing.
fn canonical_mutations(encoded: &Bytes, descriptors: &[RecordDescriptor]) -> PointMutations {
    descriptors
        .iter()
        .map(|descriptor| {
            let value_start = descriptor.offset as usize + descriptor.value_offset as usize;
            let key_start = value_start - descriptor.key_len as usize;
            let key = encoded.slice(key_start..value_start);
            let keyspace = KeySpace(descriptor.keyspace);
            match descriptor.kind {
                RecordKind::Put => Mutation::Put {
                    keyspace,
                    key,
                    value: encoded.slice(value_start..value_start + descriptor.value_len as usize),
                },
                RecordKind::Delete => Mutation::Delete { keyspace, key },
            }
        })
        .collect()
}

/// A validated, immutable canonical record. Construction does not append or
/// establish authority: storage must still authenticate, fence and admit it.
#[derive(Clone, Debug)]
pub struct CompleteBatch {
    id: BatchId,
    version: BatchVersion,
    kind: Kind,
    /// Point members slice `encoded`: no constructor retains caller buffers.
    mutations: PointMutations,
    descriptors: BatchDescriptors,
    /// The batch header and its records.
    encoded: Bytes,
    /// Length and CRC-32 of each member's entry, as its record header carries
    /// them.
    headers: RecordHeaders,
}

type RecordHeaders = SmallVec<[RecordHeader; 4]>;
/// Inline for a single put.
type PointMutations = SmallVec<[Mutation; 1]>;
type Descriptors = SmallVec<[RecordDescriptor; 1]>;

// Conservative charge for minibytes' separately allocated Arc<Vec<u8>> owner.
pub(crate) const ROUTING_HASH_OWNER_BYTES: usize = 64;

/// An immutable borrowed window member, already validated against its shape and
/// limits. Private fields prevent swapping input after preflight.
pub(crate) struct ValidatedMutations<'a> {
    mutations: &'a [Mutation],
    encoded_len: usize,
    routing_heap_bound: usize,
    /// `Kind::Point`, or `Kind::Relocated` for a batch of relocated copies.
    kind: Kind,
}

impl<'a> ValidatedMutations<'a> {
    pub(crate) fn mutations(&self) -> &'a [Mutation] {
        self.mutations
    }

    pub(crate) fn encoded_len(&self) -> usize {
        self.encoded_len
    }
    pub(crate) fn routing_heap_bound(&self) -> usize {
        self.routing_heap_bound
    }

    /// The batch of `version` in the log of `database`.
    pub(crate) fn encode(
        &self,
        database: [u8; 16],
        version: BatchVersion,
    ) -> Result<CompleteBatch, CodecError> {
        CompleteBatch::encode_validated(
            database,
            version,
            self.mutations,
            self.encoded_len,
            self.kind,
        )
    }
}

impl CompleteBatch {
    /// Revalidates an immutable, already integrity-checked batch against another
    /// storage schema and admission policy without hashing its values again.
    /// This is crate-private: disk/network bytes must still pass `decode` first.
    pub(crate) fn validate_for(
        &self,
        shape: &KeyShape,
        limits: BatchLimits,
    ) -> Result<(), CodecError> {
        limits.validate()?;
        check_count(self.mutations.len(), limits)?;
        check_drop_cells_singleton(&self.mutations)?;
        if self.encoded.len() > limits.max_encoded_bytes {
            return Err(CodecError::TooLarge);
        }
        for mutation in &self.mutations {
            validate_mutation(shape, mutation)?;
        }
        Ok(())
    }

    // The validated borrowed token below keeps input immutable through encoding.
    /// Validate and size caller-owned mutations without allocating or hashing.
    /// Used to reserve bounded parallel preparation before workers build records.
    pub(crate) fn encoded_len_for_mutations(
        shape: &KeyShape,
        mutations: &[Mutation],
        limits: BatchLimits,
    ) -> Result<usize, CodecError> {
        Ok(Self::validated_mutations(shape, mutations, limits)?.encoded_len())
    }

    pub(crate) fn validated_mutations<'a>(
        shape: &KeyShape,
        mutations: &'a [Mutation],
        limits: BatchLimits,
    ) -> Result<ValidatedMutations<'a>, CodecError> {
        limits.validate()?;
        check_count(mutations.len(), limits)?;
        check_drop_cells_singleton(mutations)?;
        let mut size = HEADER_LEN;
        let mut routing_heap_bound = 0usize;
        // One walk validates encoding and bounds retained routing allocations.
        // Cell prefixes fit inline through 16 reduced bytes. Hash keys also
        // own a separate byte buffer and Arc<Vec<u8>>, even for empty inputs.
        for mutation in mutations {
            validate_mutation(shape, mutation)?;
            size = size
                .checked_add(MEMBER_HEADER_LEN)
                .and_then(|n| n.checked_add(mutation.native_len()))
                .filter(|size| *size <= limits.max_encoded_bytes)
                .ok_or(CodecError::TooLarge)?;
            let key = match mutation {
                Mutation::Put { key, .. } | Mutation::Delete { key, .. } => key,
                Mutation::DropCells {
                    first_cell,
                    last_cell,
                    ..
                } => {
                    // The slot copy and the routing copy of each spilled prefix.
                    routing_heap_bound = drop_cells::spilled_bytes(first_cell, last_cell)
                        .checked_mul(2)
                        .and_then(|bytes| routing_heap_bound.checked_add(bytes))
                        .ok_or(CodecError::TooLarge)?;
                    continue;
                }
            };
            let descriptor = shape.ks(mutation.keyspace());
            let indexing = descriptor.key_indexing();
            let reduced_len = indexing.index_key_size().unwrap_or(key.len());
            if reduced_len > 16 {
                routing_heap_bound = reduced_len
                    .checked_mul(2)
                    .and_then(|bytes| routing_heap_bound.checked_add(bytes))
                    .ok_or(CodecError::TooLarge)?;
            }
            if matches!(indexing, KeyIndexing::Hash) {
                routing_heap_bound = routing_heap_bound
                    .checked_add(reduced_len)
                    .and_then(|bytes| bytes.checked_add(ROUTING_HASH_OWNER_BYTES))
                    .ok_or(CodecError::TooLarge)?;
            }
        }
        Ok(ValidatedMutations {
            mutations,
            encoded_len: size,
            routing_heap_bound,
            kind: Kind::Point,
        })
    }

    /// The batch of `version` in the log of `database`. Its id is derived from
    /// both, as [`BatchId::of_version`] names it.
    pub fn new(
        shape: &KeyShape,
        database: [u8; 16],
        version: BatchVersion,
        mutations: Vec<Mutation>,
        limits: BatchLimits,
    ) -> Result<Self, CodecError> {
        let size = Self::encoded_len_for_mutations(shape, &mutations, limits)?;
        Self::encode_validated(database, version, &mutations, size, Kind::Point)
    }

    fn encode_validated(
        database: [u8; 16],
        version: BatchVersion,
        mutations: &[Mutation],
        size: usize,
        kind: Kind,
    ) -> Result<Self, CodecError> {
        let id = BatchId::of_version(database, version);
        let range = matches!(mutations, [Mutation::DropCells { .. }]);
        let kind = if range { Kind::DropCells } else { kind };
        let count = u32::try_from(mutations.len()).map_err(|_| CodecError::TooLarge)?;
        let mut encoded = BytesMut::with_capacity(size);
        encoded.put_slice(&frame::batch_header(version.sequence, kind, count));
        let mut headers = RecordHeaders::with_capacity(mutations.len());
        let mut descriptors = Descriptors::with_capacity(if range { 0 } else { mutations.len() });
        for (operation_index, mutation) in mutations.iter().enumerate() {
            let offset = encoded.len();
            // Each entry is hashed here once. The record header, the frame CRC
            // and the relocation copy check reuse that value.
            headers.push(frame::push_record_with(
                &mut encoded,
                mutation.native_len(),
                |records| mutation.write_native(records),
            )?);
            if !range {
                descriptors.push(
                    describe_mutation(operation_index as u32, offset, mutation)
                        .ok_or(CodecError::DropCellsNotSingleton)?,
                );
            }
        }
        let encoded: Bytes = encoded.freeze().into();
        let (mutations, descriptors) = if range {
            let len = encoded.len() - HEADER_LEN;
            (
                // A DropCells member owns its cell identities.
                mutations.iter().cloned().collect(),
                BatchDescriptors::DropCells(range_member(len)?),
            )
        } else {
            (
                canonical_mutations(&encoded, &descriptors),
                BatchDescriptors::Points(descriptors),
            )
        };
        Ok(Self {
            id,
            version,
            kind,
            mutations,
            descriptors,
            encoded,
            headers,
        })
    }

    /// CRC-32 of the native entry of the member `descriptor` names, which a
    /// relocation compares with its source record. `None` if the batch has no
    /// such member.
    pub(crate) fn member_payload_crc(&self, descriptor: &RecordDescriptor) -> Option<u32> {
        self.headers
            .get(descriptor.operation_index as usize)
            .map(|header| header.crc)
    }

    /// The batch kind its header carries.
    pub(crate) fn kind(&self) -> Kind {
        self.kind
    }

    /// The record headers of the members, in order.
    pub(crate) fn headers(&self) -> &[RecordHeader] {
        &self.headers
    }

    /// Fallible, bounded parser for arbitrary disk/network backing, of the log
    /// `stream` names. Detaches before integrity validation: a read-only mmap
    /// can still be modified by another file writer. Mutations share the
    /// resulting verified owned buffer. Use `decode_owned` to transfer a
    /// network Vec without that boundary copy.
    pub fn decode(
        shape: &KeyShape,
        stream: &Stream,
        encoded: Bytes,
        limits: BatchLimits,
    ) -> Result<Self, CodecError> {
        check_encoded_len(encoded.len(), limits)?;
        let owned = encoded.as_ref().to_vec().into_boxed_slice();
        Self::decode_canonical(
            Some(shape),
            stream,
            owned.into(),
            limits,
            RecordCrcs::Verify,
        )
    }

    /// Transfer an exclusively owned input buffer before parsing/hashing. Excess
    /// Vec capacity is released, so a short wire record cannot pin an oversized
    /// allocation. No second payload copy or cryptographic pass is required.
    pub fn decode_owned(
        shape: &KeyShape,
        stream: &Stream,
        encoded: Vec<u8>,
        limits: BatchLimits,
    ) -> Result<Self, CodecError> {
        check_encoded_len(encoded.len(), limits)?;
        let encoded = encoded.into_boxed_slice().into();
        Self::decode_canonical(Some(shape), stream, encoded, limits, RecordCrcs::Verify)
    }

    /// Decode a zero-copy window of an immutable frame that
    /// [`frame::accept`] accepted, which checked every record CRC. The caller
    /// keeps the owner alive; keys and values stay slices of it. No table
    /// schema and no configured limit applies: a reader that uses the keys
    /// checks them with [`Self::validate_for`].
    pub(crate) fn from_accepted(stream: &Stream, encoded: Bytes) -> Result<Self, CodecError> {
        let limits = BatchLimits::UNBOUNDED;
        check_encoded_len(encoded.len(), limits)?;
        Self::decode_canonical(None, stream, encoded, limits, RecordCrcs::Accepted)
    }

    // Only owned immutable payloads enter this parser. It does not call the
    // native trusted-local parser, whose unchecked input can panic.
    fn decode_canonical(
        shape: Option<&KeyShape>,
        stream: &Stream,
        encoded: Bytes,
        limits: BatchLimits,
        crcs: RecordCrcs,
    ) -> Result<Self, CodecError> {
        limits.validate()?;
        if encoded.len() > limits.max_encoded_bytes {
            return Err(CodecError::TooLarge);
        }
        if encoded.len() < HEADER_LEN {
            return Err(CodecError::Truncated);
        }
        let (sequence, kind, count) =
            frame::parse_batch_header(&encoded).ok_or(CodecError::InvalidFormat)?;
        let version = BatchVersion {
            epoch: stream.epoch,
            sequence,
        };
        let id = BatchId::of_version(stream.database, version);
        let count = count as usize;
        check_count(count, limits)?;
        // Every member needs bounds, checksum and at least a native tag/keyspace.
        // Check this before allocating a count-sized vector supplied by a peer.
        if count > (encoded.len() - HEADER_LEN) / MIN_MEMBER_LEN {
            return Err(CodecError::Truncated);
        }
        let mut cursor = Cursor::new(&encoded);
        cursor.take(HEADER_LEN)?;
        let mut mutations = PointMutations::with_capacity(count);
        let mut descriptors = Descriptors::with_capacity(count);
        let mut headers = RecordHeaders::with_capacity(count);
        for operation_index in 0..count {
            let offset = cursor.position;
            let len = cursor.u32()?;
            let crc = cursor.u32()?;
            let start = cursor.position;
            let entry = cursor.take(len as usize)?;
            if crcs == RecordCrcs::Verify && crc32fast::hash(entry) != crc {
                return Err(CodecError::ChecksumMismatch);
            }
            headers.push(RecordHeader { len, crc });
            // A range batch accepts only tag 6; a point batch only puts and
            // deletes.
            let mutation = if kind == Kind::DropCells {
                drop_cells::parse_native(entry)?
            } else {
                parse_native(&encoded.slice(start..start + len as usize))?
            };
            if let Some(shape) = shape {
                validate_mutation(shape, &mutation)?;
            }
            if kind == Kind::DropCells {
                mutations.push(mutation);
                continue;
            }
            let descriptor = describe_mutation(operation_index as u32, offset, &mutation)
                .ok_or(CodecError::InvalidMutation)?;
            mutations.push(mutation);
            descriptors.push(descriptor);
        }
        if cursor.position != encoded.len() {
            return Err(CodecError::TrailingBytes);
        }
        relocated::check_members(kind, &mutations)?;
        let descriptors = if kind == Kind::DropCells {
            BatchDescriptors::DropCells(range_member(encoded.len() - HEADER_LEN)?)
        } else {
            BatchDescriptors::Points(descriptors)
        };
        Ok(Self {
            id,
            version,
            kind,
            mutations,
            descriptors,
            encoded,
            headers,
        })
    }

    pub fn id(&self) -> BatchId {
        self.id
    }
    pub fn version(&self) -> BatchVersion {
        self.version
    }
    pub fn mutations(&self) -> &[Mutation] {
        &self.mutations
    }
    pub fn encoded(&self) -> &Bytes {
        &self.encoded
    }

    /// Point record descriptors; empty for a `DropCells` batch, which has one
    /// member but no value record.
    pub fn record_descriptors(&self) -> &[RecordDescriptor] {
        match &self.descriptors {
            BatchDescriptors::Points(descriptors) => descriptors,
            BatchDescriptors::DropCells(_) => &[],
        }
    }

    /// Framing of the `DropCells` member, for codec tests.
    #[cfg(test)]
    pub(crate) fn range_member(&self) -> Option<RangeMemberDescriptor> {
        match &self.descriptors {
            BatchDescriptors::DropCells(member) => Some(*member),
            BatchDescriptors::Points(_) => None,
        }
    }

    /// The validated cell range of a singleton `DropCells` batch.
    pub(crate) fn drop_cells(&self) -> Option<(KeySpace, &CellId, &CellId)> {
        match self.mutations.as_slice() {
            [
                Mutation::DropCells {
                    keyspace,
                    first_cell,
                    last_cell,
                },
            ] => Some((*keyspace, first_cell, last_cell)),
            _ => None,
        }
    }

    /// Create membership metadata only after the complete batch was validated.
    /// The caller must establish storage ownership/durability separately.
    pub fn record_reference(
        &self,
        address: PhysicalValueAddress,
        operation_index: usize,
    ) -> Result<ValueRecordReference, CodecError> {
        let BatchDescriptors::Points(descriptors) = &self.descriptors else {
            return Err(CodecError::DropCellsReference);
        };
        if address.len as usize != self.encoded.len() {
            return Err(CodecError::InvalidReference);
        }
        let descriptor = *descriptors
            .get(operation_index)
            .ok_or(CodecError::InvalidReference)?;
        let reference = ValueRecordReference {
            batch_id: self.id,
            batch_version: self.version,
            batch_address: address,
            descriptor,
        };
        validate_reference_bounds(&reference)?;
        Ok(reference)
    }

    /// Verify one member using trusted metadata established by append/replay.
    ///
    /// Storage must first match the complete reference against its authoritative
    /// descriptor. The returned key/value share `encoded_member`; this path never
    /// reads, hashes or copies sibling values. It does not establish authority.
    pub fn decode_record(
        shape: &KeyShape,
        reference: &ValueRecordReference,
        encoded_member: Bytes,
    ) -> Result<Mutation, CodecError> {
        decode_record_mutation(shape, reference, &encoded_member)
    }

    /// Verify each independently addressed member. Every member receives the
    /// same checks as `decode_record`; results retain order and duplicates.
    /// No partial result escapes on any failure.
    ///
    /// The caller must authenticate membership exactly as for `decode_record`.
    /// Verification borrows input buffers; decoded keys and values retain them.
    /// No sibling bytes are read or copied.
    pub fn decode_records(
        shape: &KeyShape,
        records: &[(ValueRecordReference, Bytes)],
    ) -> Result<Vec<Mutation>, CodecError> {
        let mut mutations = Vec::with_capacity(records.len());
        for (reference, bytes) in records {
            mutations.push(decode_record_mutation(shape, reference, bytes)?);
        }
        Ok(mutations)
    }

    pub fn mutation_version(&self, operation_index: usize) -> Option<MutationVersion> {
        (operation_index < self.mutations.len()).then_some(MutationVersion {
            batch: self.version,
            operation_index: operation_index as u32,
        })
    }
}

/// Whether a decode checks the record CRCs itself.
#[derive(Clone, Copy, Eq, PartialEq)]
enum RecordCrcs {
    Verify,
    /// The bytes are a window of an accepted frame, whose acceptance checked
    /// every record CRC.
    Accepted,
}

/// Framing of the one `DropCells` member, which follows the batch header.
fn range_member(len: usize) -> Result<RangeMemberDescriptor, CodecError> {
    Ok(RangeMemberDescriptor {
        offset: HEADER_LEN as u32,
        len: u32::try_from(len).map_err(|_| CodecError::TooLarge)?,
    })
}

/// `None` for `DropCells`, which has no record descriptor.
fn describe_mutation(
    operation_index: u32,
    offset: usize,
    mutation: &Mutation,
) -> Option<RecordDescriptor> {
    let (kind, key, value_len, native_header_len) = match mutation {
        Mutation::Put { key, value, .. } => (RecordKind::Put, key, value.len(), 4),
        Mutation::Delete { key, .. } => (RecordKind::Delete, key, 0, 2),
        Mutation::DropCells { .. } => return None,
    };
    // Callers validated total frame size (< 1 GiB) and the native key limit.
    let value_offset = MEMBER_HEADER_LEN + native_header_len + key.len();
    Some(RecordDescriptor {
        operation_index,
        offset: offset as u32,
        len: (value_offset + value_len) as u32,
        keyspace: mutation.keyspace().0,
        kind,
        key_len: key.len() as u32,
        value_offset: value_offset as u32,
        value_len: value_len as u32,
    })
}

/// Validate untrusted address arithmetic before any storage I/O or allocation.
/// Membership, generation and lifetime still require the owning storage node.
pub fn validate_reference_bounds(reference: &ValueRecordReference) -> Result<(), CodecError> {
    let descriptor = &reference.descriptor;
    let batch_len = reference.batch_address.len as usize;
    if !(HEADER_LEN + MIN_MEMBER_LEN..NATIVE_FRAME_MAX_EXCLUSIVE).contains(&batch_len)
        || descriptor.operation_index >= NATIVE_BATCH_MAX_EXCLUSIVE
        || descriptor.offset < HEADER_LEN as u32
        || descriptor.len < MIN_MEMBER_LEN as u32
        || descriptor.key_len as usize > MAX_KEY_LEN
        || (descriptor.offset as usize)
            .checked_add(descriptor.len as usize)
            .is_none_or(|end| end > batch_len)
        || reference
            .batch_address
            .offset
            .checked_add(batch_len as u64)
            .is_none()
    {
        return Err(CodecError::InvalidReference);
    }
    let native_header_len = match descriptor.kind {
        RecordKind::Put => 4,
        RecordKind::Delete => 2,
    };
    let expected_value_offset = (MEMBER_HEADER_LEN as u32)
        .checked_add(native_header_len)
        .and_then(|len| len.checked_add(descriptor.key_len));
    if expected_value_offset != Some(descriptor.value_offset)
        || descriptor.value_offset.checked_add(descriptor.value_len) != Some(descriptor.len)
        || (descriptor.kind == RecordKind::Delete && descriptor.value_len != 0)
    {
        return Err(CodecError::InvalidReference);
    }
    Ok(())
}

fn decode_native(shape: &KeyShape, encoded: &Bytes) -> Result<Mutation, CodecError> {
    let mutation = parse_native(encoded)?;
    validate_mutation(shape, &mutation)?;
    Ok(mutation)
}

/// The put or delete of a native entry, with no schema check.
fn parse_native(encoded: &Bytes) -> Result<Mutation, CodecError> {
    let mut native = Cursor::new(encoded);
    let tag = native.u8()?;
    let keyspace = KeySpace(native.u8()?);
    let mutation = match tag {
        1 => {
            let key_len = native.u16()? as usize;
            native.take(key_len)?;
            Mutation::Put {
                keyspace,
                key: encoded.slice(4..4 + key_len),
                value: encoded.slice(4 + key_len..),
            }
        }
        3 => Mutation::Delete {
            keyspace,
            key: encoded.slice(2..),
        },
        // No nested batches, relocations, control records or index entries.
        _ => return Err(CodecError::InvalidMutation),
    };
    Ok(mutation)
}

fn checked_record_native<'a>(
    reference: &ValueRecordReference,
    encoded_member: &'a [u8],
) -> Result<&'a [u8], CodecError> {
    validate_reference_bounds(reference)?;
    if encoded_member.len() != reference.descriptor.len as usize {
        return Err(CodecError::InvalidReference);
    }
    let mut cursor = Cursor::new(encoded_member);
    let native_len = cursor.u32()? as usize;
    let crc = cursor.u32()?;
    let native = cursor.take(native_len)?;
    if cursor.position != encoded_member.len() {
        return Err(CodecError::TrailingBytes);
    }
    if crc32fast::hash(native) != crc {
        return Err(CodecError::ChecksumMismatch);
    }
    Ok(native)
}

fn decode_record_mutation(
    shape: &KeyShape,
    reference: &ValueRecordReference,
    encoded_member: &Bytes,
) -> Result<Mutation, CodecError> {
    checked_record_native(reference, encoded_member)?;
    let descriptor = &reference.descriptor;
    let mutation = decode_native(shape, &encoded_member.slice(MEMBER_HEADER_LEN..))?;
    let expected = describe_mutation(
        descriptor.operation_index,
        descriptor.offset as usize,
        &mutation,
    )
    .ok_or(CodecError::DropCellsReference)?;
    if *descriptor != expected {
        return Err(CodecError::InvalidReference);
    }
    Ok(mutation)
}

fn check_count(count: usize, limits: BatchLimits) -> Result<(), CodecError> {
    if count == 0 || count > limits.max_operations as usize {
        Err(CodecError::InvalidOperationCount)
    } else {
        Ok(())
    }
}

fn check_encoded_len(len: usize, limits: BatchLimits) -> Result<(), CodecError> {
    limits.validate()?;
    if len > limits.max_encoded_bytes {
        Err(CodecError::TooLarge)
    } else if len < HEADER_LEN {
        Err(CodecError::Truncated)
    } else {
        Ok(())
    }
}

/// A `DropCells` member is valid only as the sole member of a batch.
fn check_drop_cells_singleton(mutations: &[Mutation]) -> Result<(), CodecError> {
    if mutations.len() > 1
        && mutations
            .iter()
            .any(|mutation| matches!(mutation, Mutation::DropCells { .. }))
    {
        return Err(CodecError::DropCellsNotSingleton);
    }
    Ok(())
}

fn validate_mutation(shape: &KeyShape, mutation: &Mutation) -> Result<(), CodecError> {
    let key = match mutation {
        Mutation::Put { key, .. } | Mutation::Delete { key, .. } => key,
        Mutation::DropCells {
            keyspace,
            first_cell,
            last_cell,
        } => return drop_cells::validate(shape, *keyspace, first_cell, last_cell),
    };
    let keyspace = mutation.keyspace();
    let Some(descriptor) = shape
        .iter_ks()
        .find(|descriptor| descriptor.id() == keyspace)
    else {
        return Err(CodecError::UnknownKeySpace(keyspace.0));
    };
    if descriptor.destroyed() {
        return Err(CodecError::DestroyedKeySpace(keyspace.0));
    }
    let len = key.len();
    let valid = len <= MAX_KEY_LEN
        && match descriptor.key_indexing() {
            KeyIndexing::Fixed(expected) | KeyIndexing::Reduction(expected, _) => len == *expected,
            KeyIndexing::Hash | KeyIndexing::VariableLength => true,
        };
    if !valid {
        return Err(CodecError::InvalidKeyLength {
            keyspace: keyspace.0,
            actual: len,
        });
    }
    // Native cell routing slices reduced keys for prefix cells. Validate this
    // before an authority frame can be emitted, rather than discovering an
    // unpublishable mutation after its WAL batch has become irrevocable.
    let reduced_len = match descriptor.key_indexing() {
        KeyIndexing::Reduction(_, range) => {
            if range.start > range.end || range.end > len {
                return Err(CodecError::InvalidRouting {
                    keyspace: keyspace.0,
                });
            }
            range.end - range.start
        }
        // Includes native HASH_SIZE through index_key_size, not the full key's
        // length: an empty original key can still have a valid hashed prefix.
        _ => descriptor.index_key_size().unwrap_or(len),
    };
    if let crate::key_shape::KeyType::Uniform(config) = descriptor.key_type() {
        // Native cell_id narrows this product to u32 before downscale_u32.
        // Reject zero, arithmetic overflow and narrowing overflow before any
        // complete authoritative frame can make the mutation irrevocable.
        let valid_cells = config
            .cells_per_mutex()
            .checked_mul(descriptor.num_mutexes())
            .and_then(|cells| u32::try_from(cells).ok())
            .is_some_and(|cells| cells != 0);
        if !valid_cells {
            return Err(CodecError::InvalidRouting {
                keyspace: keyspace.0,
            });
        }
    }
    if let crate::cell::CellId::Bytes(prefix) = descriptor.first_cell()
        && reduced_len < prefix.len()
    {
        return Err(CodecError::InvalidRouting {
            keyspace: keyspace.0,
        });
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CodecError {
    InvalidLimits,
    InvalidOperationCount,
    TooLarge,
    Truncated,
    InvalidFormat,
    InvalidMutation,
    InvalidReference,
    /// A member's entry does not match its CRC.
    ChecksumMismatch,
    TrailingBytes,
    UnknownKeySpace(u8),
    DestroyedKeySpace(u8),
    InvalidKeyLength {
        keyspace: u8,
        actual: usize,
    },
    InvalidRouting {
        keyspace: u8,
    },
    /// A `DropCells` member shares its batch with another member.
    DropCellsNotSingleton,
    /// Malformed, noncanonical or reversed `DropCells` cells for the shape.
    InvalidDropCells {
        keyspace: u8,
    },
    /// A value reference was requested for the `DropCells` member.
    DropCellsReference,
}

/// Only the frame writer's refusal of an entry reaches the codec.
impl From<frame::FrameError> for CodecError {
    fn from(error: frame::FrameError) -> Self {
        match error {
            frame::FrameError::TooLarge => Self::TooLarge,
            _ => Self::InvalidMutation,
        }
    }
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DropCellsNotSingleton => {
                f.write_str("DropCells must be the only member in a batch")
            }
            Self::InvalidDropCells { keyspace } => {
                write!(f, "invalid DropCells cell encoding for keyspace {keyspace}")
            }
            Self::DropCellsReference => f.write_str("DropCells does not have a value reference"),
            _ => write!(f, "invalid complete batch: {self:?}"),
        }
    }
}
impl std::error::Error for CodecError {}

struct Cursor<'a> {
    bytes: &'a [u8],
    position: usize,
}
impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }
    fn take(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        let end = self
            .position
            .checked_add(len)
            .ok_or(CodecError::Truncated)?;
        let result = self
            .bytes
            .get(self.position..end)
            .ok_or(CodecError::Truncated)?;
        self.position = end;
        Ok(result)
    }
    fn take_array<const N: usize>(&mut self) -> Result<[u8; N], CodecError> {
        // `take` returns exactly `N` bytes or errors, so the copy has matching
        // lengths and cannot panic.
        let mut array = [0; N];
        array.copy_from_slice(self.take(N)?);
        Ok(array)
    }
    fn u8(&mut self) -> Result<u8, CodecError> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, CodecError> {
        Ok(u16::from_be_bytes(self.take_array::<2>()?))
    }
    fn u32(&mut self) -> Result<u32, CodecError> {
        Ok(u32::from_be_bytes(self.take_array::<4>()?))
    }
    fn u64(&mut self) -> Result<u64, CodecError> {
        Ok(u64::from_be_bytes(self.take_array::<8>()?))
    }
}

#[cfg(test)]
mod tests;
