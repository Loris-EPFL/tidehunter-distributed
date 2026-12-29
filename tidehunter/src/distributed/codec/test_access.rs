//! Constructors and decoders that only tests use: a relocated batch, a batch
//! from untrusted bytes, and single members by their references.

use super::*;

impl CompleteBatch {
    /// Fallible, bounded parser for arbitrary disk/network backing, of the log
    /// `stream` names. Detaches before integrity validation: a read-only mmap
    /// can still be modified by another file writer. Mutations share the
    /// resulting verified owned buffer. Use `decode_owned` to transfer a
    /// network Vec without that boundary copy.
    pub(crate) fn decode(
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
    pub(crate) fn decode_owned(
        shape: &KeyShape,
        stream: &Stream,
        encoded: Vec<u8>,
        limits: BatchLimits,
    ) -> Result<Self, CodecError> {
        check_encoded_len(encoded.len(), limits)?;
        let encoded = encoded.into_boxed_slice().into();
        Self::decode_canonical(Some(shape), stream, encoded, limits, RecordCrcs::Verify)
    }

    /// Verify one member using trusted metadata established by append/replay.
    ///
    /// Storage must first match the complete reference against its authoritative
    /// descriptor. The returned key/value share `encoded_member`; this path never
    /// reads, hashes or copies sibling values. It does not establish authority.
    pub(crate) fn decode_record(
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
    pub(crate) fn decode_records(
        shape: &KeyShape,
        records: &[(ValueRecordReference, Bytes)],
    ) -> Result<Vec<Mutation>, CodecError> {
        let mut mutations = Vec::with_capacity(records.len());
        for (reference, bytes) in records {
            mutations.push(decode_record_mutation(shape, reference, bytes)?);
        }
        Ok(mutations)
    }
}

impl CompleteBatch {
    /// Encodes `mutations` (all `Put`) as a relocated-copy batch. Same
    /// validation and limits as [`CompleteBatch::new`].
    ///
    /// # Errors
    /// Any `new` error, or `InvalidMutation` for a non-`Put` member.
    pub(crate) fn new_relocated(
        shape: &KeyShape,
        database: [u8; 16],
        version: BatchVersion,
        mutations: Vec<Mutation>,
        limits: BatchLimits,
    ) -> Result<Self, CodecError> {
        Self::validated_relocated(shape, &mutations, limits)?.encode(database, version)
    }

    /// The batch of `version` in the log of `database`. Its id is derived from
    /// both, as [`BatchId::of_version`] names it.
    pub(crate) fn new(
        shape: &KeyShape,
        database: [u8; 16],
        version: BatchVersion,
        mutations: Vec<Mutation>,
        limits: BatchLimits,
    ) -> Result<Self, CodecError> {
        Self::validated_mutations(shape, &mutations, limits)?.encode(database, version)
    }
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
