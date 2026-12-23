//! Bridge from an authoritative durable batch to native index publication.
//!
//! Publication inserts one entry per mutation into the coordinator's native
//! `LargeTable` at a version-carrying [`VersionPosition`], in batch order, so a
//! complete application batch becomes visible together and no value byte is
//! copied into a second storage engine. The position orders by
//! `(batch, operation_index)` and addresses the member frame in its owner's
//! value WAL, which the remote read path fetches.
//!
//! The Exact-index bridge that this design replaced is deleted.
//!
//! Call inside the enclosing engine's ordered publication critical section. Any
//! failure after durable authority requires recovery, even when the index
//! transaction drops every staged entry; it cannot abort that durable batch.

use super::codec::{CodecError, CompleteBatch, Mutation};
use super::hybrid::location::LocationTable;
use super::hybrid::position::VersionPosition;
use super::hybrid::table::{HybridTable, PublishedMutation};
use super::storage::{DurableBatch, LocalDbError};
use super::types::{BatchVersion, PhysicalValueAddress, RecordDescriptor};
use smallvec::SmallVec;
use std::convert::Infallible;
use std::fmt;

/// Publish one complete batch into the coordinator's native index: insert
/// every member at its version-carrying position, or apply a `DropCells`
/// range at this version. One call per batch, so no reader observes a
/// partially inserted batch. The per-member payload CRCs were computed at
/// encode time, so this path does no O(value) work under the lock.
///
/// The batch is one this process validated and encoded; untrusted bytes must
/// pass `CompleteBatch::decode` first.
pub(crate) fn publish(
    batch: &CompleteBatch,
    durable: DurableBatch,
    table: &HybridTable,
) -> Result<(), NativePublicationError<LocalDbError>> {
    let receipt = durable.appended();
    // The receipt must name this batch and this version: anything else is a
    // substitution.
    let version = batch.version();
    if receipt.id() != batch.id()
        || receipt.version() != version
        || receipt.digest() != batch.digest()
    {
        return Err(NativePublicationError::ReceiptMismatch);
    }
    // Every flush and promotion cut is at most the applied prefix, so a
    // version at or above it is above everything its cells have flushed or
    // promoted. The prefix cannot pass this version before this publication
    // returns. Recovery replays in version order and does not come here.
    debug_assert!(
        version >= table.cuts().applied(),
        "published version {version:?} is below the applied prefix {:?}",
        table.cuts().applied(),
    );
    if let Some((keyspace, first, last)) = batch.drop_cells() {
        return table
            .drop_cells(keyspace, first.clone(), last.clone(), version)
            .map_err(NativePublicationError::Install);
    }
    if batch.is_relocated() {
        // A copy is never indexed at its own version: that would override a
        // later write of the key with the stale value (native replay skips
        // relocated records the same way). Its bytes still count toward the
        // snapshot cadence, as native counts them in its WAL position.
        return table
            .insert_published(&[], u64::from(receipt.address().len))
            .map_err(NativePublicationError::Install);
    }
    // Filled in place: returning the inline rows would copy them twice.
    let mut members = SmallVec::new();
    published_members(
        &mut members,
        batch,
        version,
        receipt.address(),
        table.locations(),
    )?;
    table
        .insert_published(&members, u64::from(receipt.address().len))
        .map_err(NativePublicationError::Install)
}

/// The index rows one complete batch inserts, in batch order. Every position
/// is derived from the trusted durable receipt: the member frame the read path
/// fetches (`batch offset + batch CRC header + descriptor offset`) and the
/// CRC-32 of its payload computed at encode time, which a reader verifies
/// without the `BatchId` that the member's identity checksum needs.
fn published_members<'a, E>(
    members: &mut SmallVec<[PublishedMutation<'a>; 16]>,
    batch: &'a CompleteBatch,
    version: BatchVersion,
    address: PhysicalValueAddress,
    locations: &LocationTable,
) -> Result<(), NativePublicationError<E>> {
    let location_id = locations
        .location_id(address.partition, address.segment_generation)
        .ok_or_else(|| {
            NativePublicationError::Position(LocalDbError::new(format!(
                "published batch names stream ({}, {}) not in the location table",
                address.partition, address.segment_generation
            )))
        })?;
    members.reserve(batch.mutations().len());
    for (index, mutation) in batch.mutations().iter().enumerate() {
        let reference = batch
            .record_reference(address, index)
            .map_err(NativePublicationError::Codec)?;
        let descriptor = reference.descriptor;
        let payload_crc = member_payload_crc(batch, &descriptor)?;
        let key = mutation
            .point_key()
            .ok_or(NativePublicationError::InvalidRouting)?;
        members.push(PublishedMutation {
            keyspace: mutation.keyspace(),
            key: key.as_ref(),
            kind: descriptor.kind,
            position: VersionPosition::member(
                version,
                location_id,
                address,
                descriptor.operation_index,
                descriptor,
                payload_crc,
            )
            .map_err(NativePublicationError::Position)?,
            value: match mutation {
                Mutation::Put { value, .. } => Some(value),
                Mutation::Delete { .. } | Mutation::DropCells { .. } => None,
            },
        });
    }
    Ok(())
}

/// The index positions the members of `batch` take when it is stored at
/// `address`: the version-carrying member frames a reader fetches. A relocation
/// pass uses them to re-point an entry at the copy it wrote.
///
/// # Errors
/// A codec error when `address` does not describe `batch`.
pub(crate) fn member_positions(
    batch: &CompleteBatch,
    address: PhysicalValueAddress,
) -> Result<Vec<(PhysicalValueAddress, u32)>, NativePublicationError> {
    let mut positions = Vec::with_capacity(batch.mutations().len());
    for index in 0..batch.mutations().len() {
        let descriptor = batch
            .record_reference(address, index)
            .map_err(NativePublicationError::Codec)?
            .descriptor;
        let crc = member_payload_crc(batch, &descriptor)?;
        let member_address =
            crate::distributed::types::OwnerPosition::member_address(address, descriptor)
                .ok_or(NativePublicationError::InvalidRouting)?;
        positions.push((member_address, crc));
    }
    Ok(positions)
}

/// CRC-32 over one member's native entry bytes, after its member header.
fn member_payload_crc<E>(
    batch: &CompleteBatch,
    descriptor: &RecordDescriptor,
) -> Result<u32, NativePublicationError<E>> {
    // A batch built in this process already hashed the entry.
    if let Some(crc) = batch.member_crc(descriptor.operation_index) {
        return Ok(crc);
    }
    // `[len u32][identity checksum u32]`, codec member header.
    const MEMBER_HEADER_LEN: usize = 4 + 4;
    let start = descriptor.offset as usize + MEMBER_HEADER_LEN;
    let end = descriptor.offset as usize + descriptor.len as usize;
    let payload = batch
        .encoded()
        .get(start..end)
        .ok_or(NativePublicationError::InvalidRouting)?;
    let mut crc = crc32fast::Hasher::new();
    crc.update(payload);
    Ok(crc.finalize())
}

#[derive(Debug)]
pub enum NativePublicationError<E = Infallible> {
    Codec(CodecError),
    ReceiptMismatch,
    InvalidRouting,
    Position(LocalDbError),
    Install(E),
}

impl<E: fmt::Display> fmt::Display for NativePublicationError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Codec(error) => write!(f, "native publication batch validation: {error}"),
            Self::ReceiptMismatch => f.write_str("durable receipt does not match complete batch"),
            Self::InvalidRouting => f.write_str("mutation cannot use the native cell routing"),
            Self::Position(error) => write!(f, "invalid index position: {error}"),
            Self::Install(error) => write!(f, "native index installation failed: {error}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for NativePublicationError<E> {}

#[cfg(test)]
mod tests;
