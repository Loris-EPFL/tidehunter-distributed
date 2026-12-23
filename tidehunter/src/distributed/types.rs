//! Distinct identity, authorization, ordering and location domains.
//!
//! Native `WalPosition` offsets are not comparable across partitions.

use serde::{Deserialize, Serialize};

/// The identity of a batch in its database, as its header carries it. The
/// coordinator derives it from the batch version ([`BatchId::of_version`]).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct BatchId {
    pub database: [u8; 16],
    pub operation: [u8; 16],
}

/// Current fenced writer authority. This is not the original mutation version.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RequestAuthority {
    pub epoch: u64,
}

/// Original logical order within one database; unrelated databases are unordered.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct BatchVersion {
    pub epoch: u64,
    pub sequence: u64,
}

impl BatchId {
    /// The id of the batch at `version`: the 16 header bytes are its epoch and
    /// sequence. A version names one batch, so no two batches of a database
    /// share an id.
    pub fn of_version(database: [u8; 16], version: BatchVersion) -> Self {
        let mut operation = [0; 16];
        operation[..8].copy_from_slice(&version.epoch.to_le_bytes());
        operation[8..].copy_from_slice(&version.sequence.to_le_bytes());
        Self {
            database,
            operation,
        }
    }
}

/// Logical last-write order, including repeated keys in the same batch.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct MutationVersion {
    pub batch: BatchVersion,
    pub operation_index: u32,
}

/// Full-address position used by owner-side relocation scan DTOs. The owner
/// has no location table, so it carries `(partition, generation)` directly;
/// the coordinator translates it to a [`VersionPosition`] at the boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OwnerPosition {
    pub batch: BatchVersion,
    pub operation_index: u32,
    pub payload_crc: u32,
    pub address: PhysicalValueAddress,
}

impl OwnerPosition {
    /// The member frame address inside a batch at `batch_address`: the batch
    /// offset plus the native CRC header plus the descriptor offset, with the
    /// descriptor length. `None` on overflow. Shared by the owner scan DTO,
    /// publication and replay so the three cannot drift.
    pub fn member_address(
        batch_address: PhysicalValueAddress,
        descriptor: RecordDescriptor,
    ) -> Option<PhysicalValueAddress> {
        let offset = batch_address
            .offset
            .checked_add(crate::crc::CrcFrame::CRC_HEADER_LENGTH as u64)?
            .checked_add(u64::from(descriptor.offset))?;
        Some(PhysicalValueAddress {
            partition: batch_address.partition,
            segment_generation: batch_address.segment_generation,
            offset,
            len: descriptor.len,
        })
    }
}

/// Location of a complete batch frame, never a user mutation version.
///
/// `offset` is relative to the named segment generation; `len` includes the
/// native CRC frame header. Reusing storage requires a new generation.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct PhysicalValueAddress {
    pub partition: u32,
    pub segment_generation: u64,
    pub offset: u64,
    pub len: u32,
}

/// IEEE CRC-32 of the complete canonical authority record, excluding this field,
/// in the first four bytes (big endian); the other bytes are zero. It detects
/// accidental corruption of the whole batch. Identity comes from the batch id,
/// version and address that every comparison of this value also checks. It
/// authenticates neither a caller nor its current fencing authority.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct PayloadDigest(pub [u8; 32]);

/// IEEE CRC-32 over a canonical batch-member identity and its native entry.
/// This detects accidental corruption; it is not authentication.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct MemberChecksum(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub enum RecordKind {
    Put,
    Delete,
}

/// Bounded metadata derived from a fully validated complete batch.
///
/// `offset` and `len` address the member (native length, checksum and entry)
/// inside the batch payload, excluding its outer native CRC header. `value_offset`
/// is relative to that member. A delete has a zero-length value at the member end.
/// The checksum binds identity, original logical version, operation index, bounds
/// and native entry bytes. It is an integrity check, not authentication.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct RecordDescriptor {
    pub operation_index: u32,
    pub offset: u32,
    pub len: u32,
    pub keyspace: u8,
    pub kind: RecordKind,
    pub key_len: u32,
    pub value_offset: u32,
    pub value_len: u32,
    pub checksum: MemberChecksum,
}

/// A scalar-read reference backed by a complete authoritative batch.
///
/// Accepting self-consistent bytes alone cannot prove batch membership. Storage
/// must compare this reference to metadata retained from validated append/replay
/// before serving it, including address generation and complete-batch digest.
/// Possessing a reference does not prove durability, publication or a GC lease.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct ValueRecordReference {
    pub batch_id: BatchId,
    pub batch_version: BatchVersion,
    pub batch_digest: PayloadDigest,
    pub batch_address: PhysicalValueAddress,
    pub descriptor: RecordDescriptor,
}

impl ValueRecordReference {
    pub fn mutation_version(self) -> MutationVersion {
        MutationVersion {
            batch: self.batch_version,
            operation_index: self.descriptor.operation_index,
        }
    }
}
