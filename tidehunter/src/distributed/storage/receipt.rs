//! What an append or adoption reports about one batch.

use super::*;

/// Append success is not a durable acknowledgement or index publication.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AppendedBatch {
    pub(super) id: BatchId,
    pub(super) version: BatchVersion,
    pub(super) address: PhysicalValueAddress,
}

impl AppendedBatch {
    pub fn id(self) -> BatchId {
        self.id
    }
    pub fn version(self) -> BatchVersion {
        self.version
    }
    pub fn address(self) -> PhysicalValueAddress {
        self.address
    }
}

/// Local disk durability only. This is not replica durability, an index commit,
/// a completed logical prefix, or survival of permanent loss of this node's SSD.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableBatch(pub(super) AppendedBatch);

impl DurableBatch {
    pub fn appended(self) -> AppendedBatch {
        self.0
    }

    /// Only the validated transport boundary may reconstruct this proof.
    /// It must first bind the reply to the requested database, version,
    /// registered partition/generation and physical bounds. Deserializing an
    /// arbitrary peer receipt is not evidence of persistence.
    pub(crate) fn from_validated_parts(
        id: BatchId,
        version: BatchVersion,
        address: PhysicalValueAddress,
    ) -> Self {
        Self(AppendedBatch {
            id,
            version,
            address,
        })
    }
}

pub(super) fn validate_batch(
    config: &PartitionConfig,
    batch: &CompleteBatch,
) -> Result<(), StorageError> {
    if batch.version().epoch != config.inventory.epoch {
        return Err(StorageError::Fenced);
    }
    if batch.id().database != config.inventory.database {
        return Err(StorageError::WrongDatabase);
    }
    Ok(())
}

pub(crate) fn member_position(
    group: WalPosition,
    member_offset: u32,
    batch: &CompleteBatch,
) -> WalPosition {
    // CompleteGroup has validated bounds and alignment; native allocation fits
    // the frame inside one fragment, so every batch shares that WAL file.
    WalPosition::new(
        group.offset() + u64::from(member_offset),
        batch.encoded().len() as u32,
    )
}

/// The log of `config`, which every frame CRC names.
pub(crate) fn log_stream(config: &PartitionConfig) -> Stream {
    Stream {
        database: config.inventory.database,
        partition: config.partition,
        epoch: config.inventory.epoch,
    }
}

pub(crate) fn receipt_for(
    config: &PartitionConfig,
    batch: &CompleteBatch,
    pos: WalPosition,
) -> AppendedBatch {
    AppendedBatch {
        id: batch.id(),
        version: batch.version(),
        address: PhysicalValueAddress {
            partition: config.partition,
            segment_generation: config.inventory.segment_generation,
            offset: pos.offset(),
            len: pos.frame_len_u32(),
        },
    }
}

