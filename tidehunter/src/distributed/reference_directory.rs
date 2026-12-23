//! The owner's directory of its recent batches and the per-frame limit.
//!
//! WAL replay is the only history: every published group moves straight into
//! the bounded window of [`History`]. Descriptors are never retained; a read by
//! receipt or record reference decodes its batch from the WAL frame.
use super::storage::history::History;
use super::storage::{AppendedBatch, PartitionConfig, StorageError};
#[cfg(test)]
use super::types::BatchId;
use super::types::{BatchVersion, RecordDescriptor};
use parking_lot::RwLock;
use std::sync::Arc;

const MAX_RESIDENT_BATCHES: usize = 1024;
// The terms of the per-frame limit. A coordinator splits its windows by the
// same formula, so the values stay until `max_reference_metadata_bytes` leaves
// the configuration: a looser owner or coordinator would let one side build a
// frame the other refuses.
const ROOT_CHARGE: usize = 29_032;
const BATCH_CHARGE: usize = 176;
const BASE_CHARGED_ENTRIES: usize = 64;
const MAX_CHARGED_ENTRIES: usize = 8192;
const BYTES_PER_CHARGED_ENTRY: usize = 64;
const HEADROOM_DIVISOR: usize = 16;

fn extra_fixed_bytes(metadata_limit: usize) -> usize {
    let headroom = metadata_limit.saturating_sub(ROOT_CHARGE) / HEADROOM_DIVISOR;
    (headroom / BYTES_PER_CHARGED_ENTRY).min(MAX_CHARGED_ENTRIES - BASE_CHARGED_ENTRIES)
        * BYTES_PER_CHARGED_ENTRY
}

pub(crate) struct ReferenceDirectory {
    partition: u32,
    generation: u64,
    window: RwLock<History>,
}
/// Sole append capability, held in the log's state.
pub(crate) struct ReferenceDirectoryWriter {
    directory: Arc<ReferenceDirectory>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DirectoryError {
    InvalidLimits,
    Capacity,
    InvalidMetadata,
}
impl std::fmt::Display for DirectoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "reference directory: {self:?}")
    }
}
impl std::error::Error for DirectoryError {}

impl ReferenceDirectory {
    /// The limit of one frame's batches and record descriptors. It allocates
    /// nothing and reads no state.
    pub(crate) fn check_fresh_total_capacity(
        max_batches: usize,
        max_metadata_bytes: usize,
        batches: usize,
        descriptors: usize,
    ) -> Result<(), DirectoryError> {
        if max_batches == 0 || max_batches > 1_000_000 || max_metadata_bytes < ROOT_CHARGE {
            return Err(DirectoryError::InvalidLimits);
        }
        let bytes = batches
            .checked_mul(BATCH_CHARGE)
            .and_then(|n| {
                descriptors
                    .checked_mul(size_of::<RecordDescriptor>())
                    .and_then(|d| n.checked_add(d))
            })
            .and_then(|n| n.checked_add(ROOT_CHARGE))
            .ok_or(DirectoryError::Capacity)?;
        if batches > max_batches.min(MAX_RESIDENT_BATCHES)
            || bytes
                .checked_add(extra_fixed_bytes(max_metadata_bytes))
                .is_none_or(|bytes| bytes > max_metadata_bytes)
        {
            return Err(DirectoryError::Capacity);
        }
        Ok(())
    }
    pub(crate) fn open(
        config: &PartitionConfig,
    ) -> Result<(Arc<Self>, ReferenceDirectoryWriter), StorageError> {
        Self::check_fresh_total_capacity(
            config.max_batches,
            config.max_reference_metadata_bytes,
            0,
            0,
        )?;
        let directory = Arc::new(Self {
            partition: config.partition,
            generation: config.inventory.segment_generation,
            window: RwLock::new(History::new()),
        });
        Ok((directory.clone(), ReferenceDirectoryWriter { directory }))
    }
    pub(crate) fn len(&self) -> usize {
        self.window.read().root().count
    }
    /// The batch of `version`, while it is in the window. Adoption and the
    /// recovery scan refuse a frame that repeats one.
    pub(crate) fn lookup_version(&self, version: BatchVersion) -> Option<AppendedBatch> {
        self.window
            .read()
            .version(version)
            .map(|record| record.receipt)
    }
    /// The newest batch of an operation id.
    #[cfg(test)]
    pub(crate) fn lookup_id(&self, id: BatchId) -> Option<AppendedBatch> {
        self.window.read().newest(id).map(|record| record.receipt)
    }
    /// End of the group frame of a batch, while it is in the window.
    pub(crate) fn group_end(&self, receipt: AppendedBatch) -> Option<u64> {
        self.window
            .read()
            .version(receipt.version())
            .filter(|record| record.receipt == receipt)
            .map(|record| record.group_end)
    }
    pub(crate) fn receipt_page(
        &self,
        start: usize,
        limit: usize,
    ) -> Result<Vec<AppendedBatch>, StorageError> {
        if limit == 0 || limit > 256 {
            return Err(StorageError::Invalid("receipt page limit must be 1..=256"));
        }
        let window = self.window.read();
        let total = window.root().count;
        if start < window.base() {
            return Err(StorageError::Invalid(
                "receipt ordinal outside the replay window",
            ));
        }
        if start > total {
            return Err(StorageError::Invalid(
                "receipt page starts beyond authority",
            ));
        }
        (start..start.saturating_add(limit).min(total))
            .map(|ordinal| window.at(ordinal).map(|record| record.receipt))
            .collect()
    }
}

impl ReferenceDirectoryWriter {
    pub(crate) fn receipt_group_end(&self, receipt: AppendedBatch) -> Result<u64, StorageError> {
        self.directory
            .group_end(receipt)
            .ok_or(StorageError::Invalid("receipt not from this log"))
    }
    /// Publishes one group in file order.
    pub(crate) fn publish_group(
        &mut self,
        receipts: &[AppendedBatch],
        group_end: u64,
    ) -> Result<(), StorageError> {
        let Some(first) = receipts.first() else {
            return Err(StorageError::Invalid("empty authority group"));
        };
        let database = first.id().database;
        let epoch = first.version().epoch;
        let mut window = self.directory.window.write();
        let mut previous_end = window.root().end;
        for receipt in receipts {
            let address = receipt.address();
            let end = address
                .offset
                .checked_add(u64::from(address.len))
                .ok_or(DirectoryError::InvalidMetadata)?;
            if address.partition != self.directory.partition
                || address.segment_generation != self.directory.generation
                || address.len <= 8
                || address.offset < previous_end
                || end > group_end
                || receipt.id().database != database
                || receipt.version().epoch != epoch
            {
                return Err(DirectoryError::InvalidMetadata.into());
            }
            previous_end = end;
        }
        window.append(receipts, group_end)
    }
}
