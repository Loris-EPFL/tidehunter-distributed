//! The static inventory of a database epoch and the configuration of one log.

use super::*;

/// Full static inventory for one database epoch, copied durably to every node.
/// The caller must hold the unique database authority; this is not a consensus
/// service. A batch may be on any partition of the inventory.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StaticInventory {
    pub database: [u8; 16],
    pub epoch: u64,
    pub segment_generation: u64,
    pub partitions: Vec<u32>,
}

impl StaticInventory {
    pub fn validate(&self) -> Result<(), StorageError> {
        if self.partitions.is_empty()
            || self.partitions.len() > 1024
            || self.partitions.windows(2).any(|p| p[0] >= p[1])
        {
            return Err(StorageError::Invalid(
                "inventory must contain 1..=1024 sorted unique partitions",
            ));
        }
        Ok(())
    }
}

/// Original engine defaults (`Config::default()` in `config.rs`).
pub const NATIVE_FRAGMENT_BYTES: u64 = 128 * 1024 * 1024;
pub(super) const NATIVE_MAX_MAPS: usize = 16;
pub(super) const RESEARCH_MAX_MAPS: usize = 3;

/// Explicit limits for this experimental log, separate from native Db limits.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PartitionConfig {
    pub inventory: StaticInventory,
    pub partition: u32,
    pub batch_limits: BatchLimits,
    pub group_limits: GroupLimits,
    pub fragment_bytes: u64,
    pub wal_file_bytes: u64,
    /// Batches of one WAL frame (also capped at 1024).
    pub max_batches: usize,
    /// Limit of one frame's batches and record descriptors, by the fixed charges
    /// of [`check_frame_capacity`]. Nothing of this
    /// size is allocated: the owner retains no descriptors.
    pub max_reference_metadata_bytes: usize,
}

impl PartitionConfig {
    pub(crate) fn validate(&self) -> Result<(), StorageError> {
        self.inventory.validate()?;
        self.batch_limits.validate()?;
        self.group_limits.validate()?;
        // Each refusal names the setting to change: a too small fragment or
        // group limit must not surface at the first large write.
        let refuse = |reason| Err(StorageError::Invalid(reason));
        if !self.inventory.partitions.contains(&self.partition) {
            return refuse("invalid partition capacity or WAL layout: partition not in inventory");
        }
        if self.group_limits.max_encoded_bytes
            < CompleteGroup::encoded_member_len(self.batch_limits.max_encoded_bytes)?
        {
            return refuse(
                "invalid partition capacity or WAL layout: group_limits.max_encoded_bytes cannot \
                 hold one batch of batch_limits.max_encoded_bytes",
            );
        }
        if self.fragment_bytes < self.group_limits.max_encoded_bytes as u64 + 8 {
            return refuse(
                "invalid partition capacity or WAL layout: fragment_bytes is below \
                 group_limits.max_encoded_bytes plus the frame header",
            );
        }
        if self.fragment_bytes > u32::MAX as u64 || !self.fragment_bytes.is_multiple_of(8) {
            return refuse(
                "invalid partition capacity or WAL layout: fragment_bytes must be a multiple of \
                 8 below 4 GiB",
            );
        }
        if self.wal_file_bytes == 0 || !self.wal_file_bytes.is_multiple_of(self.fragment_bytes) {
            return refuse(
                "invalid partition capacity or WAL layout: wal_file_bytes must be a non-zero \
                 multiple of fragment_bytes",
            );
        }
        if self.max_batches == 0 || self.max_batches > 1_000_000 {
            return refuse(
                "invalid partition capacity or WAL layout: max_batches outside 1..=1000000",
            );
        }
        // Refuse a limit no frame can satisfy before filesystem effects.
        check_frame_capacity(self.max_batches, self.max_reference_metadata_bytes, 0, 0)?;
        Ok(())
    }

    pub(super) fn layout(&self) -> WalLayout {
        WalLayout {
            frag_size: self.fragment_bytes,
            wal_file_size: self.wal_file_bytes,
            max_maps: if self.fragment_bytes == NATIVE_FRAGMENT_BYTES {
                NATIVE_MAX_MAPS
            } else {
                RESEARCH_MAX_MAPS
            },
            direct_io: false,
            random_maps: false,
            label: "wal".to_string(),
            kind: WalKind::Replay,
        }
    }
}

