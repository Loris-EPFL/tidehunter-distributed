//! The WAL root of one log: its format, and the check of a stored one.

use super::*;
use bincode::Options;

/// Same path for every root format; `WalRoot.format` selects the grammar.
pub(in crate::distributed::storage) const ROOT: &str = "partition-wal-root-v1";
/// Format 3 roots cover log frames; format 2 covered persistence groups.
const ROOT_FORMAT: u32 = 3;
/// Read bound of the WAL root: `MAX_ROOT_ENTRIES` seals of 49 bytes and as
/// many retired ranges of 16 bytes, with room to spare.
const MAX_ROOT_BYTES: u64 = 2 * 1024 * 1024;
// A seal, a retired range and a pending retirement per entry, and a header.
const _: () =
    assert!((49 + 16 + 33) * retired_files::MAX_ROOT_ENTRIES as u64 + 4096 <= MAX_ROOT_BYTES);
/// Format 2: fixed-width bincode plus a trailing little-endian CRC32. Format 1
/// (one offset per retired file) is refused: deployments use fresh databases.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(in crate::distributed::storage) struct WalRoot {
    format: u32,
    database: [u8; 16],
    partition: u32,
    epoch: u64,
    pub(in crate::distributed::storage) generation: u64,
    pub(in crate::distributed::storage) scan_from: u64,
    pub(in crate::distributed::storage) synced_end: u64,
    pub(in crate::distributed::storage) retired: RetiredFiles,
    /// Sorted by start; never retired.
    pub(in crate::distributed::storage) sealed_files: Vec<FileSeal>,
    /// Sorted by start; every entry is retired.
    pub(in crate::distributed::storage) cleanup_pending: Vec<PendingRetirement>,
}

impl WalRoot {
    pub(in crate::distributed::storage) fn new(config: &PartitionConfig) -> Self {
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

    pub(in crate::distributed::storage) fn encode(&self) -> Result<Vec<u8>, StorageError> {
        let mut bytes = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .serialize(self)
            .map_err(|_| StorageError::Invalid("WAL root serialization failed"))?;
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
        Ok(bytes)
    }

    pub(in crate::distributed::storage) fn install(&self, path: &Path) -> Result<(), StorageError> {
        install_metadata(path, ROOT, &self.encode()?)?;
        Ok(())
    }

    /// First file start at or above which no file is sealed or retired. Seals
    /// are installed in ascending file order, so every unretired file below
    /// this bound is sealed.
    pub(in crate::distributed::storage) fn seal_cursor(&self) -> u64 {
        self.sealed_files
            .last()
            .map_or(0, |seal| seal.end)
            .max(self.retired.end())
    }

    pub(in crate::distributed::storage) fn open(
        path: &Path,
        config: &PartitionConfig,
    ) -> Result<Self, StorageError> {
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
                "unsupported WAL root format: this release reads log frames (format 3) and does not migrate older logs",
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
