//! The sliver and metadata tables of one Walrus storage node on distributed
//! TideHunter. The node's bookkeeping tables stay on its own store.
//! `walrus-mainnet-v1.62.0.patch`, beside this crate, makes Walrus use it.
//!
//! The store keeps opaque bytes: the caller encodes values as it did before.
//! Every method blocks, so an async caller runs it on a blocking thread.
//!
//! Durability: a method that writes a value returns only after
//! [`sui::Db::flush`], so every earlier write is published and synced on its
//! owner. The caller may then name the value in its own store. Deletions do not
//! wait: a lost deletion leaves an unused value, never a wrong one, because a
//! key's value never changes.
//!
//! [`Store::open_native`] keeps the same tables in single-node TideHunter, for
//! comparison; its writes wait for the disk only if configured.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tidehunter::config::Config;
use tidehunter::db::{DbError, DbResult};
pub use tidehunter::distributed::remote_db::RemoteDatabaseConfig;
use tidehunter::distributed::sui;
use tidehunter::key_shape::{KeyShape, KeyShapeBuilder, KeySpace, KeyType};
use tidehunter::metrics::Metrics;
pub use tidehunter::minibytes::Bytes;

use crate::reclaim::Reclaim;

mod reclaim;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
#[cfg(test)]
mod tests;

/// What a node needs to open its store.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreConfig {
    /// The storage servers and the engine's settings. Its
    /// `index.relocation_max_reclaim_pct` is the share of each server's log that
    /// one relocation pass frees at most (default 5).
    pub database: RemoteDatabaseConfig,
    /// How often the store asks for a relocation pass while deleted values may
    /// still take space; 0 never.
    #[serde(default = "default_relocation_interval_secs")]
    pub relocation_interval_secs: u64,
}

fn default_relocation_interval_secs() -> u64 {
    60
}

/// Single-node TideHunter in place of the storage servers.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeStoreConfig {
    pub database: Config,
    #[serde(default = "default_relocation_interval_secs")]
    pub relocation_interval_secs: u64,
    /// Whether a write waits for the disk, as with the storage servers. By
    /// default it returns, as single-node TideHunter does, once it is in the
    /// page cache. The wait is the engine's benchmark barrier, which syncs the
    /// log files without grouping and writes many times the value: not for
    /// measurements.
    #[serde(default)]
    pub sync_every_write: bool,
}

impl From<RemoteDatabaseConfig> for StoreConfig {
    fn from(database: RemoteDatabaseConfig) -> Self {
        Self {
            database,
            relocation_interval_secs: default_relocation_interval_secs(),
        }
    }
}

/// Walrus blob identifier: a hash, so keys spread evenly.
pub type BlobId = [u8; 32];

/// A failed call of the store or of its test servers.
#[derive(Debug)]
pub struct Error(DbError);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The engine's error has no `Display`.
        write!(f, "{:?}", self.0)
    }
}

impl std::error::Error for Error {}

impl From<DbError> for Error {
    fn from(error: DbError) -> Self {
        Self(error)
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self(DbError::Io(error))
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Which of the two slivers of a pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Axis {
    Primary,
    Secondary,
}

/// One sliver: the blob, the shard that holds it and the axis.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SliverKey {
    pub shard: u16,
    pub axis: Axis,
    pub blob_id: BlobId,
}

const PRIMARY: &str = "primary_slivers";
const SECONDARY: &str = "secondary_slivers";
const METADATA: &str = "metadata";
/// Records that let a relocation pass work on a quiet node; see `reclaim`.
const TICKS: &str = "reclaim_ticks";

/// `shard (big endian) || blob id`. The shard comes first, so that one shard
/// is a contiguous key range that can be dropped as whole cells.
const SLIVER_KEY_LEN: usize = 2 + 32;
/// A cell of a sliver table: the shard and the first byte of the blob id.
const SLIVER_PREFIX_LEN: usize = 3;
const MUTEXES: usize = 1024;

/// Encoded bytes a batch needs beside its values: the upper bound used to split
/// a bulk write. Batch header, and per member a record header and the key.
const BATCH_SLACK: usize = 4096;
const MEMBER_SLACK: usize = 128;
/// Batch limits of a bulk write into single-node TideHunter.
const NATIVE_BATCH_BYTES: usize = 64 * 1024 * 1024;
const NATIVE_BATCH_OPERATIONS: usize = 4096;

fn sliver_key(shard: u16, blob_id: &BlobId) -> [u8; SLIVER_KEY_LEN] {
    let mut key = [0; SLIVER_KEY_LEN];
    key[..2].copy_from_slice(&shard.to_be_bytes());
    key[2..].copy_from_slice(blob_id);
    key
}

/// The first and the last key of a shard.
fn shard_range(shard: u16) -> ([u8; SLIVER_KEY_LEN], [u8; SLIVER_KEY_LEN]) {
    (
        sliver_key(shard, &[0; 32]),
        sliver_key(shard, &[u8::MAX; 32]),
    )
}

/// The keyspaces of the store. It is fixed: the number of shards does not
/// change it.
fn key_shape() -> KeyShape {
    let mut shape = KeyShapeBuilder::new();
    for name in [PRIMARY, SECONDARY] {
        shape.add_key_space(
            name,
            SLIVER_KEY_LEN,
            MUTEXES,
            KeyType::prefix_uniform(SLIVER_PREFIX_LEN, 0),
        );
    }
    shape.add_key_space(METADATA, 32, MUTEXES, KeyType::uniform(1));
    shape.add_key_space(TICKS, reclaim::TICK_KEY.len(), 1, KeyType::uniform(1));
    shape.build()
}

fn other_error(message: String) -> Error {
    std::io::Error::other(message).into()
}

/// Sliver and metadata tables of one storage node. One process holds it: the
/// database has one coordinator.
pub struct Store {
    /// Before `db`, so that its thread ends before the database closes.
    reclaim: Reclaim,
    db: Arc<sui::Db>,
    primary: KeySpace,
    secondary: KeySpace,
    metadata: KeySpace,
    max_batch_bytes: usize,
    max_batch_operations: usize,
    sync_every_write: bool,
}

/// The limits and settings of one of the two backends.
struct Settings {
    max_batch_bytes: usize,
    max_batch_operations: usize,
    relocation_interval_secs: u64,
    reclaim_percent: u8,
    sync_every_write: bool,
}

impl Store {
    /// Open the database whose coordinator directory is `path` against the
    /// storage servers of `config`.
    pub fn open(path: &Path, config: StoreConfig) -> Result<Self> {
        Self::open_with(path, config, sui::Db::open_remote)
    }

    /// [`Self::open`] against [`testing::LocalCluster`]: ordinary files instead
    /// of NVMe-oF targets.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn open_local_fixture(path: &Path, config: StoreConfig) -> Result<Self> {
        Self::open_with(path, config, |path, shape, config| {
            sui::Db::open_remote_with_local_live_fixture(path, shape, config, true)
        })
    }

    /// The same tables in single-node TideHunter below `path`.
    pub fn open_native(path: &Path, config: NativeStoreConfig) -> Result<Self> {
        let NativeStoreConfig {
            database,
            relocation_interval_secs,
            sync_every_write,
        } = config;
        std::fs::create_dir_all(path)?;
        let settings = Settings {
            max_batch_bytes: NATIVE_BATCH_BYTES,
            max_batch_operations: NATIVE_BATCH_OPERATIONS,
            relocation_interval_secs,
            reclaim_percent: database.relocation_max_reclaim_pct,
            sync_every_write,
        };
        let db = sui::Db::open_native(path, key_shape(), Arc::new(database), Metrics::new())?;
        Self::new(db, settings)
    }

    fn open_with(
        path: &Path,
        config: StoreConfig,
        open: impl FnOnce(&Path, KeyShape, RemoteDatabaseConfig) -> DbResult<Arc<sui::Db>>,
    ) -> Result<Self> {
        let StoreConfig {
            database,
            relocation_interval_secs,
        } = config;
        let settings = Settings {
            max_batch_bytes: database.storage.batch_limits.max_encoded_bytes,
            max_batch_operations: database.storage.batch_limits.max_operations as usize,
            relocation_interval_secs,
            reclaim_percent: database.index.relocation_max_reclaim_pct,
            sync_every_write: true,
        };
        Self::new(open(path, key_shape(), database)?, settings)
    }

    fn new(db: Arc<sui::Db>, settings: Settings) -> Result<Self> {
        let keyspace = |name: &str| {
            db.try_ks(name).ok_or_else(|| {
                other_error(format!("walrus store: the database has no keyspace {name}"))
            })
        };
        let (primary, secondary, metadata) = (
            keyspace(PRIMARY)?,
            keyspace(SECONDARY)?,
            keyspace(METADATA)?,
        );
        let reclaim = Reclaim::start(
            &db,
            keyspace(TICKS)?,
            Duration::from_secs(settings.relocation_interval_secs),
            settings.reclaim_percent,
        )?;
        Ok(Self {
            reclaim,
            db,
            primary,
            secondary,
            metadata,
            max_batch_bytes: settings.max_batch_bytes,
            max_batch_operations: settings.max_batch_operations,
            sync_every_write: settings.sync_every_write,
        })
    }

    /// Returns once the writes before it are where a returned write must be.
    fn written(&self) -> Result<()> {
        if self.sync_every_write {
            self.db.flush()?;
        }
        Ok(())
    }

    /// Stop the database's threads and release the coordinator directory.
    pub fn close(self) -> Result<()> {
        drop(self.reclaim);
        Ok(self.db.wait_for_background_threads_to_finish()?)
    }

    fn table(&self, axis: Axis) -> KeySpace {
        match axis {
            Axis::Primary => self.primary,
            Axis::Secondary => self.secondary,
        }
    }

    /// Store one sliver; durable when this returns.
    pub fn put_sliver(&self, key: SliverKey, value: Vec<u8>) -> Result<()> {
        self.db.insert(
            self.table(key.axis),
            sliver_key(key.shard, &key.blob_id).to_vec(),
            value,
        )?;
        self.written()
    }

    /// Store many slivers, durable when this returns. Not atomic: the writes
    /// are split into batches the database takes, and one wait covers them all.
    pub fn put_slivers(
        &self,
        slivers: impl IntoIterator<Item = (SliverKey, Vec<u8>)>,
    ) -> Result<()> {
        let mut batch = self.db.write_batch();
        let (mut bytes, mut operations, mut written) = (BATCH_SLACK, 0, false);
        for (key, value) in slivers {
            let member = value.len() + MEMBER_SLACK;
            if operations > 0
                && (bytes + member > self.max_batch_bytes
                    || operations == self.max_batch_operations)
            {
                std::mem::replace(&mut batch, self.db.write_batch()).commit()?;
                (bytes, operations) = (BATCH_SLACK, 0);
            }
            batch.write(
                self.table(key.axis),
                sliver_key(key.shard, &key.blob_id).to_vec(),
                value,
            );
            bytes += member;
            operations += 1;
            written = true;
        }
        if !written {
            return Ok(());
        }
        batch.commit()?;
        self.written()
    }

    pub fn sliver(&self, key: SliverKey) -> Result<Option<Bytes>> {
        Ok(self
            .db
            .get(self.table(key.axis), &sliver_key(key.shard, &key.blob_id))?)
    }

    /// The slivers of one shard and axis, in the order of `blob_ids`.
    pub fn slivers(
        &self,
        shard: u16,
        axis: Axis,
        blob_ids: &[BlobId],
    ) -> Result<Vec<Option<Bytes>>> {
        let keys: Vec<_> = blob_ids.iter().map(|id| sliver_key(shard, id)).collect();
        self.db
            .multi_get(self.table(axis), &keys)
            .into_iter()
            .map(|value| value.map_err(Error::from))
            .collect()
    }

    pub fn contains_sliver(&self, key: SliverKey) -> Result<bool> {
        Ok(self
            .db
            .exists(self.table(key.axis), &sliver_key(key.shard, &key.blob_id))?)
    }

    /// Whether every listed shard holds both slivers of the blob. It reads the
    /// index only, no value.
    pub fn contains_pairs_in_all(&self, blob_id: &BlobId, shards: &[u16]) -> Result<bool> {
        for &shard in shards {
            let key = sliver_key(shard, blob_id);
            if !(self.db.exists(self.primary, &key)? && self.db.exists(self.secondary, &key)?) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Store the metadata of one blob; durable when this returns.
    pub fn put_metadata(&self, blob_id: &BlobId, value: Vec<u8>) -> Result<()> {
        self.db.insert(self.metadata, blob_id.to_vec(), value)?;
        self.written()
    }

    pub fn metadata(&self, blob_id: &BlobId) -> Result<Option<Bytes>> {
        Ok(self.db.get(self.metadata, blob_id)?)
    }

    pub fn delete_metadata(&self, blob_id: &BlobId) -> Result<()> {
        self.db.remove(self.metadata, blob_id.to_vec())?;
        self.reclaim.deleted();
        Ok(())
    }

    /// Delete both slivers of a blob in one shard.
    pub fn delete_sliver_pair(&self, shard: u16, blob_id: &BlobId) -> Result<()> {
        let key = sliver_key(shard, blob_id);
        let mut batch = self.db.write_batch();
        batch.delete(self.primary, key.to_vec());
        batch.delete(self.secondary, key.to_vec());
        batch.commit()?;
        self.reclaim.deleted();
        Ok(())
    }

    /// Delete the metadata of one blob and its sliver pairs in `shards`, as one
    /// batch when they fit the database's batch limit.
    pub fn delete_blob(&self, blob_id: &BlobId, shards: &[u16]) -> Result<()> {
        let mut batch = self.db.write_batch();
        batch.delete(self.metadata, blob_id.to_vec());
        let mut operations = 1;
        for &shard in shards {
            let key = sliver_key(shard, blob_id);
            if operations + 2 > self.max_batch_operations {
                std::mem::replace(&mut batch, self.db.write_batch()).commit()?;
                operations = 0;
            }
            batch.delete(self.primary, key.to_vec());
            batch.delete(self.secondary, key.to_vec());
            operations += 2;
        }
        batch.commit()?;
        self.reclaim.deleted();
        Ok(())
    }

    /// Delete every sliver of a shard, durable when this returns. The caller
    /// must not write to the shard at the same time.
    pub fn drop_shard(&self, shard: u16) -> Result<()> {
        let (first, last) = shard_range(shard);
        for table in [self.primary, self.secondary] {
            self.db.drop_cells_in_range(table, &first, &last)?;
        }
        self.written()?;
        self.reclaim.deleted();
        Ok(())
    }

    /// Delete all metadata.
    pub fn clear_metadata(&self) -> Result<()> {
        self.db
            .drop_cells_in_range(self.metadata, &[0; 32], &[u8::MAX; 32])?;
        self.written()?;
        self.reclaim.deleted();
        Ok(())
    }

    /// Number of slivers of one shard and axis. It scans the shard.
    pub fn count_slivers(&self, shard: u16, axis: Axis) -> Result<usize> {
        let mut rows = self.db.iterator(self.table(axis));
        rows.set_lower_bound(shard_range(shard).0.to_vec());
        let mut count = 0;
        for row in rows {
            let (key, _) = row?;
            if key[..2] != shard.to_be_bytes() {
                break;
            }
            count += 1;
        }
        Ok(count)
    }
}
