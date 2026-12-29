//! [`Store`] on TideHunter's public `Db`: the distributed engine, or the
//! single-node engine in the same process.

use std::path::Path;
use std::sync::Arc;
use tidehunter::config::Config;
use tidehunter::distributed::remote_db::RemoteDatabaseConfig;
use tidehunter::distributed::sui::Db;
use tidehunter::key_shape::KeySpace;
use tidehunter::metrics::Metrics;
use tidehunter::minibytes::Bytes;

use crate::connector::{Key, Store};
use crate::{key_shape, profile};

/// Limits of one atomic batch of the opened database.
#[derive(Clone, Copy, Debug)]
pub struct BatchLimit {
    pub bytes: usize,
    pub operations: usize,
}

pub struct EngineStore {
    db: Arc<Db>,
    keys: KeySpace,
}

fn text(error: impl std::fmt::Debug) -> String {
    format!("{error:?}")
}

impl EngineStore {
    /// The distributed engine: `directory` holds the coordinator's authority,
    /// `config` is its YAML configuration.
    pub fn open_remote(directory: &Path, config: &Path) -> Result<(Self, BatchLimit), String> {
        let bytes = std::fs::read(config)
            .map_err(|error| format!("remote_config {}: {error}", config.display()))?;
        let config: RemoteDatabaseConfig = serde_yaml::from_slice(&bytes)
            .map_err(|error| format!("remote_config {}: {error}", config.display()))?;
        let limit = BatchLimit {
            bytes: config.storage.batch_limits.max_encoded_bytes,
            operations: config.storage.batch_limits.max_operations as usize,
        };
        let db = Db::open_remote(directory, key_shape(), config).map_err(text)?;
        let keys = db.ks("root");
        Ok((Self { db, keys }, limit))
    }

    /// The single-node engine in `directory`, with its default settings.
    pub fn open_native(directory: &Path) -> Result<(Self, BatchLimit), String> {
        std::fs::create_dir_all(directory)
            .map_err(|error| format!("native_path {}: {error}", directory.display()))?;
        let metrics = Metrics::new_in_enabled(&prometheus::Registry::new(), false);
        let db = Db::open_native(directory, key_shape(), Arc::new(Config::default()), metrics)
            .map_err(text)?;
        let keys = db.ks("root");
        let limit = BatchLimit {
            bytes: profile::MAX_BATCH_BYTES,
            operations: profile::MAX_BATCH_OPERATIONS as usize,
        };
        Ok((Self { db, keys }, limit))
    }
}

impl Store for EngineStore {
    fn put(&self, entries: Vec<(Key, Bytes)>) -> Result<(), String> {
        let mut batch = self.db.write_batch();
        for (key, value) in entries {
            batch.write(self.keys, key.to_vec(), value);
        }
        batch.commit().map_err(text)
    }

    fn delete(&self, keys: &[Key]) -> Result<(), String> {
        let mut batch = self.db.write_batch();
        for key in keys {
            batch.delete(self.keys, key.to_vec());
        }
        batch.commit().map_err(text)
    }

    fn get(&self, keys: &[Key]) -> Vec<Result<Option<Bytes>, String>> {
        self.db
            .multi_get(self.keys, keys)
            .into_iter()
            .map(|value| value.map_err(text))
            .collect()
    }

    fn exists(&self, keys: &[Key]) -> Vec<Result<bool, String>> {
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.to_vec()).collect();
        self.db
            .multi_exists(self.keys, &keys)
            .into_iter()
            .map(|found| found.map_err(text))
            .collect()
    }

    fn reclaim(&self) -> Result<(), String> {
        self.db.start_relocation().map_err(text)
    }

    fn close(self) -> Result<(), String> {
        self.db
            .wait_for_background_threads_to_finish()
            .map_err(text)
    }
}
