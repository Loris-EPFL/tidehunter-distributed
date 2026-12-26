//! A store that only keeps the values in memory: what a run against it costs is
//! the client's own time per call. For measuring the client, never a store.

use std::{
    collections::HashMap,
    sync::{PoisonError, RwLock},
};

use tidehunter::minibytes::Bytes;

use crate::backend::{BackendInfo, BackendResult, BatchAtomicity, KvBackend};

const SHARDS: usize = 256;

pub struct NullBackend {
    shards: Vec<RwLock<HashMap<Bytes, Bytes>>>,
}

impl Default for NullBackend {
    fn default() -> Self {
        Self {
            shards: (0..SHARDS).map(|_| RwLock::default()).collect(),
        }
    }
}

impl NullBackend {
    fn shard(&self, key: &[u8]) -> &RwLock<HashMap<Bytes, Bytes>> {
        &self.shards[usize::from(key.first().copied().unwrap_or(0)) % SHARDS]
    }

    fn read(&self, key: &[u8]) -> Option<Bytes> {
        self.shard(key)
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned()
    }

    fn write(&self, key: Bytes, value: Bytes) {
        self.shard(&key)
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, value);
    }
}

impl KvBackend for NullBackend {
    fn info(&self) -> BackendInfo {
        BackendInfo {
            name: "null".into(),
            server_version: "none".into(),
            client_version: "none".into(),
            acknowledgement: "none: the value is kept in the client".into(),
            consistency: "one process".into(),
            replication_factor: 1,
            measurement_boundary: "a lookup in the client".into(),
            get_many_strategy: "one lookup per key".into(),
            batch_atomicity: BatchAtomicity::Independent,
            topology: serde_json::json!({}),
            configuration: serde_json::json!({}),
        }
    }

    async fn get(&self, key: &[u8]) -> BackendResult<Option<Bytes>> {
        Ok(self.read(key))
    }

    async fn put(&self, key: Bytes, value: Bytes) -> BackendResult<()> {
        self.write(key, value);
        Ok(())
    }

    async fn delete(&self, key: Bytes) -> BackendResult<()> {
        self.shard(&key)
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&key);
        Ok(())
    }

    async fn get_many(&self, keys: &[Bytes]) -> BackendResult<Vec<Option<Bytes>>> {
        Ok(keys.iter().map(|key| self.read(key)).collect())
    }

    async fn put_batch(&self, entries: &[(Bytes, Bytes)]) -> BackendResult<()> {
        for (key, value) in entries {
            self.write(key.clone(), value.clone());
        }
        Ok(())
    }
}
