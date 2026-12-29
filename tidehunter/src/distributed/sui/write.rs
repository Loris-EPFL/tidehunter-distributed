//! Single writes and write batches of either backend.

use super::*;

impl Db {
    /// Writes `value` under `key`, as native's `insert`. A remote database
    /// returns once every later read sees the write. Its durability is
    /// native's, not a sync per write; see [`Self::flush`].
    pub fn insert(
        self: &Arc<Self>,
        ks: KeySpace,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
    ) -> Result<()> {
        if let Backend::Native(db) = &self.backend {
            let _guard = self
                .durable_native
                .load(Ordering::Relaxed)
                .then(|| self.write_gate());
            db.insert(ks, key, value)?;
            return self.native_barrier();
        }
        self.commit_one(ks, key.into(), Some(value.into()))
    }
    /// Deletes `key`, with the guarantees of [`Self::insert`].
    pub fn remove(self: &Arc<Self>, ks: KeySpace, key: impl Into<Bytes>) -> Result<()> {
        if let Backend::Native(db) = &self.backend {
            let _guard = self
                .durable_native
                .load(Ordering::Relaxed)
                .then(|| self.write_gate());
            db.remove(ks, key)?;
            return self.native_barrier();
        }
        self.commit_one(ks, key.into(), None)
    }
    /// One remote put, or a delete without `value`: one record committed with
    /// the gate of a [`WriteBatch`], and no builder. The
    /// builder holds an `Arc<Db>`, so each write would change the count that
    /// all writers share. Its metrics are native's `insert` or `remove`.
    fn commit_one(&self, keyspace: KeySpace, key: Bytes, value: Option<Bytes>) -> Result<()> {
        let mutation = match value {
            Some(value) => Mutation::Put {
                keyspace,
                key,
                value,
            },
            None => Mutation::Delete { keyspace, key },
        };
        let delete = matches!(mutation, Mutation::Delete { .. });
        let bytes = record_frame_bytes(&mutation);
        let result = {
            let _timer = self
                .engine_ops
                .as_ref()
                .map(|metrics| metrics.single_timer(keyspace, delete));
            self.commit_window([mutation])
        };
        if result.is_ok()
            && let Some(metrics) = &self.engine_ops
        {
            metrics.record_single(keyspace, delete, bytes);
        }
        result
    }
    pub(super) fn native_barrier(&self) -> Result<()> {
        if self.durable_native.load(Ordering::Relaxed)
            && let Backend::Native(db) = &self.backend
        {
            db.persist_value_wal_for_benchmark()?;
        }
        Ok(())
    }
    /// Commit one [`WriteBatch`] with native's batch metrics.
    fn commit_remote(&self, mutations: Vec<Mutation>) -> Result<()> {
        if mutations.is_empty() {
            return self.validate_cached_read();
        }
        let _batch_timer = self
            .engine_ops
            .as_ref()
            .map(EngineOpMetrics::write_batch_timer);
        let _batch_times_timer = self
            .engine_ops
            .as_ref()
            .map(EngineOpMetrics::write_batch_times_timer);
        let tally = self
            .engine_ops
            .as_ref()
            .map(|metrics| (metrics, BatchTally::of(&mutations)));
        let result = self.commit_window(mutations);
        if result.is_ok()
            && let Some((metrics, tally)) = tally
        {
            metrics.record_batch(&tally);
        }
        result
    }
    fn commit_window(&self, mutations: impl AsRef<[Mutation]>) -> Result<()> {
        let Backend::Remote(remote) = &self.backend else {
            return Err(error("not a remote database"));
        };
        self.operations.fetch_add(1, Ordering::Relaxed);
        remote.committed(remote.db.write_batch(mutations))
    }
    /// An empty batch of writes that commit together.
    pub fn write_batch(self: &Arc<Self>) -> WriteBatch {
        let native = self.native().map(|db| db.write_batch());
        WriteBatch {
            db: self.clone(),
            native,
            mutations: Vec::new(),
            payload_bytes: 0,
        }
    }
}

/// Writes and deletes that become visible together or not at all; nothing is
/// written before [`Self::commit`].
pub struct WriteBatch {
    db: Arc<Db>,
    native: Option<crate::batch::WriteBatch>,
    mutations: Vec<Mutation>,
    payload_bytes: usize,
}
impl WriteBatch {
    /// Adds a put.
    pub fn write(&mut self, ks: KeySpace, key: impl Into<Bytes>, value: impl Into<Bytes>) {
        let key = key.into();
        let value = value.into();
        self.payload_bytes = self
            .payload_bytes
            .saturating_add(key.len())
            .saturating_add(value.len());
        if let Some(batch) = &mut self.native {
            batch.write(ks, key, value);
        } else {
            self.mutations.push(Mutation::Put {
                keyspace: ks,
                key,
                value,
            });
        }
    }
    /// Adds a delete.
    pub fn delete(&mut self, ks: KeySpace, key: impl Into<Bytes>) {
        let key = key.into();
        self.payload_bytes = self.payload_bytes.saturating_add(key.len());
        if let Some(batch) = &mut self.native {
            batch.delete(ks, key);
        } else {
            self.mutations.push(Mutation::Delete { keyspace: ks, key });
        }
    }
    /// Bytes of the keys and values added so far.
    pub fn size_in_bytes(&self) -> usize {
        self.payload_bytes
    }
    /// Commits the batch as one atomic write.
    pub fn commit(self) -> Result<()> {
        if let Some(batch) = self.native {
            let _guard = self
                .db
                .durable_native
                .load(Ordering::Relaxed)
                .then(|| self.db.write_gate());
            batch.commit().and_then(|()| self.db.native_barrier())
        } else {
            self.db.commit_remote(self.mutations)
        }
    }
}
