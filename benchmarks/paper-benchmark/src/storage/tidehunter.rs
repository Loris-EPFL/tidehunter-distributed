use super::memory_reporter::MemoryGaugeReporter;
use super::parallel_get::ParallelGet;
use crate::storage::Storage;
use minibytes::Bytes;
use prometheus::Registry;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tidehunter::config::Config;
use tidehunter::db::Db;
use tidehunter::key_shape::{KeyShape, KeySpace};
use tidehunter::metrics::Metrics;

pub struct TidehunterStorage {
    /// Stops before `db` drops on normal shutdown; holds only a `Weak<Db>`.
    _memory_reporter: Option<MemoryGaugeReporter>,
    /// Stops before `db` drops; its helpers hold the database.
    parallel: Option<ParallelGet>,
    pub db: Arc<Db>,
    ks: KeySpace,
}

impl Storage for Arc<TidehunterStorage> {
    fn insert(&self, k: Bytes, v: Bytes) {
        self.db.insert(self.ks, k, v).unwrap()
    }

    fn insert_batch(&self, items: Vec<(Bytes, Bytes)>) {
        let mut batch = self.db.write_batch();
        for (k, v) in items {
            batch.write(self.ks, k, v);
        }
        batch.commit().unwrap();
    }

    fn delete_batch(&self, keys: Vec<Bytes>) {
        let mut batch = self.db.write_batch();
        for key in keys {
            batch.delete(self.ks, key);
        }
        batch.commit().unwrap();
    }

    fn get(&self, k: &[u8]) -> Option<Bytes> {
        self.db.get(self.ks, k).unwrap()
    }

    fn get_many(&self, keys: &[Vec<u8>]) -> Vec<Option<Bytes>> {
        // Native `Db` has no multi-get: k `get`s inside the caller's one timed
        // call, one after the other unless `read_width` was set.
        match &self.parallel {
            Some(parallel) => parallel.get_many(keys),
            None => keys.iter().map(|key| self.get(key)).collect(),
        }
    }

    fn get_lt(&self, k: &[u8], iterations: usize) -> Vec<Bytes> {
        let mut iterator = self.db.iterator(self.ks);
        iterator.set_upper_bound(k.to_vec());
        iterator.reverse();
        let mut result = Vec::with_capacity(iterations);
        for _ in 0..iterations {
            if let Some(next) = iterator.next() {
                result.push(next.expect("Db error").1);
            } else {
                break;
            }
        }
        result
    }

    fn exists(&self, k: &[u8]) -> bool {
        self.db.exists(self.ks, k).unwrap()
    }

    fn delete(&self, k: Bytes) {
        self.db.remove(self.ks, k).unwrap()
    }

    fn name(&self) -> &'static str {
        "tidehunter"
    }

    fn read_strategy(&self) -> &'static str {
        if self.parallel.is_some() {
            "native_parallel_get"
        } else {
            "native_sequential_get"
        }
    }

    fn save_index_at_phase_end(&self) -> Result<Option<Duration>, String> {
        let started = Instant::now();
        self.db
            .force_rebuild_control_region()
            .map_err(|error| format!("native phase-end index save: {error:?}"))?;
        Ok(Some(started.elapsed()))
    }
}

impl TidehunterStorage {
    /// ADAPTATION: upstream calls `Db::open_with_timings`. This workspace's
    /// `tidehunter` revision has no such entry point, so the driver times
    /// `Db::open` itself (see `run_measure_open`).
    pub fn open(
        registry: &Registry,
        config: Config,
        path: &Path,
        key_shape: KeyShape,
    ) -> Arc<Self> {
        let memory_gauge_interval_secs = config.memory_gauge_interval_secs;
        let config = Arc::new(config);
        let metrics = Metrics::from_config_registry(registry, &config);
        let db = Db::open(path, key_shape, config, metrics).expect("failed to open database");
        let ks = db.single_ks();
        let weak_db = Arc::downgrade(&db);
        let memory_reporter = MemoryGaugeReporter::start(memory_gauge_interval_secs, move || {
            if let Some(db) = weak_db.upgrade() {
                let _ = db.refresh_memory_stats_if_due();
            }
        });
        let this = Self {
            _memory_reporter: memory_reporter,
            parallel: None,
            db,
            ks,
        };
        Arc::new(this)
    }

    /// Reads the keys of one `get_many` on `width` threads: the caller and
    /// helpers started here, one group for each of `callers`. A width of 1
    /// keeps the sequential reads. Must run before the storage is shared.
    pub fn set_read_width(self: &mut Arc<Self>, callers: usize, width: usize) {
        if width <= 1 {
            return;
        }
        let this = Arc::get_mut(self).expect("the read width is set before sharing");
        let db = Arc::clone(&this.db);
        let ks = this.ks;
        let get = move |key: &[u8]| db.get(ks, key).unwrap();
        this.parallel = Some(ParallelGet::new(get, callers, width));
    }
}

#[cfg(test)]
#[path = "tidehunter_tests.rs"]
mod tests;
