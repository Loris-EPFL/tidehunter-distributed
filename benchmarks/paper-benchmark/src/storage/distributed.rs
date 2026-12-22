//! Paper `Storage` backend over the distributed (coordinator + owners)
//! database.
//!
//! The database is opened by the reviewed kv-research path from the prepared
//! case document, so this module never parses transport, owner or receipt
//! configuration. Two completeness rules keep the two sides comparable:
//!
//! * The keyspace is the paper's own shape (key length, mutex count, cells per
//!   mutex), not the research route's synthetic shape.
//! * `db_parameters` reach the coordinator index through
//!   `RemoteDatabaseConfig::with_native_index`, so fragment size, dirty-key
//!   cap, flusher threads and snapshot cadence are the same rows native runs
//!   use.
//!
//! `get_lt` uses the shared native iterator: `set_upper_bound` + `reverse`,
//! exactly as the native backend. The hybrid iterator is the native
//! `DbIterator` over the coordinator index, so bounds and reversal have the
//! same semantics.

use super::memory_reporter::MemoryGaugeReporter;
use crate::batch::FrameLimits;
use crate::occupancy::OccupancySnapshot;
use crate::storage::Storage;
use kv_research::backends::tidehunter::TidehunterBackend;
use minibytes::Bytes;
use prometheus::Registry;
use serde::Deserialize;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use tidehunter::distributed::remote_db::{RecoveryContract, VisibilityMode};
use tidehunter::distributed::sui::Db as SuiDb;
use tidehunter::key_shape::{KeyShape, KeySpace};

/// The prepared-case document is either the kv-research case `config.json`
/// (`{"backend": {"options": {...}}}`) or the options object itself.
fn case_options(document: &serde_json::Value) -> Result<&serde_json::Value, String> {
    match document
        .get("backend")
        .and_then(|backend| backend.get("options"))
    {
        Some(options) => Ok(options),
        None if document.get("external_remote_config").is_some() => Ok(document),
        None => Err(
            "distributed config has neither backend.options nor external_remote_config".to_owned(),
        ),
    }
}

/// A measured cell must use the tier whose acknowledgement contract is native
/// Tidehunter's (reply at the owner page cache). A prepared case that asks for
/// another tier is refused, never silently compared.
fn require_native_tier(options: &serde_json::Value) -> Result<(), String> {
    match options
        .get("durability_tier")
        .and_then(serde_json::Value::as_str)
    {
        None | Some("native") => Ok(()),
        Some(other) => Err(format!(
            "prepared case durability tier '{other}' is not 'native' (owner page cache)"
        )),
    }
}

/// Contract modes the prepared case asks for. The explicit run key wins over
/// the prepared `external_remote_config` document; an absent key is the
/// engine's `native` default. Unknown values are refused here, before the
/// open, so a misspelt arm cannot silently run as native.
fn contract_modes(options: &serde_json::Value) -> Result<(&'static str, &'static str), String> {
    let requested = |key: &str| {
        options.get(key).or_else(|| {
            options
                .get("external_remote_config")
                .and_then(|remote| remote.get(key))
        })
    };
    // Deserialize with the engine enums, so the mode names, snake_case spelling
    // and typo rejection cannot drift from the engine.
    let visibility = match requested("visibility") {
        Some(value) => VisibilityMode::deserialize(value)
            .map_err(|error| format!("prepared case visibility: {error}"))?,
        None => VisibilityMode::Native,
    };
    let recovery = match requested("recovery") {
        Some(value) => RecoveryContract::deserialize(value)
            .map_err(|error| format!("prepared case recovery: {error}"))?,
        None => RecoveryContract::Native,
    };
    Ok((visibility.as_str(), recovery.as_str()))
}

/// The coordinator database directory the prepared case names.
fn prepared_coordinator_path(options: &serde_json::Value) -> Result<&str, String> {
    options
        .get("path")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "prepared case options have no path".to_owned())
}

pub struct DistributedTidehunter {
    /// Stops before the database and owner handles drop; holds only a `Weak<SuiDb>`.
    _memory_reporter: Option<MemoryGaugeReporter>,
    db: Option<Arc<SuiDb>>,
    ks: KeySpace,
    /// Live-visibility mode and recovery contract the prepared case opened
    /// with; the native defaults when the document omitted the keys.
    modes: (&'static str, &'static str),
    /// Owner frame limits the prepared document reported at open; used for
    /// the write-batch pre-check before any phase runs.
    frame_limits: Option<FrameLimits>,
    /// Prepared `live_nvme.leased_write_window`, and the effective occupancy
    /// bound the open reported.
    write_window: Option<u64>,
    write_window_bound: Option<u64>,
    /// The research backend owns the open; its `Drop` drains and closes the
    /// database. `None` appears only in tests that open a native `sui::Db`.
    _owner: Option<TidehunterBackend>,
    /// First storage-operation failure. Worker threads set it and return a
    /// neutral value; main drains and closes storage after joining them.
    failure: OnceLock<String>,
}

impl DistributedTidehunter {
    /// Reads the prepared case document, opens the coordinator, and takes the
    /// `root` keyspace handle of `shape`.
    pub fn open(
        config_path: &Path,
        native_index: &tidehunter::config::Config,
        shape: KeyShape,
        registry: &Registry,
    ) -> Result<Arc<Self>, String> {
        let document: serde_json::Value = serde_json::from_slice(
            &std::fs::read(config_path)
                .map_err(|error| format!("read {}: {error}", config_path.display()))?,
        )
        .map_err(|error| format!("parse {}: {error}", config_path.display()))?;
        let options = case_options(&document)?;
        require_native_tier(options)?;
        let modes = contract_modes(options)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("distributed runtime: {error}"))?;
        let owner = runtime
            .block_on(kv_research::backends::tidehunter::open_with_native_index(
                options,
                registry,
                shape,
                native_index,
            ))
            .map_err(|error| format!("distributed open: {error}"))?;
        let effective = owner.effective_configuration();
        let frame_limits = FrameLimits::from_effective_configuration(effective)
            .map_err(|error| format!("distributed effective configuration: {error}"))?;
        let write_window = effective
            .get("live_leased_write_window")
            .and_then(serde_json::Value::as_u64);
        let write_window_bound = effective
            .get("live_leased_write_window_bound")
            .and_then(serde_json::Value::as_u64);
        let db = owner
            .distributed_database()
            .cloned()
            .ok_or_else(|| "distributed open produced no database".to_owned())?;
        let ks = db
            .shape()
            .iter_ks()
            .next()
            .map(|descriptor| descriptor.id())
            .ok_or_else(|| "distributed database has no keyspace".to_owned())?;
        let memory_reporter =
            start_memory_gauge_reporter(&db, native_index.memory_gauge_interval_secs);
        Ok(Arc::new(Self {
            _memory_reporter: memory_reporter,
            db: Some(db),
            ks,
            modes,
            frame_limits: Some(frame_limits),
            write_window,
            write_window_bound,
            _owner: Some(owner),
            failure: OnceLock::new(),
        }))
    }

    /// The coordinator directory the prepared document names.
    pub fn coordinator_path(config_path: &Path) -> Result<String, String> {
        let document: serde_json::Value = serde_json::from_slice(
            &std::fs::read(config_path)
                .map_err(|error| format!("read {}: {error}", config_path.display()))?,
        )
        .map_err(|error| format!("parse {}: {error}", config_path.display()))?;
        Ok(prepared_coordinator_path(case_options(&document)?)?.to_owned())
    }

    /// The effective configuration rows the open reported as evidence.
    pub fn effective_configuration(&self) -> Option<&serde_json::Value> {
        self._owner
            .as_ref()
            .map(|owner| owner.effective_configuration())
    }

    /// Live-visibility mode and recovery contract of the prepared case.
    pub fn contract_modes(&self) -> (&'static str, &'static str) {
        self.modes
    }

    #[cfg(test)]
    fn from_native_parts(db: Arc<SuiDb>) -> Self {
        Self::from_native_parts_with_interval(
            db,
            tidehunter::config::Config::default().memory_gauge_interval_secs,
        )
    }

    #[cfg(test)]
    fn from_native_parts_with_interval(db: Arc<SuiDb>, interval_secs: u64) -> Self {
        let ks = db
            .shape()
            .iter_ks()
            .next()
            .map(|descriptor| descriptor.id())
            .expect("test shape has one keyspace");
        let memory_reporter = start_memory_gauge_reporter(&db, interval_secs);
        Self {
            _memory_reporter: memory_reporter,
            db: Some(db),
            ks,
            modes: ("native", "native"),
            frame_limits: None,
            write_window: None,
            write_window_bound: None,
            _owner: None,
            failure: OnceLock::new(),
        }
    }

    fn record_failure(&self, operation: &str, error: impl std::fmt::Debug) {
        let message = format!("distributed storage {operation} failed: {error:?}");
        self.failure.get_or_init(|| {
            eprintln!("{message}");
            message.clone()
        });
    }

    pub fn failure(&self) -> Option<String> {
        self.failure.get().cloned()
    }

    fn closed(&self, operation: &str) -> bool {
        if self.failure.get().is_some() {
            return true;
        }
        if self.db.is_none() {
            self.record_failure(operation, "database is closed");
            return true;
        }
        false
    }
    /// Graceful close: release the database handle, then drain the coordinator
    /// and close the sessions through the research backend. The backend's own
    /// Drop then finds its database already taken and records no second
    /// lifecycle evidence.
    pub fn close(&mut self) -> Result<(), String> {
        if let Some(mut reporter) = self._memory_reporter.take() {
            reporter.stop();
        }
        self.db.take();
        match self._owner.take() {
            Some(mut owner) => owner.close().map_err(|error| error.to_string()),
            None => Ok(()),
        }
    }
}

fn start_memory_gauge_reporter(db: &Arc<SuiDb>, interval_secs: u64) -> Option<MemoryGaugeReporter> {
    let weak_db = Arc::downgrade(db);
    MemoryGaugeReporter::start(interval_secs, move || {
        if let Some(db) = weak_db.upgrade() {
            let _ = db.refresh_memory_stats_if_due();
        }
    })
}

impl Storage for Arc<DistributedTidehunter> {
    fn insert(&self, k: Bytes, v: Bytes) {
        if self.closed("insert") {
            return;
        }
        let Some(db) = self.db.as_ref() else {
            return;
        };
        if let Err(error) = db.insert(self.ks, k, v) {
            self.record_failure("insert", error);
        }
    }

    fn insert_batch(&self, items: Vec<(Bytes, Bytes)>) {
        if self.closed("insert_batch") {
            return;
        }
        let Some(db) = self.db.as_ref() else {
            return;
        };
        let mut batch = db.write_batch();
        for (key, value) in items {
            batch.write(self.ks, key, value);
        }
        if let Err(error) = batch.commit() {
            self.record_failure("insert_batch", error);
        }
    }

    fn delete_batch(&self, keys: Vec<Bytes>) {
        if self.closed("delete_batch") {
            return;
        }
        let Some(db) = self.db.as_ref() else {
            return;
        };
        let mut batch = db.write_batch();
        for key in keys {
            batch.delete(self.ks, key);
        }
        if let Err(error) = batch.commit() {
            self.record_failure("delete_batch", error);
        }
    }

    fn get(&self, k: &[u8]) -> Option<Bytes> {
        if self.closed("get") {
            return None;
        }
        let db = self.db.as_ref()?;
        match db.get(self.ks, k) {
            Ok(value) => value,
            Err(error) => {
                self.record_failure("get", error);
                None
            }
        }
    }

    fn get_many(&self, keys: &[Vec<u8>]) -> Vec<Option<Bytes>> {
        if self.closed("get_many") {
            return vec![None; keys.len()];
        }
        let Some(db) = self.db.as_ref() else {
            return vec![None; keys.len()];
        };
        // One Sui multi-key call: RemoteDatabase::get_many (one owner round
        // trip per batch, not k scalar gets).
        let results = db.multi_get(self.ks, keys);
        let mut values = Vec::with_capacity(results.len());
        let mut failure = None;
        for result in results {
            match result {
                Ok(value) => values.push(value),
                Err(error) => {
                    failure.get_or_insert(error);
                    values.push(None);
                }
            }
        }
        if let Some(error) = failure {
            self.record_failure("get_many", error);
            return vec![None; keys.len()];
        }
        values
    }

    fn get_lt(&self, k: &[u8], iterations: usize) -> Vec<Bytes> {
        if self.closed("get_lt") {
            return Vec::new();
        }
        let Some(db) = self.db.as_ref() else {
            return Vec::new();
        };
        let mut iterator = db.iterator(self.ks);
        iterator.set_upper_bound(k.to_vec());
        iterator.reverse();
        let mut result = Vec::with_capacity(iterations);
        for _ in 0..iterations {
            match iterator.next() {
                Some(Ok((_, value))) => result.push(value),
                Some(Err(error)) => {
                    self.record_failure("get_lt", error);
                    return Vec::new();
                }
                None => break,
            }
        }
        result
    }

    fn exists(&self, k: &[u8]) -> bool {
        if self.closed("exists") {
            return false;
        }
        let Some(db) = self.db.as_ref() else {
            return false;
        };
        match db.exists(self.ks, k) {
            Ok(exists) => exists,
            Err(error) => {
                self.record_failure("exists", error);
                false
            }
        }
    }

    fn delete(&self, k: Bytes) {
        if self.closed("delete") {
            return;
        }
        let Some(db) = self.db.as_ref() else {
            return;
        };
        if let Err(error) = db.remove(self.ks, k) {
            self.record_failure("delete", error);
        }
    }

    fn failure(&self) -> Option<String> {
        DistributedTidehunter::failure(self.as_ref())
    }

    fn name(&self) -> &'static str {
        // A distinct Prometheus label keeps a native scrape and a distributed
        // scrape distinguishable. The benchmark log lines carry no db name, so
        // the paper's parser reads both formats unchanged.
        "tidehunter-distributed"
    }

    fn read_strategy(&self) -> &'static str {
        "distributed_get_many"
    }

    fn frame_limits(&self) -> Option<FrameLimits> {
        self.frame_limits
    }

    fn occupancy_snapshot(&self) -> Option<OccupancySnapshot> {
        let db = self.db.as_ref()?;
        let stats = db.live_nvmeof_stats()?;
        let counts = stats.counts;
        let mut read_inline_fallback_drain = 0u64;
        let mut read_inline_fallback_busy = 0u64;
        let mut read_inline_fallback_ring = 0u64;
        let mut read_inline_fallback_grant = 0u64;
        let mut read_inline_fallback_credit = 0u64;
        let mut read_inline_fallback_paused = 0u64;
        let mut read_inline_fallback_coalesced = 0u64;
        let mut live_inline_reap_contentions = 0u64;
        let mut live_inline_reap_handoffs = 0u64;
        db.visit_read_profile_partitions(|_, name, value| {
            let slot = match name {
                "read_profile_live_inline_fallback_drain" => &mut read_inline_fallback_drain,
                "read_profile_live_inline_fallback_busy" => &mut read_inline_fallback_busy,
                "read_profile_live_inline_fallback_ring" => &mut read_inline_fallback_ring,
                "read_profile_live_inline_fallback_grant" => &mut read_inline_fallback_grant,
                "read_profile_live_inline_fallback_credit" => &mut read_inline_fallback_credit,
                "read_profile_live_inline_fallback_paused" => &mut read_inline_fallback_paused,
                "read_profile_live_inline_fallback_coalesced" => {
                    &mut read_inline_fallback_coalesced
                }
                "read_profile_live_inline_reap_contentions" => &mut live_inline_reap_contentions,
                "read_profile_live_inline_reap_handoffs" => &mut live_inline_reap_handoffs,
                _ => return,
            };
            *slot = (*slot).saturating_add(value);
        });
        Some(OccupancySnapshot {
            frames_in_flight_sum: counts.leased_slots_in_flight,
            frames_in_flight_samples: counts.leased_slots_in_flight_samples,
            max_frames_in_flight: counts.max_leased_slots_in_flight,
            write_window: self.write_window,
            write_window_bound: self.write_window_bound,
            leased_packed_page_deferrals: counts.leased_packed_page_deferrals,
            leased_packed_page_deferral_ns: counts.leased_packed_page_deferral_ns,
            leased_packed_page_overlap_waits: counts.leased_packed_page_overlap_waits,
            leased_packed_page_overlap_wait_ns: counts.leased_packed_page_overlap_wait_ns,
            leased_write_ns: counts.leased_write_ns,
            leased_write_samples: counts.leased_write_samples,
            read_inline_fallback_drain,
            read_inline_fallback_busy,
            read_inline_fallback_ring,
            read_inline_fallback_grant,
            read_inline_fallback_credit,
            read_inline_fallback_paused,
            read_inline_fallback_coalesced,
            live_inline_reap_contentions,
            live_inline_reap_handoffs,
        })
    }

    fn close(&mut self) -> Result<(), String> {
        // The research backend's graceful close drains the coordinator with
        // its own database Arc as the last owner (Arc::try_unwrap), so this
        // handle must be released first.
        let Some(inner) = Arc::get_mut(self) else {
            return Err("distributed storage handle is still shared".to_owned());
        };
        inner.close()
    }
}

#[cfg(test)]
#[path = "distributed_tests.rs"]
mod tests;
