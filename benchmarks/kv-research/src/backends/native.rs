mod disk;
mod group_barrier;
mod parallel_get;
pub mod replay;

#[cfg(test)]
mod shard_tests;

use crate::backend::{
    BackendInfo, BackendResult, BatchAtomicity, KvBackend, native_error, unsupported,
};
use crate::backends::engine_shape::{EngineShape, index_format_of, shape_of, with_index_format};
use crate::backends::relocation_driver::{RelocationDriver, RelocationSchedule};
use crate::backends::tidehunter::store_counters;
use disk::DiskUse;
use group_barrier::GroupBarrier;
use parallel_get::ParallelGet;
use serde::Deserialize;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tidehunter::config::Config;
use tidehunter::db::{Db, NativeWriteStages, ValueWalPersistenceProfile};
use tidehunter::key_shape::{KeyShape, KeySpace, KeySpaceConfig, KeyType};
use tidehunter::metrics::Metrics;
use tidehunter::minibytes::Bytes;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Durability {
    PageCache,
    ValueWalBarrier,
    ValueWalGroupBarrier,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum NativeWalGeometry {
    Small,
    LargeFiles,
    OwnerMatched,
    #[default]
    NativeDefault,
}

impl NativeWalGeometry {
    fn name(self) -> &'static str {
        match self {
            Self::Small => "small",
            Self::LargeFiles => "large_files",
            Self::OwnerMatched => "owner_matched",
            Self::NativeDefault => "native_default",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    path: PathBuf,
    #[serde(default = "default_key_count")]
    key_count: u64,
    #[serde(default)]
    durability: Durability,
    #[serde(default)]
    native_wal_geometry: NativeWalGeometry,
    #[serde(default = "default_native_shards")]
    native_shards: usize,
    /// Threads that read the keys of one native `get_many`: the caller and
    /// `native_read_width - 1` prestarted helpers. One keeps scalar reads.
    #[serde(default = "default_native_read_width")]
    native_read_width: usize,
    /// Per-keyspace value-cache entries; zero disables the cache (the default).
    #[serde(default)]
    value_cache_size: usize,
    /// Large-table shape and index settings; absent keeps the small shape.
    #[serde(default)]
    engine: Option<EngineShape>,
    /// Relocation passes on an interval, as the distributed client requests
    /// them; absent: none.
    #[serde(default)]
    relocation: Option<RelocationSchedule>,
    /// Share of the log one relocation pass may reclaim, in percent; absent:
    /// the engine's default.
    #[serde(default)]
    relocation_max_reclaim_pct: Option<u8>,
}

fn default_key_count() -> u64 {
    1 << 20
}

fn default_native_shards() -> usize {
    1
}

fn default_native_read_width() -> usize {
    1
}

impl Default for Durability {
    fn default() -> Self {
        Self::PageCache
    }
}

#[derive(Default)]
struct NativeWriteDiagnostics {
    limit: usize,
    stages: NativeWriteStages,
    persistence: ValueWalPersistenceProfile,
    profiled_barriers: u64,
    barrier_errors: u64,
    start_inventory: Option<serde_json::Value>,
    sampled_registered_files_min: Option<u64>,
    sampled_registered_files_max: Option<u64>,
}

struct NativeShard {
    db: Arc<Db>,
    keyspace: KeySpace,
    path: PathBuf,
    group_barrier: GroupBarrier,
}

/// `open` creates a fixed, nonempty set of at most 16 independent databases.
pub struct NativeBackend {
    /// Holds a handle of the database: stopped before the database is dropped.
    relocation_driver: Option<RelocationDriver>,
    relocation_interval_seconds: Option<u64>,
    /// One database only: the counters and files of several are not reported.
    disk: Option<DiskUse>,
    registry: prometheus::Registry,
    parallel: Option<ParallelGet>,
    shards: Arc<Vec<NativeShard>>,
    shard_filesystem_device_ids: Vec<u64>,
    config: Arc<Config>,
    durability: Durability,
    native_wal_geometry: NativeWalGeometry,
    path: PathBuf,
    key_count: u64,
    value_cache_size: usize,
    engine: Option<EngineShape>,
    native_read_width: usize,
    diagnostics: Mutex<NativeWriteDiagnostics>,
}

fn parse_options(value: &serde_json::Value) -> BackendResult<Options> {
    let options = Options::deserialize(value)?;
    if !(1..=16).contains(&options.native_shards) {
        return Err("native_shards must be between 1 and 16".into());
    }
    if !(1..=16).contains(&options.native_read_width) {
        return Err("native_read_width must be between 1 and 16".into());
    }
    if options.key_count == 0 {
        return Err("native key_count must be positive".into());
    }
    if options.path.as_os_str().is_empty() {
        return Err("native path must not be empty".into());
    }
    if options.value_cache_size > 1_000_000 {
        return Err("native value_cache_size must not exceed 1000000 entries per keyspace".into());
    }
    if let Some(engine) = options.engine {
        engine.validate("native")?;
    }
    if options
        .relocation_max_reclaim_pct
        .is_some_and(|percent| !(1..=100).contains(&percent))
    {
        return Err("native relocation_max_reclaim_pct must be between 1 and 100".into());
    }
    if let Some(relocation) = &options.relocation {
        if relocation.interval_seconds == 0 {
            return Err("native relocation.interval_seconds must be positive".into());
        }
        if options.native_shards != 1 {
            return Err("native relocation requires native_shards=1".into());
        }
    }
    usize::try_from(options.key_count).map_err(|_| "native key_count exceeds platform limit")?;
    Ok(options)
}

pub fn validate_options(value: &serde_json::Value) -> BackendResult<()> {
    parse_options(value).map(|_| ())
}

pub fn normalize_options(value: &mut serde_json::Value) -> BackendResult<()> {
    let parsed = parse_options(value)?;
    let options = value
        .as_object_mut()
        .ok_or("native options must be an object")?;
    options.insert(
        "native_wal_geometry".to_owned(),
        parsed.native_wal_geometry.name().into(),
    );
    options.insert("native_shards".to_owned(), parsed.native_shards.into());
    if parsed.native_read_width > 1 {
        options.insert(
            "native_read_width".to_owned(),
            parsed.native_read_width.into(),
        );
    }
    Ok(())
}

/// Static key routing uses unsigned FNV-1a, not distributed operation-ID routing.
/// Distinct uniform keys have the same statistical load per instance, but this
/// placement does not reproduce distributed whole-batch placement or overwrites.
fn shard_index(key: &[u8], shards: usize) -> usize {
    if shards == 1 {
        return 0;
    }
    let hash = key.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3)
    });
    (hash % shards as u64) as usize
}

/// The per-cell value LRU capacity of an entries-per-keyspace budget.
///
/// TideHunter keeps one value LRU per large-table cell, each bounded by the
/// keyspace config's `value_cache_size`. Passing the keyspace budget unchanged
/// would let the keyspace cache one budget per cell.
fn value_cache_entries_per_cell(entries_per_keyspace: usize, engine: Option<EngineShape>) -> usize {
    let (mutexes, cells_per_mutex) = shape_of(engine);
    entries_per_keyspace.div_ceil(mutexes * cells_per_mutex)
}

fn keyspace_shape(
    value_cache_entries_per_keyspace: usize,
    engine: Option<EngineShape>,
) -> KeyShape {
    let (mutexes, cells_per_mutex) = shape_of(engine);
    KeyShape::new_single_config(
        32,
        mutexes,
        KeyType::uniform(cells_per_mutex),
        with_index_format(
            KeySpaceConfig::default().with_value_cache_size(value_cache_entries_per_cell(
                value_cache_entries_per_keyspace,
                engine,
            )),
            engine,
        ),
    )
}

fn native_config(geometry: NativeWalGeometry) -> Config {
    let mut config = Config::default();
    match geometry {
        NativeWalGeometry::Small => {
            config.frag_size = 1024 * 1024;
            config.wal_file_size = 4 * 1024 * 1024;
        }
        NativeWalGeometry::LargeFiles => {
            config.frag_size = 1024 * 1024;
            config.wal_file_size = super::tidehunter::RESEARCH_WAL_FILE_BYTES;
        }
        NativeWalGeometry::OwnerMatched => {
            config.frag_size = super::tidehunter::RESEARCH_FRAGMENT_BYTES as u64;
            config.wal_file_size = super::tidehunter::RESEARCH_WAL_FILE_BYTES;
        }
        NativeWalGeometry::NativeDefault => {}
    }
    config.metrics_enabled = true;
    config
}

/// Equal filesystem device numbers do not prove a shared physical SSD.
fn same_filesystem(device_ids: &[u64]) -> bool {
    device_ids
        .first()
        .is_some_and(|first| device_ids.iter().all(|device| device == first))
}

// All backend factories share an async interface; native Db opens synchronously.
#[allow(clippy::unused_async)]
pub async fn open(
    options: &serde_json::Value,
    registry: &prometheus::Registry,
) -> BackendResult<NativeBackend> {
    let options = parse_options(options)?;
    let mut config = native_config(options.native_wal_geometry);
    if let Some(engine) = options.engine {
        config.max_dirty_keys = engine.max_dirty_keys;
        config.snapshot_written_bytes = engine.snapshot_written_bytes;
        config.snapshot_unload_threshold = engine.snapshot_unload_threshold;
        config.num_flusher_threads = engine.flushers;
    }
    if let Some(percent) = options.relocation_max_reclaim_pct {
        config.relocation_max_reclaim_pct = percent;
    }
    let config = Arc::new(config);
    let mut shards = Vec::with_capacity(options.native_shards);
    let mut shard_filesystem_device_ids = Vec::with_capacity(if options.native_shards > 1 {
        options.native_shards
    } else {
        0
    });
    for index in 0..options.native_shards {
        let path = if options.native_shards == 1 {
            options.path.clone()
        } else {
            options.path.join(format!("shard-{index:02}"))
        };
        let group_barrier = if options.native_shards == 1 {
            GroupBarrier::new(registry)?
        } else {
            GroupBarrier::new_for_shard(registry, index)?
        };
        fs::create_dir_all(&path)?;
        if options.native_shards > 1 {
            shard_filesystem_device_ids.push(fs::metadata(&path)?.dev());
        }
        // `key_count` is the dataset bound, not cells per mutex.
        let shape = keyspace_shape(options.value_cache_size, options.engine);
        let private_registry = prometheus::Registry::new();
        let engine_registry = if options.native_shards == 1 {
            registry
        } else {
            &private_registry
        };
        let metrics = Metrics::new_in_enabled(engine_registry, true);
        let db = Db::open_for_benchmark(&path, shape, Arc::clone(&config), metrics)
            .map_err(native_error)?;
        // As an application runs the engine (Sui does): without it no snapshot
        // is taken, so writes skip their index cost and a reopen replays the
        // whole log.
        db.start_periodic_snapshot();
        let keyspace = db.single_ks();
        shards.push(NativeShard {
            db,
            keyspace,
            path,
            group_barrier,
        });
    }
    let relocation_interval_seconds = options
        .relocation
        .as_ref()
        .map(|schedule| schedule.interval_seconds);
    let relocation_driver = options
        .relocation
        .map(|schedule| {
            let db = Arc::clone(&shards[0].db);
            RelocationDriver::start(
                move || {
                    db.start_relocation()
                        .map_err(|error| format!("relocation pass refused: {error:?}").into())
                },
                schedule,
            )
        })
        .transpose()?;
    let disk = (options.native_shards == 1)
        .then(|| DiskUse::new(&options.path))
        .transpose()?;
    Ok(NativeBackend {
        relocation_driver,
        relocation_interval_seconds,
        disk,
        registry: registry.clone(),
        parallel: None,
        shards: Arc::new(shards),
        shard_filesystem_device_ids,
        config,
        durability: options.durability,
        native_wal_geometry: options.native_wal_geometry,
        path: options.path,
        key_count: options.key_count,
        value_cache_size: options.value_cache_size,
        engine: options.engine,
        native_read_width: options.native_read_width,
        diagnostics: Mutex::default(),
    })
}

impl NativeBackend {
    /// Start the fixed helper groups for a parallel native `get_many`.
    ///
    /// Call once, after opening and before the backend is shared, so every
    /// helper thread exists before the measurement window.
    pub fn set_read_width(&mut self, callers: usize) -> BackendResult<()> {
        if self.native_read_width <= 1 {
            return Ok(());
        }
        if self.parallel.is_some() {
            return Err("native parallel get is already configured".into());
        }
        let shards = Arc::clone(&self.shards);
        let get = move |key: &[u8]| {
            let shard = &shards[shard_index(key, shards.len())];
            shard.db.get(shard.keyspace, key).map_err(native_error)
        };
        self.parallel = Some(ParallelGet::new(get, callers, self.native_read_width)?);
        Ok(())
    }

    fn shard(&self, key: &[u8]) -> &NativeShard {
        // `open` guarantees 1..=16 shards; the hash result is below this count.
        &self.shards[shard_index(key, self.shards.len())]
    }

    fn profile_shard(&self) -> BackendResult<&NativeShard> {
        if self.shards.len() != 1 {
            return Err(unsupported(
                "native write profiling requires native_shards=1",
            ));
        }
        Ok(&self.shards[0])
    }

    fn value_wal_inventory(shard: &NativeShard) -> serde_json::Value {
        match shard.db.value_wal_inventory_for_benchmark() {
            Ok((files, bytes)) => serde_json::json!({
                "available": true,
                "registered_files": files,
                "logical_file_length_bytes": bytes
            }),
            Err(error) => serde_json::json!({
                "available": false,
                "error": error.to_string()
            }),
        }
    }

    fn foreground_barrier(&self, shard: &NativeShard) -> BackendResult<()> {
        match self.durability {
            Durability::PageCache => {}
            Durability::ValueWalBarrier => shard
                .db
                .persist_value_wal_for_benchmark()
                .map_err(native_error)?,
            Durability::ValueWalGroupBarrier => shard.group_barrier.wait_covering(|| {
                shard
                    .db
                    .persist_value_wal_for_benchmark()
                    .map_err(native_error)
            })?,
        }
        Ok(())
    }

    fn profile_barrier(
        &self,
        shard: &NativeShard,
        profile: &mut ValueWalPersistenceProfile,
    ) -> BackendResult<()> {
        match self.durability {
            Durability::ValueWalBarrier => shard
                .db
                .persist_value_wal_profiled_for_benchmark(profile)
                .map_err(native_error)?,
            Durability::ValueWalGroupBarrier => self.foreground_barrier(shard)?,
            Durability::PageCache => {}
        }
        Ok(())
    }

    fn add_profile(
        &self,
        stages: NativeWriteStages,
        persistence: ValueWalPersistenceProfile,
        barrier_attempted: bool,
        barrier_error: bool,
    ) -> BackendResult<()> {
        let mut diagnostics = self
            .diagnostics
            .lock()
            .map_err(|_| "native write diagnostic lock poisoned")?;
        diagnostics.stages.selected_operations += stages.selected_operations;
        diagnostics.stages.wal_append_ns += stages.wal_append_ns;
        diagnostics.stages.wal_append_errors += stages.wal_append_errors;
        diagnostics.stages.index_apply_ns += stages.index_apply_ns;
        diagnostics.stages.index_apply_errors += stages.index_apply_errors;
        diagnostics.persistence.file_calls += persistence.file_calls;
        diagnostics.persistence.file_successes += persistence.file_successes;
        diagnostics.persistence.file_ns += persistence.file_ns;
        diagnostics.persistence.namespace_calls += persistence.namespace_calls;
        diagnostics.persistence.namespace_successes += persistence.namespace_successes;
        diagnostics.persistence.namespace_ns += persistence.namespace_ns;
        if barrier_attempted {
            if matches!(self.durability, Durability::ValueWalBarrier) {
                let files = persistence.registered_files;
                diagnostics.sampled_registered_files_min = Some(
                    diagnostics
                        .sampled_registered_files_min
                        .map_or(files, |min| min.min(files)),
                );
                diagnostics.sampled_registered_files_max = Some(
                    diagnostics
                        .sampled_registered_files_max
                        .map_or(files, |max| max.max(files)),
                );
            }
            diagnostics.profiled_barriers += 1;
            if barrier_error {
                diagnostics.barrier_errors += 1;
            }
        }
        Ok(())
    }
    fn info(&self) -> BackendInfo {
        let mut info = BackendInfo {
            name: "native".to_owned(),
            server_version: "Tidehunter 0.1.0".to_owned(),
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            acknowledgement: match self.durability {
                Durability::PageCache => "native write acknowledgement; no foreground Value-WAL fsync".to_owned(),
                Durability::ValueWalBarrier => "native write acknowledgement followed by explicit Value-WAL file persistence barrier".to_owned(),
                Durability::ValueWalGroupBarrier => "native write acknowledgement followed by a shared Value-WAL file persistence barrier that started after this operation returned".to_owned(),
            },
            consistency: "native Tidehunter Db keyspace semantics".to_owned(),
            replication_factor: 1,
            measurement_boundary: match self.durability {
                Durability::PageCache => "foreground native Db operation on a dedicated benchmark worker; kernel page-cache/WAL path; no added durability barrier".to_owned(),
                Durability::ValueWalBarrier => "foreground native Db operation on a dedicated benchmark worker, including persistence of all currently registered Value-WAL files and their directory".to_owned(),
                Durability::ValueWalGroupBarrier => "foreground native Db operation on a dedicated benchmark worker, including a Value-WAL persistence barrier shared with concurrent callers".to_owned(),
            },
            get_many_strategy: if self.parallel.is_some() {
                format!(
                    "native_parallel_get: ordered scalar Db::get calls on {} prestarted reader threads; returned Bytes retained without copying",
                    self.native_read_width
                )
            } else {
                "native_sequential_get: ordered scalar Db::get calls; returned Bytes retained without copying".to_owned()
            },
            batch_atomicity: if self.shards.len() == 1 {
                BatchAtomicity::CrashRecovery
            } else {
                BatchAtomicity::Unsupported
            },
            topology: serde_json::json!({
                "processes": 1,
                "owners": self.shards.len(),
                "process_id": std::process::id(),
                "path": self.path,
                "native_shards": self.shards.len(),
                "shard_paths": self.shards.iter().map(|shard| &shard.path).collect::<Vec<_>>(),
                "routing": "fnv1a64(key) mod N",
                "backing_block_device": "not verified by the adapter"
            }),
            configuration: serde_json::json!({
                "transport": "none",
                "transport_security": "in_process",
                "durability": match self.durability { Durability::PageCache => "page_cache", Durability::ValueWalBarrier => "value_wal_barrier", Durability::ValueWalGroupBarrier => "value_wal_group_barrier" },
                "key_count": self.key_count,
                "value_cache_entries_per_keyspace": self.value_cache_size,
                "value_cache_entries_per_cell": value_cache_entries_per_cell(self.value_cache_size, self.engine),
                "native_shards": self.shards.len(),
                "native_read_width": self.native_read_width,
                "native_get_many": if self.parallel.is_some() { "native_parallel_get" } else { "native_sequential_get" },
                "key_bytes": 32,
                "keyshape_mutexes": shape_of(self.engine).0,
                "keyshape_cells_per_mutex": shape_of(self.engine).1,
                "keyshape_total_cells": shape_of(self.engine).0 * shape_of(self.engine).1,
                "keyshape_index_format": index_format_of(self.engine).name(),
                "index_max_dirty_keys": self.config.max_dirty_keys,
                "index_snapshot_written_bytes": self.config.snapshot_written_bytes,
                "index_snapshot_unload_threshold_bytes": self.config.snapshot_unload_threshold,
                "index_flusher_threads": self.config.num_flusher_threads,
                "native_config_preset": "default",
                "native_wal_geometry": self.native_wal_geometry.name(),
                "value_wal_fragment_bytes": self.config.frag_size,
                "value_wal_file_bytes": self.config.wal_file_size,
                "value_wal_max_maps": self.config.max_maps,
                "relocation_batch_max_bytes_effective": self.config.relocation_batch_max_bytes(),
                "relocation_interval_seconds": self.relocation_interval_seconds,
                "relocation_strategy": format!("{:?}", self.config.relocation_strategy),
                "relocation_stripe_bytes": self.config.relocation_stripe_bytes,
                "max_dirty_keys": self.config.max_dirty_keys,
                "snapshot_written_bytes": self.config.snapshot_written_bytes,
                "snapshot_unload_threshold_bytes": self.config.snapshot_unload_threshold,
                "unload_jitter_pct": self.config.unload_jitter_pct,
                "relocation_max_reclaim_pct": self.config.relocation_max_reclaim_pct,
                "direct_io": self.config.direct_io,
                "physical_wal_gc": true,
                "wal_policy": "native Tidehunter relocation may reclaim obsolete Value-WAL segments"
            }),
        };
        if self.shards.len() > 1 {
            info.topology["shard_filesystem_device_ids"] =
                serde_json::json!(self.shard_filesystem_device_ids);
            info.topology["same_filesystem"] =
                same_filesystem(&self.shard_filesystem_device_ids).into();
            let instances = format!(
                "; {} independent Db instances in one process; callers are routed by key hash",
                self.shards.len()
            );
            info.acknowledgement.push_str(&instances);
            info.measurement_boundary.push_str(&instances);
        }
        info
    }
}

impl KvBackend for NativeBackend {
    fn info(&self) -> BackendInfo {
        self.info()
    }

    /// The engine's relocation counters, and from the files on disk what was
    /// freed: the engine counts retired WAL files only for remote owners.
    fn cell_counters(&self) -> Option<serde_json::Value> {
        let disk = self.disk.as_ref()?;
        let mut counters = store_counters(Some(&self.registry));
        match disk.sample() {
            Ok(sample) => {
                counters["disk_bytes"] = sample.disk_bytes.into();
                counters["wal_retired_files"] = sample.retired_wal_files.into();
                counters["wal_retired_bytes"] = sample.retired_wal_bytes.into();
            }
            Err(error) => {
                counters["wal_retired_files"] = serde_json::Value::Null;
                counters["disk_error"] = error.to_string().into();
            }
        }
        Some(counters)
    }

    async fn shutdown(mut self) -> BackendResult<()> {
        let relocation = match self.relocation_driver.take() {
            Some(driver) => driver.stop(),
            None => Ok(()),
        };
        // A clean close: the next open replays nothing.
        for shard in self.shards.iter() {
            shard
                .db
                .force_rebuild_control_region()
                .map_err(native_error)?;
        }
        relocation
    }

    fn check_background_health(&self) -> Option<BackendResult<()>> {
        for (index, shard) in self.shards.iter().enumerate() {
            if let Err(error) = shard.db.check_background_health() {
                return Some(Err(format!(
                    "native shard {index} ({}): {error:?}",
                    shard.path.display()
                )
                .into()));
            }
        }
        Some(Ok(()))
    }

    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    fn evict_mapped_wal_before_measurement(&self) -> BackendResult<serde_json::Value> {
        if self.shards.len() == 1 {
            let evidence = self.shards[0].db.read_evidence_for_benchmark(true)?;
            return Ok(serde_json::json!({"backend":"native", "process":evidence}));
        }
        let mut evidence = Vec::with_capacity(self.shards.len());
        for (index, shard) in self.shards.iter().enumerate() {
            evidence.push(serde_json::json!({
                "shard": index,
                "path": shard.path,
                "process": shard.db.read_evidence_for_benchmark(true)?,
            }));
        }
        Ok(serde_json::json!({"backend":"native", "shards":evidence}))
    }

    /// Page-cache residency of the open Value-WAL files at a measurement
    /// boundary. `mincore` inspects mapping metadata and never faults file
    /// pages in or evicts them, so the start and end samples bracket the
    /// measured window without changing it. A native cell therefore states
    /// resident or cold instead of assuming either.
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    fn read_observation(&self) -> BackendResult<serde_json::Value> {
        let mut shards = Vec::with_capacity(self.shards.len());
        let mut files = 0_u64;
        let mut file_bytes = 0_u64;
        let mut resident_bytes = 0_u64;
        // Process counters are process-wide, not per shard; one sample is the
        // honest record, and the other boundaries carry their own.
        let mut process = serde_json::Value::Null;
        for (index, shard) in self.shards.iter().enumerate() {
            let (registered_files, logical_bytes) = shard.db.value_wal_inventory_for_benchmark()?;
            let evidence = shard
                .db
                .read_evidence_for_benchmark(false)
                .map_err(|error| format!("native WAL residency failed: {error}"))?;
            files += registered_files as u64;
            file_bytes += evidence.file_bytes;
            resident_bytes += evidence.resident_bytes;
            if process.is_null() {
                process = serde_json::json!({
                    "read_bytes": evidence.read_bytes,
                    "minor_faults": evidence.minor_faults,
                    "major_faults": evidence.major_faults,
                    "scope": "process-wide cumulative counters; compare boundaries as deltas",
                });
            }
            shards.push(serde_json::json!({
                "shard": index,
                "registered_files": registered_files,
                "logical_file_length_bytes": logical_bytes,
                "file_bytes": evidence.file_bytes,
                "resident_bytes": evidence.resident_bytes,
                "resident_fraction": if evidence.file_bytes == 0 {
                    None
                } else {
                    #[allow(clippy::cast_precision_loss)]
                    Some(evidence.resident_bytes as f64 / evidence.file_bytes as f64)
                },
            }));
        }
        Ok(serde_json::json!({
            "available": true,
            "backend": "native",
            "scope": "registered Value-WAL files, sampled without eviction",
            "wal_files": files,
            "file_bytes": file_bytes,
            "resident_bytes": resident_bytes,
            "resident_fraction": if file_bytes == 0 {
                None
            } else {
                #[allow(clippy::cast_precision_loss)]
                Some(resident_bytes as f64 / file_bytes as f64)
            },
            "process": process,
            "shards": shards,
        }))
    }

    async fn get(&self, key: &[u8]) -> BackendResult<Option<Bytes>> {
        let shard = self.shard(key);
        shard.db.get(shard.keyspace, key).map_err(native_error)
    }

    async fn put(&self, key: Bytes, value: Bytes) -> BackendResult<()> {
        let shard = self.shard(&key);
        shard
            .db
            .insert(shard.keyspace, key, value)
            .map_err(native_error)?;
        self.foreground_barrier(shard)
    }

    async fn delete(&self, key: Bytes) -> BackendResult<()> {
        let shard = self.shard(&key);
        shard.db.remove(shard.keyspace, key).map_err(native_error)?;
        self.foreground_barrier(shard)
    }

    async fn get_many(&self, keys: &[Bytes]) -> BackendResult<Vec<Option<Bytes>>> {
        if let Some(parallel) = &self.parallel {
            return parallel.get_many(keys);
        }
        keys.iter()
            .map(|key| {
                let shard = self.shard(key);
                shard.db.get(shard.keyspace, key).map_err(native_error)
            })
            .collect()
    }

    async fn put_batch(&self, entries: &[(Bytes, Bytes)]) -> BackendResult<()> {
        if self.shards.len() != 1 {
            return Err(unsupported(
                "native put_batch with native_shards>1: cross-shard atomicity is not provided",
            ));
        }
        if entries.is_empty() {
            return Ok(());
        }
        let shard = &self.shards[0];
        let mut batch = shard.db.write_batch();
        for (key, value) in entries {
            batch.write(shard.keyspace, key.clone(), value.clone());
        }
        batch.commit().map_err(native_error)?;
        self.foreground_barrier(shard)
    }
    fn arm_write_profile(&self, limit: usize) -> BackendResult<()> {
        let shard = self.profile_shard()?;
        if limit > 65_536 {
            return Err("native write profile limit exceeds 65536".into());
        }
        let start_inventory = Self::value_wal_inventory(shard);
        let mut diagnostics = self
            .diagnostics
            .lock()
            .map_err(|_| "native write diagnostic lock poisoned")?;
        *diagnostics = NativeWriteDiagnostics {
            start_inventory: Some(start_inventory),
            limit,
            ..NativeWriteDiagnostics::default()
        };
        Ok(())
    }

    async fn finish_write_profile(&self) -> BackendResult<serde_json::Value> {
        let shard = self.profile_shard()?;
        let end_inventory = Self::value_wal_inventory(shard);
        let diagnostics = self
            .diagnostics
            .lock()
            .map_err(|_| "native write diagnostic lock poisoned")?;
        Ok(serde_json::json!({
            "supported": true,
            "runtime_observation_mode": "runtime_selected_native_scalar_write_stages",
            "selection_policy": "first N accepted scalar put/delete requests in measurement; native put_batch is excluded",
            "sample_limit": diagnostics.limit,
            "value_wal_inventory": {
                "scope": "start after measurement gate before dispatch; end after measurement and optional completion gate before post-qualification; background maintenance may continue",
                "length_semantics": "logical file lengths include preallocation; not dirty bytes, allocated disk space, bytes synced, or physical I/O",
                "start": diagnostics.start_inventory,
                "end": end_inventory
            },
            "selected_operations": diagnostics.stages.selected_operations,
            "stages": {
                "selected_operations": diagnostics.stages.selected_operations,
                "wal_append_ns": diagnostics.stages.wal_append_ns,
                "wal_append_errors": diagnostics.stages.wal_append_errors,
                "index_apply_ns": diagnostics.stages.index_apply_ns,
                "index_apply_errors": diagnostics.stages.index_apply_errors
            },
            "value_wal_persistence": match self.durability {
                Durability::PageCache => serde_json::json!({
                    "status": "not_applicable",
                    "reason": "native page_cache durability has no foreground Value-WAL persistence barrier"
                }),
                Durability::ValueWalBarrier => serde_json::json!({
                    "status": "sampled",
                    "profiled_barriers": diagnostics.profiled_barriers,
                    "barrier_errors": diagnostics.barrier_errors,
                    "sampled_registered_files_min": diagnostics.sampled_registered_files_min,
                    "sampled_registered_files_max": diagnostics.sampled_registered_files_max,
                    "file_calls": diagnostics.persistence.file_calls,
                    "file_successes": diagnostics.persistence.file_successes,
                    "file_errors": diagnostics.persistence.file_calls.saturating_sub(diagnostics.persistence.file_successes),
                    "file_ns": diagnostics.persistence.file_ns,
                    "namespace_calls": diagnostics.persistence.namespace_calls,
                    "namespace_successes": diagnostics.persistence.namespace_successes,
                    "namespace_errors": diagnostics.persistence.namespace_calls.saturating_sub(diagnostics.persistence.namespace_successes),
                    "namespace_ns": diagnostics.persistence.namespace_ns
                }),
                Durability::ValueWalGroupBarrier => serde_json::json!({
                    "status": "grouped",
                    "reason": "concurrent callers share barrier runs; per-operation file and namespace calls are not attributable",
                    "group_barrier": shard.group_barrier.snapshot()
                })
            },
            "clock_scope": "per-selected scalar operation; wal_append_ns measures WalWriter::write; index_apply_ns measures LargeTable insert/remove; independent Value-WAL persistence clocks are nested inside the profiled foreground barrier and must not be added to the outer stages",
            "overlap_semantics": "native scalar append and index application stages execute sequentially; Value-WAL persistence is a separate post-operation barrier and file/namespace times are components of that barrier",
            "unsupported_stages": ["native_put_batch_append_index", "per-operation_write_percentiles", "physical_device_io"]
        }))
    }

    async fn profiled_put(&self, key: Bytes, value: Bytes) -> BackendResult<()> {
        let shard = self.profile_shard()?;
        let mut stages = NativeWriteStages::default();
        let mut persistence = ValueWalPersistenceProfile::default();
        let (result, barrier_attempted) =
            match shard
                .db
                .insert_profiled_for_benchmark(shard.keyspace, key, value, &mut stages)
            {
                Ok(()) => (self.profile_barrier(shard, &mut persistence), true),
                Err(error) => (Err(native_error(error)), false),
            };
        let barrier_error = barrier_attempted && result.is_err();
        self.add_profile(stages, persistence, barrier_attempted, barrier_error)?;
        result
    }

    async fn profiled_delete(&self, key: Bytes) -> BackendResult<()> {
        let shard = self.profile_shard()?;
        let mut stages = NativeWriteStages::default();
        let mut persistence = ValueWalPersistenceProfile::default();
        let (result, barrier_attempted) =
            match shard
                .db
                .remove_profiled_for_benchmark(shard.keyspace, key, &mut stages)
            {
                Ok(()) => (self.profile_barrier(shard, &mut persistence), true),
                Err(error) => (Err(native_error(error)), false),
            };
        let barrier_error = barrier_attempted && result.is_err();
        self.add_profile(stages, persistence, barrier_attempted, barrier_error)?;
        result
    }
}
