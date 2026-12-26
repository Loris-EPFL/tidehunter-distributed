//! The large table's shape and the index settings of a TideHunter arm. One
//! type for the single-node and the distributed client, so that both can run
//! the same and both report what runs.

use crate::backend::BackendResult;
use serde::Deserialize;
use tidehunter::index::index_format::IndexFormatType;
use tidehunter::index::uniform_lookup::UniformLookupIndex;
use tidehunter::key_shape::KeySpaceConfig;

/// The layout of the index blobs on disk.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
pub(crate) enum IndexFormat {
    /// The engine's default, and Sui's.
    #[default]
    #[serde(rename = "header")]
    Header,
    /// The paper's optimistic index: one read of a window of 744 entries.
    #[serde(rename = "uniform-744")]
    Uniform744,
}

/// Absent from a backend's options, the client keeps its own small shape
/// ([`MUTEXES`] x [`CELLS_PER_MUTEX`]) and the engine's defaults.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct EngineShape {
    pub(crate) mutexes: usize,
    pub(crate) cells_per_mutex: usize,
    pub(crate) flushers: usize,
    pub(crate) max_dirty_keys: usize,
    pub(crate) snapshot_written_bytes: u64,
    pub(crate) snapshot_unload_threshold: u64,
    #[serde(default)]
    pub(crate) index_format: IndexFormat,
}

/// `config` with the arm's index format.
pub(crate) fn with_index_format(
    config: KeySpaceConfig,
    engine: Option<EngineShape>,
) -> KeySpaceConfig {
    match index_format_of(engine) {
        IndexFormat::Header => config,
        IndexFormat::Uniform744 => config.with_index_format(IndexFormatType::Uniform(
            UniformLookupIndex::new_with_window_size(744),
        )),
    }
}

/// The index format that runs, as reported.
pub(crate) fn index_format_of(engine: Option<EngineShape>) -> IndexFormat {
    engine.map_or_else(IndexFormat::default, |engine| engine.index_format)
}

impl IndexFormat {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Header => "header",
            Self::Uniform744 => "uniform-744",
        }
    }
}

pub(crate) const MUTEXES: usize = 16;
pub(crate) const CELLS_PER_MUTEX: usize = 64;

/// The mutex count and cells per mutex that run.
pub(crate) fn shape_of(engine: Option<EngineShape>) -> (usize, usize) {
    engine.map_or((MUTEXES, CELLS_PER_MUTEX), |engine| {
        (engine.mutexes, engine.cells_per_mutex)
    })
}

impl EngineShape {
    /// Refused here, where the engine would assert while it opens.
    pub(crate) fn validate(self, backend: &str) -> BackendResult<()> {
        if !self.mutexes.is_power_of_two()
            || !self.cells_per_mutex.is_power_of_two()
            || self.flushers == 0
            || self.max_dirty_keys == 0
            || self.snapshot_written_bytes == 0
            || self.snapshot_unload_threshold == 0
        {
            return Err(format!(
                "{backend} engine needs powers of two for mutexes and cells_per_mutex, and positive flushers, max_dirty_keys and snapshot settings"
            )
            .into());
        }
        Ok(())
    }
}
