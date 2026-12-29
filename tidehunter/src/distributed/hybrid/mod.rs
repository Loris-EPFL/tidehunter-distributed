//! The coordinator's index over values that live on remote owners.
//!
//! Values stay in the owners' WALs; the coordinator runs the single-node index
//! stack (`LargeTable`, `IndexFlusher`, a local index WAL, the control region
//! and its snapshots). This module holds what differs because the values are
//! remote:
//!
//! * [`position`] — the version-carrying index position and its codec.
//! * [`location`] — the table that names each position's owner stream.
//! * [`loader`] — the cuts, the allocation watermarks, the value-byte counter
//!   and the [`crate::large_table::Loader`] over the index WAL.
//! * [`region`] — the control region and the byte-cadence arithmetic.
//! * [`config`] — the index configuration.
//! * `table` — the index itself; `read` fetches the values it points at.
//! * `replay` — rebuilding the index from the owners' WALs at open.
//! * `snapshot` — the pass that stores the control region.

pub(crate) mod config;
mod decode_pool;
pub(crate) mod loader;
pub(crate) mod location;
pub(crate) mod position;
pub(crate) mod read;
pub(crate) mod region;
pub(crate) mod table;

pub use config::HybridIndexConfig;
pub(crate) use table::{RelocationApply, RelocationTargets};

pub(crate) mod replay;
mod snapshot;

pub(crate) use snapshot::{SnapshotConfig, StoredSnapshot, spawn_snapshot_thread};
// The crash-injection boundary is read only by test modules outside `hybrid`.
#[cfg(test)]
pub(crate) use snapshot::hooks::{SnapshotBoundary, inject_snapshot_fault};

