//! The adapter that gives a native or a remote database one interface, as Sui's
//! typed store uses it. Committed reads do not borrow the write-progress owner.
//! Remote writes take no gate, and no flush stops them.
//!
//! Remote pruning runs native `WalBased` relocation semantics asynchronously
//! on one background worker per database (`relocation`): it calls the filters
//! over the original WAL puts in logical order up to the first Stop, removes
//! index entries only below whole-file targets, and takes no write gate.
//! Iterators are native live iterators over the coordinator's index and a held
//! checkpoint is native's latch (`iter`): a view reads versions below its
//! pinned cut and keeps promotion from passing it. Owner WAL files are retired
//! on the native watermark, never while a retained position can name them.
use super::codec::Mutation;
use super::remote_db::{ConcurrentRemoteDatabase, RemoteDatabase, RemoteDatabaseConfig};
use super::sharded_counter::ShardedCounter;
use crate::config::Config;
use crate::context::{DbOpKind, WalEntryKind};
use crate::db::{Db as NativeDb, DbError};
use crate::key_shape::{KeyShape, KeySpace};
use crate::metrics::{MetricHistogram, MetricIntCounter, Metrics};
use crate::minibytes::Bytes;
use parking_lot::RwLock;
use smallvec::SmallVec;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

mod coordinator_evidence;
mod drop_cells;
mod iter;
mod metrics;
mod open;
mod read;
mod write;
#[cfg(test)]
pub(crate) use iter::ScalarTestFault;
use metrics::{BatchTally, EngineOpMetrics, record_frame_bytes};
pub use write::WriteBatch;
#[cfg(any(test, feature = "test-utils"))]
mod fixtures;
#[cfg(feature = "test-utils")]
pub use super::remote_db::write_core::write_hold::WriteHold;
mod relocation;
#[cfg(feature = "test_methods")]
pub use relocation::RelocationReceipt;
#[cfg(feature = "test_methods")]
pub use relocation::observation::{
    RelocationCallback, RelocationGate, RelocationObservation, RelocationStreamId,
    RelocationTestError, RelocationWorkerWitness, StreamObservation,
};

/// The result of the adapter's calls, with native's error type.
pub type Result<T, E = DbError> = std::result::Result<T, E>;
/// A failure of the adapter itself, or of a component it calls. An error
/// `cause` is kept as it is inside the returned `io::Error` (`get_ref`), not as
/// its text.
fn error(cause: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> DbError {
    DbError::Io(std::io::Error::other(cause))
}
fn remote_error_kind(e: &super::storage::LocalDbError) -> std::io::ErrorKind {
    // A manifest of the archived Exact-index engine is caller input that this
    // engine refuses; the database stays on `archive/multi-design`.
    if e.is_exact_era_manifest() {
        std::io::ErrorKind::InvalidInput
    } else {
        e.kind()
    }
}
/// Keep the typed class and the remote error payload (including an uncertain
/// write version) on a remote failure.
fn remote_error(e: super::storage::LocalDbError) -> DbError {
    let kind = remote_error_kind(&e);
    DbError::Io(std::io::Error::new(kind, e))
}
/// [`remote_error`] of a call on an open database: after a fail-stop no error
/// leaves before the confirmed versions are recorded.
fn call_error(db: &ConcurrentRemoteDatabase, e: super::storage::LocalDbError) -> DbError {
    remote_error(db.after_fail_stop(e))
}

/// The same error for each slot when one failed page has no per-slot cause.
fn remote_error_copy(e: &super::storage::LocalDbError) -> DbError {
    DbError::Io(std::io::Error::new(remote_error_kind(e), e.to_string()))
}

#[cfg(test)]
mod marker_tests;
#[cfg(test)]
mod read_tests;
#[cfg(test)]
mod test_access;

/// One database of either backend behind native's calls: a native
/// [`NativeDb`], or a remote database that this process coordinates.
pub struct Db {
    backend: Backend,
    shape: KeyShape,
    /// Declared keyspaces resolved by name against the canonical registry.
    exposed: Option<HashMap<String, KeySpace>>,
    /// Engine `db_op` and `write_batch_times` handles of the remote backend;
    /// `None` on native, whose `Db` records them itself.
    engine_ops: Option<EngineOpMetrics>,
    /// The native backend's durability gate; remote commits take no gate.
    writes: RwLock<()>,
    /// Set at startup by [`Self::set_native_durable`]. Relaxed: nothing is
    /// ordered by it.
    durable_native: AtomicBool,
    /// Read by the caller's metrics sampler. Every read adds to both, so each
    /// is split per thread: readers share no counter line.
    pub read_calls: ShardedCounter,
    pub read_keys: ShardedCounter,
    /// Rows returned by remote iterators; read by the caller's metrics sampler.
    pub scan_records: Arc<AtomicU64>,
}
// One adapter is allocated per database, not per read. Keeping remote state
// inline avoids another allocation and pointer indirection on remote operations.
#[allow(clippy::large_enum_variant)]
enum Backend {
    Native(Arc<NativeDb>),
    Remote(Remote),
}
struct Remote {
    /// First field, so it drops (cancels and joins its worker) before `db`.
    relocator: relocation::RemoteRelocator,
    /// Shared only with the relocation worker, which `relocator` joins.
    db: Arc<ConcurrentRemoteDatabase>,
    /// Failed commits.
    write_commit_errors: AtomicU64,
    /// `RecoveryStats::cut_below_confirmed` of this open, reported as
    /// `recovery_cut_below_confirmed`: non-zero means confirmed writes are
    /// lost.
    cut_below_confirmed: u64,
    /// Skipped rows and failed pages of iterators (see `iter`).
    iterator_counters: Arc<iter::IteratorCounters>,
}
impl Remote {
    /// Count a failed commit and give its error the adapter's type.
    fn committed(
        &self,
        commit: std::result::Result<super::types::BatchVersion, super::storage::LocalDbError>,
    ) -> Result<()> {
        if commit.is_err() {
            // Relaxed: a counter read by the metrics sampler; nothing is
            // ordered by it.
            self.write_commit_errors.fetch_add(1, Ordering::Relaxed);
        }
        commit.map(drop).map_err(|e| call_error(&self.db, e))
    }
    /// Join the relocation worker, then take the database out of its `Arc`.
    fn into_database(self) -> Result<ConcurrentRemoteDatabase> {
        drop(self.relocator);
        Arc::try_unwrap(self.db)
            .map_err(|_| error("remote database still shared after the relocation worker joined"))
    }
}

impl Db {
    /// The provisioned database identity of a remote backend; `None` for the
    /// native backend.
    pub fn remote_database_id(&self) -> Option<[u8; 16]> {
        match &self.backend {
            Backend::Remote(remote) => Some(remote.db.database_id()),
            Backend::Native(_) => None,
        }
    }

    /// Boundary snapshot of the remote coordinator's durable-cut diagnostics.
    pub fn durable_cut_stats(&self) -> Option<super::remote_db::DurableCutStats> {
        match &self.backend {
            Backend::Remote(remote) => Some(remote.db.durable_cut_stats()),
            Backend::Native(_) => None,
        }
    }

    /// Final teardown: unlike ordinary close it destroys the live targets'
    /// exported namespaces, so the database is not reopened after it.
    pub fn shutdown_live_target_final(
        self: Arc<Self>,
    ) -> Result<super::remote_db::LiveFinalShutdownEvidence> {
        let database = Arc::try_unwrap(self)
            .map_err(|_| error("database still has live owners during final shutdown"))?;
        match database.backend {
            Backend::Remote(remote) => remote
                .into_database()?
                .shutdown_live_target_final()
                .map_err(remote_error),
            Backend::Native(_) => Err(error("final live shutdown requires a live remote backend")),
        }
    }

    /// Registers the relocation progress counters of a remote database in
    /// `registry`.
    pub fn register_relocation_metrics(&self, registry: &prometheus::Registry) -> Result<()> {
        match &self.backend {
            Backend::Remote(remote) => remote
                .db
                .register_relocation_metrics(registry)
                .map_err(remote_error),
            Backend::Native(_) => Err(error("relocation counters require a remote backend")),
        }
    }

    /// Registers the NVMe-oF read metrics of a remote database in `registry`.
    pub fn register_nvmeof_metrics(&self, registry: &prometheus::Registry) -> Result<()> {
        match &self.backend {
            Backend::Remote(remote) => remote
                .db
                .register_nvmeof_metrics(registry)
                .map_err(remote_error),
            Backend::Native(_) => Err(error("NVMe-oF requires a remote backend")),
        }
    }

    /// Native or coordinated remote drop, classified under the target's
    /// namespace lock (never from an unlocked marker check): a remote
    /// authority drops every owner and nested remote database first; an
    /// unmarked directory with remote descendants is refused (`AlreadyExists`)
    /// instead of being removed natively. Busy gives `AlreadyExists`.
    pub fn drop_db(path: &Path) -> std::io::Result<()> {
        super::remote_db::drop_db(path, NativeDb::drop_db)
    }
    /// The native backend's exclusive gate.
    fn write_gate(&self) -> parking_lot::RwLockWriteGuard<'_, ()> {
        self.writes.write()
    }
    /// The native database; `None` for a remote one.
    pub fn native(&self) -> Option<&Arc<NativeDb>> {
        match &self.backend {
            Backend::Native(db) => Some(db),
            _ => None,
        }
    }
    /// The remote backend returns the reconciled shape; the native backend returns the persisted registry, which omits callback closures on a config-only reopen.
    pub fn shape(&self) -> &KeyShape {
        &self.shape
    }
    /// [`Self::shape`] as a key shape document.
    pub fn shape_yaml(&self) -> Result<String> {
        self.shape.to_yaml().map_err(error)
    }
    /// Make each write of the native backend wait for a value WAL sync. The
    /// distributed backend has only native durability.
    ///
    /// # Panics
    /// Panics when `enabled` is true on a distributed database: the startup
    /// setting `TH_SYNC_WRITES` asks for a durability that does not exist.
    pub fn set_native_durable(&self, enabled: bool) {
        assert!(
            !enabled || matches!(self.backend, Backend::Native(_)),
            "TH_SYNC_WRITES=true: the distributed backend has only native durability. Unset TH_SYNC_WRITES or set it to false."
        );
        self.durable_native.store(enabled, Ordering::Relaxed);
    }
    /// # Panics
    /// Panics when `name` is not a live keyspace; see [`Self::try_ks`].
    #[allow(clippy::expect_used, reason = "callers name a declared keyspace")]
    pub fn ks(&self, name: &str) -> KeySpace {
        self.try_ks(name).expect("declared keyspace")
    }
    /// The keyspace named `name`, if the shape declares it.
    pub fn try_ks(&self, name: &str) -> Option<KeySpace> {
        match &self.backend {
            Backend::Native(db) => db.try_ks(name),
            Backend::Remote(_) => self
                .exposed
                .as_ref()
                .and_then(|keyspaces| keyspaces.get(name).copied()),
        }
    }
    /// Fails when a remote database stopped serving. A caller that answers from
    /// its own cache asks first, so it does not answer after a fail-stop.
    pub fn validate_cached_read(&self) -> Result<()> {
        match &self.backend {
            Backend::Native(_) => Ok(()),
            Backend::Remote(remote) => remote
                .db
                .validate_cached_read()
                .map_err(|e| call_error(&remote.db, e)),
        }
    }
    /// Native: persist the value WAL. Remote: the owners' durability barrier
    /// (`flush_durable`). Neither stores an index root: the hybrid index is
    /// persisted by its own byte-driven snapshot cadence or by
    /// `force_rebuild_control_region`, as native's `flush` leaves the control
    /// region alone.
    pub fn flush(&self) -> Result<()> {
        match &self.backend {
            Backend::Native(db) => {
                let _guard = self.write_gate();
                db.persist_value_wal_for_benchmark()
            }
            // Covers every version allocated before this call; commits that
            // start later keep running, as under native's flush.
            Backend::Remote(remote) => remote
                .db
                .flush_durable()
                .map_err(|e| call_error(&remote.db, e)),
        }
    }
    /// Waits until every write and batch that had its version before this call
    /// is confirmed: after it returns, a crash of the coordinator of a
    /// distributed database drops none of them. Call it before recording
    /// elsewhere that their work is done.
    ///
    /// No sync is run, so a power failure on a storage host can still lose them
    /// ([`Self::flush`] covers that). Writes that start during the call are not
    /// waited for and no write is delayed. On a native database it returns at
    /// once: it waits for nothing and guarantees nothing more there.
    ///
    /// # Errors
    /// The database stopped, or an earlier write was not confirmed within the
    /// outcome timeout.
    pub fn wait_confirmed_prefix(&self) -> Result<()> {
        match &self.backend {
            Backend::Native(_) => Ok(()),
            Backend::Remote(remote) => remote
                .db
                .wait_confirmed_prefix()
                .map_err(|e| call_error(&remote.db, e)),
        }
    }
    /// Native: rebuild the control region. Remote: the same forced snapshot
    /// over the coordinator's native index (every dirty cell flushed, one
    /// region stored). No write gate is taken.
    pub fn force_rebuild_control_region(&self) -> Result<()> {
        match &self.backend {
            Backend::Native(db) => db.force_rebuild_control_region().map(|_| ()),
            Backend::Remote(remote) => remote
                .db
                .force_rebuild_index()
                .map(|_| ())
                .map_err(|e| call_error(&remote.db, e)),
        }
    }
    /// Closes the database, as native's call of this name. A remote database
    /// shuts down cleanly and reports its failure.
    ///
    /// # Errors
    /// Fails when another `Arc` of this database is alive.
    pub fn wait_for_background_threads_to_finish(self: Arc<Self>) -> Result<()> {
        let db = Arc::try_unwrap(self)
            .map_err(|_| error("database still has live owners during shutdown"))?;
        match db.backend {
            Backend::Native(db) => {
                db.wait_for_background_threads_to_finish();
                Ok(())
            }
            Backend::Remote(remote) => remote.into_database()?.shutdown().map_err(remote_error),
        }
    }
    /// An iterator over the live entries of `ks`, as native's.
    pub fn iterator(self: &Arc<Self>, ks: KeySpace) -> DbIterator {
        match &self.backend {
            Backend::Native(db) => db.iterator(ks),
            Backend::Remote(remote) => iter::live_iterator(
                &remote.db,
                Arc::clone(&self.scan_records),
                Arc::clone(&remote.iterator_counters),
                ks,
            ),
        }
    }
    /// A held read view of everything acknowledged so far, as native
    /// `DbCheckpoint`. The remote backend drains the coordinator before it pins
    /// the published cut, as `RemoteDatabase::checkpoint` does: under `native`
    /// visibility an acknowledgement does not wait for the global floor, so
    /// only the drain puts every acknowledged write below the pinned cut.
    pub fn checkpoint(self: &Arc<Self>) -> Checkpoint {
        match &self.backend {
            Backend::Native(db) => Checkpoint::Native(db.checkpoint()),
            Backend::Remote(remote) => Checkpoint::Remote(iter::RemoteCheckpoint::new(
                Arc::clone(&remote.db),
                Arc::clone(&self.scan_records),
                Arc::clone(&remote.iterator_counters),
            )),
        }
    }
    /// The value cache and engine counters and the live reads submitted:
    /// `Some(None)` for the native backend. Never the outer `None`.
    pub fn try_remote_counters(
        &self,
    ) -> Option<
        Option<(
            super::remote_db::ReadCacheStats,
            super::storage::LocalDbStats,
            u64,
        )>,
    > {
        match &self.backend {
            Backend::Remote(remote) => Some(Some((
                remote.db.read_cache_stats(),
                remote.db.stats(),
                remote.db.live_read_submission_count(),
            ))),
            Backend::Native(_) => Some(None),
        }
    }
    /// The value cache counters per keyspace: `Some(None)` for the native
    /// backend. Never the outer `None`.
    pub fn try_remote_keyspace_cache_counters(
        &self,
    ) -> Option<
        Option<
            [super::remote_db::PerKeyspaceReadCacheStats; super::remote_db::KEYSPACE_COUNTER_COUNT],
        >,
    > {
        match &self.backend {
            Backend::Remote(remote) => Some(Some(remote.db.per_keyspace_read_cache_stats())),
            Backend::Native(_) => Some(None),
        }
    }
    /// Start relocation and return at once, as native does. A remote pass
    /// runs on the database's relocation worker without any write gate;
    /// requests made while one is queued or running coalesce into one pass.
    pub fn start_relocation(self: &Arc<Self>) -> Result<()> {
        let remote = match &self.backend {
            Backend::Native(db) => return db.start_relocation().map_err(error),
            Backend::Remote(remote) => remote,
        };
        let relocator = &remote.relocator;
        relocator.start().map_err(|cause| match cause {
            relocation::StartError::ShuttingDown => {
                error("relocation rejected: the database is shutting down")
            }
            relocation::StartError::WorkerStopped => {
                error("relocation worker stopped: a relocation filter panicked")
            }
        })
    }

    /// Removes every key of the cells from `from` to `to`, both included, as
    /// native's call of this name.
    pub fn drop_cells_in_range(
        self: &Arc<Self>,
        ks: KeySpace,
        from: &[u8],
        to: &[u8],
    ) -> Result<()> {
        if let Backend::Native(db) = &self.backend {
            let _guard = self
                .durable_native
                .load(Ordering::Relaxed)
                .then(|| self.write_gate());
            db.drop_cells_in_range(ks, from, to)?;
            return self.native_barrier();
        }
        // One singleton DropCells batch; remote writes take no gate. See
        // `drop_cells::drop_remote_cells`.
        self.drop_remote_cells(ks, from, to)
    }
}

/// A held read view of one backend; see [`Db::checkpoint`].
pub enum Checkpoint {
    Native(Arc<crate::checkpoint::DbCheckpoint>),
    Remote(iter::RemoteCheckpoint),
}
impl Checkpoint {
    /// An iterator over the entries of `ks` in this view.
    pub fn iterator(self, ks: KeySpace) -> DbIterator {
        match self {
            Self::Native(checkpoint) => checkpoint.iterator(ks),
            Self::Remote(checkpoint) => checkpoint.iterator(ks),
        }
    }
}
/// The native iterator over either backend: a native database, or the
/// coordinator index of a remote one (see `iter`).
pub use crate::iterators::db_iterator::DbIterator;
