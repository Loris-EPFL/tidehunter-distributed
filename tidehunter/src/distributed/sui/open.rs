//! Opening either backend.

use super::*;

impl Db {
    /// Opens a native database, as `Db::open`.
    pub fn open_native(
        path: &Path,
        shape: KeyShape,
        config: Arc<Config>,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>> {
        let db = NativeDb::open(path, shape, config, metrics)?;
        let shape = NativeDb::load_key_shape(path)?;
        Ok(Self::new(Backend::Native(db), shape, None))
    }
    /// Opens a coordinated remote database with metrics built from the index
    /// configuration, as native `Db::open` is given them by its caller: the
    /// `metrics_enabled` row of the index section decides whether this open
    /// collects, and the handles go to a registry private to this database.
    ///
    /// Callers that own a registry use
    /// [`Self::open_remote_with_metrics`] instead, so every index, read and
    /// flusher counter lands in their registry.
    pub fn open_remote(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
    ) -> Result<Arc<Self>> {
        let metrics =
            Metrics::new_in_enabled(&prometheus::Registry::new(), config.index.metrics_enabled);
        Self::open_remote_with_metrics(path, shape, config, metrics)
    }

    /// [`Self::open_remote`] with the caller's metrics, exactly as native
    /// `Db::open` takes them: the caller builds them from its registry, and the
    /// coordinator's index, read and flusher counters land there. The adapter's
    /// own counters are separate: [`Self::try_visit_timing_metrics`] and
    /// [`Self::register_nvmeof_metrics`].
    pub fn open_remote_with_metrics(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>> {
        Self::open_remote_inner(path, shape, config, |path, shape, config| {
            RemoteDatabase::open(path, shape, config, metrics)
        })
    }
    pub(super) fn open_remote_inner(
        path: &Path,
        shape: KeyShape,
        config: RemoteDatabaseConfig,
        open: impl FnOnce(
            &Path,
            &KeyShape,
            RemoteDatabaseConfig,
        ) -> std::result::Result<
            RemoteDatabase,
            crate::distributed::storage::LocalDbError,
        >,
    ) -> Result<Arc<Self>> {
        let mut db = open(path, &shape, config).map_err(remote_error)?;
        let shape = db.key_shape().clone();
        let exposed = db.exposed_keyspaces().clone();
        db.configure_sui_read_cache();
        let db = Arc::new(ConcurrentRemoteDatabase::new(db).map_err(remote_error)?);
        let relocator =
            relocation::RemoteRelocator::start_worker(Arc::clone(&db)).map_err(DbError::from)?;
        // The retained-generation table is at or above 75 % of its bound: ask
        // relocation for a pass now instead of waiting for the caller's, so old
        // generations retire (and the next open can trim them) long before the
        // hard bound refuses an open. Coalesces with a queued pass. `start` fails
        // only for a worker that already ended (a filter panic in an earlier
        // pass, impossible before the first pass of a fresh worker) or one that
        // is shutting down; the relocator is then unusable and every later
        // `start_relocation` would fail the same way, so failing the open is
        // exact, not a refused hint.
        if db.stream_pressure().is_soft() {
            relocator.start().map_err(|cause| {
                error(format!("priority relocation request at open: {cause:?}"))
            })?;
        }
        let cut_below_confirmed = db.recovery_stats().cut_below_confirmed;
        Ok(Self::new(
            Backend::Remote(Remote {
                relocator,
                db,
                cut_below_confirmed,
                write_commit_errors: AtomicU64::new(0),
                latched_skips: Arc::new(AtomicU64::new(0)),
                iterator_metrics: Arc::new(iter::IteratorScanMetrics::default()),
            }),
            shape,
            Some(exposed),
        ))
    }
    fn new(
        backend: Backend,
        shape: KeyShape,
        exposed: Option<HashMap<String, KeySpace>>,
    ) -> Arc<Self> {
        let engine_ops = match &backend {
            Backend::Native(_) => None,
            Backend::Remote(remote) => Some(EngineOpMetrics::new(
                remote.db.hybrid_table().metrics(),
                &shape,
            )),
        };
        Arc::new(Self {
            backend,
            shape,
            exposed,
            engine_ops,
            writes: RwLock::new(()),
            write_gate_wait: Stage::default(),
            durable_native: AtomicBool::new(false),
            operations: ShardedCounter::new(),
            read_calls: ShardedCounter::new(),
            read_keys: ShardedCounter::new(),
            scan_records: Arc::new(AtomicU64::new(0)),
        })
    }
}
