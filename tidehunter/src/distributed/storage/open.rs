//! Creating a log and recovering it from its directory, and adopting a
//! compatible key shape.

use super::*;

impl PartitionLog {
    /// Check the durable live-stream selection without opening any WAL file.
    pub fn is_live_path(path: &Path) -> Result<bool, StorageError> {
        let marker = path.join(LIVE_REGISTRATION);
        let metadata = match fs::symlink_metadata(&marker) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        if !metadata.file_type().is_file()
            || metadata.len() != b"live-nvmeof-v1\n".len() as u64
            || fs::read(marker)? != b"live-nvmeof-v1\n"
        {
            return Err(StorageError::Invalid("invalid live WAL registration"));
        }
        Ok(true)
    }

    /// Create a new, explicitly named epoch directory. Never opens/replaces an
    /// existing directory. Parent must already exist. Registration is durable
    /// before this method returns and before any append is possible.
    pub fn create(
        path: &Path,
        config: PartitionConfig,
        shape: &KeyShape,
        metrics: Arc<Metrics>,
    ) -> Result<Self, StorageError> {
        Self::create_inner(path, config, shape, metrics, false)
    }

    fn create_inner(
        path: &Path,
        config: PartitionConfig,
        shape: &KeyShape,
        metrics: Arc<Metrics>,
        prewrite: bool,
    ) -> Result<Self, StorageError> {
        config.validate()?;
        let shape_yaml = shape
            .to_yaml()
            .map_err(|_| StorageError::Invalid("invalid key shape"))?;
        let registration = Registration {
            format: 5,
            config,
            shape_yaml,
        };
        // Deep copy canonical schema so callers cannot change a shared destroyed
        // flag after storage admission or mutate authority-eligible semantics.
        let shape = KeyShape::from_yaml(&registration.shape_yaml)
            .map_err(|_| StorageError::Invalid("invalid key shape"))?;
        let metadata = encode_metadata(&registration)?;
        fs::create_dir(path)?;
        let path = path.canonicalize()?;
        File::open(
            path.parent()
                .ok_or(StorageError::Invalid("missing parent"))?,
        )?
        .sync_all()?;
        let lock = DbLock::acquire(&path, Duration::ZERO)?;
        // An owner never writes frames through its WAL maps: frames arrive over
        // NVMe-oF into the target file and adoption/replay read with `pread`.
        // `MAP_POPULATE` would only pre-fault the writer fragment and its two
        // lookahead fragments of a freshly allocated WAL, so open without it.
        let wal = Wal::open_owner(&path, registration.config.layout(), metrics, prewrite)?;
        wal.persist_registered_files()?;
        install_metadata(&path, REGISTRATION, &metadata)?;
        let wal_root = WalRoot::new(&registration.config);
        wal_root.install(&path)?;
        let writer = wal.writer_after(None).map_err(StorageError::Wal)?;
        Ok(Self {
            hooks: Default::default(),
            state: Mutex::new(State {
                open_live_extent: None,
                next_live_extent: None,
                plain_lease: None,
                last_live_adoption: None,
                live: false,
                lifecycle: Lifecycle::Running,
                writer: Some(writer),
                wal_root: Some(Arc::new(wal_root)),
                appended_end: 0,
                durable_end: 0,
                progress: ProgressTail::default(),
                last_sequence: None,
                file_last_sequences: Default::default(),
                namespace_synced_file: None,
                prepared_file: None,
                poison: None,
                sealed: false,
                #[cfg(test)]
                stats: PartitionStats::default(),
                live_file_preparation: LiveFilePreparationStats::default(),
                hooks: Default::default(),
            }),
            durable_frontier: AtomicU64::new(0),
            replay_next: AtomicU64::new(u64::MAX),
            frontier: std::sync::OnceLock::new(),
            persistence: Mutex::new(()),
            read_admission: parking_lot::RwLock::new(true),
            serving_retirement: Mutex::new(()),
            live_read_pins: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            live_stream: false,
            recovery_hole: false,
            wal,
            layout: registration.config.layout(),
            registration,
            shape: ArcSwap::new(Arc::new(shape)),
            path,
            _lock: lock,
            _local_authority: None,
        })
    }

    /// Create an exclusively block-aligned external-write stream. Selection is
    /// persisted before the handle can be exposed to a target manager.
    pub(crate) fn create_live_with_prewrite(
        path: &Path,
        config: PartitionConfig,
        shape: &KeyShape,
        metrics: Arc<Metrics>,
        prewrite: bool,
    ) -> Result<Self, StorageError> {
        let max_frame = config
            .group_limits
            .max_encoded_bytes
            .checked_add(8)
            .and_then(|n| n.checked_next_multiple_of(LIVE_BLOCK_SIZE))
            .ok_or(StorageError::Capacity)?;
        if !config.fragment_bytes.is_multiple_of(BLOCK_BYTES)
            || !config.wal_file_bytes.is_multiple_of(BLOCK_BYTES)
            || config.wal_file_bytes > i64::MAX as u64
            || config.wal_file_bytes >= MAX_STREAM_END
            || max_frame >= (1 << 30)
            || max_frame as u64 > config.fragment_bytes
        {
            return Err(StorageError::Invalid("invalid live WAL geometry"));
        }
        let mut log = Self::create_inner(path, config, shape, metrics, prewrite)?;
        install_metadata(&log.path, LIVE_REGISTRATION, b"live-nvmeof-v1\n")?;
        log.state.lock().live = true;
        log.live_stream = true;
        Ok(log)
    }

    /// Durable end the WAL root records for this live stream, the witness a
    /// restart checks before any frame scan. Only a file seal advances it.
    pub(crate) fn live_synced_end(
        path: &Path,
        config: &PartitionConfig,
    ) -> Result<Option<u64>, StorageError> {
        if !path.join(wal_replay::ROOT).exists() {
            return Ok(None);
        }
        Ok(Some(wal_replay::WalRoot::open(path, config)?.synced_end))
    }

    /// Load a sealed stream, or scan an unsealed one from `start` and seal it.
    /// A live stream requires `live_revoked`: its writable targets are revoked
    /// and drained. The directory lock excludes local writers only; callers must
    /// not equate it with cluster fencing. `adopt` is first adopted as a
    /// compatible canonical shape: the stored registration must keep the same
    /// entries and may only be extended by appended keyspaces.
    pub(crate) fn recover_adopting(
        path: &Path,
        expected: &PartitionConfig,
        adopt: Option<&KeyShape>,
        metrics: Arc<Metrics>,
        live_revoked: bool,
        start: ScanStart,
    ) -> Result<Self, StorageError> {
        let live = Self::is_live_path(path)?;
        if live && !live_revoked {
            return Err(StorageError::Invalid(
                "live WAL recovery requires target revocation",
            ));
        }
        if live_revoked && !live {
            return Err(StorageError::Invalid("not a live WAL stream"));
        }
        expected.validate()?;
        let path = path.canonicalize()?;
        let lock = DbLock::acquire(&path, Duration::ZERO)?;
        let registration_path = path.join(REGISTRATION);
        if !registration_path.exists() && path.join(OLD_REGISTRATION).exists() {
            return Err(StorageError::Invalid(
                "obsolete partition registration format; recreate the experimental database",
            ));
        }
        let mut registration: Registration = read_metadata(&registration_path)?;
        if registration.format != 5 || registration.config != *expected {
            return Err(StorageError::Invalid(
                "registration differs from expected inventory/configuration",
            ));
        }
        if let Some(adopt) = adopt {
            adopt_registration_shape(&path, &mut registration, adopt)?;
        }
        let shape = KeyShape::from_yaml(&registration.shape_yaml)
            .map_err(|_| StorageError::Invalid("invalid stored key shape"))?;
        // WAL replay is the only history; a stream without its root is of an
        // older, unsupported format.
        if !path.join(wal_replay::ROOT).exists() {
            return Err(StorageError::Invalid(
                "unsupported legacy distributed mode on_disk: use archive/multi-design",
            ));
        }
        Self::recover_wal_replay(path, registration, shape, lock, metrics, live, start)
    }

    /// Adopt a compatible canonical shape without restarting the stream.
    /// The registration write is the durable commit point; hot paths load the
    /// new descriptor only after that write succeeds.
    pub(crate) fn adopt_shape(&self, shape: KeyShape) -> Result<(), StorageError> {
        let stored = self.shape.load_full();
        crate::distributed::shape_compat::prefix_extension(&stored, &shape)
            .map_err(|_| StorageError::Invalid("stream key shape differs"))?;
        let shape_yaml = shape
            .to_yaml()
            .map_err(|_| StorageError::Invalid("invalid key shape"))?;
        let stored_yaml = stored
            .to_yaml()
            .map_err(|_| StorageError::Invalid("invalid key shape"))?;
        if stored_yaml != shape_yaml {
            let registration = Registration {
                format: 5,
                config: self.registration.config.clone(),
                shape_yaml,
            };
            let metadata = encode_metadata(&registration)?;
            install_metadata(&self.path, REGISTRATION, &metadata).map_err(StorageError::from)?;
        }
        self.shape.store(Arc::new(shape));
        Ok(())
    }
}

/// Replace the stored shape of `registration` with a compatible canonical one;
/// the replacement is atomic and idempotent.
fn adopt_registration_shape(
    path: &Path,
    registration: &mut Registration,
    expected_shape: &KeyShape,
) -> Result<(), StorageError> {
    let stored = KeyShape::from_yaml(&registration.shape_yaml)
        .map_err(|_| StorageError::Invalid("invalid stored key shape"))?;
    crate::distributed::shape_compat::prefix_extension(&stored, expected_shape)
        .map_err(|_| StorageError::Invalid("registered key shape differs"))?;
    let shape_yaml = expected_shape
        .to_yaml()
        .map_err(|_| StorageError::Invalid("invalid key shape"))?;
    if registration.shape_yaml != shape_yaml {
        registration.shape_yaml = shape_yaml;
        let metadata = encode_metadata(registration)?;
        install_metadata(path, REGISTRATION, &metadata).map_err(StorageError::from)?;
    }
    Ok(())
}
