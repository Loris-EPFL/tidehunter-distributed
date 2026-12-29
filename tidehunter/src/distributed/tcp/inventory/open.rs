//! Opening a node: its durable ledger, live target and streams.

use super::*;

/// Database drop: the persisted target marker of one database root, or
/// `None` when it does not exist. A non-regular file is corruption.
pub(in crate::distributed::tcp) fn read_live_target_marker(
    root: &Path,
) -> Result<
    Option<(
        crate::distributed::nvmeof::LiveTargetConfig,
        crate::distributed::nvmeof::live_target::LiveTargetIdentity,
    )>,
    TcpError,
> {
    let marker = root.join(LIVE_TARGET_CONFIG);
    match fs::symlink_metadata(&marker) {
        Ok(metadata) if metadata.file_type().is_file() => {
            let saved: LiveTargetMarker = read_metadata(&marker).map_err(|error| {
                TcpError::with_kind(
                    io::ErrorKind::InvalidData,
                    format!("live target marker {}: {error}", marker.display()),
                )
            })?;
            Ok(Some((saved.config, saved.identity)))
        }
        Ok(_) => Err(TcpError::with_kind(
            io::ErrorKind::InvalidData,
            "live target configuration is not a regular file",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

impl NodeInventory {
    pub(in crate::distributed::tcp) fn persisted_high_water(
        config: &NodeConfig,
    ) -> Result<u64, TcpError> {
        let manifest = generations::read_manifest(&config.root.join(MANIFEST))?;
        let shape = config
            .validated_shape()?
            .to_yaml()
            .map_err(TcpError::component)?;
        generations::validate_manifest(&manifest, &config.partition, &shape)?;
        Ok(manifest.highest_fenced_generation)
    }

    pub(in crate::distributed::tcp) fn open_with_mode(
        mut config: NodeConfig,
        metrics: Arc<Metrics>,
        mode: OpenMode,
    ) -> Result<Self, TcpError> {
        let shape = config.validated_shape()?;
        config.shape_yaml = shape.to_yaml().map_err(TcpError::component)?;
        if mode == OpenMode::Prepare {
            match fs::create_dir(&config.root) {
                Ok(()) => {
                    File::open(
                        config
                            .root
                            .parent()
                            .filter(|p| !p.as_os_str().is_empty())
                            .unwrap_or(Path::new(".")),
                    )?
                    .sync_all()?;
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
            }
        }
        directory(&config.root)?;
        config.root = config.root.canonicalize()?;
        let lock = Arc::new(DbLock::acquire(&config.root, Duration::ZERO)?);
        reject_legacy_owner_state(&config.root)?;
        let manifest_path = config.root.join(MANIFEST);
        let mut manifest = match fs::symlink_metadata(&manifest_path) {
            Ok(metadata) if metadata.file_type().is_file() => {
                generations::read_manifest(&manifest_path)?
            }
            Ok(_) => return Err(TcpError::new("node manifest is not a regular file")),
            Err(error) if mode == OpenMode::Ready && error.kind() == io::ErrorKind::NotFound => {
                return Err(TcpError::with_kind(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Ready owner inventory ledger is missing: {}",
                        manifest_path.display()
                    ),
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                for entry in fs::read_dir(&config.root)? {
                    let entry = entry?;
                    if !entry.file_type()?.is_file()
                        || (entry.file_name() != "LOCK"
                            && entry.file_name() != format!(".{MANIFEST}.pending").as_str())
                    {
                        return Err(TcpError::new("missing node inventory beside existing data"));
                    }
                }
                let manifest = generations::new_manifest(&config);
                persist(&config.root, &manifest)?;
                manifest
            }
            Err(error) => return Err(error.into()),
        };
        generations::validate_manifest(&manifest, &config.partition, &config.shape_yaml)?;
        if manifest.shape_yaml != config.shape_yaml {
            manifest.shape_yaml = config.shape_yaml.clone();
        }
        // Hold the node lock before revoking capabilities: another process
        // must never revoke a currently running owner's namespaces.
        let mut live_target = {
            let marker = config.root.join(LIVE_TARGET_CONFIG);
            match fs::symlink_metadata(&marker) {
                Ok(metadata) if metadata.file_type().is_file() => {
                    let saved: LiveTargetMarker =
                        read_metadata(&marker).map_err(TcpError::component)?;
                    if config.live_target.as_ref() != Some(&saved.config) {
                        return Err(TcpError::new(
                            "live target configuration required and must match persisted configuration",
                        ));
                    }
                    let manager = target_open::open(saved.config, Some(saved.identity))
                        .map_err(TcpError::component)?;
                    Some(manager)
                }
                Ok(_) => {
                    return Err(TcpError::new(
                        "live target configuration is not a regular file",
                    ));
                }
                Err(error)
                    if mode == OpenMode::Ready && error.kind() == io::ErrorKind::NotFound =>
                {
                    return Err(TcpError::with_kind(
                        io::ErrorKind::InvalidData,
                        format!(
                            "Ready owner live target identity marker is missing: {}",
                            marker.display()
                        ),
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    for epoch in &manifest.epochs {
                        if matches!(epoch.state, EpochState::Active | EpochState::Sealed)
                            && PartitionLog::is_live_path(&epoch_path(&config.root, epoch.epoch))
                                .map_err(TcpError::component)?
                        {
                            return Err(TcpError::new(
                                "live WAL target identity marker is missing",
                            ));
                        }
                    }
                    if let Some(target_config) = config.live_target.clone() {
                        // The host slot's target directory is created only after the
                        // owner inventory has reached its first durable image.
                        super::host::prepare_host_target(&config.root, &target_config)?;
                        let manager = target_open::open(target_config.clone(), None)
                            .map_err(TcpError::component)?;
                        let saved = LiveTargetMarker {
                            config: target_config,
                            identity: manager.identity().map_err(TcpError::component)?,
                        };
                        install_metadata(
                            &config.root,
                            LIVE_TARGET_CONFIG,
                            &encode_metadata(&saved).map_err(TcpError::component)?,
                        )
                        .map_err(TcpError::component)?;
                        Some(manager)
                    } else {
                        None
                    }
                }
                Err(error) => return Err(error.into()),
            }
        };
        // A live WAL file that is already empty or overlong is corrupt before
        // the target open seals it; refuse it with its named cause so the
        // recovery scan never meets a bare short read.
        for epoch in &manifest.epochs {
            if matches!(epoch.state, EpochState::Active | EpochState::Sealed) {
                let path = epoch_path(&config.root, epoch.epoch);
                if PartitionLog::is_live_path(&path).map_err(TcpError::component)? {
                    let expected = partition_at(&config.partition, epoch.epoch);
                    let synced = PartitionLog::live_synced_end(&path, &expected)
                        .map_err(TcpError::component)?;
                    crate::distributed::nvmeof::live_target::verify_live_epoch_sizes(
                        &path,
                        expected.wal_file_bytes,
                        synced,
                    )
                    .map_err(TcpError::component)?;
                }
            }
        }
        // A durably intended trim names the only directory open accepts without
        // a ledger entry. Finish it before any log is recovered or published.
        generations::resume_trim(&config.root, &mut manifest, live_target.as_mut())?;
        for entry in fs::read_dir(&config.root)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(name) = name.to_str().filter(|name| name.starts_with("epoch_")) {
                let matching = manifest
                    .epochs
                    .iter()
                    .any(|e| name == format!("epoch_{:016x}", e.epoch));
                if !matching || !entry.file_type()?.is_dir() {
                    return Err(TcpError::new("unregistered node epoch directory"));
                }
            }
        }
        let mut logs = BTreeMap::new();
        let mut unrecovered_unsynced_bytes = 0;
        for epoch in &mut manifest.epochs {
            match epoch.state {
                EpochState::Preparing => epoch.state = EpochState::Abandoned,
                EpochState::Active | EpochState::Sealed => {
                    let path = epoch_path(&config.root, epoch.epoch);
                    directory(&path)?;
                    let active = epoch.state == EpochState::Active;
                    if PartitionLog::is_live_path(&path).map_err(TcpError::component)? {
                        let target = live_target.as_mut().ok_or_else(|| {
                            TcpError::new(
                                "live WAL recovery requires its configured target manager",
                            )
                        })?;
                        // Manager::open already synchronously revoked and drained
                        // the persisted targets while the root lock was held. The
                        // marker identity is checked before any WAL read, so a
                        // truncated or replaced backing file names its cause.
                        target
                            .verify_live_epoch(&path, active)
                            .map_err(TcpError::component)?;
                    }
                    // An unsealed stream is scanned at the next fence, from the
                    // start its coordinator names. Until then it has no log and
                    // every request for it fails.
                    if active && !path.join(SEAL).try_exists().map_err(TcpError::component)? {
                        unrecovered_unsynced_bytes = PartitionLog::stored_unsynced_bytes_bound(
                            &path,
                            &partition_at(&config.partition, epoch.epoch),
                        )
                        .map_err(TcpError::component)?;
                        continue;
                    }
                    let log = recover_epoch(
                        &config.root,
                        &config.partition,
                        epoch.epoch,
                        &shape,
                        metrics.clone(),
                        ScanStart::default(),
                        lock.clone(),
                    )?;
                    logs.insert(epoch.epoch, log);
                    epoch.state = EpochState::Sealed;
                }
                EpochState::Abandoned => {}
            }
        }
        // Restart never resumes an old logical counter/writer epoch: its
        // streams are sealed, or stay unopened until a fence seals them.
        persist(&config.root, &manifest)?;
        // Finish any durable archive retirement cleanup left by a previous
        // owner. The live target reconcile above already removed every owned
        // namespace, so namespace removal is durable; unlink the pending files,
        // remove their sealed markers, and clear cleanup_pending. The ledger
        // limits this to archive retirements so current-generation retirement
        // tombstones remain for the trim path.
        let ledger_path = config.root.join(ARCHIVE_RETIREMENT_PENDING);
        let ledger = match fs::symlink_metadata(&ledger_path) {
            Ok(_) => Some(
                read_metadata::<ArchiveRetirementLedger>(&ledger_path)
                    .map_err(TcpError::component)?,
            ),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(TcpError::component(error)),
        };
        if let Some(ledger) = ledger {
            for log in logs.values() {
                let generation = log.config().inventory.epoch;
                let pending: Vec<_> = log
                    .pending_file_retirements()
                    .into_iter()
                    .filter(|entry| {
                        let file_index = entry.start / config.partition.wal_file_bytes;
                        ledger.victims.contains(&(generation, file_index))
                    })
                    .collect();
                if pending.is_empty() {
                    continue;
                }
                retirement::finish_pending_files(live_target.as_mut(), log, &pending)?;
                log.clear_retirement_cleanup(&pending)
                    .map_err(TcpError::component)?;
            }
            fs::remove_file(&ledger_path).map_err(TcpError::component)?;
            File::open(&config.root)?.sync_all()?;
        }
        let readers = Arc::new(RwLock::new(ReaderAuthority {
            partition: config.partition.partition,
            ..ReaderAuthority::default()
        }));
        Ok(Self {
            config,
            shape,
            manifest,
            logs,
            health: health::Health::new(),
            terminal: Arc::new(AtomicBool::new(false)),
            persistence_failed: Arc::new(AtomicBool::new(false)),
            readers,
            metrics,
            incarnation: super::durable_progress::new_incarnation()?,
            revision: 0,
            unrecovered_unsynced_bytes,
            hooks: hooks::Hooks::default(),
            value_wal_unlinks: 0,
            file_maintenance: FileMaintenanceStats::default(),
            live_target_configured: live_target.is_some(),
            archive_budget:
                crate::distributed::nvmeof::target_accounting::ArchiveBudget::of_export(
                    live_target.as_ref().map(|target| target.export()),
                )
                .map_err(TcpError::component)?,
            lifecycle: Arc::new(Mutex::new(live_target)),
            live_shutdown: false,
            retired_prewrite_bytes: 0,
            retired_prewrite_ns: 0,
            retired_prewrite_files: 0,
            inline_exports: LiveInlineExportStats::default(),
            live_bindings: BTreeMap::new(),
            live_archive: None,
            fenced_archive_files: None,
            pending_archive_revoke: Vec::new(),
            write_geometry: None,
            live_pins: BTreeMap::new(),
            lock,
        })
    }
}

/// Fail before any mutation if this owner root holds state of a removed mode:
/// admissions of the sealed-export registry, or a live target marker written
/// before the removal of the `spdk` and `export_mode` keys. An empty sealed
/// registry holds nothing and is ignored. No compatibility path exists.
fn reject_legacy_owner_state(root: &Path) -> Result<(), TcpError> {
    #[derive(Deserialize)]
    struct ExportLeases {
        #[serde(default)]
        entries: Vec<serde_yaml::Value>,
        #[serde(default)]
        epoch_pins: Vec<serde_yaml::Value>,
    }
    #[derive(Deserialize)]
    struct Marker {
        config: serde_yaml::Mapping,
    }
    let legacy = |mode: &str| {
        TcpError::new(format!(
            "unsupported legacy distributed mode {mode}: use archive/multi-design"
        ))
    };
    let present = |path: &Path| match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(TcpError::from(error)),
    };
    let leases = root.join(LEGACY_EXPORT_LEASES);
    if present(&leases)? {
        let leases: ExportLeases = read_metadata(&leases).map_err(TcpError::component)?;
        if !leases.entries.is_empty() || !leases.epoch_pins.is_empty() {
            return Err(legacy("sealed_export"));
        }
    }
    let marker = root.join(LIVE_TARGET_CONFIG);
    if present(&marker)? {
        let marker: Marker = read_metadata(&marker).map_err(TcpError::component)?;
        if marker
            .config
            .get("spdk")
            .is_some_and(|spdk| !spdk.is_null())
        {
            return Err(legacy("spdk"));
        }
        match marker
            .config
            .get("export_mode")
            .map(serde_yaml::Value::as_str)
        {
            Some(Some(mode @ ("on_demand" | "per_file"))) => return Err(legacy(mode)),
            Some(_) => return Err(legacy("pre_refactor_live_target_marker")),
            None if marker.config.contains_key("spdk") => {
                return Err(legacy("pre_refactor_live_target_marker"));
            }
            None => {}
        }
    }
    Ok(())
}
