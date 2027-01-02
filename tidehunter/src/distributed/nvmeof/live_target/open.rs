//! Opening the manager: the state directory and its identity, the scope lock
//! and the commissioning of host and ports.
use super::*;
use crate::distributed::nvmeof::live_namespace::transport_name;

/// The configfs attributes a port publishes, by name.
type PortAttributes = [(&'static str, String); 4];

/// Exclusive, non-blocking ownership of one configfs scope. A second process
/// with the same database and partition cannot scan or delete this owner's
/// objects.
pub(super) fn acquire_scope_lock(configfs: &Path, scope: &str, fixture: bool) -> io::Result<File> {
    let name = format!("tidehunter-nvmet-{scope}.lock");
    let directory = if fixture {
        let directory = configfs.join(".locks");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&directory)
            .map_err(|e| path_error("create configfs lock directory", &directory, e))?;
        directory
    } else {
        PathBuf::from("/run/lock")
    };
    let path = directory.join(name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&path)
        .map_err(|e| path_error("open configfs scope lock", &path, e))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("another live target owns configfs scope {scope}"),
        )),
        Err(fs::TryLockError::Error(error)) => Err(path_error("lock configfs scope", &path, error)),
    }
}

/// Read the registry identity and the sealed-marker directory identity, which
/// are written together once when the state directory is created.
pub(super) fn read_target_id(
    state_dir: &Path,
    fixture: bool,
) -> io::Result<Option<([u8; 16], u64, u64)>> {
    let path = state_dir.join(TARGET_ID);
    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(path_error("open target identity", &path, error)),
    };
    let meta = file.metadata()?;
    if !meta.is_file()
        || meta.len() != 32
        || (!fixture && (meta.uid() != 0 || meta.mode() & 0o077 != 0))
    {
        return Err(invalid("invalid target identity file"));
    }
    let mut bytes = [0; 32];
    file.read_exact(&mut bytes)
        .map_err(|e| path_error("read target identity", &path, e))?;
    let mut id = [0; 16];
    id.copy_from_slice(&bytes[..16]);
    if id == [0; 16] {
        return Err(invalid("invalid target identity file"));
    }
    let device = u64::from_le_bytes(
        bytes[16..24]
            .try_into()
            .map_err(|_| invalid("invalid target identity file"))?,
    );
    let inode = u64::from_le_bytes(
        bytes[24..32]
            .try_into()
            .map_err(|_| invalid("invalid target identity file"))?,
    );
    Ok(Some((id, device, inode)))
}

/// Write the identity once, at state-directory creation: a temporary file is
/// synced, renamed, and its directory synced.
pub(super) fn create_target_id(
    state_dir: &Path,
    directory: &File,
    sealed_device: u64,
    sealed_inode: u64,
) -> io::Result<[u8; 16]> {
    let id = random_id()?;
    let temp = state_dir.join(".target-id.pending");
    let path = state_dir.join(TARGET_ID);
    let mut bytes = [0; 32];
    bytes[..16].copy_from_slice(&id);
    bytes[16..24].copy_from_slice(&sealed_device.to_le_bytes());
    bytes[24..32].copy_from_slice(&sealed_inode.to_le_bytes());
    let result = (|| {
        let mut output = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&temp)
            .map_err(|e| path_error("open pending target identity", &temp, e))?;
        output
            .write_all(&bytes)
            .and_then(|()| output.sync_all())
            .map_err(|e| path_error("write pending target identity", &temp, e))?;
        fs::rename(&temp, &path).map_err(|e| path_error("publish target identity", &path, e))?;
        directory
            .sync_all()
            .map_err(|e| path_error("sync target state directory", state_dir, e))
    })();
    match result {
        Ok(()) => Ok(id),
        Err(error) => {
            let _ = fs::remove_file(&temp);
            Err(error)
        }
    }
}

pub(super) fn open_sealed_directory(path: &Path, fixture: bool) -> io::Result<File> {
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|e| path_error("open sealed marker directory", path, e))?;
    let meta = directory
        .metadata()
        .map_err(|e| path_error("inspect sealed marker directory", path, e))?;
    if !meta.is_dir() || (!fixture && (meta.uid() != 0 || meta.mode() & 0o077 != 0)) {
        return Err(invalid("invalid sealed marker directory"));
    }
    Ok(directory)
}

impl LiveTargetManager {
    pub fn open(config: LiveTargetConfig) -> io::Result<Self> {
        check_configfs()?;
        check_path(&config.state_dir, true)?;
        Self::open_inner(
            config,
            PathBuf::from(CONFIGFS),
            false,
            None,
            hooks::Hooks::default(),
        )
    }

    /// Reopen an already registered node; absence or replacement is fatal.
    pub fn open_existing(
        config: LiveTargetConfig,
        expected: LiveTargetIdentity,
    ) -> io::Result<Self> {
        check_configfs()?;
        check_path(&config.state_dir, true)?;
        Self::open_inner(
            config,
            PathBuf::from(CONFIGFS),
            false,
            Some(expected),
            hooks::Hooks::default(),
        )
    }

    pub(super) fn open_inner(
        config: LiveTargetConfig,
        configfs: PathBuf,
        fixture: bool,
        expected: Option<LiveTargetIdentity>,
        hooks: hooks::Hooks,
    ) -> io::Result<Self> {
        Self::open_inner_mode(config, configfs, fixture, expected, true, hooks)
    }

    /// `setup = false` reconciles the scope but never creates the host, ports
    /// or commissioning objects again.
    pub(super) fn open_inner_mode(
        config: LiveTargetConfig,
        configfs: PathBuf,
        fixture: bool,
        expected: Option<LiveTargetIdentity>,
        setup: bool,
        hooks: hooks::Hooks,
    ) -> io::Result<Self> {
        validate_config(&config)?;
        let scope = owner_scope(&config.host_nqn)?.to_owned();
        let lock_scope = scope
            .strip_prefix(NQN_PREFIX)
            .ok_or_else(|| invalid("invalid target configuration"))?;
        let lock = DbLock::acquire(&config.state_dir, Duration::ZERO)
            .map_err(|e| path_error("lock target state directory", &config.state_dir, e))?;
        let scope_lock = acquire_scope_lock(&configfs, lock_scope, fixture)?;
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&config.state_dir)
            .map_err(|e| path_error("open target state directory", &config.state_dir, e))?;
        let dir_meta = directory
            .metadata()
            .map_err(|e| path_error("inspect target state directory", &config.state_dir, e))?;
        if expected.is_some_and(|e| {
            e.directory_device != dir_meta.dev()
                || e.directory_inode != dir_meta.ino()
                || e.registry_id == [0; 16]
        }) {
            return Err(invalid("target state directory identity changed"));
        }
        let legacy = config.state_dir.join(LEGACY_STATE);
        if fs::symlink_metadata(&legacy).is_ok() {
            return Err(invalid(
                "unsupported legacy live target journal live-target.json: shut the owner down with protocol 35 (ShutdownLiveTarget), then remove the live-target state directory",
            ));
        }
        let sealed_path = config.state_dir.join("sealed");
        let inspect = |sealed: &File| {
            sealed
                .metadata()
                .map_err(|e| path_error("inspect sealed marker directory", &sealed_path, e))
        };
        let (registry_id, sealed_directory, sealed_meta) =
            match read_target_id(&config.state_dir, fixture)? {
                Some((registry_id, sealed_device, sealed_inode)) => {
                    let sealed = open_sealed_directory(&sealed_path, fixture)?;
                    let meta = inspect(&sealed)?;
                    if meta.dev() != sealed_device || meta.ino() != sealed_inode {
                        return Err(invalid("sealed marker directory identity changed"));
                    }
                    (registry_id, sealed, meta)
                }
                None => {
                    if expected.is_some() {
                        return Err(invalid("target state directory identity changed"));
                    }
                    // A crashed first open may have created the directory before
                    // any namespace was exposed. No marker can be owed then, so
                    // reuse it only if it is a real, empty directory.
                    if fs::symlink_metadata(&sealed_path).is_ok() {
                        let empty = fs::symlink_metadata(&sealed_path).is_ok_and(|m| m.is_dir())
                            && fs::read_dir(&sealed_path)
                                .is_ok_and(|mut entries| entries.next().is_none());
                        if !empty {
                            return Err(invalid("sealed marker directory identity changed"));
                        }
                    } else {
                        fs::DirBuilder::new()
                            .mode(0o700)
                            .create(&sealed_path)
                            .map_err(|e| {
                                path_error("create sealed marker directory", &sealed_path, e)
                            })?;
                        directory.sync_all().map_err(|e| {
                            path_error("sync target state directory", &config.state_dir, e)
                        })?;
                    }
                    let sealed = open_sealed_directory(&sealed_path, fixture)?;
                    let meta = inspect(&sealed)?;
                    let registry_id =
                        create_target_id(&config.state_dir, &directory, meta.dev(), meta.ino())?;
                    (registry_id, sealed, meta)
                }
            };
        if expected.is_some_and(|e| e.registry_id != registry_id) {
            return Err(invalid("target state directory identity changed"));
        }
        // Markers a dead process staged and never named.
        for entry in fs::read_dir(&sealed_path)
            .map_err(|e| path_error("read sealed marker directory", &sealed_path, e))?
        {
            let entry = entry?;
            if entry
                .file_name()
                .as_bytes()
                .starts_with(PENDING_MARKER.as_bytes())
            {
                fs::remove_file(entry.path())?;
            }
        }
        let mut manager = Self {
            configfs,
            config,
            scope,
            registry_id,
            directory,
            sealed_directory,
            sealed_device: sealed_meta.dev(),
            sealed_inode: sealed_meta.ino(),
            exports: Vec::new(),
            unpublished: BTreeSet::new(),
            superseded: BTreeSet::new(),
            pins: HashMap::new(),
            poisoned: None,
            fixture,
            stats: LiveTargetStats {
                fixture_only: fixture,
                ..LiveTargetStats::default()
            },
            commissioning: None,
            _lock: lock,
            _scope_lock: scope_lock,
            hooks,
        };
        // Disconnect local controllers of a previous process before any
        // namespace is drained or removed.
        if !fixture {
            let path = manager.config.state_dir.join(COMMISSIONING_DIRECTORY);
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => manager.directory.sync_all()?,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
                Err(e) => return Err(path_error("create commissioning directory", &path, e)),
            }
            check_path(&path, true)?;
            manager.commissioning =
                Some(LiveConnectionRegistry::open(&path, RegistryMode::Retire)?);
        }
        // Old writable capabilities are never re-enabled: seal every enabled
        // namespace, drain it, and remove every scoped object.
        manager.reconcile()?;
        if setup {
            manager.setup()?;
        }
        Ok(manager)
    }

    pub(super) fn setup(&mut self) -> io::Result<()> {
        let host = PathBuf::from("hosts").join(&self.config.host_nqn);
        let private = PathBuf::from("hosts").join(self.commissioning_host());
        let public_port = PathBuf::from("ports").join(self.config.port_id.to_string());
        let private_port =
            PathBuf::from("ports").join(self.config.commissioning_port_id.to_string());
        for p in [&host, &private, &public_port, &private_port] {
            self.create_dir(p)?;
        }
        for (port_id, attributes) in self.ports()? {
            let port = PathBuf::from("ports").join(port_id.to_string());
            for (key, value) in attributes {
                self.put(&port.join(key), &value)?;
            }
        }
        if matches!(self.config.transport, NvmeofTransport::Rdma) {
            self.raise_inline_data_size(&public_port)?;
        }
        Ok(())
    }

    /// Both ports of this owner with the attributes they publish, the public
    /// one first.
    pub(super) fn ports(&self) -> io::Result<[(u16, PortAttributes); 2]> {
        let address = self
            .config
            .address
            .parse::<IpAddr>()
            .map_err(|_| invalid("invalid address"))?;
        let family = match address {
            IpAddr::V4(_) => "ipv4",
            IpAddr::V6(_) => "ipv6",
        };
        let attributes = |transport: &str, family: &str, address: String, service: u16| {
            [
                ("addr_trtype", transport.to_owned()),
                ("addr_adrfam", family.to_owned()),
                ("addr_traddr", address),
                ("addr_trsvcid", service.to_string()),
            ]
        };
        Ok([
            (
                self.config.port_id,
                attributes(
                    transport_name(self.config.transport),
                    family,
                    address.to_string(),
                    self.config.service,
                ),
            ),
            (
                self.config.commissioning_port_id,
                attributes(
                    "tcp",
                    "ipv4",
                    "127.0.0.1".to_owned(),
                    self.config.commissioning_service,
                ),
            ),
        ])
    }

    /// The port must not be enabled yet. A kernel that refuses the value keeps
    /// its default and the port still comes up.
    pub(super) fn raise_inline_data_size(&self, port: &Path) -> io::Result<()> {
        let path = self.full(&port.join("param_inline_data_size"))?;
        self.hooks.configfs_step(self.fixture)?;
        if let Err(error) = write_attribute(&path, RDMA_INLINE_DATA_SIZE) {
            eprintln!(
                "nvmet rdma port {}: keeps the default in-capsule size: {error}",
                self.config.port_id
            );
        }
        Ok(())
    }
}
