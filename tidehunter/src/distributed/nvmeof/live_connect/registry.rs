use super::*;

mod adopt;
mod intents;
mod reconcile;
mod removal;

/// Whether opening or reconciling the registry retires recorded controllers
/// or keeps one live controller per intent for the client pool to adopt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RegistryMode {
    /// Delete every recorded controller before returning. Commissioning and
    /// other admin-only users own no namespace I/O and must not inherit a
    /// previous process's controller.
    Retire,
    /// Keep the one live controller that matches a durable intent so a client
    /// pool can reuse it after an abrupt coordinator exit.
    Adopt,
}

/// Retirement outcome of one fresh recovery identity.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RecoveryRetirements {
    /// Controllers retired from intents that predate this registry process.
    pub retired: usize,
    /// Of those, controllers the pre-existing Adopt path would have adopted:
    /// the intent's target is compatible with the caller's and the controller
    /// was live, identity-verified and queue-geometry-verified.
    pub adoptable: usize,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Intent {
    pub(super) target: LiveConnectTarget,
    pub(super) host_nqn: String,
    pub(super) host_id: [u8; 16],
    /// Owner incarnation the controller was created against. `None` means the
    /// intent predates this field (or an admin/fixture connect); a recovery
    /// treats it as unknown and never adopts.
    #[serde(default)]
    pub(super) owner_incarnation: Option<[u8; 16]>,
}

impl Intent {
    /// Whether this intent was recorded for that controller identity.
    fn is_of(&self, target: &LiveConnectTarget, host_nqn: &str, host_id: [u8; 16]) -> bool {
        self.target.nqn == target.nqn && self.host_nqn == host_nqn && self.host_id == host_id
    }
}

/// A pre-existing intent kept by `enforce_adopt_budget` with the resources
/// its live controller consumes until the pool adopts or retires it.
struct KeptAdoptIntent {
    intent: Intent,
    resources: (u64, u64),
}

/// One controller whose sysfs identity matches an intent, read through a
/// pinned directory so a reused `nvmeN` number cannot be adopted.
struct ControllerMatch {
    name: String,
    directory: File,
    inode: u64,
    device: u64,
    instance: u32,
    state: String,
}

pub(super) struct RegistryInner {
    pub(super) directory: PathBuf,
    /// Controller sysfs root; injectable for fixture tests.
    pub(super) controller_root: PathBuf,
    /// systemd-udevd queue path; injectable for fixture tests.
    pub(super) udev_queue: PathBuf,
    pub(super) mode: RegistryMode,
    /// The keep-alive every connect through this registry requests.
    pub(super) keep_alive_tmo: u32,
    /// The fewest I/O queues a controller that asked for more may have. `None`:
    /// it must have the queues it asked for.
    pub(super) io_queue_floor: Option<u32>,
    pub(super) _lock: File,
    /// Subsystems limited to the default in-capsule size, see [`InlineGate`].
    pub(super) write_capped: Arc<Mutex<std::collections::HashSet<String>>>,
    pub(super) admission: Mutex<()>,
    pub(super) uncertain: AtomicBool,
    /// Controllers retired whose durable intent predates this registry
    /// process. A test proves by it that a reopen removed the controller the
    /// previous incarnation left; an intent this process created and then
    /// failed does not count.
    #[cfg(test)]
    pub(super) retired_leftover_controllers: std::sync::atomic::AtomicU64,
    /// Of the retired pre-existing controllers, those the Adopt path would
    /// have adopted. Only this count proves the reopen avoided the bug.
    #[cfg(test)]
    pub(super) retired_adoptable_leftovers: std::sync::atomic::AtomicU64,
    /// Intent paths this registry instance published. `retire_identity` uses
    /// it to keep its own failed connects out of the pre-restart count.
    /// Lock order: `admission`, then this set.
    own_intents: Mutex<std::collections::HashSet<PathBuf>>,
    /// Pre-existing intents this process adopted. Clean close retires only
    /// intents that were neither published nor adopted here.
    adopted_intents: Mutex<std::collections::HashSet<PathBuf>>,
    /// Pre-existing intents kept by `enforce_adopt_budget` whose live
    /// controllers are not yet adopted into the pool. Their resources count
    /// against the pool's RDMA budget until adopted or retired.
    kept_adopt_intents: Mutex<std::collections::HashMap<PathBuf, KeptAdoptIntent>>,
    pub(super) hooks: RegistryHooks,
}

#[derive(Clone)]
pub struct LiveConnectionRegistry {
    pub(super) inner: Arc<RegistryInner>,
}

/// A `flock` belongs to the open file description, which a forked child shares
/// until it execs; closing our descriptor would leave the lock held in that
/// window. `LOCK_UN` releases it on the shared description (the same rule
/// `NamespaceGuard::HeldLocks` applies to directory locks).
impl Drop for RegistryInner {
    fn drop(&mut self) {
        let _ = self._lock.unlock();
    }
}

impl LiveConnectionRegistry {
    /// Takes exclusive ownership of a private persistent directory and
    /// reconciles its durable intents before returning: `Retire` deletes every
    /// recorded controller, `Adopt` keeps the one live controller per intent.
    /// Host identities must be unique to this registry; authority open
    /// reconciles here before fencing the targets.
    ///
    /// The mode is a required argument: an admin-only registry must never adopt
    /// a controller it does not own.
    pub(crate) fn open(directory: &Path, mode: RegistryMode) -> io::Result<Self> {
        Self::open_with_keep_alive(
            directory,
            mode,
            crate::distributed::nvmeof::live_connect::KEEP_ALIVE_TMO_SECS,
            None,
        )
    }

    /// Opens a registry whose connects request `keep_alive_tmo`, derived from
    /// the configured resume budget. With `io_queue_floor`, a controller that
    /// asked for more queues than that, and that the host or target gave fewer,
    /// is kept down to the floor, also at the reconcile of this open.
    pub(crate) fn open_with_keep_alive(
        directory: &Path,
        mode: RegistryMode,
        keep_alive_tmo: u32,
        io_queue_floor: Option<u32>,
    ) -> io::Result<Self> {
        Self::open_rooted(
            directory,
            Path::new("/sys/class/nvme"),
            Path::new("/run/udev/queue"),
            mode,
            keep_alive_tmo,
            io_queue_floor,
        )
    }

    /// Every constructor ends here. Production passes the kernel paths above.
    pub(super) fn open_rooted(
        directory: &Path,
        controller_root: &Path,
        udev_queue: &Path,
        mode: RegistryMode,
        keep_alive_tmo: u32,
        io_queue_floor: Option<u32>,
    ) -> io::Result<Self> {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)?;
        let meta = std::fs::metadata(directory)?;
        if !meta.is_dir() || meta.mode() & 0o077 != 0 {
            return Err(invalid("connection registry must be private"));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(directory.join("lock"))?;
        lock.try_lock()?;
        let registry = Self {
            inner: Arc::new(RegistryInner {
                directory: directory.to_owned(),
                controller_root: controller_root.to_owned(),
                udev_queue: udev_queue.to_owned(),
                mode,
                keep_alive_tmo,
                io_queue_floor,
                _lock: lock,
                write_capped: Arc::default(),
                admission: Mutex::new(()),
                uncertain: AtomicBool::new(false),
                #[cfg(test)]
                retired_leftover_controllers: std::sync::atomic::AtomicU64::new(0),
                #[cfg(test)]
                retired_adoptable_leftovers: std::sync::atomic::AtomicU64::new(0),
                own_intents: Mutex::new(std::collections::HashSet::new()),
                adopted_intents: Mutex::new(std::collections::HashSet::new()),
                kept_adopt_intents: Mutex::new(std::collections::HashMap::new()),
                hooks: Default::default(),
            }),
        };
        registry.reconcile()?;
        Ok(registry)
    }

    pub(super) fn adopts(&self) -> bool {
        self.inner.mode == RegistryMode::Adopt
    }

    /// The keep-alive every connect through this registry requests.
    pub(crate) fn keep_alive_tmo(&self) -> u32 {
        self.inner.keep_alive_tmo
    }

    pub(crate) fn connect(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<(LiveController, LiveNamespaceBinding)> {
        LiveController::connect(
            self,
            target,
            host_nqn,
            host_id,
            access,
            owner_incarnation,
            deadline,
        )
    }
    /// Whether the next controller of the subsystem is to be capped: its last
    /// one died in the in-capsule probe.
    pub(super) fn write_capped(&self, nqn: &str) -> io::Result<bool> {
        Ok(self
            .inner
            .write_capped
            .lock()
            .map_err(|_| io::Error::other("in-capsule probe state poisoned"))?
            .contains(nqn))
    }

    /// Connect and verify the controller alone, for admin-only users such as
    /// the commissioning write-protect path.
    pub(crate) fn connect_controller(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<LiveController> {
        LiveController::connect_controller(
            self,
            target,
            host_nqn,
            host_id,
            owner_incarnation,
            deadline,
        )
    }
}
