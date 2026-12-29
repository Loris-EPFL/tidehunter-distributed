//! Constructors, observers and arming methods that only tests call.

use super::*;

pub(crate) fn resolve_namespace_fixture_for_test(
    controller_root: PathBuf,
    block_root: PathBuf,
    target: LiveConnectTarget,
    namespace_watch: NamespaceWatchFactory,
    test_binding_file: PathBuf,
    deadline: Instant,
) -> io::Result<LiveNamespaceBinding> {
    let controller = controller_root.join("nvme7");
    let directory = File::open(&controller)?;
    let metadata = directory.metadata()?;
    let (expected_nsid, expected_uuid) = (target.nsid, target.uuid);
    let resolver = LiveNamespaceResolver {
        target,
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        name: "nvme7".into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root,
        block_root,
        udev_queue: PathBuf::from("/nonexistent-udev-queue"),
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
        disks: Mutex::default(),
        inline: Default::default(),
        hooks: ResolverHooks {
            watch: Some(namespace_watch),
            binding_file: Some(test_binding_file),
        },
    };
    resolver.resolve_namespace(
        expected_nsid,
        expected_uuid,
        LiveNamespaceAccess::ReadWrite,
        deadline,
    )
}

pub(crate) fn open_registry_at_for_test(
    directory: &Path,
    controller_root: &Path,
    udev_queue: &Path,
    mode: RegistryMode,
) -> io::Result<LiveConnectionRegistry> {
    LiveConnectionRegistry::open_at(
        directory,
        controller_root,
        udev_queue,
        mode,
        KEEP_ALIVE_TMO_SECS,
    )
}

/// The production marker of a definitive rejection, for injected pool failures.
pub(crate) fn definitive_rejection_for_test() -> io::Error {
    definitive_rejection_of_errno_for_test(libc::ECONNRESET)
}

/// [`definitive_rejection_for_test`] with the control write's errno chosen.
pub(crate) fn definitive_rejection_of_errno_for_test(errno: i32) -> io::Error {
    transient_fabrics_rejection(fabrics_connect_error(io::Error::from_raw_os_error(errno)))
}

/// An `EIO` control write after which a controller may still exist.
pub(crate) fn ambiguous_rejection_for_test() -> io::Error {
    ambiguous_fabrics_failure(fabrics_connect_error(io::Error::from_raw_os_error(
        libc::EIO,
    )))
}

pub(super) fn retire_controller(
    state: &mut DeletionState,
    controller_path: &Path,
    device: u64,
    inode: u64,
    deadline: Instant,
    verify: impl FnOnce() -> io::Result<()>,
    delete: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    retire_controller_with_before_delete(
        state,
        controller_path,
        PinnedIdentity { device, inode },
        deadline,
        verify,
        || Ok(()),
        delete,
    )
}

impl LiveNamespaceResolver {
    /// Looks for the controller below `root` instead of `/sys/class/nvme`, so
    /// that a test can show a stand-in controller as live.
    pub(crate) fn set_controller_root_for_test(&mut self, root: PathBuf) {
        self.controller_root = root;
    }
}

impl LiveController {
    /// A late success: a controller that is already gone and owns the real
    /// intent.
    pub(in crate::distributed::nvmeof::live_connect) fn late_for_test(
        registry: &LiveConnectionRegistry,
        intent_path: PathBuf,
        target: &LiveConnectTarget,
    ) -> io::Result<Self> {
        let directory = intent_path
            .parent()
            .ok_or_else(|| invalid("intent without a directory"))?;
        let mut controller = Self::deleted_for_test(registry, directory, target)?;
        controller.intent_path = intent_path;
        Ok(controller)
    }

    /// A test controller whose delete would still wait for the batch udev
    /// settle, but whose sysfs path is absent so the actual delete is a no-op.
    pub(crate) fn deferred_for_test(
        registry: &LiveConnectionRegistry,
        sysfs_stand_in: &Path,
        target: &LiveConnectTarget,
    ) -> io::Result<Self> {
        let mut controller = Self::deleted_for_test(registry, sysfs_stand_in, target)?;
        let resolver = Arc::get_mut(&mut controller.resolver)
            .ok_or_else(|| invalid("fixture controller resolver is shared"))?;
        resolver.udev_queue = registry.inner.udev_queue.clone();
        controller.deletion = DeletionState::NotStarted;
        Ok(controller)
    }

    pub(crate) fn set_disconnect_hook_for_test(
        &mut self,
        hook: Arc<dyn Fn(Instant) -> io::Result<()> + Send + Sync>,
    ) {
        self.hooks.disconnect = Some(hook);
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn set_after_keep_alive_hook_for_test(&mut self, hook: Arc<dyn Fn() + Send + Sync>) {
        self.hooks.after_keep_alive = Some(hook);
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn clear_keep_alive_hook_for_test(&mut self) {
        self.hooks.keep_alive = None;
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn name_for_test(&self) -> &str {
        &self.resolver.name
    }

    /// The namespace count a delete is sized with.
    #[cfg(target_os = "linux")]
    pub(crate) fn namespace_count_for_test(&self) -> io::Result<u32> {
        self.namespace_count_for_delete()
    }
}

impl LiveConnectionRegistry {
    /// A second descriptor on the registry lock's open file description,
    /// standing in for the copy a forked child inherits.
    pub(crate) fn lock_handle_for_test(&self) -> io::Result<File> {
        self.inner._lock.try_clone()
    }

    /// Opens with the controller sysfs root and udev queue named, and no queue
    /// floor.
    pub(crate) fn open_at(
        directory: &Path,
        controller_root: &Path,
        udev_queue: &Path,
        mode: RegistryMode,
        keep_alive_tmo: u32,
    ) -> io::Result<Self> {
        Self::open_rooted(
            directory,
            controller_root,
            udev_queue,
            mode,
            keep_alive_tmo,
            None,
        )
    }

    /// The next fabrics connect write fails with `ECONNRESET`.
    pub(crate) fn fail_next_connect_rejected(&self) {
        self.inner
            .hooks
            .connect_rejected
            .fetch_add(1, Ordering::Relaxed);
    }

    /// The next connect fails after its durable intent is written and leaves it
    /// behind.
    pub(crate) fn fail_next_after_reserve_loss(&self) {
        self.inner
            .hooks
            .after_reserve_lost
            .fetch_add(1, Ordering::Relaxed);
    }

    /// The next connect cannot spawn its worker.
    pub(crate) fn fail_next_connect_spawn(&self) {
        self.inner
            .hooks
            .spawn_refused
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Holds the next connect worker before it creates a controller. Returns the
    /// entry signal and the release sender; the released worker reports a typed
    /// worker-uncertain error and never opens a fabrics device.
    pub(crate) fn block_next_connect_worker(&self) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        self.inner.hooks.push_worker_pause(false)
    }

    /// As [`Self::block_next_connect_worker`], but the released worker reports a
    /// controller, as a connect that succeeded late does.
    pub(crate) fn block_next_connect_worker_that_succeeds(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        self.inner.hooks.push_worker_pause(true)
    }

    /// Replaces the clock of the connect deadline checks.
    pub(crate) fn set_connect_clock_for_test(&self, clock: Arc<dyn Fn() -> Instant + Send + Sync>) {
        *self
            .inner
            .hooks
            .connect_clock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(clock);
    }

    /// Publishes an intent as if a previous process had left it.
    pub(super) fn seed_intent(&self, intent: &Intent) -> io::Result<PathBuf> {
        self.write_intent(intent)
    }
}

/// Sets the controller's Keep Alive Timer feature (FID 0x0F). The
/// negative-control kernel test lowers the target timer with it before a delete
/// with the raise disabled.
#[cfg(target_os = "linux")]
pub(crate) fn set_keep_alive_timer_for_test(
    controller_name: &str,
    keep_alive_secs: u32,
    deadline: Instant,
) -> io::Result<()> {
    let controller_path = Path::new("/dev").join(controller_name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&controller_path)
        .map_err(|error| with_context("open controller admin device", &controller_path, error))?;
    set_keep_alive_timer(&file, &controller_path, keep_alive_secs, deadline)
}

/// Reads the controller's Keep Alive Timer feature (FID 0x0F) in milliseconds.
/// nvmet returns `ctrl->kato * 1000`, so a successful Set Features is visible
/// here before the delete store.
#[cfg(target_os = "linux")]
pub(crate) fn get_keep_alive_timer(controller_name: &str) -> io::Result<u32> {
    const NVME_ADMIN_GET_FEATURES: u8 = 0x0a;
    let controller_path = Path::new("/dev").join(controller_name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&controller_path)
        .map_err(|error| with_context("open controller admin device", &controller_path, error))?;
    let mut cmd = NvmeAdminCommand {
        opcode: NVME_ADMIN_GET_FEATURES,
        nsid: 0,
        cdw10: NVME_FEAT_KEEP_ALIVE_TIMER,
        timeout_ms: 5_000,
        ..Default::default()
    };
    // SAFETY: `cmd` is a `#[repr(C)]` `nvme_passthru_cmd` with the exact
    // layout the kernel expects; `file` is the open controller admin char
    // device; the ioctl is synchronous and reads/writes only `cmd`.
    let status = unsafe { libc::ioctl(file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut cmd) };
    if status < 0 {
        return Err(with_context(
            "controller keep-alive Get Features admin command",
            &controller_path,
            io::Error::last_os_error(),
        ));
    }
    if status != 0 {
        return Err(invalid("controller keep-alive Get Features failed"));
    }
    Ok(cmd.result)
}
