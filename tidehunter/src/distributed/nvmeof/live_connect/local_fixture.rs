//! Stand-in controllers for fixtures that have no kernel controller.

use super::*;

impl LiveController {
    /// A controller whose kernel object is already gone, so `disconnect` only
    /// retires its (absent) intent. For controller-pool state tests.
    pub(in crate::distributed::nvmeof) fn deleted_for_test(
        registry: &LiveConnectionRegistry,
        sysfs_stand_in: &Path,
        target: &LiveConnectTarget,
    ) -> io::Result<Self> {
        let directory = File::open(sysfs_stand_in)?;
        let metadata = directory.metadata()?;
        Ok(Self {
            resolver: Arc::new(LiveNamespaceResolver {
                target: target.clone(),
                host_nqn: "nqn.2026-01.test:host".into(),
                host_id: [2; 16],
                name: "nvme-test".into(),
                inode: metadata.ino(),
                device: metadata.dev(),
                directory,
                queue: OnceLock::new(),
                controller_root: PathBuf::from("/sys/class/nvme"),
                block_root: PathBuf::from("/sys/class/block"),
                udev_queue: PathBuf::from("/run/udev/queue"),
                keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
                disks: Mutex::default(),
                inline: Default::default(),
                hooks: Default::default(),
            }),
            instance: 0,
            deletion: DeletionState::Gone,
            registry: registry.clone(),
            intent_path: sysfs_stand_in.join("no-intent"),
            teardown_locks: Vec::new(),
            hooks: Default::default(),
        })
    }
}
