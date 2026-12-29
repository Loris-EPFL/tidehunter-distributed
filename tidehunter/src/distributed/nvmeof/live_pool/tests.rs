mod access;
mod budget;
mod eviction;
mod quarantine;
mod sharing;
mod shutdown;

use super::super::NvmeofTransport;
use super::*;
use crate::distributed::nvmeof::live_connect::RegistryMode;
use crate::distributed::test_bounds::PROGRESS_CAP;

impl LiveControllerPool {
    /// A pool without a shared resource budget.
    pub(crate) fn new(
        registry: LiveConnectionRegistry,
        max_controllers: usize,
        max_pending: usize,
    ) -> io::Result<Self> {
        if max_controllers == 0 || max_pending == 0 || max_pending > max_controllers {
            return Err(invalid("invalid controller pool limits"));
        }
        Self::with_resource_budget(registry, max_controllers, max_pending, None)
    }

    pub(crate) fn shutdown(&self, deadline: Instant) -> io::Result<()> {
        self.shutdown_with(deadline, None, false)
    }

    /// Whether the controller of `nqn` keeps a handle of namespace `nsid`.
    pub(crate) fn holds_member(&self, nqn: &str, nsid: u32) -> bool {
        let state = self.state.lock().expect("pool state");
        matches!(state.entries.get(nqn), Some(Entry::Ready { lease, .. })
            if lease.namespaces.lock().expect("namespace map").keys().any(|&(known, _)| known == nsid))
    }
}

fn local_resolver(dir: &std::path::Path) -> Arc<LiveNamespaceResolver> {
    let registry =
        LiveConnectionRegistry::open(&dir.join("resolver-registry"), RegistryMode::Retire).unwrap();
    let target = LiveConnectTarget {
        nqn: "nqn.2026-01.test:wal".into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    LiveController::deleted_for_test(&registry, dir, &target)
        .unwrap()
        .resolver()
}

fn ready_idle(pool: &LiveControllerPool, dir: &std::path::Path, nqn: &str) -> LiveConnectTarget {
    let target = LiveConnectTarget {
        nqn: nqn.into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    let lease = Arc::new(LiveControllerLease {
        binding: LiveNamespaceBinding {
            namespace_path: dir.join("wal"),
            transport: NvmeofTransport::Tcp,
            nqn: nqn.into(),
            uuid: [1; 16],
            nsid: 1,
            bytes: 4096,
            block_size: 4096,
            access: LiveNamespaceAccess::ReadWrite,
        },
        pin: Arc::new(()),
        instance: 0,
        resolver: local_resolver(dir),
        namespaces: Mutex::new(HashMap::new()),
        fixture: Default::default(),
        hooks: Default::default(),
    });
    let mut identity = Identity {
        target: target.clone(),
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        access: LiveNamespaceAccess::ReadWrite,
        serving: false,
        file: None,
    };
    identity.target.nsid = 0;
    identity.target.uuid = [0; 16];
    pool.state.lock().unwrap().entries.insert(
        nqn.to_owned(),
        Entry::Ready {
            identity,
            lease,
            controller: LiveController::deleted_for_test(&pool.registry, dir, &target).unwrap(),
            usable: true,
            last_used: 0,
        },
    );
    target
}

fn sealed_target(nqn: &str) -> LiveConnectTarget {
    let mut target = fixture_target(nqn, 1, [1; 16], 4096);
    target.geometry = LiveQueueGeometry {
        io_queues: 1,
        queue_size: 32,
    };
    target
}

fn budget_exhausted(error: &io::Error) -> Option<&ControllerBudgetExhausted> {
    let mut current: &(dyn std::error::Error + 'static) = error.get_ref()?;
    loop {
        if let Some(marker) = current.downcast_ref::<ControllerBudgetExhausted>() {
            return Some(marker);
        }
        current = current.source()?;
    }
}

fn acquire_local_sealed(
    pool: &LiveControllerPool,
    dir: &std::path::Path,
    target: &LiveConnectTarget,
) -> Arc<LiveControllerLease> {
    let path = dir.join(format!("{}-wal", target.nqn));
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(target, LiveNamespaceAccess::ReadOnly, path)
        .unwrap();
    let (lease, how, _) = pool
        .acquire_file(
            target,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadOnly,
            None,
            Instant::now() + PROGRESS_CAP,
            (0, 1, 0),
        )
        .unwrap();
    assert_eq!(how, LivePoolAcquisition::Connected);
    lease
}

fn fixture_target(nqn: &str, nsid: u32, uuid: [u8; 16], bytes: u64) -> LiveConnectTarget {
    LiveConnectTarget {
        nqn: nqn.into(),
        uuid,
        nsid,
        bytes,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    }
}
