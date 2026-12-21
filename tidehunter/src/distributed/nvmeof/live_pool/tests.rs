use super::super::NvmeofTransport;
use super::*;
use crate::distributed::nvmeof::live_connect::RegistryMode;
use crate::distributed::test_bounds::PROGRESS_CAP;

fn local_resolver(dir: &std::path::Path) -> Arc<LiveNamespaceResolver> {
    let registry =
        LiveConnectionRegistry::open(&dir.join("resolver-registry"), RegistryMode::Retire).unwrap();
    let target = LiveConnectTarget {
        path: 0,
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

#[test]
fn strict_and_shared_acquisitions_share_one_subsystem_controller() {
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-shared").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:shared");
    let mut other = target.clone();
    other.nsid = 2;
    other.uuid = [3; 16];
    let deadline = Instant::now() + PROGRESS_CAP;
    let (first, how, _) = pool
        .acquire_shared(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .unwrap();
    assert_eq!(
        how,
        LivePoolAcquisition::Reused,
        "shared acquisition reuses the cached subsystem controller"
    );
    // A permanent export shares one subsystem NQN across many namespaces, so
    // a strict file acquisition reuses that subsystem controller.
    let (second, how, _) = pool
        .acquire_file(
            &other,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadShared,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
            (0, 1, 1),
        )
        .unwrap();
    assert_eq!(
        how,
        LivePoolAcquisition::Reused,
        "a file grant of the same subsystem reuses its controller"
    );
    assert!(
        Arc::ptr_eq(&first, &second),
        "both acquisitions must share one lease"
    );
    assert_eq!(
        pool.state.lock().unwrap().entries.len(),
        1,
        "one controller per subsystem NQN"
    );
    drop((first, second));
    pool.shutdown(deadline).unwrap();
}

fn fixture_target(nqn: &str, nsid: u32, uuid: [u8; 16], bytes: u64) -> LiveConnectTarget {
    LiveConnectTarget {
        path: 0,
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

/// A sealed subsystem spans two namespace exports. Every acquisition must
/// reuse its one controller and resolve each member through that lease.
fn acquire_two_sealed_namespaces(
    pool: &LiveControllerPool,
    host: &str,
    first: &LiveConnectTarget,
    second: &LiveConnectTarget,
    first_path: &std::path::Path,
    second_path: &std::path::Path,
) {
    let deadline = Instant::now() + PROGRESS_CAP;
    pool.cache_local_shared_namespace(first, host, [2; 16], first_path)
        .unwrap();
    pool.cache_local_shared_namespace(second, host, [2; 16], second_path)
        .unwrap();
    let (one, _, _) = pool
        .acquire_file(
            first,
            host,
            [2; 16],
            LiveNamespaceAccess::ReadOnly,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
            (0, 1, 0),
        )
        .unwrap();
    let (two, _, _) = pool
        .acquire_file(
            second,
            host,
            [2; 16],
            LiveNamespaceAccess::ReadOnly,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
            (0, 1, 1),
        )
        .unwrap();
    assert!(
        Arc::ptr_eq(&one, &two),
        "the second namespace must reuse the subsystem controller"
    );
    assert_eq!(
        pool.state.lock().unwrap().entries.len(),
        1,
        "one controller for the subsystem"
    );
    let (_, first_binding) = one
        .namespace(
            first.nsid,
            first.uuid,
            LiveNamespaceAccess::ReadOnly,
            deadline,
        )
        .unwrap();
    let (_, second_binding) = one
        .namespace(
            second.nsid,
            second.uuid,
            LiveNamespaceAccess::ReadOnly,
            deadline,
        )
        .unwrap();
    assert_eq!(
        first_binding.namespace_path, first_path,
        "namespace {} resolved its own export",
        first.nsid
    );
    assert_eq!(
        second_binding.namespace_path, second_path,
        "namespace {} resolved its own export",
        second.nsid
    );
    drop((one, two));
    pool.shutdown(deadline).unwrap();
}

#[test]
fn reopen_of_a_sealed_subsystem_with_two_namespaces_connects_one_controller() {
    const HOST: &str = "nqn.2026-01.test:host";
    const NQN: &str = "nqn.2026-01.test:sealed";
    const BYTES: u64 = 8192;
    let dir = tempdir::TempDir::new("live-pool-reopen").unwrap();
    let first_path = dir.path().join("wal-0");
    let second_path = dir.path().join("wal-1");
    for path in [&first_path, &second_path] {
        std::fs::File::create(path).unwrap().set_len(BYTES).unwrap();
    }
    let first = fixture_target(NQN, 1, [1; 16], BYTES);
    let second = fixture_target(NQN, 2, [3; 16], BYTES);
    {
        let registry =
            LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire)
                .unwrap();
        let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
        acquire_two_sealed_namespaces(&pool, HOST, &first, &second, &first_path, &second_path);
    }
    // Graceful close removed the controller. The reopen reuses the sealed
    // subsystem NQN and still needs exactly one controller for both members.
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    acquire_two_sealed_namespaces(&pool, HOST, &first, &second, &first_path, &second_path);
}

#[test]
fn pending_and_capacity_are_bounded_without_connecting() {
    let dir = tempdir::TempDir::new("live-pool").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 1, 1).unwrap();
    let target = LiveConnectTarget {
        path: 0,
        nqn: "nqn.2026-01.test:one".into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    let mut identity = Identity {
        target: target.clone(),
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        access: LiveNamespaceAccess::ReadWrite,
        path: target.path,
        serving: false,
        file: None,
    };
    // The pool keys a subsystem, not one of its members.
    identity.target.nsid = 0;
    identity.target.uuid = [0; 16];
    pool.state
        .lock()
        .unwrap()
        .entries
        .insert((target.nqn.clone(), target.path), Entry::Pending(identity));
    let mut other = target.clone();
    other.nqn = "nqn.2026-01.test:two".into();
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut different_proof = target.clone();
    different_proof.bytes = 8192;
    assert!(matches!(
        pool.get_or_connect(&different_proof, "nqn.2026-01.test:host", [2; 16], LiveNamespaceAccess::ReadWrite, deadline),
        Err(e) if e.kind() == io::ErrorKind::InvalidData
    ));
    assert!(matches!(
        pool.get_or_connect(&target, "nqn.2026-01.test:other-host", [2; 16], LiveNamespaceAccess::ReadOnly, deadline),
        Err(e) if e.kind() == io::ErrorKind::InvalidData
    ));
    assert!(
        matches!(pool.get_or_connect(&other, "nqn.2026-01.test:host", [2;16], LiveNamespaceAccess::ReadWrite, deadline), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
    );
    assert!(matches!(pool.shutdown(deadline), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    let mut quarantined_identity = Identity {
        target: target.clone(),
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        access: LiveNamespaceAccess::ReadWrite,
        path: target.path,
        serving: false,
        file: None,
    };
    quarantined_identity.target.nsid = 0;
    quarantined_identity.target.uuid = [0; 16];
    pool.state.lock().unwrap().entries.insert(
        (target.nqn.clone(), target.path),
        Entry::Quarantined {
            cause: QuarantineCause::Completed,
            identity: quarantined_identity,
        },
    );
    assert!(
        matches!(pool.get_or_connect(&other, "nqn.2026-01.test:host", [2;16], LiveNamespaceAccess::ReadWrite, deadline), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
    );
    assert!(matches!(pool.shutdown(deadline), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    pool.state.lock().unwrap().entries.clear();
    let journal = dir.path().join("registry").join("unresolved.json");
    let intent = serde_json::json!({ "target": &target, "host_nqn": "nqn.2026-01.test:host", "host_id": vec![2;16] });
    std::fs::write(&journal, serde_json::to_vec(&intent).unwrap()).unwrap();
    assert!(
        pool.get_or_connect(
            &target,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            deadline
        )
        .is_err()
    );
    assert!(matches!(
        pool.state
            .lock()
            .unwrap()
            .entries
            .get(&(target.nqn.clone(), target.path)),
        Some(Entry::Quarantined { .. })
    ));
    assert!(matches!(pool.shutdown(deadline), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    std::fs::remove_file(journal).unwrap();
    pool.state.lock().unwrap().entries.clear();
    pool.shutdown(deadline).unwrap();
}
#[test]
fn idle_requires_released_lease_and_local_namespace_fd() {
    let dir = tempdir::TempDir::new("live-pool-pin").unwrap();
    let path = dir.path().join("wal");
    let file = std::fs::File::create(&path).unwrap();
    file.set_len(4096).unwrap();
    let lease = Arc::new(LiveControllerLease {
        binding: LiveNamespaceBinding {
            namespace_path: path.clone(),
            transport: NvmeofTransport::Tcp,
            nqn: "nqn.2026-01.test:wal".into(),
            uuid: [1; 16],
            nsid: 1,
            bytes: 4096,
            block_size: 4096,
            access: LiveNamespaceAccess::ReadWrite,
        },
        pin: Arc::new(()),
        instance: 0,
        path: 0,
        expected_paths: 1,
        resolver: local_resolver(dir.path()),
        namespaces: Mutex::new(HashMap::new()),
        local_fixture: false,
        local_targets: None,
        #[cfg(test)]
        controller_lost_override: std::sync::atomic::AtomicU8::new(0),
    });
    assert!(idle(&lease));
    let external = lease.clone();
    assert!(!idle(&lease));
    let mut namespace =
        LiveNamespace::open_local_file(&path, 4096, 4096, LiveNamespaceAccess::ReadWrite).unwrap();
    namespace.controller_lease = Some(external.pin.clone());
    drop(external);
    assert!(!idle(&lease));
    drop(namespace);
    assert!(idle(&lease));
}

impl LiveControllerPool {
    /// Test only: seed a Ready lease whose resolver names the deleted test
    /// controller and which has no local-fixture sibling shortcut. Resolving
    /// another member of the subsystem then reports the controller lost while
    /// the lease itself can still read live at eviction.
    pub(crate) fn cache_resolver_lease_for_test(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        path: &std::path::Path,
    ) -> io::Result<()> {
        let parent = path
            .parent()
            .ok_or_else(|| invalid("fixture path has no parent"))?;
        let controller = LiveController::deleted_for_test(&self.registry, parent, target)?;
        let lease = Arc::new(LiveControllerLease {
            binding: LiveNamespaceBinding {
                namespace_path: path.to_owned(),
                transport: target.transport,
                nqn: target.nqn.clone(),
                uuid: target.uuid,
                nsid: target.nsid,
                bytes: target.bytes,
                block_size: target.block_size,
                access: LiveNamespaceAccess::ReadShared,
            },
            pin: Arc::new(()),
            instance: 0,
            path: 0,
            expected_paths: 1,
            resolver: controller.resolver(),
            namespaces: Mutex::new(HashMap::new()),
            local_fixture: false,
            local_targets: None,
            controller_lost_override: std::sync::atomic::AtomicU8::new(0),
        });
        let mut identity = Identity {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            access: LiveNamespaceAccess::ReadWrite,
            path: target.path,
            serving: false,
            file: None,
        };
        identity.target.nsid = 0;
        identity.target.uuid = [0; 16];
        self.state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .insert(
                (target.nqn.clone(), target.path),
                Entry::Ready {
                    identity,
                    lease,
                    controller,
                    usable: true,
                    last_used: 0,
                },
            );
        Ok(())
    }
}

fn ready_idle(pool: &LiveControllerPool, dir: &std::path::Path, nqn: &str) -> LiveConnectTarget {
    let target = LiveConnectTarget {
        path: 0,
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
        path: 0,
        expected_paths: 1,
        resolver: local_resolver(dir),
        namespaces: Mutex::new(HashMap::new()),
        local_fixture: false,
        local_targets: None,
        #[cfg(test)]
        controller_lost_override: std::sync::atomic::AtomicU8::new(0),
    });
    let mut identity = Identity {
        target: target.clone(),
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        access: LiveNamespaceAccess::ReadWrite,
        path: target.path,
        serving: false,
        file: None,
    };
    identity.target.nsid = 0;
    identity.target.uuid = [0; 16];
    pool.state.lock().unwrap().entries.insert(
        (nqn.to_owned(), target.path),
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
        poll_queues: 0,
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
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            Instant::now() + PROGRESS_CAP,
            (0, 1, 0),
        )
        .unwrap();
    assert_eq!(how, LivePoolAcquisition::Connected);
    lease
}

#[test]
fn resource_budget_evicts_lru_non_serving_controller_before_refusing() {
    let dir = tempdir::TempDir::new("live-pool-resource-evict").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::with_resource_budget(
        registry,
        4,
        2,
        Some(ControllerResourceBudget {
            max_mr: 128,
            max_qp: 4,
        }),
    )
    .unwrap();
    let first_target = sealed_target("nqn.2026-01.test:sealed-one");
    let second_target = sealed_target("nqn.2026-01.test:sealed-two");
    let third_target = sealed_target("nqn.2026-01.test:sealed-three");
    let first = acquire_local_sealed(&pool, dir.path(), &first_target);
    drop(first);
    let second = acquire_local_sealed(&pool, dir.path(), &second_target);
    drop(second);
    let third = acquire_local_sealed(&pool, dir.path(), &third_target);
    drop(third);
    let state = pool.state.lock().unwrap();
    assert!(
        !state.entries.contains_key(&(first_target.nqn.clone(), 0)),
        "the least recently used sealed controller is evicted for the new controller"
    );
    assert!(
        state.entries.contains_key(&(second_target.nqn.clone(), 0))
            && state.entries.contains_key(&(third_target.nqn.clone(), 0)),
        "the newer sealed and current controllers stay cached"
    );
    drop(state);
    pool.shutdown(Instant::now() + PROGRESS_CAP).unwrap();
}

#[test]
fn resource_budget_refuses_before_evicting_a_serving_controller() {
    let dir = tempdir::TempDir::new("live-pool-resource-serving").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::with_resource_budget(
        registry,
        4,
        2,
        Some(ControllerResourceBudget {
            max_mr: 64,
            max_qp: 2,
        }),
    )
    .unwrap();
    let serving_target = sealed_target("nqn.2026-01.test:serving");
    let path = dir.path().join("serving-wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&serving_target, LiveNamespaceAccess::ReadOnly, path)
        .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    let (serving, _, _) = pool
        .acquire_shared(
            &serving_target,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadOnly,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .unwrap();
    drop(serving);
    let other = sealed_target("nqn.2026-01.test:other-sealed");
    let path = dir.path().join("other-wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&other, LiveNamespaceAccess::ReadOnly, path)
        .unwrap();
    let error = match pool.acquire_file(
        &other,
        "nqn.2026-01.test:host",
        [2; 16],
        LiveNamespaceAccess::ReadOnly,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
        (0, 1, 0),
    ) {
        Ok(_) => panic!("a serving controller cannot be evicted to fit another role"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::OutOfMemory,
        "the resource bound keeps its error class: {error}"
    );
    let marker = budget_exhausted(&error).expect("the bound carries its typed marker");
    assert_eq!(
        marker.budget.max_mr, 64,
        "the marker carries the MR bound: {marker}"
    );
    assert_eq!(
        marker.budget.max_qp, 2,
        "the marker carries the QP bound: {marker}"
    );
    assert_eq!(
        marker.requested,
        controller_resources(serving_target.geometry),
        "the marker carries the requested geometry cost: {marker}"
    );
    assert!(
        error.to_string().contains("bound is 64 MRs and 2 QPs"),
        "the error names the device-derived bound: {error}"
    );
    assert!(
        pool.state
            .lock()
            .unwrap()
            .entries
            .contains_key(&(serving_target.nqn.clone(), 0)),
        "the serving controller stays cached"
    );
    pool.shutdown(deadline).unwrap();
}

#[test]
fn shutdown_closes_healthy_idle_controllers_despite_a_busy_entry() {
    let dir = tempdir::TempDir::new("live-pool-shutdown-busy").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 4, 2).unwrap();
    let busy_target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:busy-shutdown");
    let idle_target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:idle-shutdown");
    let deadline = Instant::now() + PROGRESS_CAP;
    let (busy, _, _) = pool
        .acquire_shared(
            &busy_target,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .unwrap();
    let error = pool
        .shutdown(deadline)
        .expect_err("the busy entry must be reported");
    assert_eq!(
        error.kind(),
        io::ErrorKind::WouldBlock,
        "the busy entry keeps its class: {error}"
    );
    {
        let state = pool.state.lock().unwrap();
        assert!(
            state.entries.contains_key(&(busy_target.nqn.clone(), 0)),
            "the busy controller is retained for recovery"
        );
        assert!(
            !state.entries.contains_key(&(idle_target.nqn.clone(), 0)),
            "the healthy idle controller is closed despite the busy entry"
        );
    }
    drop(busy);
    pool.shutdown(deadline).unwrap();
}

#[test]
fn quarantined_entry_counts_against_the_resource_budget() {
    let dir = tempdir::TempDir::new("live-pool-quarantine-budget").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let geometry = sealed_target("nqn.2026-01.test:quarantine-budget").geometry;
    let (mr, qp) = controller_resources(geometry);
    let pool = LiveControllerPool::with_resource_budget(
        registry,
        4,
        2,
        Some(ControllerResourceBudget {
            max_mr: mr,
            max_qp: qp,
        }),
    )
    .unwrap();
    let quarantined_target = sealed_target("nqn.2026-01.test:quarantined");
    let mut identity = Identity {
        target: quarantined_target.clone(),
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [2; 16],
        access: LiveNamespaceAccess::ReadWrite,
        path: quarantined_target.path,
        serving: false,
        file: None,
    };
    identity.target.nsid = 0;
    identity.target.uuid = [0; 16];
    pool.state.lock().unwrap().entries.insert(
        (quarantined_target.nqn.clone(), quarantined_target.path),
        Entry::Quarantined {
            cause: QuarantineCause::Completed,
            identity,
        },
    );
    let fresh = sealed_target("nqn.2026-01.test:fresh-after-quarantine");
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &fresh,
        "nqn.2026-01.test:host",
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("a quarantined controller still consumes the device budget"),
        Err(error) => error,
    };
    let marker = budget_exhausted(&error).expect("the bound is typed");
    assert_eq!(
        marker.used,
        (mr, qp),
        "the quarantined entry's resources are counted: {marker}"
    );
    assert_eq!(
        marker.requested,
        (mr, qp),
        "the fresh controller's cost is reported: {marker}"
    );
    pool.state.lock().unwrap().entries.clear();
    pool.shutdown(deadline).unwrap();
}

#[test]
fn shutdown_idle_each_keeps_busy_controllers_and_disconnects_idle_ones() {
    let dir = tempdir::TempDir::new("live-pool-idle-shutdown").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 4, 2).unwrap();
    let busy_target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:busy-idle");
    let idle_target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:idle-only");
    let deadline = Instant::now() + PROGRESS_CAP;
    let (busy, _, _) = pool
        .acquire_shared(
            &busy_target,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .unwrap();
    pool.shutdown_idle_each(Duration::from_secs(1))
        .expect("idle controllers disconnect despite a busy one");
    {
        let state = pool.state.lock().unwrap();
        assert!(
            state.entries.contains_key(&(busy_target.nqn.clone(), 0)),
            "the busy controller is retained for recovery"
        );
        assert!(
            !state.entries.contains_key(&(idle_target.nqn.clone(), 0)),
            "the idle controller is disconnected"
        );
    }
    drop(busy);
    pool.shutdown(deadline).unwrap();
}

#[test]
fn eviction_defers_a_busy_subsystem_controller_and_retires_it_idle() {
    let dir = tempdir::TempDir::new("live-pool-exact-evict").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:evict");
    let deadline = Instant::now() + PROGRESS_CAP;
    let (held, how, _) = pool
        .acquire(
            &target,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .unwrap();
    assert_eq!(how, LivePoolAcquisition::Reused);
    {
        let mut state = pool.state.lock().unwrap();
        if let Some(Entry::Ready { identity, .. }) =
            state.entries.get_mut(&(target.nqn.clone(), target.path))
        {
            // This controller serves subsystem 0.
            identity.file = Some((0, 1, 0));
        }
    }
    // A victim in another subsystem leaves the controller cached.
    assert_eq!(
        pool.evict_files(0, 1, 4096, &[1024 * 4096], deadline)
            .unwrap(),
        RetirementResult::Completed
    );
    assert!(
        pool.state
            .lock()
            .unwrap()
            .entries
            .contains_key(&(target.nqn.clone(), target.path)),
        "an unrelated subsystem keeps its controller"
    );
    // Its own victim defers while an external lease keeps it busy.
    assert_eq!(
        pool.evict_files(0, 1, 4096, &[0], deadline).unwrap(),
        RetirementResult::Busy
    );
    assert!(
        pool.state
            .lock()
            .unwrap()
            .entries
            .contains_key(&(target.nqn.clone(), target.path)),
        "a busy controller stays cached"
    );
    drop(held);
    assert_eq!(
        pool.evict_files(0, 1, 4096, &[0], deadline).unwrap(),
        RetirementResult::Completed
    );
    assert!(
        !pool
            .state
            .lock()
            .unwrap()
            .entries
            .contains_key(&(target.nqn.clone(), target.path)),
        "an idle controller of the victim subsystem is retired"
    );
    pool.shutdown(deadline).unwrap();
}

#[test]
fn delete_runs_without_the_pool_lock_and_failure_keeps_an_unusable_entry() {
    let dir = tempdir::TempDir::new("live-pool-close").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:one");
    let deadline = Instant::now() + PROGRESS_CAP;
    let key = (target.nqn.clone(), target.path);

    let mut state = pool.state.lock().unwrap();
    let controller = LiveControllerPool::begin_close(&mut state, &key).unwrap();
    assert!(matches!(
        state.entries.get(&key),
        Some(Entry::Closing { .. })
    ));
    let (state, result) = pool
        .finish_close(state, &key, controller, |_| {
            // The pool lock is free while the delete runs.
            let state = pool
                .state
                .try_lock()
                .expect("delete must not hold the pool lock");
            assert!(matches!(
                state.entries.get(&key),
                Some(Entry::Closing { .. })
            ));
            Err(io::Error::other("delete failed"))
        })
        .unwrap();
    // A failed delete restores the entry, unusable, with its controller.
    assert!(result.is_err());
    assert!(matches!(
        state.entries.get(&key),
        Some(Entry::Ready { usable: false, .. })
    ));
    drop(state);
    assert!(matches!(
        pool.get_or_connect(&target, "nqn.2026-01.test:host", [2; 16], LiveNamespaceAccess::ReadWrite, deadline),
        Err(e) if e.kind() == io::ErrorKind::InvalidData
    ));

    // Poison cleanup must not retry another lane's uncertain delete.
    pool.drain_idle(deadline).unwrap();
    assert!(matches!(
        pool.state.lock().unwrap().entries.get(&key),
        Some(Entry::Ready { usable: false, .. })
    ));

    // Retry through shutdown deletes it and removes the entry.
    pool.shutdown(deadline).unwrap();
    assert!(pool.state.lock().unwrap().entries.is_empty());
}

#[test]
fn callers_for_a_closing_target_wait_for_the_delete_to_end() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempdir::TempDir::new("live-pool-wait").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:two");
    let key = (target.nqn.clone(), target.path);
    let deleted = AtomicBool::new(false);
    let mut state = pool.state.lock().unwrap();
    let controller = LiveControllerPool::begin_close(&mut state, &key).unwrap();
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let result = pool.get_or_connect(
                &target,
                "nqn.2026-01.test:host",
                [2; 16],
                LiveNamespaceAccess::ReadWrite,
                // The waiter follows the delete's end.
                Instant::now() + PROGRESS_CAP,
            );
            (result, deleted.load(Ordering::SeqCst))
        });
        let (state, result) = pool
            .finish_close(state, &key, controller, |_| {
                // Hold the delete until the waiter is parked on the `Closing` entry, so
                // the check below is made at a point where it cannot have returned.
                pool.wait_parked_waiters(1, Instant::now() + PROGRESS_CAP);
                deleted.store(true, Ordering::SeqCst);
                Err(io::Error::other("delete failed"))
            })
            .unwrap();
        assert!(result.is_err());
        drop(state);
        // Closing is not reusable and not an error: the waiter returns only
        // after the delete ended, and then sees the unusable entry.
        let (result, delete_had_ended) = waiter.join().unwrap();
        assert!(delete_had_ended);
        assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::InvalidData));
    });
    // The delete has already ended, so this bound is only a hang guard.
    pool.shutdown(Instant::now() + PROGRESS_CAP).unwrap();
}

/// A teardown whose delete does not confirm, on a lease that is verifiably not
/// live, removes the entry instead of leaving an unusable quarantine. The CI
/// cell hit exactly this: `delete_controller` refused the store, and the entry
/// stayed unusable for the rest of the process.
#[test]
fn eviction_removes_a_lost_entry_whose_delete_does_not_confirm() {
    let dir = tempdir::TempDir::new("live-pool-lost-evict").unwrap();
    let registry_dir = dir.path().join("registry");
    let registry = LiveConnectionRegistry::open(&registry_dir, RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:lost");
    let lease = pool
        .cached_lease(&target.nqn, 0)
        .expect("the fixture entry is cached");
    assert!(lease.controller_lost(), "the fixture controller is gone");
    // The teardown cannot remove its durable intent, so `disconnect` fails.
    std::fs::remove_dir_all(&registry_dir).unwrap();
    pool.evict_lost(&target.nqn, Instant::now() + PROGRESS_CAP)
        .expect("a lost controller is retired from the pool");
    assert!(
        pool.state.lock().unwrap().entries.is_empty(),
        "an unconfirmed delete of a lost controller keeps no unusable entry"
    );
}

/// A cached controller that is still live is never deleted: another lane may
/// have reconnected it between the break and the eviction.
#[test]
fn eviction_leaves_a_live_controller_cached() {
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-live-evict").unwrap();
    let registry_dir = dir.path().join("registry");
    let registry = LiveConnectionRegistry::open(&registry_dir, RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = fixture_target("nqn.2026-01.test:live", 1, [1; 16], 4096);
    let path = dir.path().join("wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&target, LiveNamespaceAccess::ReadWrite, path)
        .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    let (lease, how, _) = pool
        .acquire_shared(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .unwrap();
    assert_eq!(how, LivePoolAcquisition::Connected);
    assert!(
        !lease.controller_lost(),
        "the local fixture lease reports a live controller"
    );
    // A teardown would fail now, so this proves none is attempted.
    std::fs::remove_dir_all(&registry_dir).unwrap();
    pool.evict_lost(&target.nqn, deadline)
        .expect("a live controller is left alone");
    assert!(
        pool.cached_lease(&target.nqn, 0).is_some(),
        "a live replacement stays cached"
    );
    drop(lease);
    assert!(pool.shutdown(Instant::now() + PROGRESS_CAP).is_err());
}

/// A first connect that fails while it verifies the controller it created
/// leaves a typed lost cause, not a flattened `Other`, and releases its entry so
/// the next acquire can connect.
#[test]
fn acquire_types_a_first_connect_loss_as_lost() {
    let dir = tempdir::TempDir::new("live-pool-acquire-lost").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = fixture_target("nqn.2026-01.test:acquire", 1, [1; 16], 4096);
    pool.fail_next_connect_lost();
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &target,
        "nqn.2026-01.test:host",
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("the first connect reports the stopped controller"),
        Err(error) => error,
    };
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "the first-connect loss keeps its typed cause: {error}"
    );
    assert_eq!(
        error.kind(),
        io::ErrorKind::ConnectionAborted,
        "the loss keeps the resumable class: {error}"
    );
    assert!(
        pool.cached_lease(&target.nqn, 0).is_none(),
        "the failed entry is released"
    );
    let path = dir.path().join("wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&target, LiveNamespaceAccess::ReadWrite, path)
        .unwrap();
    let (lease, how, _) = pool
        .acquire_shared(
            &target,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .expect("the next acquire connects");
    assert_eq!(how, LivePoolAcquisition::Connected);
    drop(lease);
    pool.shutdown(deadline).unwrap();
}

/// A replay page whose cached controller the kernel has stopped evicts that
/// lease and reconnects. This is the pool half of the page retry: the entry is
/// gone, the next connect reports its own loss, and the one after it connects.
#[test]
fn a_lost_cached_lease_is_evicted_and_the_next_acquire_reconnects() {
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-replay-retry").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:replay");
    let lost = pool
        .cached_lease(&target.nqn, 0)
        .expect("the fixture entry is cached");
    lost.force_controller_lost(true);
    assert!(
        pool.entry_lost(&target.nqn),
        "the entry probe must name the stopped controller"
    );
    let path = dir.path().join("wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&target, LiveNamespaceAccess::ReadWrite, path)
        .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    pool.evict_lost(&target.nqn, deadline)
        .expect("a verifiably lost lease is retired");
    assert!(
        pool.cached_lease(&target.nqn, 0).is_none(),
        "the retry must connect instead of reusing the lost lease"
    );
    // The first reconnect verifies a controller the kernel stopped, exactly as
    // the real connect does; it must leave no entry for the retry.
    pool.fail_next_connect_lost();
    let error = match pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("the fixture first connect reports the stopped controller"),
        Err(error) => error,
    };
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "the reconnect loss keeps its typed cause: {error}"
    );
    assert!(
        pool.cached_lease(&target.nqn, 0).is_none(),
        "a lost reconnect releases its entry"
    );
    let (fresh, how, _) = pool
        .acquire_shared(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .expect("the retry connects a fresh controller");
    assert_eq!(
        how,
        LivePoolAcquisition::Connected,
        "the retry must connect, not reuse a cached lease"
    );
    assert!(
        !Arc::ptr_eq(&fresh, &lost),
        "the reconnect must not return the evicted lease"
    );
    assert!(
        !fresh.controller_lost(),
        "the reconnected fixture controller is live"
    );
    drop(fresh);
    pool.shutdown(deadline).unwrap();
}

/// A verified loss raised while creating a fresh controller leaves its
/// durable intent behind, so the failed acquisition quarantines the entry.
/// A `Fresh` retry clears that entry and connects; an `Adopt` retry keeps the
/// old fail-stop.
#[test]
fn a_fresh_acquisition_clears_a_quarantined_entry_but_adopt_fails_stop() {
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-quarantine").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Adopt).unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 2, 1).unwrap();
    let target = fixture_target("nqn.2026-01.test:quarantine-fresh", 1, [1; 16], 4096);
    let deadline = Instant::now() + PROGRESS_CAP;
    // The hook fires after `reserve`, exactly as a `create` verify loss does:
    // the intent stays and the pool cannot prove the controller absent.
    registry.fail_next_after_reserve_loss();
    let error = match pool.acquire_file(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadOnly,
        ControllerAdoption::Fresh {
            owner_incarnation: None,
        },
        deadline,
        (0, 1, 0),
    ) {
        Ok(_) => panic!("the after-reserve loss must fail the first connect"),
        Err(error) => error,
    };
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "the first-connect loss keeps its typed cause: {error}"
    );
    assert!(
        matches!(
            pool.state
                .lock()
                .unwrap()
                .entries
                .get(&(target.nqn.clone(), target.path)),
            Some(Entry::Quarantined {
                cause: QuarantineCause::Completed,
                ..
            })
        ),
        "a completed lost connect with a remaining intent quarantines the entry"
    );
    pool.evict_lost(&target.nqn, deadline)
        .expect("a quarantined entry cannot be proven lost; eviction is a no-op");
    // The kernel path's Fresh connect retires that leftover intent; the local
    // fixture replaces only the controller, so the retry must clear the entry.
    let path = dir.path().join("wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&target, LiveNamespaceAccess::ReadOnly, path)
        .unwrap();
    let (lease, how, _) = pool
        .acquire_file(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadOnly,
            ControllerAdoption::Fresh {
                owner_incarnation: None,
            },
            deadline,
            (0, 1, 0),
        )
        .expect("a fresh retry clears the quarantine and reconnects");
    assert_eq!(
        how,
        LivePoolAcquisition::Connected,
        "the retry must connect, not reuse a quarantined entry"
    );
    assert!(!lease.controller_lost(), "the reconnected fixture is live");
    drop(lease);
    pool.shutdown(deadline).unwrap();

    // The write path keeps its fail-stop: an Adopt retry still refuses.
    let dir = tempdir::TempDir::new("live-pool-quarantine-adopt").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Adopt).unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 2, 1).unwrap();
    let target = fixture_target("nqn.2026-01.test:quarantine-adopt", 1, [1; 16], 4096);
    registry.fail_next_after_reserve_loss();
    let error = match pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("the after-reserve loss must fail the first connect"),
        Err(error) => error,
    };
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "the Adopt first connect keeps the lost cause: {error}"
    );
    let error = match pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("an Adopt retry must not clear a quarantined entry"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::InvalidData,
        "the Adopt quarantine stays a typed fail-stop: {error}"
    );
    assert!(
        error.to_string().contains("quarantined"),
        "the fail-stop names the quarantine: {error}"
    );
}

/// A definitive fabrics rejection with no matching controller resolves the
/// durable intent to absent, so the pool leaves no quarantine and a retry
/// connects.
#[test]
fn definitive_connect_rejection_resolves_absent_and_retry_succeeds() {
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-definitive-reject").unwrap();
    let controllers = dir.path().join("controllers");
    std::fs::create_dir_all(&controllers).unwrap();
    let registry = crate::distributed::nvmeof::live_connect::open_registry_at_for_test(
        &dir.path().join("registry"),
        &controllers,
        &dir.path().join("no-udev-queue"),
        RegistryMode::Adopt,
    )
    .unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 2, 1).unwrap();
    let target = fixture_target("nqn.2026-01.test:definitive-reject", 1, [1; 16], 4096);
    registry.fail_next_connect_rejected();
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("the definitive rejection must fail the first connect"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::ConnectionReset,
        "a definitive rejection is typed transient: {error}"
    );
    assert!(
        !registry
            .has_intent(&target.nqn, HOST, target.path)
            .expect("read registry intents"),
        "an absent controller resolves the durable intent"
    );
    assert!(
        !matches!(
            pool.state
                .lock()
                .unwrap()
                .entries
                .get(&(target.nqn.clone(), target.path)),
            Some(Entry::Quarantined { .. })
        ),
        "the pool clears the entry instead of quarantining it"
    );
    let path = dir.path().join("wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&target, LiveNamespaceAccess::ReadWrite, path)
        .unwrap();
    let (lease, how, _) = pool
        .acquire_shared(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .expect("the retry after a definitive rejection connects");
    assert_eq!(how, LivePoolAcquisition::Connected);
    assert!(
        !lease.controller_lost(),
        "the retry connected a live fixture"
    );
    drop(lease);
    pool.shutdown(deadline).unwrap();
}

/// A definitive connect rejection whose controller state is ambiguous keeps
/// the durable intent and the Adopt quarantine fail-stop.
#[test]
fn ambiguous_connect_rejection_stays_quarantined() {
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-ambiguous-reject").unwrap();
    let controllers = dir.path().join("controllers");
    std::fs::create_dir_all(&controllers).unwrap();
    let registry = crate::distributed::nvmeof::live_connect::open_registry_at_for_test(
        &dir.path().join("registry"),
        &controllers,
        &dir.path().join("no-udev-queue"),
        RegistryMode::Adopt,
    )
    .unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 2, 1).unwrap();
    let target = fixture_target("nqn.2026-01.test:ambiguous-reject", 1, [1; 16], 4096);
    let controller = controllers.join("nvme7");
    std::fs::create_dir(&controller).unwrap();
    for (name, value) in [
        ("subsysnqn", target.nqn.as_str()),
        ("hostnqn", HOST),
        ("hostid", "02020202-0202-0202-0202-020202020202"),
        ("state", "live"),
    ] {
        std::fs::write(controller.join(name), value).unwrap();
    }
    registry.fail_next_connect_rejected();
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("the ambiguous rejection must fail the connect"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::InvalidData,
        "an ambiguous rejection stays a fail-stop: {error}"
    );
    assert!(
        registry
            .has_intent(&target.nqn, HOST, target.path)
            .expect("read registry intents"),
        "a matching controller keeps the durable intent"
    );
    assert!(
        matches!(
            pool.state
                .lock()
                .unwrap()
                .entries
                .get(&(target.nqn.clone(), target.path)),
            Some(Entry::Quarantined {
                cause: QuarantineCause::Completed,
                ..
            })
        ),
        "an ambiguous rejection quarantines the entry"
    );
    let error = match pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("an Adopt retry must not clear the quarantine"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("quarantined"));
}

/// A worker held past the caller's deadline may still create a controller.
/// A Fresh acquisition must not clear that quarantine: only a completed
/// connect with a leftover intent is retryable.
#[test]
fn a_fresh_acquisition_does_not_clear_a_worker_uncertain_quarantine() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-worker-uncertain").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Adopt).unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 2, 1).unwrap();
    let target = fixture_target("nqn.2026-01.test:worker-uncertain", 1, [1; 16], 4096);
    let base = Instant::now();
    let deadline = base + PROGRESS_CAP;
    let ticks = Arc::new(AtomicUsize::new(0));
    let clock_ticks = Arc::clone(&ticks);
    registry.set_connect_clock_for_test(Arc::new(move || {
        let tick = clock_ticks.fetch_add(1, Ordering::SeqCst);
        if tick < 2 {
            base
        } else {
            // Entry and post-reserve checks pass; the post-spawn check sees
            // an expired deadline without waiting for wall time, leaving the
            // worker spawned and held.
            base + PROGRESS_CAP + Duration::from_millis(1)
        }
    }));
    let (entered, release) = registry.block_next_connect_worker();
    let error = match pool.acquire_file(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadOnly,
        ControllerAdoption::Fresh {
            owner_incarnation: None,
        },
        deadline,
        (0, 1, 0),
    ) {
        Ok(_) => panic!("a worker held past the deadline must time out"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "the caller reports its own deadline: {error}"
    );
    assert_eq!(
        ticks.load(Ordering::SeqCst),
        3,
        "connect checks the deadline at entry, after reserve, and after spawn"
    );
    entered
        .recv_timeout(PROGRESS_CAP)
        .expect("the connect worker must have spawned before the deadline check expired");
    assert!(
        matches!(
            pool.state
                .lock()
                .unwrap()
                .entries
                .get(&(target.nqn.clone(), target.path)),
            Some(Entry::Quarantined {
                cause: QuarantineCause::WorkerUncertain,
                ..
            })
        ),
        "a live worker quarantines the entry as uncertain, not completed"
    );
    // A buggy retry would connect; its worker is released up front so it can
    // never open a fabrics device. A sealed retry starts no worker at all.
    let (entered_again, release_again) = registry.block_next_connect_worker();
    release_again
        .try_send(())
        .expect("the second pause is buffered for release");
    let error = match pool.acquire_file(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadOnly,
        ControllerAdoption::Fresh {
            owner_incarnation: None,
        },
        Instant::now() + PROGRESS_CAP,
        (0, 1, 0),
    ) {
        Ok(_) => panic!("a worker-uncertain quarantine must fail-stop a Fresh retry"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::InvalidData,
        "the sealed quarantine is a typed fail-stop: {error}"
    );
    assert!(
        error.to_string().contains("quarantined"),
        "the fail-stop names the quarantine: {error}"
    );
    assert!(
        entered_again.try_recv().is_err(),
        "the sealed entry must not start a second connect worker"
    );
    release
        .try_send(())
        .expect("release the timed-out worker so it cannot outlive the test");
}

/// The retry after a failed page read must retire the exact lease it used,
/// even when a later liveness probe reads live and would veto `evict_lost`.
#[test]
fn evict_lease_retires_the_failed_lease_even_when_it_reads_live_again() {
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-evict-lease").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:failed-lease");
    let failed = pool
        .cached_lease(&target.nqn, 0)
        .expect("the fixture entry is cached");
    // The read reported the controller lost; the veto scenario is that its
    // liveness probe reads live again before the retry.
    failed.force_controller_lost(true);
    failed.force_controller_lost(false);
    assert!(
        !failed.controller_lost(),
        "the failed lease reads live at eviction time"
    );
    let path = dir.path().join("wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&target, LiveNamespaceAccess::ReadWrite, path)
        .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    pool.evict_lease(&failed, deadline)
        .expect("the exact failed lease is retired without a liveness veto");
    assert!(
        pool.cached_lease(&target.nqn, 0).is_none(),
        "the failed lease is no longer cached"
    );
    // A Fresh retry reaches the connect path instead of reusing the lease.
    let (fresh, how, _) = pool
        .acquire_file(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            ControllerAdoption::Fresh {
                owner_incarnation: None,
            },
            deadline,
            (0, 1, 0),
        )
        .expect("the retry connects a fresh controller");
    assert_eq!(how, LivePoolAcquisition::Connected);
    assert!(
        !Arc::ptr_eq(&fresh, &failed),
        "the retry must not reuse the failed lease"
    );
    drop(fresh);
    pool.shutdown(deadline).unwrap();
}

#[test]
fn shutdown_each_parallelizes_with_independent_deadlines_and_bounded_workers() {
    #[derive(Default)]
    struct ProbeState {
        active: usize,
        max_active: usize,
        completed: usize,
    }
    #[derive(Default)]
    struct Probe {
        state: Mutex<ProbeState>,
        changed: Condvar,
        records: Mutex<Vec<(String, Instant, Instant)>>,
    }

    let dir = tempdir::TempDir::new("live-pool-parallel-shutdown").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 12, 1).unwrap();
    let keys: Vec<PoolKey> = (0..10)
        .map(|index| (format!("nqn.2026-01.test:parallel-{index}"), 0))
        .collect();
    for key in &keys {
        let _ = ready_idle(&pool, dir.path(), &key.0);
    }
    let per_controller = Duration::from_secs(1);
    let slow_key = keys[0].clone();
    let probe = Arc::new(Probe::default());
    {
        let mut state = pool.state.lock().unwrap();
        for key in &keys {
            let hook_key = key.0.clone();
            let hook_probe = Arc::clone(&probe);
            let slow = hook_key == slow_key.0;
            let hook: Arc<dyn Fn(Instant) -> io::Result<()> + Send + Sync> =
                Arc::new(move |deadline| {
                    let entered = Instant::now();
                    hook_probe
                        .records
                        .lock()
                        .unwrap()
                        .push((hook_key.clone(), entered, deadline));
                    let mut state = hook_probe.state.lock().unwrap();
                    state.active += 1;
                    state.max_active = state.max_active.max(state.active);
                    hook_probe.changed.notify_all();
                    while state.max_active < 2 {
                        let (next, wait) = hook_probe
                            .changed
                            .wait_timeout(state, PROGRESS_CAP)
                            .unwrap();
                        state = next;
                        assert!(
                            !wait.timed_out(),
                            "controller teardown must overlap another worker"
                        );
                    }
                    if slow {
                        while state.completed == 0 {
                            let (next, wait) = hook_probe
                                .changed
                                .wait_timeout(state, PROGRESS_CAP)
                                .unwrap();
                            state = next;
                            assert!(
                                !wait.timed_out(),
                                "a fast controller must complete while the slow controller waits"
                            );
                        }
                    }
                    state.active -= 1;
                    if slow {
                        hook_probe.changed.notify_all();
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "slow controller retire",
                        ));
                    }
                    state.completed += 1;
                    hook_probe.changed.notify_all();
                    Ok(())
                });
            let Entry::Ready { controller, .. } = state.entries.get_mut(key).expect("ready entry")
            else {
                panic!("test entry must be ready");
            };
            controller.set_disconnect_hook_for_test(hook);
        }
    }
    let error = pool
        .shutdown_each(per_controller)
        .expect_err("the slow controller reports its own deadline");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(
        LiveControllerPool::shutdown_worker_count(10),
        SHUTDOWN_WORKERS
    );
    let records = probe.records.lock().unwrap();
    assert_eq!(records.len(), 10);
    for (key, entered, deadline) in records.iter() {
        assert!(
            *deadline <= *entered + per_controller,
            "{key}: shutdown_each must pass an independent per-controller deadline, not the shared batch deadline"
        );
    }
    let probe_state = probe.state.lock().unwrap();
    assert!(
        probe_state.max_active >= 2,
        "a fast controller must run while the slow controller is blocked"
    );
    assert!(
        probe_state.max_active <= SHUTDOWN_WORKERS,
        "the shutdown worker batch is bounded"
    );
    let state = pool.state.lock().unwrap();
    assert!(state.closing);
    assert!(matches!(
        state.entries.get(&slow_key),
        Some(Entry::Ready { usable: false, .. })
    ));
    for key in &keys[1..] {
        assert!(
            !state.entries.contains_key(key),
            "the fast controller completed within its own deadline and was removed"
        );
    }
    drop(state);
    // The retained test entry holds a synthetic hook; clear it instead of
    // letting pool drop retry the hook as a real controller cleanup.
    pool.state.lock().unwrap().entries.clear();
}

#[test]
fn shutdown_settles_udev_once_for_batch_and_restores_entries_on_settle_failure() {
    let dir = tempdir::TempDir::new("live-pool-udev-settle").unwrap();
    let obstruction = dir.path().join("not-a-directory");
    std::fs::write(&obstruction, b"x").unwrap();
    let queue = obstruction.join("queue");
    let controllers = dir.path().join("controllers");
    std::fs::create_dir_all(&controllers).unwrap();
    let registry = crate::distributed::nvmeof::live_connect::open_registry_at_for_test(
        &dir.path().join("registry"),
        &controllers,
        &queue,
        RegistryMode::Retire,
    )
    .unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 4, 1).unwrap();
    let mut targets = Vec::new();
    for index in 0..2 {
        let target = fixture_target(
            &format!("nqn.2026-01.test:udev-batch-{index}"),
            1,
            [1; 16],
            4096,
        );
        let controller = LiveController::deferred_for_test(&registry, dir.path(), &target).unwrap();
        let lease = Arc::new(LiveControllerLease {
            binding: LiveNamespaceBinding {
                namespace_path: dir.path().join(format!("wal-{index}")),
                transport: target.transport,
                nqn: target.nqn.clone(),
                uuid: target.uuid,
                nsid: 1,
                bytes: 4096,
                block_size: 4096,
                access: LiveNamespaceAccess::ReadWrite,
            },
            pin: Arc::new(()),
            instance: 0,
            path: 0,
            expected_paths: 1,
            resolver: controller.resolver(),
            namespaces: Mutex::new(HashMap::new()),
            local_fixture: false,
            local_targets: None,
            #[cfg(test)]
            controller_lost_override: std::sync::atomic::AtomicU8::new(0),
        });
        let mut identity = Identity {
            target: target.clone(),
            host_nqn: "nqn.2026-01.test:host".into(),
            host_id: [2; 16],
            access: LiveNamespaceAccess::ReadWrite,
            path: target.path,
            serving: false,
            file: None,
        };
        identity.target.nsid = 0;
        identity.target.uuid = [0; 16];
        pool.state.lock().unwrap().entries.insert(
            (target.nqn.clone(), target.path),
            Entry::Ready {
                identity,
                lease,
                controller,
                usable: true,
                last_used: 0,
            },
        );
        targets.push(target);
    }
    let error = pool
        .shutdown(Instant::now() + PROGRESS_CAP)
        .expect_err("the invalid udev queue must fail the batch settle");
    assert!(
        error.to_string().contains("inspect udev queue"),
        "the batch settle must report the queue inspection error: {error}"
    );
    {
        let state = pool.state.lock().unwrap();
        assert!(state.closing);
        for target in &targets {
            assert!(
                matches!(
                    state.entries.get(&(target.nqn.clone(), target.path)),
                    Some(Entry::Ready { usable: false, .. })
                ),
                "a failed settle retains {} unusable for retry",
                target.nqn
            );
        }
    }
    std::fs::remove_file(&obstruction).unwrap();
    std::fs::create_dir(&obstruction).unwrap();
    pool.shutdown(Instant::now() + PROGRESS_CAP)
        .expect("the retry after the queue is clear deletes the controllers");
    assert!(pool.state.lock().unwrap().entries.is_empty());
}

fn cache_two_archive_paths(
    pool: &LiveControllerPool,
    dir: &std::path::Path,
    nqn: &str,
) -> (LiveConnectTarget, LiveConnectTarget) {
    let target0 = fixture_target(nqn, 1, [1; 16], 4096);
    let mut target1 = target0.clone();
    target1.path = 1;
    let path0 = dir.join("archive-0");
    let path1 = dir.join("archive-1");
    std::fs::File::create(&path0)
        .unwrap()
        .set_len(4096)
        .unwrap();
    std::fs::File::create(&path1)
        .unwrap()
        .set_len(4096)
        .unwrap();
    pool.cache_local_shared_namespace(&target0, "nqn.2026-01.test:host", [2; 16], &path0)
        .unwrap();
    pool.cache_local_shared_namespace(&target1, "nqn.2026-01.test:host", [2; 16], &path1)
        .unwrap();
    (target0, target1)
}

#[test]
fn pool_keys_archive_paths_separately() {
    let dir = tempdir::TempDir::new("live-pool-paths").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 4, 2).unwrap();
    let (target0, _target1) =
        cache_two_archive_paths(&pool, dir.path(), "nqn.2026-01.test:archive");
    assert_eq!(
        pool.state.lock().unwrap().entries.len(),
        2,
        "one pool entry per archive path"
    );
    assert!(pool.cached_lease(&target0.nqn, 0).is_some());
    assert!(pool.cached_lease(&target0.nqn, 1).is_some());
    assert_eq!(
        pool.cached_leases(&target0.nqn).len(),
        2,
        "the per-NQN lease list returns every path"
    );
    pool.shutdown(Instant::now() + PROGRESS_CAP).unwrap();
}

#[test]
fn any_path_loss_evicts_all_archive_paths() {
    let dir = tempdir::TempDir::new("live-pool-path-loss").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 4, 2).unwrap();
    let (target0, _target1) =
        cache_two_archive_paths(&pool, dir.path(), "nqn.2026-01.test:archive");
    let lease0 = pool.cached_lease(&target0.nqn, 0).unwrap();
    lease0.force_controller_lost(true);
    pool.evict_lost(&target0.nqn, Instant::now() + PROGRESS_CAP)
        .unwrap();
    assert!(
        pool.cached_lease(&target0.nqn, 0).is_none(),
        "the lost path is evicted"
    );
    assert!(
        pool.cached_lease(&target0.nqn, 1).is_none(),
        "every path of the NQN is evicted on any path loss"
    );
}

#[test]
fn archive_retirement_evicts_all_paths() {
    let dir = tempdir::TempDir::new("live-pool-path-retire").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 4, 2).unwrap();
    let (target0, _target1) =
        cache_two_archive_paths(&pool, dir.path(), "nqn.2026-01.test:archive");
    let leases = pool.cached_leases(&target0.nqn);
    assert_eq!(leases.len(), 2);
    let deadline = Instant::now() + PROGRESS_CAP;
    for lease in leases {
        pool.evict_lease(&lease, deadline).unwrap();
    }
    assert!(
        pool.cached_leases(&target0.nqn).is_empty(),
        "retirement evicts every path before the shard is deleted"
    );
}

#[test]
fn resource_budget_counts_each_archive_path() {
    let dir = tempdir::TempDir::new("live-pool-path-budget").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::with_resource_budget(
        registry,
        4,
        2,
        Some(ControllerResourceBudget {
            max_mr: 640,
            max_qp: 5,
        }),
    )
    .unwrap();
    let target0 = fixture_target("nqn.2026-01.test:archive", 1, [1; 16], 4096);
    let mut target1 = target0.clone();
    target1.path = 1;
    let path0 = dir.path().join("archive-0");
    let path1 = dir.path().join("archive-1");
    std::fs::File::create(&path0)
        .unwrap()
        .set_len(4096)
        .unwrap();
    std::fs::File::create(&path1)
        .unwrap()
        .set_len(4096)
        .unwrap();
    pool.register_local_target(&target0, LiveNamespaceAccess::ReadOnly, path0)
        .unwrap();
    pool.register_local_target(&target1, LiveNamespaceAccess::ReadOnly, path1)
        .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    let (lease0, _, _) = pool
        .acquire_shared(
            &target0,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadOnly,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            deadline,
        )
        .unwrap();
    drop(lease0);
    let error = match pool.acquire_shared(
        &target1,
        "nqn.2026-01.test:host",
        [2; 16],
        LiveNamespaceAccess::ReadOnly,
        ControllerAdoption::Adopt {
            owner_incarnation: None,
        },
        deadline,
    ) {
        Ok(_) => panic!("a second archive path must not exceed the budget"),
        Err(error) => error,
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::OutOfMemory,
        "the budget counts each archive path: {error}"
    );
    pool.shutdown(deadline).unwrap();
}
