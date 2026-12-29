use super::*;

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
            None,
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
            None,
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

/// A ready cached controller whose identity differs from the requested target
/// is a configuration mismatch, not a transient loss: fail closed and leave the
/// entry untouched.
#[test]
fn ready_identity_mismatch_is_refused_without_replacing_the_controller() {
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-ready-identity").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:ready-identity");
    let mut changed = target.clone();
    changed.bytes = 8192;
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &changed,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        None,
        deadline,
    ) {
        Ok(_) => panic!("a ready controller with another identity is refused"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("controller identity conflicts"));
    assert!(
        pool.cached_lease(&target.nqn).is_some(),
        "the refused entry is left unchanged"
    );
    pool.shutdown(deadline).unwrap();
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
            None,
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
            None,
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
        .insert(target.nqn.clone(), Entry::Pending(identity));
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
        serving: false,
        file: None,
    };
    quarantined_identity.target.nsid = 0;
    quarantined_identity.target.uuid = [0; 16];
    pool.state.lock().unwrap().entries.insert(
        target.nqn.clone(),
        Entry::Quarantined {
            cause: QuarantineCause::Completed,
            late: None,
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
        pool.state.lock().unwrap().entries.get(&target.nqn),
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
        resolver: local_resolver(dir.path()),
        namespaces: Mutex::new(HashMap::new()),
        fixture: Default::default(),
        hooks: Default::default(),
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

/// Retirement removes the namespace a controller was connected with. The
/// controller stays live: taking it for lost disconnected the write controller
/// under the writer, whose writes then failed with `ENOSPC`.
#[test]
fn a_retired_connect_time_namespace_does_not_lose_a_live_controller() {
    let dir = tempdir::TempDir::new("live-pool-retired-namespace").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:retired");
    // A sysfs stand-in of a live controller. The namespace node of the fixture
    // binding does not exist, as after the retirement of its file.
    let controller = dir.path().join("sysfs").join("nvme-test");
    std::fs::create_dir_all(&controller).unwrap();
    std::fs::write(controller.join("state"), "live\n").unwrap();
    {
        let mut resolver = local_resolver(&controller);
        Arc::get_mut(&mut resolver)
            .expect("the fixture resolver has one owner")
            .set_controller_root_for_test(dir.path().join("sysfs"));
        let mut state = pool.state.lock().unwrap();
        let Some(Entry::Ready { lease, .. }) = state.entries.get_mut(&target.nqn) else {
            panic!("the fixture entry is ready");
        };
        Arc::get_mut(lease)
            .expect("only the pool holds the lease")
            .resolver = resolver;
    }
    let lease = pool.cached_lease(&target.nqn).unwrap();
    let node = &lease.binding().namespace_path;
    assert!(!node.exists(), "{node:?} must be absent");
    assert!(!lease.controller_lost(), "the controller reads live");
    pool.evict_lost(&target.nqn, Instant::now() + PROGRESS_CAP)
        .unwrap();
    assert!(
        pool.cached_lease(&target.nqn)
            .is_some_and(|kept| Arc::ptr_eq(&kept, &lease)),
        "a live controller stays cached"
    );
    // The probe still sees a controller that the kernel stops.
    std::fs::write(controller.join("state"), "deleting\n").unwrap();
    assert!(lease.controller_lost(), "a deleting controller is lost");
}
