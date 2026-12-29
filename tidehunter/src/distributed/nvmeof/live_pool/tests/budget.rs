use super::*;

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
        !state.entries.contains_key(&first_target.nqn),
        "the least recently used sealed controller is evicted for the new controller"
    );
    assert!(
        state.entries.contains_key(&second_target.nqn)
            && state.entries.contains_key(&third_target.nqn),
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
            None,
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
        None,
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
            .contains_key(&serving_target.nqn),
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
            None,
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
            state.entries.contains_key(&busy_target.nqn),
            "the busy controller is retained for recovery"
        );
        assert!(
            !state.entries.contains_key(&idle_target.nqn),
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
        serving: false,
        file: None,
    };
    identity.target.nsid = 0;
    identity.target.uuid = [0; 16];
    pool.state.lock().unwrap().entries.insert(
        quarantined_target.nqn.clone(),
        Entry::Quarantined {
            cause: QuarantineCause::Completed,
            late: None,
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
        None,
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
