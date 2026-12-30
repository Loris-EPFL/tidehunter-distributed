use super::*;

#[test]
fn resource_budget_evicts_the_least_recently_used_idle_controller() {
    let dir = tempdir::TempDir::new("live-pool-resource-evict").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::with_resource_budget(
        registry,
        8,
        2,
        Some(ControllerResourceBudget {
            max_mr: 192,
            max_qp: 6,
        }),
    )
    .unwrap();
    let busy_target = sealed_target("nqn.2026-01.test:budget-busy");
    let cold_target = sealed_target("nqn.2026-01.test:budget-cold");
    let warm_target = sealed_target("nqn.2026-01.test:budget-warm");
    let new_target = sealed_target("nqn.2026-01.test:budget-new");
    // The oldest controller keeps a lease.
    let busy = acquire_local_sealed(&pool, dir.path(), &busy_target);
    drop(acquire_local_sealed(&pool, dir.path(), &cold_target));
    drop(acquire_local_sealed(&pool, dir.path(), &warm_target));
    drop(acquire_local_sealed(&pool, dir.path(), &new_target));
    let state = pool.state.lock().unwrap();
    assert!(
        !state.entries.contains_key(&cold_target.nqn),
        "the least recently used idle controller makes room"
    );
    for kept in [&busy_target, &warm_target, &new_target] {
        assert!(state.entries.contains_key(&kept.nqn), "{} stays", kept.nqn);
    }
    drop(state);
    drop(busy);
    pool.shutdown(Instant::now() + PROGRESS_CAP).unwrap();
}

#[test]
fn resource_budget_does_not_count_a_controller_whose_delete_failed() {
    let dir = tempdir::TempDir::new("live-pool-resource-stuck").unwrap();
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
    let stuck_target = sealed_target("nqn.2026-01.test:stuck-failed");
    let idle_target = sealed_target("nqn.2026-01.test:stuck-idle");
    drop(acquire_local_sealed(&pool, dir.path(), &stuck_target));
    drop(acquire_local_sealed(&pool, dir.path(), &idle_target));
    let mut state = pool.state.lock().unwrap();
    let controller = LiveControllerPool::begin_close(&mut state, &stuck_target.nqn).unwrap();
    let (state, result) = pool
        .finish_close(state, &stuck_target.nqn, controller, |_| {
            Err(io::Error::other("delete failed"))
        })
        .unwrap();
    assert!(result.is_err());
    drop(state);
    // It needs what both controllers hold, and one of them may stay.
    let mut large = sealed_target("nqn.2026-01.test:stuck-large");
    large.geometry.io_queues = 3;
    let error = match pool.acquire_shared(
        &large,
        "nqn.2026-01.test:host",
        [2; 16],
        LiveNamespaceAccess::ReadOnly,
        None,
        Instant::now() + PROGRESS_CAP,
    ) {
        Ok(_) => panic!("the stuck controller leaves too little of the budget"),
        Err(error) => error,
    };
    assert!(budget_exhausted(&error).is_some(), "{error}");
    assert!(
        pool.cached_lease(&idle_target.nqn).is_some(),
        "the healthy controller is not disconnected for nothing"
    );
    pool.shutdown(Instant::now() + PROGRESS_CAP).unwrap();
}

#[test]
fn resource_budget_disconnects_nothing_when_idle_controllers_hold_too_little() {
    let dir = tempdir::TempDir::new("live-pool-resource-short").unwrap();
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
    let busy_target = sealed_target("nqn.2026-01.test:short-busy");
    let idle_target = sealed_target("nqn.2026-01.test:short-idle");
    let busy = acquire_local_sealed(&pool, dir.path(), &busy_target);
    drop(acquire_local_sealed(&pool, dir.path(), &idle_target));
    // Twice the queues of the idle controller: deleting it is not enough.
    let mut large = sealed_target("nqn.2026-01.test:short-large");
    large.geometry.io_queues = 3;
    let error = match pool.acquire_shared(
        &large,
        "nqn.2026-01.test:host",
        [2; 16],
        LiveNamespaceAccess::ReadOnly,
        None,
        Instant::now() + PROGRESS_CAP,
    ) {
        Ok(_) => panic!("the busy controller leaves too little of the budget"),
        Err(error) => error,
    };
    assert!(budget_exhausted(&error).is_some(), "{error}");
    assert!(
        pool.cached_lease(&idle_target.nqn).is_some(),
        "an eviction that cannot help is not done"
    );
    drop(busy);
    pool.shutdown(Instant::now() + PROGRESS_CAP).unwrap();
}

#[test]
fn resource_budget_refuses_while_every_controller_is_busy() {
    let dir = tempdir::TempDir::new("live-pool-resource-busy").unwrap();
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
    let busy_target = sealed_target("nqn.2026-01.test:busy");
    let busy = acquire_local_sealed(&pool, dir.path(), &busy_target);
    let other = sealed_target("nqn.2026-01.test:other-sealed");
    let path = dir.path().join("other-wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&other, LiveNamespaceAccess::ReadOnly, path)
        .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &other,
        "nqn.2026-01.test:host",
        [2; 16],
        LiveNamespaceAccess::ReadOnly,
        None,
        deadline,
    ) {
        Ok(_) => panic!("a busy controller cannot be evicted"),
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
        controller_resources(busy_target.geometry),
        "the marker carries the requested geometry cost: {marker}"
    );
    assert!(
        error.to_string().contains("bound is 64 MRs and 2 QPs"),
        "the error names the device-derived bound: {error}"
    );
    assert!(
        pool.cached_lease(&busy_target.nqn).is_some(),
        "the busy controller stays cached"
    );
    drop(busy);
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
    let (busy, _) = pool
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
