use super::*;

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
    let keys: Vec<String> = (0..10)
        .map(|index| format!("nqn.2026-01.test:parallel-{index}"))
        .collect();
    for key in &keys {
        let _ = ready_idle(&pool, dir.path(), key);
    }
    let per_controller = Duration::from_secs(1);
    let slow_key = keys[0].clone();
    let probe = Arc::new(Probe::default());
    {
        let mut state = pool.state.lock().unwrap();
        for key in &keys {
            let hook_key = key.clone();
            let hook_probe = Arc::clone(&probe);
            let slow = hook_key == slow_key;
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
            resolver: controller.resolver(),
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
            target.nqn.clone(),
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
                    state.entries.get(&target.nqn),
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
