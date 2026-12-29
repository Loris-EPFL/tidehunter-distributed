use super::*;

/// A verified loss raised while creating a fresh controller leaves its
/// durable intent behind, so the failed acquisition quarantines the entry.
/// The next connect, `Fresh` or `Adopt`, clears that entry and connects.
#[test]
fn the_next_connect_clears_a_completed_quarantine() {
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
        Some([1; 16]),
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
            pool.state.lock().unwrap().entries.get(&target.nqn),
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
            Some([2; 16]),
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

    // Reads and writes adopt: their retry clears it too.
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
        None,
        deadline,
    ) {
        Ok(_) => panic!("the after-reserve loss must fail the first connect"),
        Err(error) => error,
    };
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "the Adopt first connect keeps the lost cause: {error}"
    );
    let path = dir.path().join("wal");
    std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
    pool.register_local_target(&target, LiveNamespaceAccess::ReadWrite, path)
        .unwrap();
    pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        None,
        deadline,
    )
    .expect("an Adopt retry clears the completed quarantine");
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
    // The retry of a refused connect through the real connect path: the errno
    // of the fabrics write reaches the classification, and a refused attempt
    // leaves nothing that stops the next one.
    registry.fail_next_connect_rejected();
    registry.fail_next_connect_rejected();
    let mut retries = 1;
    let refused = crate::distributed::nvmeof::live_connect::retry_refused_connect(
        &target.nqn,
        || {
            // Asked before and after the one wait.
            retries += 1;
            (retries <= 3).then(|| Instant::now() + PROGRESS_CAP)
        },
        || {
            pool.acquire_shared(
                &target,
                HOST,
                [2; 16],
                LiveNamespaceAccess::ReadWrite,
                None,
                Instant::now() + PROGRESS_CAP,
            )
        },
    );
    let refused = match refused {
        Ok(_) => panic!("both armed connects are refused"),
        Err(error) => error,
    };
    assert!(
        crate::distributed::nvmeof::live_connect::is_refused_connect(&refused),
        "{refused}"
    );
    assert_eq!(pool.connect_attempts(), 2, "one retry: {refused}");

    registry.fail_next_connect_rejected();
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        None,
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
            .has_intent(&target.nqn, HOST)
            .expect("read registry intents"),
        "an absent controller resolves the durable intent"
    );
    assert!(
        !matches!(
            pool.state.lock().unwrap().entries.get(&target.nqn),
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
            None,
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
/// the durable intent and fails that connect; the next one is not blocked.
#[test]
fn ambiguous_connect_rejection_keeps_the_intent_until_the_next_connect() {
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
        None,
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
            .has_intent(&target.nqn, HOST)
            .expect("read registry intents"),
        "a matching controller keeps the durable intent"
    );
    assert!(
        matches!(
            pool.state.lock().unwrap().entries.get(&target.nqn),
            Some(Entry::Quarantined {
                cause: QuarantineCause::Completed,
                ..
            })
        ),
        "an ambiguous rejection quarantines the entry"
    );
    pool.fail_next_connect_rejected_for_test();
    let error = match pool.acquire_shared(
        &target,
        HOST,
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        None,
        deadline,
    ) {
        Ok(_) => panic!("the injected rejection fails the retry"),
        Err(error) => error,
    };
    assert!(
        !error.to_string().contains("quarantined"),
        "a completed outcome does not block the next connect: {error}"
    );
}

/// A connect that returns after its caller gave up ends the block: the late
/// controller and its intent are removed, and the next acquisition starts a
/// new connect.
#[test]
fn a_late_connect_ends_the_quarantine_and_leaves_no_controller() {
    late_connect_ends_the_quarantine(true);
}

/// As above for a connect that fails late.
#[test]
fn a_late_connect_failure_ends_the_quarantine() {
    late_connect_ends_the_quarantine(false);
}

fn late_connect_ends_the_quarantine(late_success: bool) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const HOST: &str = "nqn.2026-01.test:host";
    let dir = tempdir::TempDir::new("live-pool-late-connect").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Adopt).unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 2, 1).unwrap();
    let target = fixture_target("nqn.2026-01.test:late-connect", 1, [1; 16], 4096);
    let base = Instant::now();
    let deadline = base + PROGRESS_CAP;
    let ticks = Arc::new(AtomicUsize::new(0));
    let clock_ticks = Arc::clone(&ticks);
    registry.set_connect_clock_for_test(Arc::new(move || {
        // As in the worker-uncertain test: the post-spawn check is expired.
        if clock_ticks.fetch_add(1, Ordering::SeqCst) == 2 {
            base + PROGRESS_CAP + Duration::from_millis(1)
        } else {
            base
        }
    }));
    // Reads and writes connect with `Adopt`.
    let acquire = |deadline| {
        pool.acquire_file(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadOnly,
            None,
            deadline,
            (0, 1, 0),
        )
        .map(drop)
    };
    let (entered, release) = if late_success {
        registry.block_next_connect_worker_that_succeeds()
    } else {
        registry.block_next_connect_worker()
    };
    let error = acquire(deadline).expect_err("the held worker outlives its caller");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    entered
        .recv_timeout(PROGRESS_CAP)
        .expect("the worker spawned");
    let error = acquire(deadline).expect_err("an outstanding connect blocks the subsystem");
    assert!(error.to_string().contains("quarantined"), "{error}");
    release.try_send(()).expect("let the connect return");
    let started = Instant::now();
    // A late success removes its controller and intent; a late failure leaves
    // the intent, which the next connect clears.
    while late_success
        && registry
            .has_intent(&target.nqn, HOST)
            .expect("readable registry")
    {
        assert!(
            started.elapsed() < PROGRESS_CAP,
            "the late controller and its intent are removed"
        );
        std::thread::yield_now();
    }
    // The next connect starts a worker again: hold it so that it opens no
    // fabrics device.
    let (entered_again, release_again) = registry.block_next_connect_worker();
    release_again
        .try_send(())
        .expect("release the second worker in advance");
    loop {
        // The worker publishes its return just after it removes the intent.
        let _ = acquire(deadline);
        if entered_again.try_recv().is_ok() {
            break;
        }
        assert!(
            started.elapsed() < PROGRESS_CAP,
            "the returned connect ends the block"
        );
        std::thread::yield_now();
    }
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
        Some([3; 16]),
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
            pool.state.lock().unwrap().entries.get(&target.nqn),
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
        Some([4; 16]),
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
