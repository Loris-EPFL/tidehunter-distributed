use super::*;

#[test]
fn a_full_pool_evicts_the_least_recently_used_idle_controller() {
    let dir = tempdir::TempDir::new("live-pool-lru").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 4, 1).unwrap();
    let busy = sealed_target("nqn.2026-01.test:lru-busy");
    let reused = sealed_target("nqn.2026-01.test:lru-reused");
    let coldest = sealed_target("nqn.2026-01.test:lru-coldest");
    let newest = sealed_target("nqn.2026-01.test:lru-newest");
    let held = acquire_local_sealed(&pool, dir.path(), &busy);
    drop(acquire_local_sealed(&pool, dir.path(), &reused));
    drop(acquire_local_sealed(&pool, dir.path(), &coldest));
    drop(acquire_local_sealed(&pool, dir.path(), &newest));
    let (_, how) = pool
        .get_or_connect(
            &reused,
            "nqn.2026-01.test:host",
            [2; 16],
            LiveNamespaceAccess::ReadOnly,
            Instant::now() + PROGRESS_CAP,
        )
        .unwrap();
    assert_eq!(how, LivePoolAcquisition::Reused);
    // An entry whose delete failed is the last choice, however old.
    let broken = ready_idle(&pool, dir.path(), "nqn.2026-01.test:lru-broken");
    if let Some(Entry::Ready { usable, .. }) =
        pool.state.lock().unwrap().entries.get_mut(&broken.nqn)
    {
        *usable = false;
    }
    pool.raise_capacity(5);
    drop(acquire_local_sealed(
        &pool,
        dir.path(),
        &sealed_target("nqn.2026-01.test:lru-fifth"),
    ));
    let state = pool.state.lock().unwrap();
    assert!(
        !state.entries.contains_key(&coldest.nqn),
        "the controller used longest ago makes room"
    );
    for kept in [&busy, &reused, &newest, &broken] {
        assert!(state.entries.contains_key(&kept.nqn), "{} stays", kept.nqn);
    }
    drop(state);
    drop(held);
    pool.shutdown(Instant::now() + PROGRESS_CAP).unwrap();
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
            None,
            deadline,
        )
        .unwrap();
    pool.shutdown_idle_each(Duration::from_secs(1))
        .expect("idle controllers disconnect despite a busy one");
    {
        let state = pool.state.lock().unwrap();
        assert!(
            state.entries.contains_key(&busy_target.nqn),
            "the busy controller is retained for recovery"
        );
        assert!(
            !state.entries.contains_key(&idle_target.nqn),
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
            None,
            deadline,
        )
        .unwrap();
    assert_eq!(how, LivePoolAcquisition::Reused);
    {
        let mut state = pool.state.lock().unwrap();
        if let Some(Entry::Ready { identity, .. }) = state.entries.get_mut(&target.nqn) {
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
        pool.state.lock().unwrap().entries.contains_key(&target.nqn),
        "an unrelated subsystem keeps its controller"
    );
    // Its own victim defers while an external lease keeps it busy.
    assert_eq!(
        pool.evict_files(0, 1, 4096, &[0], deadline).unwrap(),
        RetirementResult::Busy
    );
    assert!(
        pool.state.lock().unwrap().entries.contains_key(&target.nqn),
        "a busy controller stays cached"
    );
    drop(held);
    assert_eq!(
        pool.evict_files(0, 1, 4096, &[0], deadline).unwrap(),
        RetirementResult::Completed
    );
    assert!(
        !pool.state.lock().unwrap().entries.contains_key(&target.nqn),
        "an idle controller of the victim subsystem is retired"
    );
    pool.shutdown(deadline).unwrap();
}

#[test]
fn delete_runs_without_the_pool_lock_and_a_failed_delete_is_retried() {
    let dir = tempdir::TempDir::new("live-pool-close").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:one");
    let deadline = Instant::now() + PROGRESS_CAP;
    let key = target.nqn.clone();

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
    register_member(&pool, dir.path(), &target);
    // The next acquisition deletes it again and connects a new one.
    pool.get_or_connect(
        &target,
        "nqn.2026-01.test:host",
        [2; 16],
        LiveNamespaceAccess::ReadWrite,
        deadline,
    )
    .unwrap();
    assert!(matches!(
        pool.state.lock().unwrap().entries.get(&key),
        Some(Entry::Ready { usable: true, .. })
    ));
}

/// Serve `target` from a file, so that a connect needs no fabrics device.
fn register_member(pool: &LiveControllerPool, dir: &std::path::Path, target: &LiveConnectTarget) {
    let path = dir.join("wal");
    std::fs::File::create(&path)
        .and_then(|file| file.set_len(target.bytes))
        .unwrap();
    pool.register_local_target(target, LiveNamespaceAccess::ReadWrite, path)
        .unwrap();
}

#[test]
fn callers_for_a_closing_target_wait_for_the_delete_to_end() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempdir::TempDir::new("live-pool-wait").unwrap();
    let registry =
        LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire).unwrap();
    let pool = LiveControllerPool::new(registry, 2, 1).unwrap();
    let target = ready_idle(&pool, dir.path(), "nqn.2026-01.test:two");
    register_member(&pool, dir.path(), &target);
    let key = target.nqn.clone();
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
        // after the delete ended, deletes again and connects.
        let (result, delete_had_ended) = waiter.join().unwrap();
        assert!(delete_had_ended);
        assert!(result.is_ok(), "{:?}", result.err());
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
        .cached_lease(&target.nqn)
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
            None,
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
        pool.cached_lease(&target.nqn).is_some(),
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
        None,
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
        pool.cached_lease(&target.nqn).is_none(),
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
            None,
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
        .cached_lease(&target.nqn)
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
        pool.cached_lease(&target.nqn).is_none(),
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
        None,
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
        pool.cached_lease(&target.nqn).is_none(),
        "a lost reconnect releases its entry"
    );
    let (fresh, how, _) = pool
        .acquire_shared(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            None,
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
        .cached_lease(&target.nqn)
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
        pool.cached_lease(&target.nqn).is_none(),
        "the failed lease is no longer cached"
    );
    // A Fresh retry reaches the connect path instead of reusing the lease.
    let (fresh, how, _) = pool
        .acquire_file(
            &target,
            HOST,
            [2; 16],
            LiveNamespaceAccess::ReadWrite,
            Some([5; 16]),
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
