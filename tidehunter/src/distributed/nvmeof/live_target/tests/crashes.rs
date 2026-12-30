use super::*;

#[test]
fn crash_at_every_configfs_step_of_open_recovers() {
    let steps = {
        let f = Fixture::new();
        let count = Arc::new(AtomicUsize::new(0));
        let manager = f.open_with(counting_hook(count.clone())).unwrap();
        drop(manager);
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(steps > 0);
    for step in 0..steps {
        let f = Fixture::new();
        assert!(
            f.open_with(fail_at(step)).is_err(),
            "step {step} did not reach the injected crash"
        );
        assert_recovery(&f, None, &[]);
    }
}

#[test]
fn crash_at_every_configfs_step_of_writable_export_recovers() {
    crash_cuts(nothing, |f, manager, _| {
        manager
            .export_permanent(&f.name(0), f.file.clone(), false)
            .map(drop)
    });
}

#[test]
fn crash_at_every_configfs_step_of_readonly_export_recovers() {
    crash_cuts(nothing, |f, manager, _| {
        manager
            .export_permanent(&f.name(0), f.file.clone(), true)
            .map(drop)
    });
}

#[test]
fn crash_at_every_configfs_step_of_permanent_export_recovers() {
    crash_cuts(writable, |f, manager, _| {
        manager
            .export_permanent(&f.name(1), f.extra_wal("wal-1"), false)
            .map(drop)
    });
}

#[test]
fn crash_at_every_configfs_step_of_write_protect_recovers() {
    crash_cuts(writable_and_readonly, |_, manager, prepared| {
        manager.write_protect(&prepared.bindings)
    });
}

#[test]
fn crash_at_every_configfs_step_of_revocation_recovers() {
    crash_cuts(writable_and_readonly, |_, manager, prepared| {
        manager.revoke_all(&prepared.bindings.iter().collect::<Vec<_>>())
    });
}

#[test]
fn crash_at_every_configfs_step_of_retirement_recovers() {
    let steps = {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let binding = manager
            .export_permanent(&f.name(0), f.file.clone(), false)
            .unwrap();
        manager.revoke(&binding).unwrap();
        fs::remove_file(&f.file.path).unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        manager.set_configfs_hook(counting_hook(count.clone()));
        manager.retire_deleted_file(&f.file).unwrap();
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(steps > 0);
    for step in 0..steps {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let identity = manager.identity().unwrap();
        let binding = manager
            .export_permanent(&f.name(0), f.file.clone(), false)
            .unwrap();
        manager.revoke(&binding).unwrap();
        fs::remove_file(&f.file.path).unwrap();
        manager.set_configfs_hook(fail_at(step));
        assert!(
            manager.retire_deleted_file(&f.file).is_err(),
            "step {step} did not reach the injected crash"
        );
        drop(manager);
        let mut reopened = reopen_after_drop(&f, Some(identity)).unwrap();
        if reopened.sealed_file(&f.file.path).unwrap().is_some() {
            reopened.retire_deleted_file(&f.file).unwrap();
        }
        assert!(reopened.sealed_file(&f.file.path).unwrap().is_none());
        reopened.shutdown().unwrap();
    }
}

#[test]
fn crash_at_every_configfs_step_of_shutdown_recovers() {
    crash_cuts(writable_and_readonly, |_, manager, _| manager.shutdown());
}

#[test]
fn crash_at_every_configfs_step_of_archive_replacement_recovers() {
    let steps = {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let second = f.extra_wal("wal-archive-1");
        let old = archive_items_for_epoch(&f, 2, &second);
        manager.export_archive_shard(&old[0].0.nqn, &old).unwrap();
        manager.publish_archive_shard(&old[0].0.nqn).unwrap();
        let next = archive_items_for_epoch(&f, 3, &second);
        manager.export_archive_shard(&next[0].0.nqn, &next).unwrap();
        manager.publish_archive_shard(&next[0].0.nqn).unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        manager.set_configfs_hook(counting_hook(count.clone()));
        manager
            .revoke_except_subsystems(std::slice::from_ref(&next[0].0.nqn))
            .unwrap();
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(steps > 0, "archive replacement mutated no configfs object");
    for step in 0..steps {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let identity = manager.identity().unwrap();
        let second = f.extra_wal("wal-archive-1");
        let old = archive_items_for_epoch(&f, 2, &second);
        manager.export_archive_shard(&old[0].0.nqn, &old).unwrap();
        manager.publish_archive_shard(&old[0].0.nqn).unwrap();
        let next = archive_items_for_epoch(&f, 3, &second);
        manager.export_archive_shard(&next[0].0.nqn, &next).unwrap();
        manager.publish_archive_shard(&next[0].0.nqn).unwrap();
        manager.set_configfs_hook(fail_at(step));
        assert!(
            manager
                .revoke_except_subsystems(std::slice::from_ref(&next[0].0.nqn))
                .is_err(),
            "step {step} did not reach the injected crash"
        );
        // Retry without restarting: the sweep is idempotent and must not
        // quarantine the target.
        manager.set_configfs_hook(Box::new(|_| Ok(())));
        manager
            .revoke_except_subsystems(std::slice::from_ref(&next[0].0.nqn))
            .unwrap();
        assert!(
            manager.poisoned.is_none(),
            "step {step}: failed sweep poisoned the target"
        );
        assert!(
            !f.configfs.join("subsystems").join(&old[0].0.nqn).exists(),
            "step {step}: old archive subsystem remained after retry"
        );
        let next_sub = f.configfs.join("subsystems").join(&next[0].0.nqn);
        assert!(
            next_sub.join("namespaces/1/enable").is_file()
                && next_sub.join("namespaces/2/enable").is_file(),
            "step {step}: new archive namespaces must remain enabled"
        );
        assert!(
            f.configfs
                .join("ports/42/subsystems")
                .join(&next[0].0.nqn)
                .exists(),
            "step {step}: new archive must stay public"
        );
        assert!(
            manager
                .exports
                .iter()
                .any(|export| export.binding.nqn == next[0].0.nqn),
            "step {step}: new archive exports must remain"
        );
        assert!(
            manager.pins.keys().any(|(nqn, _)| nqn == &next[0].0.nqn),
            "step {step}: new archive pins must remain"
        );
        drop(manager);
        let mut reopened = reopen_after_drop(&f, Some(identity)).unwrap();
        assert!(
            owned_subsystems(&f).is_empty(),
            "partial archive replacement remained after step {step}"
        );
        reopened.shutdown().unwrap();
    }
}

#[test]
fn crash_at_every_configfs_step_of_deferred_archive_teardown_recovers() {
    let setup = |f: &Fixture| {
        let mut manager = f.open().unwrap();
        let second = f.extra_wal("wal-archive-1");
        let old = archive_items_for_epoch(f, 2, &second);
        manager.export_archive_shard(&old[0].0.nqn, &old).unwrap();
        manager.publish_archive_shard(&old[0].0.nqn).unwrap();
        let next = archive_items_for_epoch(f, 3, &second);
        manager.export_archive_shard(&next[0].0.nqn, &next).unwrap();
        manager.publish_archive_shard(&next[0].0.nqn).unwrap();
        (manager, old[0].0.nqn.clone(), next[0].0.nqn.clone())
    };
    let unpublish_steps = {
        let f = Fixture::new();
        let (mut manager, old_nqn, _) = setup(&f);
        let count = Arc::new(AtomicUsize::new(0));
        manager.set_configfs_hook(counting_hook(count.clone()));
        manager
            .unpublish_subsystems(std::slice::from_ref(&old_nqn))
            .unwrap();
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(unpublish_steps > 0, "unpublish mutated no configfs object");
    for step in 0..unpublish_steps {
        let f = Fixture::new();
        let (mut manager, old_nqn, next_nqn) = setup(&f);
        manager.set_configfs_hook(fail_at(step));
        assert!(
            manager
                .unpublish_subsystems(std::slice::from_ref(&old_nqn))
                .is_err(),
            "unpublish step {step} did not reach the injected crash"
        );
        manager.set_configfs_hook(Box::new(|_| Ok(())));
        manager
            .unpublish_subsystems(std::slice::from_ref(&old_nqn))
            .unwrap();
        assert!(
            !f.configfs
                .join("ports/42/subsystems")
                .join(&old_nqn)
                .exists(),
            "unpublish step {step}: old archive must be unpublished"
        );
        assert!(
            f.configfs
                .join("ports/42/subsystems")
                .join(&next_nqn)
                .exists(),
            "unpublish step {step}: new archive must stay public"
        );
        drop(manager);
        let mut reopened = reopen_after_drop(&f, None).unwrap();
        assert!(
            owned_subsystems(&f).is_empty(),
            "unpublish step {step}: leftover subsystem after recovery"
        );
        reopened.shutdown().unwrap();
    }
    let revoke_steps = {
        let f = Fixture::new();
        let (mut manager, old_nqn, _) = setup(&f);
        manager
            .unpublish_subsystems(std::slice::from_ref(&old_nqn))
            .unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        manager.set_configfs_hook(counting_hook(count.clone()));
        manager
            .revoke_subsystems(std::slice::from_ref(&old_nqn))
            .unwrap();
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(
        revoke_steps > 0,
        "deferred teardown mutated no configfs object"
    );
    for step in 0..revoke_steps {
        let f = Fixture::new();
        let (mut manager, old_nqn, next_nqn) = setup(&f);
        manager
            .unpublish_subsystems(std::slice::from_ref(&old_nqn))
            .unwrap();
        manager.set_configfs_hook(fail_at(step));
        assert!(
            manager
                .revoke_subsystems(std::slice::from_ref(&old_nqn))
                .is_err(),
            "teardown step {step} did not reach the injected crash"
        );
        manager.set_configfs_hook(Box::new(|_| Ok(())));
        manager
            .revoke_subsystems(std::slice::from_ref(&old_nqn))
            .unwrap();
        assert!(
            !f.configfs.join("subsystems").join(&old_nqn).exists(),
            "teardown step {step}: old archive subsystem remained"
        );
        assert!(
            f.configfs.join("subsystems").join(&next_nqn).exists(),
            "teardown step {step}: new archive subsystem must remain"
        );
        assert!(
            f.configfs
                .join("ports/42/subsystems")
                .join(&next_nqn)
                .exists(),
            "teardown step {step}: new archive must stay public"
        );
        drop(manager);
        let mut reopened = reopen_after_drop(&f, None).unwrap();
        assert!(
            owned_subsystems(&f).is_empty(),
            "teardown step {step}: leftover subsystem after recovery"
        );
        reopened.shutdown().unwrap();
    }
}

#[test]
fn crash_at_every_configfs_step_of_archive_staging_recovers() {
    let setup = |f: &Fixture| {
        let manager = f.open().unwrap();
        let second = f.extra_wal("wal-archive-1");
        let items = archive_items_for_epoch(f, 2, &second);
        (manager, items)
    };
    let steps = {
        let f = Fixture::new();
        let (mut manager, items) = setup(&f);
        let count = Arc::new(AtomicUsize::new(0));
        manager.set_configfs_hook(counting_hook(count.clone()));
        manager
            .export_archive_shard_staged(&items[0].0.nqn, &items)
            .unwrap();
        manager
            .unpublish_subsystems(std::slice::from_ref(&items[0].0.nqn))
            .unwrap();
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(steps > 0, "staging mutated no configfs object");
    for step in 0..steps {
        let f = Fixture::new();
        let (mut manager, items) = setup(&f);
        manager.set_configfs_hook(fail_at(step));
        let result = manager
            .export_archive_shard_staged(&items[0].0.nqn, &items)
            .and_then(|_| manager.unpublish_subsystems(std::slice::from_ref(&items[0].0.nqn)));
        assert!(
            result.is_err(),
            "step {step} did not reach the injected crash"
        );
        assert!(
            manager.poisoned.is_none(),
            "step {step}: a staging failure must not quarantine the target"
        );
        drop(manager);
        let mut reopened = reopen_after_drop(&f, None).unwrap();
        assert!(
            owned_subsystems(&f).is_empty(),
            "step {step}: partial staged shard remained after recovery"
        );
        reopened.set_configfs_hook(Box::new(|_| Ok(())));
        reopened
            .export_archive_shard_staged(&items[0].0.nqn, &items)
            .unwrap();
        reopened
            .unpublish_subsystems(std::slice::from_ref(&items[0].0.nqn))
            .unwrap();
        assert!(
            f.configfs.join("subsystems").join(&items[0].0.nqn).exists(),
            "step {step}: staged shard must exist after recovery"
        );
        assert!(
            !f.configfs
                .join("ports/42/subsystems")
                .join(&items[0].0.nqn)
                .exists(),
            "step {step}: staged shard must be unpublished"
        );
        reopened.shutdown().unwrap();
    }
}

#[test]
fn crash_at_every_configfs_step_of_archive_export_recovers() {
    let steps = {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let items = archive_items(&f);
        let count = Arc::new(AtomicUsize::new(0));
        manager.set_configfs_hook(counting_hook(count.clone()));
        manager
            .export_archive_shard(&items[0].0.nqn, &items)
            .unwrap();
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(steps > 0, "archive export mutated no configfs object");
    for step in 0..steps {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let identity = manager.identity().unwrap();
        let items = archive_items(&f);
        manager.set_configfs_hook(fail_at(step));
        assert!(
            manager
                .export_archive_shard(&items[0].0.nqn, &items)
                .is_err(),
            "step {step} did not reach the injected crash"
        );
        drop(manager);
        let mut reopened = reopen_after_drop(&f, Some(identity)).unwrap();
        assert!(
            owned_subsystems(&f).is_empty(),
            "partial archive subsystem remained after export step {step}"
        );
        assert!(
            !f.configfs
                .join("ports/42/subsystems")
                .join(&items[0].0.nqn)
                .exists(),
            "partial archive was public after export step {step}"
        );
        reopened.shutdown().unwrap();
    }
}

#[test]
fn crash_at_every_configfs_step_of_archive_publish_recovers() {
    let steps = {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let items = archive_items(&f);
        manager
            .export_archive_shard(&items[0].0.nqn, &items)
            .unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        manager.set_configfs_hook(counting_hook(count.clone()));
        manager.publish_archive_shard(&items[0].0.nqn).unwrap();
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(steps > 0, "archive publish mutated no configfs object");
    for step in 0..steps {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let identity = manager.identity().unwrap();
        let items = archive_items(&f);
        manager
            .export_archive_shard(&items[0].0.nqn, &items)
            .unwrap();
        manager.set_configfs_hook(fail_at(step));
        assert!(
            manager.publish_archive_shard(&items[0].0.nqn).is_err(),
            "step {step} did not reach the injected crash"
        );
        drop(manager);
        let mut reopened = reopen_after_drop(&f, Some(identity)).unwrap();
        assert!(
            owned_subsystems(&f).is_empty(),
            "partial archive subsystem remained after publish step {step}"
        );
        assert!(
            !f.configfs
                .join("ports/42/subsystems")
                .join(&items[0].0.nqn)
                .exists(),
            "partial archive was public after publish step {step}"
        );
        reopened.shutdown().unwrap();
    }
}
