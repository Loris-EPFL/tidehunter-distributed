use super::*;

#[test]
fn adopt_budget_bounds_kept_intents_and_clean_close_retires_unowned_intents() {
    use crate::distributed::nvmeof::live_pool::{ControllerResourceBudget, controller_resources};
    let temp = tempdir::TempDir::new("adopt-budget").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let mut seeded = Vec::new();
    for index in 0..6u32 {
        let target = adoption_target(&format!("nqn.2026-01.test:budget-{index}"), 1);
        let controller_dir = fixture_controller(
            &root,
            index,
            &target,
            ADOPT_HOST,
            ADOPT_HOST_ID,
            "live",
            target.geometry,
        );
        let intent_path = registry.seed_intent(&adoption_intent(&target)).unwrap();
        seeded.push((intent_path, controller_dir));
    }
    seeded.sort_by(|left, right| left.0.cmp(&right.0));
    let geometry = adoption_target("nqn.2026-01.test:geometry", 1).geometry;
    let (mr, qp) = controller_resources(geometry);
    let budget = ControllerResourceBudget {
        max_mr: mr * 2,
        max_qp: qp * 10,
    };
    let removers: Vec<_> = seeded[2..]
        .iter()
        .map(|(_, controller_dir)| remove_controller_when_deleted(controller_dir.clone()))
        .collect();
    registry.enforce_adopt_budget(Some(budget), 10).unwrap();
    for remover in removers {
        remover.join().unwrap();
    }
    let remaining: Vec<_> = seeded
        .iter()
        .filter(|(intent, _)| intent.exists())
        .collect();
    assert_eq!(
        remaining.len(),
        2,
        "the budget keeps only two adopted intents"
    );
    assert!(
        remaining.iter().all(|(_, controller)| controller.exists()),
        "kept intents retain their live controllers"
    );
    assert!(
        seeded[2..]
            .iter()
            .all(|(intent, controller)| !intent.exists() && !controller.exists()),
        "excess intents and controllers are retired"
    );
    let kept_removers: Vec<_> = remaining
        .iter()
        .map(|(_, controller)| remove_controller_when_deleted(controller.clone()))
        .collect();
    registry.retire_unowned_intents().unwrap();
    for remover in kept_removers {
        remover.join().unwrap();
    }
    assert!(
        seeded
            .iter()
            .all(|(intent, controller)| !intent.exists() && !controller.exists()),
        "clean close retires every pre-existing intent this process never adopted"
    );
}

#[test]
fn kept_adopt_intents_count_against_the_pool_budget_before_a_fresh_connect() {
    use crate::distributed::nvmeof::live_pool::{
        ControllerResourceBudget, LiveControllerPool, controller_budget_exhausted,
        controller_resources,
    };
    let temp = tempdir::TempDir::new("adopt-budget-fresh").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let kept_target = adoption_target("nqn.2026-01.test:kept-budget", 1);
    let controller_dir = fixture_controller(
        &root,
        1,
        &kept_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        kept_target.geometry,
    );
    let intent_path = registry
        .seed_intent(&adoption_intent(&kept_target))
        .unwrap();
    let (mr, qp) = controller_resources(kept_target.geometry);
    let budget = ControllerResourceBudget {
        max_mr: mr,
        max_qp: qp,
    };
    let pool = LiveControllerPool::with_resource_budget(registry.clone(), 4, 2, Some(budget))
        .expect("pool with the device budget");
    assert!(intent_path.exists(), "the kept intent stays durable");
    assert!(controller_dir.exists(), "the kept controller stays live");
    let fresh = adoption_target("nqn.2026-01.test:fresh-budget", 1);
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = match pool.acquire_shared(
        &fresh,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        LiveNamespaceAccess::ReadWrite,
        None,
        deadline,
    ) {
        Ok(_) => panic!("a fresh connect must not exceed the device budget"),
        Err(error) => error,
    };
    assert!(
        controller_budget_exhausted(&error),
        "the bound is typed before touching fabrics: {error}"
    );
    assert_eq!(error.kind(), io::ErrorKind::OutOfMemory);
    assert!(
        !registry.has_intent(&fresh.nqn, ADOPT_HOST).unwrap(),
        "the bound refuses before publishing a fresh intent"
    );
    let remover = remove_controller_when_deleted(controller_dir.clone());
    registry.retire_unowned_intents().unwrap();
    remover.join().unwrap();
    assert!(!intent_path.exists(), "clean close retires the kept intent");
    pool.shutdown(deadline).unwrap();
}

#[test]
fn clean_close_preserves_own_and_adopted_intents() {
    let temp = tempdir::TempDir::new("adopt-preserve").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let unowned_target = adoption_target("nqn.2026-01.test:unowned-preserve", 1);
    let unowned_controller = fixture_controller(
        &root,
        1,
        &unowned_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        unowned_target.geometry,
    );
    let unowned_intent = registry
        .seed_intent(&adoption_intent(&unowned_target))
        .unwrap();
    let own_target = adoption_target("nqn.2026-01.test:own-preserve", 1);
    let own_intent = registry.reserve(&adoption_intent(&own_target)).unwrap();
    let adopted_target = adoption_target("nqn.2026-01.test:adopted-preserve", 1);
    let adopted_controller = fixture_controller(
        &root,
        2,
        &adopted_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        adopted_target.geometry,
    );
    let adopted_intent = registry
        .seed_intent(&adoption_intent(&adopted_target))
        .unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut controller = registry
        .try_adopt_controller(&adopted_target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("the pre-existing controller is adoptable");
    let remover = remove_controller_when_deleted(unowned_controller.clone());
    registry.retire_unowned_intents().unwrap();
    remover.join().unwrap();
    assert!(
        !unowned_intent.exists() && !unowned_controller.exists(),
        "clean close retires the unowned pre-existing intent and controller"
    );
    assert!(
        own_intent.exists(),
        "clean close preserves an intent this process published"
    );
    assert!(
        adopted_intent.exists() && adopted_controller.exists(),
        "clean close preserves an intent this process adopted"
    );
    let remover = remove_controller_when_deleted(adopted_controller.clone());
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(
        !adopted_intent.exists(),
        "disconnect removes the adopted intent"
    );
    registry.remove_intent(&own_intent).unwrap();
}

#[test]
fn retire_intents_where_retires_only_matching_archive_epochs() {
    use crate::distributed::nvmeof::live_storage::{archive_shard_nqn, parse_archive_shard_epoch};
    let temp = tempdir::TempDir::new("retire-archive-epochs").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let database = [9; 16];
    let partition = 2;
    let epoch = 5u64;
    let stale_target = adoption_target(&archive_shard_nqn(database, partition, epoch - 1, 0), 1);
    let current_target = adoption_target(&archive_shard_nqn(database, partition, epoch, 0), 1);
    let write_target = adoption_target("nqn.2026-01.test:wal-current", 1);
    let stale_controller = fixture_controller(
        &root,
        1,
        &stale_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        stale_target.geometry,
    );
    let current_controller = fixture_controller(
        &root,
        2,
        &current_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        current_target.geometry,
    );
    let write_controller = fixture_controller(
        &root,
        3,
        &write_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        write_target.geometry,
    );
    let stale_intent = registry
        .seed_intent(&adoption_intent(&stale_target))
        .unwrap();
    let current_intent = registry
        .seed_intent(&adoption_intent(&current_target))
        .unwrap();
    let write_intent = registry
        .seed_intent(&adoption_intent(&write_target))
        .unwrap();
    let remover = remove_controller_when_deleted(stale_controller.clone());
    registry
        .retire_intents_where(|nqn| {
            parse_archive_shard_epoch(nqn, database, partition)
                .is_some_and(|archive_epoch| archive_epoch < epoch)
        })
        .unwrap();
    remover.join().unwrap();
    assert!(
        !stale_intent.exists() && !stale_controller.exists(),
        "the previous-epoch archive intent and controller are retired"
    );
    assert!(
        current_intent.exists() && current_controller.exists(),
        "the current-epoch archive intent and controller stay"
    );
    assert!(
        write_intent.exists() && write_controller.exists(),
        "the current write intent and controller stay adoptable"
    );
    let current_remover = remove_controller_when_deleted(current_controller.clone());
    let write_remover = remove_controller_when_deleted(write_controller.clone());
    registry.retire_unowned_intents().unwrap();
    current_remover.join().unwrap();
    write_remover.join().unwrap();
    assert!(
        !current_intent.exists() && !write_intent.exists(),
        "cleanup retires the remaining seeded intents"
    );
}

fn assert_partial_shutdown_preserves_seeded_intent<G>(
    insert_blocker: impl FnOnce(
        &crate::distributed::nvmeof::live_pool::LiveControllerPool,
        &LiveConnectTarget,
    ) -> G,
) {
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let temp = tempdir::TempDir::new("adopt-partial-shutdown").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let seeded_target = adoption_target("nqn.2026-01.test:seeded-partial", 1);
    let controller_dir = fixture_controller(
        &root,
        1,
        &seeded_target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        seeded_target.geometry,
    );
    let intent_path = registry
        .seed_intent(&adoption_intent(&seeded_target))
        .unwrap();
    let pool = LiveControllerPool::new(registry.clone(), 4, 2).unwrap();
    let blocker_target = adoption_target("nqn.2026-01.test:blocker-partial", 1);
    let _guard = insert_blocker(&pool, &blocker_target);
    let deadline = Instant::now() + PROGRESS_CAP;
    let error = pool
        .shutdown(deadline)
        .expect_err("the blocker must fail shutdown");
    assert_eq!(
        error.kind(),
        io::ErrorKind::WouldBlock,
        "the blocker keeps its class: {error}"
    );
    assert!(
        intent_path.exists(),
        "a partial shutdown must preserve the seeded intent"
    );
    assert!(
        controller_dir.exists(),
        "a partial shutdown must preserve the seeded controller"
    );
    pool.clear_entries_for_test();
    let remover = remove_controller_when_deleted(controller_dir.clone());
    pool.shutdown(deadline)
        .expect("a clean shutdown retires the seeded intent");
    remover.join().unwrap();
    assert!(
        !intent_path.exists(),
        "a clean shutdown retires the seeded intent"
    );
    assert!(
        !controller_dir.exists(),
        "a clean shutdown retires the seeded controller"
    );
}

#[test]
fn partial_shutdown_with_pending_entry_preserves_seeded_intent() {
    assert_partial_shutdown_preserves_seeded_intent(|pool, target| {
        pool.insert_pending_for_test(target, ADOPT_HOST, ADOPT_HOST_ID);
    });
}

#[test]
fn partial_shutdown_with_quarantined_entry_preserves_seeded_intent() {
    assert_partial_shutdown_preserves_seeded_intent(|pool, target| {
        pool.insert_quarantined_for_test(target, ADOPT_HOST, ADOPT_HOST_ID);
    });
}

#[test]
fn partial_shutdown_with_busy_entry_preserves_seeded_intent() {
    assert_partial_shutdown_preserves_seeded_intent(|pool, target| {
        let dir = tempdir::TempDir::new("busy-partial").unwrap();
        let path = dir.path().join("wal");
        std::fs::File::create(&path).unwrap().set_len(4096).unwrap();
        pool.register_local_target(target, LiveNamespaceAccess::ReadWrite, path)
            .unwrap();
        let deadline = Instant::now() + PROGRESS_CAP;
        let (lease, _, _) = pool
            .acquire_shared(
                target,
                ADOPT_HOST,
                ADOPT_HOST_ID,
                LiveNamespaceAccess::ReadWrite,
                None,
                deadline,
            )
            .unwrap();
        (dir, lease)
    });
}
