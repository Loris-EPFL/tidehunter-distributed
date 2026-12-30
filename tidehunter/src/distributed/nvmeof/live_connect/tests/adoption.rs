use super::*;

#[test]
fn adopt_reuses_the_live_controller_and_keeps_its_intent() {
    let temp = tempdir::TempDir::new("adopt-live").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        7,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(
        controller_dir.exists(),
        "a live matching controller is kept across reconcile"
    );
    assert!(
        intent_path.exists(),
        "a kept controller keeps its durable intent"
    );
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut controller = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("a live matching controller is adoptable");
    assert_eq!(
        controller.instance(),
        7,
        "adoption must reuse the existing controller, never create one"
    );
    let (queue_count, _) = *controller
        .resolver()
        .queue
        .get()
        .expect("adoption records the geometry it verified");
    assert_eq!(
        queue_count,
        target.geometry.io_queues + 1,
        "the adopted controller's observed queue count is recorded"
    );
    assert!(
        intent_path.exists(),
        "the adopted controller keeps its durable intent until disconnect"
    );
    let remover = remove_controller_when_deleted(controller_dir.clone());
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(
        !controller_dir.exists(),
        "disconnect retires the controller"
    );
    assert!(
        !intent_path.exists(),
        "disconnect removes the adopted intent"
    );
}

/// A recovery read must not reuse the controller a killed coordinator left on
/// the subsystem the restarted owner replaced. The non-adopting retire removes
/// both the controller and its intent; the write path still adopts.
#[test]
fn recovery_retires_its_identity_while_the_write_path_still_adopts() {
    let temp = tempdir::TempDir::new("adopt-recovery-retire").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let leftover = fixture_controller(
        &root,
        9,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    // The intent predates this registry, as a killed process leaves it.
    let leftover_intent = registry.seed_intent(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(
        leftover.exists() && leftover_intent.exists(),
        "the write-mode reconcile keeps a live controller and its intent"
    );
    let deadline = Instant::now() + PROGRESS_CAP;
    let remover = remove_controller_when_deleted(leftover.clone());
    let counts = registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("a recovery read retires its own identity");
    remover.join().unwrap();
    assert_eq!(
        counts.retired, 1,
        "the recovery retire counts the controller it removed"
    );
    assert_eq!(
        counts.adoptable, 1,
        "a live, compatible, verified controller is one the Adopt path would keep"
    );
    assert_eq!(
        registry.retired_leftover_controllers(),
        1,
        "the open evidence carries the recovered retirement count"
    );
    assert_eq!(
        registry.retired_adoptable_leftovers(),
        1,
        "the open evidence carries the adoptable pre-restart count"
    );
    assert!(
        !leftover.exists(),
        "a recovery read must not bind the pre-restart controller: {}",
        leftover.display()
    );
    assert!(
        !leftover_intent.exists(),
        "the retired intent must not block the fresh recovery connect: {}",
        leftover_intent.display()
    );
    let fresh = registry
        .reserve(&adoption_intent(&target))
        .expect("the retired intent no longer conflicts with a fresh connect");
    registry.remove_intent(&fresh).unwrap();
    let empty = registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("a second retire of a clean identity succeeds");
    assert_eq!(
        (empty.retired, empty.adoptable),
        (0, 0),
        "no leftover controller means no retirement"
    );
    assert_eq!(
        registry.retired_leftover_controllers(),
        1,
        "an empty retire does not change the recovered count"
    );
    assert_eq!(
        registry.retired_adoptable_leftovers(),
        1,
        "an empty retire does not change the adoptable count"
    );
    // The write path keeps adoption: the same live fixture is reused.
    let write_controller = fixture_controller(
        &root,
        11,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let write_intent = registry.reserve(&adoption_intent(&target)).unwrap();
    let mut adopted = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("the write path adopts a live matching controller")
        .expect("a live controller with its intent is adoptable");
    assert_eq!(
        adopted.instance(),
        11,
        "the write path must reuse the recorded controller, never create one"
    );
    assert!(
        write_controller.exists() && write_intent.exists(),
        "adoption keeps both the controller and its durable intent"
    );
    let remover = remove_controller_when_deleted(write_controller);
    adopted.disconnect(deadline).unwrap();
    remover.join().unwrap();
}

/// Seed a pre-existing intent, plant the kernel controller it names, and run
/// one recovery retire. Returns `(retired, adoptable)`.
fn seed_and_retire(
    registry: &LiveConnectionRegistry,
    root: &Path,
    caller: &LiveConnectTarget,
    instance: u32,
    state: &str,
    intent: &Intent,
) -> (usize, usize) {
    let path = registry.seed_intent(intent).unwrap();
    let controller = fixture_controller(
        root,
        instance,
        &intent.target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        state,
        intent.target.geometry,
    );
    let remover = remove_controller_when_deleted(controller.clone());
    let counts = registry
        .retire_identity(
            caller,
            ADOPT_HOST,
            ADOPT_HOST_ID,
            Instant::now() + PROGRESS_CAP,
        )
        .expect("the pre-existing intent is retired");
    remover.join().unwrap();
    assert!(
        !controller.exists() && !path.exists(),
        "the seeded controller and intent must be retired"
    );
    (counts.retired, counts.adoptable)
}

/// The recovery witness counts only controllers the pre-existing Adopt path
/// would have adopted: a pre-existing, compatible intent whose controller was
/// live and verified. An own failed connect, a non-live controller and an
/// incompatible intent do not count.
#[test]
fn recovery_counts_only_adoptable_pre_existing_intents() {
    let temp = tempdir::TempDir::new("adopt-retire-count").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let deadline = Instant::now() + PROGRESS_CAP;

    // An intent this process published, with a controller it created and lost.
    let own_intent = registry.reserve(&adoption_intent(&target)).unwrap();
    let own_controller = fixture_controller(
        &root,
        20,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let remover = remove_controller_when_deleted(own_controller.clone());
    let own = registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("retiring our own failed intent succeeds");
    remover.join().unwrap();
    assert_eq!(
        (own.retired, own.adoptable),
        (0, 0),
        "our own intent and controller are not a pre-restart leftover"
    );
    assert!(!own_controller.exists() && !own_intent.exists());
    assert_eq!(registry.retired_leftover_controllers(), 0);
    assert_eq!(registry.retired_adoptable_leftovers(), 0);

    // A pre-existing live, compatible, verified controller counts as adoptable.
    assert_eq!(
        seed_and_retire(
            &registry,
            &root,
            &target,
            21,
            "live",
            &adoption_intent(&target)
        ),
        (1, 1),
        "a live compatible pre-existing controller is what Adopt would keep"
    );
    assert_eq!(registry.retired_leftover_controllers(), 1);
    assert_eq!(registry.retired_adoptable_leftovers(), 1);

    // A non-live pre-existing controller is retired but was not adoptable.
    assert_eq!(
        seed_and_retire(
            &registry,
            &root,
            &target,
            22,
            "resetting",
            &adoption_intent(&target)
        ),
        (1, 0),
        "a controller the kernel is not serving is not adoptable"
    );
    assert_eq!(registry.retired_leftover_controllers(), 2);
    assert_eq!(registry.retired_adoptable_leftovers(), 1);

    // A pre-existing intent whose target differs from the caller is retired
    // but never adoptable: the Adopt path would have declined it.
    let mut moved = adoption_intent(&target);
    moved.target.geometry = LiveQueueGeometry {
        io_queues: 2,
        queue_size: 64,
    };
    assert_eq!(
        seed_and_retire(&registry, &root, &target, 23, "live", &moved),
        (1, 0),
        "an incompatible intent target is not adoptable"
    );
    assert_eq!(registry.retired_leftover_controllers(), 3);
    assert_eq!(registry.retired_adoptable_leftovers(), 1);
}

/// Recovery adopts only a controller whose durable intent records the owner
/// incarnation this reopen sees. A different or unknown incarnation must take
/// the fresh path, and the different-owner leftover still counts as adoptable
/// because the unconditional write-path Adopt would have kept it.
#[test]
fn recovery_adopts_only_an_intent_from_the_same_owner_incarnation() {
    let temp = tempdir::TempDir::new("adopt-incarnation").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let deadline = Instant::now() + PROGRESS_CAP;
    let current = [7u8; 16];
    let other = [8u8; 16];

    // No intent at all: nothing a recovery may adopt.
    assert!(
        !registry
            .intent_matches_owner(&target, ADOPT_HOST, ADOPT_HOST_ID, Some(current))
            .unwrap(),
        "a registry without an intent has nothing to adopt"
    );

    // The write path's reserve records this owner incarnation, and the same
    // incarnation is adoptable by a recovery.
    let mut matching_intent = adoption_intent(&target);
    matching_intent.owner_incarnation = Some(current);
    let matching = registry.reserve(&matching_intent).unwrap();
    assert!(
        registry
            .intent_matches_owner(&target, ADOPT_HOST, ADOPT_HOST_ID, Some(current))
            .unwrap(),
        "the intent records this owner incarnation"
    );
    let controller_dir = fixture_controller(
        &root,
        30,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let mut adopted = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("the matching intent's live controller is adopted")
        .expect("a live verified controller is adoptable");
    assert_eq!(
        adopted.instance(),
        30,
        "recovery reuses the same controller"
    );
    let remover = remove_controller_when_deleted(controller_dir);
    adopted.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(!matching.exists(), "disconnect removes the adopted intent");

    // A pre-existing intent from another owner incarnation is unknown here.
    let mut older = adoption_intent(&target);
    older.owner_incarnation = Some(other);
    let older_path = registry.seed_intent(&older).unwrap();
    let older_controller = fixture_controller(
        &root,
        31,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    assert!(
        !registry
            .intent_matches_owner(&target, ADOPT_HOST, ADOPT_HOST_ID, Some(current))
            .unwrap(),
        "a different owner incarnation is not adoptable"
    );
    let remover = remove_controller_when_deleted(older_controller.clone());
    let counts = registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("the different-owner leftover is retired");
    remover.join().unwrap();
    assert_eq!(
        (counts.retired, counts.adoptable),
        (1, 1),
        "the fresh path retires the controller the old Adopt would have kept"
    );
    assert!(!older_controller.exists() && !older_path.exists());

    // An intent without the field (older on-disk format) is unknown.
    let legacy_path = registry.seed_intent(&adoption_intent(&target)).unwrap();
    let legacy_controller = fixture_controller(
        &root,
        32,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    assert!(
        !registry
            .intent_matches_owner(&target, ADOPT_HOST, ADOPT_HOST_ID, Some(current))
            .unwrap(),
        "an intent without an owner incarnation is unknown"
    );
    let remover = remove_controller_when_deleted(legacy_controller.clone());
    registry
        .retire_identity(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .expect("the unknown-owner leftover is retired");
    remover.join().unwrap();
    assert!(!legacy_controller.exists() && !legacy_path.exists());
}

#[test]
fn geometry_mismatch_at_reconcile_retires_the_controller_and_removes_the_intent() {
    let temp = tempdir::TempDir::new("adopt-geometry-reconcile").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        3,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        LiveQueueGeometry {
            io_queues: 2,
            queue_size: 64,
        },
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    let remover = remove_controller_when_deleted(controller_dir.clone());
    registry.reconcile().unwrap();
    remover.join().unwrap();
    assert!(
        !controller_dir.exists(),
        "a geometry mismatch retires the recorded controller"
    );
    assert!(
        !intent_path.exists(),
        "a declined adoption removes the intent so a fresh connect is not blocked"
    );
}

#[test]
fn caller_geometry_change_declines_adoption_and_unblocks_the_next_connect() {
    let temp = tempdir::TempDir::new("adopt-geometry-connect").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        4,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(
        controller_dir.exists(),
        "the live controller survives the initial reconcile"
    );
    // The operator changed `queue_geometry` between the two opens. The
    // controller still matches the intent, so the intent-vs-target comparison
    // must decline before any resolver is built.
    let mut changed = target.clone();
    changed.geometry = LiveQueueGeometry {
        io_queues: 2,
        queue_size: 64,
    };
    let remover = remove_controller_when_deleted(controller_dir.clone());
    let deadline = Instant::now() + PROGRESS_CAP;
    assert!(
        registry
            .try_adopt_controller(&changed, ADOPT_HOST, ADOPT_HOST_ID, deadline)
            .unwrap()
            .is_none(),
        "a caller geometry change is declined, not adopted"
    );
    remover.join().unwrap();
    assert!(
        !controller_dir.exists(),
        "the declined controller is retired with the intent's old geometry"
    );
    assert!(
        !intent_path.exists(),
        "a declined adoption removed the intent"
    );
    let fresh = adoption_intent(&changed);
    let path = registry
        .reserve(&fresh)
        .expect("a declined adoption must not leave a blocking intent");
    registry.remove_intent(&path).unwrap();
}

#[test]
fn two_matching_controllers_adopt_the_lowest_and_retire_the_other() {
    let temp = tempdir::TempDir::new("adopt-two").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let low = fixture_controller(
        &root,
        2,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let high = fixture_controller(
        &root,
        5,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    let remover = remove_controller_when_deleted(high.clone());
    registry.reconcile().unwrap();
    remover.join().unwrap();
    assert!(low.exists(), "the lowest instance is kept");
    assert!(!high.exists(), "the extra live match is retired");
    assert!(
        intent_path.exists(),
        "the kept controller still owns its intent"
    );
    let deadline = Instant::now() + PROGRESS_CAP;
    let controller = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("the kept controller is adoptable");
    assert_eq!(controller.instance(), 2, "adoption is deterministic");
    let remover = remove_controller_when_deleted(low.clone());
    let mut controller = controller;
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(
        !low.exists(),
        "the adopted controller is retired at disconnect"
    );
}

#[test]
fn non_live_controller_is_retired_and_its_intent_removed() {
    let temp = tempdir::TempDir::new("adopt-non-live").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        6,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "resetting",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    let remover = remove_controller_when_deleted(controller_dir.clone());
    registry.reconcile().unwrap();
    remover.join().unwrap();
    assert!(!controller_dir.exists(), "a non-live controller is retired");
    assert!(
        !intent_path.exists(),
        "a non-live controller's intent is removed"
    );
}

#[test]
fn a_controller_of_another_host_is_never_adopted_or_retired() {
    let temp = tempdir::TempDir::new("adopt-foreign-host").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let foreign = fixture_controller(
        &root,
        8,
        &target,
        "nqn.2026-01.test:other-host",
        [3; 16],
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(
        foreign.exists(),
        "a controller of another host identity is not ours to retire"
    );
    assert!(
        !intent_path.exists(),
        "an intent with no matching controller is stale and removed"
    );
}

#[test]
fn a_crash_after_reconcile_leaves_the_adoptable_controller_and_intent() {
    let temp = tempdir::TempDir::new("adopt-crash").unwrap();
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let (registry, root) = adoption_registry(temp.path());
    let controller_dir = fixture_controller(
        &root,
        9,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    // Simulate a crash between reconcile and the pool's connect: no adoption
    // record is kept in memory, only the controller and its durable intent.
    drop(registry);
    let registry = LiveConnectionRegistry::open_at(
        &temp.path().join("registry"),
        &root,
        &temp.path().join("no-udev-queue"),
        RegistryMode::Adopt,
        KEEP_ALIVE_TMO_SECS,
    )
    .unwrap();
    assert!(
        controller_dir.exists(),
        "the pre-crash controller survives the first reconcile"
    );
    assert!(intent_path.exists(), "the pre-crash intent remains durable");
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut controller = registry
        .try_adopt_controller(&target, ADOPT_HOST, ADOPT_HOST_ID, deadline)
        .unwrap()
        .expect("the recovered state is still adoptable");
    assert_eq!(controller.instance(), 9);
    let remover = remove_controller_when_deleted(controller_dir);
    controller.disconnect(deadline).unwrap();
    remover.join().unwrap();
    assert!(
        !intent_path.exists(),
        "the recovered adoption removes its intent at disconnect"
    );
}

/// A restart keeps a leftover controller that got fewer queues than asked: the
/// floor is known when the open reconciles.
#[test]
fn reopen_keeps_a_controller_with_fewer_granted_queues() {
    let temp = tempdir::TempDir::new("adopt-fewer-queues").unwrap();
    let mut target = adoption_target("nqn.2026-01.test:archive", 1);
    target.geometry.io_queues = 16;
    let (registry, root) = adoption_registry(temp.path());
    let controller_dir = fixture_controller(
        &root,
        9,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        LiveQueueGeometry {
            io_queues: 12,
            ..target.geometry
        },
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    drop(registry);
    let _registry = LiveConnectionRegistry::open_rooted(
        &temp.path().join("registry"),
        &root,
        &temp.path().join("no-udev-queue"),
        RegistryMode::Adopt,
        KEEP_ALIVE_TMO_SECS,
        Some(8),
    )
    .unwrap();
    assert!(
        controller_dir.exists() && !controller_dir.join("delete_controller").exists(),
        "the controller with 12 of 16 queues survives the reconcile"
    );
    assert!(intent_path.exists(), "its intent remains for the adoption");
}

#[test]
fn changed_endpoint_declines_adoption_and_still_retires_the_controller() {
    let temp = tempdir::TempDir::new("adopt-endpoint").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let controller_dir = fixture_controller(
        &root,
        4,
        &target,
        ADOPT_HOST,
        ADOPT_HOST_ID,
        "live",
        target.geometry,
    );
    let intent_path = registry.reserve(&adoption_intent(&target)).unwrap();
    registry.reconcile().unwrap();
    assert!(controller_dir.exists());
    let mut moved = target.clone();
    moved.service = 4421;
    let remover = remove_controller_when_deleted(controller_dir.clone());
    let deadline = Instant::now() + PROGRESS_CAP;
    assert!(
        registry
            .try_adopt_controller(&moved, ADOPT_HOST, ADOPT_HOST_ID, deadline)
            .unwrap()
            .is_none(),
        "a changed endpoint must not adopt the old controller"
    );
    remover.join().unwrap();
    assert!(
        !controller_dir.exists(),
        "the declined controller is retired with the intent's own endpoint"
    );
    assert!(!intent_path.exists());
}
