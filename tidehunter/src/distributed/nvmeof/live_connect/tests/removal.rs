//! Removal of the controllers a previous run left, against a fixture sysfs. A
//! watcher thread plays the kernel: it removes a controller directory once the
//! delete was written to it.

use super::*;

/// A listing runs beside a removal: an intent that is gone between the listing
/// and its read is skipped.
#[test]
fn an_intent_removed_while_listing_is_skipped() {
    let temp = tempdir::TempDir::new("intent-gone").unwrap();
    let (registry, _) = adoption_registry(temp.path());
    let target = adoption_target("nqn.2026-01.test:wal", 1);
    let mut recorded = adoption_intent(&target);
    recorded.owner_incarnation = Some([5; 16]);
    let kept = registry.reserve(&recorded).unwrap();
    // Listed, and gone when it is read.
    let gone = kept.with_file_name("gone.json");
    std::os::unix::fs::symlink(temp.path().join("absent"), gone).unwrap();
    let matches = registry
        .intent_matches_owner(&target, ADOPT_HOST, ADOPT_HOST_ID, Some([5; 16]))
        .unwrap();
    assert!(matches, "the other intent is still read");
}

/// Seeds `count` live controllers with their intents, as a killed process
/// leaves them. Returns `(intent, controller directory)`.
fn leftovers(
    registry: &LiveConnectionRegistry,
    root: &Path,
    count: u32,
) -> Vec<(PathBuf, PathBuf)> {
    (0..count)
        .map(|instance| {
            let target = adoption_target(&format!("nqn.2026-01.test:left-{instance}"), 1);
            let controller = fixture_controller(
                root,
                instance,
                &target,
                ADOPT_HOST,
                ADOPT_HOST_ID,
                "live",
                target.geometry,
            );
            let intent = registry.seed_intent(&adoption_intent(&target)).unwrap();
            (intent, controller)
        })
        .collect()
}

fn set_removal_limit(registry: &LiveConnectionRegistry, limit: Duration) {
    *registry.inner.hooks.removal_limit.lock().unwrap() = Some(limit);
}

/// Waits until the delete of every controller was written, then `delay`, then
/// removes them all.
fn remove_when_all_deleted(
    controllers: Vec<PathBuf>,
    delay: Duration,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let guard = Instant::now() + PROGRESS_CAP;
        while !controllers
            .iter()
            .all(|path| path.join("delete_controller").exists())
        {
            if Instant::now() >= guard {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(delay);
        for path in controllers {
            let _ = std::fs::remove_dir_all(path);
        }
    })
}

#[test]
fn removals_that_together_exceed_the_limit_all_succeed() {
    let temp = tempdir::TempDir::new("removal-limit").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    // More controllers than removal threads, each gone 100 ms after its delete:
    // one after the other they take 4 s, more than the 3 s limit of one.
    let left = leftovers(&registry, &root, 40);
    set_removal_limit(&registry, Duration::from_secs(3));
    let kernel: Vec<_> = left
        .iter()
        .map(|(_, controller)| {
            remove_when_all_deleted(vec![controller.clone()], Duration::from_millis(100))
        })
        .collect();

    registry.retire_intents_where(|_| true).unwrap();

    for thread in kernel {
        thread.join().unwrap();
    }
    for (intent, controller) in left {
        assert!(!intent.exists() && !controller.exists());
    }
}

#[test]
fn leftover_controllers_are_removed_side_by_side() {
    let temp = tempdir::TempDir::new("removal-parallel").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let left = leftovers(&registry, &root, 8);
    set_removal_limit(&registry, Duration::from_secs(5));
    // No controller goes before the delete of every one was written: removals
    // one after the other never get there.
    let kernel = remove_when_all_deleted(
        left.iter()
            .map(|(_, controller)| controller.clone())
            .collect(),
        Duration::ZERO,
    );

    registry.retire_unowned_intents().unwrap();

    kernel.join().unwrap();
    for (intent, controller) in left {
        assert!(!intent.exists() && !controller.exists());
    }
}

#[test]
fn a_controller_the_kernel_removes_by_itself_is_not_an_error() {
    let temp = tempdir::TempDir::new("removal-gone").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    // More controllers than removal threads: some wait for a thread while the
    // others block in their delete.
    let left = leftovers(&registry, &root, 40);
    set_removal_limit(&registry, Duration::from_secs(5));
    let controllers: Vec<PathBuf> = left.iter().map(|(_, path)| path.clone()).collect();
    let kernel = std::thread::spawn(move || {
        let deleted = |path: &PathBuf| path.join("delete_controller").exists();
        let guard = Instant::now() + PROGRESS_CAP;
        while controllers.iter().filter(|path| deleted(path)).count() < 32 {
            if Instant::now() >= guard {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        // First those no thread reached yet, then those being deleted.
        let (taken, waiting): (Vec<_>, Vec<_>) = controllers.iter().partition(|path| deleted(path));
        for path in waiting.into_iter().chain(taken) {
            let _ = std::fs::remove_dir_all(path);
        }
    });

    registry.retire_intents_where(|_| true).unwrap();

    kernel.join().unwrap();
    for (intent, _) in left {
        assert!(!intent.exists());
    }
}

#[test]
fn a_controller_that_stays_is_named_and_the_next_open_finishes() {
    let temp = tempdir::TempDir::new("removal-stuck").unwrap();
    let (registry, root) = adoption_registry(temp.path());
    let left = leftovers(&registry, &root, 3);
    set_removal_limit(&registry, Duration::from_secs(1));
    let (stuck_intent, stuck) = left[1].clone();
    let kernel: Vec<_> = [&left[0].1, &left[2].1]
        .map(|controller| remove_controller_when_deleted(controller.clone()))
        .into();

    let error = registry.retire_intents_where(|_| true).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    let message = error.to_string();
    assert!(
        message.contains("nvme1") && message.contains("nqn.2026-01.test:left-1"),
        "the error names the controller that stayed: {message}"
    );
    for thread in kernel {
        thread.join().unwrap();
    }
    for (intent, controller) in [&left[0], &left[2]] {
        assert!(!intent.exists() && !controller.exists());
    }
    assert!(stuck_intent.exists(), "kept for the next open");

    // The kernel ends the delete later; the next open finishes the clean-up.
    drop(registry);
    std::fs::remove_dir_all(&stuck).unwrap();
    let (_registry, _) = adoption_registry(temp.path());
    assert!(!stuck_intent.exists());
}
