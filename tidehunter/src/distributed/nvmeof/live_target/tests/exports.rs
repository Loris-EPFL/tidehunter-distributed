use super::*;

/// A lookup that fails for another reason than "not found" says nothing about
/// the namespace: the revoke must not forget an export that may still be there.
#[test]
fn a_namespace_that_cannot_be_looked_up_is_not_taken_as_gone() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let name = f.name(0);
    let first = manager
        .export_permanent(&name, f.file.clone(), false)
        .unwrap();
    // A second export keeps the subsystem.
    manager
        .export_permanent(&f.name(1), f.extra_wal("wal-1"), false)
        .unwrap();
    let namespaces = f
        .configfs
        .join("subsystems")
        .join(&name.nqn)
        .join("namespaces");
    // ENOTDIR: a file where the directory of the namespaces was.
    fs::remove_dir_all(&namespaces).unwrap();
    fs::write(&namespaces, b"").unwrap();
    let error = manager.revoke_all(&[&first]).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotADirectory, "{error}");
}

#[test]
fn permanent_namespaces_share_subsystem_and_revoke_independently() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let first = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    assert_eq!(
        manager
            .export_permanent(&f.name(0), f.file.clone(), false)
            .unwrap(),
        first
    );
    let second = manager
        .export_permanent(&f.name(1), f.extra_wal("wal-1"), false)
        .unwrap();
    let sub = f.configfs.join("subsystems").join(&first.nqn);
    assert!(sub.join("namespaces/1").is_dir());
    assert!(sub.join("namespaces/2").is_dir());
    assert_eq!(manager.hooks.namespaces_exposed, 2);
    manager.revoke(&first).unwrap();
    assert!(!sub.join("namespaces/1").exists());
    assert!(sub.join("namespaces/2").is_dir());
    manager.revoke(&second).unwrap();
    assert!(!sub.exists());
    manager.shutdown().unwrap();
}

#[test]
fn batched_revoke_removes_only_fully_drained_permanent_subsystems() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let names: Vec<_> = (0..4)
        .map(|file| super::super::live_storage::wal_export_name(2, [1; 16], 0, 1, file))
        .collect();
    let bindings: Vec<_> = names
        .iter()
        .enumerate()
        .map(|(index, name)| {
            let file = if index == 0 {
                f.file.clone()
            } else {
                f.extra_wal(&format!("wal-{index}"))
            };
            manager.export_permanent(name, file, false).unwrap()
        })
        .collect();
    assert_eq!(names[0].nqn, names[1].nqn);
    assert_eq!(names[2].nqn, names[3].nqn);
    assert_ne!(names[0].nqn, names[2].nqn);
    let first = f.configfs.join("subsystems").join(&names[0].nqn);
    let second = f.configfs.join("subsystems").join(&names[2].nqn);
    manager
        .revoke_all(&[&bindings[1], &bindings[2], &bindings[0]])
        .unwrap();
    assert!(!first.exists());
    assert!(second.is_dir());
    assert!(
        !second
            .join(format!("namespaces/{}", bindings[2].nsid))
            .exists()
    );
    assert!(
        second
            .join(format!("namespaces/{}", bindings[3].nsid))
            .is_dir()
    );
    assert_eq!(manager.stats().unwrap().owned_namespace_count, 1);
    manager.revoke_all(&[&bindings[3]]).unwrap();
    assert!(!second.exists());
    assert!(manager.exports.is_empty());
    manager.revoke_all(&[]).unwrap();
    manager.shutdown().unwrap();
}

/// A client must never reach a subsystem that has no enabled namespace yet.
/// The writable export therefore links the allowed host and the public port
/// only after `enable=1`.
#[test]
fn public_port_is_linked_only_after_the_namespace_is_enabled() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let configfs = f.configfs.clone();
    let port = f.config.port_id;
    let violations = Arc::new(AtomicUsize::new(0));
    let hook_violations = violations.clone();
    manager.set_configfs_hook(Box::new(move |_index| {
        let linked = configfs
            .join("ports")
            .join(port.to_string())
            .join("subsystems");
        let Ok(entries) = fs::read_dir(&linked) else {
            return Ok(());
        };
        for entry in entries {
            let entry = entry?;
            let subsystem = configfs.join("subsystems").join(entry.file_name());
            let enabled = fs::read_dir(subsystem.join("namespaces"))
                .map(|namespaces| {
                    namespaces.flatten().any(|namespace| {
                        optional_attribute(&namespace.path().join("enable"))
                            .ok()
                            .flatten()
                            .as_deref()
                            == Some("1")
                    })
                })
                .unwrap_or(false);
            if !enabled {
                hook_violations.fetch_add(1, AtomicOrdering::Relaxed);
            }
        }
        Ok(())
    }));
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    assert_eq!(
        violations.load(AtomicOrdering::Relaxed),
        0,
        "a subsystem was linked to the public port before its namespace was enabled"
    );
    assert!(!binding.readonly);
    let public_link = f
        .configfs
        .join("ports")
        .join(f.config.port_id.to_string())
        .join("subsystems")
        .join(&binding.nqn);
    assert!(
        public_link.exists(),
        "a completed writable export must be reachable from the public port"
    );
    manager.shutdown().unwrap();
}

#[test]
fn archive_shard_exports_readonly_namespaces_under_one_public_link() {
    let f = Fixture::new();
    let second = f.extra_wal("wal-archive-1");
    let mut manager = f.open().unwrap();
    let database = [1; 16];
    let names = [
        super::super::live_storage::archive_export_name(database, 0, 2, 0, 0, 1, 0),
        super::super::live_storage::archive_export_name(database, 0, 2, 0, 1, 1, 1),
    ];
    let items = vec![
        (names[0].clone(), f.file.clone()),
        (names[1].clone(), second),
    ];
    let bindings = manager.export_archive_shard(&names[0].nqn, &items).unwrap();
    assert_eq!(bindings.len(), 2);
    assert!(
        bindings
            .iter()
            .all(|binding| binding.readonly && binding.permanent)
    );
    let subsystem = f.configfs.join("subsystems").join(&names[0].nqn);
    assert!(subsystem.join("namespaces/1/enable").is_file());
    assert!(subsystem.join("namespaces/2/enable").is_file());
    assert!(
        !f.configfs
            .join("ports/42/subsystems")
            .join(&names[0].nqn)
            .exists(),
        "staged archive shard must stay private until publish"
    );
    manager.publish_archive_shard(&names[0].nqn).unwrap();
    assert!(
        f.configfs
            .join("ports/42/subsystems")
            .join(&names[0].nqn)
            .exists()
    );
    assert!(
        subsystem
            .join("allowed_hosts")
            .join(&f.config.host_nqn)
            .exists()
    );
    manager.revoke_except_subsystems(&[]).unwrap();
    assert!(!f.configfs.join("subsystems").join(&names[0].nqn).exists());
    assert_eq!(manager.stats().unwrap().owned_namespace_count, 0);
}

#[test]
fn archive_shard_exports_marked_files_without_commissioning() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let items = archive_items(&f);
    let steps = Arc::new(Mutex::new(Vec::new()));
    manager.set_commissioning_double(Box::new(FakeCommissioning::new(steps.clone())));
    let bindings = manager
        .export_archive_shard(&items[0].0.nqn, &items)
        .unwrap();
    assert_eq!(bindings.len(), 2);
    assert!(
        bindings
            .iter()
            .all(|binding| binding.readonly && binding.permanent),
        "archive bindings must be read-only and permanent"
    );
    assert!(
        steps.lock().unwrap().is_empty(),
        "sealed files need no commissioning controller"
    );
    for (_, file) in &items {
        assert_eq!(
            manager.sealed_file(&file.path).unwrap().as_ref(),
            Some(file),
            "every archived file must have a durable sealed marker"
        );
    }
    let error = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap_err();
    assert!(
        error.to_string().contains("WAL file already exported")
            || error
                .to_string()
                .contains("fenced WAL cannot be exported writable again"),
        "a write attempt on an archived file must fail: {error}"
    );
    manager.shutdown().unwrap();
}

#[test]
fn a_file_is_retired_while_its_old_export_waits_for_teardown() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let items = archive_items(&f);
    let nqns = [items[0].0.nqn.clone()];
    manager.export_archive_shard(&nqns[0], &items).unwrap();
    manager.publish_archive_shard(&nqns[0]).unwrap();
    manager.unpublish_subsystems(&nqns).unwrap();
    let mut teardown = super::Teardown::new(&nqns);
    assert!(
        !manager.teardown_step(&mut teardown, 1).unwrap(),
        "one step of one namespace leaves the other"
    );
    // The other one is listed already and goes with its file.
    for (_, file) in &items {
        fs::remove_file(&file.path).unwrap();
        manager.retire_deleted_file(file).unwrap();
    }
    assert!(manager.teardown_step(&mut teardown, 1).unwrap());
    assert!(manager.owned_subsystem_nqns_except(&[]).unwrap().is_empty());
    // A marker a dead process staged is removed by the next open.
    let staged = f.config.state_dir.join("sealed/.pending-left");
    fs::write(&staged, b"partial").unwrap();
    drop(manager);
    let _manager = reopen_after_drop(&f, None).unwrap();
    assert!(!staged.exists(), "a staged marker survived the open");
}

#[test]
fn a_staged_shard_published_later_keeps_its_exports() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let items = archive_items(&f);
    let nqn = items[0].0.nqn.clone();
    // As the stager leaves a shard, and as the next open publishes it.
    manager.export_archive_shard(&nqn, &items).unwrap();
    manager
        .unpublish_subsystems(std::slice::from_ref(&nqn))
        .unwrap();
    manager.publish_archive_shard(&nqn).unwrap();
    assert!(
        manager
            .export_permanent(&f.name(0), f.file.clone(), true)
            .is_err(),
        "the file is still exported by the published shard"
    );
    let namespace = f
        .configfs
        .join("subsystems")
        .join(&nqn)
        .join(format!("namespaces/{}", items[0].0.nsid));
    assert!(namespace.exists(), "the live archive namespace was removed");
    manager.shutdown().unwrap();
}

#[test]
fn archive_shard_refuses_a_marker_for_another_inode() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    manager.write_protect(&[binding]).unwrap();
    fs::rename(&f.file.path, f._tmp.path().join("old-wal")).unwrap();
    fs::write(&f.file.path, vec![8u8; 4096]).unwrap();
    let meta = fs::metadata(&f.file.path).unwrap();
    let replacement = LiveFileIdentity {
        path: f.file.path.clone(),
        device: meta.dev(),
        inode: meta.ino(),
        bytes: meta.len(),
        block_size: 4096,
    };
    let name = super::super::live_storage::archive_export_name([1; 16], 0, 2, 0, 0, 1, 0);
    let nqn = name.nqn.clone();
    let error = manager
        .export_archive_shard(&nqn, &[(name, replacement)])
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("sealed WAL marker identity differs"),
        "a marker naming another inode must be refused: {error}"
    );
}
