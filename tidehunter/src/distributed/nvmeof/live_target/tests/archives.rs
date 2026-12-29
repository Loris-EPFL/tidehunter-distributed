use super::*;

#[test]
fn revoking_old_exports_keeps_shared_file_archive_namespace_and_pin() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let old_name = f.name(0);
    let old = manager
        .export_permanent(&old_name, f.file.clone(), true)
        .unwrap();
    let archive_name = super::super::live_storage::archive_export_name([1; 16], 0, 2, 0, 0, 1, 0);
    let archive_bindings = manager
        .export_archive_shard(&archive_name.nqn, &[(archive_name.clone(), f.file.clone())])
        .unwrap();
    let archive_binding = &archive_bindings[0];
    assert_ne!(old.uuid, archive_binding.uuid);
    assert_ne!(old.nqn, archive_binding.nqn);
    assert!(manager.pins.contains_key(&(old.nqn.clone(), old.nsid)));
    assert!(
        manager
            .pins
            .contains_key(&(archive_binding.nqn.clone(), archive_binding.nsid))
    );
    manager
        .revoke_except_subsystems(std::slice::from_ref(&archive_binding.nqn))
        .unwrap();
    assert!(!manager.pins.contains_key(&(old.nqn.clone(), old.nsid)));
    assert!(
        manager
            .pins
            .contains_key(&(archive_binding.nqn.clone(), archive_binding.nsid))
    );
    assert!(
        manager
            .exports
            .iter()
            .any(|export| export.binding == *archive_binding)
    );
    assert!(manager.exports.iter().all(|export| export.binding != old));
    let ns = f
        .configfs
        .join("subsystems")
        .join(&archive_binding.nqn)
        .join(format!("namespaces/{}", archive_binding.nsid));
    assert_eq!(attribute(&ns.join("enable")).unwrap(), "1");
    assert!(!f.configfs.join("subsystems").join(&old.nqn).exists());
}

#[test]
fn consecutive_archive_opens_replace_previous_archive_with_shared_uuids() {
    let f = Fixture::new();
    let second = f.extra_wal("wal-archive-1");
    let mut manager = f.open().unwrap();
    let database = [1; 16];
    let mut previous_nqn: Option<String> = None;
    for epoch in 2..=4u64 {
        let names = [
            super::super::live_storage::archive_export_name(database, 0, epoch, 0, 0, 1, 0),
            super::super::live_storage::archive_export_name(database, 0, epoch, 0, 1, 1, 1),
        ];
        let items = vec![
            (names[0].clone(), f.file.clone()),
            (names[1].clone(), second.clone()),
        ];
        let bindings = manager.export_archive_shard(&names[0].nqn, &items).unwrap();
        manager.publish_archive_shard(&names[0].nqn).unwrap();
        manager
            .revoke_except_subsystems(std::slice::from_ref(&names[0].nqn))
            .unwrap();
        let sub = f.configfs.join("subsystems").join(&names[0].nqn);
        assert!(
            sub.join("namespaces/1/enable").is_file(),
            "epoch {epoch}: new archive namespace 1 must remain"
        );
        assert!(
            sub.join("namespaces/2/enable").is_file(),
            "epoch {epoch}: new archive namespace 2 must remain"
        );
        assert_eq!(
            manager.stats().unwrap().owned_namespace_count,
            2,
            "epoch {epoch}: only the new archive namespaces remain"
        );
        for binding in &bindings {
            assert!(
                manager
                    .exports
                    .iter()
                    .any(|export| export.binding == *binding),
                "epoch {epoch}: new archive export must remain"
            );
            assert!(
                manager
                    .pins
                    .contains_key(&(binding.nqn.clone(), binding.nsid)),
                "epoch {epoch}: new archive pin must remain"
            );
        }
        if let Some(old) = &previous_nqn {
            assert!(
                !f.configfs.join("subsystems").join(old).exists(),
                "epoch {epoch}: previous archive subsystem must be removed"
            );
        }
        previous_nqn = Some(names[0].nqn.clone());
    }
    manager.shutdown().unwrap();
}

#[test]
fn revoke_except_subsystems_removes_orphaned_owned_subsystem() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let nqn = format!("{}sub-orphan", f.scope());
    let sub = f.configfs.join("subsystems").join(&nqn);
    fs::create_dir(&sub).unwrap();
    fs::create_dir(sub.join("namespaces")).unwrap();
    fs::create_dir(sub.join("namespaces/1")).unwrap();
    fs::create_dir(sub.join("allowed_hosts")).unwrap();
    let port_link = f.configfs.join("ports/42/subsystems").join(&nqn);
    fs::create_dir_all(port_link.parent().unwrap()).unwrap();
    symlink(&sub, &port_link).unwrap();
    manager.revoke_except_subsystems(&[]).unwrap();
    assert!(
        !sub.exists(),
        "an orphaned owned subsystem must be removed by the sweep"
    );
    assert!(
        !port_link.exists(),
        "an orphaned port link must be removed by the sweep"
    );
    assert!(manager.poisoned.is_none());
    manager.shutdown().unwrap();
}

#[test]
fn failed_sweep_does_not_poison_and_retries() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let second = f.extra_wal("wal-archive-1");
    let old = archive_items_for_epoch(&f, 2, &second);
    manager.export_archive_shard(&old[0].0.nqn, &old).unwrap();
    manager.publish_archive_shard(&old[0].0.nqn).unwrap();
    let next = archive_items_for_epoch(&f, 3, &second);
    manager.export_archive_shard(&next[0].0.nqn, &next).unwrap();
    manager.publish_archive_shard(&next[0].0.nqn).unwrap();
    manager.set_configfs_hook(fail_at(0));
    assert!(
        manager
            .revoke_except_subsystems(std::slice::from_ref(&next[0].0.nqn))
            .is_err(),
        "the injected failure must reach the sweep"
    );
    assert!(
        manager.poisoned.is_none(),
        "a failed sweep must not quarantine the target"
    );
    manager.set_configfs_hook(Box::new(|_| Ok(())));
    manager
        .revoke_except_subsystems(std::slice::from_ref(&next[0].0.nqn))
        .unwrap();
    assert!(!f.configfs.join("subsystems").join(&old[0].0.nqn).exists());
    let next_sub = f.configfs.join("subsystems").join(&next[0].0.nqn);
    assert!(next_sub.join("namespaces/1/enable").is_file());
    assert!(next_sub.join("namespaces/2/enable").is_file());
    assert!(
        f.configfs
            .join("ports/42/subsystems")
            .join(&next[0].0.nqn)
            .exists()
    );
    assert!(
        manager
            .exports
            .iter()
            .any(|export| export.binding.nqn == next[0].0.nqn)
    );
    assert!(manager.pins.keys().any(|(nqn, _)| nqn == &next[0].0.nqn));
    manager.shutdown().unwrap();
}

#[test]
fn sweep_uses_recorded_identity_for_a_trimmed_sealed_file() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let items = archive_items(&f);
    manager
        .export_archive_shard(&items[0].0.nqn, &items)
        .unwrap();
    manager.publish_archive_shard(&items[0].0.nqn).unwrap();
    // Trim the sealed file after its marker was written. The marker keeps the
    // original identity; the sweep must seal with the export's recorded
    // identity, not rebuild it from the current file length.
    fs::OpenOptions::new()
        .write(true)
        .open(&f.file.path)
        .unwrap()
        .set_len(2048)
        .unwrap();
    manager.revoke_except_subsystems(&[]).unwrap();
    assert!(!f.configfs.join("subsystems").join(&items[0].0.nqn).exists());
    assert!(manager.poisoned.is_none());
    manager.shutdown().unwrap();
}

#[test]
fn sweep_refuses_a_repointed_export_namespace() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let items = archive_items(&f);
    manager
        .export_archive_shard(&items[0].0.nqn, &items)
        .unwrap();
    manager.publish_archive_shard(&items[0].0.nqn).unwrap();
    let ns = f
        .configfs
        .join("subsystems")
        .join(&items[0].0.nqn)
        .join("namespaces/1");
    let original_uuid = fs::read_to_string(ns.join("device_uuid")).unwrap();
    fs::write(ns.join("device_uuid"), uuid([9; 16])).unwrap();
    let error = manager.revoke_except_subsystems(&[]).unwrap_err();
    assert!(
        error.to_string().contains("namespace identity changed"),
        "a repointed UUID must be refused: {error}"
    );
    assert!(manager.poisoned.is_none());
    fs::write(ns.join("device_uuid"), original_uuid).unwrap();
    let original_path = fs::read_to_string(ns.join("device_path")).unwrap();
    fs::write(ns.join("device_path"), "/tmp/other-wal").unwrap();
    let error = manager.revoke_except_subsystems(&[]).unwrap_err();
    assert!(
        error.to_string().contains("namespace identity changed"),
        "a repointed path must be refused: {error}"
    );
    assert!(manager.poisoned.is_none());
    assert!(f.configfs.join("subsystems").join(&items[0].0.nqn).exists());
    fs::write(ns.join("device_path"), original_path).unwrap();
    manager.revoke_except_subsystems(&[]).unwrap();
    assert!(!f.configfs.join("subsystems").join(&items[0].0.nqn).exists());
    manager.shutdown().unwrap();
}

#[test]
fn reuse_archive_shard_refuses_a_mismatched_shard() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let second = f.extra_wal("wal-archive-1");
    let items = archive_items_for_epoch(&f, 2, &second);
    let bindings = manager
        .export_archive_shard(&items[0].0.nqn, &items)
        .unwrap();
    manager.publish_archive_shard(&items[0].0.nqn).unwrap();
    let reused = manager
        .reuse_archive_shard(&items[0].0.nqn, &items)
        .unwrap()
        .expect("matching shard must be reused");
    assert_eq!(reused, bindings);
    let error = manager
        .reuse_archive_shard(&items[0].0.nqn, &items[..1])
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    let mut different = items.clone();
    different[1].0 = super::super::live_storage::archive_export_name([1; 16], 0, 2, 0, 1, 2, 0);
    let error = manager
        .reuse_archive_shard(&items[0].0.nqn, &different)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    let ns = f
        .configfs
        .join("subsystems")
        .join(&items[0].0.nqn)
        .join("namespaces/1");
    let original_uuid = fs::read_to_string(ns.join("device_uuid")).unwrap();
    fs::write(ns.join("device_uuid"), uuid([9; 16])).unwrap();
    let error = manager
        .reuse_archive_shard(&items[0].0.nqn, &items)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    fs::write(ns.join("device_uuid"), original_uuid).unwrap();
    assert_eq!(manager.exports.len(), 2);
    assert_eq!(manager.pins.len(), 2);
    manager.shutdown().unwrap();
}

#[test]
fn archive_shard_refuses_empty_or_foreign_nqn_items() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    assert!(
        manager
            .export_archive_shard(
                "nqn.2026-01.local.tidehunter:fake:sub-arch-0000000000000002-s0000",
                &[]
            )
            .is_err()
    );
    let name = super::super::live_storage::archive_export_name([1; 16], 0, 2, 0, 0, 1, 0);
    let mut foreign = name.clone();
    foreign.nqn = "nqn.2026-01.local.tidehunter:other:sub-arch-0000000000000002-s0000".into();
    assert!(
        manager
            .export_archive_shard(&name.nqn, &[(foreign, f.file.clone())])
            .is_err()
    );
}
